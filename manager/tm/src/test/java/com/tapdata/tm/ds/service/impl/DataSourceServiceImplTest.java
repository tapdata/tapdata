package com.tapdata.tm.ds.service.impl;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.commons.util.PdkSchemaConvert;
import com.tapdata.tm.utils.MetadataUtil;
import io.tapdata.entity.conversion.TableFieldTypesGenerator;
import io.tapdata.entity.mapping.DefaultExpressionMatchingMap;
import io.tapdata.entity.schema.TapTable;
import com.tapdata.tm.Settings.constant.SettingUtil;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.util.CapabilityEnum;
import com.tapdata.tm.commons.task.dto.ImportModeEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.dataflow.service.DataFlowService;
import com.tapdata.tm.job.service.JobService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.commons.util.CapabilityEnum;
import com.tapdata.tm.commons.util.MetaDataBuilderUtils;
import com.tapdata.tm.commons.util.MetaType;
import com.tapdata.tm.config.security.SimpleGrantedAuthority;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.discovery.service.DefaultDataDirectoryService;
import com.tapdata.tm.ds.dto.BatchUpdateAgentSettingsRequest;
import com.tapdata.tm.ds.dto.BatchUpdateAgentSettingsResponse;
import com.tapdata.tm.ds.entity.DataSourceEntity;
import com.tapdata.tm.ds.repository.DataSourceRepository;
import com.tapdata.tm.ds.utils.DataSourceServiceUtil;
import com.tapdata.tm.ds.utils.DSConfigUtil;
import com.tapdata.tm.messagequeue.dto.MessageQueueDto;
import com.tapdata.tm.messagequeue.service.MessageQueueService;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.metadatainstance.vo.SourceTypeEnum;
import com.tapdata.tm.modules.service.ModulesService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.report.service.UserDataReportService;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.service.WorkerService;
import com.tapdata.tm.externalStorage.service.ExternalStorageService;
import io.tapdata.pdk.apis.entity.Capability;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.*;
import org.mockito.ArgumentCaptor;
import org.mockito.Answers;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.springframework.data.mongodb.core.aggregation.Aggregation;
import org.springframework.data.mongodb.core.aggregation.AggregationResults;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class DataSourceServiceImplTest {
    DataSourceServiceImpl dataSourceService;

    @Nested
    class BatchUpdateAgentSettingsTest {
        private DataSourceRepository dataSourceRepository;
        private DataSourceServiceImpl dataSourceService;
        private AgentGroupService agentGroupService;
        private WorkerService workerService;
        private UserDetail userDetail;

        private org.mockito.MockedStatic<DataPermissionHelper> permissionScope;

        @AfterEach
        void closePermissionScope() { permissionScope.close(); }

        @BeforeEach
        void setUp() {
            permissionScope = mockStatic(DataPermissionHelper.class);
            permissionScope.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()))
                    .thenAnswer(call -> ((java.util.function.Supplier<?>) call.getArgument(5)).get());
            dataSourceRepository = mock(DataSourceRepository.class);
            dataSourceService = spy(new DataSourceServiceImpl(dataSourceRepository));
            ReflectionTestUtils.setField(dataSourceService, "connectionAgentConflictService", mock(ConnectionAgentConflictService.class));
            doAnswer(call -> {
                Query query = call.getArgument(0);
                List<ObjectId> ids = ((Document) query.getQueryObject().get("_id")).getList("$in", ObjectId.class);
                return ids.stream().map(id -> {
                    DataSourceConnectionDto connection = new DataSourceConnectionDto();
                    connection.setId(id);
                    connection.setAccessNodeType(AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name());
                    return connection;
                }).collect(Collectors.toList());
            }).when(dataSourceService).findAllDto(any(Query.class), any(UserDetail.class));
            agentGroupService = mock(AgentGroupService.class);
            workerService = mock(WorkerService.class);
            userDetail = mock(UserDetail.class);
            when(userDetail.getUserId()).thenReturn("user-1");
            ReflectionTestUtils.setField(dataSourceService, "agentGroupService", agentGroupService);
            ReflectionTestUtils.setField(dataSourceService, "workerService", workerService);
            when(workerService.findAvailableAgentByAccessNode(eq(userDetail), anyList()))
                    .thenReturn(Collections.singletonList(new Worker()));
        }

        @Test
        void shouldNormalizeAutomaticSettingsAndReturnCanonicalUpdatedIds() {
            ObjectId connectionId = new ObjectId();
            BatchUpdateAgentSettingsRequest request = request(
                    Collections.singletonList(connectionId.toHexString().toUpperCase(Locale.ROOT)),
                    " automatic_platform_allocation ", null, "priority-1");
            mockUpdateResult(1, 1);

            BatchUpdateAgentSettingsResponse response = dataSourceService.batchUpdateAgentSettings(request, userDetail);

            ArgumentCaptor<Update> updateCaptor = ArgumentCaptor.forClass(Update.class);
            verify(dataSourceRepository).update(any(Query.class), updateCaptor.capture(), eq(userDetail));
            Document updateObject = updateCaptor.getValue().getUpdateObject();
            Document set = (Document) updateObject.get("$set");
            Document unset = (Document) updateObject.get("$unset");
            assertEquals(AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name(), set.get("accessNodeType"));
            assertTrue(set.containsKey("accessNodeProcessId"));
            assertNull(set.get("accessNodeProcessId"));
            assertEquals(Collections.emptyList(), set.get("accessNodeProcessIdList"));
            assertEquals("priority-1", set.get("priorityProcessId"));
            assertEquals(DataSourceEntity.STATUS_INVALID, set.get("status"));
            assertInstanceOf(Date.class, set.get("lastUpdAt"));
            assertEquals("user-1", set.get("lastUpdBy"));
            assertTrue(unset.containsKey("testTime"));
            assertTrue(unset.containsKey("errorMsg"));
            assertEquals(request.getRequestId(), response.getRequestId());
            assertEquals(1, response.getUpdatedCount());
            assertEquals(Collections.singletonList(connectionId.toHexString()), response.getUpdatedConnectionIds());
            verify(dataSourceRepository, never()).findAll(any(Query.class), eq(userDetail));
        }

        @Test
        void shouldNormalizeUserManualSettingsAndRejectPriorityAgent() {
            BatchUpdateAgentSettingsRequest request = request(
                    Collections.singletonList(new ObjectId().toHexString()),
                    AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name(), "agent-1", null);
            mockUpdateResult(1, 1);

            dataSourceService.batchUpdateAgentSettings(request, userDetail);

            ArgumentCaptor<Update> updateCaptor = ArgumentCaptor.forClass(Update.class);
            verify(dataSourceRepository).update(any(Query.class), updateCaptor.capture(), eq(userDetail));
            Document set = (Document) updateCaptor.getValue().getUpdateObject().get("$set");
            assertEquals("agent-1", set.get("accessNodeProcessId"));
            assertEquals(Collections.singletonList("agent-1"), set.get("accessNodeProcessIdList"));
            verify(workerService).findAvailableAgentByAccessNode(eq(userDetail), eq(Collections.singletonList("agent-1")));

            request.getSettings().setPriorityProcessId("agent-1");
            BizException exception = assertThrows(BizException.class,
                    () -> dataSourceService.batchUpdateAgentSettings(request, userDetail));
            assertEquals("IllegalArgument", exception.getErrorCode());
        }

        @Test
        void shouldValidateGroupPriorityAgainstSelectedGroup() {
            String groupId = "group-1";
            String type = AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name();
            when(agentGroupService.getProcessNodeListByGroupId(anyList(), eq(type), eq(userDetail)))
                    .thenReturn(Collections.singletonList("agent-1"));
            BatchUpdateAgentSettingsRequest request = request(
                    Collections.singletonList(new ObjectId().toHexString()), type, groupId, "agent-1");
            mockUpdateResult(1, 1);

            dataSourceService.batchUpdateAgentSettings(request, userDetail);

            ArgumentCaptor<Update> updateCaptor = ArgumentCaptor.forClass(Update.class);
            verify(dataSourceRepository).update(any(Query.class), updateCaptor.capture(), eq(userDetail));
            Document set = (Document) updateCaptor.getValue().getUpdateObject().get("$set");
            assertEquals(groupId, set.get("accessNodeProcessId"));
            assertEquals("agent-1", set.get("priorityProcessId"));

            request.getSettings().setPriorityProcessId("agent-2");
            BizException exception = assertThrows(BizException.class,
                    () -> dataSourceService.batchUpdateAgentSettings(request, userDetail));
            assertEquals("IllegalArgument", exception.getErrorCode());

            ObjectId connectionId = new ObjectId();
            DataSourceConnectionDto singleUpdate = new DataSourceConnectionDto();
            singleUpdate.setId(connectionId);
            singleUpdate.setName("connection");
            singleUpdate.setAccessNodeType(type);
            singleUpdate.setAccessNodeProcessId(groupId);
            singleUpdate.setPriorityProcessId("agent-2");
            DataSourceConnectionDto existingConnection = new DataSourceConnectionDto();
            existingConnection.setId(connectionId);
            existingConnection.setName("connection");
            doReturn(existingConnection).when(dataSourceService).findById(eq(connectionId), eq(userDetail));
            doReturn(false).when(dataSourceService).checkRepeatNameBool(eq(userDetail), eq("connection"), eq(connectionId));
            assertThrows(BizException.class, () -> dataSourceService.updateCheck(userDetail, singleUpdate));
        }

        @Test
        void shouldRejectInvalidDuplicateAndOversizedConnectionIdLists() {
            String connectionId = new ObjectId().toHexString();
            BatchUpdateAgentSettingsRequest duplicateRequest = request(
                    Arrays.asList(connectionId, connectionId.toUpperCase(Locale.ROOT)),
                    AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name(), null, null);
            BizException duplicateException = assertThrows(BizException.class,
                    () -> dataSourceService.batchUpdateAgentSettings(duplicateRequest, userDetail));
            assertEquals("IllegalArgument", duplicateException.getErrorCode());

            BatchUpdateAgentSettingsRequest invalidIdRequest = request(
                    Collections.singletonList("not-an-object-id"),
                    AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name(), null, null);
            BizException invalidIdException = assertThrows(BizException.class,
                    () -> dataSourceService.batchUpdateAgentSettings(invalidIdRequest, userDetail));
            assertEquals("IllegalArgument", invalidIdException.getErrorCode());

            List<String> tooManyIds = new ArrayList<>();
            for (int i = 0; i <= 100; i++) {
                tooManyIds.add(new ObjectId().toHexString());
            }
            BatchUpdateAgentSettingsRequest oversizedRequest = request(
                    tooManyIds, AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name(), null, null);
            BizException oversizedException = assertThrows(BizException.class,
                    () -> dataSourceService.batchUpdateAgentSettings(oversizedRequest, userDetail));
            assertEquals("IllegalArgument", oversizedException.getErrorCode());
            verify(dataSourceRepository, never()).count(any(Query.class), eq(userDetail));
        }

        @Test
        void shouldRejectMissingSettingsAndRequiredAgentIds() {
            BatchUpdateAgentSettingsRequest missingSettingsRequest = new BatchUpdateAgentSettingsRequest();
            missingSettingsRequest.setConnectionIds(Collections.singletonList(new ObjectId().toHexString()));
            BizException missingSettingsException = assertThrows(BizException.class,
                    () -> dataSourceService.batchUpdateAgentSettings(missingSettingsRequest, userDetail));
            assertEquals("IllegalArgument", missingSettingsException.getErrorCode());

            BatchUpdateAgentSettingsRequest missingTypeRequest = request(
                    Collections.singletonList(new ObjectId().toHexString()), null, null, null);
            BizException missingTypeException = assertThrows(BizException.class,
                    () -> dataSourceService.batchUpdateAgentSettings(missingTypeRequest, userDetail));
            assertEquals("IllegalArgument", missingTypeException.getErrorCode());

            BatchUpdateAgentSettingsRequest missingManualAgentRequest = request(
                    Collections.singletonList(new ObjectId().toHexString()),
                    AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name(), null, null);
            BizException missingManualAgentException = assertThrows(BizException.class,
                    () -> dataSourceService.batchUpdateAgentSettings(missingManualAgentRequest, userDetail));
            assertEquals("IllegalArgument", missingManualAgentException.getErrorCode());

            BatchUpdateAgentSettingsRequest missingGroupIdRequest = request(
                    Collections.singletonList(new ObjectId().toHexString()),
                    AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name(), null, null);
            BizException missingGroupIdException = assertThrows(BizException.class,
                    () -> dataSourceService.batchUpdateAgentSettings(missingGroupIdRequest, userDetail));
            assertEquals("IllegalArgument", missingGroupIdException.getErrorCode());
            verify(dataSourceRepository, never()).count(any(Query.class), eq(userDetail));
        }

        @Test
        void shouldRejectEditableCountMismatchWithoutLoadingConnectionConfigs() {
            BatchUpdateAgentSettingsRequest request = request(
                    Arrays.asList(new ObjectId().toHexString(), new ObjectId().toHexString()),
                    AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name(), null, null);
            when(dataSourceRepository.count(any(Query.class), eq(userDetail))).thenReturn(1L);

            assertThrows(BizException.class, () -> dataSourceService.batchUpdateAgentSettings(request, userDetail));

            verify(dataSourceRepository, never()).update(any(Query.class), any(Update.class), eq(userDetail));
            verify(dataSourceRepository, never()).findAll(any(Query.class), eq(userDetail));
        }

        @Test
        void shouldFailWhenConcurrentChangesCausePartialUpdate() {
            BatchUpdateAgentSettingsRequest request = request(
                    Arrays.asList(new ObjectId().toHexString(), new ObjectId().toHexString()),
                    AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name(), null, null);
            mockUpdateResult(2, 1);

            assertThrows(BizException.class, () -> dataSourceService.batchUpdateAgentSettings(request, userDetail));
        }

        @Test
        void shouldBlockConflictingBatchBeforeAnyWriteAndUsePolicyProjection() {
            BatchUpdateAgentSettingsRequest request = request(
                    Arrays.asList(new ObjectId().toHexString(), new ObjectId().toHexString()),
                    AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name(), "agent-b", null);
            mockUpdateResult(2, 2);
            ConnectionAgentConflictService checker = (ConnectionAgentConflictService) ReflectionTestUtils.getField(dataSourceService, "connectionAgentConflictService");
            com.tapdata.tm.ds.dto.ConnectionAgentConflictReport report = new com.tapdata.tm.ds.dto.ConnectionAgentConflictReport();
            report.setHasConflicts(true);
            doThrow(new com.tapdata.tm.ds.exception.ConnectionAgentConflictException(report)).when(checker).assertNoConflicts(anyMap(), eq(userDetail));
            assertThrows(com.tapdata.tm.ds.exception.ConnectionAgentConflictException.class,
                    () -> dataSourceService.batchUpdateAgentSettings(request, userDetail));
            verify(dataSourceRepository, never()).update(any(Query.class), any(Update.class), eq(userDetail));
            ArgumentCaptor<Map<String, DataSourceConnectionDto>> changes = ArgumentCaptor.forClass(Map.class);
            verify(checker).assertNoConflicts(changes.capture(), eq(userDetail));
            assertEquals(2, changes.getValue().size());
            assertTrue(changes.getValue().values().stream().allMatch(connection -> "agent-b".equals(connection.getAccessNodeProcessId())));
            ArgumentCaptor<Query> query = ArgumentCaptor.forClass(Query.class);
            verify(dataSourceService).findAllDto(query.capture(), eq(userDetail));
            assertEquals(Set.of("_id", "name", "user_id", "accessNodeType", "accessNodeProcessId", "accessNodeProcessIdList", "priorityProcessId"), query.getValue().getFieldsObject().keySet());
        }

        private BatchUpdateAgentSettingsRequest request(
                List<String> connectionIds,
                String accessNodeType,
                String accessNodeProcessId,
                String priorityProcessId
        ) {
            BatchUpdateAgentSettingsRequest request = new BatchUpdateAgentSettingsRequest();
            request.setRequestId("request-1");
            request.setConnectionIds(connectionIds);
            BatchUpdateAgentSettingsRequest.AgentSettings settings = new BatchUpdateAgentSettingsRequest.AgentSettings();
            settings.setAccessNodeType(accessNodeType);
            settings.setAccessNodeProcessId(accessNodeProcessId);
            settings.setPriorityProcessId(priorityProcessId);
            request.setSettings(settings);
            return request;
        }

        private void mockUpdateResult(long expectedCount, long matchedCount) {
            when(dataSourceRepository.count(any(Query.class), eq(userDetail))).thenReturn(expectedCount);
            UpdateResult updateResult = mock(UpdateResult.class);
            when(updateResult.getMatchedCount()).thenReturn(matchedCount);
            when(dataSourceRepository.update(any(Query.class), any(Update.class), eq(userDetail))).thenReturn(updateResult);
        }
    }

    @Nested
    class RestoreAccessNodeTypeTest{
        DataSourceConnectionDto updateDto;
        DataSourceConnectionDto connectionDto;
        List<String> accessNodeProcessIdList;
        @BeforeEach
        void init() {
            dataSourceService = mock(DataSourceServiceImpl.class);

            updateDto = mock(DataSourceConnectionDto.class);
            connectionDto = mock(DataSourceConnectionDto.class);
            accessNodeProcessIdList = new ArrayList<>();
            accessNodeProcessIdList.add("");

            when(connectionDto.getAccessNodeType()).thenReturn("");
            doNothing().when(updateDto).setAccessNodeType(anyString());
            //doNothing().when(updateDto).setAccessNodeProcessId(anyString());
            doNothing().when(updateDto).setAccessNodeProcessIdList(accessNodeProcessIdList);
            doNothing().when(updateDto).setAccessNodeTypeEmpty(false);

            when(updateDto.isAccessNodeTypeEmpty()).thenReturn(true);

            doCallRealMethod().when(dataSourceService).restoreAccessNodeType(updateDto, connectionDto, accessNodeProcessIdList);
        }
        @Test
        void testNormal() {
            assertDoesNotThrow(() -> dataSourceService.restoreAccessNodeType(updateDto, connectionDto, accessNodeProcessIdList));
            verify(connectionDto, times(1)).getAccessNodeType();
            verify(updateDto, times(1)).setAccessNodeType(anyString());
            //verify(updateDto, times(1)).setAccessNodeProcessId(anyString());
            verify(updateDto, times(1)).setAccessNodeProcessIdList(accessNodeProcessIdList);
            verify(updateDto, times(1)).setAccessNodeTypeEmpty(false);
            verify(updateDto, times(1)).isAccessNodeTypeEmpty();
        }
        @Test
        void testNotIsAccessNodeTypeEmpty() {
            when(updateDto.isAccessNodeTypeEmpty()).thenReturn(false);
            assertDoesNotThrow(() -> dataSourceService.restoreAccessNodeType(updateDto, connectionDto, accessNodeProcessIdList));
            verify(connectionDto, times(0)).getAccessNodeType();
            verify(updateDto, times(0)).setAccessNodeType(anyString());
            //verify(updateDto, times(0)).setAccessNodeProcessId(anyString());
            verify(updateDto, times(0)).setAccessNodeProcessIdList(accessNodeProcessIdList);
            verify(updateDto, times(0)).setAccessNodeTypeEmpty(false);
            verify(updateDto, times(1)).isAccessNodeTypeEmpty();
        }
        @Test
        void testAccessNodeProcessIdListIsEmpty() {
            accessNodeProcessIdList.remove(0);
            assertDoesNotThrow(() -> dataSourceService.restoreAccessNodeType(updateDto, connectionDto, accessNodeProcessIdList));
            verify(connectionDto, times(0)).getAccessNodeType();
            verify(updateDto, times(0)).setAccessNodeType(anyString());
            //verify(updateDto, times(0)).setAccessNodeProcessId(anyString());
            verify(updateDto, times(0)).setAccessNodeProcessIdList(accessNodeProcessIdList);
            verify(updateDto, times(0)).setAccessNodeTypeEmpty(false);
            verify(updateDto, times(1)).isAccessNodeTypeEmpty();
        }

    }
    @Nested
    class Copy{
        DataSourceRepository dataSourceRepository = mock(DataSourceRepository.class);
        DataSourceServiceImpl dataSourceService = new DataSourceServiceImpl(dataSourceRepository);
        WorkerService workerService;
        @BeforeEach
        void before(){
            workerService = mock(WorkerService.class);
            ReflectionTestUtils.setField(dataSourceService,"workerService",workerService);
            ReflectionTestUtils.setField(dataSourceService,"defaultDataDirectoryService",mock(DefaultDataDirectoryService.class));
        }
        @Test
        void test(){
            try(MockedStatic<SettingUtil> settingUtilMockedStatic = Mockito.mockStatic(SettingUtil.class);
                MockedStatic<DataPermissionHelper> dataPermissionHelperMockedStatic = Mockito.mockStatic(DataPermissionHelper.class)){
                settingUtilMockedStatic.when(()->SettingUtil.getValue(anyString(),anyString())).thenReturn("true");
                DataSourceEntity dataSourceEntity = new DataSourceEntity();
                dataSourceEntity.setConfig(new HashMap<>());
                when(dataSourceRepository.findById(any(),any(UserDetail.class))).thenReturn(Optional.of(dataSourceEntity));
                when(dataSourceRepository.save(any(),any())).thenReturn(mock(DataSourceEntity.class));
                dataPermissionHelperMockedStatic.when(()->DataPermissionHelper.convert(any(),any())).thenAnswer(invocationOnMock -> {
                    return null;
                });
                when(workerService.findAvailableAgent(any())).thenReturn(null);
                DataSourceConnectionDto result = dataSourceService.copy(mock(UserDetail.class),new ObjectId().toHexString(),"test");
                Assertions.assertNull(result.getConfig());
            }

        }
    }

    @Nested
    class add{
        DataSourceRepository dataSourceRepository = mock(DataSourceRepository.class);
        DataSourceServiceImpl dataSourceService = mock(DataSourceServiceImpl.class, Answers.CALLS_REAL_METHODS);
        WorkerService workerService;
        @BeforeEach
        void before(){
            workerService = mock(WorkerService.class);
            ReflectionTestUtils.setField(dataSourceService,"workerService",workerService);
            ReflectionTestUtils.setField(dataSourceService,"repository",dataSourceRepository);
            ReflectionTestUtils.setField(dataSourceService,"defaultDataDirectoryService",mock(DefaultDataDirectoryService.class));
        }
        @Test
        void test() {
            UserDataReportService userDataReportService = mock(UserDataReportService.class);
            ReflectionTestUtils.setField(dataSourceService,"userDataReportService",userDataReportService);
            doNothing().when(dataSourceService).beforeSave(any(),any());
            when(dataSourceRepository.save(any(),any())).thenReturn(mock(DataSourceEntity.class));
            DataSourceConnectionDto result = dataSourceService.add(new DataSourceConnectionDto(),mock(UserDetail.class));
            Assertions.assertNull(result.getConfig());
        }
    }


    @Nested
    class AssertProcessNodeTest {
        DataSourceServiceImpl instance;
        String nodeType;
        String accessProcessId;
        Collection<String> processNodeListWithGroup;
        @BeforeEach
        void init() {
            instance = mock(DataSourceServiceImpl.class);
        }
        @Test
        void testNormal() {
            nodeType = AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name();
            accessProcessId = null;
            processNodeListWithGroup = mock(Collection.class);
            doCallRealMethod().when(instance).assertProcessNode(nodeType, accessProcessId, processNodeListWithGroup);
            Assertions.assertDoesNotThrow(() -> instance.assertProcessNode(nodeType, accessProcessId, processNodeListWithGroup));
            verify(processNodeListWithGroup, times(0)).isEmpty();
        }

        @Test
        void testIsGroupManuallyAndAccessProcessIdIsBlank() {
            nodeType = AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name();
            accessProcessId = null;
            processNodeListWithGroup = mock(Collection.class);
            doCallRealMethod().when(instance).assertProcessNode(nodeType, accessProcessId, processNodeListWithGroup);
            Assertions.assertThrows(BizException.class, () -> instance.assertProcessNode(nodeType, accessProcessId, processNodeListWithGroup));
            verify(processNodeListWithGroup, times(0)).isEmpty();
        }
        @Test
        void testIsGroupManuallyButAccessProcessIdNotBlank() {
            nodeType = AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name();
            accessProcessId = "id";
            processNodeListWithGroup = mock(Collection.class);
            doCallRealMethod().when(instance).assertProcessNode(nodeType, accessProcessId, processNodeListWithGroup);
            Assertions.assertDoesNotThrow(() -> instance.assertProcessNode(nodeType, accessProcessId, processNodeListWithGroup));
            verify(processNodeListWithGroup, times(0)).isEmpty();
        }

        @Test
        void testProcessNodeListWithGroupIsEmpty() {
            nodeType = AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name();
            accessProcessId = null;
            processNodeListWithGroup = mock(Collection.class);
            when(processNodeListWithGroup.isEmpty()).thenReturn(true);
            doCallRealMethod().when(instance).assertProcessNode(nodeType, accessProcessId, processNodeListWithGroup);
            Assertions.assertThrows(BizException.class, () -> instance.assertProcessNode(nodeType, accessProcessId, processNodeListWithGroup));
            verify(processNodeListWithGroup, times(1)).isEmpty();
        }

        @Test
        void testProcessNodeListWithGroupNotEmpty() {
            nodeType = AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name();
            accessProcessId = null;
            processNodeListWithGroup = mock(Collection.class);
            when(processNodeListWithGroup.isEmpty()).thenReturn(false);
            doCallRealMethod().when(instance).assertProcessNode(nodeType, accessProcessId, processNodeListWithGroup);
            Assertions.assertDoesNotThrow( () -> instance.assertProcessNode(nodeType, accessProcessId, processNodeListWithGroup));
            verify(processNodeListWithGroup, times(1)).isEmpty();
        }
    }

    @Nested
    @DisplayName("Method flushDatabaseMetadataInstanceLastUpdate test")
    class flushDatabaseMetadataInstanceLastUpdateTest {

        private DataSourceRepository dataSourceRepository;

        private MetadataInstancesService metadataInstancesService;
        private UserDetail userDetail;
        private long time;
        private String connectionId;

        @BeforeEach
        void setUp() {
            dataSourceRepository = mock(DataSourceRepository.class);
            metadataInstancesService = mock(MetadataInstancesService.class);
            dataSourceService = spy(new DataSourceServiceImpl(dataSourceRepository));
            ReflectionTestUtils.setField(dataSourceService,"metadataInstancesService",metadataInstancesService);
            userDetail = mock(UserDetail.class);
            time = new Date().getTime();
            connectionId = new ObjectId().toHexString();
        }

        @Test
        @DisplayName("test main process")
        void testMainProcess() {
            try (
                    MockedStatic<MetaDataBuilderUtils> metaDataBuilderUtilsMockedStatic = mockStatic(MetaDataBuilderUtils.class)
            ){
                DataSourceConnectionDto dataSourceConnectionDto = new DataSourceConnectionDto();
                doReturn(dataSourceConnectionDto).when(dataSourceService).findById(any(ObjectId.class), eq(userDetail));
                String qualifiedName = "test-qualified-name";
                metaDataBuilderUtilsMockedStatic.when(() -> MetaDataBuilderUtils.generateQualifiedName(MetaType.database.name(), dataSourceConnectionDto, null)).thenReturn(qualifiedName);
                assertDoesNotThrow(() -> dataSourceService.flushDatabaseMetadataInstanceLastUpdate("finished", connectionId, time, userDetail));
                verify(metadataInstancesService, times(1)).update(any(Query.class), any(Update.class), eq(userDetail));
            }

        }

        @Test
        @DisplayName("test field status is not finished")
        void testFieldStatusNotFinished() {
            assertDoesNotThrow(()->dataSourceService.flushDatabaseMetadataInstanceLastUpdate("loading", connectionId, time, userDetail));

            verify(dataSourceRepository, never()).update(any(Query.class), any(Update.class), eq(userDetail));
        }

        @Test
        @DisplayName("test input null field status")
        void testInputNullFieldStatus() {
            assertDoesNotThrow(()->dataSourceService.flushDatabaseMetadataInstanceLastUpdate(null, connectionId, time, userDetail));

            verify(dataSourceRepository, never()).update(any(Query.class), any(Update.class), eq(userDetail));
        }

        @Test
        @DisplayName("test input empty/null connectionId")
        void testInputEmptyConnectionId() {
            assertDoesNotThrow(() -> dataSourceService.flushDatabaseMetadataInstanceLastUpdate("finished", "", time, userDetail));
            assertDoesNotThrow(() -> dataSourceService.flushDatabaseMetadataInstanceLastUpdate("finished", null, time, userDetail));

            verify(dataSourceRepository, never()).update(any(Query.class), any(Update.class), eq(userDetail));
        }

        @Test
        @DisplayName("test input null, 0L, negative lastUpdate")
        void testInputInvalidLastUpdate() {
            assertDoesNotThrow(() -> dataSourceService.flushDatabaseMetadataInstanceLastUpdate("finished", connectionId, -1L, userDetail));
            assertDoesNotThrow(() -> dataSourceService.flushDatabaseMetadataInstanceLastUpdate("finished", connectionId, 0L, userDetail));
            assertDoesNotThrow(() -> dataSourceService.flushDatabaseMetadataInstanceLastUpdate("finished", connectionId, null, userDetail));

            verify(dataSourceRepository, never()).update(any(Query.class), any(Update.class), eq(userDetail));
        }

        @Test
        @DisplayName("test input null userDetail")
        void inputNullUserDetail() {
            assertDoesNotThrow(() -> dataSourceService.flushDatabaseMetadataInstanceLastUpdate("finished", connectionId, time, null));

            verify(dataSourceRepository, never()).update(any(Query.class), any(Update.class), eq(userDetail));
        }

        @Test
        @DisplayName("test findById return null")
        void testFindByIdReturnNull() {
            doReturn(null).when(dataSourceService).findById(any(ObjectId.class), eq(userDetail));
            assertDoesNotThrow(() -> dataSourceService.flushDatabaseMetadataInstanceLastUpdate("finished", connectionId, time, null));
            verify(dataSourceRepository, never()).update(any(Query.class), any(Update.class), eq(userDetail));
        }
    }

    @Nested
    @DisplayName("Method hiddenMqPasswd test")
    class hiddenMqPasswdTest {
        private DataSourceServiceImpl dataSourceService;
        private DataSourceRepository dataSourceRepository;

        @BeforeEach
        void setUp() {
            dataSourceRepository = mock(DataSourceRepository.class);
            dataSourceService = spy(new DataSourceServiceImpl(dataSourceRepository));
        }

        @Test
        void testHiddenMqPasswd_NullOrEmpty() {
            DataSourceConnectionDto dto = null;
            doReturn(false).when(dataSourceService).isAgentReq();
            dataSourceService.hiddenMqPasswd(dto);

            dto = new DataSourceConnectionDto();
            dataSourceService.hiddenMqPasswd(dto);
            Assertions.assertNull(dto.getConfig(), "Config should be null when DataSourceConnectionDto is empty");

            dto.setConfig(new HashMap<>());
            dataSourceService.hiddenMqPasswd(dto);
            Assertions.assertTrue(dto.getConfig().isEmpty(), "Config should be empty when DataSourceConnectionDto is empty");
        }
        @Test
        void testHiddenMqPasswd_WithMongoUri() {
            String originalUri = "mongodb://user:password@localhost:27017/db";
            Map<String, Object> config = new HashMap<>();
            config.put("uri", originalUri);

            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setConfig(config);
            dto.setDatabase_type("mongo");
            doReturn(false).when(dataSourceService).isAgentReq();
            dataSourceService.hiddenMqPasswd(dto);

            Assertions.assertEquals("mongodb://user:******@localhost:27017/db", dto.getConfig().get("uri"),
                    "MongoDB URI password should be masked");
        }

        @Test
        void testHiddenMqPasswd_WithMongoAtlasUri() {
            String originalUri = "mongodb+srv://tapdata:123456@test/test";
            Map<String, Object> config = new HashMap<>();
            config.put("uri", originalUri);

            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setConfig(config);
            dto.setDatabase_type("mongo");
            doReturn(false).when(dataSourceService).isAgentReq();
            dataSourceService.hiddenMqPasswd(dto);

            Assertions.assertEquals("mongodb+srv://tapdata:******@test/test", dto.getConfig().get("uri"),
                    "MongoDB URI password should be masked");
        }

        @Test
        void testHiddenMqPasswd_WithMongoAtlasUriError() {
            String originalUri = "test";
            Map<String, Object> config = new HashMap<>();
            config.put("uri", originalUri);

            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setConfig(config);
            dto.setDatabase_type("mongo");
            doReturn(false).when(dataSourceService).isAgentReq();
            dataSourceService.hiddenMqPasswd(dto);

            Assertions.assertEquals("test", dto.getConfig().get("uri"),
                    "MongoDB URI password should be masked");
        }

        @Test
        void malformedMongoUriDoesNotWriteCredentialsToLogs() {
            DataSourceConnectionDto connection = new DataSourceConnectionDto();
            connection.setDatabase_type("mongodb");
            connection.setConfig(new HashMap<>(Map.of("uri", "not-mongodb://user:synthetic-uri-value@localhost")));
            Logger logger = (Logger) LoggerFactory.getLogger(DataSourceServiceImpl.class);
            ListAppender<ILoggingEvent> events = new ListAppender<>();
            events.start();
            logger.addAppender(events);
            try {
                dataSourceService.hiddenMqPasswd(connection);

                assertTrue(events.list.stream().anyMatch(event -> event.getFormattedMessage().contains("Parse")));
                assertFalse(events.list.stream().anyMatch(event -> event.getFormattedMessage().contains("synthetic-uri-value")));
            } finally {
                logger.detachAppender(events);
                events.stop();
            }
        }

        @Test
        @DisplayName("test hiddenMqPasswd with passwordTag containing password field")
        void testHiddenMqPasswd_WithPasswordTag() {
            Map<String, Object> config = new HashMap<>();
            config.put("password", "secret123");
            config.put("mqPassword", "mqSecret456");
            config.put("username", "admin");

            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setConfig(config);
            dto.setDatabase_type("mysql");
            dto.setPasswordTag(new HashSet<>(Arrays.asList("password", "mqPassword")));
            doReturn(false).when(dataSourceService).isAgentReq();

            dataSourceService.hiddenMqPasswd(dto);

            Assertions.assertNull(dto.getConfig().get("password"), "password should be nullified");
            Assertions.assertNull(dto.getConfig().get("mqPassword"), "mqPassword should be nullified");
            Assertions.assertEquals("admin", dto.getConfig().get("username"), "username should remain unchanged");
        }

        @Test
        @DisplayName("test hiddenMqPasswd with empty passwordTag does not nullify")
        void testHiddenMqPasswd_WithEmptyPasswordTag() {
            Map<String, Object> config = new HashMap<>();
            config.put("password", "secret123");
            config.put("mqPassword", "mqSecret456");

            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setConfig(config);
            dto.setDatabase_type("mysql");
            dto.setPasswordTag(Collections.emptySet());
            doReturn(false).when(dataSourceService).isAgentReq();

            dataSourceService.hiddenMqPasswd(dto);

            Assertions.assertEquals("secret123", dto.getConfig().get("password"), "password should NOT be nullified when passwordTag is empty");
            Assertions.assertEquals("mqSecret456", dto.getConfig().get("mqPassword"), "mqPassword should NOT be nullified when passwordTag is empty");
        }

        @Test
        @DisplayName("test hiddenMqPasswd with null passwordTag does not nullify")
        void testHiddenMqPasswd_WithNullPasswordTag() {
            Map<String, Object> config = new HashMap<>();
            config.put("password", "secret123");
            config.put("mqPassword", "mqSecret456");

            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setConfig(config);
            dto.setDatabase_type("mysql");
            dto.setPasswordTag(null);
            doReturn(false).when(dataSourceService).isAgentReq();

            dataSourceService.hiddenMqPasswd(dto);

            Assertions.assertEquals("secret123", dto.getConfig().get("password"), "password should NOT be nullified when passwordTag is null");
            Assertions.assertEquals("mqSecret456", dto.getConfig().get("mqPassword"), "mqPassword should NOT be nullified when passwordTag is null");
        }

        @Test
        @DisplayName("test hiddenMqPasswd with passwordTag field not in config")
        void testHiddenMqPasswd_PasswordTagFieldNotInConfig() {
            Map<String, Object> config = new HashMap<>();
            config.put("password", "secret123");
            config.put("username", "admin");

            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setConfig(config);
            dto.setDatabase_type("mysql");
            // "sslPassword" is in passwordTag but not in config - should not cause error
            dto.setPasswordTag(new HashSet<>(Arrays.asList("password", "sslPassword")));
            doReturn(false).when(dataSourceService).isAgentReq();

            Assertions.assertDoesNotThrow(() -> dataSourceService.hiddenMqPasswd(dto));
            Assertions.assertNull(dto.getConfig().get("password"), "password should be nullified");
            Assertions.assertEquals("admin", dto.getConfig().get("username"), "username should remain unchanged");
        }

        @Test
        @DisplayName("test hiddenMqPasswd with passwordTag and mongo uri combined")
        void testHiddenMqPasswd_WithPasswordTagAndMongoUri() {
            String originalUri = "mongodb://user:password@localhost:27017/db";
            Map<String, Object> config = new HashMap<>();
            config.put("password", "secret123");
            config.put("uri", originalUri);

            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setConfig(config);
            dto.setDatabase_type("mongo");
            dto.setPasswordTag(new HashSet<>(Collections.singletonList("password")));
            doReturn(false).when(dataSourceService).isAgentReq();

            dataSourceService.hiddenMqPasswd(dto);

            Assertions.assertNull(dto.getConfig().get("password"), "password should be nullified by passwordTag");
            Assertions.assertEquals("mongodb://user:******@localhost:27017/db", dto.getConfig().get("uri"),
                    "MongoDB URI password should be masked");
        }

        @Test
        @DisplayName("test hiddenMqPasswd when isAgentReq returns true")
        void testHiddenMqPasswd_IsAgentReq() {
            Map<String, Object> config = new HashMap<>();
            config.put("password", "secret123");

            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setConfig(config);
            dto.setDatabase_type("mysql");
            dto.setPasswordTag(new HashSet<>(Collections.singletonList("password")));
            doReturn(true).when(dataSourceService).isAgentReq();

            dataSourceService.hiddenMqPasswd(dto);

            Assertions.assertEquals("secret123", dto.getConfig().get("password"),
                    "password should NOT be nullified when isAgentReq returns true");
        }
    }
    @Nested
    @DisplayName("Method sendTestConnection test")
    class sendTestConnectionTest{
        private DataSourceServiceImpl dataSourceService;
        private DataSourceRepository dataSourceRepository;
        private WorkerService workerService;
        private AgentGroupService agentGroupService;
        private MessageQueueService messageQueueService;

        @BeforeEach
        void setUp() {
            dataSourceRepository = mock(DataSourceRepository.class);
            workerService = mock(WorkerService.class);
            agentGroupService = mock(AgentGroupService.class);
            messageQueueService = mock(MessageQueueService.class);
            dataSourceService = spy(new DataSourceServiceImpl(dataSourceRepository));
            ReflectionTestUtils.setField(dataSourceService, "workerService", workerService);
            ReflectionTestUtils.setField(dataSourceService, "agentGroupService", agentGroupService);
            ReflectionTestUtils.setField(dataSourceService, "messageQueueService", messageQueueService);
        }
        @Test
        void test_MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP(){
            DataSourceConnectionDto connectionDto = new DataSourceConnectionDto();
            connectionDto.setName("test");
            connectionDto.setAccessNodeType("MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP");
            connectionDto.setPriorityProcessId("work_2");
            List<Worker> workers = new ArrayList<>();
            Worker worker1 = new Worker();
            worker1.setProcessId("work_1");
            Worker worker2 = new Worker();
            worker2.setProcessId("work_2");
            workers.add(worker1);
            workers.add(worker2);
            when(workerService.findAvailableAgentByAccessNode(any(),any())).thenReturn(workers);
            doAnswer(invocationOnMock -> {
                MessageQueueDto queueDto = invocationOnMock.getArgument(0);
                Assertions.assertEquals("work_2",queueDto.getReceiver());
                return null;
            }).when(messageQueueService).sendMessage(any());
            dataSourceService.sendTestConnection(connectionDto,true,true,mock(UserDetail.class));
        }

        @Test
        void test_MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP_PriorityProcessWorkIsInaction(){
            DataSourceConnectionDto connectionDto = new DataSourceConnectionDto();
            connectionDto.setName("test");
            connectionDto.setAccessNodeType("MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP");
            connectionDto.setPriorityProcessId("work_2");
            List<Worker> workers = new ArrayList<>();
            Worker worker1 = new Worker();
            worker1.setProcessId("work_1");
            workers.add(worker1);
            when(workerService.findAvailableAgentByAccessNode(any(),any())).thenReturn(workers);
            doAnswer(invocationOnMock -> {
                MessageQueueDto queueDto = invocationOnMock.getArgument(0);
                Assertions.assertEquals("work_1",queueDto.getReceiver());
                return null;
            }).when(messageQueueService).sendMessage(any());
            dataSourceService.sendTestConnection(connectionDto,true,true,mock(UserDetail.class));
        }



        @Test
        void test_MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP_PriorityProcessIdIsNull(){
            DataSourceConnectionDto connectionDto = new DataSourceConnectionDto();
            connectionDto.setName("test");
            connectionDto.setAccessNodeType("MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP");
            List<Worker> workers = new ArrayList<>();
            Worker worker1 = new Worker();
            worker1.setProcessId("work_1");
            Worker worker2 = new Worker();
            worker2.setProcessId("work_2");
            workers.add(worker1);
            workers.add(worker2);
            when(workerService.findAvailableAgentByAccessNode(any(),any())).thenReturn(workers);
            doAnswer(invocationOnMock -> {
                MessageQueueDto queueDto = invocationOnMock.getArgument(0);
                Assertions.assertEquals("work_1",queueDto.getReceiver());
                return null;
            }).when(messageQueueService).sendMessage(any());
            dataSourceService.sendTestConnection(connectionDto,true,true,mock(UserDetail.class));
        }
    }


    @Nested
    class UpdatePartialSchemaTest {
        DataSourceRepository dataSourceRepository;
        MetadataInstancesService metadataInstancesService;
        UserDetail userDetail;

        Long lastUpdate;
        String connId = "test-conn-id";
        String loadFieldsStatus = "finished";
        String fromSchemaVersion = "test-from-version";
        String toSchemaVersion = "test-to-version";

        @BeforeEach
        void setUp() {
            dataSourceRepository = mock(DataSourceRepository.class);
            metadataInstancesService = mock(MetadataInstancesService.class);
            dataSourceService = spy(new DataSourceServiceImpl(dataSourceRepository));
            ReflectionTestUtils.setField(dataSourceService, "metadataInstancesService", metadataInstancesService);
            userDetail = mock(UserDetail.class);
            lastUpdate = System.currentTimeMillis();
        }

        @Test
        void testUnChangeConnection() {
            String filters = null;
            doAnswer(invocation -> {
                Document doc = invocation.<Query>getArgument(0).getQueryObject();
                assertEquals(connId, doc.getString("_id"));
                assertEquals(fromSchemaVersion, doc.getString(DataSourceConnectionDto.FIELD_SCHEMA_VERSION));

                doc = invocation.<Update>getArgument(1).getUpdateObject().get("$set", Document.class);
                assertEquals(toSchemaVersion, doc.getString(DataSourceConnectionDto.FIELD_SCHEMA_VERSION));
                assertEquals(lastUpdate, doc.getLong(DataSourceConnectionDto.FIELD_LAST_UPDATE));
                assertEquals(loadFieldsStatus, doc.getString(DataSourceConnectionDto.FIELD_LOAD_FIELDS_STATUS));
                return null;
            }).when(dataSourceRepository).findAndModify(any(Query.class), any(Update.class), eq(userDetail));

            // 没更新到连接时，不更新模型状态
            long count = dataSourceService.updatePartialSchema(connId, loadFieldsStatus, lastUpdate, fromSchemaVersion, toSchemaVersion, filters, userDetail);
            assertEquals(0, count);
        }

        @Test
        void testChangeConnectionAndNullFilter() {
            String filters = null;

            DataSourceEntity dataSourceEntity = mock(DataSourceEntity.class);
            when(dataSourceRepository.findAndModify(any(Query.class), any(Update.class), eq(userDetail))).thenReturn(dataSourceEntity);

            UpdateResult updateResult = mock(UpdateResult.class);
            doAnswer(invocation -> {
                Document doc = invocation.<Query>getArgument(0).getQueryObject();
                assertEquals(connId, doc.getString("source._id"));
                assertEquals("{\"$ne\": true}", doc.get("is_deleted", Document.class).toJson());
                assertEquals(MetaType.table, doc.get("meta_type"));
                assertEquals(SourceTypeEnum.SOURCE, doc.get("sourceType"));
                assertEquals(fromSchemaVersion, doc.getString("source." + DataSourceConnectionDto.FIELD_SCHEMA_VERSION));

                doc = invocation.<Update>getArgument(1).getUpdateObject().get("$set", Document.class);
                assertEquals(toSchemaVersion, doc.getString("source." + DataSourceConnectionDto.FIELD_SCHEMA_VERSION));
                assertEquals(lastUpdate, doc.getLong(DataSourceConnectionDto.FIELD_LAST_UPDATE));
                return updateResult;
            }).when(metadataInstancesService).updateMany(any(Query.class), any(Update.class));

            long count = dataSourceService.updatePartialSchema(connId, loadFieldsStatus, lastUpdate, fromSchemaVersion, toSchemaVersion, filters, userDetail);
            assertEquals(1, count);
        }

        @Test
        void testChangeConnectionAndNotNullFilter() {
            String filters = "test-filter";

            DataSourceEntity dataSourceEntity = mock(DataSourceEntity.class);
            when(dataSourceRepository.findAndModify(any(Query.class), any(Update.class), eq(userDetail))).thenReturn(dataSourceEntity);

            UpdateResult updateResult = mock(UpdateResult.class);
            when(updateResult.getModifiedCount()).thenReturn(1L);
            doAnswer(invocation -> {
                Document doc = invocation.<Query>getArgument(0).getQueryObject();
                assertEquals(connId, doc.getString("source._id"));
                assertEquals("{\"$ne\": true}", doc.get("is_deleted", Document.class).toJson());
                assertEquals(MetaType.table, doc.get("meta_type"));
                assertEquals(SourceTypeEnum.SOURCE, doc.get("sourceType"));
                assertEquals(fromSchemaVersion, doc.getString("source." + DataSourceConnectionDto.FIELD_SCHEMA_VERSION));
                assertEquals("{\"$nin\": [\"" + filters + "\"]}", doc.get("name", Document.class).toJson());

                doc = invocation.<Update>getArgument(1).getUpdateObject().get("$set", Document.class);
                assertEquals(toSchemaVersion, doc.getString("source." + DataSourceConnectionDto.FIELD_SCHEMA_VERSION));
                assertEquals(lastUpdate, doc.getLong(DataSourceConnectionDto.FIELD_LAST_UPDATE));
                return updateResult;
            }).when(metadataInstancesService).updateMany(any(Query.class), any(Update.class));

            long count = dataSourceService.updatePartialSchema(connId, loadFieldsStatus, lastUpdate, fromSchemaVersion, toSchemaVersion, filters, userDetail);
            assertEquals(2, count);
        }

        @Test
        void testChangeConnectionAndNotMultiFilter() {
            String filters = "test-filter1,test-filter2";

            DataSourceEntity dataSourceEntity = mock(DataSourceEntity.class);
            when(dataSourceRepository.findAndModify(any(Query.class), any(Update.class), eq(userDetail))).thenReturn(dataSourceEntity);

            UpdateResult updateResult = mock(UpdateResult.class);
            when(updateResult.getModifiedCount()).thenReturn(1L);
            doAnswer(invocation -> {
                Document doc = invocation.<Query>getArgument(0).getQueryObject();
                assertEquals(connId, doc.getString("source._id"));
                assertEquals("{\"$ne\": true}", doc.get("is_deleted", Document.class).toJson());
                assertEquals(MetaType.table, doc.get("meta_type"));
                assertEquals(SourceTypeEnum.SOURCE, doc.get("sourceType"));
                assertEquals(fromSchemaVersion, doc.getString("source." + DataSourceConnectionDto.FIELD_SCHEMA_VERSION));
                assertEquals("{\"$nin\": [\"" + String.join("\", \"", filters.split(",")) + "\"]}", doc.get("name", Document.class).toJson());

                doc = invocation.<Update>getArgument(1).getUpdateObject().get("$set", Document.class);
                assertEquals(toSchemaVersion, doc.getString("source." + DataSourceConnectionDto.FIELD_SCHEMA_VERSION));
                assertEquals(lastUpdate, doc.getLong(DataSourceConnectionDto.FIELD_LAST_UPDATE));
                return updateResult;
            }).when(metadataInstancesService).updateMany(any(Query.class), any(Update.class));

            long count = dataSourceService.updatePartialSchema(connId, loadFieldsStatus, lastUpdate, fromSchemaVersion, toSchemaVersion, filters, userDetail);
            assertEquals(2, count);
        }
    }

    @Nested
    @DisplayName("LoadPartTablesByName Tests")
    class LoadPartTablesByNameTest {
        private DataSourceServiceImpl dataSourceService;
        private MetadataInstancesService metadataInstancesService;
        private DataSourceDefinitionService dataSourceDefinitionService;
        private UserDetail userDetail;
        private String connectionId;
        private List<String> tables;
        private DataSourceConnectionDto connectionDto;
        private DataSourceDefinitionDto definitionDto;
        private MetadataInstancesDto databaseModel;

        @BeforeEach
        void setUp() {
            dataSourceService = mock(DataSourceServiceImpl.class);
            metadataInstancesService = mock(MetadataInstancesService.class);
            dataSourceDefinitionService = mock(DataSourceDefinitionService.class);
            userDetail = new UserDetail("6393f084c162f518b18165c3", "customerId", "username", "password", "customerType",
                    "accessCode", false, false, false, false, Arrays.asList(new SimpleGrantedAuthority("role")));
            connectionId = "507f1f77bcf86cd799439011";
            tables = Arrays.asList("table1", "table2", "table3");

            connectionDto = new DataSourceConnectionDto();
            connectionDto.setId(new ObjectId(connectionId));
            connectionDto.setDatabase_type("mysql");

            definitionDto = new DataSourceDefinitionDto();
            definitionDto.setExpression("test_expression");

            databaseModel = new MetadataInstancesDto();
            databaseModel.setId(new ObjectId());

            // Set up mocks using reflection
            ReflectionTestUtils.setField(dataSourceService, "metadataInstancesService", metadataInstancesService);
            ReflectionTestUtils.setField(dataSourceService, "dataSourceDefinitionService", dataSourceDefinitionService);

            // Mock the real method call
            doCallRealMethod().when(dataSourceService).loadPartTablesByName(anyString(), anyList(), any(UserDetail.class));
        }

        @Test
        @DisplayName("Should return early when connection not found")
        void testLoadPartTablesByName_ConnectionNotFound() {
            // Given
            when(dataSourceService.findById(any(ObjectId.class))).thenReturn(null);

            // When
            dataSourceService.loadPartTablesByName(connectionId, tables, userDetail);

            // Then
            verify(dataSourceService).findById(any(ObjectId.class));
            verify(dataSourceDefinitionService, never()).getByDataSourceType(anyString(), any(UserDetail.class));
            verify(metadataInstancesService, never()).findAllDto(any(Query.class), any(UserDetail.class));
        }

        @Test
        @DisplayName("Should return early when definition not found")
        void testLoadPartTablesByName_DefinitionNotFound() {
            // Given
            when(dataSourceService.findById(any(ObjectId.class))).thenReturn(connectionDto);
            when(dataSourceDefinitionService.getByDataSourceType(anyString(), any(UserDetail.class))).thenReturn(null);

            // When
            dataSourceService.loadPartTablesByName(connectionId, tables, userDetail);

            // Then
            verify(dataSourceService).findById(any(ObjectId.class));
            verify(dataSourceDefinitionService).getByDataSourceType("mysql", userDetail);
            verify(dataSourceService, never()).getDatabaseModelId(anyString(), any(UserDetail.class));
        }

        @Test
        @DisplayName("Should return early when database model ID is blank")
        void testLoadPartTablesByName_DatabaseModelIdBlank() {
            // Given
            when(dataSourceService.findById(any(ObjectId.class))).thenReturn(connectionDto);
            when(dataSourceDefinitionService.getByDataSourceType(anyString(), any(UserDetail.class))).thenReturn(definitionDto);
            when(dataSourceService.getDatabaseModelId(anyString(), any(UserDetail.class))).thenReturn("");

            // When
            dataSourceService.loadPartTablesByName(connectionId, tables, userDetail);

            // Then
            verify(dataSourceService).findById(any(ObjectId.class));
            verify(dataSourceDefinitionService).getByDataSourceType("mysql", userDetail);
            verify(dataSourceService).getDatabaseModelId(connectionId, userDetail);
            verify(metadataInstancesService, never()).findAllDto(any(Query.class), any(UserDetail.class));
        }

        @Test
        @DisplayName("Should send test connection for all tables when no existing metadata found")
        void testLoadPartTablesByName_NoExistingMetadata() {
            // Given
            when(dataSourceService.findById(any(ObjectId.class))).thenReturn(connectionDto);
            when(dataSourceDefinitionService.getByDataSourceType(anyString(), any(UserDetail.class))).thenReturn(definitionDto);
            when(dataSourceService.getDatabaseModelId(anyString(), any(UserDetail.class))).thenReturn("databaseModelId123");
            when(metadataInstancesService.findAllDto(any(Query.class), any(UserDetail.class))).thenReturn(Collections.emptyList());
            doNothing().when(dataSourceService).sendTestConnection(any(DataSourceConnectionDto.class), anyBoolean(), anyBoolean(), anyString(), any(UserDetail.class));

            // When
            dataSourceService.loadPartTablesByName(connectionId, tables, userDetail);

            // Then
            verify(dataSourceService).findById(any(ObjectId.class));
            verify(dataSourceDefinitionService).getByDataSourceType("mysql", userDetail);
            verify(dataSourceService).getDatabaseModelId(connectionId, userDetail);
            verify(metadataInstancesService).findAllDto(argThat(query -> {
                Document queryObject = query.getQueryObject();
                return queryObject.containsKey("source._id") &&
                       queryObject.get("source._id").equals(connectionId) &&
                       queryObject.containsKey("sourceType") &&
                       queryObject.get("sourceType").equals("SOURCE") &&
                       queryObject.containsKey("original_name");
            }), eq(userDetail));
            verify(dataSourceService).sendTestConnection(eq(connectionDto), eq(true), eq(true), eq("table1,table2,table3"), eq(userDetail));
        }

        @Test
        @DisplayName("Should send test connection only for missing tables when some metadata exists")
        void testLoadPartTablesByName_PartialExistingMetadata() {
            // Given
            List<MetadataInstancesDto> existingMetadata = new ArrayList<>();
            MetadataInstancesDto existingTable1 = new MetadataInstancesDto();
            existingTable1.setOriginalName("table1");
            existingMetadata.add(existingTable1);

            when(dataSourceService.findById(any(ObjectId.class))).thenReturn(connectionDto);
            when(dataSourceDefinitionService.getByDataSourceType(anyString(), any(UserDetail.class))).thenReturn(definitionDto);
            when(dataSourceService.getDatabaseModelId(anyString(), any(UserDetail.class))).thenReturn("databaseModelId123");
            when(metadataInstancesService.findAllDto(any(Query.class), any(UserDetail.class))).thenReturn(existingMetadata);
            doNothing().when(dataSourceService).sendTestConnection(any(DataSourceConnectionDto.class), anyBoolean(), anyBoolean(), anyString(), any(UserDetail.class));

            // When
            dataSourceService.loadPartTablesByName(connectionId, tables, userDetail);

            // Then
            verify(dataSourceService).sendTestConnection(eq(connectionDto), eq(true), eq(true), eq("table2,table3"), eq(userDetail));
        }

        @Test
        @DisplayName("Should not send test connection when all tables already exist")
        void testLoadPartTablesByName_AllTablesExist() {
            // Given
            List<MetadataInstancesDto> existingMetadata = new ArrayList<>();
            for (String tableName : tables) {
                MetadataInstancesDto metadata = new MetadataInstancesDto();
                metadata.setOriginalName(tableName);
                existingMetadata.add(metadata);
            }

            when(dataSourceService.findById(any(ObjectId.class))).thenReturn(connectionDto);
            when(dataSourceDefinitionService.getByDataSourceType(anyString(), any(UserDetail.class))).thenReturn(definitionDto);
            when(dataSourceService.getDatabaseModelId(anyString(), any(UserDetail.class))).thenReturn("databaseModelId123");
            when(metadataInstancesService.findAllDto(any(Query.class), any(UserDetail.class))).thenReturn(existingMetadata);

            // When
            dataSourceService.loadPartTablesByName(connectionId, tables, userDetail);

            // Then
            verify(dataSourceService, never()).sendTestConnection(any(DataSourceConnectionDto.class), anyBoolean(), anyBoolean(), anyString(), any(UserDetail.class));
        }

        @Test
        @DisplayName("Should handle empty table list")
        void testLoadPartTablesByName_EmptyTableList() {
            // Given
            List<String> emptyTables = Collections.emptyList();
            when(dataSourceService.findById(any(ObjectId.class))).thenReturn(connectionDto);
            when(dataSourceDefinitionService.getByDataSourceType(anyString(), any(UserDetail.class))).thenReturn(definitionDto);
            when(dataSourceService.getDatabaseModelId(anyString(), any(UserDetail.class))).thenReturn("databaseModelId123");
            when(metadataInstancesService.findAllDto(any(Query.class), any(UserDetail.class))).thenReturn(Collections.emptyList());

            // When
            dataSourceService.loadPartTablesByName(connectionId, emptyTables, userDetail);

            // Then
            verify(metadataInstancesService).findAllDto(any(Query.class), eq(userDetail));
            verify(dataSourceService, never()).sendTestConnection(any(DataSourceConnectionDto.class), anyBoolean(), anyBoolean(), anyString(), any(UserDetail.class));
        }


        @Test
        @DisplayName("Should handle case where getDatabaseModelId returns null")
        void testLoadPartTablesByName_DatabaseModelIdNull() {
            // Given
            when(dataSourceService.findById(any(ObjectId.class))).thenReturn(connectionDto);
            when(dataSourceDefinitionService.getByDataSourceType(anyString(), any(UserDetail.class))).thenReturn(definitionDto);
            when(dataSourceService.getDatabaseModelId(anyString(), any(UserDetail.class))).thenReturn(null);

            // When
            dataSourceService.loadPartTablesByName(connectionId, tables, userDetail);

            // Then
            verify(dataSourceService).getDatabaseModelId(connectionId, userDetail);
            verify(metadataInstancesService, never()).findAllDto(any(Query.class), any(UserDetail.class));
            verify(dataSourceService, never()).sendTestConnection(any(DataSourceConnectionDto.class), anyBoolean(), anyBoolean(), anyString(), any(UserDetail.class));
        }


    }

    @Nested
    @DisplayName("BatchImport with ImportModeEnum Tests")
    class BatchImportWithImportModeTest {
        private List<DataSourceConnectionDto> connectionDtos;
        private UserDetail user;
        private com.tapdata.tm.commons.task.dto.ImportModeEnum importMode;
        private DataSourceConnectionDto connectionDto;
        private DataSourceConnectionDto existingConnection;
        private AgentGroupService agentGroupService;
        private ExternalStorageService externalStorageService;

        @BeforeEach
        void setUp() {
            dataSourceService = spy(new DataSourceServiceImpl(mock(DataSourceRepository.class)));
            connectionDtos = new ArrayList<>();
            user = mock(UserDetail.class);
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.REPLACE;

            // Setup connection DTO
            connectionDto = new DataSourceConnectionDto();
            connectionDto.setId(new ObjectId("662877df9179877be8b37075"));
            connectionDto.setName("test_connection");
            connectionDto.setDatabase_type("mysql");
            connectionDtos.add(connectionDto);

            // Setup existing connection
            existingConnection = new DataSourceConnectionDto();
            existingConnection.setId(new ObjectId("662877df9179877be8b37076"));
            existingConnection.setName("test_connection");

            // Mock services
            agentGroupService = mock(AgentGroupService.class);
            externalStorageService = mock(ExternalStorageService.class);

            ReflectionTestUtils.setField(dataSourceService, "agentGroupService", agentGroupService);
            ReflectionTestUtils.setField(dataSourceService, "externalStorageService", externalStorageService);
            // overwrite import may load the existing connection to restore masked secrets
            doReturn(null).when(dataSourceService).findById(any(ObjectId.class), eq(user));
        }

        @Test
        @DisplayName("test batchImport with REPLACE mode - existing connection")
        void testBatchImportReplaceModeWithExistingConnection() {
            // Setup
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.REPLACE;

            doReturn(existingConnection).when(dataSourceService).findOne(any(Query.class), eq(user));
            doReturn(connectionDto).when(dataSourceService).importSave(connectionDto, user);
            doNothing().when(agentGroupService).importAgentInfo(connectionDto);

            // Execute
            Map<String, DataSourceConnectionDto> result = dataSourceService.batchImport(connectionDtos, user, importMode);

            // Verify
            assertNotNull(result);
            assertEquals(1, result.size());
            assertTrue(result.containsKey("662877df9179877be8b37075"));

            // Verify that the connection ID was replaced with existing ID
            assertEquals(existingConnection.getId(), connectionDto.getId());
            verify(dataSourceService, times(1)).importSave(connectionDto, user);
            verify(agentGroupService, times(1)).importAgentInfo(connectionDto);
        }

        @Test
        @DisplayName("test batchImport with REPLACE mode - no existing connection")
        void testBatchImportReplaceModeNoExistingConnection() {
            // Setup
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.REPLACE;

            doReturn(null).when(dataSourceService).findOne(any(Query.class), eq(user));
            doReturn(connectionDto).when(dataSourceService).handleImportAsCopyConnection(connectionDto, user);

            // Execute
            Map<String, DataSourceConnectionDto> result = dataSourceService.batchImport(connectionDtos, user, importMode);

            // Verify
            assertNotNull(result);
            assertEquals(1, result.size());
            verify(dataSourceService, times(1)).handleImportAsCopyConnection(connectionDto, user);
        }

        @Test
        @DisplayName("test batchImport with IMPORT_AS_COPY mode")
        void testBatchImportCopyMode() {
            // Setup
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.IMPORT_AS_COPY;

            doReturn(connectionDto).when(dataSourceService).handleImportAsCopyConnection(connectionDto, user);

            // Execute
            Map<String, DataSourceConnectionDto> result = dataSourceService.batchImport(connectionDtos, user, importMode);

            // Verify
            assertNotNull(result);
            assertEquals(1, result.size());
            verify(dataSourceService, times(1)).handleImportAsCopyConnection(connectionDto, user);
        }

        @Test
        @DisplayName("test batchImport with CANCEL_IMPORT mode - existing connection")
        void testBatchImportCancelModeExistingConnection() {
            // Setup
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.CANCEL_IMPORT;

            doReturn(existingConnection).when(dataSourceService).findOne(any(Query.class), eq(user));

            // Execute
            Map<String, DataSourceConnectionDto> result = dataSourceService.batchImport(connectionDtos, user, importMode);

            // Verify
            assertNotNull(result);
            assertEquals(1, result.size());
            assertTrue(result.containsKey("662877df9179877be8b37075"));
            assertNull(result.get("662877df9179877be8b37075")); // Should be null for cancel import with existing connection

            verify(dataSourceService, never()).handleImportAsCopyConnection(any(), any());
        }

        @Test
        @DisplayName("test batchImport with CANCEL_IMPORT mode - no existing connection")
        void testBatchImportCancelModeNoExistingConnection() {
            // Setup
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.CANCEL_IMPORT;

            doReturn(null).when(dataSourceService).findOne(any(Query.class), eq(user));
            doReturn(connectionDto).when(dataSourceService).handleImportAsCopyConnection(connectionDto, user);

            // Execute
            Map<String, DataSourceConnectionDto> result = dataSourceService.batchImport(connectionDtos, user, importMode);

            // Verify
            assertNotNull(result);
            assertEquals(1, result.size());
            verify(dataSourceService, times(1)).handleImportAsCopyConnection(connectionDto, user);
        }

        @Test
        @DisplayName("test batchImport with REUSE_EXISTING mode - existing connection")
        void testBatchImportReuseExistingModeWithExistingConnection() {
            // Setup
            importMode = ImportModeEnum.REUSE_EXISTING;
            doReturn(existingConnection).when(dataSourceService).findOne(any(Query.class), eq(user));

            // Execute
            Map<String, DataSourceConnectionDto> result = dataSourceService.batchImport(connectionDtos, user, importMode);

            // Verify
            assertNotNull(result);
            assertEquals(1, result.size());
            assertTrue(result.containsKey("662877df9179877be8b37075"));

            // Verify that the connection ID was replaced with existing ID
            assertEquals(existingConnection.getId(), result.get("662877df9179877be8b37075").getId());
            verify(dataSourceService, times(0)).save(connectionDto, user);
        }

        @Test
        @DisplayName("test batchImport with REUSE_EXISTING mode - no existing connection")
        void testBatchImportReuseExistingModeNoExistingConnection() {
            // Setup
            importMode = com.tapdata.tm.commons.task.dto.ImportModeEnum.REUSE_EXISTING;

            doReturn(null).when(dataSourceService).findOne(any(Query.class), eq(user));
            doReturn(connectionDto).when(dataSourceService).handleImportAsCopyConnection(connectionDto, user);

            // Execute
            Map<String, DataSourceConnectionDto> result = dataSourceService.batchImport(connectionDtos, user, importMode);

            // Verify
            assertNotNull(result);
            assertEquals(1, result.size());
            verify(dataSourceService, times(1)).handleImportAsCopyConnection(connectionDto, user);
        }

        @Test
        @DisplayName("REPLACE existing Mongo connection restores masked uri from target before importSave")
        void replaceExistingMongo_restoresMaskedUriFromExisting() {
            ObjectId existingId = existingConnection.getId();
            connectionDto.setDatabase_type("mongodb");
            connectionDto.setPdkHash("mongo-pdk-hash");
            connectionDto.setDatabase_uri("");
            connectionDto.setDatabase_host("");
            connectionDto.setDatabase_username("");
            connectionDto.setDatabase_password("");
            Map<String, Object> incomingConfig = new LinkedHashMap<>();
            incomingConfig.put("isUri", true);
            incomingConfig.put("uri", "");
            connectionDto.setConfig(incomingConfig);

            DataSourceConnectionDto existingFull = new DataSourceConnectionDto();
            existingFull.setId(existingId);
            existingFull.setName("test_connection");
            existingFull.setDatabase_uri("mongodb://real-host:27017/dmp");
            existingFull.setDatabase_host("real-host:27017");
            existingFull.setDatabase_password("s3cr3t");
            Map<String, Object> existingConfig = new LinkedHashMap<>();
            existingConfig.put("isUri", true);
            existingConfig.put("uri", "mongodb://real-host:27017/dmp");
            existingFull.setConfig(existingConfig);

            DataSourceDefinitionDto definition = mongoDefinitionWithUri();
            DataSourceDefinitionService definitionService = mock(DataSourceDefinitionService.class);
            ReflectionTestUtils.setField(dataSourceService, "dataSourceDefinitionService", definitionService);
            when(definitionService.findByPdkHash(eq("mongo-pdk-hash"), eq(Integer.MAX_VALUE), eq(user)))
                    .thenReturn(definition);

            doReturn(existingConnection).when(dataSourceService).findOne(any(Query.class), eq(user));
            doReturn(existingFull).when(dataSourceService).findById(eq(existingId), eq(user));
            doReturn(connectionDto).when(dataSourceService).importSave(connectionDto, user);
            doNothing().when(agentGroupService).importAgentInfo(connectionDto);

            dataSourceService.batchImport(connectionDtos, user, ImportModeEnum.REPLACE);

            assertEquals("mongodb://real-host:27017/dmp", connectionDto.getDatabase_uri());
            assertEquals("real-host:27017", connectionDto.getDatabase_host());
            assertEquals("s3cr3t", connectionDto.getDatabase_password());
            assertEquals("mongodb://real-host:27017/dmp", connectionDto.getConfig().get("uri"));
            verify(dataSourceService, times(1)).importSave(connectionDto, user);
        }
    }

    @Nested
    @DisplayName("beforeSave Mongo import (TAP-12823)")
    class BeforeSaveMongoImportTest {
        private DataSourceDefinitionService definitionService;
        private UserDetail user;
        private MockedStatic<SettingUtil> settings;

        @BeforeEach
        void setUp() {
            settings = mockStatic(SettingUtil.class);
            dataSourceService = spy(new DataSourceServiceImpl(mock(DataSourceRepository.class)));
            user = mock(UserDetail.class);
            definitionService = mock(DataSourceDefinitionService.class);
            ReflectionTestUtils.setField(dataSourceService, "dataSourceDefinitionService", definitionService);
        }

        @AfterEach
        void tearDown() {
            settings.close();
        }

        @Test
        @DisplayName("masked Mongo connection with blank host/uri does not throw IllegalArgument")
        void maskedMongoBlankHost_doesNotThrowIllegalArgument() {
            DataSourceConnectionDto connection = maskedMongoConnection();
            DataSourceDefinitionDto definition = mongoDefinitionWithUri();
            when(definitionService.findByPdkHash(any(), anyInt(), eq(user))).thenReturn(definition);

            assertDoesNotThrow(() -> dataSourceService.beforeSave(connection, user, true));
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void connectionSetupLogsDoNotContainCredentials(boolean validUri) {
            DataSourceConnectionDto connection = maskedMongoConnection();
            connection.setDatabase_uri(validUri
                    ? "mongodb://tap:synthetic-uri-secret@localhost/db" : "not-a-uri-synthetic-uri-secret");
            connection.setPlain_password("synthetic-login-secret");
            connection.setConfig(Map.of("sslKey", "synthetic-uploaded-key"));
            when(definitionService.findByPdkHash(any(), anyInt(), eq(user))).thenReturn(mongoDefinitionWithUri());

            Logger logger = (Logger) LoggerFactory.getLogger(DataSourceServiceImpl.class);
            Level original = logger.getLevel();
            ListAppender<ILoggingEvent> logs = new ListAppender<>();
            logs.start();
            logger.setLevel(Level.DEBUG);
            logger.addAppender(logs);
            try {
                if (validUri) {
                    assertDoesNotThrow(() -> dataSourceService.beforeSave(connection, user, true));
                } else {
                    assertThrows(BizException.class, () -> dataSourceService.beforeSave(connection, user, true));
                }
                if (validUri) {
                    verify(dataSourceService).checkConn(connection, user);
                    DataSourceServiceImpl.desensitizeMongoConnection(connection);
                    connection.setPlain_password("synthetic-login-secret");
                    ReflectionTestUtils.invokeMethod(dataSourceService, "patchDataFilter", connection, null);
                } else {
                    assertThrows(BizException.class, () ->
                            ReflectionTestUtils.invokeMethod(dataSourceService, "checkMongoUri", connectionWithInvalidUri()));
                }
                assertTrue(logs.list.stream().anyMatch(event -> event.getFormattedMessage().contains("parser mongo")));
                assertFalse(logs.list.stream().map(ILoggingEvent::getFormattedMessage)
                        .anyMatch(line -> line.contains("synthetic-uploaded-key")
                                || line.contains("synthetic-uri-secret") || line.contains("synthetic-login-secret")));
            } finally {
                logger.detachAppender(logs);
                logger.setLevel(original);
                logs.stop();
            }
        }

        private DataSourceConnectionDto connectionWithInvalidUri() {
            DataSourceConnectionDto connection = maskedMongoConnection();
            connection.getConfig().put("uri", "not-a-uri-synthetic-uri-secret");
            return connection;
        }

        @Test
        @DisplayName("Mongo with host still constructs uri and parses it")
        void mongoWithHost_stillConstructsAndParsesUri() {
            DataSourceConnectionDto connection = maskedMongoConnection();
            connection.setDatabase_host("127.0.0.1:27017");
            connection.setDatabase_username("tap");
            connection.setPlain_password("tap");
            connection.setDatabase_name("dmp");
            DataSourceDefinitionDto definition = mongoDefinitionWithUri();
            when(definitionService.findByPdkHash(any(), anyInt(), eq(user))).thenReturn(definition);

            assertDoesNotThrow(() -> dataSourceService.beforeSave(connection, user, true));
            assertNotNull(connection.getDatabase_uri());
            assertFalse(connection.getDatabase_uri().isBlank());
            assertTrue(connection.getDatabase_uri().startsWith("mongodb://"));
            assertTrue(connection.getDatabase_uri().contains("127.0.0.1:27017"));
        }

    }

    private static DataSourceConnectionDto maskedMongoConnection() {
        DataSourceConnectionDto connection = new DataSourceConnectionDto();
        connection.setName("mongo_conn");
        connection.setDatabase_type("mongodb");
        connection.setPdkHash("mongo-pdk-hash");
        connection.setDatabase_uri("");
        connection.setDatabase_host("");
        connection.setDatabase_username("");
        connection.setDatabase_password("");
        connection.setDatabase_name("dmp");
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("isUri", true);
        config.put("uri", "");
        connection.setConfig(config);
        return connection;
    }

    private static DataSourceDefinitionDto mongoDefinitionWithUri() {
        Map<String, Object> uriMeta = new LinkedHashMap<>();
        uriMeta.put("apiServerKey", "database_uri");
        Map<String, Object> connProps = new LinkedHashMap<>();
        connProps.put("uri", uriMeta);
        Map<String, Object> connection = new LinkedHashMap<>();
        connection.put("properties", connProps);
        LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
        properties.put("connection", connection);
        DataSourceDefinitionDto definition = new DataSourceDefinitionDto();
        definition.setBuildNumber(1);
        definition.setVersion("1.0");
        definition.setGroup("mongodb");
        definition.setPdkId("mongodb");
        definition.setProperties(properties);
        return definition;
    }

    @Nested
    @DisplayName("HandleImportAsCopyConnection Tests")
    class HandleImportAsCopyConnectionTest {
        private DataSourceConnectionDto connectionDto;
        private DataSourceConnectionDto existingConnectionById;
        private UserDetail user;
        private AgentGroupService agentGroupService;
        private ExternalStorageService externalStorageService;
        private ExternalStorageDto externalStorageDto;
        private ExternalStorageDto defaultExternalStorage;
        private WorkerService workerService;

        @BeforeEach
        void setUp() {
            dataSourceService = spy(new DataSourceServiceImpl(mock(DataSourceRepository.class)));
            user = mock(UserDetail.class);

            // Setup connection DTO
            connectionDto = new DataSourceConnectionDto();
            connectionDto.setId(new ObjectId("662877df9179877be8b37075"));
            connectionDto.setName("test_connection");
            connectionDto.setDatabase_type("mysql");

            // Setup existing connection by ID
            existingConnectionById = new DataSourceConnectionDto();
            existingConnectionById.setId(new ObjectId("662877df9179877be8b37075"));
            existingConnectionById.setName("existing_connection");

            // Mock services
            agentGroupService = mock(AgentGroupService.class);
            externalStorageService = mock(ExternalStorageService.class);
            externalStorageDto = mock(ExternalStorageDto.class);
            defaultExternalStorage = mock(ExternalStorageDto.class);
            workerService = mock(WorkerService.class);

            ReflectionTestUtils.setField(dataSourceService, "agentGroupService", agentGroupService);
            ReflectionTestUtils.setField(dataSourceService, "externalStorageService", externalStorageService);
            ReflectionTestUtils.setField(dataSourceService, "workerService", workerService);

            when(defaultExternalStorage.getId()).thenReturn(new ObjectId("662877df9179877be8b37080"));

            // Mock sendTestConnection to avoid NullPointerException
            doNothing().when(dataSourceService).sendTestConnection(any(DataSourceConnectionDto.class), anyBoolean(), anyBoolean(), any(UserDetail.class));
        }

        @Test
        @DisplayName("test handleImportAsCopyConnection with existing connection by ID")
        void testHandleImportAsCopyConnectionWithExistingById() {
            // Setup
            doReturn(existingConnectionById).when(dataSourceService).findOne(any(Query.class));
            doReturn(connectionDto).when(dataSourceService).importEntity(connectionDto, user);
            doNothing().when(agentGroupService).importAgentInfo(connectionDto);

            // Execute
            DataSourceConnectionDto result = dataSourceService.handleImportAsCopyConnection(connectionDto, user);

            // Verify
            assertNotNull(result);
            assertNull(connectionDto.getId()); // ID should be set to null for new connection
            verify(dataSourceService, times(1)).importEntity(connectionDto, user);
            verify(agentGroupService, times(1)).importAgentInfo(connectionDto);
        }

        @Test
        @DisplayName("test handleImportAsCopyConnection with no existing connection by ID")
        void testHandleImportAsCopyConnectionNoExistingById() {
            // Setup
            doReturn(null).when(dataSourceService).findOne(any(Query.class));
            doReturn(connectionDto).when(dataSourceService).importEntity(connectionDto, user);
            doNothing().when(agentGroupService).importAgentInfo(connectionDto);

            // Execute
            DataSourceConnectionDto result = dataSourceService.handleImportAsCopyConnection(connectionDto, user);

            // Verify
            assertNotNull(result);
            assertEquals(new ObjectId("662877df9179877be8b37075"), connectionDto.getId()); // ID should remain unchanged
            verify(dataSourceService, times(1)).importEntity(connectionDto, user);
            verify(agentGroupService, times(1)).importAgentInfo(connectionDto);
        }

        @Test
        @DisplayName("test handleImportAsCopyConnection with name conflict")
        void testHandleImportAsCopyConnectionWithNameConflict() {
            // Setup
            doReturn(null).when(dataSourceService).findOne(any(Query.class));
            doReturn(true, true, false).when(dataSourceService).checkRepeatNameBool(eq(user), anyString(), eq(null));
            doReturn(connectionDto).when(dataSourceService).importEntity(connectionDto, user);
            doNothing().when(agentGroupService).importAgentInfo(connectionDto);

            // Execute
            DataSourceConnectionDto result = dataSourceService.handleImportAsCopyConnection(connectionDto, user);

            // Verify
            assertNotNull(result);
            assertEquals("test_connection_import_import", connectionDto.getName()); // Name should be modified to avoid conflict
            verify(dataSourceService, times(3)).checkRepeatNameBool(eq(user), anyString(), eq(null));
            verify(dataSourceService, times(1)).importEntity(connectionDto, user);
        }

        @Test
        @DisplayName("test handleImportAsCopyConnection with external storage")
        void testHandleImportAsCopyConnectionWithExternalStorage() {
            // Setup
            connectionDto.setShareCDCExternalStorageId("662877df9179877be8b37079");

            doReturn(null).when(dataSourceService).findOne(any(Query.class));
            doReturn(connectionDto).when(dataSourceService).importEntity(connectionDto, user);
            doNothing().when(agentGroupService).importAgentInfo(connectionDto);

            when(externalStorageService.findById(any(ObjectId.class))).thenReturn(externalStorageDto);

            // Execute
            DataSourceConnectionDto result = dataSourceService.handleImportAsCopyConnection(connectionDto, user);

            // Verify
            assertNotNull(result);
            assertEquals("662877df9179877be8b37079", connectionDto.getShareCDCExternalStorageId());
            verify(externalStorageService, times(1)).findById(any(ObjectId.class));
            verify(dataSourceService, times(1)).importEntity(connectionDto, user);
        }

        @Test
        @DisplayName("test handleImportAsCopyConnection with missing external storage")
        void testHandleImportAsCopyConnectionWithMissingExternalStorage() {
            // Setup
            connectionDto.setShareCDCExternalStorageId("662877df9179877be8b37079");

            doReturn(null).when(dataSourceService).findOne(any(Query.class));
            doReturn(connectionDto).when(dataSourceService).importEntity(connectionDto, user);
            doNothing().when(agentGroupService).importAgentInfo(connectionDto);

            when(externalStorageService.findById(any(ObjectId.class))).thenReturn(null);
            when(externalStorageService.findOne(any(Query.class))).thenReturn(defaultExternalStorage);

            // Execute
            DataSourceConnectionDto result = dataSourceService.handleImportAsCopyConnection(connectionDto, user);

            // Verify
            assertNotNull(result);
            assertEquals("662877df9179877be8b37080", connectionDto.getShareCDCExternalStorageId());
            verify(externalStorageService, times(1)).findById(any(ObjectId.class));
            verify(externalStorageService, times(1)).findOne(any(Query.class));
            verify(dataSourceService, times(1)).importEntity(connectionDto, user);
        }

        @Test
        @DisplayName("test handleImportAsCopyConnection with blank external storage ID")
        void testHandleImportAsCopyConnectionWithBlankExternalStorageId() {
            // Setup
            connectionDto.setShareCDCExternalStorageId(""); // Blank storage ID

            doReturn(null).when(dataSourceService).findOne(any(Query.class));
            doReturn(connectionDto).when(dataSourceService).importEntity(connectionDto, user);
            doNothing().when(agentGroupService).importAgentInfo(connectionDto);

            // Execute
            DataSourceConnectionDto result = dataSourceService.handleImportAsCopyConnection(connectionDto, user);

            // Verify
            assertNotNull(result);
            verify(externalStorageService, never()).findById(any(ObjectId.class));
            verify(dataSourceService, times(1)).importEntity(connectionDto, user);
        }
    }

    @Nested
    @DisplayName("buildPdkRealName Tests")
    class buildPdkRealNameTest {
        DataSourceServiceImpl dc;
        DataSourceDefinitionService dataSourceDefinitionService;
        @BeforeEach
        void init() {
            dc = mock(DataSourceServiceImpl.class);
            dataSourceDefinitionService = mock(DataSourceDefinitionService.class);
            ReflectionTestUtils.setField(dc, "dataSourceDefinitionService", dataSourceDefinitionService);
        }

        @Test
        void shouldDoNothingWhenPdkHashListIsEmpty() {
            doCallRealMethod().when(dc).buildPdkRealName(anyList(), any(UserDetail.class));
            when(dataSourceDefinitionService.findByPdkHashList(anySet(), any(UserDetail.class))).thenReturn(Collections.emptyList());
            dc.buildPdkRealName(Collections.singletonList(new DataSourceConnectionDto()), mock(UserDetail.class));
            verify(dataSourceDefinitionService, times(0)).findByPdkHashList(anySet(), any(UserDetail.class));
        }

        @Test
        void shouldDoNothingWhenPdkHashListNotEmpty() {
            doCallRealMethod().when(dc).buildPdkRealName(anyList(), any(UserDetail.class));
            List<DataSourceConnectionDto> connectionDto = new ArrayList<>();
            DataSourceConnectionDto item = new DataSourceConnectionDto();
            item.setPdkHash("123");
            connectionDto.add(item);
            dc.buildPdkRealName(connectionDto, mock(UserDetail.class));
            List<DataSourceDefinitionDto> all = new ArrayList<>();
            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            definitionDto.setRealName("123");
            definitionDto.setPdkHash("123");
            all.add(definitionDto);
            when(dataSourceDefinitionService.findByPdkHashList(anySet(), any(UserDetail.class))).thenReturn(all);
            verify(dataSourceDefinitionService, times(1)).findByPdkHashList(anySet(), any(UserDetail.class));
        }
    }

    @Nested
    class bulidGetDatabaseTypesTest {
        DataSourceServiceImpl dc;
        DataSourceDefinitionService dataSourceDefinitionService;
        DataSourceRepository dataSourceRepository;
        @BeforeEach
        void init() {
            dc = mock(DataSourceServiceImpl.class);
            dataSourceDefinitionService = mock(DataSourceDefinitionService.class);
            dataSourceRepository = mock(DataSourceRepository.class);
            ReflectionTestUtils.setField(dc, "repository", dataSourceRepository);
            ReflectionTestUtils.setField(dc, "dataSourceDefinitionService", dataSourceDefinitionService);
        }

        @Test
        void shouldDoNothingWhenPdkHashListIsEmpty() {
            Query query = mock(Query.class);
            Document queryObject = new Document();
            when(query.getQueryObject()).thenReturn(queryObject);
            when(dataSourceRepository.applyUserDetail(any(Query.class), any(UserDetail.class))).thenReturn(query);

            List<Document> documents = new ArrayList<>();
            AggregationResults<Document> results = mock(AggregationResults.class);
            when(results.getMappedResults()).thenReturn(documents);
            when(dataSourceRepository.aggregate(any(Aggregation.class), any(Class.class))).thenReturn(results);

            doCallRealMethod().when(dc).bulidGetDatabaseTypes(any(UserDetail.class));

            when(dataSourceDefinitionService.findByPdkHashList(anySet(), any(UserDetail.class))).thenReturn(Collections.emptyList());

            when(dataSourceDefinitionService.findByPdkHashList(anySet(), any(UserDetail.class))).thenReturn(Collections.emptyList());

            dc.bulidGetDatabaseTypes(mock(UserDetail.class));
            verify(dataSourceDefinitionService, times(0)).findByPdkHashList(anySet(), any(UserDetail.class));
            verify(dataSourceRepository, times(1)).aggregate(any(Aggregation.class), any(Class.class));
            verify(dataSourceRepository, times(1)).applyUserDetail(any(Query.class), any(UserDetail.class));
            verify(query, times(1)).getQueryObject();
            verify(results, times(1)).getMappedResults();
        }

        @Test
        void shouldDoNothingWhenPdkHashListNotEmpty() {
            Query query = mock(Query.class);
            Document queryObject = new Document();
            when(query.getQueryObject()).thenReturn(queryObject);
            when(dataSourceRepository.applyUserDetail(any(Query.class), any(UserDetail.class))).thenReturn(query);

            List<Document> documents = new ArrayList<>();
            Document d1 = new Document();
            d1.put(DataSourceServiceImpl.PDK_HASH, "123456");
            documents.add(d1);
            AggregationResults<Document> results = mock(AggregationResults.class);
            when(results.getMappedResults()).thenReturn(documents);
            when(dataSourceRepository.aggregate(any(Aggregation.class), any(Class.class))).thenReturn(results);

            doCallRealMethod().when(dc).bulidGetDatabaseTypes(any(UserDetail.class));

            List<DataSourceDefinitionDto> all = new ArrayList<>();
            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            definitionDto.setRealName("123");
            definitionDto.setPdkHash("123456");
            all.add(definitionDto);
            when(dataSourceDefinitionService.findByPdkHashList(anySet(), any(UserDetail.class))).thenReturn(all);

            dc.bulidGetDatabaseTypes(mock(UserDetail.class));
            verify(dataSourceDefinitionService, times(1)).findByPdkHashList(anySet(), any(UserDetail.class));
            verify(dataSourceRepository, times(1)).aggregate(any(Aggregation.class), any(Class.class));
            verify(dataSourceRepository, times(1)).applyUserDetail(any(Query.class), any(UserDetail.class));
            verify(query, times(1)).getQueryObject();
            verify(results, times(1)).getMappedResults();
        }
    }

    @Nested
    class checkCapabilities_Test {

        String connectionId;
        CapabilityEnum capabilityEnum;
        Set<CapabilityEnum> capabilities;
        DataSourceConnectionDto dto;

        @BeforeEach
        void setUp() {
            connectionId = ObjectId.get().toHexString();
            capabilityEnum = CapabilityEnum.BATCH_READ_FUNCTION;
            capabilities = Set.of(capabilityEnum);

            dto = mock(DataSourceConnectionDto.class);
            dataSourceService = mock(DataSourceServiceImpl.class);
            doReturn(dto).when(dataSourceService).findOne(any(Query.class));
            doCallRealMethod().when(dataSourceService).checkCapabilities(anyString(), anySet());
        }

        @Test
        void testSupport() {
            List<Capability> dtoCapabilities = new ArrayList<>();
            dtoCapabilities.add(Capability.create(capabilityEnum.getId()));

            doReturn(dtoCapabilities).when(dto).getCapabilities();
            Set<CapabilityEnum> notSupports = dataSourceService.checkCapabilities(connectionId, capabilities);
            assertNotNull(notSupports);
            assertTrue(notSupports.isEmpty());
        }

        @Test
        void testNotSupport() {
            List<Capability> dtoCapabilities = new ArrayList<>();
            dtoCapabilities.add(Capability.create(CapabilityEnum.EXPORT_EVENT_SQL_FUNCTION.getId()));

            doReturn(dtoCapabilities).when(dto).getCapabilities();
            Set<CapabilityEnum> notSupports = dataSourceService.checkCapabilities(connectionId, capabilities);
            assertNotNull(notSupports);
            assertEquals(1, notSupports.size());
            for (CapabilityEnum e : capabilities) {
                assertTrue(notSupports.contains(e), e.name());
            }
        }
    }

    @Nested
    class findAllConnectionsTest {
        private DataSourceServiceImpl dataSourceService;
        private DataSourceRepository dataSourceRepository;
        private com.tapdata.tm.v2.api.pool.repository.ConnectionPoolInfoRepository connectionPoolInfoRepository;
        private com.tapdata.tm.modules.service.ModulesService modulesService;
        private UserDetail userDetail;
        
        @BeforeEach
        void setUp() {
            dataSourceRepository = mock(DataSourceRepository.class);
            connectionPoolInfoRepository = mock(com.tapdata.tm.v2.api.pool.repository.ConnectionPoolInfoRepository.class);
            modulesService = mock(com.tapdata.tm.modules.service.ModulesService.class);
            
            dataSourceService = spy(new DataSourceServiceImpl(dataSourceRepository));
            ReflectionTestUtils.setField(dataSourceService, "connectionPoolInfoRepository", connectionPoolInfoRepository);
            ReflectionTestUtils.setField(dataSourceService, "modulesService", modulesService);
            
            userDetail = mock(UserDetail.class);
        }

        @Test
        @DisplayName("test connectionsIds is empty")
        void testConnectionsIdsEmpty() {
            when(connectionPoolInfoRepository.findDistinct(any(), anyString(), any(), eq(String.class)))
                    .thenReturn(new ArrayList<>());
                    
            List<com.tapdata.tm.ds.dto.ConnectionWithName> result = dataSourceService.findAllConnections("serverId", userDetail);
            
            assertNotNull(result);
            assertTrue(result.isEmpty());
        }

        @Test
        @DisplayName("test connectionsOIds is empty")
        void testConnectionsOIdsEmpty() {
            List<String> connectionIds = new ArrayList<>();
            connectionIds.add(""); 
            connectionIds.add("invalid_id");
            
            when(connectionPoolInfoRepository.findDistinct(any(), anyString(), any(), eq(String.class)))
                    .thenReturn(connectionIds);
                    
            List<com.tapdata.tm.ds.dto.ConnectionWithName> result = dataSourceService.findAllConnections("serverId", userDetail);
            
            assertNotNull(result);
            assertTrue(result.isEmpty());
        }

        @Test
        @DisplayName("test repository findAll returns empty")
        void testRepositoryFindAllEmpty() {
            List<String> connectionIds = new ArrayList<>();
            connectionIds.add(new ObjectId().toHexString());
            
            when(connectionPoolInfoRepository.findDistinct(any(), anyString(), any(), eq(String.class)))
                    .thenReturn(connectionIds);
                    
            when(dataSourceRepository.findAll(any(Query.class), eq(userDetail)))
                    .thenReturn(new ArrayList<>());
                    
            List<com.tapdata.tm.ds.dto.ConnectionWithName> result = dataSourceService.findAllConnections("serverId", userDetail);
            
            assertNotNull(result);
            assertTrue(result.isEmpty());
        }

        @Test
        @DisplayName("test normal process with modules and entities")
        void testNormalProcess() {
            String connId1 = new ObjectId().toHexString();
            String connId2 = new ObjectId().toHexString();
            
            List<String> connectionIds = new ArrayList<>();
            connectionIds.add(connId1);
            connectionIds.add(connId2);
            
            when(connectionPoolInfoRepository.findDistinct(any(), anyString(), any(), eq(String.class)))
                    .thenReturn(connectionIds);
            
            List<DataSourceEntity> entities = new ArrayList<>();
            DataSourceEntity entity1 = new DataSourceEntity();
            entity1.setId(new ObjectId(connId1));
            entity1.setName("Conn1");
            DataSourceEntity entity2 = new DataSourceEntity();
            entity2.setId(new ObjectId(connId2));
            entity2.setName("Conn2");
            entities.add(entity1);
            entities.add(entity2);
            
            when(dataSourceRepository.findAll(any(Query.class), eq(userDetail)))
                    .thenReturn(entities);
                    
            List<com.tapdata.tm.module.dto.ModulesDto> modules = new ArrayList<>();
            com.tapdata.tm.module.dto.ModulesDto module1 = new com.tapdata.tm.module.dto.ModulesDto();
            module1.setDataSource(connId1);
            com.tapdata.tm.module.dto.ModulesDto module2 = new com.tapdata.tm.module.dto.ModulesDto();
            module2.setDataSource(connId1); // duplicate to cover !map.containsKey false branch
            modules.add(module1);
            modules.add(module2);
            
            when(modulesService.findAll(any(Query.class)))
                    .thenReturn(modules);
                    
            List<com.tapdata.tm.ds.dto.ConnectionWithName> result = dataSourceService.findAllConnections("serverId", userDetail);
            
            assertNotNull(result);
            assertEquals(2, result.size());
            assertEquals(connId1, result.get(0).getId());
            assertEquals("Conn1", result.get(0).getName());
            assertEquals(connId2, result.get(1).getId());
            assertEquals("Conn2", result.get(1).getName());
        }
    }

    @Nested
    @DisplayName("Method generatePasswordTag test")
    class GeneratePasswordTagTest {
        private DataSourceServiceImpl dataSourceService;
        private DataSourceRepository dataSourceRepository;
        private DataSourceDefinitionService dataSourceDefinitionService;
        private ModulesService modulesService;
        private UserDetail user;

        @BeforeEach
        void setUp() {
            dataSourceRepository = mock(DataSourceRepository.class);
            dataSourceDefinitionService = mock(DataSourceDefinitionService.class);
            modulesService = mock(ModulesService.class);
            dataSourceService = spy(new DataSourceServiceImpl(dataSourceRepository));
            ReflectionTestUtils.setField(dataSourceService, "dataSourceDefinitionService", dataSourceDefinitionService);
            ReflectionTestUtils.setField(dataSourceService, "modulesService", modulesService);
            user = mock(UserDetail.class);
        }

        @Test
        @DisplayName("test normal: definition properties have Password x-component fields")
        void testNormalWithPasswordXComponent() {
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setDatabase_type("mysql");

            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            LinkedHashMap<String, Object> properties = new LinkedHashMap<>();

            // Build connection -> properties structure
            LinkedHashMap<String, Object> connectionProps = new LinkedHashMap<>();
            LinkedHashMap<String, Object> passwordField = new LinkedHashMap<>();
            passwordField.put("x-component", "Password");
            connectionProps.put("password", passwordField);

            LinkedHashMap<String, Object> mqPasswordField = new LinkedHashMap<>();
            mqPasswordField.put("x-component", "Password");
            connectionProps.put("mqPassword", mqPasswordField);

            LinkedHashMap<String, Object> normalField = new LinkedHashMap<>();
            normalField.put("x-component", "Input");
            connectionProps.put("username", normalField);

            LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
            connection.put("properties", connectionProps);
            properties.put("connection", connection);
            definitionDto.setProperties(properties);

            when(dataSourceDefinitionService.getByDataSourceType(eq("mysql"), eq(user)))
                    .thenReturn(definitionDto);

            dataSourceService.generatePasswordTag(dto, user);

            Set<String> passwordTag = dto.getPasswordTag();
            assertNotNull(passwordTag);
            assertEquals(2, passwordTag.size());
            assertTrue(passwordTag.contains("password"));
            assertTrue(passwordTag.contains("mqPassword"));
            assertFalse(passwordTag.contains("username"));
            verify(modulesService, times(1)).analyzeApiServerKey(eq(dto), any(LinkedHashMap.class), isNull());
        }

        @Test
        @DisplayName("test no Password x-component fields in definition")
        void testNoPasswordXComponent() {
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setDatabase_type("mysql");

            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            LinkedHashMap<String, Object> properties = new LinkedHashMap<>();

            LinkedHashMap<String, Object> connectionProps = new LinkedHashMap<>();
            LinkedHashMap<String, Object> normalField = new LinkedHashMap<>();
            normalField.put("x-component", "Input");
            connectionProps.put("username", normalField);
            connectionProps.put("host", normalField);

            LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
            connection.put("properties", connectionProps);
            properties.put("connection", connection);
            definitionDto.setProperties(properties);

            when(dataSourceDefinitionService.getByDataSourceType(eq("mysql"), eq(user)))
                    .thenReturn(definitionDto);

            dataSourceService.generatePasswordTag(dto, user);

            Set<String> passwordTag = dto.getPasswordTag();
            assertNotNull(passwordTag);
            assertTrue(passwordTag.isEmpty());
        }

        @Test
        @DisplayName("test multiple password fields with Password x-component")
        void testMultiplePasswordFields() {
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setDatabase_type("oracle");

            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            LinkedHashMap<String, Object> properties = new LinkedHashMap<>();

            LinkedHashMap<String, Object> connectionProps = new LinkedHashMap<>();
            LinkedHashMap<String, Object> passwordField = new LinkedHashMap<>();
            passwordField.put("x-component", "Password");
            connectionProps.put("password", passwordField);
            connectionProps.put("servicePassword", passwordField);
            connectionProps.put("sslPassword", passwordField);
            connectionProps.put("trustStorePassword", passwordField);

            LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
            connection.put("properties", connectionProps);
            properties.put("connection", connection);
            definitionDto.setProperties(properties);

            when(dataSourceDefinitionService.getByDataSourceType(eq("oracle"), eq(user)))
                    .thenReturn(definitionDto);

            dataSourceService.generatePasswordTag(dto, user);

            Set<String> passwordTag = dto.getPasswordTag();
            assertNotNull(passwordTag);
            assertEquals(4, passwordTag.size());
            assertTrue(passwordTag.contains("password"));
            assertTrue(passwordTag.contains("servicePassword"));
            assertTrue(passwordTag.contains("sslPassword"));
            assertTrue(passwordTag.contains("trustStorePassword"));
        }

        @Test
        @DisplayName("test connection is null (not LinkedHashMap)")
        void testConnectionIsNull() {
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setDatabase_type("mysql");

            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
            // "connection" is absent, so get("connection") returns null
            definitionDto.setProperties(properties);

            when(dataSourceDefinitionService.getByDataSourceType(eq("mysql"), eq(user)))
                    .thenReturn(definitionDto);

            assertThrows(NullPointerException.class, () -> {
                dataSourceService.generatePasswordTag(dto, user);
            });
        }

        @Test
        @DisplayName("test definitionDto properties is null")
        void testDefinitionPropertiesIsNull() {
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setDatabase_type("mysql");

            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            definitionDto.setProperties(null);

            when(dataSourceDefinitionService.getByDataSourceType(eq("mysql"), eq(user)))
                    .thenReturn(definitionDto);

            assertThrows(NullPointerException.class, () -> {
                dataSourceService.generatePasswordTag(dto, user);
            });
        }

        @Test
        @DisplayName("test connection is not LinkedHashMap instance")
        void testConnectionNotLinkedHashMap() {
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setDatabase_type("mysql");

            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
            // connection is a plain String, not LinkedHashMap
            properties.put("connection", "not_a_map");
            definitionDto.setProperties(properties);

            when(dataSourceDefinitionService.getByDataSourceType(eq("mysql"), eq(user)))
                    .thenReturn(definitionDto);

            assertThrows(ClassCastException.class, () -> {
                dataSourceService.generatePasswordTag(dto, user);
            });
        }

        @Test
        @DisplayName("test connection properties is empty")
        void testConnectionPropertiesEmpty() {
            DataSourceConnectionDto dto = new DataSourceConnectionDto();
            dto.setDatabase_type("mysql");

            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            LinkedHashMap<String, Object> properties = new LinkedHashMap<>();

            LinkedHashMap<String, Object> connectionProps = new LinkedHashMap<>();
            LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
            connection.put("properties", connectionProps);
            properties.put("connection", connection);
            definitionDto.setProperties(properties);

            when(dataSourceDefinitionService.getByDataSourceType(eq("mysql"), eq(user)))
                    .thenReturn(definitionDto);

            dataSourceService.generatePasswordTag(dto, user);

            Set<String> passwordTag = dto.getPasswordTag();
            assertNotNull(passwordTag);
            assertTrue(passwordTag.isEmpty());
            // modulesService.analyzeApiServerKey should still be called since connection is LinkedHashMap
            verify(modulesService, times(1)).analyzeApiServerKey(eq(dto), any(LinkedHashMap.class), isNull());
        }
    }

    @Nested
    @DisplayName("Method updateCheck passwordTag config preservation test")
    class UpdateCheckPasswordTagTest {
        private DataSourceServiceImpl dataSourceService;
        private DataSourceRepository dataSourceRepository;
        private DataSourceDefinitionService dataSourceDefinitionService;
        private ModulesService modulesService;
        private UserDetail user;
        private DataSourceConnectionDto updateDto;
        private DataSourceConnectionDto oldConnectionDto;

        @BeforeEach
        void setUp() {
            dataSourceRepository = mock(DataSourceRepository.class);
            dataSourceDefinitionService = mock(DataSourceDefinitionService.class);
            modulesService = mock(ModulesService.class);
            dataSourceService = spy(new DataSourceServiceImpl(dataSourceRepository));
            ReflectionTestUtils.setField(dataSourceService, "dataSourceDefinitionService", dataSourceDefinitionService);
            ReflectionTestUtils.setField(dataSourceService, "modulesService", modulesService);

            user = mock(UserDetail.class);

            updateDto = new DataSourceConnectionDto();
            updateDto.setId(new ObjectId());
            updateDto.setName("test-connection");
            updateDto.setDatabase_type("mysql");

            oldConnectionDto = new DataSourceConnectionDto();
            oldConnectionDto.setId(updateDto.getId());
            oldConnectionDto.setName("test-connection");
            oldConnectionDto.setDatabase_type("mysql");
        }

        @Test
        @DisplayName("test updateCheck preserves password from old config when missing in update config - using passwordTag")
        void testPreservesPasswordFromOldConfigUsingPasswordTag() {
            // Setup updateDto with empty config (password missing)
            Map<String, Object> updateConfig = new HashMap<>();
            updateConfig.put("username", "admin");
            // password is NOT in update config - should be preserved from old config
            updateDto.setConfig(updateConfig);
            updateDto.setPasswordTag(new HashSet<>(Arrays.asList("password", "mqPassword")));

            // Setup oldConnection with existing passwords
            Map<String, Object> oldConfig = new HashMap<>();
            oldConfig.put("password", "oldSecret123");
            oldConfig.put("mqPassword", "oldMqSecret456");
            oldConfig.put("username", "oldAdmin");
            oldConnectionDto.setConfig(oldConfig);

            // Setup definition for generatePasswordTag
            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
            LinkedHashMap<String, Object> connectionProps = new LinkedHashMap<>();
            LinkedHashMap<String, Object> passwordField = new LinkedHashMap<>();
            passwordField.put("x-component", "Password");
            connectionProps.put("password", passwordField);
            connectionProps.put("mqPassword", passwordField);
            LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
            connection.put("properties", connectionProps);
            properties.put("connection", connection);
            definitionDto.setProperties(properties);

            when(dataSourceDefinitionService.getByDataSourceType(eq("mysql"), eq(user)))
                    .thenReturn(definitionDto);

            // Mock findById to return old connection
            doReturn(oldConnectionDto).when(dataSourceService).findById(eq(updateDto.getId()), eq(user));

            // Mock checkRepeatNameBool to avoid DB lookup
            doReturn(false).when(dataSourceService).checkRepeatNameBool(eq(user), eq("test-connection"), eq(updateDto.getId()));

            // Execute
            String oldName = dataSourceService.updateCheck(user, updateDto);

            // Verify passwordTag was generated (overwritten by generatePasswordTag)
            assertNotNull(updateDto.getPasswordTag());
            assertTrue(updateDto.getPasswordTag().contains("password"));
            assertTrue(updateDto.getPasswordTag().contains("mqPassword"));

            // Verify passwords were preserved from old config
            assertEquals("oldSecret123", updateDto.getConfig().get("password"),
                    "password should be preserved from old connection config");
            assertEquals("oldMqSecret456", updateDto.getConfig().get("mqPassword"),
                    "mqPassword should be preserved from old connection config");
            assertEquals("admin", updateDto.getConfig().get("username"),
                    "username should remain as set in update config");

            assertNull(oldName);
            // Verify generatePasswordTag was called (via the real method being called)
            verify(dataSourceDefinitionService, atLeastOnce()).getByDataSourceType(eq("mysql"), eq(user));
        }

        @Test
        @DisplayName("test updateCheck does not overwrite existing password in update config")
        void testDoesNotOverwriteExistingPasswordInUpdateConfig() {
            // Setup updateDto with config that already has password set
            Map<String, Object> updateConfig = new HashMap<>();
            updateConfig.put("password", "newSecret999");
            updateConfig.put("username", "newAdmin");
            updateDto.setConfig(updateConfig);
            updateDto.setPasswordTag(new HashSet<>(Arrays.asList("password", "mqPassword")));

            // Setup oldConnection with old passwords
            Map<String, Object> oldConfig = new HashMap<>();
            oldConfig.put("password", "oldSecret123");
            oldConfig.put("mqPassword", "oldMqSecret456");
            oldConnectionDto.setConfig(oldConfig);

            // Setup definition for generatePasswordTag
            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
            LinkedHashMap<String, Object> connectionProps = new LinkedHashMap<>();
            LinkedHashMap<String, Object> passwordField = new LinkedHashMap<>();
            passwordField.put("x-component", "Password");
            connectionProps.put("password", passwordField);
            connectionProps.put("mqPassword", passwordField);
            LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
            connection.put("properties", connectionProps);
            properties.put("connection", connection);
            definitionDto.setProperties(properties);

            when(dataSourceDefinitionService.getByDataSourceType(eq("mysql"), eq(user)))
                    .thenReturn(definitionDto);

            doReturn(oldConnectionDto).when(dataSourceService).findById(eq(updateDto.getId()), eq(user));
            doReturn(false).when(dataSourceService).checkRepeatNameBool(eq(user), eq("test-connection"), eq(updateDto.getId()));

            // Execute
            dataSourceService.updateCheck(user, updateDto);

            // password should remain as the new value (not overwritten by old)
            assertEquals("newSecret999", updateDto.getConfig().get("password"),
                    "password should NOT be overwritten when already set in update config");
            // mqPassword is blank in update config, should be preserved from old
            assertEquals("oldMqSecret456", updateDto.getConfig().get("mqPassword"),
                    "mqPassword should be preserved from old config when blank in update");
        }

        @Test
        @DisplayName("test updateCheck with blank password in update config preserves from old")
        void testPreservesPasswordWhenBlankInUpdateConfig() {
            // Setup updateDto with blank/empty password
            Map<String, Object> updateConfig = new HashMap<>();
            updateConfig.put("password", "");  // blank
            updateConfig.put("mqPassword", "  ");  // blank (whitespace)
            updateConfig.put("username", "admin");
            updateDto.setConfig(updateConfig);
            updateDto.setPasswordTag(new HashSet<>(Arrays.asList("password", "mqPassword")));

            // Setup oldConnection with passwords
            Map<String, Object> oldConfig = new HashMap<>();
            oldConfig.put("password", "oldSecret123");
            oldConfig.put("mqPassword", "oldMqSecret456");
            oldConnectionDto.setConfig(oldConfig);

            // Setup definition for generatePasswordTag
            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
            LinkedHashMap<String, Object> connectionProps = new LinkedHashMap<>();
            LinkedHashMap<String, Object> passwordField = new LinkedHashMap<>();
            passwordField.put("x-component", "Password");
            connectionProps.put("password", passwordField);
            connectionProps.put("mqPassword", passwordField);
            LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
            connection.put("properties", connectionProps);
            properties.put("connection", connection);
            definitionDto.setProperties(properties);

            when(dataSourceDefinitionService.getByDataSourceType(eq("mysql"), eq(user)))
                    .thenReturn(definitionDto);

            doReturn(oldConnectionDto).when(dataSourceService).findById(eq(updateDto.getId()), eq(user));
            doReturn(false).when(dataSourceService).checkRepeatNameBool(eq(user), eq("test-connection"), eq(updateDto.getId()));

            // Execute
            dataSourceService.updateCheck(user, updateDto);

            assertEquals("oldSecret123", updateDto.getConfig().get("password"),
                    "blank password should be preserved from old config");
            assertEquals("oldMqSecret456", updateDto.getConfig().get("mqPassword"),
                    "blank mqPassword should be preserved from old config");
        }

        @Test
        @DisplayName("test updateCheck with empty passwordTag does not preserve any password")
        void testEmptyPasswordTagDoesNotPreservePassword() {
            Map<String, Object> updateConfig = new HashMap<>();
            updateConfig.put("username", "admin");
            // password not present
            updateDto.setConfig(updateConfig);
            updateDto.setPasswordTag(Collections.emptySet());  // empty passwordTag

            Map<String, Object> oldConfig = new HashMap<>();
            oldConfig.put("password", "oldSecret123");
            oldConnectionDto.setConfig(oldConfig);

            // Setup definition with NO Password fields
            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
            LinkedHashMap<String, Object> connectionProps = new LinkedHashMap<>();
            LinkedHashMap<String, Object> normalField = new LinkedHashMap<>();
            normalField.put("x-component", "Input");
            connectionProps.put("username", normalField);
            LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
            connection.put("properties", connectionProps);
            properties.put("connection", connection);
            definitionDto.setProperties(properties);

            when(dataSourceDefinitionService.getByDataSourceType(eq("mysql"), eq(user)))
                    .thenReturn(definitionDto);

            doReturn(oldConnectionDto).when(dataSourceService).findById(eq(updateDto.getId()), eq(user));
            doReturn(false).when(dataSourceService).checkRepeatNameBool(eq(user), eq("test-connection"), eq(updateDto.getId()));

            dataSourceService.updateCheck(user, updateDto);

            // password should NOT be preserved because passwordTag is empty
            assertNull(updateDto.getConfig().get("password"),
                    "password should NOT be preserved when passwordTag is empty");
        }

        @Test
        @DisplayName("test updateCheck preserves only fields in passwordTag from old config")
        void testPreservesOnlyPasswordTagFields() {
            Map<String, Object> updateConfig = new HashMap<>();
            updateConfig.put("username", "admin");
            // password and servicePassword not present
            updateDto.setConfig(updateConfig);
            // Only "password" is in passwordTag, not "servicePassword"
            updateDto.setPasswordTag(new HashSet<>(Collections.singletonList("password")));

            Map<String, Object> oldConfig = new HashMap<>();
            oldConfig.put("password", "oldSecret123");
            oldConfig.put("servicePassword", "oldServiceSecret");
            oldConnectionDto.setConfig(oldConfig);

            // Setup definition with Password fields
            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
            LinkedHashMap<String, Object> connectionProps = new LinkedHashMap<>();
            LinkedHashMap<String, Object> passwordField = new LinkedHashMap<>();
            passwordField.put("x-component", "Password");
            connectionProps.put("password", passwordField);
            connectionProps.put("servicePassword", passwordField);
            LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
            connection.put("properties", connectionProps);
            properties.put("connection", connection);
            definitionDto.setProperties(properties);

            when(dataSourceDefinitionService.getByDataSourceType(eq("mysql"), eq(user)))
                    .thenReturn(definitionDto);

            doReturn(oldConnectionDto).when(dataSourceService).findById(eq(updateDto.getId()), eq(user));
            doReturn(false).when(dataSourceService).checkRepeatNameBool(eq(user), eq("test-connection"), eq(updateDto.getId()));

            dataSourceService.updateCheck(user, updateDto);

            // passwordTag gets overwritten by generatePasswordTag, but then only fields in the (now updated) passwordTag are preserved
            // Since configuration props has both password and servicePassword with x-component=Password,
            // passwordTag now contains both after generatePasswordTag runs.
            // So BOTH should be preserved from old config.
            Set<String> resultingPasswordTag = updateDto.getPasswordTag();
            if (resultingPasswordTag != null && resultingPasswordTag.contains("password")) {
                assertEquals("oldSecret123", updateDto.getConfig().get("password"),
                        "password should be preserved");
            }
            if (resultingPasswordTag != null && resultingPasswordTag.contains("servicePassword")) {
                assertEquals("oldServiceSecret", updateDto.getConfig().get("servicePassword"),
                        "servicePassword should be preserved");
            }
        }
    }

    @Nested
    @DisplayName("Method update passwordTag config preservation test")
    class UpdatePasswordTagTest {
        private DataSourceServiceImpl dataSourceService;
        private DataSourceRepository dataSourceRepository;
        private UserDetail user;
        private DataSourceConnectionDto updateDto;
        private DataSourceConnectionDto oldConnection;

        @BeforeEach
        void setUp() {
            dataSourceRepository = mock(DataSourceRepository.class);
            dataSourceService = spy(new DataSourceServiceImpl(dataSourceRepository));
            user = mock(UserDetail.class);

            updateDto = new DataSourceConnectionDto();
            updateDto.setId(new ObjectId());
            updateDto.setName("test-connection");
            updateDto.setDatabase_type("mysql");

            oldConnection = new DataSourceConnectionDto();
            oldConnection.setId(updateDto.getId());
            oldConnection.setName("test-connection");
            oldConnection.setDatabase_type("mysql");
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void masksSchemaPasswordsInReloadedUpdateResponse(boolean definitionAvailable) {
            String key = "rawRedoClientKeyPassword";
            oldConnection.setPdkHash("oracle-hash");
            oldConnection.setConfig(new HashMap<>(Map.of(key, "stored-value", "host", "db")));
            DataSourceDefinitionService definitions = mock(DataSourceDefinitionService.class);
            ReflectionTestUtils.setField(dataSourceService, "dataSourceDefinitionService", definitions);
            DataSourceDefinitionDto definition = new DataSourceDefinitionDto();
            definition.setProperties(new LinkedHashMap<>(Map.of("connection",
                    Map.of("properties", Map.of(key, Map.of("x-component", "Password"))))));
            when(definitions.findByPdkHash("oracle-hash", Integer.MAX_VALUE, user))
                    .thenReturn(definitionAvailable ? definition : null);
            doReturn(false).when(dataSourceService).isAgentReq();
            doReturn(null).when(dataSourceService).updateCheck(user, updateDto);
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId());
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            when(dataSourceRepository.buildUpdateSet(any(), eq(user))).thenReturn(mock(Update.class));
            doNothing().when(dataSourceService).updateAfter(user, oldConnection, null, null);

            DataSourceConnectionDto response = dataSourceService.update(user, updateDto, false);

            if (definitionAvailable) {
                assertNull(response.getConfig().get(key));
                assertEquals("db", response.getConfig().get("host"));
            } else {
                assertNull(response.getConfig());
            }
        }

        @ParameterizedTest
        @CsvSource({
                "false, , stored-key",
                "true, , stored-key",
                "true, ******, stored-key",
                "true, replacement-key, replacement-key",
                "true, '', ''"
        })
        void keepsStoredSslKeyUnlessReplacedOrCleared(boolean includeKey, String submittedKey, String expected) {
            oldConnection.setSslKey("stored-key");
            oldConnection.setSslPass("stored-passphrase");
            oldConnection.setConfig(new HashMap<>(Map.of("sslKey", "stored-key", "sslCert", "public-cert",
                    "sslPass", "stored-passphrase", "sslKeyPassword", "stored-key-password")));
            updateDto.setConfig(new HashMap<>(Map.of("sslCert", "public-cert",
                    "sslPass", "******", "sslKeyPassword", "******")));
            if (includeKey) {
                updateDto.getConfig().put("sslKey", submittedKey);
            }
            doReturn(false).when(dataSourceService).checkRepeatNameBool(user, updateDto.getName(), updateDto.getId());
            doNothing().when(dataSourceService).generatePasswordTag(updateDto, user);
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId());
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            when(dataSourceRepository.buildUpdateSet(any(), eq(user))).thenReturn(mock(Update.class));
            doNothing().when(dataSourceService).updateAfter(user, oldConnection, null, null);

            dataSourceService.update(user, updateDto, false);

            ArgumentCaptor<DataSourceEntity> entity = ArgumentCaptor.forClass(DataSourceEntity.class);
            verify(dataSourceRepository).buildUpdateSet(entity.capture(), eq(user));
            assertEquals(expected, entity.getValue().getConfig().get("sslKey"));
            assertEquals(expected, entity.getValue().getSslKey());
            assertEquals("stored-passphrase", entity.getValue().getSslPass());
            assertEquals("stored-passphrase", entity.getValue().getConfig().get("sslPass"));
            assertEquals("stored-key-password", entity.getValue().getConfig().get("sslKeyPassword"));
            assertEquals("public-cert", entity.getValue().getConfig().get("sslCert"));
        }

        @ParameterizedTest
        @CsvSource({"true, ", "false, ", "true, ******", "true, ''", "true, replacement"})
        void preservesOrUpdatesTopLevelOnlySslCredentialsOnReplace(boolean includeConfig, String submitted) {
            oldConnection.setSslKey("stored-key");
            oldConnection.setSslPass("stored-passphrase");
            updateDto.setSslKey(submitted);
            updateDto.setSslPass(submitted);
            if (includeConfig) {
                updateDto.setConfig(new HashMap<>(Map.of("sslCert", "public-cert")));
                doAnswer(invocation -> {
                    updateDto.setPasswordTag(Set.of("password"));
                    return null;
                }).when(dataSourceService).generatePasswordTag(updateDto, user);
            }
            doReturn(false).when(dataSourceService).checkRepeatNameBool(user, updateDto.getName(), updateDto.getId());
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            DataSourceEntity saved = new DataSourceEntity();
            when(dataSourceRepository.replaceById(any(Query.class), any(DataSourceEntity.class), eq(user)))
                    .thenReturn(saved);

            dataSourceService.updateCheck(user, updateDto);
            dataSourceService.replaceById(updateDto.getId(), updateDto, user);

            ArgumentCaptor<DataSourceEntity> entity = ArgumentCaptor.forClass(DataSourceEntity.class);
            verify(dataSourceRepository).replaceById(any(Query.class), entity.capture(), eq(user));
            boolean keepStored = submitted == null || "******".equals(submitted);
            assertEquals(keepStored ? "stored-key" : submitted, entity.getValue().getSslKey());
            assertEquals(keepStored ? "stored-passphrase" : submitted, entity.getValue().getSslPass());
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void keepsSslPassphrasesOnAccessCodePatch(boolean includeNull) {
            when(user.getAuthType()).thenReturn(AuthType.ACCESS_CODE.getValue());
            oldConnection.setSslPass("stored-passphrase");
            oldConnection.setConfig(Map.of("sslKey", "stored-key", "sslPass", "stored-passphrase",
                    "sslKeyPassword", "stored-key-password"));
            updateDto.setConfig(new HashMap<>(Map.of("sslCert", "public-cert")));
            if (includeNull) {
                updateDto.getConfig().put("sslPass", null);
                updateDto.getConfig().put("sslKeyPassword", null);
            }
            doReturn(false).when(dataSourceService).checkRepeatNameBool(user, updateDto.getName(), updateDto.getId());
            doNothing().when(dataSourceService).generatePasswordTag(updateDto, user);
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId());
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            when(dataSourceRepository.buildUpdateSet(any(), eq(user))).thenReturn(mock(Update.class));
            doNothing().when(dataSourceService).updateAfter(user, oldConnection, null, null);

            dataSourceService.update(user, updateDto, false);

            ArgumentCaptor<DataSourceEntity> entity = ArgumentCaptor.forClass(DataSourceEntity.class);
            verify(dataSourceRepository).buildUpdateSet(entity.capture(), eq(user));
            assertEquals("stored-passphrase", entity.getValue().getConfig().get("sslPass"));
            assertEquals("stored-key-password", entity.getValue().getConfig().get("sslKeyPassword"));
            assertEquals("stored-passphrase", entity.getValue().getSslPass());
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void frontendRootPutPreservesSslCredentialsInExistingEncryptedFormat(boolean mirrorOnly) {
            when(user.getAuthType()).thenReturn(AuthType.USERNAME_LOGIN.getValue());
            oldConnection.setSslKey("synthetic-stored-key");
            oldConnection.setSslPass("synthetic-stored-passphrase");
            oldConnection.setConfig(mirrorOnly ? Map.of("sslCert", "old-public-cert")
                    : Map.of("sslKey", "synthetic-stored-key", "sslPass", "synthetic-stored-passphrase",
                            "sslKeyPassword", "synthetic-stored-key-password"));
            updateDto.setConfig(new HashMap<>(Map.of("sslCert", "new-public-cert")));
            if (!mirrorOnly) {
                updateDto.getConfig().put("sslKey", "******");
                updateDto.getConfig().put("sslPass", "******");
                updateDto.getConfig().put("sslKeyPassword", "******");
            }

            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            doCallRealMethod().when(dataSourceRepository).encryptConfig(any(DataSourceEntity.class));
            when(dataSourceRepository.replaceById(any(Query.class), any(DataSourceEntity.class), eq(user)))
                    .thenReturn(new DataSourceEntity());

            try (MockedStatic<DataPermissionHelper> permission = mockStatic(DataPermissionHelper.class)) {
                permission.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()))
                        .thenAnswer(call -> ((java.util.function.Supplier<?>) call.getArgument(5)).get());
                dataSourceService.replaceOrInsert(updateDto, user);
                permission.verify(() -> DataPermissionHelper.check(eq(user), any(), any(), any(),
                        eq(updateDto.getId().toHexString()), any(), any()));
            }

            ArgumentCaptor<DataSourceEntity> entity = ArgumentCaptor.forClass(DataSourceEntity.class);
            verify(dataSourceRepository).replaceById(any(Query.class), entity.capture(), eq(user));
            DataSourceEntity saved = entity.getValue();
            assertEquals("synthetic-stored-key", saved.getSslKey());
            assertEquals("synthetic-stored-passphrase", saved.getSslPass());
            assertNull(saved.getConfig());
            assertNotNull(saved.getEncryptConfig());
            String config = DSConfigUtil.decrypt(saved.getEncryptConfig());
            assertTrue(config.contains("new-public-cert"));
            assertFalse(config.contains("******"));
            assertEquals(!mirrorOnly, config.contains("synthetic-stored-key-password"));
            assertEquals(!mirrorOnly, config.contains("synthetic-stored-passphrase"));
        }

        @ParameterizedTest
        @CsvSource({"false,sslKey", "true,sslPass", "true,sslKeyPassword", "false,topLevelKey", "true,topLevelPass"})
        void cannotCreateAConnectionFromMaskedSslPlaceholders(boolean specifiedId, String field) {
            if (field.equals("topLevelKey")) {
                updateDto.setSslKey("******");
            } else if (field.equals("topLevelPass")) {
                updateDto.setSslPass("******");
            } else {
                updateDto.setConfig(new HashMap<>(Map.of(field, "******")));
            }
            if (specifiedId) {
                doNothing().when(dataSourceService).beforeSave(updateDto, user);
                when(dataSourceRepository.insert(any(DataSourceEntity.class), eq(user))).thenThrow(
                        new IllegalStateException("would persist the submitted SSL placeholder"));
            } else {
                doThrow(new IllegalStateException("would persist the submitted SSL placeholder"))
                        .when(dataSourceService).save(updateDto, user);
            }

            BizException error = assertThrows(BizException.class, () -> {
                if (specifiedId) {
                    dataSourceService.addWithSpecifiedId(updateDto, user);
                } else {
                    dataSourceService.add(updateDto, user);
                }
            });

            assertEquals("Datasource.SslCredentialRequired", error.getErrorCode());
            verify(dataSourceService, never()).save(eq(updateDto), eq(user));
            verify(dataSourceRepository, never()).insert(any(DataSourceEntity.class), eq(user));
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void frontendRootPutDeniesWritesWithoutEditPermission(boolean exists) {
            when(user.getAuthType()).thenReturn(AuthType.USERNAME_LOGIN.getValue());
            when(dataSourceRepository.existsById(updateDto.getId())).thenReturn(exists);
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            when(dataSourceRepository.replaceOrInsert(any(Query.class), any(DataSourceEntity.class), eq(user)))
                    .thenReturn(new DataSourceEntity());

            try (MockedStatic<DataPermissionHelper> permission = mockStatic(DataPermissionHelper.class)) {
                permission.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()))
                        .thenAnswer(call -> {
                            String id = call.getArgument(4);
                            return ((java.util.function.Supplier<?>) call.getArgument(id == null ? 5 : 6)).get();
                        });
                BizException error = assertThrows(BizException.class, () -> dataSourceService.replaceOrInsert(updateDto, user));
                assertEquals("NotAuthorized", error.getErrorCode());
            }

            verify(dataSourceRepository, never()).replaceOrInsert(any(), any(), any());
            verify(dataSourceRepository, never()).replaceById(any(), any(), any());
            verify(dataSourceRepository, never()).insert(any(DataSourceEntity.class), eq(user));
        }

        @Test
        void frontendRootPutWithoutConfigRetainsTheWholeEncryptedConfig() {
            when(user.getAuthType()).thenReturn(AuthType.USERNAME_LOGIN.getValue());
            when(dataSourceRepository.existsById(updateDto.getId())).thenReturn(true);
            oldConnection.setConfig(Map.of("sslKey", "synthetic-stored-key", "sslPass", "synthetic-stored-pass",
                    "host", "db.example.invalid", "port", 27017, "database", "inventory"));
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            doCallRealMethod().when(dataSourceRepository).encryptConfig(any(DataSourceEntity.class));
            ArgumentCaptor<DataSourceEntity> write = ArgumentCaptor.forClass(DataSourceEntity.class);
            when(dataSourceRepository.replaceOrInsert(any(Query.class), write.capture(), eq(user)))
                    .thenReturn(new DataSourceEntity());
            when(dataSourceRepository.replaceById(any(Query.class), write.capture(), eq(user)))
                    .thenReturn(new DataSourceEntity());

            try (MockedStatic<DataPermissionHelper> permission = mockStatic(DataPermissionHelper.class)) {
                permission.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()))
                        .thenAnswer(call -> ((java.util.function.Supplier<?>) call.getArgument(5)).get());
                dataSourceService.replaceOrInsert(updateDto, user);
            }

            DataSourceEntity saved = write.getValue();
            assertNull(saved.getConfig());
            String config = DSConfigUtil.decrypt(saved.getEncryptConfig());
            assertTrue(config.contains("db.example.invalid"));
            assertTrue(config.contains("27017"));
            assertTrue(config.contains("inventory"));
            assertTrue(config.contains("synthetic-stored-pass"));
        }

        @ParameterizedTest
        @ValueSource(strings = {"dto", "update", "module", "nested", "dotted", "parent"})
        void browserUpsertRejectsSslPlaceholdersBeforeWrite(String operation) {
            when(user.getAuthType()).thenReturn(AuthType.USERNAME_LOGIN.getValue());
            updateDto.setConfig(Map.of("sslKey", "******"));
            Where where = Where.where("_id", updateDto.getId().toHexString());
            Document fields = switch (operation) {
                case "nested" -> new Document("config", Map.of("tls", Map.of("sslKey", "******")));
                case "dotted" -> new Document("config.tls.sslPass", "******");
                case "parent" -> new Document("config.tls", Map.of("sslKeyPassword", "******"));
                default -> new Document("config.sslKey", "******");
            };
            Document update = new Document("module".equals(operation) ? "$setOnInsert" : "$set", fields);
            doNothing().when(dataSourceService).beforeSave(updateDto, user);
            doThrow(new IllegalStateException("would handle the masked update"))
                    .when(dataSourceService).findOne(any(Query.class));

            BizException error = assertThrows(BizException.class, () -> {
                switch (operation) {
                    case "dto" -> dataSourceService.upsertByWhere(where, updateDto, user);
                    case "update", "nested", "dotted", "parent" -> dataSourceService.upsertByWhere(where, update, null, user);
                    case "module" -> dataSourceService.refreshModel(where, update, null, user);
                    default -> throw new AssertionError(operation);
                }
            });

            assertEquals("Datasource.SslCredentialRequired", error.getErrorCode());
        }

        @ParameterizedTest
        @ValueSource(strings = {"MONGODB://tap:******@host/db", "mongodb://:*********@host/db"})
        void rejectsMaskedMongoUriVariantsOnCreateAndRestoresOnEdit(String uri) {
            when(user.getAuthType()).thenReturn(AuthType.USERNAME_LOGIN.getValue());
            updateDto.setId(null);
            updateDto.setConfig(new HashMap<>(Map.of("uri", uri)));
            BizException error = assertThrows(BizException.class, () -> dataSourceService.replaceOrInsert(updateDto, user));
            assertEquals("Datasource.MongoUriPasswordRequired", error.getErrorCode());
            updateDto.setId(oldConnection.getId());
            oldConnection.setConfig(Map.of("uri", "mongodb://tap:stored%40value@host/db"));
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            doNothing().when(dataSourceService).generatePasswordTag(updateDto, user);
            dataSourceService.updateCheck(user, updateDto);
            assertEquals(uri.replaceAll("[*]+", "stored%40value"), updateDto.getConfig().get("uri"));
        }

        @Test
        void cannotRestoreMaskedMongoUriFromPasswordlessConnection() {
            updateDto.setConfig(new HashMap<>(Map.of("uri", "mongodb://tap:******@host/db")));
            oldConnection.setConfig(Map.of("uri", "mongodb://host/db"));
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            doNothing().when(dataSourceService).generatePasswordTag(updateDto, user);
            BizException error = assertThrows(BizException.class, () -> dataSourceService.updateCheck(user, updateDto));
            assertEquals("Datasource.MongoUriPasswordRequired", error.getErrorCode());
        }

        @ParameterizedTest
        @ValueSource(strings = {"both", "topOnly", "configOnly", "replaceConfig", "replaceTop"})
        void browserRootPutRestoresTheEncodedMongoUriPassword(String source) {
            when(user.getAuthType()).thenReturn(AuthType.USERNAME_LOGIN.getValue());
            updateDto.setDatabase_type("mongodb");
            updateDto.setConfig(new HashMap<>(Map.of("uri", "mongodb://tap:******@new.example/db")));
            updateDto.setDatabase_uri("mongodb://tap:*********@new.example/db");
            oldConnection.setConfig(Map.of("uri", "mongodb://tap:synthetic%40value@old.example/db"));
            oldConnection.setDatabase_uri("mongodb://tap:synthetic%40value@old.example/db");
            switch (source) {
                case "topOnly" -> oldConnection.setConfig(Map.of("uri", " "));
                case "configOnly" -> oldConnection.setDatabase_uri(null);
                case "replaceConfig" -> updateDto.getConfig().put("uri", "mongodb://tap:new%40value@new.example/db");
                case "replaceTop" -> updateDto.setDatabase_uri("mongodb://tap:new%40value@new.example/db");
            }
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            doCallRealMethod().when(dataSourceRepository).encryptConfig(any(DataSourceEntity.class));
            when(dataSourceRepository.replaceById(any(Query.class), any(DataSourceEntity.class), eq(user)))
                    .thenReturn(new DataSourceEntity());

            try (MockedStatic<DataPermissionHelper> permissions = mockStatic(DataPermissionHelper.class)) {
                permissions.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()))
                        .thenAnswer(call -> ((java.util.function.Supplier<?>) call.getArgument(5)).get());
                dataSourceService.replaceOrInsert(updateDto, user);
            }
            ArgumentCaptor<DataSourceEntity> entity = ArgumentCaptor.forClass(DataSourceEntity.class);
            verify(dataSourceRepository).replaceById(any(Query.class), entity.capture(), eq(user));
            String expected = source.startsWith("replace") ? "mongodb://tap:new%40value@new.example/db"
                    : "mongodb://tap:synthetic%40value@new.example/db";
            assertEquals(expected, entity.getValue().getDatabase_uri());
            assertTrue(DSConfigUtil.decrypt(entity.getValue().getEncryptConfig()).contains(expected));
        }

        @ParameterizedTest
        @CsvSource({"add, config", "specified, top", "insert, config", "noId, top"})
        void creationRejectsMaskedMongoUri(String operation, String location) {
            when(user.getAuthType()).thenReturn(AuthType.USERNAME_LOGIN.getValue());
            updateDto.setDatabase_type("mongodb");
            if ("config".equals(location)) {
                updateDto.setConfig(new HashMap<>(Map.of("uri", "mongodb://tap:******@localhost/db")));
            } else {
                updateDto.setDatabase_uri("mongodb://tap:*********@localhost/db");
            }
            doNothing().when(dataSourceService).beforeSave(updateDto, user);
            doThrow(new IllegalStateException("would persist the MongoDB placeholder")).when(dataSourceService).save(updateDto, user);
            when(dataSourceRepository.insert(any(DataSourceEntity.class), eq(user)))
                    .thenThrow(new IllegalStateException("would persist the MongoDB placeholder"));
            when(dataSourceRepository.replaceOrInsert(any(Query.class), any(DataSourceEntity.class), eq(user)))
                    .thenThrow(new IllegalStateException("would persist the MongoDB placeholder"));
            if ("noId".equals(operation)) {
                updateDto.setId(null);
            }
            try (MockedStatic<DataPermissionHelper> permissions = mockStatic(DataPermissionHelper.class)) {
                permissions.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()))
                        .thenAnswer(call -> ((java.util.function.Supplier<?>) call.getArgument(5)).get());
                BizException error = assertThrows(BizException.class, () -> {
                    switch (operation) {
                        case "add" -> dataSourceService.add(updateDto, user);
                        case "specified" -> dataSourceService.addWithSpecifiedId(updateDto, user);
                        default -> dataSourceService.replaceOrInsert(updateDto, user);
                    }
                });
                assertEquals("Datasource.MongoUriPasswordRequired", error.getErrorCode());
            }
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void accessCodePutIgnoresMaskedCredentialsAndSavesOtherChanges(boolean exists) {
            when(user.getAuthType()).thenReturn(AuthType.ACCESS_CODE.getValue());
            updateDto.setConfig(Map.of("tls", Map.of("sslKey", "******"), "sslPass", "******",
                    "host", "new-host", "uri", "mongodb://tap:*********@new-host/db"));
            updateDto.setSslKey("******");
            updateDto.setDatabase_uri("mongodb://tap:******@new-host/db");
            oldConnection.setSslKey("stored-key");
            oldConnection.setConfig(Map.of("tls", Map.of("sslKey", "stored-key"), "sslPass", "stored-pass",
                    "uri", "mongodb://tap:saved%40value@old-host/db"));
            doReturn(exists ? oldConnection : null).when(dataSourceService).findById(updateDto.getId(), user);
            doCallRealMethod().when(dataSourceRepository).encryptConfig(any(DataSourceEntity.class));

            dataSourceService.replaceOrInsert(updateDto, user);

            ArgumentCaptor<DataSourceEntity> written = ArgumentCaptor.forClass(DataSourceEntity.class);
            verify(dataSourceRepository).replaceOrInsert(any(Query.class), written.capture(), eq(user));
            DataSourceEntity entity = written.getValue();
            assertNull(entity.getConfig());
            String config = DSConfigUtil.decrypt(entity.getEncryptConfig());
            assertFalse(config.contains("******"));
            assertTrue(config.contains("new-host"));
            assertEquals(exists ? "stored-key" : null, entity.getSslKey());
            assertEquals(exists ? "mongodb://tap:saved%40value@new-host/db" : null, entity.getDatabase_uri());
            if (exists) {
                assertTrue(config.contains("stored-key"));
                assertTrue(config.contains("stored-pass"));
                assertTrue(config.contains("mongodb://tap:saved%40value@new-host/db"));
            }
        }

        @Test
        void accessCodePutWithIdUsesExistingEncryptedFormat() {
            when(user.getAuthType()).thenReturn(AuthType.ACCESS_CODE.getValue());
            updateDto.setConfig(Map.of("sslKey", "synthetic-new-key", "host", "db.example.invalid"));
            doCallRealMethod().when(dataSourceRepository).encryptConfig(any(DataSourceEntity.class));
            doCallRealMethod().when(dataSourceRepository).decryptConfig(any(DataSourceEntity.class));
            when(dataSourceRepository.replaceOrInsert(any(Query.class), any(DataSourceEntity.class), eq(user)))
                    .thenAnswer(invocation -> {
                        DataSourceEntity write = invocation.getArgument(1);
                        DataSourceEntity loaded = new DataSourceEntity();
                        loaded.setEncryptConfig(write.getEncryptConfig());
                        dataSourceRepository.decryptConfig(loaded);
                        return loaded;
                    });

            DataSourceConnectionDto response = dataSourceService.replaceOrInsert(updateDto, user);

            ArgumentCaptor<DataSourceEntity> written = ArgumentCaptor.forClass(DataSourceEntity.class);
            verify(dataSourceRepository).replaceOrInsert(any(Query.class), written.capture(), eq(user));
            assertNull(written.getValue().getConfig());
            assertNotNull(written.getValue().getEncryptConfig());
            assertTrue(DSConfigUtil.decrypt(written.getValue().getEncryptConfig()).contains("synthetic-new-key"));
            assertEquals("synthetic-new-key", response.getConfig().get("sslKey"));
        }

        @Test
        void replaceByIdPersistsConnectionConfigInEncryptedForm() {
            updateDto.setConfig(Map.of("sslKey", "synthetic-restored-key", "sslKeyPassword", "synthetic-passphrase"));
            doCallRealMethod().when(dataSourceRepository).encryptConfig(any(DataSourceEntity.class));

            dataSourceService.replaceById(updateDto.getId(), updateDto, user);

            ArgumentCaptor<DataSourceEntity> written = ArgumentCaptor.forClass(DataSourceEntity.class);
            verify(dataSourceRepository).replaceById(any(Query.class), written.capture(), eq(user));
            assertNull(written.getValue().getConfig());
            String config = DSConfigUtil.decrypt(written.getValue().getEncryptConfig());
            assertTrue(config.contains("synthetic-restored-key"));
            assertTrue(config.contains("synthetic-passphrase"));
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void eachIdlessPutInsertsAnIndependentEncryptedConnection(boolean accessCode) {
            when(user.getAuthType()).thenReturn(accessCode ? AuthType.ACCESS_CODE.getValue() : AuthType.USERNAME_LOGIN.getValue());
            updateDto.setId(null);
            updateDto.setConfig(Map.of("sslKey", "synthetic-new-key"));
            doCallRealMethod().when(dataSourceRepository).encryptConfig(any(DataSourceEntity.class));
            doCallRealMethod().when(dataSourceRepository).decryptConfig(any(DataSourceEntity.class));
            when(dataSourceRepository.insert(any(DataSourceEntity.class), eq(user))).thenAnswer(invocation -> {
                DataSourceEntity entity = invocation.getArgument(0);
                assertNull(entity.getId());
                dataSourceRepository.encryptConfig(entity);
                assertNull(entity.getConfig());
                assertTrue(DSConfigUtil.decrypt(entity.getEncryptConfig()).contains("synthetic-new-key"));
                entity.setId(new ObjectId());
                return entity;
            });

            DataSourceConnectionDto first = dataSourceService.replaceOrInsert(updateDto, user);
            DataSourceConnectionDto second = dataSourceService.replaceOrInsert(updateDto, user);

            verify(dataSourceRepository, times(2)).insert(any(DataSourceEntity.class), eq(user));
            verify(dataSourceRepository, never()).replaceOrInsert(any(Query.class), any(DataSourceEntity.class), eq(user));
            assertNotNull(first.getId());
            assertNotNull(second.getId());
            assertNotEquals(first.getId(), second.getId());
            assertEquals("synthetic-new-key", first.getConfig().get("sslKey"));
            assertEquals("synthetic-new-key", second.getConfig().get("sslKey"));
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void sslMirrorOnlyUpdateSynchronizesExistingConfig(boolean patch) {
            when(user.getAuthType()).thenReturn(AuthType.USERNAME_LOGIN.getValue());
            updateDto.setSslKey("new-key");
            updateDto.setSslPass("new-passphrase");
            oldConnection.setSslKey("old-key");
            oldConnection.setSslPass("old-passphrase");
            oldConnection.setConfig(Map.of("sslKey", "old-key", "sslPass", "old-passphrase", "host", "db.example.invalid"));
            doReturn(false).when(dataSourceService).checkRepeatNameBool(user, updateDto.getName(), updateDto.getId());
            doNothing().when(dataSourceService).generatePasswordTag(updateDto, user);
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            doCallRealMethod().when(dataSourceRepository).encryptConfig(any(DataSourceEntity.class));
            when(dataSourceRepository.replaceById(any(Query.class), any(DataSourceEntity.class), eq(user)))
                    .thenReturn(new DataSourceEntity());

            if (patch) {
                dataSourceService.updateCheck(user, updateDto);
                assertNotNull(updateDto.getConfig());
                assertEquals("new-key", updateDto.getConfig().get("sslKey"));
                assertEquals("new-passphrase", updateDto.getConfig().get("sslPass"));
                assertEquals("db.example.invalid", updateDto.getConfig().get("host"));
            } else {
                try (MockedStatic<DataPermissionHelper> permissions = mockStatic(DataPermissionHelper.class)) {
                    permissions.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()))
                            .thenAnswer(call -> ((java.util.function.Supplier<?>) call.getArgument(5)).get());
                    dataSourceService.replaceOrInsert(updateDto, user);
                }
                ArgumentCaptor<DataSourceEntity> written = ArgumentCaptor.forClass(DataSourceEntity.class);
                verify(dataSourceRepository).replaceById(any(Query.class), written.capture(), eq(user));
                String config = DSConfigUtil.decrypt(written.getValue().getEncryptConfig());
                assertTrue(config.contains("new-key"));
                assertTrue(config.contains("new-passphrase"));
                assertTrue(config.contains("db.example.invalid"));
            }
            assertEquals("old-key", oldConnection.getConfig().get("sslKey"));
        }

        @Test
        void frontendRootPutForMissingIdInsertsWithoutReplacingAConnection() {
            when(user.getAuthType()).thenReturn(AuthType.USERNAME_LOGIN.getValue());
            updateDto.setConfig(Map.of("sslKey", "synthetic-new-key"));
            doReturn(null).when(dataSourceService).findById(updateDto.getId(), user);
            doCallRealMethod().when(dataSourceRepository).encryptConfig(any(DataSourceEntity.class));
            doCallRealMethod().when(dataSourceRepository).decryptConfig(any(DataSourceEntity.class));
            when(dataSourceRepository.insert(any(DataSourceEntity.class), eq(user))).thenAnswer(call -> {
                DataSourceEntity entity = call.getArgument(0);
                dataSourceRepository.encryptConfig(entity);
                assertNull(entity.getConfig());
                assertNotNull(entity.getEncryptConfig());
                return entity;
            });

            try (MockedStatic<DataPermissionHelper> permission = mockStatic(DataPermissionHelper.class)) {
                permission.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()))
                        .thenAnswer(call -> ((java.util.function.Supplier<?>) call.getArgument(5)).get());
                DataSourceConnectionDto response = dataSourceService.replaceOrInsert(updateDto, user);
                assertEquals(updateDto.getConfig(), response.getConfig());
            }

            ArgumentCaptor<DataSourceEntity> inserted = ArgumentCaptor.forClass(DataSourceEntity.class);
            verify(dataSourceRepository).insert(inserted.capture(), eq(user));
            assertEquals(updateDto.getId(), inserted.getValue().getId());
            verify(dataSourceRepository, never()).replaceOrInsert(any(), any(), any());
        }

        @ParameterizedTest
        @CsvSource({"******, stored", "new-value, new-value", "'', ''"})
        void restoresNestedSslAtItsOwnPath(String submitted, String expected) {
            oldConnection.setConfig(Map.of("tls", Map.of("sslKey", "stored", "sslPass", "stored-pass")));
            updateDto.setConfig(new HashMap<>(Map.of("tls", Map.of("sslKey", submitted, "sslCert", "public"))));
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            doNothing().when(dataSourceService).generatePasswordTag(updateDto, user);
            dataSourceService.updateCheck(user, updateDto);
            assertEquals(Map.of("sslKey", expected, "sslPass", "stored-pass", "sslCert", "public"),
                    updateDto.getConfig().get("tls"));
        }

        @ParameterizedTest
        @CsvSource({"new-key, ******, new-key", "******, new-key, new-key", "******, '', ''", "new-key, , new-key"})
        void updatesNestedTlsAndItsMatchingLegacyMirror(String mirror, String nested, String expected) {
            oldConnection.setSslKey("stored-key");
            oldConnection.setConfig(Map.of("tls", Map.of("sslKey", "stored-key", "sslCert", "public"),
                    "other", Map.of("sslKey", "independent-key")));
            updateDto.setSslKey(mirror);
            if (nested != null) {
                updateDto.setConfig(Map.of("tls", Map.of("sslKey", nested, "sslCert", "public")));
            }
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            doNothing().when(dataSourceService).generatePasswordTag(updateDto, user);
            dataSourceService.updateCheck(user, updateDto);

            assertEquals(expected, updateDto.getSslKey());
            assertNotNull(updateDto.getConfig());
            assertEquals(Map.of("sslKey", expected, "sslCert", "public"), updateDto.getConfig().get("tls"));
            assertEquals(Map.of("sslKey", "independent-key"), updateDto.getConfig().get("other"));
            assertEquals("stored-key", ((Map<?, ?>) oldConnection.getConfig().get("tls")).get("sslKey"));
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void patchPreservesOmittedTlsBlockAndClearsExplicitNull(boolean clear) {
            Map<String, Object> tls = Map.of("sslKey", "stored-key", "sslCert", "public", "sslValidate", true);
            oldConnection.setConfig(Map.of("tls", tls));
            updateDto.setConfig(new HashMap<>(Map.of("host", "edited")));
            if (clear) {
                updateDto.getConfig().put("tls", null);
            }
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            doNothing().when(dataSourceService).generatePasswordTag(updateDto, user);

            dataSourceService.updateCheck(user, updateDto);

            assertEquals(clear ? null : tls, updateDto.getConfig().get("tls"));
            assertEquals("edited", updateDto.getConfig().get("host"));
            assertEquals(tls, oldConnection.getConfig().get("tls"));
        }

        private void useMongoUriMapping() {
            DataSourceDefinitionService definitions = mock(DataSourceDefinitionService.class);
            ReflectionTestUtils.setField(dataSourceService, "dataSourceDefinitionService", definitions);
            ReflectionTestUtils.setField(dataSourceService, "modulesService", mock(ModulesService.class, CALLS_REAL_METHODS));
            DataSourceDefinitionDto definition = new DataSourceDefinitionDto();
            var uri = new LinkedHashMap<>(Map.of("apiServerKey", "database_uri"));
            var properties = new LinkedHashMap<>(Map.of("uri", uri));
            var connection = new LinkedHashMap<>(Map.of("properties", properties));
            definition.setProperties(new LinkedHashMap<>(Map.of("connection", connection)));
            definition.setType("mongodb");
            when(definitions.getByDataSourceType(List.of("mongodb"), user)).thenReturn(List.of(definition));
            when(definitions.getByDataSourceType("mongodb", user)).thenReturn(definition);
        }

        @ParameterizedTest
        @ValueSource(strings = {"config", "top", "mixed", "fields"})
        void patchDistinguishesMongoFieldEditsFromGetEchoes(String edit) {
            useMongoUriMapping();
            ObjectId id = oldConnection.getId();
            String original = "mongodb://demo:saved@old/db?authSource=old";
            oldConnection.setDatabase_type("mongodb");
            oldConnection.setDatabase_uri(original);
            oldConnection.setConfig(Map.of("uri", original));
            updateDto.setDatabase_type("mongodb");
            updateDto.setDatabase_uri(original);
            updateDto.setConfig(new HashMap<>(oldConnection.getConfig()));
            var fields = new com.tapdata.tm.base.dto.Field();
            doReturn(false).when(dataSourceService).isAgentReq();
            doReturn(updateDto).when(dataSourceService).findById(id, fields, user);
            doReturn(oldConnection).when(dataSourceService).findById(id, user);

            DataSourceConnectionDto form = dataSourceService.getById(id, fields, true, user);
            assertEquals("old:27017", form.getDatabase_host());
            assertEquals("db", form.getDatabase_name());
            assertEquals("demo", form.getDatabase_username());
            assertEquals("authSource=old", form.getAdditionalString());
            assertEquals("mongodb://demo:*********@old/db?authSource=old", form.getDatabase_uri());
            assertEquals("mongodb://demo:******@old/db?authSource=old", form.getConfig().get("uri"));

            String editedUri = "mongodb://edited:******@new:27018/newdb?authSource=admin";
            String expected = "mongodb://edited:saved@new:27018/newdb?authSource=admin";
            switch (edit) {
                case "config" -> form.getConfig().put("uri", editedUri);
                case "top" -> form.setDatabase_uri(editedUri);
                case "mixed" -> {
                    form.getConfig().put("uri", editedUri);
                    form.setDatabase_host("override:27019");
                    form.setPlain_password("new@value");
                    expected = "mongodb://edited:new%40value@override:27019/newdb?authSource=admin";
                }
                case "fields" -> {
                    form.setDatabase_host("new:27018");
                    form.setDatabase_username("edited");
                    form.setDatabase_name("newdb");
                    form.setAdditionalString("authSource=admin");
                }
                default -> throw new AssertionError(edit);
            }
            dataSourceService.updateCheck(user, form);

            assertEquals(expected, form.getConfig().get("uri"));
            assertEquals(expected, form.getDatabase_uri());
            assertEquals(original, oldConnection.getDatabase_uri());
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void patchKeepsTheEditedUriWhenTheOtherIsAnEcho(boolean editConfig) {
            useMongoUriMapping();
            oldConnection.setDatabase_type("mongodb");
            oldConnection.setDatabase_uri("mongodb://tap:saved%40value@old-host/db");
            oldConnection.setConfig(Map.of("uri", oldConnection.getDatabase_uri()));
            updateDto.setDatabase_type("mongodb");
            String edited = "new-host:27018/new-db?authSource=admin";
            String original = "old-host/db";
            updateDto.setDatabase_uri("mongodb://tap:*********@" + (editConfig ? original : edited));
            updateDto.setConfig(Map.of("uri", "mongodb://tap:******@" + (editConfig ? edited : original)));
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);

            dataSourceService.updateCheck(user, updateDto);

            String expected = "mongodb://tap:saved%40value@new-host:27018/new-db?authSource=admin";
            assertEquals(expected, updateDto.getConfig().get("uri"));
            assertEquals(expected, updateDto.getDatabase_uri());
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void mongoFieldEditsTakePrecedenceOverEchoedMaskedUris(boolean replacePassword) {
            oldConnection.setDatabase_type("mongodb");
            oldConnection.setDatabase_uri("mongodb://tap:saved%40value@old-host/db");
            oldConnection.setConfig(Map.of("uri", oldConnection.getDatabase_uri()));
            updateDto.setDatabase_type("mongodb");
            updateDto.setDatabase_uri("mongodb://tap:*********@old-host/db");
            updateDto.setConfig(Map.of("uri", "mongodb://tap:******@old-host/db"));
            updateDto.setDatabase_host("new-host:27018");
            updateDto.setDatabase_name("new-db");
            updateDto.setDatabase_username("edited");
            if (replacePassword) {
                updateDto.setPlain_password("new@value");
            }
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            useMongoUriMapping();

            dataSourceService.updateCheck(user, updateDto);

            String password = replacePassword ? "new%40value" : "saved%40value";
            String expected = "mongodb://edited:" + password + "@new-host:27018/new-db";
            assertEquals(expected, updateDto.getDatabase_uri());
            assertEquals(expected, updateDto.getConfig().get("uri"));
            assertEquals("", updateDto.getPlain_password());
        }

        @Test
        void accessCodeDtoUpsertResolvesPlaceholdersUsingWhere() {
            when(user.getAuthType()).thenReturn(AuthType.ACCESS_CODE.getValue());
            Where where = Where.where("name", "test-connection");
            updateDto.setConfig(Map.of("host", "edited", "sslKey", "******"));
            DataSourceEntity stored = new DataSourceEntity();
            stored.setConfig(Map.of("sslKey", "saved-key"));
            when(dataSourceRepository.findOne(where, user)).thenReturn(Optional.of(stored));
            doNothing().when(dataSourceService).beforeSave(updateDto, user);
            when(dataSourceRepository.filterToQuery(any(Filter.class))).thenReturn(new Query());

            dataSourceService.upsertByWhere(where, updateDto, user);

            ArgumentCaptor<DataSourceEntity> write = ArgumentCaptor.forClass(DataSourceEntity.class);
            verify(dataSourceRepository).upsert(any(Query.class), write.capture(), eq(user));
            assertEquals(Map.of("host", "edited", "sslKey", "saved-key"), write.getValue().getConfig());
        }

        @Test
        void accessCodeUpdateWithOnlyPlaceholdersIsANoOp() {
            when(user.getAuthType()).thenReturn(AuthType.ACCESS_CODE.getValue());
            Where where = Where.where("_id", updateDto.getId().toHexString());
            Document update = new Document("$set", new Document("config.tls.sslKey", "******"))
                    .append("$setOnInsert", new Document("sslPass", "******"));

            assertEquals(0, dataSourceService.upsertByWhere(where, update, null, user));
            verify(dataSourceRepository, never()).update(any(Query.class), any(Update.class), any());
        }

        @ParameterizedTest
        @ValueSource(strings = {"dotted", "insert", "empty"})
        void accessCodeModuleUpdateOmitsMaskedWritesOnly(String mode) {
            when(user.getAuthType()).thenReturn(AuthType.ACCESS_CODE.getValue());
            Where where = Where.where("_id", updateDto.getId().toHexString());
            Document fields = switch (mode) {
                case "insert" -> new Document("sslPass", "******");
                default -> new Document("config.tls.sslKey", "******");
            };
            if (!"empty".equals(mode)) {
                fields.put("name", "edited");
            }
            String operator = "insert".equals(mode) ? "$setOnInsert" : "$set";
            Document update = new Document(operator, fields);
            UserService users = mock(UserService.class);
            ReflectionTestUtils.setField(dataSourceService, "userService", users);
            oldConnection.setUserId(new ObjectId().toHexString());
            when(users.loadUserById(any(ObjectId.class))).thenReturn(user);
            doReturn(oldConnection).when(dataSourceService).findOne(any(Query.class));
            when(dataSourceRepository.filterToQuery(any(Filter.class))).thenReturn(new Query());
            when(dataSourceRepository.update(any(Query.class), any(Update.class), eq(user)))
                    .thenReturn(UpdateResult.acknowledged(1, 1L, null));

            long count = dataSourceService.refreshModel(where, update, null, user);

            if ("empty".equals(mode)) {
                assertEquals(0, count);
                verify(dataSourceRepository, never()).update(any(Query.class), any(Update.class), eq(user));
                return;
            }
            ArgumentCaptor<Update> write = ArgumentCaptor.forClass(Update.class);
            verify(dataSourceRepository).update(any(Query.class), write.capture(), eq(user));
            Map<?, ?> saved = (Map<?, ?>) write.getValue().getUpdateObject().get(operator);
            assertEquals("edited", saved.get("name"));
            assertFalse(saved.toString().contains("******"));
        }

        @Test
        void patchRestoresMongoUriFromLegacyTopLevelOnly() {
            oldConnection.setDatabase_uri("mongodb://tap:saved%40value@old.example/db");
            updateDto.setDatabase_type("mongodb");
            updateDto.setConfig(Map.of("uri", "mongodb://tap:******@new.example/db"));
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            doNothing().when(dataSourceService).generatePasswordTag(updateDto, user);

            dataSourceService.updateCheck(user, updateDto);

            assertEquals("mongodb://tap:saved%40value@new.example/db", updateDto.getConfig().get("uri"));
        }

        @ParameterizedTest
        @ValueSource(strings = {"", "  "})
        void rejectsSslPlaceholderWhenStoredConfigValueIsBlank(String blank) {
            oldConnection.setSslKey("legacy-key");
            oldConnection.setConfig(Map.of("sslKey", blank));
            updateDto.setConfig(Map.of("sslKey", "******"));
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            doNothing().when(dataSourceService).generatePasswordTag(updateDto, user);

            BizException error = assertThrows(BizException.class, () -> dataSourceService.updateCheck(user, updateDto));

            assertEquals("Datasource.SslCredentialRequired", error.getErrorCode());
            assertEquals("legacy-key", oldConnection.getSslKey());
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void updatesListEntryAndLegacyMirrorInBothDirections(boolean editTop) {
            oldConnection.setSslKey("old");
            oldConnection.setConfig(Map.of("endpoints", List.of(Map.of("sslKey", "other"), Map.of("sslKey", "old"))));
            updateDto.setSslKey(editTop ? "new-key" : "******");
            updateDto.setConfig(Map.of("endpoints", List.of(Map.of("sslKey", "******"),
                    Map.of("sslKey", editTop ? "******" : "new-key"))));
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);
            doNothing().when(dataSourceService).generatePasswordTag(updateDto, user);

            dataSourceService.updateCheck(user, updateDto);

            assertEquals("new-key", updateDto.getSslKey());
            assertEquals(List.of(Map.of("sslKey", "other"), Map.of("sslKey", "new-key")), updateDto.getConfig().get("endpoints"));
            assertEquals(List.of(Map.of("sslKey", "other"), Map.of("sslKey", "old")), oldConnection.getConfig().get("endpoints"));
        }

        @Test
        void explicitMirrorReplacementTakesPrecedenceOverEchoedConfig() {
            oldConnection.setSslKey("old-key");
            oldConnection.setSslPass("old-passphrase");
            oldConnection.setConfig(new HashMap<>(Map.of("sslKey", "old-key", "sslPass", "old-passphrase")));
            updateDto.setSslKey("new-key");
            updateDto.setSslPass("new-passphrase");
            updateDto.setConfig(new HashMap<>(oldConnection.getConfig()));
            DataSourceDefinitionService definitions = mock(DataSourceDefinitionService.class);
            ReflectionTestUtils.setField(dataSourceService, "dataSourceDefinitionService", definitions);
            ReflectionTestUtils.setField(dataSourceService, "modulesService",
                    mock(ModulesService.class, CALLS_REAL_METHODS));
            DataSourceDefinitionDto definition = new DataSourceDefinitionDto();
            var fields = new LinkedHashMap<>(Map.of(
                    "sslKey", new LinkedHashMap<>(Map.of("apiServerKey", "sslKey", "x-component", "TextFileReader")),
                    "sslPass", new LinkedHashMap<>(Map.of("apiServerKey", "sslPass", "x-component", "Password"))));
            definition.setProperties(new LinkedHashMap<>(Map.of("connection",
                    new LinkedHashMap<>(Map.of("properties", fields)))));
            when(definitions.getByDataSourceType(updateDto.getDatabase_type(), user)).thenReturn(definition);
            doReturn(false).when(dataSourceService).checkRepeatNameBool(user, updateDto.getName(), updateDto.getId());
            doReturn(oldConnection).when(dataSourceService).findById(updateDto.getId(), user);

            dataSourceService.updateCheck(user, updateDto);

            assertEquals("new-key", updateDto.getSslKey());
            assertEquals("new-passphrase", updateDto.getSslPass());
            assertEquals("new-key", updateDto.getConfig().get("sslKey"));
            assertEquals("new-passphrase", updateDto.getConfig().get("sslPass"));
        }

        @Test
        @DisplayName("test update preserves password from old config when missing in new config - using passwordTag")
        void testPreservesPasswordFromOldConfigUsingPasswordTag() {
            // updateDto config missing password fields
            Map<String, Object> updateConfig = new HashMap<>();
            updateConfig.put("username", "admin");
            // "password" key is completely missing from config
            updateDto.setConfig(updateConfig);
            updateDto.setPasswordTag(new HashSet<>(Arrays.asList("password", "mqPassword")));

            // oldConnection has password values
            Map<String, Object> oldConfig = new HashMap<>();
            oldConfig.put("password", "oldSecret123");
            oldConfig.put("mqPassword", "oldMqSecret456");
            oldConfig.put("username", "oldAdmin");
            oldConnection.setConfig(oldConfig);

            try (MockedStatic<DataSourceServiceUtil> dsUtilMock = mockStatic(DataSourceServiceUtil.class)) {
                // Mock updateCheck to return null (no name change)
                doReturn(null).when(dataSourceService).updateCheck(eq(user), eq(updateDto));

                // Mock findById for old connection lookup (ObjectId overload)
                doReturn(oldConnection).when(dataSourceService).findById(eq(updateDto.getId()));

                // Mock repository operations
                when(dataSourceRepository.buildUpdateSet(any(), eq(user))).thenReturn(mock(Update.class));

                // Mock findById after save (ObjectId, UserDetail overload)
                DataSourceConnectionDto updatedResult = new DataSourceConnectionDto();
                updatedResult.setId(updateDto.getId());
                updatedResult.setDatabase_type("mysql");
                updatedResult.setConfig(new HashMap<>(updateDto.getConfig()));
                doReturn(updatedResult).when(dataSourceService).findById(eq(updateDto.getId()), eq(user));

                // Execute with changeLast=false
                DataSourceConnectionDto result = dataSourceService.update(user, updateDto, false);

                // Verify passwords were preserved from old config when keys were missing in update config
                assertNotNull(updateDto.getConfig());
                assertEquals("oldSecret123", updateDto.getConfig().get("password"),
                        "password should be preserved from old connection when missing in update config");
                assertEquals("oldMqSecret456", updateDto.getConfig().get("mqPassword"),
                        "mqPassword should be preserved from old connection when missing in update config");
                assertEquals("admin", updateDto.getConfig().get("username"),
                        "username should remain as set in update config");

                assertNotNull(result);
                verify(dataSourceService, times(1)).updateCheck(eq(user), eq(updateDto));
                assertNull(result.getConfig().get("password"));
                assertNull(result.getConfig().get("mqPassword"));
                assertEquals("admin", result.getConfig().get("username"));
            }
        }

        @Test
        @DisplayName("test update does not overwrite existing password in new config")
        void testDoesNotOverwriteExistingPassword() {
            // updateDto config already has password set
            Map<String, Object> updateConfig = new HashMap<>();
            updateConfig.put("password", "newSecret999");
            updateConfig.put("username", "newAdmin");
            updateDto.setConfig(updateConfig);
            updateDto.setPasswordTag(new HashSet<>(Arrays.asList("password", "mqPassword")));

            // oldConnection has different password
            Map<String, Object> oldConfig = new HashMap<>();
            oldConfig.put("password", "oldSecret123");
            oldConfig.put("mqPassword", "oldMqSecret456");
            oldConnection.setConfig(oldConfig);

            try (MockedStatic<DataSourceServiceUtil> dsUtilMock = mockStatic(DataSourceServiceUtil.class)) {
                doReturn(null).when(dataSourceService).updateCheck(eq(user), eq(updateDto));
                doReturn(oldConnection).when(dataSourceService).findById(eq(updateDto.getId()));
                when(dataSourceRepository.buildUpdateSet(any(), eq(user))).thenReturn(mock(Update.class));

                DataSourceConnectionDto updatedResult = new DataSourceConnectionDto();
                updatedResult.setId(updateDto.getId());
                updatedResult.setDatabase_type("mysql");
                updatedResult.setConfig(new HashMap<>(updateDto.getConfig()));
                doReturn(updatedResult).when(dataSourceService).findById(eq(updateDto.getId()), eq(user));

                dataSourceService.update(user, updateDto, false);

                // password should remain as new value (already present in config, not missing)
                assertEquals("newSecret999", updateDto.getConfig().get("password"),
                        "existing password should NOT be overwritten");
                // mqPassword is missing from update config, so it should be preserved
                assertEquals("oldMqSecret456", updateDto.getConfig().get("mqPassword"),
                        "missing mqPassword should be preserved from old config");
            }
        }

        @Test
        @DisplayName("test update only preserves keys in passwordTag")
        void testOnlyPreservesPasswordTagKeys() {
            Map<String, Object> updateConfig = new HashMap<>();
            updateConfig.put("username", "admin");
            // both password and servicePassword are missing
            updateDto.setConfig(updateConfig);
            // Only "password" in passwordTag, not "servicePassword"
            updateDto.setPasswordTag(new HashSet<>(Collections.singletonList("password")));

            Map<String, Object> oldConfig = new HashMap<>();
            oldConfig.put("password", "oldSecret123");
            oldConfig.put("servicePassword", "oldServiceSecret");
            oldConnection.setConfig(oldConfig);

            try (MockedStatic<DataSourceServiceUtil> dsUtilMock = mockStatic(DataSourceServiceUtil.class)) {
                doReturn(null).when(dataSourceService).updateCheck(eq(user), eq(updateDto));
                doReturn(oldConnection).when(dataSourceService).findById(eq(updateDto.getId()));
                when(dataSourceRepository.buildUpdateSet(any(), eq(user))).thenReturn(mock(Update.class));

                DataSourceConnectionDto updatedResult = new DataSourceConnectionDto();
                updatedResult.setId(updateDto.getId());
                updatedResult.setDatabase_type("mysql");
                updatedResult.setConfig(new HashMap<>(updateDto.getConfig()));
                doReturn(updatedResult).when(dataSourceService).findById(eq(updateDto.getId()), eq(user));

                dataSourceService.update(user, updateDto, false);

                // Only "password" should be preserved (it's in passwordTag)
                assertEquals("oldSecret123", updateDto.getConfig().get("password"),
                        "password (in passwordTag) should be preserved from old config");
                // "servicePassword" should NOT be preserved (not in passwordTag)
                assertNull(updateDto.getConfig().get("servicePassword"),
                        "servicePassword (not in passwordTag) should NOT be preserved");
            }
        }

        @Test
        @DisplayName("test update with empty passwordTag preserves nothing")
        void testEmptyPasswordTagPreservesNothing() {
            Map<String, Object> updateConfig = new HashMap<>();
            updateConfig.put("username", "admin");
            // password is missing from config
            updateDto.setConfig(updateConfig);
            updateDto.setPasswordTag(Collections.emptySet());  // empty passwordTag

            Map<String, Object> oldConfig = new HashMap<>();
            oldConfig.put("password", "oldSecret123");
            oldConnection.setConfig(oldConfig);

            try (MockedStatic<DataSourceServiceUtil> dsUtilMock = mockStatic(DataSourceServiceUtil.class)) {
                doReturn(null).when(dataSourceService).updateCheck(eq(user), eq(updateDto));
                doReturn(oldConnection).when(dataSourceService).findById(eq(updateDto.getId()));
                when(dataSourceRepository.buildUpdateSet(any(), eq(user))).thenReturn(mock(Update.class));

                DataSourceConnectionDto updatedResult = new DataSourceConnectionDto();
                updatedResult.setId(updateDto.getId());
                updatedResult.setDatabase_type("mysql");
                updatedResult.setConfig(new HashMap<>(updateDto.getConfig()));
                doReturn(updatedResult).when(dataSourceService).findById(eq(updateDto.getId()), eq(user));

                dataSourceService.update(user, updateDto, false);

                // password should NOT be preserved because passwordTag is empty
                assertNull(updateDto.getConfig().get("password"),
                        "password should NOT be preserved when passwordTag is empty");
            }
        }

        @Test
        @DisplayName("test update with null oldConnection skips preservation")
        void testNullOldConnectionSkipsPreservation() {
            Map<String, Object> updateConfig = new HashMap<>();
            updateConfig.put("username", "admin");
            updateDto.setConfig(updateConfig);
            updateDto.setPasswordTag(new HashSet<>(Arrays.asList("password")));

            try (MockedStatic<DataSourceServiceUtil> dsUtilMock = mockStatic(DataSourceServiceUtil.class)) {
                doReturn(null).when(dataSourceService).updateCheck(eq(user), eq(updateDto));
                // oldConnection == null when findById returns null
                doReturn(null).when(dataSourceService).findById(eq(updateDto.getId()));
                when(dataSourceRepository.buildUpdateSet(any(), eq(user))).thenReturn(mock(Update.class));

                DataSourceConnectionDto updatedResult = new DataSourceConnectionDto();
                updatedResult.setId(updateDto.getId());
                updatedResult.setDatabase_type("mysql");
                updatedResult.setConfig(new HashMap<>(updateDto.getConfig()));
                doReturn(updatedResult).when(dataSourceService).findById(eq(updateDto.getId()), eq(user));

                // Should not throw NPE
                assertDoesNotThrow(() -> dataSourceService.update(user, updateDto, false));

                // password should not exist in config (no oldConnection to copy from)
                assertNull(updateDto.getConfig().get("password"));
            }
        }
    }

    @Nested
    @DisplayName("Method buildDefinitionParam passwordTag test")
    class BuildDefinitionParamTest {
        private DataSourceServiceImpl dataSourceService;
        private DataSourceRepository dataSourceRepository;
        private DataSourceDefinitionService dataSourceDefinitionService;
        private ModulesService modulesService;
        private UserDetail user;

        @BeforeEach
        void setUp() {
            dataSourceRepository = mock(DataSourceRepository.class);
            dataSourceDefinitionService = mock(DataSourceDefinitionService.class);
            modulesService = mock(ModulesService.class);
            dataSourceService = spy(new DataSourceServiceImpl(dataSourceRepository));
            ReflectionTestUtils.setField(dataSourceService, "dataSourceDefinitionService", dataSourceDefinitionService);
            ReflectionTestUtils.setField(dataSourceService, "modulesService", modulesService);
            user = mock(UserDetail.class);
        }

        @Test
        @DisplayName("test buildDefinitionParam sets passwordTag on each item")
        void testSetsPasswordTagOnItems() {
            List<DataSourceConnectionDto> items = new ArrayList<>();

            DataSourceConnectionDto item1 = new DataSourceConnectionDto();
            item1.setDatabase_type("mysql");
            items.add(item1);

            DataSourceConnectionDto item2 = new DataSourceConnectionDto();
            item2.setDatabase_type("oracle");
            items.add(item2);

            // Setup definition for mysql with password fields
            DataSourceDefinitionDto definitionDto1 = new DataSourceDefinitionDto();
            definitionDto1.setType("mysql");
            definitionDto1.setPdkHash("mysqlHash");
            LinkedHashMap<String, Object> properties1 = new LinkedHashMap<>();
            LinkedHashMap<String, Object> connProps1 = new LinkedHashMap<>();
            LinkedHashMap<String, Object> passwordField = new LinkedHashMap<>();
            passwordField.put("x-component", "Password");
            connProps1.put("password", passwordField);
            connProps1.put("mqPassword", passwordField);
            LinkedHashMap<String, Object> connection1 = new LinkedHashMap<>();
            connection1.put("properties", connProps1);
            properties1.put("connection", connection1);
            definitionDto1.setProperties(properties1);

            // Setup definition for oracle with different password fields
            DataSourceDefinitionDto definitionDto2 = new DataSourceDefinitionDto();
            definitionDto2.setType("oracle");
            definitionDto2.setPdkHash("oracleHash");
            LinkedHashMap<String, Object> properties2 = new LinkedHashMap<>();
            LinkedHashMap<String, Object> connProps2 = new LinkedHashMap<>();
            connProps2.put("password", passwordField);
            connProps2.put("servicePassword", passwordField);
            LinkedHashMap<String, Object> connection2 = new LinkedHashMap<>();
            connection2.put("properties", connProps2);
            properties2.put("connection", connection2);
            definitionDto2.setProperties(properties2);

            List<DataSourceDefinitionDto> definitionDtoList = Arrays.asList(definitionDto1, definitionDto2);
            when(dataSourceDefinitionService.getByDataSourceType(anyList(), eq(user)))
                    .thenReturn(definitionDtoList);

            dataSourceService.buildDefinitionParam(items, user);

            // Verify item1 (mysql) passwordTag
            Set<String> passwordTag1 = item1.getPasswordTag();
            assertNotNull(passwordTag1);
            assertEquals(2, passwordTag1.size());
            assertTrue(passwordTag1.contains("password"));
            assertTrue(passwordTag1.contains("mqPassword"));

            // Verify item2 (oracle) passwordTag
            Set<String> passwordTag2 = item2.getPasswordTag();
            assertNotNull(passwordTag2);
            assertEquals(2, passwordTag2.size());
            assertTrue(passwordTag2.contains("password"));
            assertTrue(passwordTag2.contains("servicePassword"));

            // Verify modulesService.analyzeApiServerKey was called for both items
            verify(modulesService, times(2)).analyzeApiServerKey(any(DataSourceConnectionDto.class), any(LinkedHashMap.class), isNull());
        }

        @Test
        @DisplayName("test buildDefinitionParam with empty items returns early")
        void testEmptyItemsReturnsEarly() {
            List<DataSourceConnectionDto> items = new ArrayList<>();
            dataSourceService.buildDefinitionParam(items, user);

            verify(dataSourceDefinitionService, never()).getByDataSourceType(anyList(), eq(user));
            verify(modulesService, never()).analyzeApiServerKey(any(), any(), any());
        }

        @Test
        @DisplayName("test buildDefinitionParam with null items returns early")
        void testNullItemsReturnsEarly() {
            dataSourceService.buildDefinitionParam(null, user);

            verify(dataSourceDefinitionService, never()).getByDataSourceType(anyList(), eq(user));
            verify(modulesService, never()).analyzeApiServerKey(any(), any(), any());
        }

        @Test
        @DisplayName("test buildDefinitionParam when definition has no Password x-component fields")
        void testNoPasswordXComponentFields() {
            List<DataSourceConnectionDto> items = new ArrayList<>();
            DataSourceConnectionDto item = new DataSourceConnectionDto();
            item.setDatabase_type("mysql");
            items.add(item);

            // Definition with no Password fields
            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            definitionDto.setType("mysql");
            definitionDto.setPdkHash("mysqlHash");
            LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
            LinkedHashMap<String, Object> connProps = new LinkedHashMap<>();
            LinkedHashMap<String, Object> normalField = new LinkedHashMap<>();
            normalField.put("x-component", "Input");
            connProps.put("username", normalField);
            connProps.put("host", normalField);
            LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
            connection.put("properties", connProps);
            properties.put("connection", connection);
            definitionDto.setProperties(properties);

            List<DataSourceDefinitionDto> definitionDtoList = Collections.singletonList(definitionDto);
            when(dataSourceDefinitionService.getByDataSourceType(anyList(), eq(user)))
                    .thenReturn(definitionDtoList);

            dataSourceService.buildDefinitionParam(items, user);

            Set<String> passwordTag = item.getPasswordTag();
            assertNotNull(passwordTag);
            assertTrue(passwordTag.isEmpty(),
                    "passwordTag should be empty when no Password x-component fields exist");
            verify(modulesService, times(1)).analyzeApiServerKey(any(DataSourceConnectionDto.class), any(LinkedHashMap.class), isNull());
        }

        @Test
        @DisplayName("test buildDefinitionParam skips error passwordTag when connection is not LinkedHashMap")
        void testConnectionNotLinkedHashMap() {
            List<DataSourceConnectionDto> items = new ArrayList<>();
            DataSourceConnectionDto item = new DataSourceConnectionDto();
            item.setDatabase_type("mysql");
            items.add(item);

            // Definition where connection is not a LinkedHashMap
            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            definitionDto.setType("mysql");
            definitionDto.setPdkHash("mysqlHash");
            LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
            properties.put("connection", "not_a_map"); // Not a LinkedHashMap
            definitionDto.setProperties(properties);

            List<DataSourceDefinitionDto> definitionDtoList = Collections.singletonList(definitionDto);
            when(dataSourceDefinitionService.getByDataSourceType(anyList(), eq(user)))
                    .thenReturn(definitionDtoList);

            assertThrows(ClassCastException.class, () -> {
                dataSourceService.buildDefinitionParam(items, user);
            });
        }

        @Test
        @DisplayName("test buildDefinitionParam with definitionDto null (no matching definition)")
        void testDefinitionDtoIsNull() {
            List<DataSourceConnectionDto> items = new ArrayList<>();
            DataSourceConnectionDto item = new DataSourceConnectionDto();
            item.setDatabase_type("unknown_db");
            items.add(item);

            // Empty definition list - no match for the item's database_type
            when(dataSourceDefinitionService.getByDataSourceType(anyList(), eq(user)))
                    .thenReturn(Collections.emptyList());

            assertDoesNotThrow(() -> dataSourceService.buildDefinitionParam(items, user));

            // passwordTag should NOT be set because definitionDto was null
            assertNull(item.getPasswordTag(),
                    "passwordTag should be null when no matching definition is found");
        }

        @Test
        @DisplayName("test buildDefinitionParam with multiple items sharing same database type")
        void testMultipleItemsSameDatabaseType() {
            List<DataSourceConnectionDto> items = new ArrayList<>();

            DataSourceConnectionDto item1 = new DataSourceConnectionDto();
            item1.setDatabase_type("mysql");
            items.add(item1);

            DataSourceConnectionDto item2 = new DataSourceConnectionDto();
            item2.setDatabase_type("mysql");
            items.add(item2);

            DataSourceConnectionDto item3 = new DataSourceConnectionDto();
            item3.setDatabase_type("mysql");
            items.add(item3);

            // Single definition for all mysql items
            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            definitionDto.setType("mysql");
            definitionDto.setPdkHash("mysqlHash");
            LinkedHashMap<String, Object> properties = new LinkedHashMap<>();
            LinkedHashMap<String, Object> connProps = new LinkedHashMap<>();
            LinkedHashMap<String, Object> passwordField = new LinkedHashMap<>();
            passwordField.put("x-component", "Password");
            connProps.put("password", passwordField);
            connProps.put("sslPassword", passwordField);
            LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
            connection.put("properties", connProps);
            properties.put("connection", connection);
            definitionDto.setProperties(properties);

            List<DataSourceDefinitionDto> definitionDtoList = Collections.singletonList(definitionDto);
            when(dataSourceDefinitionService.getByDataSourceType(anyList(), eq(user)))
                    .thenReturn(definitionDtoList);

            dataSourceService.buildDefinitionParam(items, user);

            // All three items should have the same passwordTag
            for (DataSourceConnectionDto item : items) {
                Set<String> passwordTag = item.getPasswordTag();
                assertNotNull(passwordTag);
                assertEquals(2, passwordTag.size());
                assertTrue(passwordTag.contains("password"));
                assertTrue(passwordTag.contains("sslPassword"));
            }

            // modulesService.analyzeApiServerKey should be called 3 times
            verify(modulesService, times(3)).analyzeApiServerKey(any(DataSourceConnectionDto.class), any(LinkedHashMap.class), isNull());
        }
    }

    @Nested
    class Delete {
        DataSourceRepository dataSourceRepository = mock(DataSourceRepository.class);
        DataSourceServiceImpl dataSourceService = spy(new DataSourceServiceImpl(dataSourceRepository));
        TaskService taskService;
        JobService jobService;
        DataFlowService dataFlowService;
        ModulesService modulesService;

        @BeforeEach
        void before() {
            taskService = mock(TaskService.class);
            jobService = mock(JobService.class);
            dataFlowService = mock(DataFlowService.class);
            modulesService = mock(ModulesService.class);
            ReflectionTestUtils.setField(dataSourceService, "taskService", taskService);
            ReflectionTestUtils.setField(dataSourceService, "jobService", jobService);
            ReflectionTestUtils.setField(dataSourceService, "dataFlowService", dataFlowService);
            ReflectionTestUtils.setField(dataSourceService, "modulesService", modulesService);
            ReflectionTestUtils.setField(dataSourceService, "defaultDataDirectoryService", mock(DefaultDataDirectoryService.class));
        }

        @Test
        void shouldBlockDeleteWhenOtherUserTaskReferencesConnection() {
            String id = new ObjectId().toHexString();
            UserDetail user = mock(UserDetail.class);
            DataSourceConnectionDto connectionDto = new DataSourceConnectionDto();
            doReturn(connectionDto).when(dataSourceService).findById(any(ObjectId.class), eq(user));
            when(jobService.findAll(any(Query.class))).thenReturn(Collections.emptyList());
            when(dataFlowService.findAll(any(Query.class))).thenReturn(Collections.emptyList());
            TaskDto relatedTask = new TaskDto();
            relatedTask.setName("other-user-task");
            when(taskService.findAll(any(Query.class))).thenReturn(Collections.singletonList(relatedTask));

            BizException exception = assertThrows(BizException.class, () -> dataSourceService.delete(user, id));
            assertEquals("Datasource.LinkJobs", exception.getErrorCode());
            verify(dataSourceService, never()).deleteById(any(), any());
        }
    }

    @Nested
    @DisplayName("Method loadSchema skips empty modelNext result")
    class LoadSchemaSkipEmptyModelNextTest {
        private DataSourceRepository dataSourceRepository;
        private MetadataInstancesService metadataInstancesService;
        private MetadataUtil metadataUtil;
        private UserDetail userDetail;

        @BeforeEach
        void setUp() {
            dataSourceRepository = mock(DataSourceRepository.class);
            metadataInstancesService = mock(MetadataInstancesService.class);
            metadataUtil = mock(MetadataUtil.class);
            dataSourceService = spy(new DataSourceServiceImpl(dataSourceRepository));
            ReflectionTestUtils.setField(dataSourceService, "metadataInstancesService", metadataInstancesService);
            ReflectionTestUtils.setField(dataSourceService, "metadataUtil", metadataUtil);
            userDetail = mock(UserDetail.class);
        }

        @Test
        @DisplayName("loadSchema does not call bulkUpsetByWhere when modelNext returns empty list")
        void skipBulkUpsetWhenModelNextEmpty() {
            ObjectId connectionId = new ObjectId();
            DataSourceConnectionDto connectionDto = new DataSourceConnectionDto();
            connectionDto.setId(connectionId);
            connectionDto.setName("CRM-DEV");
            TapTable table = new TapTable("yts_rel_test");
            List<TapTable> tables = List.of(table);
            MetadataInstancesDto converted = new MetadataInstancesDto();
            converted.setOriginalName("yts_rel_test");

            try (MockedStatic<PdkSchemaConvert> pdkSchemaConvert = mockStatic(PdkSchemaConvert.class);
                 MockedStatic<DefaultExpressionMatchingMap> expressionMap = mockStatic(DefaultExpressionMatchingMap.class)) {
                TableFieldTypesGenerator generator = mock(TableFieldTypesGenerator.class);
                DefaultExpressionMatchingMap mapped = mock(DefaultExpressionMatchingMap.class);
                pdkSchemaConvert.when(PdkSchemaConvert::getTableFieldTypesGenerator).thenReturn(generator);
                expressionMap.when(() -> DefaultExpressionMatchingMap.map(anyString())).thenReturn(mapped);
                doNothing().when(generator).autoFill(any(LinkedHashMap.class), any(DefaultExpressionMatchingMap.class));
                pdkSchemaConvert.when(() -> PdkSchemaConvert.fromPdk(table)).thenReturn(converted);
                when(metadataUtil.modelNext(anyList(), eq(connectionDto), eq("db-1"), eq(userDetail), eq(false)))
                        .thenReturn(Collections.emptyList());

                assertDoesNotThrow(() -> dataSourceService.loadSchema(userDetail, tables, connectionDto, "expr", "db-1", true, false));

                verify(metadataUtil, times(1)).modelNext(anyList(), eq(connectionDto), eq("db-1"), eq(userDetail), eq(false));
                verify(metadataInstancesService, never()).bulkUpsetByWhere(anyList(), any());
                verify(metadataInstancesService, never()).findAllDto(any(), any());
            }
        }
    }
}
