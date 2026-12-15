package com.tapdata.tm.worker.controller;

import com.tapdata.manager.common.utils.JsonUtil;
import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.base.security.LoginUserResolver;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.userLog.constant.Modular;
import com.tapdata.tm.userLog.constant.Operation;
import com.tapdata.tm.userLog.service.UserLogService;
import com.tapdata.tm.worker.dto.TcmInfo;
import com.tapdata.tm.worker.dto.WorkerDto;
import com.tapdata.tm.worker.dto.ApiServerStatus;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.service.WorkerService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.InOrder;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import jakarta.servlet.http.HttpServletRequest;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

class WorkerControllerTest {
    WorkerController workerController;
    WorkerService workerService;
    @Nested
    class TestQueryAllBindWorker{
        @Test
        void testQueryAllBindWorkerSimple(){
            workerService = mock(WorkerService.class);
            workerController = spy(new WorkerController(workerService,mock(UserLogService.class),mock(SettingsService.class)));
            UserDetail adminUser = mock(UserDetail.class);
            when(adminUser.isRoot()).thenReturn(true);
            doReturn(adminUser).when(workerController).getLoginUser();
            List<Worker> workers = mock(ArrayList.class);
            when(workerService.queryAllBindWorker()).thenReturn(workers);
            ResponseMessage<List<Worker>> actual = workerController.queryAllBindWorker();
            assertEquals(workers,actual.getData());
        }
    }
    @Nested
    class TestUnbindByProcessId{
        @Test
        void testUnbindByProcessId(){
            workerService = mock(WorkerService.class);
            workerController = spy(new WorkerController(workerService,mock(UserLogService.class),mock(SettingsService.class)));
            UserDetail adminUser = mock(UserDetail.class);
            when(adminUser.isRoot()).thenReturn(true);
            doReturn(adminUser).when(workerController).getLoginUser();
            String processId ="111";
            when(workerService.unbindByProcessId(processId)).thenReturn(true);
            ResponseMessage<Boolean> actual = workerController.unbindByProcessId(processId);
            assertEquals(true,actual.getData());
        }
    }

    @Nested
    class TestApiServerUpsertOrder {
        @Test
        void statusUpdateHappensAfterWorkerUpsert() {
            workerService = mock(WorkerService.class);
            workerController = spy(new WorkerController(workerService, mock(UserLogService.class), mock(SettingsService.class)));

            LoginUserResolver loginUserResolver = mock(LoginUserResolver.class);
            UserDetail userDetail = mock(UserDetail.class);
            ReflectionTestUtils.setField(workerController, "loginUserResolver", loginUserResolver);
            when(loginUserResolver.resolve(any(HttpServletRequest.class), nullable(String.class))).thenReturn(userDetail);
            RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(new MockHttpServletRequest()));

            WorkerDto worker = new WorkerDto();
            worker.setProcessId("api-server-1");
            worker.setWorkerType("api-server");
            ApiServerStatus workerStatus = new ApiServerStatus();
            workerStatus.setStatus("UP");
            workerStatus.setUpdateCpuMem(true);
            worker.setWorkerStatus(workerStatus);
            WorkerDto upserted = new WorkerDto();
            when(workerService.upsertByWhere(any(), same(worker), same(userDetail))).thenReturn(upserted);

            workerController.upsertByWhere("{\"process_id\":\"api-server-1\",\"worker_type\":\"api-server\"}", worker);

            InOrder order = inOrder(workerService);
            order.verify(workerService).upsertByWhere(any(), same(worker), same(userDetail));
            order.verify(workerService).updateWorkerStatus(any(), same(userDetail));
            assertNull(worker.getWorkerStatus());
            assertEquals(false, worker.getDeleted());
            RequestContextHolder.resetRequestAttributes();
        }
    }

    @Nested
    class TestUpdateByWhere{
        LoginUserResolver loginUserResolver = mock(LoginUserResolver.class);
        UserLogService userLogService = mock(UserLogService.class);
        UserDetail mockUserDetail;
       @BeforeEach
       void before(){
           workerService = mock(WorkerService.class);
           mockUserDetail = mock(UserDetail.class);
           when(mockUserDetail.isRoot()).thenReturn(true);
           workerController = spy(new WorkerController(workerService,userLogService,mock(SettingsService.class)));
           ReflectionTestUtils.setField(workerController, "loginUserResolver", loginUserResolver);
           when(loginUserResolver.resolve(any(HttpServletRequest.class), nullable(String.class))).thenReturn(mockUserDetail);
       }
        @Test
        void testOperationStop(){
            Map filter = JsonUtil.parseJson("{\"tcm.agentId\": \"" + "test" + "\",\"$or\":[{\"updateStatus\":\"\"},{\"updateStatus\":\"done\"},{\"updateStatus\":\"error\"},{\"updateStatus\":\"fail\"},{\"updateStatus\":{\"$exists\":false}}]}", Map.class);
            String mockWhere = JsonUtil.toJson(filter);
            Map<String, Object> bodyParameters = new HashMap<>();
            bodyParameters.put("where",mockWhere);
            bodyParameters.put("stopping",true);
            bodyParameters.put("isTCM",true);
            String mockBody = JsonUtil.toJson(bodyParameters);
            Filter mockFilter = new Filter();
            mockFilter.setWhere(workerController.parseWhere(mockWhere));
            try (MockedStatic<RequestContextHolder> holderMockedStatic = Mockito.mockStatic(RequestContextHolder.class)){
                MockHttpServletRequest mockHttpServletRequest = new MockHttpServletRequest();
                mockHttpServletRequest.addHeader("user_id","test");
                ServletRequestAttributes servletRequestAttributes = new ServletRequestAttributes(mockHttpServletRequest);
                holderMockedStatic.when(RequestContextHolder::currentRequestAttributes).thenReturn(servletRequestAttributes);
                WorkerDto mockWorkerDto = new WorkerDto();
                TcmInfo mockTcmInfo = new TcmInfo();
                mockTcmInfo.setAgentName("test");
                mockTcmInfo.setAgentId("test");
                mockWorkerDto.setTcmInfo(mockTcmInfo);
                mockWorkerDto.setProcessId("test");
                when(workerService.findOne(mockFilter,mockUserDetail)).thenReturn(mockWorkerDto);
                doNothing().when(userLogService).addUserLog(Modular.AGENT,com.tapdata.tm.userLog.constant.Operation.STOP,mockUserDetail,mockTcmInfo.getAgentName());
                workerController.updateByWhere(mockWhere,mockBody);
                verify(workerService,times(1)).sendStopWorkWs(mockWorkerDto.getProcessId(), mockUserDetail);
            }
        }
        @Test
        void testOperationDelete(){
            Map filter = JsonUtil.parseJson("{\"tcm.agentId\": \"" + "test" + "\",\"$or\":[{\"updateStatus\":\"\"},{\"updateStatus\":\"done\"},{\"updateStatus\":\"error\"},{\"updateStatus\":\"fail\"},{\"updateStatus\":{\"$exists\":false}}]}", Map.class);
            String mockWhere = JsonUtil.toJson(filter);
            Map<String, Object> bodyParameters = new HashMap<>();
            bodyParameters.put("where",mockWhere);
            bodyParameters.put("isDeleted",true);
            bodyParameters.put("isTCM",true);
            String mockBody = JsonUtil.toJson(bodyParameters);
            Filter mockFilter = new Filter();
            mockFilter.setWhere(workerController.parseWhere(mockWhere));
            try (MockedStatic<RequestContextHolder> holderMockedStatic = Mockito.mockStatic(RequestContextHolder.class)){
                MockHttpServletRequest mockHttpServletRequest = new MockHttpServletRequest();
                mockHttpServletRequest.addHeader("user_id","test");
                ServletRequestAttributes servletRequestAttributes = new ServletRequestAttributes(mockHttpServletRequest);
                holderMockedStatic.when(RequestContextHolder::currentRequestAttributes).thenReturn(servletRequestAttributes);
                WorkerDto mockWorkerDto = new WorkerDto();
                TcmInfo mockTcmInfo = new TcmInfo();
                mockTcmInfo.setAgentName("test");
                mockTcmInfo.setAgentId("test");
                mockWorkerDto.setTcmInfo(mockTcmInfo);
                mockWorkerDto.setProcessId("test");
                when(workerService.findOne(mockFilter,mockUserDetail)).thenReturn(mockWorkerDto);
                doNothing().when(userLogService).addUserLog(Modular.AGENT, Operation.DELETE,mockUserDetail,mockTcmInfo.getAgentName());
                workerController.updateByWhere(mockWhere,mockBody);
                verify(workerService,times(1)).sendStopWorkWs(mockWorkerDto.getProcessId(), mockUserDetail);
            }
        }

        @Test
        void testOperationNull(){
            Map filter = JsonUtil.parseJson("{\"tcm.agentId\": \"" + "test" + "\",\"$or\":[{\"updateStatus\":\"\"},{\"updateStatus\":\"done\"},{\"updateStatus\":\"error\"},{\"updateStatus\":\"fail\"},{\"updateStatus\":{\"$exists\":false}}]}", Map.class);
            String mockWhere = JsonUtil.toJson(filter);
            Map<String, Object> bodyParameters = new HashMap<>();
            bodyParameters.put("where",mockWhere);
            bodyParameters.put("isTCM",true);
            String mockBody = JsonUtil.toJson(bodyParameters);
            Filter mockFilter = new Filter();
            mockFilter.setWhere(workerController.parseWhere(mockWhere));
            try (MockedStatic<RequestContextHolder> holderMockedStatic = Mockito.mockStatic(RequestContextHolder.class)){
                MockHttpServletRequest mockHttpServletRequest = new MockHttpServletRequest();
                mockHttpServletRequest.addHeader("user_id","test");
                ServletRequestAttributes servletRequestAttributes = new ServletRequestAttributes(mockHttpServletRequest);
                holderMockedStatic.when(RequestContextHolder::currentRequestAttributes).thenReturn(servletRequestAttributes);
                WorkerDto mockWorkerDto = new WorkerDto();
                TcmInfo mockTcmInfo = new TcmInfo();
                mockTcmInfo.setAgentName("test");
                mockTcmInfo.setAgentId("test");
                mockWorkerDto.setTcmInfo(mockTcmInfo);
                mockWorkerDto.setProcessId("test");
                when(workerService.findOne(mockFilter,mockUserDetail)).thenReturn(mockWorkerDto);
                doNothing().when(userLogService).addUserLog(Modular.AGENT, Operation.DELETE,mockUserDetail,mockTcmInfo.getAgentName());
                workerController.updateByWhere(mockWhere,mockBody);
                verify(workerService,times(0)).sendStopWorkWs(mockWorkerDto.getProcessId(), mockUserDetail);
            }
        }

        @Test
        void testOperationNoTCM(){
            Map filter = JsonUtil.parseJson("{\"tcm.agentId\": \"" + "test" + "\",\"$or\":[{\"updateStatus\":\"\"},{\"updateStatus\":\"done\"},{\"updateStatus\":\"error\"},{\"updateStatus\":\"fail\"},{\"updateStatus\":{\"$exists\":false}}]}", Map.class);
            String mockWhere = JsonUtil.toJson(filter);
            Map<String, Object> bodyParameters = new HashMap<>();
            bodyParameters.put("where",mockWhere);
            String mockBody = JsonUtil.toJson(bodyParameters);
            Filter mockFilter = new Filter();
            mockFilter.setWhere(workerController.parseWhere(mockWhere));
            try (MockedStatic<RequestContextHolder> holderMockedStatic = Mockito.mockStatic(RequestContextHolder.class)){
                MockHttpServletRequest mockHttpServletRequest = new MockHttpServletRequest();
                mockHttpServletRequest.addHeader("user_id","test");
                ServletRequestAttributes servletRequestAttributes = new ServletRequestAttributes(mockHttpServletRequest);
                holderMockedStatic.when(RequestContextHolder::currentRequestAttributes).thenReturn(servletRequestAttributes);
                WorkerDto mockWorkerDto = new WorkerDto();
                TcmInfo mockTcmInfo = new TcmInfo();
                mockTcmInfo.setAgentName("test");
                mockTcmInfo.setAgentId("test");
                mockWorkerDto.setTcmInfo(mockTcmInfo);
                mockWorkerDto.setProcessId("test");
                when(workerService.findOne(mockFilter,mockUserDetail)).thenReturn(mockWorkerDto);
                doNothing().when(userLogService).addUserLog(Modular.AGENT, Operation.DELETE,mockUserDetail,mockTcmInfo.getAgentName());
                workerController.updateByWhere(mockWhere,mockBody);
                verify(workerService,times(0)).sendStopWorkWs(mockWorkerDto.getProcessId(), mockUserDetail);
            }
        }


    }

    @Nested
    class TestFindApiServerStatusPermission {
        @Test
        void allowsApiServerStatusProjectionForApiDeveloper() {
            workerService = mock(WorkerService.class);
            SettingsService settingsService = mock(SettingsService.class);
            when(settingsService.isCloud()).thenReturn(false);
            PermissionService permissionService = mock(PermissionService.class);
            when(permissionService.checkCurrentUserHasPermission("v2_data-server-list", "api-dev")).thenReturn(true);
            workerController = spy(new WorkerController(workerService, mock(UserLogService.class), settingsService));
            ReflectionTestUtils.setField(workerController, "permissionService", permissionService);
            UserDetail apiDev = new UserDetail("api-dev", "cust", "api-dev", "pwd", List.of());
            doReturn(apiDev).when(workerController).getLoginUser();
            when(workerService.find(any(Filter.class), eq(apiDev))).thenReturn(Page.empty());

            String statusFilter = "{\"where\":{\"worker_type\":\"api-server\"},\"fields\":{\"worker_status\":true},\"limit\":1}";
            ResponseMessage<Page<WorkerDto>> resp = workerController.find(statusFilter);
            assertEquals("ok", resp.getCode());

            String fullFieldFilter = "{\"where\":{\"worker_type\":\"api-server\"},\"fields\":{\"worker_status\":true,\"systemInfo\":true}}";
            BizException ex1 = assertThrows(BizException.class, () -> workerController.find(fullFieldFilter));
            assertEquals("NotAuthorized", ex1.getErrorCode());

            String connectorFilter = "{\"where\":{\"worker_type\":\"connector\"},\"fields\":{\"worker_status\":true}}";
            BizException ex2 = assertThrows(BizException.class, () -> workerController.find(connectorFilter));
            assertEquals("NotAuthorized", ex2.getErrorCode());
        }
    }
}
