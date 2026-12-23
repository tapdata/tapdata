package com.tapdata.tm.inspect.controller;

import com.tapdata.tm.audit.AuditAction;
import com.tapdata.tm.audit.Audited;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.function.ThrowableConsumer;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.inspect.dto.InspectDto;
import com.tapdata.tm.inspect.dto.InspectResultDto;
import com.tapdata.tm.inspect.service.InspectResultService;
import com.tapdata.tm.inspect.service.InspectService;
import com.tapdata.tm.inspect.vo.InspectRecoveryStartVerifyVo;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.utils.MessageUtil;
import io.tapdata.modules.api.net.data.FileMeta;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;

import java.lang.reflect.Method;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class InspectControllerAutoRecoveryTest {

    private InspectController controller;
    private InspectResultService inspectResultService;
    private InspectService inspectService;
    private TaskService taskService;
    private UserDetail userDetail;
    private HttpServletRequest request;
    private HttpServletResponse response;

    @BeforeEach
    void setUp() {
        inspectResultService = mock(InspectResultService.class);
        inspectService = mock(InspectService.class);
        taskService = mock(TaskService.class);
        controller = spy(new InspectController(inspectResultService));
        controller.setInspectService(inspectService);
        controller.setTaskService(taskService);
        userDetail = mock(UserDetail.class);
        request = mock(HttpServletRequest.class);
        response = mock(HttpServletResponse.class);
        doReturn(userDetail).when(controller).getLoginUser();
    }

    @Test
    @DisplayName("TM-08.3-05 4 个自动修复/导出端点缺少 Start 权限时均抛 insufficient.permissions")
    void shouldRejectAllFourEndpointsWithoutStartPermission() throws Throwable {
        String inspectId = new ObjectId().toHexString();
        String resultId = new ObjectId().toHexString();

        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.signDecode(same(request), eq(inspectId))).thenReturn(null);
            helper.when(() -> DataPermissionHelper.checkOfQuery(
                    same(userDetail),
                    eq(DataPermissionDataTypeEnums.INSPECT),
                    eq(DataPermissionActionEnums.Start),
                    any(),
                    any(),
                    any(),
                    any()
            )).thenAnswer(inv -> ((Supplier<?>) inv.getArgument(6)).get());

            assertEquals("insufficient.permissions",
                    assertThrows(BizException.class, () -> controller.recoveryStart(request, inspectId)).getErrorCode());
            assertEquals("insufficient.permissions",
                    assertThrows(BizException.class, () -> controller.recoveryStartVerify(request, inspectId)).getErrorCode());
            assertEquals("insufficient.permissions",
                    assertThrows(BizException.class, () -> controller.exportRecoverySql(request, inspectId, resultId)).getErrorCode());
            assertEquals("insufficient.permissions",
                    assertThrows(BizException.class, () -> controller.downloadRecoverSql(request, response, inspectId, resultId)).getErrorCode());

            verify(inspectService, never()).findOne(any(Query.class));
            verify(inspectService, never()).recoveryStart(any(), any(), any());
            verify(inspectService, never()).recoveryStartVerity(any());
            verify(inspectService, never()).exportRecoveryEventSql(any(), any(), any());
            verify(taskService, never()).downloadEngineRpc(any(), any(), any(), any(), any(), any());
        }
    }

    @Test
    @DisplayName("TM-08.3-05 任务不存在错码差异与 parent-task-sign 解码鉴权放行")
    void shouldReturnNotFoundCodesAndDecodeParentTaskSign() {
        String inspectId = new ObjectId().toHexString();
        String parentTaskId = new ObjectId().toHexString();
        String resultId = new ObjectId().toHexString();

        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class);
             MockedStatic<MessageUtil> messages = mockStatic(MessageUtil.class)) {
            messages.when(() -> MessageUtil.getMessage(any())).thenAnswer(inv -> inv.getArgument(0));
            helper.when(() -> DataPermissionHelper.signDecode(same(request), eq(inspectId))).thenReturn(parentTaskId);
            helper.when(() -> DataPermissionHelper.checkOfQuery(
                    same(userDetail),
                    eq(DataPermissionDataTypeEnums.INSPECT),
                    eq(DataPermissionActionEnums.Start),
                    any(),
                    any(),
                    any(),
                    any()
            )).thenAnswer(inv -> {
                ((Supplier<?>) inv.getArgument(3)).get();
                return ((Supplier<?>) inv.getArgument(5)).get();
            });
            when(inspectService.dataPermissionFindById(eq(new ObjectId(parentTaskId)), any())).thenReturn(InspectDto::new);
            when(inspectService.findOne(any(Query.class))).thenReturn(null);

            assertEquals("Inspect.NotFound",
                    assertThrows(BizException.class, () -> controller.recoveryStart(request, inspectId)).getMessage());
            assertEquals("Inspect.NotFound",
                    assertThrows(BizException.class, () -> controller.recoveryStartVerify(request, inspectId)).getMessage());
            assertEquals("Inspect.NotFound",
                    assertThrows(BizException.class, () -> controller.exportRecoverySql(request, inspectId, resultId)).getMessage());
            assertEquals("Inspect.RecoverSql.Notfound",
                    assertThrows(BizException.class, () -> controller.downloadRecoverSql(request, response, inspectId, resultId)).getMessage());

            verify(inspectService, times(4))
                    .dataPermissionFindById(eq(new ObjectId(parentTaskId)), any());

            InspectDto existing = new InspectDto();
            existing.setId(new ObjectId(inspectId));
            when(inspectService.findOne(any(Query.class))).thenReturn(existing);
            InspectRecoveryStartVerifyVo vo = new InspectRecoveryStartVerifyVo();
            when(inspectService.recoveryStartVerity(existing)).thenReturn(vo);
            assertEquals(vo, controller.recoveryStartVerify(request, inspectId).getData());

            ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
            verify(inspectService, times(5)).findOne(queryCaptor.capture());
            queryCaptor.getAllValues().forEach(q -> assertEquals(new ObjectId(inspectId), q.getQueryObject().get("_id")));
        }
    }

    @Test
    @DisplayName("TM-08.3-09 exportRecoverySql / recoveryStart / downloadRecoverSql 审计注解核验")
    void shouldDeclareExpectedAuditedAnnotations() throws Exception {
        Method exportMethod = InspectController.class.getMethod(
                "exportRecoverySql", HttpServletRequest.class, String.class, String.class);
        Audited exportAudit = exportMethod.getAnnotation(Audited.class);
        assertNotNull(exportAudit);
        assertEquals(AuditAction.INSPECT_EXPORT_RESULT, exportAudit.value());
        assertEquals("#inspectId", exportAudit.objectId());
        assertEquals("'recover sql'", exportAudit.summary());

        Method repairMethod = InspectController.class.getMethod(
                "recoveryStart", HttpServletRequest.class, String.class);
        Audited repairAudit = repairMethod.getAnnotation(Audited.class);
        assertNotNull(repairAudit);
        assertEquals(AuditAction.INSPECT_REPAIR, repairAudit.value());
        assertEquals("#id", repairAudit.objectId());

        Method downloadMethod = InspectController.class.getMethod(
                "downloadRecoverSql", HttpServletRequest.class, HttpServletResponse.class, String.class, String.class);
        Audited downloadAudit = downloadMethod.getAnnotation(Audited.class);
        assertNotNull(downloadAudit);
        assertEquals(AuditAction.INSPECT_EXPORT_RESULT, downloadAudit.value());
        assertEquals("#inspectId", downloadAudit.objectId());
        assertEquals("'recover sql download'", downloadAudit.summary());
    }

    @Test
    @DisplayName("TM-08.3-10 downloadRecoverSql 对 FileNotFound 回写 RESULT_PASSED 并抛指定错误码，其他码透传，非业务异常包装")
    @SuppressWarnings("unchecked")
    void shouldHandleDownloadRecoverSqlRpcErrors() throws Throwable {
        String inspectId = new ObjectId().toHexString();
        String flowId = new ObjectId().toHexString();
        String resultId = new ObjectId().toHexString();
        InspectDto inspectDto = new InspectDto();
        inspectDto.setId(new ObjectId(inspectId));
        inspectDto.setFlowId(flowId);
        inspectDto.setAgentId("engine-1");

        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class);
             MockedStatic<MessageUtil> messages = mockStatic(MessageUtil.class)) {
            messages.when(() -> MessageUtil.getMessage(any())).thenAnswer(inv -> inv.getArgument(0));
            helper.when(() -> DataPermissionHelper.signDecode(same(request), eq(inspectId))).thenReturn(null);
            helper.when(() -> DataPermissionHelper.checkOfQuery(
                    same(userDetail),
                    eq(DataPermissionDataTypeEnums.INSPECT),
                    eq(DataPermissionActionEnums.Start),
                    any(),
                    any(),
                    any(),
                    any()
            )).thenAnswer(inv -> ((Supplier<?>) inv.getArgument(5)).get());
            when(inspectService.findOne(any(Query.class))).thenReturn(inspectDto);

            doAnswer(inv -> {
                ThrowableConsumer<Object, Throwable> errorConsumer = inv.getArgument(1);
                errorConsumer.accept(FileMeta.builder().code("FileNotFound").build());
                return null;
            }).when(taskService).downloadEngineRpc(same(response), any(), eq("engine-1"),
                    eq("VfsDownloadRemoteService"), eq("downloadInspectRecoverSql"), eq(flowId), eq(resultId));

            BizException notFound = assertThrows(BizException.class,
                    () -> controller.downloadRecoverSql(request, response, inspectId, resultId));
            assertEquals("TaskInspect.RecoverSql.Notfound", notFound.getMessage());

            ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
            ArgumentCaptor<Update> updateCaptor = ArgumentCaptor.forClass(Update.class);
            verify(inspectResultService).update(queryCaptor.capture(), updateCaptor.capture());
            assertEquals(new ObjectId(resultId), queryCaptor.getValue().getQueryObject().get("_id"));
            assertEquals(InspectResultDto.RESULT_PASSED,
                    ((org.bson.Document) updateCaptor.getValue().getUpdateObject().get("$set")).get("status"));

            doAnswer(inv -> {
                ThrowableConsumer<Object, Throwable> errorConsumer = inv.getArgument(1);
                errorConsumer.accept(FileMeta.builder().code("ReadFileError").build());
                return null;
            }).when(taskService).downloadEngineRpc(same(response), any(), eq("engine-1"),
                    eq("VfsDownloadRemoteService"), eq("downloadInspectRecoverSql"), eq(flowId), eq(resultId));
            assertEquals("ReadFileError",
                    assertThrows(BizException.class,
                            () -> controller.downloadRecoverSql(request, response, inspectId, resultId)).getMessage());

            RuntimeException rpcTimeout = new RuntimeException("rpc timeout");
            doThrow(rpcTimeout)
                    .when(taskService).downloadEngineRpc(same(response), any(), eq("engine-1"),
                            eq("VfsDownloadRemoteService"), eq("downloadInspectRecoverSql"), eq(flowId), eq(resultId));
            BizException manualError = assertThrows(BizException.class,
                    () -> controller.downloadRecoverSql(request, response, inspectId, resultId));
            assertEquals("TaskInspect.ManualError", manualError.getErrorCode());
            assertSame(rpcTimeout, manualError.getCause());
        }
    }
}
