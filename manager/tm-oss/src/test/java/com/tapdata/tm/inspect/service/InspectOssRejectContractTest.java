package com.tapdata.tm.inspect.service;

import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.inspect.constant.InspectStatusEnum;
import com.tapdata.tm.inspect.dto.InspectDto;
import com.tapdata.tm.inspect.repository.InspectRepository;
import com.tapdata.tm.utils.MessageUtil;
import com.tapdata.tm.webhook.enums.ConstVariable;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.MockedStatic;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;

@DisplayName("DI-13-11 社区版 tm-oss 数据校验全端点拒抛与安全空返回契约")
class InspectOssRejectContractTest {

    private static void assertOssUnsupported(Executable action, String label) {
        BizException ex = assertThrows(BizException.class, action, label + " 必须抛出社区版不支持异常");
        assertTrue(ConstVariable.TA_OSS_NON_SUPPORT_FUNCTION_EXCEPTION.equals(ex.getErrorCode())
                        || String.valueOf(ex.getMessage()).contains(ConstVariable.TA_OSS_NON_SUPPORT_FUNCTION_EXCEPTION),
                label + " 异常码不匹配: code=" + ex.getErrorCode() + ", msg=" + ex.getMessage());
    }

    @Test
    @DisplayName("InspectServiceImpl (tm-oss) 全部企业操作返回标准拒抛或安全空值")
    void shouldRejectEnterpriseInspectOperationsInOss() {
        try (MockedStatic<MessageUtil> msg = mockStatic(MessageUtil.class)) {
            msg.when(() -> MessageUtil.getMessage(anyString())).thenAnswer(inv -> inv.getArgument(0));
            InspectServiceImpl svc = new InspectServiceImpl(mock(InspectRepository.class));
            UserDetail user = mock(UserDetail.class);
            ObjectId id = new ObjectId();

            assertOssUnsupported(() -> svc.dataPermissionFindById(id, null), "dataPermissionFindById");
            assertOssUnsupported(() -> svc.delete(id.toHexString(), user), "delete");
            assertOssUnsupported(() -> svc.findById(new Filter(), user), "findById");
            assertOssUnsupported(() -> svc.saveInspect(new TaskDto(), user), "saveInspect");
            assertOssUnsupported(() -> svc.createCheckByTask(new TaskDto(), user), "createCheckByTask");
            assertOssUnsupported(() -> svc.doExecuteInspect(new Where(), new InspectDto(), user), "doExecuteInspect");
            assertOssUnsupported(() -> svc.updateById(id, new InspectDto(), user), "updateById");
            assertOssUnsupported(() -> svc.findByName("x"), "findByName");
            assertOssUnsupported(() -> svc.importData("{}", "0", user), "importData");
            assertOssUnsupported(() -> svc.updateStatusById(id.toHexString(), InspectStatusEnum.DONE), "updateStatusById");
            assertOssUnsupported(() -> svc.updateStatusByIds(List.of(id), InspectStatusEnum.DONE), "updateStatusByIds");
            assertOssUnsupported(() -> svc.inspectPreview(user), "inspectPreview");
            assertOssUnsupported(() -> svc.findByStatus(InspectStatusEnum.DONE), "findByStatus");
            assertOssUnsupported(() -> svc.findByResult(true), "findByResult");
            assertOssUnsupported(() -> svc.supplementAlarm(new InspectDto(), user), "supplementAlarm");
            assertOssUnsupported(() -> svc.findAllByIds(List.of(id.toHexString())), "findAllByIds");
            assertOssUnsupported(() -> svc.importTask(null, id.toHexString(), user), "importTask");
            assertOssUnsupported(() -> svc.importTaskByGroup(List.of(), null, null, null, user), "importTaskByGroup");

            Page<InspectDto> emptyPage = svc.list(new Filter(), user);
            assertEquals(0L, emptyPage.getTotal());
            assertTrue(emptyPage.getItems().isEmpty());
            assertNull(svc.deleteByTaskId("t1"));
            assertDoesNotThrow(svc::setRepeatInspectTask);
            assertDoesNotThrow(svc::cleanDeadInspect);
        }
    }

    @Test
    @DisplayName("InspectTaskServiceOOSImpl 全部 9 个方法统一拒抛社区版不支持错码")
    void shouldRejectAllInspectTaskOperationsInOss() {
        try (MockedStatic<MessageUtil> msg = mockStatic(MessageUtil.class)) {
            msg.when(() -> MessageUtil.getMessage(anyString())).thenAnswer(inv -> inv.getArgument(0));
            InspectTaskServiceOOSImpl svc = new InspectTaskServiceOOSImpl();
            UserDetail user = mock(UserDetail.class);

            assertOssUnsupported(() -> svc.inspectTaskRun(new Where(), new InspectDto(), user), "inspectTaskRun");
            assertOssUnsupported(() -> svc.inspectTaskStop("id", new InspectDto(), user), "inspectTaskStop");
            assertOssUnsupported(() -> svc.inspectTaskError("id", new InspectDto(), user), "inspectTaskError");
            assertOssUnsupported(() -> svc.inspectTaskDone("id", new InspectDto(), user), "inspectTaskDone");
            assertOssUnsupported(() -> svc.executeInspect(new Where(), new InspectDto(), user), "executeInspect");
            assertOssUnsupported(() -> svc.startInspectTask(new InspectDto(), "p1"), "startInspectTask");
            assertOssUnsupported(() -> svc.stopInspectTask(new InspectDto()), "stopInspectTask");
            assertOssUnsupported(() -> svc.findTaskList(user), "findTaskList");
            assertOssUnsupported(() -> svc.findConnectionList(user), "findConnectionList");
        }
    }
}
