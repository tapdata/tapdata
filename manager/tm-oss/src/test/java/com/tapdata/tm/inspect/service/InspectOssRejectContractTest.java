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
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.MockedStatic;

import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;

@DisplayName("DI-13-11 社区版 tm-oss 数据校验全端点参数化严格错码拒抛与安全空返回契约")
class InspectOssRejectContractTest {

    private static void assertOssUnsupported(Executable action, String label) {
        BizException ex = assertThrows(BizException.class, action, label + " 必须抛出社区版不支持异常");
        assertEquals(ConstVariable.TA_OSS_NON_SUPPORT_FUNCTION_EXCEPTION, ex.getErrorCode(),
                label + " 必须严格匹配社区版不支持错误码，实际 code=" + ex.getErrorCode());
    }

    static Stream<Arguments> ossInspectServiceUnsupportedMethods() {
        InspectServiceImpl svc = new InspectServiceImpl(mock(InspectRepository.class));
        UserDetail user = mock(UserDetail.class);
        ObjectId id = new ObjectId();
        return Stream.of(
                Arguments.of(Named.of("dataPermissionFindById", (Executable) () -> svc.dataPermissionFindById(id, null))),
                Arguments.of(Named.of("delete", (Executable) () -> svc.delete(id.toHexString(), user))),
                Arguments.of(Named.of("findById", (Executable) () -> svc.findById(new Filter(), user))),
                Arguments.of(Named.of("saveInspect", (Executable) () -> svc.saveInspect(new TaskDto(), user))),
                Arguments.of(Named.of("createCheckByTask", (Executable) () -> svc.createCheckByTask(new TaskDto(), user))),
                Arguments.of(Named.of("doExecuteInspect", (Executable) () -> svc.doExecuteInspect(new Where(), new InspectDto(), user))),
                Arguments.of(Named.of("updateById", (Executable) () -> svc.updateById(id, new InspectDto(), user))),
                Arguments.of(Named.of("findByName", (Executable) () -> svc.findByName("x"))),
                Arguments.of(Named.of("importData", (Executable) () -> svc.importData("{}", "0", user))),
                Arguments.of(Named.of("updateStatusById", (Executable) () -> svc.updateStatusById(id.toHexString(), InspectStatusEnum.DONE))),
                Arguments.of(Named.of("updateStatusByIds", (Executable) () -> svc.updateStatusByIds(List.of(id), InspectStatusEnum.DONE))),
                Arguments.of(Named.of("inspectPreview", (Executable) () -> svc.inspectPreview(user))),
                Arguments.of(Named.of("findByStatus", (Executable) () -> svc.findByStatus(InspectStatusEnum.DONE))),
                Arguments.of(Named.of("findByResult", (Executable) () -> svc.findByResult(true))),
                Arguments.of(Named.of("supplementAlarm", (Executable) () -> svc.supplementAlarm(new InspectDto(), user))),
                Arguments.of(Named.of("findAllByIds", (Executable) () -> svc.findAllByIds(List.of(id.toHexString())))),
                Arguments.of(Named.of("importTask", (Executable) () -> svc.importTask(null, id.toHexString(), user))),
                Arguments.of(Named.of("importTaskByGroup", (Executable) () -> svc.importTaskByGroup(List.of(), null, null, null, user)))
        );
    }

    @ParameterizedTest(name = "InspectServiceImpl#{0} 严格抛 TA_OSS_NON_SUPPORT_FUNCTION_EXCEPTION")
    @MethodSource("ossInspectServiceUnsupportedMethods")
    void shouldRejectEnterpriseInspectOperationWithExactErrorCode(Executable action) {
        try (MockedStatic<MessageUtil> msg = mockStatic(MessageUtil.class)) {
            msg.when(() -> MessageUtil.getMessage(anyString())).thenReturn("OSS edition does not support this feature");
            assertOssUnsupported(action, "InspectServiceImpl");
        }
    }

    @Test
    @DisplayName("InspectServiceImpl (tm-oss) 只读空返回与定时空操作安全无异常")
    void shouldReturnSafeEmptyOrNoOpForReadAndHousekeepingMethodsInOss() {
        InspectServiceImpl svc = new InspectServiceImpl(mock(InspectRepository.class));
        UserDetail user = mock(UserDetail.class);
        Page<InspectDto> emptyPage = svc.list(new Filter(), user);
        assertEquals(0L, emptyPage.getTotal());
        assertTrue(emptyPage.getItems().isEmpty());
        assertNull(svc.deleteByTaskId("t1"));
        assertDoesNotThrow(svc::setRepeatInspectTask);
        assertDoesNotThrow(svc::cleanDeadInspect);
    }

    static Stream<Arguments> ossInspectTaskServiceUnsupportedMethods() {
        InspectTaskServiceOOSImpl svc = new InspectTaskServiceOOSImpl();
        UserDetail user = mock(UserDetail.class);
        return Stream.of(
                Arguments.of(Named.of("inspectTaskRun", (Executable) () -> svc.inspectTaskRun(new Where(), new InspectDto(), user))),
                Arguments.of(Named.of("inspectTaskStop", (Executable) () -> svc.inspectTaskStop("id", new InspectDto(), user))),
                Arguments.of(Named.of("inspectTaskError", (Executable) () -> svc.inspectTaskError("id", new InspectDto(), user))),
                Arguments.of(Named.of("inspectTaskDone", (Executable) () -> svc.inspectTaskDone("id", new InspectDto(), user))),
                Arguments.of(Named.of("executeInspect", (Executable) () -> svc.executeInspect(new Where(), new InspectDto(), user))),
                Arguments.of(Named.of("startInspectTask", (Executable) () -> svc.startInspectTask(new InspectDto(), "p1"))),
                Arguments.of(Named.of("stopInspectTask", (Executable) () -> svc.stopInspectTask(new InspectDto()))),
                Arguments.of(Named.of("findTaskList", (Executable) () -> svc.findTaskList(user))),
                Arguments.of(Named.of("findConnectionList", (Executable) () -> svc.findConnectionList(user)))
        );
    }

    @ParameterizedTest(name = "InspectTaskServiceOOSImpl#{0} 严格抛 TA_OSS_NON_SUPPORT_FUNCTION_EXCEPTION")
    @MethodSource("ossInspectTaskServiceUnsupportedMethods")
    void shouldRejectInspectTaskOperationWithExactErrorCode(Executable action) {
        try (MockedStatic<MessageUtil> msg = mockStatic(MessageUtil.class)) {
            msg.when(() -> MessageUtil.getMessage(anyString())).thenReturn("OSS edition does not support this feature");
            assertOssUnsupported(action, "InspectTaskServiceOOSImpl");
        }
    }
}
