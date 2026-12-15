package com.tapdata.tm.task.controller;

import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.task.service.TaskService;
import jakarta.servlet.http.HttpServletRequest;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TaskControllerReplacePermissionTest {
    private TaskController controller;
    private TaskService service;
    private UserDetail user;
    private HttpServletRequest request;
    private final ObjectId pathId = new ObjectId();
    private final TaskDto input = new TaskDto();
    private final Supplier<TaskDto> existingTask = TaskDto::new;

    @BeforeEach
    void setUp() {
        controller = spy(new TaskController());
        service = mock(TaskService.class);
        user = mock(UserDetail.class);
        request = mock(HttpServletRequest.class);
        controller.setTaskService(service);
        doReturn(user).when(controller).getLoginUser();
        input.setId(new ObjectId());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deniedEditDoesNotWrite(boolean post) {
        when(service.dataPermissionFindById(eq(pathId), any())).thenReturn(existingTask);
        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.checkOfQuery(same(user), eq(DataPermissionDataTypeEnums.Task),
                    eq(DataPermissionActionEnums.Edit), same(existingTask), any(), any(), any()))
                    .thenAnswer(call -> ((Supplier<?>) call.getArgument(6)).get());

            BizException denied = assertThrows(BizException.class, () -> replace(post));
            assertEquals("insufficient.permissions", denied.getErrorCode());
            verify(service).dataPermissionFindById(eq(pathId), any());
            verify(service, never()).replaceById(any(), any(), any());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void checksAndReplacesTheSameResolvedPathId(boolean post) {
        ObjectId resolvedId = new ObjectId();
        when(service.dataPermissionFindById(eq(resolvedId), any())).thenReturn(existingTask);
        TaskDto persisted = new TaskDto();
        when(service.replaceById(resolvedId, input, user)).thenReturn(persisted);
        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.signDecode(request, pathId.toHexString()))
                    .thenReturn(resolvedId.toHexString());
            helper.when(() -> DataPermissionHelper.checkOfQuery(same(user), eq(DataPermissionDataTypeEnums.Task),
                    eq(DataPermissionActionEnums.Edit), same(existingTask), any(), any(), any()))
                    .thenAnswer(call -> ((Supplier<?>) call.getArgument(5)).get());

            assertSame(persisted, replace(post).getData());
            verify(service).dataPermissionFindById(eq(resolvedId), any());
            verify(service).replaceById(resolvedId, input, user);
            verify(service, never()).replaceById(eq(input.getId()), any(), any());
        }
    }

    @Test
    void deniedEditDoesNotWriteDagOrNode() {
        when(service.dataPermissionFindById(eq(input.getId()), any())).thenReturn(existingTask);
        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.checkOfQuery(same(user), eq(DataPermissionDataTypeEnums.Task),
                    eq(DataPermissionActionEnums.Edit), same(existingTask), any(), any(), any()))
                    .thenAnswer(call -> ((Supplier<?>) call.getArgument(6)).get());

            assertThrows(BizException.class, () -> controller.updateDagAndHistory(input));
            assertThrows(BizException.class, () -> controller.updateDag(input));
            assertThrows(BizException.class, () -> controller.updateNode(input.getId().toHexString(), "node", "{}"));
            verify(service, never()).updateDag(any(), any(), anyBoolean());
            verify(service, never()).updateNode(any(), any(), any(), any());
        }
    }

    private ResponseMessage<TaskDto> replace(boolean post) {
        return post ? controller.replaceById2(request, pathId.toHexString(), input)
                : controller.replceById(request, pathId.toHexString(), input);
    }
}
