package com.tapdata.tm.task.controller;

import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.schema.TransformerWsMessageResult;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.repository.TaskRepository;
import com.tapdata.tm.task.service.TaskService;
import jakarta.servlet.http.HttpServletRequest;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
    void deniedEditDoesNotWriteEvenWithAParentSignature(boolean post) {
        ObjectId parentId = new ObjectId();
        when(service.dataPermissionFindById(eq(pathId), any())).thenReturn(existingTask);
        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.signDecode(request, pathId.toHexString()))
                    .thenReturn(parentId.toHexString());
            helper.when(() -> DataPermissionHelper.checkOfQuery(same(user), eq(DataPermissionDataTypeEnums.Task),
                    eq(DataPermissionActionEnums.Edit), same(existingTask), any(), any(), any()))
                    .thenAnswer(call -> ((Supplier<?>) call.getArgument(6)).get());

            BizException denied = assertThrows(BizException.class, () -> replace(post));
            assertEquals("insufficient.permissions", denied.getErrorCode());
            verify(service).dataPermissionFindById(eq(pathId), any());
            verify(service, never()).dataPermissionFindById(eq(parentId), any());
            verify(service, never()).replaceById(any(), any(), any());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void checksAndReplacesOnlyTheUrlTaskEvenWithAParentSignature(boolean post) {
        ObjectId parentId = new ObjectId();
        when(service.dataPermissionFindById(eq(pathId), any())).thenReturn(existingTask);
        TaskDto persisted = new TaskDto();
        when(service.replaceById(pathId, input, user)).thenReturn(persisted);
        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.signDecode(request, pathId.toHexString()))
                    .thenReturn(parentId.toHexString());
            helper.when(() -> DataPermissionHelper.checkOfQuery(same(user), eq(DataPermissionDataTypeEnums.Task),
                    eq(DataPermissionActionEnums.Edit), same(existingTask), any(), any(), any()))
                    .thenAnswer(call -> ((Supplier<?>) call.getArgument(5)).get());

            assertSame(persisted, replace(post).getData());
            verify(service).dataPermissionFindById(eq(pathId), any());
            verify(service, never()).dataPermissionFindById(eq(parentId), any());
            verify(service).replaceById(pathId, input, user);
            verify(service, never()).replaceById(eq(parentId), any(), any());
            verify(service, never()).replaceById(eq(input.getId()), any(), any());
        }
    }

    @Test
    void replacementPreservesStoredGrantsAndOwnerForSubsequentEdits() {
        var entity = new TaskEntity();
        entity.setName("updated");
        entity.setUserId("request-owner");
        entity.setCustomId("request-tenant");
        var repository = mock(TaskRepository.class);
        when(repository.buildReplaceSet(entity)).thenCallRealMethod();
        Document update = repository.buildReplaceSet(entity).getUpdateObject();
        Document fields = update.get("$set", Document.class);
        assertEquals("updated", fields.getString("name"));
        assertFalse(fields.containsKey("permissions"));
        assertFalse(fields.containsKey("userId"));
        assertFalse(fields.containsKey("customId"));
        assertEquals("request-owner", update.get("$setOnInsert", Document.class).getString("userId"));
    }

    @Test
    void deniedEditDoesNotWriteDagOrNode() {
        when(service.dataPermissionFindById(eq(input.getId()), any())).thenReturn(existingTask);
        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.checkOfQuery(same(user), eq(DataPermissionDataTypeEnums.Task),
                    eq(DataPermissionActionEnums.Edit), same(existingTask), any(), any(), any()))
                    .thenAnswer(call -> ((Supplier<?>) call.getArgument(6)).get());

            var result = new TransformerWsMessageResult();
            result.setTaskId(input.getId().toHexString());
            assertThrows(BizException.class, () -> controller.transformerResultHistory(result));
            verify(service, never()).saveTransformerHistory(any(), any(), anyBoolean());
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
