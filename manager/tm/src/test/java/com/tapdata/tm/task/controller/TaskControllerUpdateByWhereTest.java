package com.tapdata.tm.task.controller;

import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.message.constant.Level;
import com.tapdata.tm.message.constant.MsgTypeEnum;
import com.tapdata.tm.message.service.MessageService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.user.service.UserService;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class TaskControllerUpdateByWhereTest {

    private TaskController taskController;
    private TaskService taskService;
    private UserService userService;
    private MessageService messageService;

    @BeforeEach
    void setUp() {
        taskController = new TaskController();
        taskService = mock(TaskService.class);
        userService = mock(UserService.class);
        messageService = mock(MessageService.class);
        ReflectionTestUtils.setField(taskController, "taskService", taskService);
        ReflectionTestUtils.setField(taskController, "userService", userService);
        ReflectionTestUtils.setField(taskController, "messageService", messageService);
    }

    @Test
    void updateByWhereUsesSlimProjectionForHeartbeatWithoutFullTaskLoad() {
        String taskId = "6682d405494d8d2a5c957f38";
        String userId = "6682d405494d8d2a5c957f39";

        TaskDto projected = new TaskDto();
        projected.setId(new ObjectId(taskId));
        projected.setUserId(userId);
        projected.setName("large-dag-task");

        UserDetail userDetail = mock(UserDetail.class);
        when(taskService.findByTaskId(new ObjectId(taskId), "_id", "user_id", "name")).thenReturn(projected);
        when(userService.loadUserById(new ObjectId(userId))).thenReturn(userDetail);
        when(taskService.updateByWhere(any(Where.class), any(Document.class), eq(userDetail))).thenReturn(1L);

        ResponseMessage<Map<String, Long>> response = taskController.updateByWhere(
                "{\"_id\":{\"$oid\":\"" + taskId + "\"}}",
                "{\"$set\":{\"pingTime\":1700000000000}}"
        );

        assertNotNull(response);
        assertEquals(1L, response.getData().get("count").longValue());
        verify(taskService, times(1)).findByTaskId(new ObjectId(taskId), "_id", "user_id", "name");
        verify(taskService, never()).findById(any(ObjectId.class));
        verify(messageService, never()).addMigration(any(), any(), any(), any(), any());
    }

    @Test
    void updateByWhereReusesProjectedTaskAndResolvedOidForStatusMessage() {
        String taskId = "6682d405494d8d2a5c957f41";
        String userId = "6682d405494d8d2a5c957f42";

        TaskDto projected = new TaskDto();
        projected.setId(new ObjectId(taskId));
        projected.setUserId(userId);
        projected.setName("status-task");

        UserDetail userDetail = mock(UserDetail.class);
        when(taskService.findByTaskId(new ObjectId(taskId), "_id", "user_id", "name")).thenReturn(projected);
        when(userService.loadUserById(new ObjectId(userId))).thenReturn(userDetail);
        when(taskService.updateByWhere(any(Where.class), any(Document.class), eq(userDetail))).thenReturn(1L);

        taskController.updateByWhere(
                "{\"_id\":{\"$oid\":\"" + taskId + "\"}}",
                "{\"$set\":{\"pingTime\":1700000000000},\"status\":\"error\"}"
        );

        verify(taskService, times(1)).findByTaskId(new ObjectId(taskId), "_id", "user_id", "name");
        verify(taskService, never()).findById(any(ObjectId.class));
        verify(messageService, times(1)).addMigration("status-task", taskId, MsgTypeEnum.STOPPED_BY_ERROR, Level.ERROR, userDetail);
    }
}
