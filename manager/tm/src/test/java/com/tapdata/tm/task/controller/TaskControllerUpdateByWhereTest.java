package com.tapdata.tm.task.controller;

import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.commons.alarm.Level;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.message.constant.MsgTypeEnum;
import com.tapdata.tm.message.service.MessageService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.user.service.UserService;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TaskControllerUpdateByWhereTest {

    private TaskController controller;
    private TaskService taskService;
    private UserService userService;
    private MessageService messageService;
    private UserDetail taskOwner;
    private ObjectId taskId;
    private ObjectId userId;

    @BeforeEach
    void setUp() {
        controller = spy(new TaskController());
        taskService = mock(TaskService.class);
        userService = mock(UserService.class);
        messageService = mock(MessageService.class);
        controller.setTaskService(taskService);
        controller.setUserService(userService);
        controller.setMessageService(messageService);

        taskId = new ObjectId();
        userId = new ObjectId();
        taskOwner = mock(UserDetail.class);
        when(userService.loadUserById(userId)).thenReturn(taskOwner);
        when(taskService.updateByWhere(any(Where.class), any(Document.class), eq(taskOwner))).thenReturn(1L);
    }

    private TaskDto projectedTask(String name) {
        TaskDto dto = new TaskDto();
        dto.setId(taskId);
        dto.setUserId(userId.toHexString());
        dto.setName(name);
        return dto;
    }

    @Test
    @DisplayName("引擎心跳 updateByWhere 仅按 _id/user_id/name 投影查询，绝不调用全量 findById 加载 DAG")
    void shouldProjectMinimalFieldsForHeartbeatUpdateByObjectId() {
        TaskDto existing = projectedTask("sync-orders");
        when(taskService.findByTaskId(taskId, "_id", "user_id", "name")).thenReturn(existing);

        String whereJson = "{\"_id\":\"" + taskId.toHexString() + "\"}";
        String reqBody = "{\"$set\":{\"pingTime\":123}}";

        long before = System.currentTimeMillis();
        ResponseMessage<Map<String, Long>> response = controller.updateByWhere(whereJson, reqBody);
        long after = System.currentTimeMillis();

        assertNotNull(response);
        assertEquals(1L, response.getData().get("count"));
        verify(taskService, times(1)).findByTaskId(taskId, "_id", "user_id", "name");
        verify(taskService, never()).findById(any(ObjectId.class));

        ArgumentCaptor<Document> updateCaptor = ArgumentCaptor.forClass(Document.class);
        verify(taskService, times(1)).updateByWhere(any(Where.class), updateCaptor.capture(), eq(taskOwner));
        Document setDoc = updateCaptor.getValue().get("$set", Document.class);
        assertNotNull(setDoc);
        long writtenPingTime = setDoc.getLong("pingTime");
        assertTrue(writtenPingTime >= before && writtenPingTime <= after, "pingTime should be refreshed by server clock");
    }

    @Test
    @DisplayName("支持 id 字段与 $oid 包装格式，同样仅投影最小字段")
    void shouldSupportIdWithOidWrapperUsingMinimalProjection() {
        TaskDto existing = projectedTask("sync-oid");
        when(taskService.findByTaskId(taskId, "_id", "user_id", "name")).thenReturn(existing);

        String whereJson = "{\"id\":{\"$oid\":\"" + taskId.toHexString() + "\"}}";
        String reqBody = "{\"pingTime\":456}";

        ResponseMessage<Map<String, Long>> response = controller.updateByWhere(whereJson, reqBody);

        assertEquals(1L, response.getData().get("count"));
        verify(taskService, times(1)).findByTaskId(taskId, "_id", "user_id", "name");
        verify(taskService, never()).findById(any(ObjectId.class));
    }

    @Test
    @DisplayName("状态消息写入直接复用首次投影查询出的任务名称，避免二次查询")
    void shouldReuseProjectedTaskNameWhenAddingStatusMessage() {
        TaskDto existing = projectedTask("sync-running-msg");
        when(taskService.findByTaskId(taskId, "_id", "user_id", "name")).thenReturn(existing);

        String whereJson = "{\"_id\":\"" + taskId.toHexString() + "\"}";
        String reqBody = "{\"$set\":{\"pingTime\":1},\"status\":\"running\"}";

        controller.updateByWhere(whereJson, reqBody);

        verify(taskService, times(1)).findByTaskId(taskId, "_id", "user_id", "name");
        verify(taskService, never()).findByTaskId(taskId, "_id", "name");
        verify(taskService, never()).findById(any(ObjectId.class));
        verify(messageService, times(1)).addMigration("sync-running-msg", taskId.toHexString(), MsgTypeEnum.CONNECTED, Level.INFO, taskOwner);
    }

    @Test
    @DisplayName("where._id 为 $oid 包装格式并更新 status 时，addMigration 使用提取后的十六进制 taskId 而非 Map.toString()")
    void shouldPassHexTaskIdToAddMigrationWhenWhereIdUsesOidWrapper() {
        TaskDto existing = projectedTask("sync-oid-status");
        when(taskService.findByTaskId(taskId, "_id", "user_id", "name")).thenReturn(existing);

        String whereJson = "{\"_id\":{\"$oid\":\"" + taskId.toHexString() + "\"}}";
        String reqBody = "{\"$set\":{\"pingTime\":1},\"status\":\"error\"}";

        controller.updateByWhere(whereJson, reqBody);

        verify(messageService, times(1)).addMigration("sync-oid-status", taskId.toHexString(),
                MsgTypeEnum.STOPPED_BY_ERROR, Level.ERROR, taskOwner);
    }

    @Test
    @DisplayName("按 _id 查询任务不存在时保持抛出断言异常")
    void shouldFailWhenTaskNotFound() {
        when(taskService.findByTaskId(taskId, "_id", "user_id", "name")).thenReturn(null);

        String whereJson = "{\"_id\":\"" + taskId.toHexString() + "\"}";
        assertThrows(IllegalArgumentException.class, () -> controller.updateByWhere(whereJson, "{\"$set\":{\"pingTime\":1}}"));
        verify(taskService, never()).updateByWhere(any(Where.class), any(Document.class), any());
    }

    @Test
    @DisplayName("where 不含 _id/id 时使用当前登录用户，不触发 taskService.findByTaskId")
    void shouldUseLoginUserWhenWhereHasNoTaskId() {
        UserDetail loginUser = mock(UserDetail.class);
        doReturn(loginUser).when(controller).getLoginUser();
        when(taskService.updateByWhere(any(Where.class), any(Document.class), eq(loginUser))).thenReturn(2L);

        ResponseMessage<Map<String, Long>> response = controller.updateByWhere("{\"status\":\"running\"}", "{\"$set\":{\"pingTime\":1}}");

        assertEquals(2L, response.getData().get("count"));
        verify(taskService, never()).findByTaskId(any(), any(String[].class));
        verify(taskService, never()).findById(any(ObjectId.class));
        verify(messageService, never()).addMigration(anyString(), anyString(), any(), any(), any());
    }
}
