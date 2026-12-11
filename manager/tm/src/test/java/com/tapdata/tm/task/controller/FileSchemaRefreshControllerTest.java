package com.tapdata.tm.task.controller;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.base.handler.ExceptionHandler;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.task.service.FileSchemaRefreshService;
import com.tapdata.tm.task.service.TaskService;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.springframework.http.HttpStatus;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.function.Supplier;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class FileSchemaRefreshControllerTest {
    @Test
    void transportUsesHttpStatusAndTapDataEnvelope() throws Exception {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        UserDetail user = mock(UserDetail.class);
        TaskController controller = new TaskController() {
            @Override
            public UserDetail getLoginUser() {
                return user;
            }
        };
        TaskService tasks = mock(TaskService.class);
        FileSchemaRefreshService refresh = mock(FileSchemaRefreshService.class);
        controller.setTaskService(tasks);
        controller.setFileSchemaRefreshService(refresh);
        when(tasks.findById(eq(task.getId()), any(Field.class))).thenReturn(task);

        String route = "/api/task/" + task.getId().toHexString() + "/nodes/node-a/file-schema-refresh";
        String statusUrl = route + "/operation-a";
        when(refresh.start(task, "node-a", new FileSchemaRefreshService.Request("request-a", "version-a"), user))
                .thenReturn(new FileSchemaRefreshService.Result("request-a", "operation-a", statusUrl, "PENDING", null, null, null));
        when(refresh.start(task, "node-a", new FileSchemaRefreshService.Request("request-b", "older"), user))
                .thenThrow(new FileSchemaRefreshService.RefreshRequestException(HttpStatus.CONFLICT, "TASK_VERSION_CHANGED"));
        when(refresh.status(task, "node-a", "operation-a"))
                .thenReturn(new FileSchemaRefreshService.Result("request-a", "operation-a", statusUrl, "SUCCEEDED",
                        "1796952000450", "1796952000450", null));
        MetadataInstancesDto model = new MetadataInstancesDto();
        model.setName("same_model");
        when(refresh.publishedModel(task, "node-a", "operation-a"))
                .thenReturn(new FileSchemaRefreshService.PublishedModel("operation-a", "1796952000450", model));

        ObjectMapper mapper = new ObjectMapper().setSerializationInclusion(JsonInclude.Include.NON_NULL);
        MockMvc mvc = MockMvcBuilders.standaloneSetup(controller)
                .setControllerAdvice(new ExceptionHandler())
                .setMessageConverters(new MappingJackson2HttpMessageConverter(mapper))
                .build();
        try (MockedStatic<DataPermissionHelper> permissions = mockStatic(DataPermissionHelper.class)) {
            permissions.when(() -> DataPermissionHelper.checkOfQuery(eq(user), any(), any(), any(), any(), any(), any()))
                    .thenAnswer(invocation -> ((Supplier<?>) invocation.getArgument(5)).get());
            mvc.perform(post(route).contentType("application/json")
                            .content("{\"requestId\":\"request-a\",\"expectedEditVersion\":\"version-a\"}"))
                    .andExpect(status().isAccepted())
                    .andExpect(jsonPath("$.reqId").isString())
                    .andExpect(jsonPath("$.ts").isNumber())
                    .andExpect(jsonPath("$.code").value("ok"))
                    .andExpect(jsonPath("$.data.operationId").value("operation-a"))
                    .andExpect(jsonPath("$.data.statusUrl").value(statusUrl))
                    .andExpect(jsonPath("$.data.modelVersion").doesNotExist());
            mvc.perform(post(route).contentType("application/json")
                            .content("{\"requestId\":\"request-b\",\"expectedEditVersion\":\"older\"}"))
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.code").value("TASK_VERSION_CHANGED"))
                    .andExpect(jsonPath("$.data").doesNotExist());
            mvc.perform(get(statusUrl))
                    .andExpect(status().isOk())
                    .andExpect(header().string("Cache-Control", "no-store"))
                    .andExpect(jsonPath("$.data.status").value("SUCCEEDED"))
                    .andExpect(jsonPath("$.data.transformId").value("1796952000450"))
                    .andExpect(jsonPath("$.data.modelVersion").value("1796952000450"));
            mvc.perform(get(statusUrl + "/model"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.data.operationId").value("operation-a"))
                    .andExpect(jsonPath("$.data.modelVersion").value("1796952000450"))
                    .andExpect(jsonPath("$.data.model.name").value("same_model"));
        }
    }
}
