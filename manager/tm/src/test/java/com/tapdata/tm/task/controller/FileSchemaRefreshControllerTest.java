package com.tapdata.tm.task.controller;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.base.handler.ExceptionHandler;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.config.ScheduleConfig;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.task.service.FileSchemaRefreshService;
import com.tapdata.tm.task.service.TaskService;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;
import org.springframework.http.HttpStatus;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class FileSchemaRefreshControllerTest {
    @Test
    void saturatedReloadPoolRejectsWithoutQueueingOrRunningOnCaller() {
        var pool = new ScheduleConfig().fileSchemaReloadExecutor();
        var release = new CountDownLatch(1);
        pool.initialize();
        try {
            for (int i = 0; i < pool.getMaxPoolSize(); i++) {
                pool.execute(() -> {
                    try {
                        release.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            var error = assertThrows(FileSchemaRefreshService.RefreshRequestException.class,
                    () -> pool.execute(() -> { throw new AssertionError("Unexpected execution"); }));
            assertEquals(HttpStatus.SERVICE_UNAVAILABLE, error.getStatusCode());
            assertEquals("FILE_SCHEMA_RELOAD_BUSY", error.getReason());
            assertEquals(0, pool.getQueueSize());
        } finally {
            release.countDown();
            pool.shutdown();
        }
    }

    @Test
    void wholeFileRefreshReleasesServletThreadAndPreservesResponseContract() throws Exception {
        var user = mock(UserDetail.class);
        var controller = new TaskController() {
            @Override
            public UserDetail getLoginUser() {
                return user;
            }
        };
        var task = new TaskDto();
        task.setId(new ObjectId());
        var dag = mock(DAG.class);
        task.setDag(dag);
        var source = new TableNode();
        source.setDatabaseType("csv");
        when(dag.getSourceNodes()).thenReturn(List.of(source));
        var tasks = mock(TaskService.class);
        controller.setTaskService(tasks);
        when(tasks.findById(eq(task.getId()), any(Field.class))).thenReturn(task);
        var worker = new AtomicReference<Thread>();
        doAnswer(call -> {
            worker.set(Thread.currentThread());
            return null;
        }).doThrow(new FileSchemaRefreshService.RefreshRequestException(
                HttpStatus.GATEWAY_TIMEOUT, "FILE_SCHEMA_LOAD_TIMEOUT")).when(tasks).refreshSchemas(task, null, null, user);
        var pool = new ScheduleConfig().fileSchemaReloadExecutor();
        pool.initialize();
        controller.setFileSchemaReloadExecutor(pool);
        String route = "/api/task/" + task.getId().toHexString() + "/re-schemas";
        try (var permissions = mockStatic(DataPermissionHelper.class)) {
            permissions.when(() -> DataPermissionHelper.checkOfQuery(eq(user), any(), any(), any(), any(), any(), any()))
                    .thenAnswer(invocation -> ((Supplier<?>) invocation.getArgument(5)).get());
            MockMvc mvc = MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new ExceptionHandler()).build();
            var ok = mvc.perform(put(route)).andExpect(request().asyncStarted()).andReturn();
            assertTrue(ok.getRequest().getAsyncContext().getTimeout() >= 180_000);
            mvc.perform(asyncDispatch(ok)).andExpect(status().isOk()).andExpect(jsonPath("$.code").value("ok"));
            assertNotNull(worker.get());
            assertNotSame(Thread.currentThread(), worker.get());
            var timeout = mvc.perform(put(route)).andExpect(request().asyncStarted()).andReturn();
            mvc.perform(asyncDispatch(timeout)).andExpect(status().isGatewayTimeout())
                    .andExpect(jsonPath("$.code").value("FILE_SCHEMA_LOAD_TIMEOUT"));
            when(dag.getSourceNodes()).thenReturn(List.of());
            mvc.perform(put(route).param("keys", "orders")).andExpect(request().asyncNotStarted())
                    .andExpect(status().isOk()).andExpect(jsonPath("$.code").value("ok"));
        } finally {
            pool.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "1, , 300000",
            "2, , 300000",
            "3, , 330000",
            "3, 'file0,file1,file0,db0', 300000",
            "3, db0, 270000"
    })
    void asyncBudgetCountsOnlySelectedFileSources(int files, String nodeIds, long timeout) throws Exception {
        var user = mock(UserDetail.class);
        var controller = new TaskController() {
            @Override
            public UserDetail getLoginUser() {
                return user;
            }
        };
        var task = new TaskDto();
        task.setId(new ObjectId());
        var dag = mock(DAG.class);
        task.setDag(dag);
        List<Node> sources = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            sources.add(source("db" + i, "mysql"));
        }
        for (int i = 0; i < files; i++) {
            sources.add(source("file" + i, i % 2 == 0 ? "csv" : "EXCEL"));
        }
        when(dag.getSourceNodes()).thenReturn(sources);
        var tasks = mock(TaskService.class);
        controller.setTaskService(tasks);
        when(tasks.findById(eq(task.getId()), any(Field.class))).thenReturn(task);
        var pool = new ScheduleConfig().fileSchemaReloadExecutor();
        pool.initialize();
        controller.setFileSchemaReloadExecutor(pool);
        try (var permissions = mockStatic(DataPermissionHelper.class)) {
            permissions.when(() -> DataPermissionHelper.checkOfQuery(eq(user), any(), any(), any(), any(), any(), any()))
                    .thenAnswer(invocation -> ((Supplier<?>) invocation.getArgument(5)).get());
            var mvc = MockMvcBuilders.standaloneSetup(controller).build();
            var requestBuilder = put("/api/task/" + task.getId().toHexString() + "/re-schemas");
            if (nodeIds != null) {
                requestBuilder.param("nodeIds", nodeIds);
            }
            var result = mvc.perform(requestBuilder).andExpect(request().asyncStarted()).andReturn();
            assertEquals(timeout, result.getRequest().getAsyncContext().getTimeout());
            mvc.perform(asyncDispatch(result)).andExpect(status().isOk());
        } finally {
            pool.shutdown();
        }
    }

    private static TableNode source(String id, String type) {
        var source = new TableNode();
        source.setId(id);
        source.setDatabaseType(type);
        return source;
    }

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
