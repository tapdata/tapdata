package com.tapdata.tm.ds.controller;

import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import jakarta.servlet.http.HttpServletRequest;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DataSourceControllerTest {

    private DataSourceController controller;
    private DataSourceService dataSourceService;
    private UserDetail userDetail;
    private HttpServletRequest request;

    @BeforeEach
    void setUp() {
        controller = spy(new DataSourceController());
        dataSourceService = mock(DataSourceService.class);
        userDetail = mock(UserDetail.class);
        request = mock(HttpServletRequest.class);
        controller.setDataSourceService(dataSourceService);
        doReturn(userDetail).when(controller).getLoginUser();
    }

    @ParameterizedTest
    @ValueSource(strings = {"GET", "PATCH", "PATCH_BY_ID", "LIST", "FIND_ONE", "LIST_ALL",
            "PUT_BY_ID", "REPLACE", "PUT", "COPY", "ADD", "ADD_WITH_ID", "UPSERT"})
    void masksSslKeyInConnectionEditResponses(String operation) {
        ObjectId id = new ObjectId();
        DataSourceConnectionDto connection = new DataSourceConnectionDto();
        connection.setSslKey("stored-key");
        connection.setSslPass("stored-passphrase");
        connection.setConfig(new HashMap<>(Map.of("sslKey", "stored-key", "sslCert", "public-cert",
                "sslPass", "stored-passphrase", "sslKeyPassword", "stored-key-password",
                "tls", Map.of("sslKey", "nested-key", "sslCert", "public"))));
        when(userDetail.getAuthType()).thenReturn(AuthType.USERNAME_LOGIN.getValue());

        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()))
                    .thenAnswer(call -> ((Supplier<?>) call.getArgument(5)).get());

            DataSourceConnectionDto candidate = new DataSourceConnectionDto();
            DataSourceConnectionDto response = switch (operation) {
                case "GET" -> {
                    when(dataSourceService.getById(eq(id), isNull(), eq(true), eq(userDetail))).thenReturn(connection);
                    yield controller.findById(id.toHexString(), null, "1").getData();
                }
                case "PATCH" -> {
                    when(dataSourceService.update(userDetail, candidate, true)).thenReturn(connection);
                    yield controller.update(candidate).getData();
                }
                case "PATCH_BY_ID" -> {
                    when(dataSourceService.update(eq(userDetail), same(candidate), eq(true))).thenReturn(connection);
                    yield controller.updateById(id.toHexString(), candidate).getData();
                }
                case "LIST" -> {
                    Page<DataSourceConnectionDto> page = new Page<>();
                    page.setItems(List.of(connection));
                    when(dataSourceService.list(any(), eq(true), eq(userDetail))).thenReturn(page);
                    yield controller.find(null, true).getData().getItems().get(0);
                }
                case "FIND_ONE" -> {
                    when(dataSourceService.findOne(any(), eq(userDetail), eq(true))).thenReturn(connection);
                    yield controller.findOne(null).getData();
                }
                case "LIST_ALL" -> {
                    when(dataSourceService.listAll(any(), eq(userDetail))).thenReturn(List.of(connection));
                    yield controller.logCollectorInfo(null).getData().get(0);
                }
                case "PUT_BY_ID", "REPLACE" -> {
                    when(dataSourceService.replaceById(id, candidate, userDetail)).thenReturn(connection);
                    if ("PUT_BY_ID".equals(operation)) {
                        yield controller.replaceById(id.toHexString(), candidate).getData();
                    }
                    yield controller.replaceById2(id.toHexString(), candidate).getData();
                }
                case "PUT" -> {
                    when(dataSourceService.replaceOrInsert(candidate, userDetail)).thenReturn(connection);
                    yield controller.put(candidate).getData();
                }
                case "COPY" -> {
                    connection.setConfig(null);
                    when(request.getRequestURI()).thenReturn("/api/Connections/" + id + "/copy");
                    when(dataSourceService.dataPermissionFindById(eq(id), any())).thenReturn(() -> connection);
                    helper.when(() -> DataPermissionHelper.checkOfQuery(any(), any(), any(), any(), any(), any(), any()))
                            .thenAnswer(call -> ((Supplier<?>) call.getArgument(5)).get());
                    when(dataSourceService.copy(userDetail, id.toHexString(), request.getRequestURI())).thenReturn(connection);
                    yield controller.copy(id.toHexString(), request).getData();
                }
                case "ADD" -> {
                    when(dataSourceService.add(candidate, userDetail)).thenReturn(connection);
                    yield controller.add(candidate, null).getData();
                }
                case "ADD_WITH_ID" -> {
                    when(dataSourceService.addWithSpecifiedId(candidate, userDetail)).thenReturn(connection);
                    yield controller.add(candidate, id.toHexString()).getData();
                }
                case "UPSERT" -> {
                    when(dataSourceService.upsertByWhere(any(), eq(candidate), eq(userDetail))).thenReturn(connection);
                    yield controller.upsertByWhere("{}", candidate).getData();
                }
                default -> throw new AssertionError(operation);
            };

            assertEquals("******", response.getSslKey());
            assertEquals("******", response.getSslPass());
            if ("COPY".equals(operation)) {
                assertNull(response.getConfig());
            } else {
                assertEquals("******", response.getConfig().get("sslKey"));
                assertEquals("******", response.getConfig().get("sslPass"));
                assertEquals("******", response.getConfig().get("sslKeyPassword"));
                assertEquals("public-cert", response.getConfig().get("sslCert"));
                assertEquals(Map.of("sslKey", "******", "sslCert", "public"), response.getConfig().get("tls"));
            }
        }
    }

    @Test
    void preservesSslKeyForTheApiServerConnectionLookup() {
        ObjectId id = new ObjectId();
        DataSourceConnectionDto connection = new DataSourceConnectionDto();
        connection.setSslPass("synthetic-passphrase");
        connection.setConfig(new HashMap<>(Map.of("sslKey", "synthetic-stored-key", "sslPass", "synthetic-passphrase")));
        when(userDetail.getAuthType()).thenReturn(AuthType.ACCESS_CODE.getValue());
        when(dataSourceService.getById(id, null, false, userDetail)).thenReturn(connection);

        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()))
                    .thenAnswer(call -> ((Supplier<?>) call.getArgument(5)).get());

            DataSourceConnectionDto response = controller.findById(id.toHexString(), null, null).getData();

            assertEquals("synthetic-stored-key", response.getConfig().get("sslKey"));
            assertEquals("synthetic-passphrase", response.getConfig().get("sslPass"));
            assertEquals("synthetic-passphrase", response.getSslPass());
        }
    }

    @Test
    void preservesSslCredentialsInAccessCodePutResponse() {
        DataSourceConnectionDto connection = new DataSourceConnectionDto();
        connection.setSslKey("synthetic-key");
        connection.setSslPass("synthetic-pass");
        connection.setConfig(new HashMap<>(Map.of("sslKey", "synthetic-key", "sslPass", "synthetic-pass")));
        when(userDetail.getAuthType()).thenReturn(AuthType.ACCESS_CODE.getValue());
        when(dataSourceService.replaceOrInsert(connection, userDetail)).thenReturn(connection);

        DataSourceConnectionDto response = controller.put(connection).getData();

        assertEquals("synthetic-key", response.getSslKey());
        assertEquals("synthetic-pass", response.getSslPass());
        assertEquals("synthetic-key", response.getConfig().get("sslKey"));
        assertEquals("synthetic-pass", response.getConfig().get("sslPass"));
    }

    @Nested
    class DeletePermissionTest {

        @Test
        void shouldDeleteWhenPermissionCheckPasses() {
            String id = new ObjectId().toHexString();
            try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
                helper.when(() -> DataPermissionHelper.checkOfQuery(
                        same(userDetail),
                        eq(DataPermissionDataTypeEnums.Connections),
                        eq(DataPermissionActionEnums.Delete),
                        any(),
                        any(),
                        any(),
                        any()
                )).thenAnswer(invocation -> ((Supplier<?>) invocation.getArgument(5)).get());

                controller.delete(request, id);

                verify(dataSourceService).delete(userDetail, id);
            }
        }

        @Test
        void shouldNotDeleteWhenPermissionCheckFails() {
            String id = new ObjectId().toHexString();
            try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
                helper.when(() -> DataPermissionHelper.checkOfQuery(
                        same(userDetail),
                        eq(DataPermissionDataTypeEnums.Connections),
                        eq(DataPermissionActionEnums.Delete),
                        any(),
                        any(),
                        any(),
                        any()
                )).thenAnswer(invocation -> ((Supplier<?>) invocation.getArgument(6)).get());

                BizException exception = assertThrows(BizException.class, () -> controller.delete(request, id));
                assertEquals("insufficient.permissions", exception.getErrorCode());
                verify(dataSourceService, never()).delete(any(), any());
            }
        }
    }
    @Test
    void conflictDoesNotDeleteHeartbeatBeforeTheConnectionIsSaved() {
        com.tapdata.tm.task.service.TaskService tasks = mock(com.tapdata.tm.task.service.TaskService.class);
        controller.setTaskService(tasks);
        String id = new ObjectId().toHexString();
        com.tapdata.tm.commons.schema.DataSourceConnectionDto candidate = new com.tapdata.tm.commons.schema.DataSourceConnectionDto();
        candidate.setHeartbeatEnable(false);
        com.tapdata.tm.ds.dto.ConnectionAgentConflictReport report = new com.tapdata.tm.ds.dto.ConnectionAgentConflictReport();
        report.setHasConflicts(true);
        org.mockito.Mockito.when(dataSourceService.update(eq(userDetail), same(candidate), org.mockito.ArgumentMatchers.anyBoolean()))
                .thenThrow(new com.tapdata.tm.ds.exception.ConnectionAgentConflictException(report));
        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()))
                    .thenAnswer(call -> ((Supplier<?>) call.getArgument(5)).get());
            assertThrows(com.tapdata.tm.ds.exception.ConnectionAgentConflictException.class, () -> controller.updateById(id, candidate));
        }
        verify(tasks, never()).deleteHeartbeatByConnId(any(), any());
    }

    @Test
    void disablesHeartbeatOnlyAfterSuccessfulConnectionSave() {
        com.tapdata.tm.task.service.TaskService tasks = mock(com.tapdata.tm.task.service.TaskService.class);
        controller.setTaskService(tasks);
        String id = new ObjectId().toHexString();
        com.tapdata.tm.commons.schema.DataSourceConnectionDto candidate = new com.tapdata.tm.commons.schema.DataSourceConnectionDto();
        candidate.setHeartbeatEnable(false);
        org.mockito.Mockito.when(dataSourceService.update(eq(userDetail), same(candidate), org.mockito.ArgumentMatchers.anyBoolean())).thenReturn(candidate);
        try (MockedStatic<DataPermissionHelper> helper = mockStatic(DataPermissionHelper.class)) {
            helper.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()))
                    .thenAnswer(call -> ((Supplier<?>) call.getArgument(5)).get());
            controller.updateById(id, candidate);
        }
        org.mockito.InOrder order = org.mockito.Mockito.inOrder(dataSourceService, tasks);
        order.verify(dataSourceService).update(eq(userDetail), same(candidate), org.mockito.ArgumentMatchers.anyBoolean());
        order.verify(tasks).deleteHeartbeatByConnId(userDetail, id);
    }
}
