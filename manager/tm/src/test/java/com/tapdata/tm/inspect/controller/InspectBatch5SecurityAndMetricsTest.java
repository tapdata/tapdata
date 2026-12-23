package com.tapdata.tm.inspect.controller;

import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.audit.AuditAction;
import com.tapdata.tm.audit.Audited;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.base.service.BaseService;
import com.tapdata.tm.config.micrometer.InspectTaskStatusMetrics;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.inspect.dto.InspectDetailsDto;
import com.tapdata.tm.inspect.dto.InspectDto;
import com.tapdata.tm.inspect.entity.InspectEntity;
import com.tapdata.tm.inspect.repository.InspectRepository;
import com.tapdata.tm.inspect.service.InspectResultService;
import com.tapdata.tm.inspect.service.InspectService;
import com.tapdata.tm.inspect.service.InspectTaskService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;
import org.springframework.web.multipart.MultipartFile;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@DisplayName("TM-08 Batch 5 控制器安全/危险动词、全操作审计与 Micrometer Gauge 测试")
class InspectBatch5SecurityAndMetricsTest {

    @Test
    @DisplayName("DI-13-09 禁 GET 删除；真实调用 POST /api/Inspects/update 与 upsertWithWhere 验证普通用户越权伪造终态")
    void shouldGuardDangerousHttpMethodsAndInternalCallbacks() throws Exception {
        Method deleteMethod = InspectController.class.getMethod("delete", HttpServletRequest.class, String.class);
        assertNotNull(deleteMethod.getAnnotation(DeleteMapping.class));
        assertNull(deleteMethod.getAnnotation(GetMapping.class));

        Method engineUpdate = InspectController.class.getMethod("updateByWhere", String.class, InspectDto.class);
        assertNotNull(engineUpdate.getAnnotation(PostMapping.class));
        Method engineUpsert = InspectController.class.getMethod("upsertByWhere", String.class, InspectDto.class);
        assertNotNull(engineUpsert.getAnnotation(PostMapping.class));

        InspectController controller = spy(new InspectController(mock(InspectResultService.class)));
        InspectService mockInspectService = mock(InspectService.class);
        ReflectionTestUtils.setField(controller, "inspectService", mockInspectService);

        UserDetail unprivilegedUser = mock(UserDetail.class);
        when(unprivilegedUser.getUserId()).thenReturn("attacker-normal-user");
        when(unprivilegedUser.isRoot()).thenReturn(false);
        when(unprivilegedUser.isFreeAuth()).thenReturn(false);
        doReturn(unprivilegedUser).when(controller).getLoginUser();

        String victimId = new ObjectId().toHexString();
        String whereJson = "{\"_id\":\"" + victimId + "\"}";
        InspectDto spoofPassed = new InspectDto();
        spoofPassed.setStatus("done");
        spoofPassed.setResult("passed");

        try (MockedStatic<DataPermissionHelper> dp = mockStatic(DataPermissionHelper.class)) {
            dp.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(Supplier.class), any(Supplier.class)))
                    .thenAnswer(inv -> ((Supplier<?>) inv.getArgument(6)).get());

            for (String authType : Arrays.asList(
                    AuthType.USERNAME_LOGIN.getValue(),
                    AuthType.SAML_LOGIN.getValue(),
                    null,
                    "oauth2")) {
                when(unprivilegedUser.getAuthType()).thenReturn(authType);

                BizException updateEx = assertThrows(BizException.class, () -> controller.updateByWhere(whereJson, spoofPassed),
                        "authType=" + authType + " 调用 POST /api/Inspects/update 必须拒绝");
                assertEquals("insufficient.permissions", updateEx.getErrorCode());

                BizException upsertEx = assertThrows(BizException.class, () -> controller.upsertByWhere(whereJson, spoofPassed),
                        "authType=" + authType + " 调用 POST /api/Inspects/upsertWithWhere 必须拒绝");
                assertEquals("insufficient.permissions", upsertEx.getErrorCode());
            }
            dp.verify(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()), never());
            verify(mockInspectService, never()).doExecuteInspect(any(Where.class), any(InspectDto.class), any());
            verify(mockInspectService, never()).updateByWhere(any(Where.class), any(InspectDto.class), any());
        }
    }

    @Test
    @DisplayName("DI-13-09 拦截未登录、伪造 UA 无权 ACCESS_CODE、异常恢复及 LoopBack/恶意 where 条件")
    void shouldRejectUnauthenticatedSpoofedAgentAndMalformedWhereCallbacks() {
        InspectController controller = spy(new InspectController(mock(InspectResultService.class)));
        InspectService mockInspectService = mock(InspectService.class);
        ReflectionTestUtils.setField(controller, "inspectService", mockInspectService);

        String validId = new ObjectId().toHexString();
        String otherId = new ObjectId().toHexString();
        InspectDto payload = new InspectDto();
        payload.setStatus("done");
        payload.setResult("passed");

        try (MockedStatic<DataPermissionHelper> dp = mockStatic(DataPermissionHelper.class)) {
            doReturn(null).when(controller).getLoginUser();
            assertEquals("NotLogin", assertThrows(BizException.class,
                    () -> controller.updateByWhere("{\"_id\":\"" + validId + "\"}", payload)).getErrorCode());
            assertEquals("NotLogin", assertThrows(BizException.class,
                    () -> controller.upsertByWhere("{\"id\":\"" + validId + "\"}", payload)).getErrorCode());
            dp.verify(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()), never());
        }

        UserDetail accessCodeUser = mock(UserDetail.class);
        AtomicBoolean freeAuth = new AtomicBoolean(true);
        when(accessCodeUser.getUserId()).thenReturn("normal-access-code-user");
        when(accessCodeUser.getAuthType()).thenReturn(AuthType.ACCESS_CODE.getValue());
        when(accessCodeUser.isRoot()).thenReturn(false);
        when(accessCodeUser.isFreeAuth()).thenAnswer(inv -> freeAuth.get());
        doAnswer(inv -> {
            freeAuth.set(false);
            return null;
        }).when(accessCodeUser).setAuth();
        doAnswer(inv -> {
            freeAuth.set(true);
            return null;
        }).when(accessCodeUser).setFreeAuth();
        doReturn(accessCodeUser).when(controller).getLoginUser();

        MockHttpServletRequest spoofedReq = new MockHttpServletRequest();
        spoofedReq.addHeader("user-agent", "Java/FlowEngine");
        ServletRequestAttributes attrs = new ServletRequestAttributes(spoofedReq);
        RequestContextHolder.setRequestAttributes(attrs);
        try {
            try (MockedStatic<DataPermissionHelper> dp = mockStatic(DataPermissionHelper.class)) {
                List<String> invalidWheres = List.of(
                        "{}",
                        "{\"name\":\"x\"}",
                        "{\"_id\":\"not-an-object-id\"}",
                        "{\"_id\":\" " + validId + " \"}",
                        "{\"id\":{\"$ne\":\"" + validId + "\"}}",
                        "{\"id\":{\"$oid\":\"" + validId + "\",\"extra\":\"x\"}}",
                        "{\"id\":{\"$oid\":{\"$oid\":\"" + validId + "\"}}}",
                        "{\"id\":\"" + validId + "\",\"$or\":[{\"_id\":\"" + otherId + "\"}]}",
                        "{\"id\":\"" + validId + "\",\"or\":[{\"_id\":\"" + otherId + "\"}]}",
                        "{\"id\":\"" + validId + "\",\"ne\":\"x\"}",
                        "{\"id\":\"" + validId + "\",\"auditRunOperationId\":{\"$ne\":\"\"}}",
                        "{\"id\":\"" + validId + "\",\"auditRunOperationId\":{\"ne\":\"\"}}",
                        "{\"id\":\"" + validId + "\",\"auditRunOperationId\":[\"run-1\"]}",
                        "{\"id\":\"" + validId + "\",\"status\":\"waiting\"}",
                        "{\"id\":\"" + validId + "\",\"_id\":\"" + otherId + "\"}"
                );
                for (String badWhere : invalidWheres) {
                    assertEquals("insufficient.permissions", assertThrows(BizException.class,
                            () -> controller.updateByWhere(badWhere, payload), "badWhere=" + badWhere).getErrorCode());
                    assertEquals("insufficient.permissions", assertThrows(BizException.class,
                            () -> controller.upsertByWhere(badWhere, payload), "badWhere=" + badWhere).getErrorCode());
                }
                dp.verify(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()), never());
                verify(mockInspectService, never()).doExecuteInspect(any(Where.class), any(InspectDto.class), any());
                verify(mockInspectService, never()).updateByWhere(any(Where.class), any(InspectDto.class), any());
            }

            try (MockedStatic<DataPermissionHelper> dp = mockStatic(DataPermissionHelper.class)) {
                AtomicBoolean sawClearedContext = new AtomicBoolean(false);
                dp.when(() -> DataPermissionHelper.check(
                                eq(accessCodeUser),
                                eq(DataPermissionMenuEnums.INSPECT_TACK),
                                eq(DataPermissionActionEnums.Edit),
                                eq(DataPermissionDataTypeEnums.INSPECT),
                                eq(validId),
                                any(Supplier.class),
                                any(Supplier.class)))
                        .thenAnswer(inv -> {
                            sawClearedContext.set(RequestContextHolder.getRequestAttributes() == null && !accessCodeUser.isFreeAuth());
                            return ((Supplier<?>) inv.getArgument(6)).get();
                        });

                assertEquals("insufficient.permissions", assertThrows(BizException.class,
                        () -> controller.updateByWhere("{\"_id\":\"" + validId + "\"}", payload)).getErrorCode());
                assertTrue(sawClearedContext.get());
                assertSame(attrs, RequestContextHolder.getRequestAttributes());
                assertTrue(freeAuth.get());

                sawClearedContext.set(false);
                assertEquals("insufficient.permissions", assertThrows(BizException.class,
                        () -> controller.upsertByWhere("{\"id\":\"" + validId + "\"}", payload)).getErrorCode());
                assertTrue(sawClearedContext.get());
                assertSame(attrs, RequestContextHolder.getRequestAttributes());
                assertTrue(freeAuth.get());

                dp.verify(() -> DataPermissionHelper.check(
                        eq(accessCodeUser),
                        eq(DataPermissionMenuEnums.INSPECT_TACK),
                        eq(DataPermissionActionEnums.Edit),
                        eq(DataPermissionDataTypeEnums.INSPECT),
                        eq(validId),
                        any(Supplier.class),
                        any(Supplier.class)), times(2));
            }

            try (MockedStatic<DataPermissionHelper> dp = mockStatic(DataPermissionHelper.class)) {
                dp.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(Supplier.class), any(Supplier.class)))
                        .thenThrow(new IllegalStateException("dp boom"));
                assertThrows(IllegalStateException.class,
                        () -> controller.upsertByWhere("{\"id\":\"" + validId + "\"}", payload));
                assertSame(attrs, RequestContextHolder.getRequestAttributes());
                assertTrue(freeAuth.get());
            }

            for (String status : List.of("scheduling", "stopping")) {
                DataPermissionActionEnums requiredExtra = "scheduling".equals(status)
                        ? DataPermissionActionEnums.Start
                        : DataPermissionActionEnums.Stop;
                InspectDto transitionDto = new InspectDto();
                transitionDto.setStatus(status);
                List<DataPermissionActionEnums> seenActions = new ArrayList<>();
                try (MockedStatic<DataPermissionHelper> dp = mockStatic(DataPermissionHelper.class)) {
                    dp.when(() -> DataPermissionHelper.check(
                                    eq(accessCodeUser),
                                    eq(DataPermissionMenuEnums.INSPECT_TACK),
                                    any(DataPermissionActionEnums.class),
                                    eq(DataPermissionDataTypeEnums.INSPECT),
                                    eq(validId),
                                    any(Supplier.class),
                                    any(Supplier.class)))
                            .thenAnswer(inv -> {
                                DataPermissionActionEnums act = inv.getArgument(2);
                                seenActions.add(act);
                                return act == DataPermissionActionEnums.Edit
                                        ? ((Supplier<?>) inv.getArgument(5)).get()
                                        : ((Supplier<?>) inv.getArgument(6)).get();
                            });

                    assertEquals("insufficient.permissions", assertThrows(BizException.class,
                            () -> controller.updateByWhere("{\"_id\":\"" + validId + "\"}", transitionDto)).getErrorCode());
                    assertEquals(List.of(DataPermissionActionEnums.Edit, requiredExtra), seenActions);
                    assertSame(attrs, RequestContextHolder.getRequestAttributes());
                    assertTrue(freeAuth.get());
                }
            }
            verify(mockInspectService, never()).doExecuteInspect(any(Where.class), any(InspectDto.class), any());
            verify(mockInspectService, never()).updateByWhere(any(Where.class), any(InspectDto.class), any());
        } finally {
            RequestContextHolder.resetRequestAttributes();
        }
    }

    @Test
    @DisplayName("DI-13-09 放行合法 Engine ACCESS_CODE 回调（含 $oid、空 stopId、scheduling/stopping）且单次验权并恢复上下文")
    void shouldAllowAuthorizedEngineCallbacksAndRestoreRequestContext() {
        InspectController controller = spy(new InspectController(mock(InspectResultService.class)));
        InspectService mockInspectService = mock(InspectService.class);
        ReflectionTestUtils.setField(controller, "inspectService", mockInspectService);

        UserDetail engineUser = mock(UserDetail.class);
        AtomicBoolean freeAuth = new AtomicBoolean(true);
        when(engineUser.getUserId()).thenReturn("engine-user");
        when(engineUser.getAuthType()).thenReturn(AuthType.ACCESS_CODE.getValue());
        when(engineUser.isFreeAuth()).thenAnswer(inv -> freeAuth.get());
        doAnswer(inv -> {
            freeAuth.set(false);
            return null;
        }).when(engineUser).setAuth();
        doAnswer(inv -> {
            freeAuth.set(true);
            return null;
        }).when(engineUser).setFreeAuth();
        doReturn(engineUser).when(controller).getLoginUser();

        MockHttpServletRequest engineReq = new MockHttpServletRequest();
        engineReq.addHeader("user-agent", "Apache-HttpClient/5.2 (Java/17)");
        ServletRequestAttributes attrs = new ServletRequestAttributes(engineReq);
        RequestContextHolder.setRequestAttributes(attrs);

        String validId = new ObjectId().toHexString();
        InspectDto pingDto = new InspectDto();
        pingDto.setPing_time(System.currentTimeMillis());
        InspectDto statusDto = new InspectDto();
        statusDto.setStatus("done");

        AtomicBoolean clearedDuringAuth = new AtomicBoolean(false);
        AtomicBoolean restoredDuringAction = new AtomicBoolean(false);
        AtomicInteger checkCount = new AtomicInteger(0);
        when(mockInspectService.doExecuteInspect(any(Where.class), any(InspectDto.class), any(UserDetail.class)))
                .thenAnswer(inv -> {
                    restoredDuringAction.set(RequestContextHolder.getRequestAttributes() == attrs && engineUser.isFreeAuth());
                    return pingDto;
                });
        when(mockInspectService.updateByWhere(any(Where.class), any(InspectDto.class), any(UserDetail.class)))
                .thenAnswer(inv -> {
                    restoredDuringAction.set(RequestContextHolder.getRequestAttributes() == attrs && engineUser.isFreeAuth());
                    return 1L;
                });

        try (MockedStatic<DataPermissionHelper> dp = mockStatic(DataPermissionHelper.class)) {
            dp.when(() -> DataPermissionHelper.check(
                            eq(engineUser),
                            eq(DataPermissionMenuEnums.INSPECT_TACK),
                            any(DataPermissionActionEnums.class),
                            eq(DataPermissionDataTypeEnums.INSPECT),
                            eq(validId),
                            any(Supplier.class),
                            any(Supplier.class)))
                    .thenAnswer(inv -> {
                        checkCount.incrementAndGet();
                        if (RequestContextHolder.getRequestAttributes() == null && !engineUser.isFreeAuth()) {
                            clearedDuringAuth.set(true);
                        }
                        return ((Supplier<?>) inv.getArgument(5)).get();
                    });

            ArgumentCaptor<Where> whereCaptor = ArgumentCaptor.forClass(Where.class);

            assertSame(pingDto, controller.updateByWhere("{\"_id\":\"" + validId + "\"}", pingDto).getData());
            assertEquals(1, checkCount.get());
            assertTrue(clearedDuringAuth.get());
            assertTrue(restoredDuringAction.get());
            verify(mockInspectService).doExecuteInspect(whereCaptor.capture(), eq(pingDto), eq(engineUser));
            assertEquals(validId, whereCaptor.getValue().get("id"));
            assertFalse(whereCaptor.getValue().containsKey("_id"));

            checkCount.set(0);
            clearedDuringAuth.set(false);
            restoredDuringAction.set(false);
            assertSame(pingDto, controller.updateByWhere("{\"_id\":{\"$oid\":\"" + validId + "\"}}", pingDto).getData());
            assertEquals(1, checkCount.get());
            assertTrue(clearedDuringAuth.get());
            assertTrue(restoredDuringAction.get());

            checkCount.set(0);
            clearedDuringAuth.set(false);
            restoredDuringAction.set(false);
            String correlatedWhere = "{\"id\":\"" + validId
                    + "\",\"auditRunOperationId\":\"run-1\",\"_auditStopOperationId\":null,\"_auditCompletion\":\"completed\"}";
            assertSame(statusDto, controller.upsertByWhere(correlatedWhere, statusDto).getData());
            assertEquals(1, checkCount.get());
            assertTrue(clearedDuringAuth.get());
            assertTrue(restoredDuringAction.get());

            checkCount.set(0);
            clearedDuringAuth.set(false);
            restoredDuringAction.set(false);
            ArgumentCaptor<Where> upsertWhereCaptor = ArgumentCaptor.forClass(Where.class);
            assertSame(statusDto, controller.upsertByWhere("{\"id\":{\"$oid\":\"" + validId + "\"}}", statusDto).getData());
            assertEquals(1, checkCount.get());
            assertTrue(clearedDuringAuth.get());
            assertTrue(restoredDuringAction.get());
            verify(mockInspectService, times(2)).updateByWhere(upsertWhereCaptor.capture(), eq(statusDto), eq(engineUser));
            assertEquals(validId, upsertWhereCaptor.getValue().get("id"));

            for (String transition : List.of("scheduling", "stopping")) {
                checkCount.set(0);
                InspectDto transitionDto = new InspectDto();
                transitionDto.setStatus(transition);
                assertSame(pingDto, controller.updateByWhere("{\"_id\":\"" + validId + "\"}", transitionDto).getData());
                assertEquals(2, checkCount.get());
            }
            verify(mockInspectService, times(4)).doExecuteInspect(any(Where.class), any(InspectDto.class), eq(engineUser));
        } finally {
            RequestContextHolder.resetRequestAttributes();
        }
    }

    @Test
    @DisplayName("DI-10-09 InspectController 与 InspectDetailsController 核心写/执行/导出端点均挂载 @Audited")
    void shouldAttachAuditedAnnotationsToCoreInspectOperations() throws Exception {
        Map<Method, AuditAction> required = Map.ofEntries(
                Map.entry(InspectController.class.getMethod("save", InspectDto.class), AuditAction.INSPECT_CREATE),
                Map.entry(InspectController.class.getMethod("updateById", HttpServletRequest.class, InspectDto.class), AuditAction.INSPECT_UPDATE),
                Map.entry(InspectController.class.getMethod("delete", HttpServletRequest.class, String.class), AuditAction.INSPECT_DELETE),
                Map.entry(InspectController.class.getMethod("importTask", MultipartFile.class, String.class), AuditAction.INSPECT_IMPORT),
                Map.entry(InspectController.class.getMethod("updateByWhere", HttpServletRequest.class, String.class, InspectDto.class), AuditAction.INSPECT_START),
                Map.entry(InspectController.class.getMethod("testCustomQuery", com.tapdata.tm.commons.inspect.CustomQueryRequest.class), AuditAction.INSPECT_TEST_QUERY),
                Map.entry(InspectDetailsController.class.getMethod("export", InspectDetailsDto.class, HttpServletResponse.class), AuditAction.INSPECT_EXPORT_RESULT)
        );
        for (Map.Entry<Method, AuditAction> e : required.entrySet()) {
            Audited audited = e.getKey().getAnnotation(Audited.class);
            assertNotNull(audited, e.getKey().getName() + " 必须挂载 @Audited");
            assertEquals(e.getValue(), audited.value(), e.getKey().getName() + " 审计动作不匹配");
        }
    }

    abstract static class BaseInspectTaskService
            extends BaseService<InspectDto, InspectEntity, ObjectId, InspectRepository>
            implements InspectTaskService {
        protected BaseInspectTaskService(InspectRepository repository) {
            super(repository, InspectDto.class, InspectEntity.class);
        }
    }

    @Test
    @DisplayName("DI-10-11 InspectTaskStatusMetrics 状态 Gauge 实时更新、改名重建与删除清理")
    void shouldTrackInspectStatusGaugeLifecycleAndRemoveDeletedTasks() {
        BaseInspectTaskService mockTaskService = mock(BaseInspectTaskService.class);
        AtomicReference<List<InspectEntity>> store = new AtomicReference<>(List.of());
        when(mockTaskService.findAllEntity(any(Query.class))).thenAnswer(inv -> store.get());

        ObjectId id = new ObjectId();
        InspectEntity waiting = new InspectEntity();
        waiting.setId(id);
        waiting.setName("gauge-check");
        waiting.setStatus("waiting");
        store.set(List.of(waiting));

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        Metrics.addRegistry(registry);
        try {
            InspectTaskStatusMetrics metrics = new InspectTaskStatusMetrics(mockTaskService);
            metrics.refreshTaskStatuses();
            Gauge g1 = registry.find("inspect_task_status").tag("task_id", id.toHexString()).gauge();
            assertNotNull(g1);
            assertEquals(6.0, g1.value());

            InspectEntity passed = new InspectEntity();
            passed.setId(id);
            passed.setName("gauge-check-renamed");
            passed.setStatus("passed");
            store.set(List.of(passed));
            metrics.refreshTaskStatuses();
            assertNull(registry.find("inspect_task_status")
                            .tag("task_id", id.toHexString()).tag("task_name", "gauge-check").gauge(),
                    "任务改名后旧 task_name 标签 Gauge 必须立即注销");
            Gauge g2 = registry.find("inspect_task_status")
                    .tag("task_id", id.toHexString()).tag("task_name", "gauge-check-renamed").gauge();
            assertNotNull(g2);
            assertEquals(1.0, g2.value());

            store.set(List.of());
            metrics.refreshTaskStatuses();
            assertNull(registry.find("inspect_task_status").tag("task_id", id.toHexString()).gauge(),
                    "删除任务后必须注销对应 Gauge");
        } finally {
            for (Meter meter : List.copyOf(Metrics.globalRegistry.getMeters())) {
                if ("inspect_task_status".equals(meter.getId().getName())
                        && id.toHexString().equals(meter.getId().getTag("task_id"))) {
                    Metrics.globalRegistry.remove(meter);
                }
            }
            Metrics.removeRegistry(registry);
            registry.close();
        }
    }
}
