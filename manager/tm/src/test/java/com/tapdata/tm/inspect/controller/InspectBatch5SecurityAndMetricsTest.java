package com.tapdata.tm.inspect.controller;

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
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.tapdata.testsupport.util.ItAssertions;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.multipart.MultipartFile;

import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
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

        // 真实运行态复现 TM-DEF-16：以普通非授权用户身份直接调用两个内部回调端点，验证均未做 Agent 凭证或数据权限拦截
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
            // 若控制器接入数据权限检查，普通非授权用户必落入拒绝分支抛 BizException
            dp.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(Supplier.class), any(Supplier.class)))
                    .thenAnswer(inv -> ((Supplier<?>) inv.getArgument(6)).get());

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#42/TM-DEF-16",
                    "InspectController POST /api/Inspects/update 缺少 Agent 凭证及 DataPermissionHelper 鉴权，普通用户直接穿透调用 doExecuteInspect",
                    "BizException",
                    () -> {
                        assertThrows(BizException.class, () -> controller.updateByWhere(whereJson, spoofPassed),
                                "普通用户调用 POST /api/Inspects/update 必须抛 BizException 拒绝");
                        verify(mockInspectService, never()).doExecuteInspect(any(Where.class), any(InspectDto.class), any());
                    });
            // 确认确实穿透到了底层业务写操作（反证并非因参数异常或提前返回而未执行）
            verify(mockInspectService, times(1)).doExecuteInspect(any(Where.class), any(InspectDto.class), any());

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#42/TM-DEF-16",
                    "InspectController POST /api/Inspects/upsertWithWhere 缺少 Agent 凭证及 DataPermissionHelper 鉴权，普通用户直接穿透调用 updateByWhere",
                    "BizException",
                    () -> {
                        assertThrows(BizException.class, () -> controller.upsertByWhere(whereJson, spoofPassed),
                                "普通用户调用 POST /api/Inspects/upsertWithWhere 必须抛 BizException 拒绝");
                        verify(mockInspectService, never()).updateByWhere(any(Where.class), any(InspectDto.class), any());
                    });
            verify(mockInspectService, times(1)).updateByWhere(any(Where.class), any(InspectDto.class), any());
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
