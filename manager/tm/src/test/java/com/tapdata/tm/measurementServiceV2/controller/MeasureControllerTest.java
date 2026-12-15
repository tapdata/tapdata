package com.tapdata.tm.measurementServiceV2.controller;

import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.monitor.controller.MeasureController;
import com.tapdata.tm.monitor.dto.BatchRequestDto;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import com.tapdata.tm.monitor.service.BatchService;
import com.tapdata.tm.monitor.service.MeasurementServiceV2;
import com.tapdata.tm.monitor.service.MeasurementServiceV2Impl;
import com.tapdata.tm.permissions.service.ModuleAccess;
import com.tapdata.tm.permissions.service.ObjectAccessGuard;
import jakarta.servlet.http.HttpServletRequest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class MeasureControllerTest {

    @Test
    void testFindLastMinuteByTaskId(){

        MeasureController measureController = spy(new MeasureController());
        UserDetail admin = mock(UserDetail.class);
        when(admin.isRoot()).thenReturn(true);
        doReturn(admin).when(measureController).getLoginUser();
        MeasurementServiceV2 measurementServiceV2 = mock(MeasurementServiceV2Impl.class);
        String taskId = "66616f30c7a14d46120ef0b1";
          ReflectionTestUtils.setField(measureController, "measurementServiceV2", measurementServiceV2);
        MeasurementEntity measurementEntity = new MeasurementEntity();
        String taskIdEntity = "66616f30c7a14d46120ef0b2";
        measurementEntity.setId(taskIdEntity);
        when(measurementServiceV2.findLastMinuteByTaskId(taskId)).thenReturn(measurementEntity);
        ResponseMessage<MeasurementEntity> responseMessage = measureController.findLastMinuteByTaskId("{\"where\":{\"taskId\":\"66616f30c7a14d46120ef0b1\"}}");
        Assertions.assertTrue(taskIdEntity.equals(responseMessage.getData().getId()));

    }

    @Test
    void testBatchChecksAutoInspectIdAndBlocksMixedBypass() throws Exception {
        MeasureController controller = spy(new MeasureController());
        UserDetail user = mock(UserDetail.class);
        when(user.isRoot()).thenReturn(false);
        doReturn(user).when(controller).getLoginUser();

        ObjectAccessGuard guard = mock(ObjectAccessGuard.class);
        ModuleAccess moduleAccess = mock(ModuleAccess.class);
        BatchService batchService = mock(BatchService.class);
        ReflectionTestUtils.setField(controller, "objectAccessGuard", guard);
        ReflectionTestUtils.setField(controller, "moduleAccess", moduleAccess);
        ReflectionTestUtils.setField(controller, "batchService", batchService);

        String allowedTaskId = "66616f30c7a14d46120ef0a1";
        String secretTaskId = "66616f30c7a14d46120ef0b9";
        doNothing().when(guard).requireTaskView(user, allowedTaskId);
        doThrow(new BizException("NotAuthorized")).when(guard).requireTaskView(user, secretTaskId);

        HttpServletRequest req = mock(HttpServletRequest.class);
        when(req.getLocale()).thenReturn(Locale.CHINA);

        // 1. Standalone auto-inspect-results-group-by-table with unauthorized id must be rejected
        BatchRequestDto groupByTableReq = new BatchRequestDto();
        groupByTableReq.put("diffTables", Map.of(
                "uri", "/api/task/auto-inspect-results-group-by-table",
                "param", Map.of("id", secretTaskId)));
        BizException ex1 = assertThrows(BizException.class, () -> controller.batch(groupByTableReq, req));
        assertEquals("NotAuthorized", ex1.getErrorCode());

        // 2. Mixed batch containing an authorized task + unauthorized auto-inspect-totals must still be rejected
        BatchRequestDto mixedReq = new BatchRequestDto();
        mixedReq.put("okAlarm", Map.of(
                "uri", "/api/alarm/list_task",
                "param", Map.of("taskId", allowedTaskId)));
        mixedReq.put("badTotals", Map.of(
                "uri", "/api/task/auto-inspect-totals",
                "param", Map.of("id", secretTaskId)));
        BizException ex2 = assertThrows(BizException.class, () -> controller.batch(mixedReq, req));
        assertEquals("NotAuthorized", ex2.getErrorCode());

        // 3. Missing id in auto-inspect-totals must NOT fall back to dashboard view
        BatchRequestDto missingIdReq = new BatchRequestDto();
        missingIdReq.put("missingId", Map.of(
                "uri", "/api/task/auto-inspect-totals",
                "param", Map.of()));
        BizException ex3 = assertThrows(BizException.class, () -> controller.batch(missingIdReq, req));
        assertEquals("NotAuthorized", ex3.getErrorCode());

        verify(batchService, never()).batch(any(), any());
        verify(moduleAccess, never()).requireAny(any(), any());

        // 4. Authorized auto-inspect requests pass through
        BatchRequestDto okReq = new BatchRequestDto();
        okReq.put("totals", Map.of(
                "uri", "/api/task/auto-inspect-totals",
                "param", Map.of("id", allowedTaskId)));
        okReq.put("groupBy", Map.of(
                "uri", "/api/task/auto-inspect-results-group-by-table",
                "param", Map.of("id", allowedTaskId)));
        Map<String, Object> expected = new LinkedHashMap<>();
        expected.put("totals", Map.of("code", "ok"));
        when(batchService.batch(eq(okReq), any())).thenReturn(expected);

        ResponseMessage<Map<String, Object>> resp = controller.batch(okReq, req);
        assertEquals(expected, resp.getData());
        verify(batchService).batch(eq(okReq), any());
    }

    @Test
    void testQuerySyncStaticChecksTaskRecordPermissionAndTemporarilyEnablesFreeAuth() {
        MeasureController controller = spy(new MeasureController());
        UserDetail sharedViewer = new UserDetail("u-shared", "cust-1", "u-shared", "pwd", java.util.List.of());
        doReturn(sharedViewer).when(controller).getLoginUser();

        ObjectAccessGuard guard = mock(ObjectAccessGuard.class);
        MeasurementServiceV2 measurementService = mock(MeasurementServiceV2.class);
        ReflectionTestUtils.setField(controller, "objectAccessGuard", guard);
        ReflectionTestUtils.setField(controller, "measurementServiceV2", measurementService);

        // 1. Unauthorized record rejected
        doThrow(new BizException("NotAuthorized")).when(guard).requireTaskViewByRecordId(sharedViewer, "rec-secret");
        BizException ex = assertThrows(BizException.class,
                () -> controller.querySyncStatic("rec-secret", null, null, 1, 20));
        assertEquals("NotAuthorized", ex.getErrorCode());
        verify(measurementService, never()).querySyncStatic(any(), any());

        // 2. Non-existent taskRecordId returns empty page without calling service
        when(guard.requireTaskViewByRecordId(sharedViewer, "rec-missing")).thenReturn(false);
        ResponseMessage<com.tapdata.tm.base.dto.Page<com.tapdata.tm.monitor.vo.TableSyncStaticVo>> missingResp =
                controller.querySyncStatic("rec-missing", null, null, 1, 20);
        assertEquals(0L, missingResp.getData().getTotal());
        verify(measurementService, never()).querySyncStatic(any(), any());

        // 3. Shared viewer authorized -> querySyncStatic sees freeAuth=true and controller restores auth afterwards
        when(guard.requireTaskViewByRecordId(sharedViewer, "rec-shared")).thenReturn(true);
        com.tapdata.tm.base.dto.Page<com.tapdata.tm.monitor.vo.TableSyncStaticVo> expectedPage =
                new com.tapdata.tm.base.dto.Page<>(2L, java.util.List.of());
        when(measurementService.querySyncStatic(any(), eq(sharedViewer))).thenAnswer(inv -> {
            UserDetail ud = inv.getArgument(1);
            Assertions.assertTrue(ud.isFreeAuth(), "freeAuth must be temporarily enabled after requireTaskViewByRecordId");
            return expectedPage;
        });

        Assertions.assertFalse(sharedViewer.isFreeAuth());
        ResponseMessage<com.tapdata.tm.base.dto.Page<com.tapdata.tm.monitor.vo.TableSyncStaticVo>> okResp =
                controller.querySyncStatic("rec-shared", null, null, 1, 20);
        assertEquals(2L, okResp.getData().getTotal());
        Assertions.assertFalse(sharedViewer.isFreeAuth(), "freeAuth must be restored after querySyncStatic");
    }

    @Test
    void testBatchAndQueryV2AllowBoundEngineForMinimalTaskViewerRegardlessOfOrder() throws Exception {
        MeasureController controller = spy(new MeasureController());
        UserDetail minimalViewer = new UserDetail("u-min", "cust-1", "u-min", "pwd", java.util.List.of());
        doReturn(minimalViewer).when(controller).getLoginUser();

        ObjectAccessGuard guard = mock(ObjectAccessGuard.class);
        ModuleAccess moduleAccess = mock(ModuleAccess.class);
        BatchService batchService = mock(BatchService.class);
        MeasurementServiceV2 measurementService = mock(MeasurementServiceV2.class);
        ReflectionTestUtils.setField(controller, "objectAccessGuard", guard);
        ReflectionTestUtils.setField(controller, "moduleAccess", moduleAccess);
        ReflectionTestUtils.setField(controller, "batchService", batchService);
        ReflectionTestUtils.setField(controller, "measurementServiceV2", measurementService);

        String allowedTaskId = "66616f30c7a14d46120ef0a1";
        doNothing().when(guard).requireTaskView(minimalViewer, allowedTaskId);
        when(moduleAccess.allowedAny(eq(minimalViewer), any(String[].class))).thenReturn(false);
        when(guard.canViewEngineViaTasks(eq(minimalViewer), eq("engine-bound"), eq(java.util.Set.of(allowedTaskId))))
                .thenReturn(true);
        when(guard.canViewEngineViaTasks(eq(minimalViewer), eq("engine-other"), any())).thenReturn(false);
        when(guard.canViewEngineViaTasks(eq(minimalViewer), eq("engine-bound"), eq(java.util.Set.of()))).thenReturn(false);

        HttpServletRequest req = mock(HttpServletRequest.class);
        when(req.getLocale()).thenReturn(Locale.CHINA);

        // 1. Batch with agentData placed BEFORE task sample succeeds when engine is bound to authorized task
        Map<String, Object> orderedSamples = new LinkedHashMap<>();
        orderedSamples.put("agentData", Map.of("tags", Map.of("type", "engine", "engineId", "engine-bound")));
        orderedSamples.put("totalData", Map.of("tags", Map.of("type", "task", "taskId", allowedTaskId)));
        BatchRequestDto okBatch = new BatchRequestDto();
        okBatch.put("samples", Map.of("uri", "/api/measurement/query/v2", "param", Map.of("samples", orderedSamples)));
        Map<String, Object> expectedBatch = Map.of("samples", Map.of("code", "ok"));
        when(batchService.batch(eq(okBatch), any())).thenReturn(expectedBatch);

        ResponseMessage<Map<String, Object>> batchResp = controller.batch(okBatch, req);
        assertEquals(expectedBatch, batchResp.getData());
        verify(batchService).batch(eq(okBatch), any());

        // 2. Batch probing an unbound engine alongside an authorized task must be rejected
        Map<String, Object> badEngineSamples = new LinkedHashMap<>();
        badEngineSamples.put("agentData", Map.of("tags", Map.of("type", "engine", "engineId", "engine-other")));
        badEngineSamples.put("totalData", Map.of("tags", Map.of("type", "task", "taskId", allowedTaskId)));
        BatchRequestDto badEngineBatch = new BatchRequestDto();
        badEngineBatch.put("samples", Map.of("uri", "/api/measurement/query/v2", "param", Map.of("samples", badEngineSamples)));
        BizException exUnbound = assertThrows(BizException.class, () -> controller.batch(badEngineBatch, req));
        assertEquals("NotAuthorized", exUnbound.getErrorCode());

        // 3. Standalone engineId batch without authorized task or overview/cluster menu must be rejected
        BatchRequestDto standaloneEngineBatch = new BatchRequestDto();
        standaloneEngineBatch.put("samples", Map.of(
                "uri", "/api/measurement/query/v2",
                "param", Map.of("samples", Map.of("agentData", Map.of("tags", Map.of("type", "engine", "engineId", "engine-bound"))))));
        BizException exStandalone = assertThrows(BizException.class, () -> controller.batch(standaloneEngineBatch, req));
        assertEquals("NotAuthorized", exStandalone.getErrorCode());

        // 4. queryV2 mirrors the same two-phase rule
        com.tapdata.tm.monitor.param.MeasurementQueryParam queryOk = new com.tapdata.tm.monitor.param.MeasurementQueryParam();
        Map<String, com.tapdata.tm.monitor.param.MeasurementQueryParam.MeasurementQuerySample> qSamples = new LinkedHashMap<>();
        com.tapdata.tm.monitor.param.MeasurementQueryParam.MeasurementQuerySample engineSample =
                new com.tapdata.tm.monitor.param.MeasurementQueryParam.MeasurementQuerySample();
        engineSample.setTags(Map.of("type", "engine", "engineId", "engine-bound"));
        com.tapdata.tm.monitor.param.MeasurementQueryParam.MeasurementQuerySample taskSample =
                new com.tapdata.tm.monitor.param.MeasurementQueryParam.MeasurementQuerySample();
        taskSample.setTags(Map.of("type", "task", "taskId", allowedTaskId));
        qSamples.put("agentData", engineSample);
        qSamples.put("totalData", taskSample);
        queryOk.setSamples(qSamples);
        when(measurementService.getSamples(queryOk)).thenReturn(Map.of("ok", true));
        assertEquals(Map.of("ok", true), controller.queryV2(queryOk, false).getData());

        // 5. User with overview/cluster menu permission can still query standalone engineId directly
        when(moduleAccess.allowedAny(eq(minimalViewer), any(String[].class))).thenReturn(true);
        when(batchService.batch(eq(standaloneEngineBatch), any())).thenReturn(expectedBatch);
        assertEquals(expectedBatch, controller.batch(standaloneEngineBatch, req).getData());
    }

    @Test
    void testBlankEngineSampleAllowedWithAuthorizedTaskAndSanitizedButBlockedStandalone() throws Exception {
        MeasureController controller = spy(new MeasureController());
        UserDetail minimalViewer = new UserDetail("u-min", "cust-1", "u-min", "pwd", java.util.List.of());
        doReturn(minimalViewer).when(controller).getLoginUser();

        ObjectAccessGuard guard = mock(ObjectAccessGuard.class);
        ModuleAccess moduleAccess = mock(ModuleAccess.class);
        BatchService batchService = mock(BatchService.class);
        MeasurementServiceV2 measurementService = mock(MeasurementServiceV2.class);
        ReflectionTestUtils.setField(controller, "objectAccessGuard", guard);
        ReflectionTestUtils.setField(controller, "moduleAccess", moduleAccess);
        ReflectionTestUtils.setField(controller, "batchService", batchService);
        ReflectionTestUtils.setField(controller, "measurementServiceV2", measurementService);

        String allowedTaskId = "66616f30c7a14d46120ef0a1";
        doNothing().when(guard).requireTaskView(minimalViewer, allowedTaskId);
        when(moduleAccess.allowedAny(eq(minimalViewer), any(String[].class))).thenReturn(false);

        HttpServletRequest req = mock(HttpServletRequest.class);
        when(req.getLocale()).thenReturn(Locale.CHINA);

        // 1. Batch for never-started task: agentData has {type: "engine"} with no engineId alongside authorized task
        Map<String, Object> agentTags = new LinkedHashMap<>();
        agentTags.put("type", "engine");
        Map<String, Object> agentSample = new LinkedHashMap<>();
        agentSample.put("tags", agentTags);
        Map<String, Object> samplesMap = new LinkedHashMap<>();
        samplesMap.put("agentData", agentSample);
        samplesMap.put("totalData", Map.of("tags", Map.of("type", "task", "taskId", allowedTaskId)));
        BatchRequestDto okBatch = new BatchRequestDto();
        okBatch.put("samples", Map.of("uri", "/api/measurement/query/v2", "param", Map.of("samples", samplesMap)));
        when(batchService.batch(eq(okBatch), any())).thenReturn(Map.of("samples", Map.of("code", "ok")));

        controller.batch(okBatch, req);
        assertEquals("__TAPDATA_UNASSIGNED_ENGINE__", agentTags.get("engineId"),
                "blank engineId sample must be pinned to placeholder so it cannot scan all engines");

        // 2. Standalone blank engine sample without authorized task is still rejected
        BatchRequestDto standaloneBlankBatch = new BatchRequestDto();
        standaloneBlankBatch.put("samples", Map.of(
                "uri", "/api/measurement/query/v2",
                "param", Map.of("samples", Map.of("agentData", Map.of("tags", Map.of("type", "engine"))))));
        BizException exStandalone = assertThrows(BizException.class, () -> controller.batch(standaloneBlankBatch, req));
        assertEquals("NotAuthorized", exStandalone.getErrorCode());

        // 3. queryV2 mirrors the same rule: allowed + sanitized with authorized task, rejected standalone
        com.tapdata.tm.monitor.param.MeasurementQueryParam queryOk = new com.tapdata.tm.monitor.param.MeasurementQueryParam();
        com.tapdata.tm.monitor.param.MeasurementQueryParam.MeasurementQuerySample qEngine =
                new com.tapdata.tm.monitor.param.MeasurementQueryParam.MeasurementQuerySample();
        qEngine.setTags(Map.of("type", "engine"));
        com.tapdata.tm.monitor.param.MeasurementQueryParam.MeasurementQuerySample qTask =
                new com.tapdata.tm.monitor.param.MeasurementQueryParam.MeasurementQuerySample();
        qTask.setTags(Map.of("type", "task", "taskId", allowedTaskId));
        Map<String, com.tapdata.tm.monitor.param.MeasurementQueryParam.MeasurementQuerySample> qSamples = new LinkedHashMap<>();
        qSamples.put("agentData", qEngine);
        qSamples.put("totalData", qTask);
        queryOk.setSamples(qSamples);
        when(measurementService.getSamples(queryOk)).thenReturn(Map.of("ok", true));

        controller.queryV2(queryOk, false);
        assertEquals("__TAPDATA_UNASSIGNED_ENGINE__", qEngine.getTags().get("engineId"));

        com.tapdata.tm.monitor.param.MeasurementQueryParam queryStandalone = new com.tapdata.tm.monitor.param.MeasurementQueryParam();
        com.tapdata.tm.monitor.param.MeasurementQueryParam.MeasurementQuerySample qOnlyEngine =
                new com.tapdata.tm.monitor.param.MeasurementQueryParam.MeasurementQuerySample();
        qOnlyEngine.setTags(Map.of("type", "engine", "engineId", " "));
        queryStandalone.setSamples(Map.of("agentData", qOnlyEngine));
        BizException exQueryStandalone = assertThrows(BizException.class, () -> controller.queryV2(queryStandalone, false));
        assertEquals("NotAuthorized", exQueryStandalone.getErrorCode());
    }
}
