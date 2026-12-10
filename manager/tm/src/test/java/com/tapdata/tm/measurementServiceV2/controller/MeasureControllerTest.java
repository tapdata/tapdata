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
}
