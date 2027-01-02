package com.tapdata.tm.monitor;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.metrics.MetricCons;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.SimpleGrantedAuthority;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.monitor.constant.Granularity;
import com.tapdata.tm.monitor.controller.MeasureController;
import com.tapdata.tm.monitor.dto.BatchRequestDto;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import com.tapdata.tm.monitor.param.MeasurementQueryParam;
import com.tapdata.tm.monitor.service.BatchService;
import com.tapdata.tm.monitor.service.MeasurementServiceV2Impl;
import com.tapdata.tm.permissions.service.ModuleAccess;
import com.tapdata.tm.permissions.service.ObjectAccessGuard;
import com.tapdata.tm.task.service.TaskService;
import io.tapdata.common.sample.request.Sample;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.util.ItAssertions;
import jakarta.servlet.http.HttpServletRequest;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * TM-12.2 L1 MongoDB 集成测试：query/v2 回填缺陷（D-04 / TAP-14164）、batch 权限校验与 GET /api/measurement 空指针（D-05 / TAP-14165）。
 */
@Timeout(60)
@Tag("tm-l1")
@RequiresMongo
@DisplayName("TM-12.2 L1 query/v2 回填、batch 越权防护与分钟级延迟查询实测")
class MeasurementQueryAndBatchMongoIT {

    @Test
    @DisplayName("TM-12.2-L1-07 (Seed TM-09-07): query/v2 多键 (data+nodeData) 短路与 attrs=null 抛 NPE 锁定 D-04 (TAP-14164)")
    void shouldLockD04MultiKeyShortCircuitAndNullAttrsNpe() throws Exception {
        String mongoUri = MongoTestGate.requireMongoUri();
        String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "tm122_l1_07_node_ts");
        try (MongoClient client = MongoClients.create(mongoUri)) {
            MongoTemplate mongo = new MongoTemplate(client, dbName);
            try {
                ObjectId taskObjectId = new ObjectId();
                String taskId = taskObjectId.toHexString();
                String nodeId = "node-cdc-1";
                long expectedNodeTs = 1_739_111_222_000L;

                // 场景 A：data 非空 + nodeData 为空，任务带有 nodeCurrentEventTimestamp，验证多键短路
                TaskDto taskWithNodeTs = new TaskDto();
                taskWithNodeTs.setId(taskObjectId);
                taskWithNodeTs.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
                taskWithNodeTs.setAttrs(new HashMap<>());
                taskWithNodeTs.setNodeCurrentEventTimestamp(Map.of(nodeId, expectedNodeTs));

                TaskService taskService = mock(TaskService.class);
                when(taskService.findByTaskId(eq(taskObjectId), any(String[].class))).thenReturn(taskWithNodeTs);

                MeasurementServiceV2Impl service = new MeasurementServiceV2Impl(
                        CompletableFuture.completedFuture(mongo), mock(MetadataInstancesService.class), taskService);
                ReflectionTestUtils.setField(service, "cpuMemoryService", mock(com.tapdata.tm.task.res.CpuMemoryService.class));

                // 为 "data" 键写入一条真实 task 指标，使 data.get("data") 非空；不为 nodeId 写入节点指标
                long now = System.currentTimeMillis();
                long minuteStart = now - (now % 60_000L);
                Sample taskSample = new Sample();
                taskSample.setDate(new Date(now - 5_000L));
                taskSample.setVs(Map.of(MetricCons.SS.VS.F_OUTPUT_QPS, 15D));
                MeasurementEntity taskEntity = new MeasurementEntity();
                taskEntity.setGranularity(Granularity.GRANULARITY_MINUTE);
                taskEntity.setDate(new Date(minuteStart));
                taskEntity.setTags(Map.of(
                        MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code(),
                        MetricCons.Tags.F_TASK_ID, taskId));
                taskEntity.setSamples(List.of(taskSample));
                mongo.insert(taskEntity, MeasurementEntity.COLLECTION_NAME);

                MeasurementQueryParam.MeasurementQuerySample dataQuery = new MeasurementQueryParam.MeasurementQuerySample();
                dataQuery.setType(MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_INSTANT);
                dataQuery.setTags(Map.of(
                        MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code(),
                        MetricCons.Tags.F_TASK_ID, taskId));
                dataQuery.setFields(List.of(MetricCons.SS.VS.F_OUTPUT_QPS));

                MeasurementQueryParam.MeasurementQuerySample nodeQuery = new MeasurementQueryParam.MeasurementQuerySample();
                nodeQuery.setType(MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_INSTANT);
                nodeQuery.setTags(Map.of(
                        MetricCons.Tags.F_TYPE, MetricCons.SampleType.NODE.code(),
                        MetricCons.Tags.F_TASK_ID, taskId,
                        MetricCons.Tags.F_NODE_ID, nodeId));
                nodeQuery.setFields(List.of(MetricCons.SS.VS.F_CURR_EVENT_TS));

                Map<String, MeasurementQueryParam.MeasurementQuerySample> multiSamples = new LinkedHashMap<>();
                multiSamples.put("data", dataQuery);
                multiSamples.put("nodeData", nodeQuery);

                MeasurementQueryParam multiParam = new MeasurementQueryParam();
                multiParam.setStartAt(now - 300_000L);
                multiParam.setEndAt(now + 300_000L);
                multiParam.setSamples(multiSamples);

                @SuppressWarnings("unchecked")
                Map<String, Object> multiRes = (Map<String, Object>) service.getSamples(multiParam);
                @SuppressWarnings("unchecked")
                Map<String, List<Map<String, Object>>> samplesMap = (Map<String, List<Map<String, Object>>>) multiRes.get("samples");
                assertFalse(samplesMap.get("data").isEmpty(), "data 键应命中已写入的 task 指标");
                List<Map<String, Object>> nodeData = samplesMap.get("nodeData");

                ItAssertions.expectKnownDefectAssertion(
                        "TAP-14164",
                        "MeasurementServiceV2Impl.fillNodeCurrentEventTimestampIfNeed 在 data.get(\"data\") 非空时短路返回，跳过 nodeData 的 nodeCurrentEventTimestamp 回填",
                        "expected: <false> but was: <true>",
                        () -> assertFalse(nodeData.isEmpty(),
                                "多键查询中 nodeData 应回填 Task.nodeCurrentEventTimestamp=" + expectedNodeTs));

                // 场景 B：任务 attrs == null 且 data 键为空时，taskDto.getAttrs().get("milestone") 抛 NullPointerException
                ObjectId nullAttrsTaskId = new ObjectId();
                TaskDto taskWithNullAttrs = new TaskDto();
                taskWithNullAttrs.setId(nullAttrsTaskId);
                taskWithNullAttrs.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
                taskWithNullAttrs.setAttrs(null);
                taskWithNullAttrs.setNodeCurrentEventTimestamp(Map.of(nodeId, expectedNodeTs));
                when(taskService.findByTaskId(eq(nullAttrsTaskId), any(String[].class))).thenReturn(taskWithNullAttrs);

                MeasurementQueryParam.MeasurementQuerySample nullAttrsNodeQuery = new MeasurementQueryParam.MeasurementQuerySample();
                nullAttrsNodeQuery.setType(MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_INSTANT);
                nullAttrsNodeQuery.setTags(Map.of(
                        MetricCons.Tags.F_TYPE, MetricCons.SampleType.NODE.code(),
                        MetricCons.Tags.F_TASK_ID, nullAttrsTaskId.toHexString(),
                        MetricCons.Tags.F_NODE_ID, nodeId));
                nullAttrsNodeQuery.setFields(List.of(MetricCons.SS.VS.F_CURR_EVENT_TS));

                MeasurementQueryParam nullAttrsParam = new MeasurementQueryParam();
                nullAttrsParam.setStartAt(now - 300_000L);
                nullAttrsParam.setEndAt(now + 300_000L);
                nullAttrsParam.setSamples(Map.of("nodeData", nullAttrsNodeQuery));

                ItAssertions.expectKnownDefectException(
                        "TAP-14164",
                        "MeasurementServiceV2Impl.fillNodeCurrentEventTimestampIfNeed 直接调用 taskDto.getAttrs().get(\"milestone\") 未判空抛出 NullPointerException",
                        NullPointerException.class,
                        null,
                        () -> service.getSamples(nullAttrsParam));
            } finally {
                MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
            }
        }
    }

    @Test
    @DisplayName("TM-12.2-L1-08: snapshotTableTotal 为 null 且 tableTotal 有值时 putSnapshotSamples 恒假判空锁定 D-04 (TAP-14164)")
    void shouldLockD04ImpossibleSnapshotTableTotalNullGuard() throws Exception {
        String mongoUri = MongoTestGate.requireMongoUri();
        String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "tm122_l1_08_snapshot_total");
        try (MongoClient client = MongoClients.create(mongoUri)) {
            MongoTemplate mongo = new MongoTemplate(client, dbName);
            try {
                ObjectId taskObjectId = new ObjectId();
                String taskId = taskObjectId.toHexString();
                long snapshotDoneAt = 1_739_222_333_000L;

                TaskDto taskDto = new TaskDto();
                taskDto.setId(taskObjectId);
                taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
                taskDto.setSnapshotDoneAt(snapshotDoneAt);
                taskDto.setAttrs(new HashMap<>());

                TaskService taskService = mock(TaskService.class);
                when(taskService.findByTaskId(eq(taskObjectId), any(String[].class))).thenReturn(taskDto);

                MeasurementServiceV2Impl service = new MeasurementServiceV2Impl(
                        CompletableFuture.completedFuture(mongo), mock(MetadataInstancesService.class), taskService);
                ReflectionTestUtils.setField(service, "cpuMemoryService", mock(com.tapdata.tm.task.res.CpuMemoryService.class));

                // 写入含 tableTotal=12 但不含 snapshotTableTotal 的 task instant 样本
                long now = System.currentTimeMillis();
                long minuteStart = now - (now % 60_000L);
                Sample sample = new Sample();
                sample.setDate(new Date(now - 2_000L));
                sample.setVs(Map.of(MetricCons.SS.VS.F_TABLE_TOTAL, 12L));

                MeasurementEntity entity = new MeasurementEntity();
                entity.setGranularity(Granularity.GRANULARITY_MINUTE);
                entity.setDate(new Date(minuteStart));
                entity.setTags(Map.of(
                        MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code(),
                        MetricCons.Tags.F_TASK_ID, taskId));
                entity.setSamples(List.of(sample));
                mongo.insert(entity, MeasurementEntity.COLLECTION_NAME);

                // 使用非 "data" 键以进入 fillNodeCurrentEventTimestampIfNeed -> putSnapshotSamples
                MeasurementQueryParam.MeasurementQuerySample querySample = new MeasurementQueryParam.MeasurementQuerySample();
                querySample.setType(MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_INSTANT);
                querySample.setTags(Map.of(
                        MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code(),
                        MetricCons.Tags.F_TASK_ID, taskId));
                querySample.setFields(List.of(
                        MetricCons.SS.VS.F_TABLE_TOTAL,
                        MetricCons.SS.VS.F_SNAPSHOT_TABLE_TOTAL,
                        MetricCons.SS.VS.F_SNAPSHOT_DONE_AT));

                MeasurementQueryParam param = new MeasurementQueryParam();
                param.setStartAt(now - 300_000L);
                param.setEndAt(now + 300_000L);
                param.setSamples(Map.of("taskOverview", querySample));

                @SuppressWarnings("unchecked")
                Map<String, Object> result = (Map<String, Object>) service.getSamples(param);
                @SuppressWarnings("unchecked")
                Map<String, List<Map<String, Object>>> samplesMap = (Map<String, List<Map<String, Object>>>) result.get("samples");
                List<Map<String, Object>> overview = samplesMap.get("taskOverview");
                assertEquals(1, overview.size());
                // 对照：snapshotDoneAt 已被正常回填
                assertEquals(snapshotDoneAt, overview.get(0).get(MetricCons.SS.VS.F_SNAPSHOT_DONE_AT),
                        "putSnapshotSamples 应已执行并回填 snapshotDoneAt");
                assertEquals(12L, ((Number) overview.get(0).get(MetricCons.SS.VS.F_TABLE_TOTAL)).longValue());

                Object filledSnapTableTotal = overview.get(0).get(MetricCons.SS.VS.F_SNAPSHOT_TABLE_TOTAL);
                ItAssertions.expectKnownDefectAssertion(
                        "TAP-14164",
                        "MeasurementServiceV2Impl.putSnapshotSamples 存在恒假判空条件 (snapTableTotalObj != null && (snapTableTotalObj == null || ...))，导致 snapshotTableTotal 缺失时无法由 tableTotal 回填",
                        "expected: <12> but was: <null>",
                        () -> assertEquals(12L, filledSnapTableTotal,
                                "当 snapshotTableTotal 为 null 且 tableTotal=12 时应回填 snapshotTableTotal=12"));
            } finally {
                MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
            }
        }
    }

    @Test
    @DisplayName("TM-12.2-L1-09: POST /api/measurement/batch 混合 query/v2 与聚合项校验正常放行与非 root 用户 ObjectAccessGuard 越权拦截")
    void shouldEnforceBatchAuthorizationAndReturnMixedBatchResponses() throws Exception {
        String mongoUri = MongoTestGate.requireMongoUri();
        String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "tm122_l1_09_batch_auth");
        try (MongoClient client = MongoClients.create(mongoUri)) {
            MongoTemplate mongo = new MongoTemplate(client, dbName);
            try {
                String ownedTaskId = new ObjectId().toHexString();
                String foreignTaskId = new ObjectId().toHexString();
                UserDetail nonRootUser = normalUser();

                ObjectAccessGuard accessGuard = mock(ObjectAccessGuard.class);
                doNothing().when(accessGuard).requireTaskView(nonRootUser, ownedTaskId);
                doThrow(new BizException("NotAuthorized")).when(accessGuard).requireTaskView(nonRootUser, foreignTaskId);

                BatchService batchService = mock(BatchService.class);
                when(batchService.batch(any(BatchRequestDto.class), any(Locale.class)))
                        .thenReturn(Map.of(
                                "q1", Map.of("code", "ok", "data", Map.of("samples", Map.of())),
                                "agg1", Map.of("code", "ok", "data", List.of())));

                HttpServletRequest servletRequest = mock(HttpServletRequest.class);
                when(servletRequest.getHeader(anyString())).thenReturn(null);

                MeasureController controller = new MeasureController() {
                    @Override
                    public UserDetail getLoginUser() {
                        return nonRootUser;
                    }
                };
                controller.setBatchService(batchService);
                controller.setObjectAccessGuard(accessGuard);
                controller.setModuleAccess(mock(ModuleAccess.class));

                // 1) 授权任务混合 query/v2 + table_sync_status_statistics 请求放行并返回聚合结果
                BatchRequestDto allowedBatch = new BatchRequestDto();
                allowedBatch.put("q1", Map.of(
                        "uri", "/api/measurement/query/v2",
                        "param", Map.of("samples", Map.of("data", Map.of("tags", Map.of("taskId", ownedTaskId, "type", "task"))))));
                allowedBatch.put("agg1", Map.of(
                        "uri", "/api/measurement/table_sync_status_statistics",
                        "param", Map.of("taskId", ownedTaskId, "taskRecordId", "rec-1")));

                ResponseMessage<Map<String, Object>> okResp = controller.batch(allowedBatch, servletRequest);
                assertEquals("ok", okResp.getCode());
                assertTrue(okResp.getData().containsKey("q1"));
                assertTrue(okResp.getData().containsKey("agg1"));
                verify(accessGuard, org.mockito.Mockito.atLeastOnce()).requireTaskView(nonRootUser, ownedTaskId);

                // 2) 混入他人任务 ID 时被 ObjectAccessGuard 拒绝，抛出 NotAuthorized
                BatchRequestDto unauthorizedBatch = new BatchRequestDto();
                unauthorizedBatch.put("q1", Map.of(
                        "uri", "/api/measurement/query/v2",
                        "param", Map.of("samples", Map.of("data", Map.of("tags", Map.of("taskId", ownedTaskId, "type", "task"))))));
                unauthorizedBatch.put("aggForeign", Map.of(
                        "uri", "/api/measurement/table_sync_status_statistics",
                        "param", Map.of("taskId", foreignTaskId, "taskRecordId", "rec-2")));

                BizException denied = assertThrows(BizException.class,
                        () -> controller.batch(unauthorizedBatch, servletRequest));
                assertEquals("NotAuthorized", denied.getErrorCode(),
                        "非 root 用户在 batch 中混入无权限任务 ID 必须被 ObjectAccessGuard 拦截");
            } finally {
                MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
            }
        }
    }

    @Test
    @DisplayName("TM-12.2-L1-10: GET /api/measurement 正常过滤 taskId 返回最近分钟指标，缺 filter 或缺 taskId 抛 NPE 锁定 D-05 (TAP-14165)")
    void shouldLockD05FindLastMinuteMissingFilterOrTaskIdNpe() throws Exception {
        String mongoUri = MongoTestGate.requireMongoUri();
        String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "tm122_l1_10_last_minute");
        try (MongoClient client = MongoClients.create(mongoUri)) {
            MongoTemplate mongo = new MongoTemplate(client, dbName);
            try {
                MeasurementServiceV2Impl service = new MeasurementServiceV2Impl(
                        CompletableFuture.completedFuture(mongo), mock(MetadataInstancesService.class), mock(TaskService.class));
                MeasureController controller = new MeasureController() {
                    @Override
                    public UserDetail getLoginUser() {
                        return rootUser();
                    }
                };
                controller.setMeasurementServiceV2(service);

                String taskId = new ObjectId().toHexString();
                long now = System.currentTimeMillis();
                long minuteStart = now - (now % 60_000L);
                Sample sample = new Sample();
                sample.setDate(new Date(now - 1_000L));
                sample.setVs(Map.of(MetricCons.SS.VS.F_REPLICATE_LAG, 321L));
                MeasurementEntity entity = new MeasurementEntity();
                entity.setGranularity(Granularity.GRANULARITY_MINUTE);
                entity.setDate(new Date(minuteStart));
                entity.setTags(Map.of(
                        MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code(),
                        MetricCons.Tags.F_TASK_ID, taskId));
                entity.setSamples(List.of(sample));
                mongo.insert(entity, MeasurementEntity.COLLECTION_NAME);

                // 1) 正向路径：合法 taskId filter 返回最新分钟指标
                String validFilter = "{\"where\":{\"taskId\":\"" + taskId + "\"}}";
                ResponseMessage<MeasurementEntity> okResp = controller.findLastMinuteByTaskId(validFilter);
                assertEquals("ok", okResp.getCode());
                assertNotNull(okResp.getData(), "携带合法 taskId filter 时应返回最近一分钟 MeasurementEntity");
                assertEquals(taskId, okResp.getData().getTags().get(MetricCons.Tags.F_TASK_ID));

                // 2) 省略 filter (null) -> filter.getWhere().get("taskId").toString() 抛 NPE
                ItAssertions.expectKnownDefectException(
                        "TAP-14165",
                        "MeasureController GET /api/measurement 声明 filter required=false 但未判空，省略 filter 时抛 NullPointerException",
                        NullPointerException.class,
                        null,
                        () -> controller.findLastMinuteByTaskId(null));

                // 3) where 中缺少 taskId -> where.get("taskId").toString() 抛 NPE
                ItAssertions.expectKnownDefectException(
                        "TAP-14165",
                        "MeasureController GET /api/measurement 未对 where.get(\"taskId\") 判空，缺 taskId 时抛 NullPointerException",
                        NullPointerException.class,
                        null,
                        () -> controller.findLastMinuteByTaskId("{\"where\":{}}"));
            } finally {
                MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
            }
        }
    }

    private static UserDetail rootUser() {
        UserDetail detail = new UserDetail(
                new ObjectId().toHexString(),
                "tm122-root",
                "tm122-root",
                "pwd",
                "DAAS",
                "code",
                true, true, true, true,
                Collections.singletonList(new SimpleGrantedAuthority("ADMIN")));
        return detail;
    }

    private static UserDetail normalUser() {
        UserDetail detail = new UserDetail(
                new ObjectId().toHexString(),
                "tm122-user",
                "tm122-user",
                "pwd",
                "DAAS",
                "code",
                true, true, true, true,
                Collections.singletonList(new SimpleGrantedAuthority("USER")));
        return detail;
    }
}
