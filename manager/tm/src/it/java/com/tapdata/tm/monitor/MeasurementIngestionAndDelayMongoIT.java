package com.tapdata.tm.monitor;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.metrics.MetricCons;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.SimpleGrantedAuthority;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.monitor.controller.MeasureController;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import com.tapdata.tm.monitor.param.MeasurementQueryParam;
import com.tapdata.tm.monitor.service.MeasurementServiceV2Impl;
import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.repository.TaskRepository;
import com.tapdata.tm.task.service.SnapshotEdgeProgressService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import io.tapdata.common.sample.request.BulkRequest;
import io.tapdata.common.sample.request.Sample;
import io.tapdata.common.sample.request.SampleRequest;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TM-12.2 L1 MongoDB 集成测试：BigInteger 指标落库、Task.delayTime 缓存一致性及批次异常中止（D-01 / TAP-14161）。
 */
@Timeout(60)
@Tag("tm-l1")
@RequiresMongo
@DisplayName("TM-12.2 L1 时序指标写入、BigInteger 精度与 delayTime 一致性实测")
class MeasurementIngestionAndDelayMongoIT {

    @Test
    @DisplayName("TM-12.2-L1-01: POST /api/measurement/points/v2 写入超 Long.MAX_VALUE 的 BigInteger 计数器以 Decimal128 落库并经 query/v2 精确读回")
    void shouldIngestBigIntegerCounterAboveLongMaxAsDecimal128AndReadExactInstantQuery() throws Exception {
        String mongoUri = MongoTestGate.requireMongoUri();
        String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "tm122_l1_01_bigint");
        try (MongoClient client = MongoClients.create(mongoUri)) {
            MongoTemplate mongo = new MongoTemplate(client, dbName);
            try {
                TaskService taskService = mock(TaskService.class);
                MeasurementServiceV2Impl service = new MeasurementServiceV2Impl(
                        CompletableFuture.completedFuture(mongo), mock(MetadataInstancesService.class), taskService);
                ReflectionTestUtils.setField(service, "cpuMemoryService", mock(com.tapdata.tm.task.res.CpuMemoryService.class));
                MeasureController controller = buildController(service, rootUser());

                BigInteger hugeCounter = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);
                String taskId = new ObjectId().toHexString();
                Map<String, String> tags = Map.of(
                        MetricCons.Tags.F_TYPE, MetricCons.SampleType.TABLE.code(),
                        MetricCons.Tags.F_TASK_ID, taskId,
                        MetricCons.Tags.F_TABLE, "orders_bigint");

                Sample sample = new Sample();
                sample.setDate(new Date());
                sample.setVs(Map.of(MetricCons.SS.VS.F_SNAPSHOT_ROW_TOTAL, hugeCounter));
                SampleRequest sampleRequest = new SampleRequest();
                sampleRequest.setTags(tags);
                sampleRequest.setSample(sample);

                BulkRequest bulkRequest = new BulkRequest();
                bulkRequest.setSamples(List.of(sampleRequest));
                ResponseMessage<Void> writeResp = controller.pointsV2(bulkRequest);
                assertEquals("ok", writeResp.getCode());

                Document stored = mongo.getCollection(MeasurementEntity.COLLECTION_NAME).find().first();
                assertNotNull(stored, "AgentMeasurementV2 应持久化 BigInteger 指标文档");
                Document storedVs = stored.getList(MetricCons.F_SAMPLES, Document.class)
                        .get(0)
                        .get(Sample.FIELD_VALUES, Document.class);
                assertInstanceOf(Decimal128.class, storedVs.get(MetricCons.SS.VS.F_SNAPSHOT_ROW_TOTAL),
                        "超 Long.MAX_VALUE 的 BigInteger 必须以 BSON Decimal128 落库");

                MeasurementQueryParam.MeasurementQuerySample querySample = new MeasurementQueryParam.MeasurementQuerySample();
                querySample.setTags(tags);
                querySample.setFields(List.of(MetricCons.SS.VS.F_SNAPSHOT_ROW_TOTAL));
                querySample.setType(MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_INSTANT);

                long now = System.currentTimeMillis();
                MeasurementQueryParam queryParam = new MeasurementQueryParam();
                queryParam.setStartAt(now - 300_000L);
                queryParam.setEndAt(now + 300_000L);
                queryParam.setSamples(Map.of("tableInstant", querySample));

                ResponseMessage<Object> queryResp = controller.queryV2(queryParam, false);
                assertEquals("ok", queryResp.getCode());
                @SuppressWarnings("unchecked")
                Map<String, Object> result = (Map<String, Object>) queryResp.getData();
                @SuppressWarnings("unchecked")
                Map<String, List<Map<String, Object>>> samplesMap = (Map<String, List<Map<String, Object>>>) result.get("samples");
                List<Map<String, Object>> instantList = samplesMap.get("tableInstant");
                assertNotNull(instantList);
                assertFalse(instantList.isEmpty());
                Object readBack = instantList.get(0).get(MetricCons.SS.VS.F_SNAPSHOT_ROW_TOTAL);
                assertNotNull(readBack);
                assertEquals(hugeCounter, new BigDecimal(readBack.toString()).toBigIntegerExact(),
                        "query/v2 instant 读取必须无损还原 BigInteger 精度");
            } finally {
                MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
            }
        }
    }

    @Test
    @DisplayName("TM-12.2-L1-02 (Seed TM-09-09): replicateLag 同步 Task.delayTime，任务 renewNotSendMq 重置后复写同值锁定 D-01 (TAP-14161)")
    void shouldLockD01StaleDelayTimeCacheAfterTaskReset() throws Exception {
        String mongoUri = MongoTestGate.requireMongoUri();
        String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "tm122_l1_02_delay_cache");
        try (MongoClient client = MongoClients.create(mongoUri)) {
            MongoTemplate mongo = new MongoTemplate(client, dbName);
            try {
                ObjectId taskObjectId = new ObjectId();
                String taskId = taskObjectId.toHexString();
                UserDetail admin = rootUser();

                TaskEntity seededTask = new TaskEntity();
                seededTask.setId(taskObjectId);
                seededTask.setName("tm122-delay-reset-task");
                seededTask.setStatus(TaskDto.STATUS_RENEWING);
                seededTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
                seededTask.setUserId(admin.getUserId());
                seededTask.setCustomId(admin.getCustomerId());
                mongo.insert(seededTask, "Task");

                TaskService taskService = mock(TaskService.class);
                doAnswer(invocation -> {
                    ObjectId id = invocation.getArgument(0);
                    Long delay = invocation.getArgument(1);
                    mongo.updateFirst(Query.query(Criteria.where("_id").is(id)),
                            Update.update("delayTime", delay), "Task");
                    return null;
                }).when(taskService).updateDelayTime(any(ObjectId.class), anyLong());

                MeasurementServiceV2Impl service = new MeasurementServiceV2Impl(
                        CompletableFuture.completedFuture(mongo), mock(MetadataInstancesService.class), taskService);

                // 1. 首次上报 replicateLag = 2500ms -> Task.delayTime 必须与 replicateLag 一致
                SampleRequest firstReq = taskLagSample(taskId, "rec-1", 2500L);
                service.addAgentMeasurement(List.of(firstReq));

                Document afterFirst = mongo.getCollection("Task").find(new Document("_id", taskObjectId)).first();
                assertNotNull(afterFirst);
                assertEquals(2500L, ((Number) afterFirst.get("delayTime")).longValue(),
                        "首次上报 replicateLag 后 Task.delayTime 应立即更新为 2500ms");

                // 2. 执行生产 TaskServiceImpl.renewNotSendMq 重置任务 -> Task.delayTime 被 unset
                TaskRepository taskRepository = mock(TaskRepository.class);
                when(taskRepository.update(any(Query.class), any(Update.class), any(UserDetail.class)))
                        .thenAnswer(inv -> mongo.updateFirst(inv.getArgument(0), inv.getArgument(1), "Task"));
                TaskServiceImpl realTaskService = new TaskServiceImpl(taskRepository);
                ReflectionTestUtils.setField(realTaskService, "snapshotEdgeProgressService", mock(SnapshotEdgeProgressService.class));
                TaskDto taskDto = new TaskDto();
                taskDto.setId(taskObjectId);
                taskDto.setName("tm122-delay-reset-task");
                taskDto.setStatus(TaskDto.STATUS_RENEWING);
                taskDto.setDag(new DAG(new io.github.openlg.graphlib.Graph<>()));
                taskDto.setAttrs(new HashMap<>());
                realTaskService.renewNotSendMq(taskDto, admin);

                Document afterReset = mongo.getCollection("Task").find(new Document("_id", taskObjectId)).first();
                assertNotNull(afterReset);
                assertNull(afterReset.get("delayTime"), "renewNotSendMq 重置后 Task.delayTime 应被清除");

                // 3. 即使调用 deleteTaskMeasurement 后再次上报相同 replicateLag = 2500ms，由于 taskDelayTimeMap 未失效，Task.delayTime 仍残留 null
                service.deleteTaskMeasurement(taskId);
                service.addAgentMeasurement(List.of(taskLagSample(taskId, "rec-2", 2500L)));
                Document afterReingest = mongo.getCollection("Task").find(new Document("_id", taskObjectId)).first();
                assertNotNull(afterReingest);

                ItAssertions.expectKnownDefectAssertion(
                        "TAP-14161",
                        "MeasurementServiceV2Impl.taskDelayTimeMap 在任务重置与 deleteTaskMeasurement 时未清理缓存，导致重置后复写相同 replicateLag 时 Task.delayTime 维持 null",
                        "2500",
                        () -> assertEquals(2500L, afterReingest.get("delayTime"),
                                "重置后重新上报相同 replicateLag=2500 时 Task.delayTime 应恢复为 2500"));
            } finally {
                MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
            }
        }
    }

    @Test
    @DisplayName("TM-12.2-L1-03: BulkRequest 混入浮点 replicateLag (100.0) 或非法 taskId 中断整批写入锁定 D-01 (TAP-14161)")
    void shouldLockD01BatchAbortOnFloatReplicateLagOrMalformedTaskId() throws Exception {
        String mongoUri = MongoTestGate.requireMongoUri();
        String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "tm122_l1_03_batch_abort");
        try (MongoClient client = MongoClients.create(mongoUri)) {
            MongoTemplate mongo = new MongoTemplate(client, dbName);
            try {
                TaskService taskService = mock(TaskService.class);
                MeasurementServiceV2Impl service = new MeasurementServiceV2Impl(
                        CompletableFuture.completedFuture(mongo), mock(MetadataInstancesService.class), taskService);
                MeasureController controller = buildController(service, rootUser());

                // 场景 A：合法样本 + 浮点 replicateLag (100.0) 混合批次
                String validTaskId = new ObjectId().toHexString();
                SampleRequest validTableSample = new SampleRequest();
                validTableSample.setTags(Map.of(
                        MetricCons.Tags.F_TYPE, MetricCons.SampleType.TABLE.code(),
                        MetricCons.Tags.F_TASK_ID, validTaskId,
                        MetricCons.Tags.F_TABLE, "valid_tbl"));
                Sample s1 = new Sample();
                s1.setDate(new Date());
                s1.setVs(Map.of(MetricCons.SS.VS.F_SNAPSHOT_ROW_TOTAL, 42L));
                validTableSample.setSample(s1);

                SampleRequest floatLagSample = new SampleRequest();
                floatLagSample.setTags(Map.of(
                        MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code(),
                        MetricCons.Tags.F_TASK_ID, validTaskId,
                        MetricCons.Tags.F_TASK_RECORD_ID, "rec-float"));
                Sample s2 = new Sample();
                s2.setDate(new Date());
                s2.setVs(Map.of(MetricCons.SS.VS.F_REPLICATE_LAG, 100.0D));
                floatLagSample.setSample(s2);

                BulkRequest floatBatch = new BulkRequest();
                floatBatch.setSamples(List.of(validTableSample, floatLagSample));

                ItAssertions.expectKnownDefectException(
                        "TAP-14161",
                        "MeasurementServiceV2Impl.addAgentMeasurement 对浮点 replicateLag(100.0) 调用 Long.parseLong 抛 NumberFormatException 并中断整批 bulkOperations.execute()",
                        NumberFormatException.class,
                        "100.0",
                        () -> controller.pointsV2(floatBatch));

                long persistedAfterFloat = mongo.getCollection(MeasurementEntity.COLLECTION_NAME).countDocuments();
                ItAssertions.expectKnownDefectAssertion(
                        "TAP-14161",
                        "浮点 replicateLag 抛异常在 bulkOperations.execute() 之前，导致同批次合法样本未落库",
                        "expected: <true> but was: <false>",
                        () -> assertTrue(persistedAfterFloat > 0, "同批次合法样本应已落库，当前落库数=" + persistedAfterFloat));

                // 场景 B：合法样本 + 非法 taskId 混合批次
                SampleRequest malformedTaskIdSample = new SampleRequest();
                malformedTaskIdSample.setTags(Map.of(
                        MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code(),
                        MetricCons.Tags.F_TASK_ID, "not-a-valid-object-id",
                        MetricCons.Tags.F_TASK_RECORD_ID, "rec-bad-id"));
                Sample s3 = new Sample();
                s3.setDate(new Date());
                s3.setVs(Map.of(MetricCons.SS.VS.F_REPLICATE_LAG, 200L));
                malformedTaskIdSample.setSample(s3);

                BulkRequest badIdBatch = new BulkRequest();
                badIdBatch.setSamples(List.of(validTableSample, malformedTaskIdSample));

                ItAssertions.expectKnownDefectException(
                        "TAP-14161",
                        "MeasurementServiceV2Impl.addAgentMeasurement 对非法 taskId 调用 new ObjectId() 抛 IllegalArgumentException 并中断整批落库",
                        IllegalArgumentException.class,
                        "hexString has 24 characters",
                        () -> controller.pointsV2(badIdBatch));

                long persistedAfterBadId = mongo.getCollection(MeasurementEntity.COLLECTION_NAME).countDocuments();
                ItAssertions.expectKnownDefectAssertion(
                        "TAP-14161",
                        "非法 taskId 抛异常导致同批次合法样本整批中止丢失",
                        "expected: <true> but was: <false>",
                        () -> assertTrue(persistedAfterBadId > 0, "同批次合法样本应已落库，当前落库数=" + persistedAfterBadId));
            } finally {
                MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
            }
        }
    }

    private static SampleRequest taskLagSample(String taskId, String taskRecordId, long replicateLag) {
        Sample sample = new Sample();
        sample.setDate(new Date());
        Map<String, Number> vs = new LinkedHashMap<>();
        vs.put(MetricCons.SS.VS.F_REPLICATE_LAG, replicateLag);
        vs.put(MetricCons.SS.VS.F_OUTPUT_QPS, 10D);
        sample.setVs(vs);

        SampleRequest req = new SampleRequest();
        req.setTags(Map.of(
                MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code(),
                MetricCons.Tags.F_TASK_ID, taskId,
                MetricCons.Tags.F_TASK_RECORD_ID, taskRecordId));
        req.setSample(sample);
        return req;
    }

    private static MeasureController buildController(MeasurementServiceV2Impl service, UserDetail user) {
        MeasureController controller = new MeasureController() {
            @Override
            public UserDetail getLoginUser() {
                return user;
            }
        };
        controller.setMeasurementServiceV2(service);
        return controller;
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
}
