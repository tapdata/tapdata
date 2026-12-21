package com.tapdata.tm.monitor.service;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.commons.metrics.MetricCons;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.monitor.constant.Granularity;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import com.tapdata.tm.monitor.vo.TaskMetricsTrendVo;
import com.tapdata.tm.task.service.TaskService;
import io.tapdata.common.sample.request.Sample;
import org.bson.Document;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;

import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.mock;

/**
 * 真实隔离 MongoDB 下监控流式跨微批（>500 条）普通聚合与归属任务小时汇总集成验证（L1）。
 */
@Timeout(60)
class MeasurementAggregationStreamingMongoIT {

    @Test
    @DisplayName("L1：真实 MongoDB 下 >500 条普通与归属任务分钟指标流式聚合跨批正确、同槽去重且重放幂等")
    void streamsOver500StandardAndAttributedMinuteDocumentsIntoHourlyRollupsOnRealMongo() throws Exception {
        String mongoUri = System.getenv("TAPDATA_TEST_MONGO_URI");
        Assumptions.assumeTrue(mongoUri != null && !mongoUri.isBlank(),
                "TAPDATA_TEST_MONGO_URI must point to an isolated Mongo database for this integration test");
        Assumptions.assumeTrue("true".equalsIgnoreCase(System.getenv("TAPDATA_TEST_MONGO_ALLOW_TEMP_DATABASE")),
                "TAPDATA_TEST_MONGO_ALLOW_TEMP_DATABASE=true is required because the test creates and drops a random database");

        MongoClient client = MongoClients.create(mongoUri);
        String databaseName = "tap13499_streaming_agg_" + UUID.randomUUID().toString().replace("-", "");
        MongoTemplate mongoTemplate = new MongoTemplate(new SimpleMongoClientDatabaseFactory(client, databaseName));
        Throwable failure = null;
        try {
            MeasurementServiceV2Impl service = new MeasurementServiceV2Impl(
                    CompletableFuture.completedFuture(mongoTemplate),
                    mock(MetadataInstancesService.class),
                    mock(TaskService.class));

            long hourStart = 1_700_002_800_000L; // 对齐整点
            long minute0 = hourStart;
            long minute1 = hourStart + 60_000L;
            String physicalNodeId = "engine-streaming-it";

            int totalPerGroup = 605; // 超过单微批 500 阈值
            List<Document> seedDocs = new ArrayList<>(totalPerGroup * 3 + 2);
            for (int i = 0; i < totalPerGroup; i++) {
                // 普通节点指标：两分钟窗口（i=0 在 minute0 插入两条重复 tag 验证去重）
                Map<String, String> nodeTags = new LinkedHashMap<>();
                nodeTags.put(MetricCons.Tags.F_TYPE, MetricCons.SampleType.NODE.code());
                nodeTags.put(MetricCons.Tags.F_TASK_ID, "std-task-" + i);
                nodeTags.put(MetricCons.Tags.F_NODE_ID, "node-" + i);
                seedDocs.add(rawMinuteDocument(nodeTags, minute0, 100D + i));
                if (i == 0) {
                    seedDocs.add(rawMinuteDocument(nodeTags, minute0 + 25_000L, 9999D));
                }
                seedDocs.add(rawMinuteDocument(nodeTags, minute1, 200D + i));

                // 归属任务指标：两分钟窗口（跨 500 微批 flush 后同任务第 2 分钟再次合并）
                Map<String, String> taskTags = new LinkedHashMap<>();
                taskTags.put(MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code());
                taskTags.put(MetricCons.Tags.F_TASK_ID, "attr-task-" + i);
                taskTags.put("physicalNodeId", physicalNodeId);
                seedDocs.add(rawAttributedMinuteDocument(taskTags, minute0, 10D + i, 20D + i));
                seedDocs.add(rawAttributedMinuteDocument(taskTags, minute1, 30D + i, 60D + i));
            }
            mongoTemplate.getCollection(MeasurementEntity.COLLECTION_NAME).insertMany(seedDocs);

            service.aggregateMeasurementByGranularity(Map.of(), hourStart, hourStart + 120_000L,
                    Granularity.GRANULARITY_MINUTE);

            // 1. 验证 605 条普通节点小时聚合文档全部落库
            long standardHourCount = mongoTemplate.count(Query.query(
                    Criteria.where(MetricCons.F_GRANULARITY).is(Granularity.GRANULARITY_HOUR)
                            .and(MetricCons.F_DATE).is(new Date(hourStart))
                            .and(MetricCons.Tags.path(MetricCons.Tags.F_TYPE)).is(MetricCons.SampleType.NODE.code())),
                    MeasurementEntity.class, MeasurementEntity.COLLECTION_NAME);
            assertEquals(totalPerGroup, standardHourCount);

            // 验证 i=0 同槽重复文档已被去重（仅有 minute0 与 minute1 共 2 条样本）
            MeasurementEntity node0Hour = mongoTemplate.findOne(Query.query(
                    Criteria.where(MetricCons.F_GRANULARITY).is(Granularity.GRANULARITY_HOUR)
                            .and(MetricCons.F_DATE).is(new Date(hourStart))
                            .and(MetricCons.Tags.path(MetricCons.Tags.F_TASK_ID)).is("std-task-0")),
                    MeasurementEntity.class, MeasurementEntity.COLLECTION_NAME);
            assertNotNull(node0Hour);
            assertEquals(2, node0Hour.getSamples().size());
            assertEquals(new Date(minute0), node0Hour.getFirst());
            assertEquals(new Date(minute1), node0Hour.getLast());

            // 2. 验证 605 条归属任务小时文档全部落库且跨微批合并了两分钟摘要
            long attributedHourCount = mongoTemplate.count(Query.query(
                    Criteria.where(MetricCons.F_GRANULARITY).is(Granularity.GRANULARITY_HOUR)
                            .and(MetricCons.F_DATE).is(new Date(hourStart))
                            .and(MetricCons.Tags.path(MetricCons.Tags.F_TYPE)).is(MetricCons.SampleType.TASK.code())),
                    MeasurementEntity.class, MeasurementEntity.COLLECTION_NAME);
            assertEquals(totalPerGroup, attributedHourCount);

            MeasurementEntity attrFirst = mongoTemplate.findOne(Query.query(
                    Criteria.where(MetricCons.F_GRANULARITY).is(Granularity.GRANULARITY_HOUR)
                            .and(MetricCons.F_DATE).is(new Date(hourStart))
                            .and(MetricCons.Tags.path(MetricCons.Tags.F_TASK_ID)).is("attr-task-0")),
                    MeasurementEntity.class, MeasurementEntity.COLLECTION_NAME);
            assertNotNull(attrFirst);
            assertEquals(2, attrFirst.getDashboardMinuteSummaries().size());
            assertEquals(new Date(minute0), attrFirst.getFirst());
            assertEquals(new Date(minute1), attrFirst.getLast());

            MeasurementEntity attrLast = mongoTemplate.findOne(Query.query(
                    Criteria.where(MetricCons.F_GRANULARITY).is(Granularity.GRANULARITY_HOUR)
                            .and(MetricCons.F_DATE).is(new Date(hourStart))
                            .and(MetricCons.Tags.path(MetricCons.Tags.F_TASK_ID)).is("attr-task-604")),
                    MeasurementEntity.class, MeasurementEntity.COLLECTION_NAME);
            assertNotNull(attrLast);
            assertEquals(2, attrLast.getDashboardMinuteSummaries().size());

            TaskMetricsTrendVo trend = service.aggregateTaskMetricsByTaskIdsV2(
                    List.of("attr-task-0"), hourStart, hourStart + 2L * 3_600_000L, physicalNodeId);
            assertEquals(20D, trend.getOutputQps().get(0), 0.0001D);
            assertEquals(40D, trend.getOutputSizeQps().get(0), 0.0001D);

            // 3. 重放同一时间窗验证归属小时文档幂等不重复累加
            service.aggregateMeasurementByGranularity(Map.of(), hourStart, hourStart + 120_000L,
                    Granularity.GRANULARITY_MINUTE);
            MeasurementEntity attrReplayed = mongoTemplate.findOne(Query.query(
                    Criteria.where(MetricCons.F_GRANULARITY).is(Granularity.GRANULARITY_HOUR)
                            .and(MetricCons.F_DATE).is(new Date(hourStart))
                            .and(MetricCons.Tags.path(MetricCons.Tags.F_TASK_ID)).is("attr-task-0")),
                    MeasurementEntity.class, MeasurementEntity.COLLECTION_NAME);
            assertNotNull(attrReplayed);
            assertEquals(2, attrReplayed.getDashboardMinuteSummaries().size());
        } catch (Exception | Error e) {
            failure = e;
            throw e;
        } finally {
            try {
                mongoTemplate.getDb().drop();
            } catch (RuntimeException | Error cleanupError) {
                if (failure == null) {
                    failure = cleanupError;
                } else {
                    failure.addSuppressed(cleanupError);
                }
            }
            try {
                client.close();
            } catch (RuntimeException | Error cleanupError) {
                if (failure == null) {
                    failure = cleanupError;
                } else {
                    failure.addSuppressed(cleanupError);
                }
            }
            if (failure instanceof Exception ex) {
                throw ex;
            }
            if (failure instanceof Error err) {
                throw err;
            }
        }
    }

    private static Document rawMinuteDocument(Map<String, String> tags, long dateMillis, double qps) {
        Document sampleDoc = new Document(Sample.FIELD_DATE, new Date(dateMillis))
                .append(Sample.FIELD_VALUES, new Document(MetricCons.SS.VS.F_INPUT_QPS, qps)
                        .append(MetricCons.SS.VS.F_OUTPUT_QPS, qps));
        return new Document(MetricCons.F_GRANULARITY, Granularity.GRANULARITY_MINUTE)
                .append(MetricCons.F_DATE, new Date(dateMillis))
                .append(MetricCons.F_TAGS, new Document(tags))
                .append(MetricCons.F_SAMPLES, List.of(sampleDoc))
                .append(MetricCons.F_DIGEST, List.of());
    }

    private static Document rawAttributedMinuteDocument(Map<String, String> tags, long dateMillis,
                                                        double outputQps, double outputSizeQps) {
        Document sampleDoc = new Document(Sample.FIELD_DATE, new Date(dateMillis))
                .append(Sample.FIELD_VALUES, new Document(MetricCons.SS.VS.F_OUTPUT_QPS, outputQps)
                        .append(MetricCons.SS.VS.F_OUTPUT_SIZE_QPS, outputSizeQps));
        return new Document(MetricCons.F_GRANULARITY, Granularity.GRANULARITY_MINUTE)
                .append(MetricCons.F_DATE, new Date(dateMillis))
                .append(MetricCons.F_TAGS, new Document(tags))
                .append(MetricCons.F_SAMPLES, List.of(sampleDoc))
                .append(MetricCons.F_DIGEST, List.of())
                .append(MeasurementEntity.FIELD_DASHBOARD_OUTPUT_QPS_SUM, outputQps)
                .append(MeasurementEntity.FIELD_DASHBOARD_OUTPUT_QPS_COUNT, 1L)
                .append(MeasurementEntity.FIELD_DASHBOARD_OUTPUT_SIZE_QPS_SUM, outputSizeQps)
                .append(MeasurementEntity.FIELD_DASHBOARD_OUTPUT_SIZE_QPS_COUNT, 1L);
    }
}
