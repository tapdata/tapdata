package com.tapdata.tm.monitor;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.commons.metrics.MetricCons;
import com.tapdata.tm.config.security.SimpleGrantedAuthority;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.monitor.constant.Granularity;
import com.tapdata.tm.monitor.controller.MeasureController;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import com.tapdata.tm.monitor.entity.TDigestEntity;
import com.tapdata.tm.monitor.param.MeasurementQueryParam;
import com.tapdata.tm.monitor.schduler.AggregationScheduleV2;
import com.tapdata.tm.monitor.service.MeasureLockService;
import com.tapdata.tm.monitor.service.MeasurementServiceV2Impl;
import com.tapdata.tm.task.service.TaskService;
import com.tdunning.math.stats.MergingDigest;
import com.tdunning.math.stats.TDigest;
import io.tapdata.common.sample.request.Sample;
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
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * TM-12.2 L1 MongoDB 集成测试：P95/P99 分位计算（D-02 / TAP-14162）、超 30 天月粒度回退（D-03 / TAP-14163）与定时归档聚合。
 */
@Timeout(60)
@Tag("tm-l1")
@RequiresMongo
@DisplayName("TM-12.2 L1 分位延迟窗、月粒度回退与定时归档聚合实测")
class MeasurementQuantileAndWindowMongoIT {

    @Test
    @DisplayName("TM-12.2-L1-04: 稀疏 10 分钟 minute 样本经 query/v2 continuous 查询因 HashMap 乱序破坏分位窗锁定 D-02 (TAP-14162)")
    void shouldLockD02UnsortedHashMapQuantileSeriesCorruption() throws Exception {
        String mongoUri = MongoTestGate.requireMongoUri();
        String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "tm122_l1_04_hashmap_order");
        try (MongoClient client = MongoClients.create(mongoUri)) {
            MongoTemplate mongo = new MongoTemplate(client, dbName);
            try {
                MeasurementServiceV2Impl service = new MeasurementServiceV2Impl(
                        CompletableFuture.completedFuture(mongo), mock(MetadataInstancesService.class), mock(TaskService.class));
                ReflectionTestUtils.setField(service, "cpuMemoryService", mock(com.tapdata.tm.task.res.CpuMemoryService.class));
                MeasureController controller = buildController(service, rootUser());

                String taskId = new ObjectId().toHexString();
                String taskRecordId = new ObjectId().toHexString();
                Map<String, String> tags = Map.of(
                        MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code(),
                        MetricCons.Tags.F_TASK_ID, taskId,
                        MetricCons.Tags.F_TASK_RECORD_ID, taskRecordId);

                // 构造 12 分钟窗口（timeline interval=5s -> 144 个点），在稀疏时间点写入递增 replicateLag。
                // 使用时间索引 16(t=80s), 1(t=5s), 80(t=400s), 130(t=650s)：
                // HashMap(默认桶数16) 中 key=16(bucket 0) 排在 key=1(bucket 1) 之前，导致 continuousSamples.get(0) 错取 t=80s 而非 t=5s，
                // 进而使 P95 起算阈值从 t=305s 错移至 t=380s，且 key=16 先于 key=1 喂入 TDigest。
                long nowAligned = (System.currentTimeMillis() / 60_000L) * 60_000L;
                long startAt = nowAligned - 12 * 60_000L;
                long endAt = nowAligned;

                // timeline 是按 startAt..endAt 每 5s 递增排列：index i 对应 startAt + (i+1)*5000
                // 为了精确命中 index=1, 16, 65(325s, >305s 但 <380s), 130(650s)
                int[] targetIndices = {1, 16, 65, 130};
                long[] lagValues = {10L, 20L, 30L, 40L};
                Map<Long, List<Sample>> byMinute = new LinkedHashMap<>();
                for (int idx = 0; idx < targetIndices.length; idx++) {
                    long sampleTs = startAt + (targetIndices[idx] + 1L) * 5_000L;
                    long minuteBucket = sampleTs - (sampleTs % 60_000L);
                    Sample s = new Sample();
                    s.setDate(new Date(sampleTs));
                    Map<String, Number> vs = new HashMap<>();
                    vs.put(MetricCons.SS.VS.F_REPLICATE_LAG, lagValues[idx]);
                    s.setVs(vs);
                    byMinute.computeIfAbsent(minuteBucket, k -> new ArrayList<>()).add(s);
                }

                for (Map.Entry<Long, List<Sample>> entry : byMinute.entrySet()) {
                    MeasurementEntity entity = new MeasurementEntity();
                    entity.setGranularity(Granularity.GRANULARITY_MINUTE);
                    entity.setDate(new Date(entry.getKey()));
                    entity.setTags(tags);
                    entity.setSamples(entry.getValue());
                    mongo.insert(entity, MeasurementEntity.COLLECTION_NAME);
                }

                MeasurementQueryParam.MeasurementQuerySample querySample = new MeasurementQueryParam.MeasurementQuerySample();
                querySample.setTags(tags);
                querySample.setFields(List.of(MetricCons.SS.VS.F_REPLICATE_LAG));
                querySample.setType(MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_CONTINUOUS);

                MeasurementQueryParam queryParam = new MeasurementQueryParam();
                queryParam.setStartAt(startAt);
                queryParam.setEndAt(endAt);
                queryParam.setSamples(Map.of("continuousLag", querySample));

                ResponseMessage<Object> resp = controller.queryV2(queryParam, false);
                assertEquals("ok", resp.getCode());
                @SuppressWarnings("unchecked")
                Map<String, Object> data = (Map<String, Object>) resp.getData();
                @SuppressWarnings("unchecked")
                Map<String, List<Map<String, Object>>> samplesMap = (Map<String, List<Map<String, Object>>>) data.get("samples");
                List<Map<String, Object>> series = samplesMap.get("continuousLag");
                assertNotNull(series);
                assertEquals(1, series.size());
                Number[] p95Array = (Number[]) series.get(0).get(MetricCons.SS.VS.F_95TH_REPLICATE_LAG);
                assertNotNull(p95Array, "12 分钟窗口应产出 95thReplicateLag 序列");

                // 正确按时间排序时：首点为 index=1 (t=start+10s)，+5min 为 start+310s，
                // 因此 index=65 (t=start+330s) 已经超过 start+310s，必须有非空 P95 值。
                // 由于 HashMap 桶序把 index=16 (t=start+85s) 排在首位，start95 被误算为 start+385s，导致 index=65 的 P95 丢失为 null。
                Number p95AtIndex65 = p95Array[65];
                ItAssertions.expectKnownDefectAssertion(
                        "TAP-14162",
                        "MeasurementServiceV2Impl.formatContinuousSamples 使用无序 HashMap.values() 传入 Granularity.quantileCalculation，导致 P95 窗口起算基准错位、index=65 缺失 P95",
                        "expected: not <null>",
                        () -> assertNotNull(p95AtIndex65,
                                "首点 index=1 (+5min=index=61) 后，index=65 应已产出非空 95thReplicateLag"));
            } finally {
                MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
            }
        }
    }

    @Test
    @DisplayName("TM-12.2-L1-05: Granularity.quantileCalculation 重复 digest 时间戳冲突、缺失 hour digest NPE 及无 replicateLag 写入 NaN 锁定 D-02 (TAP-14162)")
    void shouldLockD02QuantileCalculationDuplicateDigestMissingDigestAndNaN() {
        long baseTs = 1_739_000_000_000L;

        // 1) 重复 TDigestEntity 时间戳 -> Collectors.toMap 无合并函数抛 IllegalStateException
        Sample hourSample = new Sample();
        hourSample.setDate(new Date(baseTs));
        hourSample.setVs(new HashMap<>(Map.of(MetricCons.SS.VS.F_REPLICATE_LAG, 50L)));
        TDigestEntity dup1 = new TDigestEntity();
        dup1.setDate(new Date(baseTs));
        dup1.setDigest(Map.of());
        TDigestEntity dup2 = new TDigestEntity();
        dup2.setDate(new Date(baseTs));
        dup2.setDigest(Map.of());

        ItAssertions.expectKnownDefectException(
                "TAP-14162",
                "Granularity.quantileCalculation 使用 Collectors.toMap 无合并函数，重复 TDigestEntity 时间戳抛出 IllegalStateException",
                IllegalStateException.class,
                "Duplicate key",
                () -> Granularity.quantileCalculation(Granularity.GRANULARITY_HOUR, List.of(hourSample), List.of(dup1, dup2)));

        // 2) 非 minute 粒度下某时间点缺失对应 TDigestEntity -> digestEntity.getDigest() 抛 NullPointerException
        Sample s1 = new Sample();
        s1.setDate(new Date(baseTs));
        s1.setVs(new HashMap<>(Map.of(MetricCons.SS.VS.F_REPLICATE_LAG, 50L)));
        Sample s2 = new Sample();
        s2.setDate(new Date(baseTs + 3_600_000L));
        s2.setVs(new HashMap<>(Map.of(MetricCons.SS.VS.F_REPLICATE_LAG, 80L)));
        TDigestEntity onlyFirstDigest = new TDigestEntity();
        onlyFirstDigest.setDate(new Date(baseTs));
        onlyFirstDigest.setDigest(Map.of());

        ItAssertions.expectKnownDefectException(
                "TAP-14162",
                "Granularity.quantileCalculation 在 hour 粒度缺失样本对应 TDigestEntity 时未判空抛出 NullPointerException",
                NullPointerException.class,
                null,
                () -> Granularity.quantileCalculation(Granularity.GRANULARITY_HOUR, List.of(s1, s2), List.of(onlyFirstDigest)));

        // 3) 仅含 QPS 不含 replicateLag 的 12 分钟样本 -> 空 TDigest.quantile() 写入 Double.NaN
        List<Sample> qpsOnlySamples = new ArrayList<>();
        for (int i = 0; i <= 12; i++) {
            Sample qpsSample = new Sample();
            qpsSample.setDate(new Date(baseTs + i * 60_000L));
            Map<String, Number> vs = new HashMap<>();
            vs.put(MetricCons.SS.VS.F_OUTPUT_QPS, 100D + i);
            qpsSample.setVs(vs);
            qpsOnlySamples.add(qpsSample);
        }
        Granularity.quantileCalculation(Granularity.GRANULARITY_MINUTE, qpsOnlySamples, Collections.emptyList());

        Map<String, Number> lastVs = qpsOnlySamples.get(qpsOnlySamples.size() - 1).getVs();
        Number p95Val = lastVs.get(MetricCons.SS.VS.F_95TH_REPLICATE_LAG);
        Number p99Val = lastVs.get(MetricCons.SS.VS.F_99TH_REPLICATE_LAG);
        assertNotNull(p95Val);
        assertNotNull(p99Val);

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14162",
                "Granularity.quantileCalculation 在样本不含 replicateLag 时向 95thReplicateLag/99thReplicateLag 写入 Double.NaN",
                "expected: <false> but was: <true>",
                () -> assertFalse(Double.isNaN(p95Val.doubleValue()) || Double.isNaN(p99Val.doubleValue()),
                        "无 replicateLag 样本不应产出 NaN 分位值: p95=" + p95Val + ", p99=" + p99Val));
    }

    @Test
    @DisplayName("TM-12.2-L1-06: 查询超 30 天 continuous 窗口 (GRANULARITY_MONTH) 锁定 D-03 (TAP-14163) 月粒度自引用缺陷")
    void shouldLockD03MonthGranularityPreviousLevelSelfReference() throws Exception {
        String mongoUri = MongoTestGate.requireMongoUri();
        String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "tm122_l1_06_month_window");
        try (MongoClient client = MongoClients.create(mongoUri)) {
            MongoTemplate mongo = new MongoTemplate(client, dbName);
            try {
                MeasurementServiceV2Impl service = new MeasurementServiceV2Impl(
                        CompletableFuture.completedFuture(mongo), mock(MetadataInstancesService.class), mock(TaskService.class));
                ReflectionTestUtils.setField(service, "cpuMemoryService", mock(com.tapdata.tm.task.res.CpuMemoryService.class));

                // 1) 直接验证 Granularity.getPreviousLevelGranularity("month") 返回 "month" 而非 "day"
                String prev = Granularity.getPreviousLevelGranularity(Granularity.GRANULARITY_MONTH);
                ItAssertions.expectKnownDefectAssertion(
                        "TAP-14163",
                        "Granularity.getPreviousLevelGranularity(GRANULARITY_MONTH) 错误自引用返回 month 而非 day",
                        "expected: <day> but was: <month>",
                        () -> assertEquals(Granularity.GRANULARITY_DAY, prev));

                // 2) 真实 MongoDB 查询 >30 天 continuous 窗口：仅写入当日 day 桶（尚无 month 归档），
                // 正常应回退 previousGranularity=day 补齐当日最新点；因 D-03 回退查了 month，返回空序列。
                String taskId = new ObjectId().toHexString();
                Map<String, String> tags = Map.of(
                        MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code(),
                        MetricCons.Tags.F_TASK_ID, taskId);

                long dayMillis = 24L * 3_600_000L;
                long todayBucket = (System.currentTimeMillis() / dayMillis) * dayMillis;
                Sample daySample = new Sample();
                daySample.setDate(new Date(todayBucket + 3_600_000L));
                daySample.setVs(Map.of(MetricCons.SS.VS.F_OUTPUT_QPS, 88D));

                MeasurementEntity dayEntity = new MeasurementEntity();
                dayEntity.setGranularity(Granularity.GRANULARITY_DAY);
                dayEntity.setDate(new Date(todayBucket));
                dayEntity.setTags(tags);
                dayEntity.setSamples(List.of(daySample));
                mongo.insert(dayEntity, MeasurementEntity.COLLECTION_NAME);

                MeasurementQueryParam.MeasurementQuerySample querySample = new MeasurementQueryParam.MeasurementQuerySample();
                querySample.setTags(tags);
                querySample.setFields(new ArrayList<>(List.of(MetricCons.SS.VS.F_OUTPUT_QPS)));
                querySample.setType(MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_CONTINUOUS);

                MeasurementQueryParam param = new MeasurementQueryParam();
                param.setStartAt(todayBucket - 35L * dayMillis);
                param.setEndAt(todayBucket + dayMillis);
                param.setSamples(Map.of("monthSeries", querySample));

                @SuppressWarnings("unchecked")
                Map<String, Object> result = (Map<String, Object>) service.getSamples(param);
                @SuppressWarnings("unchecked")
                Map<String, List<Map<String, Object>>> samplesMap = (Map<String, List<Map<String, Object>>>) result.get("samples");
                List<Map<String, Object>> monthSeries = samplesMap.get("monthSeries");

                ItAssertions.expectKnownDefectAssertion(
                        "TAP-14163",
                        "超 30 天 continuous 查询在补齐当前桶时因 getPreviousLevelGranularity(month)==month 未能回退读取当日 day 桶数据",
                        "expected: <false> but was: <true>",
                        () -> assertFalse(monthSeries.isEmpty(),
                                "当存在当日 day 桶数据时，>30 天 continuous 查询应回退 day 桶补齐最新点"));
            } finally {
                MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
            }
        }
    }

    @Test
    @DisplayName("TM-12.2-L1-13: AggregationScheduleV2 执行 minute -> hour -> day 归档聚合验证 Decimal128 求和、TDigest 合并与流式游标")
    void shouldRollupMinuteToHourAndDayViaAggregationScheduleV2WithDecimal128AndTDigest() throws Exception {
        String mongoUri = MongoTestGate.requireMongoUri();
        String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "tm122_l1_13_rollup");
        try (MongoClient client = MongoClients.create(mongoUri)) {
            MongoTemplate mongo = new MongoTemplate(client, dbName);
            try {
                MeasurementServiceV2Impl service = new MeasurementServiceV2Impl(
                        CompletableFuture.completedFuture(mongo), mock(MetadataInstancesService.class), mock(TaskService.class));
                MeasureLockService lockService = new MeasureLockService();
                ReflectionTestUtils.setField(lockService, "mongoOperations", mongo);

                AggregationScheduleV2 schedule = new AggregationScheduleV2();
                ReflectionTestUtils.setField(schedule, "measureLockService", lockService);
                ReflectionTestUtils.setField(schedule, "measurementServiceV2", service);

                String taskId = new ObjectId().toHexString();
                String taskRecordId = new ObjectId().toHexString();
                Map<String, String> tags = Map.of(
                        MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code(),
                        MetricCons.Tags.F_TASK_ID, taskId,
                        MetricCons.Tags.F_TASK_RECORD_ID, taskRecordId);

                // 固定一个整点时间窗口：dayStart = 2026-06-15T00:00:00Z, hourStart = 00:00:00Z
                long dayStart = 1_781_481_600_000L;
                long hourStart = dayStart;
                BigInteger baseBig = BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.valueOf(1_000L));

                // 写入 2 个 minute 桶，每个桶携带超大 Decimal128 计数与 replicateLag
                for (int m = 0; m < 2; m++) {
                    long minuteTs = hourStart + m * 60_000L;
                    Document vsDoc = new Document()
                            .append(MetricCons.SS.VS.F_SNAPSHOT_ROW_TOTAL, new Decimal128(new BigDecimal(baseBig.add(BigInteger.valueOf(m * 100L)))))
                            .append(MetricCons.SS.VS.F_REPLICATE_LAG, 100L + m * 50L)
                            .append(MetricCons.SS.VS.F_OUTPUT_QPS, 20D + m * 10D);
                    Document sampleDoc = new Document()
                            .append(Sample.FIELD_DATE, new Date(minuteTs + 1_000L))
                            .append(Sample.FIELD_VALUES, vsDoc);
                    Document minuteDoc = new Document()
                            .append(MetricCons.F_GRANULARITY, Granularity.GRANULARITY_MINUTE)
                            .append(MetricCons.F_DATE, new Date(minuteTs))
                            .append(MetricCons.F_TAGS, new Document(tags))
                            .append(MetricCons.F_SAMPLES, List.of(sampleDoc));
                    mongo.getCollection(MeasurementEntity.COLLECTION_NAME).insertOne(minuteDoc);
                }

                // 1) 通过 AggregationScheduleV2 从 minute 归档到 hour（触发 00:00 ~ 00:01 与 00:01 ~ 00:02 窗口）
                ReflectionTestUtils.invokeMethod(schedule, "aggregateWithLockAcquire",
                        Granularity.GRANULARITY_MINUTE, hourStart + 60_000L);
                ReflectionTestUtils.invokeMethod(schedule, "aggregateWithLockAcquire",
                        Granularity.GRANULARITY_MINUTE, hourStart + 120_000L);

                MeasurementEntity hourEntity = mongo.findOne(Query.query(Criteria.where(MetricCons.F_GRANULARITY)
                                .is(Granularity.GRANULARITY_HOUR)
                                .and(MetricCons.F_DATE).is(new Date(hourStart))
                                .and(MetricCons.Tags.path(MetricCons.Tags.F_TASK_ID)).is(taskId)),
                        MeasurementEntity.class, MeasurementEntity.COLLECTION_NAME);
                assertNotNull(hourEntity, "AggregationScheduleV2 应从 minute 归档生成 hour 桶");
                assertEquals(2, hourEntity.getSamples().size(), "hour 桶应包含 2 个归档分钟点");
                assertNotNull(hourEntity.getDigest(), "hour 桶应包含合并后的 TDigest 列表");
                assertFalse(hourEntity.getDigest().isEmpty(), "hour 桶 TDigest 不应为空");

                // 校验 Decimal128 精度在 minute -> hour 聚合后无溢出丢失
                Number hourRowTotal0 = hourEntity.getSamples().get(0).getVs().get(MetricCons.SS.VS.F_SNAPSHOT_ROW_TOTAL);
                assertNotNull(hourRowTotal0);
                assertTrue(new BigDecimal(hourRowTotal0.toString()).compareTo(new BigDecimal(Long.MAX_VALUE)) > 0,
                        "hour 归档应保留超 Long.MAX_VALUE 的 Decimal128 数值精度");

                // 校验 TDigest 二进制可反序列化且分位值合理
                byte[] p95Bytes = hourEntity.getDigest().get(0).getDigest().get(MetricCons.SS.VS.F_95TH_REPLICATE_LAG);
                assertNotNull(p95Bytes, "hour 桶 TDigest 应包含 95thReplicateLag 字节流");
                TDigest decodedHourDigest = MergingDigest.fromBytes(ByteBuffer.wrap(p95Bytes));
                assertTrue(decodedHourDigest.quantile(0.95) >= 100D, "反序列化后的 hour TDigest P95 应 >= 100");

                // 2) 通过 AggregationScheduleV2 从 hour 归档到 day
                ReflectionTestUtils.invokeMethod(schedule, "aggregateWithLockAcquire",
                        Granularity.GRANULARITY_HOUR, hourStart + 3_600_000L);

                MeasurementEntity dayEntity = mongo.findOne(Query.query(Criteria.where(MetricCons.F_GRANULARITY)
                                .is(Granularity.GRANULARITY_DAY)
                                .and(MetricCons.F_DATE).is(new Date(dayStart))
                                .and(MetricCons.Tags.path(MetricCons.Tags.F_TASK_ID)).is(taskId)),
                        MeasurementEntity.class, MeasurementEntity.COLLECTION_NAME);
                assertNotNull(dayEntity, "AggregationScheduleV2 应从 hour 归档生成 day 桶");
                assertFalse(dayEntity.getSamples().isEmpty(), "day 桶应包含归档样本");
                assertNotNull(dayEntity.getDigest(), "day 桶应合并保留 TDigest");
                assertFalse(dayEntity.getDigest().isEmpty(), "day 桶 TDigest 列表不应为空");
            } finally {
                MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
            }
        }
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
