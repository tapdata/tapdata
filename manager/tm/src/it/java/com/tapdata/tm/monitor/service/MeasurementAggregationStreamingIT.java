package com.tapdata.tm.monitor.service;

import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.WriteModel;
import com.tapdata.tm.commons.metrics.MetricCons;
import com.tapdata.tm.config.ScheduleConfig;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.monitor.constant.Granularity;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import com.tapdata.tm.monitor.schduler.AggregationScheduleV2;
import com.tapdata.tm.task.service.TaskService;
import io.tapdata.common.sample.request.Sample;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.ArgumentCaptor;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.mongodb.core.BulkOperations;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 监控流式微批聚合与 Spring {@code @Async(aggregationExecutor)} 有界防重入调度集成验证（无外置依赖，CI 与本地必执行）。
 */
@Timeout(30)
class MeasurementAggregationStreamingIT {

    @Test
    @DisplayName("L2：超过 500 条普通与归属任务分钟指标流式分批聚合、同槽去重、游标关闭")
    void streamsAndFlushesOver500StandardAndAttributedRollupsWithDeduplication() throws Exception {
        MongoTemplate mongoOperations = mock(MongoTemplate.class);
        BulkOperations bulkOperations = mock(BulkOperations.class);
        @SuppressWarnings("unchecked")
        MongoCollection<Document> collection = mock(MongoCollection.class);
        @SuppressWarnings("unchecked")
        FindIterable<Document> found = mock(FindIterable.class);
        @SuppressWarnings("unchecked")
        MongoCursor<Document> emptyCursor = mock(MongoCursor.class);

        when(mongoOperations.bulkOps(eq(BulkOperations.BulkMode.UNORDERED), eq(MeasurementEntity.class),
                eq(MeasurementEntity.COLLECTION_NAME))).thenReturn(bulkOperations);
        when(mongoOperations.getCollection(MeasurementEntity.COLLECTION_NAME)).thenReturn(collection);
        when(collection.find(any(Bson.class))).thenReturn(found);
        when(found.projection(any(Bson.class))).thenReturn(found);
        when(found.sort(any(Bson.class))).thenReturn(found);
        when(found.iterator()).thenReturn(emptyCursor);

        List<MeasurementEntity> streamEntities = new ArrayList<>(1820);
        // 605 条普通节点指标（slot 0）+ 第 0 条同槽重复副本（应被去重跳过）
        for (int i = 0; i < 605; i++) {
            Map<String, String> tags = new LinkedHashMap<>();
            tags.put(MetricCons.Tags.F_TYPE, MetricCons.SampleType.NODE.code());
            tags.put(MetricCons.Tags.F_TASK_ID, "std-task-" + i);
            tags.put(MetricCons.Tags.F_NODE_ID, "node-" + i);
            streamEntities.add(minuteEntity(tags, 0L, 100D + i));
            if (i == 0) {
                streamEntities.add(minuteEntity(tags, 30_000L, 9999D));
            }
        }
        // 605 条归属任务指标（slot 1）
        for (int i = 0; i < 605; i++) {
            Map<String, String> tags = new LinkedHashMap<>();
            tags.put(MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code());
            tags.put(MetricCons.Tags.F_TASK_ID, "attr-task-" + i);
            tags.put("physicalNodeId", "engine-node-1");
            streamEntities.add(minuteEntity(tags, 60_000L, 50D + i));
        }

        AtomicBoolean cursorClosed = new AtomicBoolean(false);
        when(mongoOperations.stream(any(Query.class), eq(MeasurementEntity.class), eq(MeasurementEntity.COLLECTION_NAME)))
                .thenAnswer(invocation -> streamEntities.stream().onClose(() -> cursorClosed.set(true)));

        MeasurementServiceV2Impl service = new MeasurementServiceV2Impl(
                CompletableFuture.completedFuture(mongoOperations),
                mock(MetadataInstancesService.class),
                mock(TaskService.class));

        service.aggregateMeasurementByGranularity(new HashMap<>(), 0L, 120_000L, Granularity.GRANULARITY_MINUTE);

        assertTrue(cursorClosed.get(), "流式游标必须在方法退出前自动关闭");
        ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
        verify(mongoOperations, times(1)).stream(queryCaptor.capture(), eq(MeasurementEntity.class), eq(MeasurementEntity.COLLECTION_NAME));
        assertEquals(MeasurementServiceV2Impl.AGGREGATION_STREAM_BATCH_SIZE, queryCaptor.getValue().getMeta().getCursorBatchSize());

        // 1210 条去重后有效文档按 500 微批刷写：第 1 批 500 普通，第 2 批 105 普通 + 395 归属，第 3 批 210 归属
        verify(bulkOperations, times(2)).execute();
        verify(bulkOperations, times(605)).upsert(any(Query.class), any(Update.class));

        @SuppressWarnings({"unchecked", "rawtypes"})
        ArgumentCaptor<List<WriteModel<Document>>> writesCaptor = (ArgumentCaptor) ArgumentCaptor.forClass(List.class);
        verify(collection, times(2)).bulkWrite(writesCaptor.capture(), any(BulkWriteOptions.class));
        int totalAttributedWrites = writesCaptor.getAllValues().stream().mapToInt(List::size).sum();
        assertEquals(605, totalAttributedWrites);
    }

    @Test
    @DisplayName("L2：Spring @EnableAsync 代理下 AggregationScheduleV2 使用有界 aggregationExecutor，同粒度防重入、不同粒度并发且超额直接丢弃")
    void preventsOverlappingSameGranularityAndEnforcesBoundedExecutorWithSpringAsync() throws Exception {
        MeasureLockService lockService = mock(MeasureLockService.class);
        MeasurementServiceV2 measurementService = mock(MeasurementServiceV2.class);
        CountDownLatch minuteStarted = new CountDownLatch(1);
        CountDownLatch hourStarted = new CountDownLatch(1);
        CountDownLatch releaseAll = new CountDownLatch(1);
        AtomicInteger minuteExecutions = new AtomicInteger(0);
        AtomicInteger hourExecutions = new AtomicInteger(0);
        Set<String> observedThreadNames = ConcurrentHashMap.newKeySet();

        when(lockService.lock(anyString(), any(Date.class), anyString())).thenReturn(true);
        doAnswer(invocation -> {
            observedThreadNames.add(Thread.currentThread().getName());
            String granularity = invocation.getArgument(3);
            if (Granularity.GRANULARITY_MINUTE.equals(granularity)) {
                minuteExecutions.incrementAndGet();
                minuteStarted.countDown();
            } else if (Granularity.GRANULARITY_HOUR.equals(granularity)) {
                hourExecutions.incrementAndGet();
                hourStarted.countDown();
            }
            assertTrue(releaseAll.await(10, TimeUnit.SECONDS));
            return null;
        }).when(measurementService).aggregateMeasurementByGranularity(anyMap(), anyLong(), anyLong(), anyString());

        AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext();
        try {
            ctx.registerBean(MongoTemplate.class, () -> mock(MongoTemplate.class));
            ctx.registerBean(MeasureLockService.class, () -> lockService);
            ctx.registerBean(MeasurementServiceV2.class, () -> measurementService);
            ctx.register(AsyncAggregationTestConfig.class);
            ctx.refresh();

            AggregationScheduleV2 schedule = ctx.getBean(AggregationScheduleV2.class);
            ThreadPoolTaskExecutor executor = (ThreadPoolTaskExecutor) ctx.getBean(ScheduleConfig.AGGREGATION_EXECUTOR, Executor.class);

            // 触发分钟与小时聚合：应在专用有界线程池并发执行
            schedule.aggregateByGranularityMinute();
            schedule.aggregateByGranularityHour();
            assertTrue(minuteStarted.await(5, TimeUnit.SECONDS), "minute aggregation did not start on async executor");
            assertTrue(hourStarted.await(5, TimeUnit.SECONDS), "hour aggregation did not start concurrently on async executor");

            // 同粒度二次触发应立即被防重入或有界拒绝策略丢弃，不阻塞不新增执行
            schedule.aggregateByGranularityMinute();
            schedule.aggregateByGranularityMinute();
            schedule.aggregateByGranularityHour();

            releaseAll.countDown();
            // 等待异步任务清理锁与运行态标记
            long deadline = System.currentTimeMillis() + 5000;
            while (executor.getActiveCount() > 0 && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }

            assertEquals(1, minuteExecutions.get(), "overlapping minute triggers must not execute concurrently");
            assertEquals(1, hourExecutions.get(), "overlapping hour triggers must not execute concurrently");
            assertTrue(observedThreadNames.stream().anyMatch(name -> name.contains("AggregationScheduleV2-aggregateByGranularityMinute")),
                    "unexpected thread names: " + observedThreadNames);
            assertTrue(observedThreadNames.stream().anyMatch(name -> name.contains("AggregationScheduleV2-aggregateByGranularityHour")),
                    "unexpected thread names: " + observedThreadNames);
        } finally {
            releaseAll.countDown();
            ctx.close();
        }
    }

    @Configuration
    @EnableAsync
    static class AsyncAggregationTestConfig {
        @Bean(ScheduleConfig.AGGREGATION_EXECUTOR)
        Executor aggregationExecutor() {
            return new ScheduleConfig().aggregationExecutor();
        }

        @Bean
        AggregationScheduleV2 aggregationScheduleV2() {
            return new AggregationScheduleV2();
        }
    }

    private static MeasurementEntity minuteEntity(Map<String, String> tags, long dateMillis, double outputQps) {
        MeasurementEntity entity = new MeasurementEntity();
        entity.setGranularity(Granularity.GRANULARITY_MINUTE);
        entity.setDate(new Date(dateMillis));
        entity.setTags(tags);
        Sample sample = new Sample();
        sample.setDate(new Date(dateMillis));
        Map<String, Number> vs = new HashMap<>();
        vs.put(MetricCons.SS.VS.F_OUTPUT_QPS, outputQps);
        vs.put(MetricCons.SS.VS.F_OUTPUT_SIZE_QPS, outputQps * 2D);
        sample.setVs(vs);
        entity.setSamples(List.of(sample));
        entity.setDashboardOutputQpsSum(outputQps);
        entity.setDashboardOutputQpsCount(1L);
        entity.setDashboardOutputSizeQpsSum(outputQps * 2D);
        entity.setDashboardOutputSizeQpsCount(1L);
        return entity;
    }
}
