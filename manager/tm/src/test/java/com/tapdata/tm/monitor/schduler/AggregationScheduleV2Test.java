package com.tapdata.tm.monitor.schduler;

import com.tapdata.tm.config.ScheduleConfig;
import com.tapdata.tm.monitor.constant.Granularity;
import com.tapdata.tm.monitor.service.MeasureLockService;
import com.tapdata.tm.monitor.service.MeasurementServiceV2;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.lang.reflect.Method;
import java.util.Date;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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

class AggregationScheduleV2Test {

    private AggregationScheduleV2 schedule;
    private MeasureLockService measureLockService;
    private MeasurementServiceV2 measurementServiceV2;

    @BeforeEach
    void setUp() {
        schedule = new AggregationScheduleV2();
        measureLockService = mock(MeasureLockService.class);
        measurementServiceV2 = mock(MeasurementServiceV2.class);
        schedule.measureLockService = measureLockService;
        schedule.measurementServiceV2 = measurementServiceV2;
    }

    @Test
    @DisplayName("同一粒度执行未完成时：同桶重复触发去重跳过，新桶非阻塞入队并在当前桶结束后串行补跑（不并发、不丢桶）")
    void shouldDeduplicateSameBucketAndSeriallyCatchUpQueuedNewBucket() throws Exception {
        CountDownLatch enteredFirst = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicInteger executionCount = new AtomicInteger(0);
        AtomicInteger inFlight = new AtomicInteger(0);
        AtomicInteger maxInFlight = new AtomicInteger(0);
        List<Long> executedEnds = new CopyOnWriteArrayList<>();

        when(measureLockService.lock(eq(Granularity.GRANULARITY_MINUTE), any(Date.class), anyString())).thenReturn(true);
        doAnswer(invocation -> {
            int currentInFlight = inFlight.incrementAndGet();
            maxInFlight.accumulateAndGet(currentInFlight, Math::max);
            try {
                int idx = executionCount.incrementAndGet();
                executedEnds.add(invocation.getArgument(2));
                if (idx == 1) {
                    enteredFirst.countDown();
                    assertTrue(releaseFirst.await(5, TimeUnit.SECONDS));
                }
                return null;
            } finally {
                inFlight.decrementAndGet();
            }
        }).when(measurementServiceV2).aggregateMeasurementByGranularity(anyMap(), anyLong(), anyLong(), eq(Granularity.GRANULARITY_MINUTE));

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            long bucket1Now = 1_700_000_040_000L;
            long bucket1Aligned = Granularity.calculateGranularityDate(Granularity.GRANULARITY_MINUTE, new Date(bucket1Now)).getTime();
            long bucket2Now = bucket1Now + 60_000L;
            long bucket2Aligned = Granularity.calculateGranularityDate(Granularity.GRANULARITY_MINUTE, new Date(bucket2Now)).getTime();

            Future<?> first = pool.submit(() -> schedule.aggregateWithLockAcquire(Granularity.GRANULARITY_MINUTE, bucket1Now));
            assertTrue(enteredFirst.await(5, TimeUnit.SECONDS), "first invocation should enter aggregation");

            // 1) 同桶重复触发：应立即返回并去重（不会触发二次执行）
            long dupStart = System.currentTimeMillis();
            schedule.aggregateWithLockAcquire(Granularity.GRANULARITY_MINUTE, bucket1Now + 1_000L);
            assertTrue(System.currentTimeMillis() - dupStart < 500, "same-bucket overlap should return immediately");

            // 2) 新桶触发两次：均应立即非阻塞返回，且去重入队一次，待首桶完成后串行补跑
            long nextStart = System.currentTimeMillis();
            schedule.aggregateWithLockAcquire(Granularity.GRANULARITY_MINUTE, bucket2Now);
            schedule.aggregateWithLockAcquire(Granularity.GRANULARITY_MINUTE, bucket2Now + 2_000L);
            assertTrue(System.currentTimeMillis() - nextStart < 500, "new-bucket overlap should queue and return immediately");

            releaseFirst.countDown();
            first.get(10, TimeUnit.SECONDS);

            assertEquals(1, maxInFlight.get(), "same granularity must never execute concurrently");
            assertEquals(2, executionCount.get(), "first bucket + one deduplicated catch-up bucket should run");
            assertEquals(List.of(bucket1Aligned, bucket2Aligned), executedEnds);
            verify(measureLockService, times(2)).lock(eq(Granularity.GRANULARITY_MINUTE), any(Date.class), anyString());
            verify(measureLockService, times(2)).unlock(eq(Granularity.GRANULARITY_MINUTE), any(Date.class), anyString());

            // 排空后同一粒度下一次新桶应正常恢复执行
            long bucket3Now = bucket1Now + 120_000L;
            schedule.aggregateWithLockAcquire(Granularity.GRANULARITY_MINUTE, bucket3Now);
            assertEquals(3, executionCount.get());
        } finally {
            releaseFirst.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    @DisplayName("不同粒度（如 minute 与 hour）应互不阻塞，可以并发执行")
    void shouldAllowConcurrentExecutionForDifferentGranularities() throws Exception {
        CountDownLatch minuteEntered = new CountDownLatch(1);
        CountDownLatch hourEntered = new CountDownLatch(1);
        CountDownLatch releaseAll = new CountDownLatch(1);

        when(measureLockService.lock(anyString(), any(Date.class), anyString())).thenReturn(true);
        doAnswer(invocation -> {
            String granularity = invocation.getArgument(3);
            if (Granularity.GRANULARITY_MINUTE.equals(granularity)) {
                minuteEntered.countDown();
            } else if (Granularity.GRANULARITY_HOUR.equals(granularity)) {
                hourEntered.countDown();
            }
            assertTrue(releaseAll.await(5, TimeUnit.SECONDS));
            return null;
        }).when(measurementServiceV2).aggregateMeasurementByGranularity(anyMap(), anyLong(), anyLong(), anyString());

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            long now = 1_700_000_040_000L;
            Future<?> minuteTask = pool.submit(() -> schedule.aggregateWithLockAcquire(Granularity.GRANULARITY_MINUTE, now));
            Future<?> hourTask = pool.submit(() -> schedule.aggregateWithLockAcquire(Granularity.GRANULARITY_HOUR, now));

            assertTrue(minuteEntered.await(5, TimeUnit.SECONDS), "minute aggregation should start");
            assertTrue(hourEntered.await(5, TimeUnit.SECONDS), "hour aggregation should run concurrently with minute");

            releaseAll.countDown();
            minuteTask.get(5, TimeUnit.SECONDS);
            hourTask.get(5, TimeUnit.SECONDS);
        } finally {
            releaseAll.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    @DisplayName("聚合定时方法绑定到专用有界 aggregationExecutor（core=3, max=3, queue=8, 自定义告警拒绝策略）")
    void shouldBindScheduledMethodsToDedicatedBoundedAggregationExecutor() throws Exception {
        for (String methodName : new String[]{
                "aggregateByGranularityMinute",
                "aggregateByGranularityHour",
                "aggregateByGranularityDay"}) {
            Method method = AggregationScheduleV2.class.getMethod(methodName);
            Async async = method.getAnnotation(Async.class);
            assertNotNull(async, methodName + " must declare @Async");
            assertEquals(ScheduleConfig.AGGREGATION_EXECUTOR, async.value());
        }

        ScheduleConfig config = new ScheduleConfig();
        Executor executor = config.aggregationExecutor();
        ThreadPoolTaskExecutor taskExecutor = assertInstanceOf(ThreadPoolTaskExecutor.class, executor);
        taskExecutor.afterPropertiesSet();
        try {
            assertEquals(3, taskExecutor.getCorePoolSize());
            assertEquals(3, taskExecutor.getMaxPoolSize());
            assertEquals(ScheduleConfig.AGGREGATION_EXECUTOR_QUEUE_CAPACITY, taskExecutor.getQueueCapacity());
            assertNotNull(taskExecutor.getThreadPoolExecutor().getRejectedExecutionHandler());

            // 饱和提交超额任务时，自定义拒绝策略不抛出异常且丢弃超额提交
            CountDownLatch blockPool = new CountDownLatch(1);
            CountDownLatch workersBusy = new CountDownLatch(3);
            try {
                for (int i = 0; i < 3; i++) {
                    taskExecutor.execute(() -> {
                        workersBusy.countDown();
                        try {
                            blockPool.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                    });
                }
                assertTrue(workersBusy.await(5, TimeUnit.SECONDS));
                for (int i = 0; i < ScheduleConfig.AGGREGATION_EXECUTOR_QUEUE_CAPACITY + 2; i++) {
                    taskExecutor.execute(() -> {});
                }
            } finally {
                blockPool.countDown();
            }
        } finally {
            taskExecutor.shutdown();
        }
    }
}
