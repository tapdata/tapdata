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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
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
    @DisplayName("同一粒度前一次聚合未完成时，新触发的同粒度调用应立即跳过而不重叠堆积")
    void shouldSkipOverlappingExecutionForSameGranularity() throws Exception {
        CountDownLatch enteredAggregate = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicInteger executionCount = new AtomicInteger(0);

        when(measureLockService.lock(eq(Granularity.GRANULARITY_MINUTE), any(Date.class), anyString())).thenReturn(true);
        doAnswer(invocation -> {
            executionCount.incrementAndGet();
            enteredAggregate.countDown();
            assertTrue(releaseFirst.await(5, TimeUnit.SECONDS));
            return null;
        }).when(measurementServiceV2).aggregateMeasurementByGranularity(anyMap(), anyLong(), anyLong(), eq(Granularity.GRANULARITY_MINUTE));

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            long now = 1_700_000_040_000L;
            Future<?> first = pool.submit(() -> schedule.aggregateWithLockAcquire(Granularity.GRANULARITY_MINUTE, now));
            assertTrue(enteredAggregate.await(5, TimeUnit.SECONDS), "first invocation should enter aggregation");

            // 同粒度二次触发应立即返回，不阻塞也不加锁
            long secondStart = System.currentTimeMillis();
            schedule.aggregateWithLockAcquire(Granularity.GRANULARITY_MINUTE, now + 60_000L);
            long secondElapsed = System.currentTimeMillis() - secondStart;
            assertTrue(secondElapsed < 500, "overlapping invocation should skip immediately, elapsed=" + secondElapsed);

            releaseFirst.countDown();
            first.get(5, TimeUnit.SECONDS);

            assertEquals(1, executionCount.get());
            verify(measureLockService, times(1)).lock(eq(Granularity.GRANULARITY_MINUTE), any(Date.class), anyString());
            verify(measureLockService, times(1)).unlock(eq(Granularity.GRANULARITY_MINUTE), any(Date.class), anyString());

            // 前一次结束后，同一粒度下一次调用应恢复正常执行
            doAnswer(invocation -> {
                executionCount.incrementAndGet();
                return null;
            }).when(measurementServiceV2).aggregateMeasurementByGranularity(anyMap(), anyLong(), anyLong(), eq(Granularity.GRANULARITY_MINUTE));
            schedule.aggregateWithLockAcquire(Granularity.GRANULARITY_MINUTE, now + 120_000L);
            assertEquals(2, executionCount.get());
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
    @DisplayName("聚合定时方法绑定到专用有界 aggregationExecutor（core=3, max=3, queue=0, DiscardPolicy）")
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
            assertEquals(0, taskExecutor.getQueueCapacity());
            assertInstanceOf(ThreadPoolExecutor.DiscardPolicy.class,
                    taskExecutor.getThreadPoolExecutor().getRejectedExecutionHandler());
        } finally {
            taskExecutor.shutdown();
        }
    }
}
