package com.tapdata.tm.monitor.schduler;

import com.tapdata.tm.config.ScheduleConfig;
import com.tapdata.tm.monitor.constant.Granularity;
import com.tapdata.tm.monitor.service.MeasureLockService;
import com.tapdata.tm.monitor.service.MeasurementServiceV2;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class AggregationScheduleV2Test {

    private MeasureLockService measureLockService;
    private MeasurementServiceV2 measurementServiceV2;

    @BeforeEach
    void setUp() {
        measureLockService = mock(MeasureLockService.class);
        measurementServiceV2 = mock(MeasurementServiceV2.class);
        when(measureLockService.lock(anyString(), any(Date.class), anyString())).thenReturn(true);
    }

    private AggregationScheduleV2 createNoSleepSchedule(Executor executor) {
        AggregationScheduleV2 schedule = new AggregationScheduleV2() {
            @Override
            boolean sleepMillis(long millis) {
                return !Thread.currentThread().isInterrupted();
            }
        };
        schedule.measureLockService = measureLockService;
        schedule.measurementServiceV2 = measurementServiceV2;
        schedule.aggregationExecutor = executor;
        return schedule;
    }

    @Test
    void scheduleConfigAggregationExecutorIsBoundedAndRejectsWhenFull() throws Exception {
        ScheduleConfig config = new ScheduleConfig();
        ThreadPoolTaskExecutor executor = (ThreadPoolTaskExecutor) config.aggregationExecutor();
        try {
            assertEquals(3, executor.getCorePoolSize());
            assertEquals(3, executor.getMaxPoolSize());
            assertEquals(8, executor.getThreadPoolExecutor().getQueue().remainingCapacity());

            CountDownLatch block = new CountDownLatch(1);
            CountDownLatch started = new CountDownLatch(3);
            for (int i = 0; i < 3 + 8; i++) {
                executor.execute(() -> {
                    started.countDown();
                    try {
                        block.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            assertTrue(started.await(5, TimeUnit.SECONDS));
            assertThrows(RejectedExecutionException.class, () -> executor.execute(() -> {}));
            block.countDown();
        } finally {
            executor.shutdown();
        }
    }

    @Test
    void serializesSameGranularityAndDrainsQueuedBucketsInOrderWithoutReentry() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            AggregationScheduleV2 schedule = createNoSleepSchedule(pool);
            long base = 1700000040000L; // aligned minute boundary
            CountDownLatch firstEntered = new CountDownLatch(1);
            CountDownLatch releaseFirst = new CountDownLatch(1);
            CountDownLatch allDone = new CountDownLatch(3);
            AtomicInteger activeConcurrency = new AtomicInteger();
            AtomicInteger maxConcurrency = new AtomicInteger();
            List<Long> executedEnds = Collections.synchronizedList(new ArrayList<>());

            doAnswer(invocation -> {
                int current = activeConcurrency.incrementAndGet();
                maxConcurrency.accumulateAndGet(current, Math::max);
                long end = invocation.getArgument(2);
                executedEnds.add(end);
                if (end == base) {
                    firstEntered.countDown();
                    releaseFirst.await(5, TimeUnit.SECONDS);
                }
                activeConcurrency.decrementAndGet();
                allDone.countDown();
                return null;
            }).when(measurementServiceV2).aggregateMeasurementByGranularity(anyMap(), anyLong(), anyLong(), eq(Granularity.GRANULARITY_MINUTE));

            schedule.scheduleAggregate(Granularity.GRANULARITY_MINUTE, base + 5_000L);
            assertTrue(firstEntered.await(5, TimeUnit.SECONDS));

            // Same bucket while active is deduplicated; next two buckets queue up
            schedule.scheduleAggregate(Granularity.GRANULARITY_MINUTE, base + 10_000L);
            schedule.scheduleAggregate(Granularity.GRANULARITY_MINUTE, base + 65_000L);
            schedule.scheduleAggregate(Granularity.GRANULARITY_MINUTE, base + 70_000L);
            schedule.scheduleAggregate(Granularity.GRANULARITY_MINUTE, base + 125_000L);

            releaseFirst.countDown();
            assertTrue(allDone.await(5, TimeUnit.SECONDS));

            assertEquals(1, maxConcurrency.get());
            assertEquals(3, executedEnds.size());
            assertEquals(base, executedEnds.get(0).longValue());
            assertEquals(base + 60_000L, executedEnds.get(1).longValue());
            assertEquals(base + 120_000L, executedEnds.get(2).longValue());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void capsPendingQueueAtMaxBucketsAndDropsOldest() {
        List<Runnable> deferred = new ArrayList<>();
        AggregationScheduleV2 schedule = createNoSleepSchedule(deferred::add);
        long base = 1700000040000L;

        int total = AggregationScheduleV2.MAX_PENDING_BUCKETS + 5;
        for (int i = 0; i < total; i++) {
            schedule.scheduleAggregate(Granularity.GRANULARITY_MINUTE, base + i * 60_000L + 5_000L);
        }

        assertEquals(1, deferred.size());
        List<Long> executedEnds = new ArrayList<>();
        doAnswer(invocation -> {
            executedEnds.add(invocation.getArgument(2));
            return null;
        }).when(measurementServiceV2).aggregateMeasurementByGranularity(anyMap(), anyLong(), anyLong(), eq(Granularity.GRANULARITY_MINUTE));

        deferred.get(0).run();

        assertEquals(AggregationScheduleV2.MAX_PENDING_BUCKETS, executedEnds.size());
        assertEquals(base + 5 * 60_000L, executedEnds.get(0).longValue());
        assertEquals(base + (total - 1) * 60_000L, executedEnds.get(executedEnds.size() - 1).longValue());
    }

    @Test
    void isolatesSingleBucketFailureAndContinuesDrainingRemainingBuckets() {
        List<Runnable> deferred = new ArrayList<>();
        AggregationScheduleV2 schedule = createNoSleepSchedule(deferred::add);
        long base = 1700000040000L;

        schedule.scheduleAggregate(Granularity.GRANULARITY_MINUTE, base + 5_000L);
        schedule.scheduleAggregate(Granularity.GRANULARITY_MINUTE, base + 65_000L);

        List<Long> attemptedEnds = new ArrayList<>();
        doAnswer(invocation -> {
            long end = invocation.getArgument(2);
            attemptedEnds.add(end);
            if (end == base) {
                throw new IllegalStateException("simulated failure");
            }
            return null;
        }).when(measurementServiceV2).aggregateMeasurementByGranularity(anyMap(), anyLong(), anyLong(), eq(Granularity.GRANULARITY_MINUTE));

        deferred.get(0).run();

        assertEquals(2, attemptedEnds.size());
        assertEquals(base, attemptedEnds.get(0).longValue());
        assertEquals(base + 60_000L, attemptedEnds.get(1).longValue());
        verify(measureLockService, times(2)).unlock(eq(Granularity.GRANULARITY_MINUTE), any(Date.class), anyString());
    }

    @Test
    void retainsPendingBucketAndRecoversAfterExecutorRejection() {
        AtomicBoolean reject = new AtomicBoolean(true);
        Executor flakyExecutor = command -> {
            if (reject.get()) {
                throw new RejectedExecutionException("busy");
            }
            command.run();
        };
        AggregationScheduleV2 schedule = createNoSleepSchedule(flakyExecutor);
        long base = 1700000040000L;

        schedule.scheduleAggregate(Granularity.GRANULARITY_MINUTE, base + 5_000L);
        verify(measurementServiceV2, never()).aggregateMeasurementByGranularity(anyMap(), anyLong(), anyLong(), anyString());

        reject.set(false);
        // Even re-triggering the exact same bucket must acquire runner and drain it
        schedule.scheduleAggregate(Granularity.GRANULARITY_MINUTE, base + 10_000L);

        verify(measurementServiceV2, times(1))
                .aggregateMeasurementByGranularity(anyMap(), eq(base - 60_000L), eq(base), eq(Granularity.GRANULARITY_MINUTE));
    }

    @Test
    void requeuesBucketToFrontAndPreservesInterruptFlagWhenInterruptedBeforeLock() {
        List<Runnable> deferred = new ArrayList<>();
        AggregationScheduleV2 schedule = new AggregationScheduleV2() {
            @Override
            boolean sleepMillis(long millis) {
                if (Thread.currentThread().isInterrupted()) {
                    return false;
                }
                return true;
            }
        };
        schedule.measureLockService = measureLockService;
        schedule.measurementServiceV2 = measurementServiceV2;
        schedule.aggregationExecutor = deferred::add;

        long base = 1700000040000L;
        schedule.scheduleAggregate(Granularity.GRANULARITY_MINUTE, base + 5_000L);
        assertEquals(1, deferred.size());

        Thread.currentThread().interrupt();
        try {
            deferred.get(0).run();
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted(); // clear interrupt flag for test thread
        }
        verify(measureLockService, never()).lock(anyString(), any(Date.class), anyString());

        // Subsequent trigger drains the requeued bucket
        schedule.scheduleAggregate(Granularity.GRANULARITY_MINUTE, base + 65_000L);
        assertEquals(2, deferred.size());
        deferred.get(1).run();

        verify(measurementServiceV2, times(1))
                .aggregateMeasurementByGranularity(anyMap(), eq(base - 60_000L), eq(base), eq(Granularity.GRANULARITY_MINUTE));
        verify(measurementServiceV2, times(1))
                .aggregateMeasurementByGranularity(anyMap(), eq(base), eq(base + 60_000L), eq(Granularity.GRANULARITY_MINUTE));
    }
}
