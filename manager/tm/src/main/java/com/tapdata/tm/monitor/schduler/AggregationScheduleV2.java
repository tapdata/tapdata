package com.tapdata.tm.monitor.schduler;

import com.tapdata.tm.config.ScheduleConfig;
import com.tapdata.tm.monitor.constant.Granularity;
import com.tapdata.tm.monitor.service.MeasureLockService;
import com.tapdata.tm.monitor.service.MeasurementServiceV2;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.lang.management.ManagementFactory;
import java.util.ArrayDeque;
import java.util.Date;
import java.util.Deque;
import java.util.HashMap;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
public class AggregationScheduleV2 {
    static final int MAX_PENDING_BUCKETS = 60;

    @Autowired
    MeasureLockService measureLockService;

    @Autowired
    MeasurementServiceV2 measurementServiceV2;

    @Autowired(required = false)
    @Qualifier(ScheduleConfig.AGGREGATION_EXECUTOR)
    Executor aggregationExecutor;

    private final String processName = ManagementFactory.getRuntimeMXBean().getName();
    private final Random random = new Random();
    private final ConcurrentHashMap<String, GranularityState> granularityStates = new ConcurrentHashMap<>();

    @Scheduled(cron = "5 * * * * ?")  // xx:xx:05 at every minute
    public void aggregateByGranularityMinute() {
        scheduleAggregate(Granularity.GRANULARITY_MINUTE, System.currentTimeMillis());
    }

    @Scheduled(cron = "0 1 * * * ?")  // xx:01:00 at every hour when
    public void aggregateByGranularityHour() {
        scheduleAggregate(Granularity.GRANULARITY_HOUR, System.currentTimeMillis());
    }

    @Scheduled(cron = "0 1 0 * * ?") // 00:00:00 at every day
    public void aggregateByGranularityDay() {
        scheduleAggregate(Granularity.GRANULARITY_DAY, System.currentTimeMillis());
    }

    void scheduleAggregate(String granularity, long current) {
        Date bucketDate = Granularity.calculateGranularityDate(granularity, new Date(current));
        GranularityState state = granularityStates.computeIfAbsent(granularity, k -> new GranularityState());
        if (!state.enqueueAndTryAcquireRunner(bucketDate, granularity)) {
            return;
        }
        Runnable drainTask = () -> drainGranularity(granularity, state);
        if (aggregationExecutor == null) {
            drainTask.run();
            return;
        }
        try {
            aggregationExecutor.execute(drainTask);
        } catch (RejectedExecutionException e) {
            state.abortRun();
            log.warn("Aggregation task for granularity {} bucket {} rejected by executor, keeping in pending queue",
                    granularity, bucketDate, e);
        } catch (RuntimeException e) {
            state.abortRun();
            throw e;
        }
    }

    private void drainGranularity(String granularity, GranularityState state) {
        String previousName = Thread.currentThread().getName();
        Thread.currentThread().setName(getClass().getSimpleName() + "-" + granularity);
        boolean drainedCleanly = false;
        try {
            Date bucketDate;
            while ((bucketDate = state.pollNextBucket()) != null) {
                try {
                    boolean completed = aggregateBucketWithLockAcquire(granularity, bucketDate);
                    if (!completed) {
                        state.requeueFrontAndRelease(bucketDate);
                        drainedCleanly = true;
                        return;
                    }
                } catch (RuntimeException e) {
                    log.error("Aggregation for granularity {} for time {} failed", granularity, bucketDate, e);
                }
            }
            drainedCleanly = true;
        } finally {
            if (!drainedCleanly) {
                state.abortRun();
            }
            Thread.currentThread().setName(previousName);
        }
    }

    private boolean aggregateBucketWithLockAcquire(String granularity, Date date) {
        // get the start and end of this aggregate operation
        long end = date.getTime();
        long interval = Granularity.getGranularityMillisInterval(granularity);

        // sleep random millis between 0 ~ 200 to help lock consistency
        if (!sleepMillis(random.nextInt(200))) {
            return false;
        }
        // lock with current
        String unique = String.format("%s-%s", processName, Thread.currentThread().getId());
        if (!measureLockService.lock(granularity, date, unique)) {
            return true;
        }

        long startAt = System.currentTimeMillis();
        try {
            // execute aggregate
            measurementServiceV2.aggregateMeasurementByGranularity(new HashMap<>(), end - interval, end, granularity);
        } finally {
            long cost = System.currentTimeMillis() - startAt;
            if (cost > 50000) {
                log.warn("Aggregation for granularity {} for time {} execute cost {}ms", granularity, date, cost);
            }
            // sleep 500 millis before release lock so that other tm instance will fail when getting the lock
            sleepMillis(500);
            measureLockService.unlock(granularity, date, unique);
        }
        return true;
    }

    boolean sleepMillis(long millis) {
        if (Thread.currentThread().isInterrupted()) {
            return false;
        }
        if (millis <= 0) {
            return true;
        }
        try {
            TimeUnit.MILLISECONDS.sleep(millis);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static final class GranularityState {
        private final Object queueLock = new Object();
        private final Deque<Date> pending = new ArrayDeque<>();
        private boolean running;
        private Date activeBucket;
        private boolean overflowLogged;

        boolean enqueueAndTryAcquireRunner(Date bucketDate, String granularity) {
            synchronized (queueLock) {
                if (bucketDate.equals(activeBucket)) {
                    return false;
                }
                if (!pending.contains(bucketDate)) {
                    if (pending.size() >= MAX_PENDING_BUCKETS) {
                        Date dropped = pending.pollFirst();
                        if (!overflowLogged) {
                            overflowLogged = true;
                            log.warn("Pending aggregation queue for granularity {} exceeded max {}, dropping oldest bucket {}",
                                    granularity, MAX_PENDING_BUCKETS, dropped);
                        }
                    }
                    pending.addLast(bucketDate);
                }
                if (running) {
                    return false;
                }
                running = true;
                return true;
            }
        }

        Date pollNextBucket() {
            synchronized (queueLock) {
                Date next = pending.pollFirst();
                if (next == null) {
                    activeBucket = null;
                    running = false;
                    overflowLogged = false;
                    return null;
                }
                activeBucket = next;
                return next;
            }
        }

        void requeueFrontAndRelease(Date bucketDate) {
            synchronized (queueLock) {
                if (bucketDate != null && !pending.contains(bucketDate)) {
                    pending.addFirst(bucketDate);
                }
                activeBucket = null;
                running = false;
            }
        }

        void abortRun() {
            synchronized (queueLock) {
                activeBucket = null;
                running = false;
            }
        }
    }
}
