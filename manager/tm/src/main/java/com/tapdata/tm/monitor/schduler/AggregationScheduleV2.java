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
import java.util.HashSet;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
public class AggregationScheduleV2 {
    static final int MAX_PENDING_BUCKETS_PER_GRANULARITY = 60;

    @Autowired
    MeasureLockService measureLockService;

    @Autowired
    MeasurementServiceV2 measurementServiceV2;

    @Autowired(required = false)
    @Qualifier(ScheduleConfig.AGGREGATION_EXECUTOR)
    Executor aggregationExecutor;

    private final String processName = ManagementFactory.getRuntimeMXBean().getName();
    private final Random random = new Random();
    private final ConcurrentHashMap<String, GranularityState> stateByGranularity = new ConcurrentHashMap<>();

    @Scheduled(cron = "5 * * * * ?")  // xx:xx:05 at every minute
    public void aggregateByGranularityMinute() {
        scheduleBucket(Granularity.GRANULARITY_MINUTE, System.currentTimeMillis(), "-aggregateByGranularityMinute");
    }


    @Scheduled(cron = "0 1 * * * ?")  // xx:01:00 at every hour when
    public void aggregateByGranularityHour() {
        scheduleBucket(Granularity.GRANULARITY_HOUR, System.currentTimeMillis(), "-aggregateByGranularityHour");
    }


    @Scheduled(cron = "0 1 0 * * ?") // 00:00:00 at every day
    public void aggregateByGranularityDay() {
        scheduleBucket(Granularity.GRANULARITY_DAY, System.currentTimeMillis(), "-aggregateByGranularityDay");
    }

    protected void scheduleBucket(String granularity, long current, String threadNameSuffix) {
        Date targetDate = Granularity.calculateGranularityDate(granularity, new Date(current));
        GranularityState state = stateByGranularity.computeIfAbsent(granularity, key -> new GranularityState());
        EnqueueResult enqueued = state.enqueueAndTryStart(granularity, targetDate);
        if (!enqueued.started) {
            log.warn("Aggregation for granularity {} is still running; queued bucket {} for serial catch-up (pending={})",
                    granularity, targetDate, enqueued.pendingSize);
            return;
        }
        Runnable drainTask = () -> {
            Thread.currentThread().setName(getClass().getSimpleName() + threadNameSuffix);
            drainBuckets(granularity, state);
        };
        Executor executor = aggregationExecutor;
        if (executor == null) {
            drainTask.run();
            return;
        }
        try {
            executor.execute(drainTask);
        } catch (RejectedExecutionException e) {
            state.abortRun();
            log.warn("Aggregation executor rejected drain task for granularity {}; bucket {} remains queued (pending={})",
                    granularity, targetDate, state.pendingSize());
        }
    }

    protected void aggregateWithLockAcquire(String granularity, long current) {
        Date targetDate = Granularity.calculateGranularityDate(granularity, new Date(current));
        GranularityState state = stateByGranularity.computeIfAbsent(granularity, key -> new GranularityState());
        EnqueueResult enqueued = state.enqueueAndTryStart(granularity, targetDate);
        if (!enqueued.started) {
            log.warn("Aggregation for granularity {} is still running; queued bucket {} for serial catch-up (pending={})",
                    granularity, targetDate, enqueued.pendingSize);
            return;
        }
        drainBuckets(granularity, state);
    }

    private void drainBuckets(String granularity, GranularityState state) {
        boolean drainedCleanly = false;
        try {
            Date bucketDate;
            while ((bucketDate = state.pollNextOrStop()) != null) {
                try {
                    if (!executeBucket(granularity, bucketDate, state)) {
                        return;
                    }
                } catch (Exception e) {
                    log.error("Aggregation failed for granularity {} bucket {}; continuing with remaining queued buckets",
                            granularity, bucketDate, e);
                }
            }
            drainedCleanly = true;
        } finally {
            if (!drainedCleanly) {
                state.abortRun();
            }
        }
    }

    private boolean executeBucket(String granularity, Date date, GranularityState state) {
        long end = date.getTime();
        long interval = Granularity.getGranularityMillisInterval(granularity);

        // sleep random mills between 0 ~ 200 to help lock consistence
        try {
            TimeUnit.MILLISECONDS.sleep(random.nextInt(200));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            state.requeueFront(date);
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
            // sleep 500 mills before release lock so that other tm instance will be failed when get the lock
            try {
                TimeUnit.MILLISECONDS.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            measureLockService.unlock(granularity, date, unique);
        }
        return true;
    }

    private static final class EnqueueResult {
        final boolean started;
        final int pendingSize;

        EnqueueResult(boolean started, int pendingSize) {
            this.started = started;
            this.pendingSize = pendingSize;
        }
    }

    private static final class GranularityState {
        private final Object queueLock = new Object();
        private final Deque<Date> pending = new ArrayDeque<>();
        private final Set<Date> pendingSet = new HashSet<>();
        private boolean running;
        private Date activeBucket;

        EnqueueResult enqueueAndTryStart(String granularity, Date targetDate) {
            synchronized (queueLock) {
                if (!targetDate.equals(activeBucket) && !pendingSet.contains(targetDate)) {
                    while (pending.size() >= MAX_PENDING_BUCKETS_PER_GRANULARITY) {
                        Date dropped = pending.pollFirst();
                        if (dropped != null) {
                            pendingSet.remove(dropped);
                            log.warn("Pending aggregation queue for granularity {} exceeded cap {}; dropped oldest bucket {}",
                                    granularity, MAX_PENDING_BUCKETS_PER_GRANULARITY, dropped);
                        }
                    }
                    pending.addLast(targetDate);
                    pendingSet.add(targetDate);
                }
                if (!running) {
                    running = true;
                    return new EnqueueResult(true, pending.size());
                }
                return new EnqueueResult(false, pending.size());
            }
        }

        Date pollNextOrStop() {
            synchronized (queueLock) {
                Date next = pending.pollFirst();
                if (next == null) {
                    activeBucket = null;
                    running = false;
                    return null;
                }
                pendingSet.remove(next);
                activeBucket = next;
                return next;
            }
        }

        void requeueFront(Date bucketDate) {
            synchronized (queueLock) {
                if (bucketDate != null && !pendingSet.contains(bucketDate)) {
                    pending.addFirst(bucketDate);
                    pendingSet.add(bucketDate);
                }
            }
        }

        void abortRun() {
            synchronized (queueLock) {
                activeBucket = null;
                running = false;
            }
        }

        int pendingSize() {
            synchronized (queueLock) {
                return pending.size();
            }
        }
    }


}
