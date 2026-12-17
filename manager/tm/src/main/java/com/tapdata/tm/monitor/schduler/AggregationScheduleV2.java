package com.tapdata.tm.monitor.schduler;

import com.tapdata.tm.config.ScheduleConfig;
import com.tapdata.tm.monitor.constant.Granularity;
import com.tapdata.tm.monitor.service.MeasureLockService;
import com.tapdata.tm.monitor.service.MeasurementServiceV2;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.lang.management.ManagementFactory;
import java.util.Date;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Component
public class AggregationScheduleV2 {
    static final int MAX_PENDING_BUCKETS_PER_GRANULARITY = 60;

    @Autowired
    MeasureLockService measureLockService;

    @Autowired
    MeasurementServiceV2 measurementServiceV2;

    private final String processName = ManagementFactory.getRuntimeMXBean().getName();
    private final Random random = new Random();
    private final ConcurrentHashMap<String, GranularityState> stateByGranularity = new ConcurrentHashMap<>();

    @Async(ScheduleConfig.AGGREGATION_EXECUTOR)
    @Scheduled(cron = "5 * * * * ?")  // xx:xx:05 at every minute
    public void aggregateByGranularityMinute() {
			Thread.currentThread().setName(getClass().getSimpleName() + "-aggregateByGranularityMinute");
        aggregateWithLockAcquire(Granularity.GRANULARITY_MINUTE, System.currentTimeMillis());
    }


    @Async(ScheduleConfig.AGGREGATION_EXECUTOR)
    @Scheduled(cron = "0 1 * * * ?")  // xx:01:00 at every hour when
    public void aggregateByGranularityHour() {
			Thread.currentThread().setName(getClass().getSimpleName() + "-aggregateByGranularityHour");
        aggregateWithLockAcquire(Granularity.GRANULARITY_HOUR, System.currentTimeMillis());
    }


    @Async(ScheduleConfig.AGGREGATION_EXECUTOR)
    @Scheduled(cron = "0 1 0 * * ?") // 00:00:00 at every day
    public void aggregateByGranularityDay() {
			Thread.currentThread().setName(getClass().getSimpleName() + "-aggregateByGranularityDay");
        aggregateWithLockAcquire(Granularity.GRANULARITY_DAY, System.currentTimeMillis());
    }


    protected void aggregateWithLockAcquire(String granularity, long current) {
        Date targetDate = Granularity.calculateGranularityDate(granularity, new Date(current));
        GranularityState state = stateByGranularity.computeIfAbsent(granularity, key -> new GranularityState());
        int pendingSize = state.enqueue(granularity, targetDate);

        if (!state.tryAcquireRun()) {
            log.warn("Aggregation for granularity {} is still running; queued bucket {} for serial catch-up (pending={})",
                    granularity, targetDate, pendingSize);
            return;
        }
        while (true) {
            try {
                Date bucketDate;
                while ((bucketDate = state.pollNext()) != null) {
                    executeBucket(granularity, bucketDate);
                }
            } finally {
                state.clearActiveAndReleaseRun();
            }
            if (state.isPendingEmpty() || !state.tryAcquireRun()) {
                return;
            }
        }
    }

    private void executeBucket(String granularity, Date date) {
        long end = date.getTime();
        long interval = Granularity.getGranularityMillisInterval(granularity);

        // sleep random mills between 0 ~ 200 to help lock consistence
        try {
            TimeUnit.MILLISECONDS.sleep(random.nextInt(200));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }
        // lock with current
        String unique = String.format("%s-%s", processName, Thread.currentThread().getId());
        if (!measureLockService.lock(granularity, date, unique)) {
            return;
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
    }

    private static final class GranularityState {
        private final Object queueLock = new Object();
        private final AtomicBoolean running = new AtomicBoolean(false);
        private final LinkedHashSet<Date> pending = new LinkedHashSet<>();
        private Date activeBucket;

        boolean tryAcquireRun() {
            return running.compareAndSet(false, true);
        }

        void clearActiveAndReleaseRun() {
            synchronized (queueLock) {
                activeBucket = null;
            }
            running.set(false);
        }

        int enqueue(String granularity, Date targetDate) {
            synchronized (queueLock) {
                if (!targetDate.equals(activeBucket) && !pending.contains(targetDate)) {
                    while (pending.size() >= MAX_PENDING_BUCKETS_PER_GRANULARITY) {
                        Iterator<Date> it = pending.iterator();
                        Date dropped = it.next();
                        it.remove();
                        log.warn("Pending aggregation queue for granularity {} exceeded cap {}; dropped oldest bucket {}",
                                granularity, MAX_PENDING_BUCKETS_PER_GRANULARITY, dropped);
                    }
                    pending.add(targetDate);
                }
                return pending.size();
            }
        }

        Date pollNext() {
            synchronized (queueLock) {
                Iterator<Date> it = pending.iterator();
                if (!it.hasNext()) {
                    activeBucket = null;
                    return null;
                }
                Date next = it.next();
                it.remove();
                activeBucket = next;
                return next;
            }
        }

        boolean isPendingEmpty() {
            synchronized (queueLock) {
                return pending.isEmpty();
            }
        }
    }


}
