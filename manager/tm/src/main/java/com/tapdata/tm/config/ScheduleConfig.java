package com.tapdata.tm.config;

import com.tapdata.tm.task.service.FileSchemaRefreshService.RefreshRequestException;
import org.springframework.http.HttpStatus;

import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import lombok.extern.slf4j.Slf4j;
import net.javacrumbs.shedlock.core.LockProvider;
import net.javacrumbs.shedlock.provider.mongo.MongoLockProvider;
import net.javacrumbs.shedlock.spring.annotation.EnableSchedulerLock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

/**
 * @author lg<lirufei0808 @ gmail.com>
 * @date 2020/11/11 10:08 上午
 * @description
 */
@Slf4j
@Configuration
@EnableScheduling
@EnableSchedulerLock(defaultLockAtMostFor = "10m")
public class ScheduleConfig {
	public static final String AGGREGATION_EXECUTOR = "aggregationExecutor";
	public static final int AGGREGATION_EXECUTOR_QUEUE_CAPACITY = 8;

	@Bean
	public TaskScheduler taskScheduler() {
		final ThreadPoolTaskScheduler taskScheduler = new ThreadPoolTaskScheduler();
		taskScheduler.setPoolSize(40);
		return taskScheduler;
	}

	@Bean
	public LockProvider getLockProvider(MongoTemplate mongoTemplate) {
		return new MongoLockProvider(mongoTemplate.getCollection("DrsScheduleLock"));
	}

	@Bean(value = AGGREGATION_EXECUTOR, defaultCandidate = false)
	public Executor aggregationExecutor() {
		ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
		executor.setCorePoolSize(3);
		executor.setMaxPoolSize(3);
		executor.setQueueCapacity(AGGREGATION_EXECUTOR_QUEUE_CAPACITY);
		executor.setThreadNamePrefix("AggregationScheduleV2-");
		executor.setRejectedExecutionHandler((task, pool) -> {
			log.warn("Rejected scheduled aggregation task because {} is saturated (poolSize={}, active={}, queued={})",
					AGGREGATION_EXECUTOR, pool.getPoolSize(), pool.getActiveCount(), pool.getQueue().size());
			throw new RejectedExecutionException("Executor " + AGGREGATION_EXECUTOR + " is saturated");
		});
		return executor;
	}

	@Bean(value = "FileSchemaRefreshExecutor", defaultCandidate = false)
	public Executor fileSchemaRefreshExecutor() {
		ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
		executor.setCorePoolSize(2);
		executor.setMaxPoolSize(4);
		executor.setQueueCapacity(64);
		executor.setThreadNamePrefix("FileSchemaRefresh-");
		return executor;
	}

	// A whole reload can wait for an autosave. Never block the pool completing that save.
	@Bean(value = "FileSchemaReloadExecutor", defaultCandidate = false)
	public ThreadPoolTaskExecutor fileSchemaReloadExecutor() {
		ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
		executor.setCorePoolSize(2);
		executor.setMaxPoolSize(8);
		executor.setQueueCapacity(0);
		executor.setRejectedExecutionHandler((task, pool) -> {
			throw new RefreshRequestException(HttpStatus.SERVICE_UNAVAILABLE, "FILE_SCHEMA_RELOAD_BUSY");
		});
		executor.setThreadNamePrefix("FileSchemaReload-");
		return executor;
	}

	@Bean("NotificationExecutor")
	public Executor initNotificationExecutor () {
		int poolSize = Runtime.getRuntime().availableProcessors() * 2;
		ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
		executor.setCorePoolSize(poolSize);
		executor.setMaxPoolSize(Math.max(poolSize, 50));
		executor.setQueueCapacity(200);
		executor.setKeepAliveSeconds(60);
		executor.setThreadNamePrefix("NotificationExecutor-");
		executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
		executor.setWaitForTasksToCompleteOnShutdown(true);
		executor.setAwaitTerminationSeconds(600);
		return executor;
	}

}
