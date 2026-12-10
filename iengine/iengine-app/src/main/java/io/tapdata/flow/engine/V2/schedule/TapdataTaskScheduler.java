package io.tapdata.flow.engine.V2.schedule;

import com.tapdata.constant.ConfigurationCenter;
import com.tapdata.constant.ConnectorConstant;
import io.micrometer.core.instrument.Metrics;
import io.tapdata.firedome.MultiTaggedGauge;
import io.tapdata.firedome.PrometheusName;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastPdkBaseNode;
import io.tapdata.flow.engine.V2.task.OpType;
import io.tapdata.flow.engine.V2.util.TaskOperationQueue;
import io.tapdata.pdk.core.utils.CommonUtils;
import io.tapdata.utils.AppType;
import com.tapdata.entity.dataflow.DataFlow;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto;
import com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto;
import io.tapdata.flow.engine.V2.throttle.AgentThrottleSyncClient;
import io.tapdata.flow.engine.V2.throttle.TaskRunKey;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntime;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import com.tapdata.tm.commons.task.dto.TaskOpRespDto;
import com.tapdata.tm.commons.task.heartbeat.HeartbeatRecoveryProtocol;
import com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog;
import com.tapdata.tm.sdk.available.TmStatusService;
import io.tapdata.common.SettingService;
import io.tapdata.dao.MessageDao;
import io.tapdata.entity.memory.MemoryFetcher;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.exception.RestDoNotRetryException;
import io.tapdata.exception.TmUnavailableException;
import io.tapdata.flow.engine.V2.common.FixScheduleTaskConfig;
import io.tapdata.flow.engine.V2.common.ScheduleTaskConfig;
import io.tapdata.flow.engine.V2.task.TaskClient;
import io.tapdata.flow.engine.V2.task.TaskService;
import io.tapdata.flow.engine.V2.task.TerminalMode;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskClient;
import io.tapdata.flow.engine.V2.task.operation.StartTaskOperation;
import io.tapdata.flow.engine.V2.task.operation.StopTaskOperation;
import io.tapdata.flow.engine.V2.task.operation.TaskOperation;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryService;
import io.tapdata.flow.engine.V2.util.SingleLockWithKey;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.observable.logging.ObsLoggerFactory;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.pdk.core.utils.CommonUtils;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.ThreadContext;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.DependsOn;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.concurrent.ConcurrentTaskScheduler;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.springframework.data.mongodb.core.query.Criteria.where;


/**
 * @author jackin
 */
@Component
@DependsOn("connectorManager")
public class TapdataTaskScheduler implements MemoryFetcher {
	public static final String TAG = TapdataTaskScheduler.class.getSimpleName();
	private Logger logger = LogManager.getLogger(TapdataTaskScheduler.class);
	private Map<String, TaskClient<TaskDto>> taskClientMap = new ConcurrentHashMap<>();
	/**
	 * Tasks that need to be stopped internally
	 */
	private final Map<String, TaskClient<TaskDto>> internalStopTaskClientMap = new ConcurrentHashMap<>();
	private String instanceNo;
	@Autowired
	private ClientMongoOperator clientMongoOperator;
	@Autowired
	@Qualifier("pingClientMongoOperator")
	private ClientMongoOperator pingClientMongoOperator;
	@Autowired
	private ConfigurationCenter configCenter;
	@Autowired
	private SettingService settingService;
	@Autowired
	private TaskService<TaskDto> hazelcastTaskService;
	@Autowired(required = false)
	private AgentThrottleSyncClient agentThrottleSyncClient;
	@Autowired
	private MessageDao messageDao;
	@Qualifier("taskControlScheduler")
	@Autowired
	private TaskScheduler taskScheduler;
	private final TaskOperationQueue taskOperationQueue = new TaskOperationQueue(100);
	private final ExecutorService taskOperationThreadPool = new ThreadPoolExecutor(Runtime.getRuntime().availableProcessors() + 1, Runtime.getRuntime().availableProcessors() + 1,
			0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
	private static final long CACHE_CLEANUP_STUCK_WARN_MS = Long.getLong("cache.cleanup.stuck.warn.ms", TimeUnit.MINUTES.toMillis(1L));
	private final AtomicInteger cacheCleanupThreadIndex = new AtomicInteger();
	// 共享缓存的销毁可能在 TM 同步往返 / IMap 集群销毁上无界阻塞，因此每个任务的清理必须彼此隔离：
	// 单线程池会让一个卡住的任务把后面排队的清理全部挡住，那些任务的启动随之被 deferStartUntilCacheCleanupCompletes
	// 无限期推迟，症状又回到 TAP-12865 的「停在启动中」。同一任务的在途清理至多一个（cacheCleanupFutures 保证），
	// 所以线程数上界就是本节点共享缓存任务数。
	private final ExecutorService cacheCleanupThreadPool = new ThreadPoolExecutor(0, Integer.MAX_VALUE,
			60L, TimeUnit.SECONDS, new SynchronousQueue<>(),
			r -> new Thread(r, "Task-Cache-Cleanup-" + cacheCleanupThreadIndex.incrementAndGet()));
	private final Map<String, CompletableFuture<Void>> cacheCleanupFutures = new ConcurrentHashMap<>();
	private final Map<String, TaskDto> startsWaitingForCacheCleanup = new ConcurrentHashMap<>();
	private volatile boolean destroying;
	private final Map<String, ScheduleTaskConfig> scheduleTaskConfigs = new ConcurrentHashMap<>();
	private final Map<String, ScheduledFuture<?>> scheduledFutureMap = new ConcurrentHashMap<>();

	public final static String SCHEDULE_START_TASK_NAME = "scheduleStartTask";
	public final static String SCHEDULE_STOP_TASK_NAME = "scheduleStopTask";
	private static final SingleLockWithKey taskLock = new SingleLockWithKey();
	private static final Map<String, Long> taskRetryTimeMap = new ConcurrentHashMap<>();
	private static final ScheduledExecutorService taskResetRetryServiceScheduledThreadPool = new ScheduledThreadPoolExecutor(1, r -> new Thread(r, "Task-Reset-Retry-Service-Scheduled-Runner"));
	//private ThreadPoolExecutorEx threadPoolExecutorEx;

	// Frequency control of task takeover during engine startup (value range [1s ~ 60s], default is 10s)
	private static final long ENGINE_START_TASK_INTERVAL_MILLIS = Math.min(Math.max(CommonUtils.getPropertyLong("ENGINE_START_TASK_INTERVAL_MILLIS", 10_000L), 1_000L), 60_000L);
	private static final long ENGINE_START_PENDING_REFRESH_INTERVAL_MILLIS = 10_000L;
	private static final long STARTUP_RESUME_BASE_BACKOFF_MILLIS = 5_000L;
	private static final long STARTUP_RESUME_MAX_BACKOFF_MILLIS = 30_000L;
	static final int DEFAULT_MAX_STARTUP_RESUME_RETRY_ATTEMPTS = 60;
	private final LinkedBlockingQueue<TaskDto> engineStartTaskQueue = new LinkedBlockingQueue<>();
	private final Map<String, TaskDto> engineStartPendingTaskMap = new ConcurrentHashMap<>();
	private final Map<String, Integer> startupResumeRetryAttempts = new ConcurrentHashMap<>();
	private final ScheduledExecutorService engineStartTaskScheduler = new ScheduledThreadPoolExecutor(2, r -> new Thread(r, "Engine-Start-Task-Scheduler"));
	private volatile boolean engineStartTaskSchedulerStarted = false;

	// TAP-12028: 常驻低频对账兜底 + WS(重)连即拉取，确保分配给本引擎(agentId=instanceNo)的
	// wait_run/stopping 任务最终一定被接管，不再单纯依赖 WS 推送（推送侧 MessageQueueWatch
	// 存在 offset 永久丢失竞态，整机重启后启动信号可能丢失，导致任务卡在「启动中」）。
	// 单线程串行，daemon 不阻塞 JVM 退出。
	private final ScheduledExecutorService taskReconcileScheduler = new ScheduledThreadPoolExecutor(1, r -> {
		Thread t = new Thread(r, "Engine-Task-Reconcile-Scheduler");
		t.setDaemon(true);
		return t;
	});
	private static final long RECONCILE_INTERVAL_MS = CommonUtils.getPropertyLong("ENGINE_TASK_RECONCILE_INTERVAL_MS", 30_000L);
	private static final long RECONCILE_INITIAL_DELAY_MS = CommonUtils.getPropertyLong("ENGINE_TASK_RECONCILE_INITIAL_DELAY_MS", 30_000L);

	// startTask 方法的限流控制
	private final Object startTaskLock = new Object();
	private volatile long lastStartTaskTime = 0L;
	private static final long START_TASK_RATE_LIMIT_MILLIS = 5000L; // 5秒限流间隔

	// 批量启动任务的并发控制
	private static final double BATCH_SIZE_RATIO = 0.7; // 使用线程池70%的线程用于批量启动
	private static final int MIN_BATCH_SIZE = 1; // 最小批次大小
	// 并发启动上限：只计算一次并复用，避免"初始许可数与运行期归还阈值不一致"导致的信号量死锁（TAP-12108）
	private final int maxConcurrentStartTask = calculateBatchSize();
	// 控制并发启动任务数量；acquire/release 严格成对（见 applyBatchStartTaskRateLimit / releaseStartTaskPermit）
	private final Semaphore startTaskSemaphore = new Semaphore(maxConcurrentStartTask);

	@org.springframework.beans.factory.annotation.Value("${tapdata.work.dir:}")
	private String tapdataWorkDir;

	@Bean(name = "taskControlScheduler")
	public TaskScheduler taskControlScheduler() {
		return new ThreadPoolTaskScheduler();
	}

	@PostConstruct
	public void init() {
		instanceNo = (String) configCenter.getConfig(ConfigurationCenter.AGENT_ID);
		String configuredWorkDir = resolvePersistenceWorkDir();
		TaskThrottleRuntimeRegistry.getInstance().configurePersistence(
				instanceNo, java.nio.file.Paths.get(configuredWorkDir));
		if (agentThrottleSyncClient != null) {
			agentThrottleSyncClient.ensureCapabilitiesRegistered(true);
			agentThrottleSyncClient.flushPendingStopEvidences();
		}
		logger.info("[Task scheduler] instance no: {}", instanceNo);

		TmStatusService.registeredTmAvailableHandler(() -> {
			//Reconnect tm, do something
			/**
			 * 1、查询还在跑的任务，如果agentId不匹配，则停止
			 * 2、上报任务已停止/错误的状态信息
			 */
			try {
				if (agentThrottleSyncClient != null) {
					agentThrottleSyncClient.ensureCapabilitiesRegistered(true);
					agentThrottleSyncClient.flushPendingStopEvidences();
				}
				scanAndInternalStopRescheduledTasks();
			} catch (Exception e) {
				logger.error("Scan reschedule task failed {}", e.getMessage(), e);
			}
		});
		taskScheduler.scheduleAtFixedRate(this::internalStopTask, Duration.ofSeconds(10));
		taskOperationThreadPool.submit(() -> {
			Thread.currentThread().setName("Task-Operation-Consumer");
			while (true) {
				try {
					TaskOperation taskOperation = taskOperationQueue.poll(1L, TimeUnit.SECONDS);
					if (null != taskOperation) {
						handleTaskOperation(taskOperation);
					}
				} catch (InterruptedException e) {
					break;
				} catch (Throwable throwable) {
					logger.error("Poll task operation queue failed: " + throwable.getMessage(), throwable);
				}
			}
		});
		initScheduleTask();
		// TAP-12028 (A2): 常驻低频对账兜底，独立于 WS 健康状态。WS 推送仍是低延迟主路径，
		// 该轮询只保证 wait_run/stopping 任务最终被本引擎接管（默认 30s，可经
		// ENGINE_TASK_RECONCILE_INTERVAL_MS 调整；云版可调大以降低 DB 压力）。
		taskReconcileScheduler.scheduleWithFixedDelay(this::reconcileAssignedTasksOnce, RECONCILE_INITIAL_DELAY_MS, RECONCILE_INTERVAL_MS, TimeUnit.MILLISECONDS);
		taskResetRetryServiceScheduledThreadPool.scheduleWithFixedDelay(this::resetTaskRetryServiceIfNeed, 1L, 1L, TimeUnit.MINUTES);
		PDKIntegration.registerMemoryFetcher("taskScheduler", this);
	}

	private void initScheduleTask() {
		FixScheduleTaskConfig startTaskScheduler = FixScheduleTaskConfig.create(SCHEDULE_START_TASK_NAME, 1000L);
		FixScheduleTaskConfig stopTaskScheduler = FixScheduleTaskConfig.create(SCHEDULE_STOP_TASK_NAME, 5 * 1000L);
		scheduleTaskConfigs.put(startTaskScheduler.getName(), startTaskScheduler);
		scheduleTaskConfigs.put(stopTaskScheduler.getName(), stopTaskScheduler);
	}

	public void startScheduleTask(String name) {
		if (StringUtils.isBlank(name)) return;
		if (scheduledFutureMap.containsKey(name)) return;
		ScheduleTaskConfig scheduleTaskConfig = scheduleTaskConfigs.get(name);
		if (null == scheduleTaskConfig) return;
		if (scheduleTaskConfig instanceof FixScheduleTaskConfig) {
			FixScheduleTaskConfig fixScheduleTaskConfig = (FixScheduleTaskConfig) scheduleTaskConfig;
			switch (name) {
				case SCHEDULE_START_TASK_NAME:
					scheduledFutureMap.put(name, taskScheduler.scheduleAtFixedRate(this::scheduledTask, fixScheduleTaskConfig.getFixedDelay()));
					break;
				case SCHEDULE_STOP_TASK_NAME:
					scheduledFutureMap.put(name, taskScheduler.scheduleAtFixedRate(this::forceStoppingTask, fixScheduleTaskConfig.getFixedDelay()));
					break;
				default:
					break;
			}
			logger.info("Start schedule task: " + name);
		}
	}

	public void stopScheduleTask(String name) {
		if (StringUtils.isBlank(name)) return;
		ScheduledFuture<?> scheduledFuture = scheduledFutureMap.get(name);
		if (null == scheduledFuture) return;
		scheduledFuture.cancel(false);
		scheduledFutureMap.remove(name);
		logger.info("Stop schedule task: " + name);
	}

	protected String resolvePersistenceWorkDir() {
		if (StringUtils.isNotBlank(tapdataWorkDir)) {
			return tapdataWorkDir.trim();
		}
		Object rawWorkDir = configCenter != null ? configCenter.getConfig(ConfigurationCenter.WORK_DIR) : null;
		if (rawWorkDir instanceof String dirStr && StringUtils.isNotBlank(dirStr)) {
			return dirStr.trim();
		}
		return System.getProperty("user.dir", ".");
	}

	protected TaskDto safeQueryTaskById(String taskId) {
		Query query = Query.query(where("_id").is(taskId));
		query.fields().include("status").include("_id").include("name")
				.include("syncType").include("shareCdcEnable").include("preview")
				.include("agentId")
				.include("attrs." + HeartbeatWatchdog.CONFIG)
				.include("attrs." + TaskDto.ATTRS_USED_SHARE_CACHE)
				.include("attrs.throttleRunEpoch")
				.include("attrs.throttleProtected")
				.include("attrs.throttlePolicy");
		AtomicReference<TaskDto> taskDtoAtomicReference = new AtomicReference<>();
		CompletableFuture.runAsync(() -> {
			taskDtoAtomicReference.set(clientMongoOperator.findOne(query, ConnectorConstant.TASK_COLLECTION, TaskDto.class));
		}).join();
		TaskDto task = taskDtoAtomicReference.get();
		if (task != null && HeartbeatWatchdog.enabled(task)) {
			// Keep the generic retry path lean, but give an opted-in task the complete
			// document so its replacement client can initialize the local watchdog.
			Query fullQuery = Query.query(where("_id").is(taskId));
			CompletableFuture.runAsync(() -> {
				taskDtoAtomicReference.set(clientMongoOperator.findOne(fullQuery, ConnectorConstant.TASK_COLLECTION, TaskDto.class));
			}).join();
		}
		return taskDtoAtomicReference.get();
	}


	protected Runnable getHandleTaskOperationRunnable(TaskOperation taskOperation) {
		return () -> {
			String taskId;
			try {
				if (taskOperation instanceof StartTaskOperation startTaskOperation) {
					Thread.currentThread().setName(String.format("Start-Task-Operation-Handler-%s[%s]", startTaskOperation.getTaskDto().getName(), startTaskOperation.getTaskDto().getId()));
					taskId = startTaskOperation.getTaskDto().getId().toHexString();
					TaskDto taskDto = startTaskOperation.getTaskDto();
					try {
						if (engineStartPendingTaskMap.containsKey(taskId)) {
							refreshEngineStartTaskPingTime(taskDto, System.currentTimeMillis());
						}
						if (!taskLock.tryRun(taskId, ()-> startTask(taskDto), 1L, TimeUnit.SECONDS)) {
							logger.warn("Start task {} failed because of task lock, will ignored", taskDto.getName());
							ObsLoggerFactory.getInstance().getObsLogger(taskDto).warn("Start task failed because of task lock, will ignored");
							ObsLoggerFactory.getInstance().removeTaskLoggerMarkRemove(taskDto);
						}
					} finally {
						engineStartPendingTaskMap.remove(taskId);
						startupResumeRetryAttempts.remove(taskId);
					}
				} else if (taskOperation instanceof StopTaskOperation stopTaskOperation) {
					Thread.currentThread().setName(String.format("Stop-Task-Operation-Handler-%s", stopTaskOperation.getTaskId()));
					taskId = stopTaskOperation.getTaskId();
					if (startupResumeRetryAttempts.remove(taskId) != null
							|| isProtectedStartupResumeTask(engineStartPendingTaskMap.get(taskId))) {
						engineStartPendingTaskMap.remove(taskId);
					}
					if (!taskLock.tryRun(taskId, () -> stopTask(taskId), 1L, TimeUnit.SECONDS)) {
						logger.warn("Stop task {} failed because of task lock, will retry later", taskId);
						Optional.ofNullable(ObsLoggerFactory.getInstance().getObsLogger(taskId))
								.ifPresent(log -> log.warn("Stop task failed because of task lock, will ignored"));
					}
				}
				logger.info("Handled task operation: {}", taskOperation);
			} catch (Exception e) {
				if (TmUnavailableException.isInstance(e)) {
					logger.warn("Handle task operation failed because TM unavailable: {}", e.getMessage());
				} else {
					logger.error("Handle task operation error", e);
				}
			}
		};
	}

	protected void handleTaskOperation(TaskOperation taskOperation) {
		// 异步提交后立即返回，继续消费队列；启动并发由 startTaskSemaphore 控制。
		// 不再对 START 操作 future.get() 串行等待，避免单个任务启动阻塞拖垮整条启动队列（TAP-12108）。
		Runnable runnable = getHandleTaskOperationRunnable(taskOperation);
		taskOperationThreadPool.submit(runnable);
	}

	public void sendStartTask(TaskDto taskDto) {
		taskOpEnqueue(StartTaskOperation.create().taskDto(taskDto));
		if (logger.isDebugEnabled()) {
			List<String> stackTraces = Arrays.stream(Thread.currentThread().getStackTrace()).map(StackTraceElement::toString).collect(Collectors.toList());
			logger.debug("Send start task operation: {}[{}]\n{}", taskDto.getName(), taskDto.getId().toHexString(), String.join("\n", stackTraces));
		} else if (logger.isInfoEnabled()) {
			logger.info("Send start task operation: {}[{}]", taskDto.getName(), taskDto.getId().toHexString());
		}
	}

	public void sendStopTask(String taskId) {
		startsWaitingForCacheCleanup.remove(taskId);
		taskOpEnqueue(StopTaskOperation.create().taskId(taskId));
		if (logger.isDebugEnabled()) {
			List<String> stackTraces = Arrays.stream(Thread.currentThread().getStackTrace()).map(StackTraceElement::toString).collect(Collectors.toList());
			logger.debug("Send stop task operation: {}\n{}", taskId, String.join("\n", stackTraces));
		} else if (logger.isInfoEnabled()) {
			logger.info("Send stop task operation: {}", taskId);
		}
	}

	private void taskOpEnqueue(TaskOperation taskOperation) {
		if (null == taskOperation) return;
		while (true) {
			try {
				if (taskOperationQueue.offer(taskOperation)) {
					break;
				}
				TimeUnit.MILLISECONDS.sleep(500);
			} catch (InterruptedException ignore) {
				Thread.currentThread().interrupt();
				break;
			} catch (Exception e) {
				break;
			}
		}
	}

	public void stopTaskIfNeed() {
		if (StringUtils.isBlank(instanceNo)) {
			return;
		}
		logger.info("Stop task which agent id is {} and status is {}", instanceNo, TaskDto.STATUS_STOPPING);
		clientMongoOperator.postOne(null, ConnectorConstant.TASK_COLLECTION + "/stopTaskByAgentId/" + instanceNo, Object.class);
	}

	/**
	 * 调度编排任务方法
	 */
	public void scheduledTask() {
		Thread.currentThread().setName(String.format(ConnectorConstant.START_TASK_THREAD, instanceNo));
		try {
			Query query = new Query(
					new Criteria("agentId").is(instanceNo)
							.and(DataFlow.STATUS_FIELD).is(TaskDto.STATUS_WAIT_RUN)
			);
			query.with(Sort.by(DataFlow.PING_TIME_FIELD).ascending());
			query.fields().include("_id").include("name");
			List<TaskDto> allWaitRunTasks = clientMongoOperator.find(query, ConnectorConstant.TASK_COLLECTION, TaskDto.class);
			for (TaskDto waitRunTask : allWaitRunTasks) {
				logger.info("Staring task from http query: {}[{}]", waitRunTask.getName(), waitRunTask.getId());
				query = new Query(Criteria.where("_id").is(waitRunTask.getId()));
				Update update = new Update();
				update.set(DataFlow.PING_TIME_FIELD, System.currentTimeMillis());
				addAgentIdUpdate(update);

				TaskDto taskDto = clientMongoOperator.findAndModify(query, update, TaskDto.class, ConnectorConstant.TASK_COLLECTION, true);
				if (taskDto != null) {
					sendStartTask(taskDto);
				}
			}
		} catch (Exception e) {
			logger.error("Schedule start task failed {}", e.getMessage(), e);
		}
	}

	/**
	 * TAP-12028: 一次性对账——主动认领分配给本引擎(agentId=instanceNo)的 wait_run / stopping 任务。
	 * <p>触发来源：A1（{@link io.tapdata.websocket.ManagementWebsocketHandler#afterConnectionEstablished}
	 * 在 WS (重)连成功时立即触发）与 A2（{@link #taskReconcileScheduler} 常驻低频周期触发）。
	 * <p>安全性：{@link #scheduledTask()} 用 findAndModify 原子认领，{@link #startTask} 经 taskClientMap
	 * 幂等，与 WS 推送 / WS-down 轮询并存不会重复启动。本方法不抛异常，避免拖垮常驻调度。
	 */
	public void reconcileAssignedTasksOnce() {
		try {
			scheduledTask();
			forceStoppingTask();
		} catch (Throwable t) {
			logger.warn("Reconcile assigned tasks once failed: {}", t.getMessage(), t);
		}
	}

	/**
	 * 异步触发一次对账，避免阻塞调用线程（如 WS 连接回调线程）。
	 */
	public void reconcileAssignedTasksAsync(String reason) {
		try {
			taskReconcileScheduler.execute(() -> {
				logger.info("Reconcile assigned tasks triggered by: {}", reason);
				reconcileAssignedTasksOnce();
			});
		} catch (Exception e) {
			logger.warn("Submit reconcile assigned tasks failed: {}", e.getMessage(), e);
		}
	}

	/**
	 * Will run when engine start in cloud mode
	 * Run task(s) already started, find clause: status=running and agentID={@link TapdataTaskScheduler#instanceNo}
	 * Tasks will be started with rate limiting: one task every 10 seconds
	 */
	public void runTaskIfNeedWhenEngineStart() {
		Query query = new Query(
				new Criteria("agentId").is(instanceNo)
						.and(DataFlow.STATUS_FIELD).is(TaskDto.STATUS_RUNNING)
		);
		List<TaskDto> tasks = clientMongoOperator.find(query, ConnectorConstant.TASK_COLLECTION, TaskDto.class);
		if (CollectionUtils.isNotEmpty(tasks)) {
			logger.info("Found task(s) already running before engine start, will queue these task(s) for rate-limited startup\n  {}", tasks.stream().map(TaskDto::getName).collect(Collectors.joining("\n  ")));

			for (TaskDto task : tasks) {
				clearStaleHeartbeatRecoveryOnEngineStart(task);
				refreshEngineStartTaskPingTime(task, System.currentTimeMillis());
				try {
					engineStartPendingTaskMap.put(task.getId().toHexString(), task);
					engineStartTaskQueue.offer(task);
					logger.info("Queued task for rate-limited startup: {} ({})", task.getName(), task.getId().toHexString());
				} catch (Exception e) {
					logger.error("Failed to queue task for startup: {} ({}), error: {}", task.getName(), task.getId().toHexString(), e.getMessage(), e);
				}
			}

			// 启动调度器（如果还没启动）
			startEngineStartTaskScheduler();
		} else {
			logger.info("No task(s) found to start");
		}
	}

	private void refreshEngineStartPendingTaskPingTime() {
		if (engineStartPendingTaskMap.isEmpty()) {
			return;
		}
		long pingTime = System.currentTimeMillis();
		engineStartPendingTaskMap.values()
				.stream()
				.filter(task -> task != null && task.getId() != null)
				.forEach(task -> refreshEngineStartTaskPingTime(task, pingTime));
	}

	private void refreshEngineStartTaskPingTime(TaskDto task, long pingTime) {
		if (task == null || task.getId() == null) {
			return;
		}
		try {
			task.setPingTime(pingTime);
			Update update = Update.update(TaskDto.PING_TIME_FIELD, pingTime);
			clientMongoOperator.update(Query.query(Criteria.where("_id").is(task.getId())), update, ConnectorConstant.TASK_COLLECTION);
		} catch (Exception e) {
			logger.warn("Failed to refresh engine startup task ping time: {} ({}), pingTime: {}, error: {}",
					task.getName(), task.getId().toHexString(), pingTime, e.getMessage(), e);
		}
	}

	/**
	 * A JVM restart is itself proof that any client this engine previously held for the task is
	 * gone. Without this, a heartbeat recovery left {@code BLOCKED} (or any other pending state)
	 * by the previous process instance would carry over into the freshly resumed run: {@code
	 * heartbeatRecoveryOwnsRetry()} treats any pending state as "let recovery own retries", so it
	 * would permanently suppress ordinary error retries and RUN_ERROR reporting for a task this
	 * new JVM has not even started managing yet. Scoped to this engine-restart-resume path only —
	 * it must never run on the normal start/stop path, where a pending recovery genuinely still
	 * needs CAS-fenced confirmation from a live writer.
	 */
	private void clearStaleHeartbeatRecoveryOnEngineStart(TaskDto task) {
		if (task == null || task.getId() == null) return;
		Map<String, Object> recovery = HeartbeatWatchdog.attr(task, HeartbeatWatchdog.RECOVERY);
		if (!HeartbeatWatchdog.pending(recovery)) return;
		try {
			Map<String, Object> next = new LinkedHashMap<>(recovery);
			next.put("state", "CANCELLED");
			next.put("updatedAt", System.currentTimeMillis());
			clientMongoOperator.update(HeartbeatRecoveryProtocol.compare(task, recovery), HeartbeatRecoveryProtocol.write(next), ConnectorConstant.TASK_COLLECTION);
			task.getAttrs().put(HeartbeatWatchdog.RECOVERY, next);
			logger.info("Cleared stale heartbeat recovery state '{}' on engine restart resume for task: {} ({})",
					recovery.get("state"), task.getName(), task.getId().toHexString());
		} catch (Exception e) {
			logger.warn("Failed to clear stale heartbeat recovery on engine start: {} ({}), error: {}",
					task.getName(), task.getId().toHexString(), e.getMessage(), e);
		}
	}

	/**
	 * 启动引擎启动任务调度器
	 */
	private synchronized void startEngineStartTaskScheduler() {
		if (engineStartTaskSchedulerStarted) {
			return;
		}

		logger.info("Starting engine start task scheduler with {}ms rate limiting", ENGINE_START_TASK_INTERVAL_MILLIS);
		engineStartTaskScheduler.scheduleWithFixedDelay(this::processEngineStartTaskQueue, 0, ENGINE_START_TASK_INTERVAL_MILLIS, TimeUnit.MILLISECONDS);
		engineStartTaskScheduler.scheduleWithFixedDelay(this::refreshEngineStartPendingTaskPingTime, ENGINE_START_PENDING_REFRESH_INTERVAL_MILLIS, ENGINE_START_PENDING_REFRESH_INTERVAL_MILLIS, TimeUnit.MILLISECONDS);
		engineStartTaskSchedulerStarted = true;
	}

	/**
	 * 处理引擎启动任务队列，每10秒处理一个任务
	 */
	private void processEngineStartTaskQueue() {
		try {
			TaskDto task = engineStartTaskQueue.poll();
			if (task != null) {
				processSingleEngineStartupTask(task);
			} else {
				// 队列为空时，可以考虑停止调度器以节省资源
				if (engineStartTaskQueue.isEmpty()) {
					logger.debug("Engine start task queue is empty, scheduler will continue checking every 10 seconds");
				}
			}
		} catch (Exception e) {
			logger.error("Error processing engine start task queue: {}", e.getMessage(), e);
		}
	}

	protected boolean processSingleEngineStartupTask(TaskDto task) {
		if (task == null || task.getId() == null) {
			return false;
		}
		String taskId = task.getId().toHexString();
		if (!isProtectedStartupResumeTask(task)) {
			logger.info("Processing rate-limited task startup: {} ({})", task.getName(), taskId);
			sendStartTask(task);
			logger.info("Successfully started task: {} ({})", task.getName(), taskId);
			return true;
		}
		if (!engineStartPendingTaskMap.containsKey(taskId) || getTaskClient(taskId) != null) {
			startupResumeRetryAttempts.remove(taskId);
			engineStartPendingTaskMap.remove(taskId);
			logger.info("Skipping queued startup resume for protected task {} ({}): already handled or running",
					task.getName(), taskId);
			return false;
		}
		long expectedRunEpoch = extractProtectedStartupEpoch(task);
		if (expectedRunEpoch <= 0L) {
			startupResumeRetryAttempts.remove(taskId);
			engineStartPendingTaskMap.remove(taskId);
			logger.warn("Skipped local startup resume for protected task {} ({}): invalid snapshot throttleRunEpoch={}",
					task.getName(), taskId, expectedRunEpoch);
			return false;
		}
		if (agentThrottleSyncClient == null) {
			scheduleStartupResumeRetry(task, "agentThrottleSyncClient unavailable");
			return false;
		}
		com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeResponse resp =
				agentThrottleSyncClient.authorizeStartupResume(
						taskId, expectedRunEpoch, resolveCurrentWorkerSingletonLock());
		if (resp != null && resp.isAllowed()) {
			startupResumeRetryAttempts.remove(taskId);
			if (!engineStartPendingTaskMap.containsKey(taskId) || getTaskClient(taskId) != null) {
				engineStartPendingTaskMap.remove(taskId);
				logger.info("Skipping re-authorized startup resume for protected task {} ({}): concurrently handled while awaiting TM",
						task.getName(), taskId);
				return false;
			}
			Map<String, Object> attrs = task.getAttrs() != null ? new HashMap<>(task.getAttrs()) : new HashMap<>();
			if (resp.isProtectedRun()) {
				attrs.put("throttleRunEpoch", resp.getRunEpoch());
				attrs.put("throttleProtected", true);
				if (resp.getPolicy() != null) {
					attrs.put("throttlePolicy", resp.getPolicy());
				}
			} else {
				attrs.remove("throttleRunEpoch");
				attrs.remove("throttleProtected");
				attrs.remove("throttlePolicy");
			}
			task.setAttrs(attrs);
			logger.info("Processing re-authorized protected task startup: {} ({}, runEpoch={})",
					task.getName(), taskId, resp.getRunEpoch());
			sendStartTask(task);
			logger.info("Successfully started protected task: {} ({})", task.getName(), taskId);
			return true;
		}
		if (resp != null && resp.isRetryable()) {
			scheduleStartupResumeRetry(task, resp.getReason());
			return false;
		}
		startupResumeRetryAttempts.remove(taskId);
		engineStartPendingTaskMap.remove(taskId);
		logger.warn("Skipped local startup resume for protected task {} ({}): rejected by TM ({})",
				task.getName(), taskId, resp == null ? "null" : resp.getReason());
		return false;
	}

	private static boolean isProtectedStartupResumeTask(TaskDto task) {
		Map<String, Object> attrs = task != null ? task.getAttrs() : null;
		return attrs != null && Boolean.TRUE.equals(attrs.get("throttleProtected"));
	}

	private static long extractProtectedStartupEpoch(TaskDto task) {
		Map<String, Object> attrs = task != null ? task.getAttrs() : null;
		if (attrs == null) {
			return 0L;
		}
		Object raw = attrs.get("throttleRunEpoch");
		if (raw instanceof Number num) {
			return num.longValue();
		}
		if (raw != null) {
			try {
				return Long.parseLong(String.valueOf(raw).trim());
			} catch (NumberFormatException ignored) {
				return 0L;
			}
		}
		return 0L;
	}

	protected String resolveCurrentWorkerSingletonLock() {
		try {
			String tag = com.tapdata.tm.worker.WorkerSingletonLock.getCurrentTag();
			if (StringUtils.isNotBlank(tag)) {
				return tag.trim();
			}
		} catch (Exception ignored) {
			// WorkerSingletonLock not initialized in standalone unit tests
		}
		String envLock = System.getenv("singletonLock");
		return StringUtils.isNotBlank(envLock) ? envLock.trim() : null;
	}

	protected long computeStartupResumeBackoffMillis(int attempt) {
		int shift = Math.max(0, Math.min(attempt - 1, 3));
		return Math.min(STARTUP_RESUME_MAX_BACKOFF_MILLIS, STARTUP_RESUME_BASE_BACKOFF_MILLIS * (1L << shift));
	}

	protected int maxStartupResumeRetryAttempts() {
		return DEFAULT_MAX_STARTUP_RESUME_RETRY_ATTEMPTS;
	}

	private void scheduleStartupResumeRetry(TaskDto task, String reason) {
		if (destroying || task == null || task.getId() == null) {
			return;
		}
		String taskId = task.getId().toHexString();
		if (!engineStartPendingTaskMap.containsKey(taskId) || getTaskClient(taskId) != null) {
			startupResumeRetryAttempts.remove(taskId);
			engineStartPendingTaskMap.remove(taskId);
			return;
		}
		int attempt = startupResumeRetryAttempts.merge(taskId, 1, Integer::sum);
		int maxAttempts = maxStartupResumeRetryAttempts();
		if (attempt > maxAttempts) {
			startupResumeRetryAttempts.remove(taskId);
			engineStartPendingTaskMap.remove(taskId);
			logger.error("Giving up local startup resume for protected task {} ({}) after {} transient failures (lastReason={}); releasing startup ping refresh so TM timeout guard can surface status",
					task.getName(), taskId, maxAttempts, reason);
			return;
		}
		long delayMs = computeStartupResumeBackoffMillis(attempt);
		logger.warn("Deferring local startup resume for protected task {} ({}) on transient control-plane failure (attempt={}/{}, retryInMs={}, reason={})",
				task.getName(), taskId, attempt, maxAttempts, delayMs, reason);
		if (!engineStartTaskScheduler.isShutdown()) {
			engineStartTaskScheduler.schedule(() -> {
				if (!destroying && engineStartPendingTaskMap.containsKey(taskId) && getTaskClient(taskId) == null) {
					if (!engineStartTaskQueue.offer(task)) {
						logger.warn("Failed to re-enqueue protected startup resume task {} ({}): startup queue rejected entry",
								task.getName(), taskId);
					}
				}
			}, delayMs, TimeUnit.MILLISECONDS);
		}
	}

	/**
	 * Calculate batch size for concurrent task startup
	 * Uses 70% of thread pool size, with minimum guarantee of 1
	 *
	 * @return batch size for concurrent task startup
	 */
	private static int calculateBatchSize() {
		int threadPoolSize = Runtime.getRuntime().availableProcessors() + 1;
		int batchSize = (int) Math.ceil(threadPoolSize * BATCH_SIZE_RATIO);
		int result = Math.max(batchSize, MIN_BATCH_SIZE);

		LogManager.getLogger(TapdataTaskScheduler.class).info(
			"Calculated batch size for task startup: {} (thread pool size: {}, ratio: {}%, min: {})",
			result, threadPoolSize, (int)(BATCH_SIZE_RATIO * 100), MIN_BATCH_SIZE
		);

		return result;
	}

	/**
	 * 应用 startTask 方法的限流控制
	 * 确保任何调用 startTask 的方法都不会超过 5 秒一个的频率
	 * 已废弃，使用 applyBatchStartTaskRateLimit 替代
	 *
	 * @deprecated Use {@link #applyBatchStartTaskRateLimit(TaskDto)} instead
	 */
	@Deprecated
	public void applyStartTaskRateLimit(TaskDto taskDto) {
		synchronized (startTaskLock) {
			long currentTime = System.currentTimeMillis();
			long timeSinceLastStart = currentTime - lastStartTaskTime;

			if (timeSinceLastStart < START_TASK_RATE_LIMIT_MILLIS) {
				long waitTime = START_TASK_RATE_LIMIT_MILLIS - timeSinceLastStart;
				logger.info("Rate limiting startTask for task {} ({}), waiting {}ms to maintain 5-second interval",
					taskDto.getName(), taskDto.getId().toHexString(), waitTime);

				try {
					Thread.sleep(waitTime);
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					logger.warn("Rate limit wait interrupted for task {} ({})",
						taskDto.getName(), taskDto.getId().toHexString());
					throw new RuntimeException("Rate limit wait interrupted", e);
				}
			}

			// 更新最后执行时间
			lastStartTaskTime = System.currentTimeMillis();
			logger.debug("StartTask rate limit applied for task {} ({}), last execution time updated to {}",
				taskDto.getName(), taskDto.getId().toHexString(), lastStartTaskTime);
		}
	}

	/**
	 * 启动并发控制：获取一个启动许可，限制同时启动的任务数不超过 {@code maxConcurrentStartTask}。
	 * 许可用完即还——必须由 {@link #releaseStartTaskPermit()} 成对归还（见 startTask 的 finally）。
	 *
	 * <p>历史缺陷（TAP-12028/TAP-12108）：旧实现只在"凑满一整批 batchSize"时才批量 release，
	 * 且初始许可数与运行期归还阈值可能不一致，导致 release 从不触发、许可只减不还，最终耗尽为 0，
	 * 所有任务永久阻塞在 acquire。现改为 acquire/release 严格成对，彻底消除该泄漏。
	 *
	 * @param taskDto the task to start
	 */
	public void applyBatchStartTaskRateLimit(TaskDto taskDto) {
		try {
			// 获取一个启动许可（上限 = maxConcurrentStartTask），阻塞直到有空位
			startTaskSemaphore.acquire();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new RuntimeException(String.format("Interrupted while acquiring start-task permit for %s (%s)",
				taskDto.getName(), taskDto.getId().toHexString()), e);
		}
	}

	/**
	 * 归还一个启动许可，与 {@link #applyBatchStartTaskRateLimit(TaskDto)} 成对使用。
	 */
	public void releaseStartTaskPermit() {
		startTaskSemaphore.release();
	}

	protected void startTask(TaskDto taskDto) {
		final String taskId = taskDto.getId().toHexString();
		if (deferStartUntilCacheCleanupCompletes(taskId, taskDto)) {
			return;
		}
		TaskClient<TaskDto> taskClient = getTaskClient(taskId);
		if (null != taskClient) {
			// 正在执行的任务，只更新状态
			String status = taskClient.getStatus();
			logger.info("The [task {}, id {}, status {}] is being executed, ignore the scheduling", taskDto.getName(), taskId, status);
			Optional.ofNullable(ObsLoggerFactory.getInstance().getObsLogger(taskId))
				.ifPresent(log -> log.info("This task is already running"));
			clientMongoOperator.updateById(new Update(), taskStatusResource(taskDto, "running"), taskId, TaskOpRespDto.class);
			return;
		}

		ObsLoggerFactory.getInstance().removeTaskLoggerClearMark(taskDto);
		boolean permitAcquired = false;
		AtomicBoolean startSubmitted = new AtomicBoolean(false);
		try {
			logger.info("The task to be scheduled is found, task name {}, task id {}", taskDto.getName(), taskId);
			TmStatusService.addNewTask(taskId);

			// Claim the task first so TM immediately moves wait_run→running; if this fails the
			// task is still in scheduling/wait_run and we abort rather than start a phantom job.
			TaskOpRespDto taskOpRespDto = clientMongoOperator.updateById(new Update(), taskStatusResource(taskDto, "running"), taskId, TaskOpRespDto.class);
			if (null == taskOpRespDto || !taskOpRespDto.getSuccessIds().contains(taskId)) {
				// 防止任务异常状态下再次启动任务
				throw new RuntimeException("Update task status to 'running' failed");
			}

			// Apply rate limiting after claiming: TM already knows the task is running so the
			// wait_run overtime timer will not fire while we wait here.
			applyBatchStartTaskRateLimit(taskDto);
			permitAcquired = true;

			// 使用 computeIfAbsent 防止创建重复的 TaskClient
			taskClientMap.computeIfAbsent(taskId, id -> {
				openThrottleRuntimeIfConfigured(taskDto);
				startSubmitted.set(true);
				return hazelcastTaskService.startTask(taskDto);
			});
		} catch (Throwable e) {
			boolean stoppedCleanly = false;
			if (TmUnavailableException.isInstance(e)) {
				logger.warn("Start task {} failed because TM unavailable: {}", taskDto.getName(), e.getMessage());
			} else {
				taskClient = getTaskClient(taskId);
				if (null != taskClient) {
					stoppedCleanly = taskClient.stop();
					logger.error("Start task {} failed, current status '{}', {}", taskDto.getName(), taskClient.getStatus(), e.getMessage(), e);
				} else {
					logger.error("Start task {} failed {}", taskDto.getName(), e.getMessage(), e);
				}
			}
			if (!startSubmitted.get()) {
				reportStartFailureThrottleStopEvidence(taskDto, true, "Start task failed before submit: " + e.getMessage());
			} else if (stoppedCleanly) {
				closeThrottleRuntimeOnStop(taskDto, true, "Start task failed and stopped cleanly: " + e.getMessage());
			} else {
				fenceThrottleRuntimeOnUncertainStop(taskDto, "Start task failed with uncertain job state: " + e.getMessage());
			}
			if (!TmUnavailableException.isInstance(e)) {
				CompletableFuture.runAsync(() -> clientMongoOperator.updateById(new Update(), taskStatusResource(taskDto, "runError"), taskId, TaskDto.class)).join();
			}
			if (ObsLoggerFactory.getInstance().getObsLogger(taskDto) != null) {
				ObsLoggerFactory.getInstance().getObsLogger(taskDto).error( "Start task failed: " + e.getMessage(), e);
			}
			ObsLoggerFactory.getInstance().removeTaskLoggerMarkRemove(taskDto);
			Optional.of(taskDto).ifPresent(task -> ConnectorConstant.TASK_STATUS_GAUGE.set(1, taskId, task.getName(), task.getSyncType()));
		} finally {
			// 与 applyBatchStartTaskRateLimit 成对归还许可；无论启动成功或失败都归还，杜绝许可泄漏（TAP-12108）
			if (permitAcquired) {
				releaseStartTaskPermit();
			}
			ThreadContext.clearAll();
		}
	}

	private String checkTaskCanStart(String taskId) {
		Query query = Query.query(where("_id").is(taskId));
		query.fields().include("status").include("_id").include("name");
		TaskDto taskDto = clientMongoOperator.findOne(query, ConnectorConstant.TASK_COLLECTION, TaskDto.class);
		if (!taskDto.getStatus().equals(TaskDto.STATUS_WAIT_RUN) && !taskDto.getStatus().equals(TaskDto.STATUS_RUNNING)) {
			return String.format("Found task[%s(%s)] status is %s, will not start this task", taskDto.getName(), taskDto.getId().toHexString(), taskDto.getStatus());
		}
		return "";
	}

	/**
	 * 扫描状态为force stopping状态的编排任务，执行强制停止
	 */
	public void forceStoppingTask() {
		Thread.currentThread().setName(String.format(ConnectorConstant.STOP_TASK_THREAD, instanceNo));
		try {
			scanAndInternalStopRescheduledTasks();

			for (Map.Entry<String, TaskClient<TaskDto>> entry : taskClientMap.entrySet()) {
				TaskClient<TaskDto> taskClient = entry.getValue();
				final TaskDto taskDto = taskClient.getTask();
				final TaskDto stopTask = findStopTask(taskDto.getId().toHexString());
				if (stopTask != null) {
					sendStopTask(taskDto.getId().toHexString());
				}
			}

			if (AppType.currentType().isCloud()) return;

			List<TaskDto> timeoutStoppingTasks = findStoppingTasks();
			for (TaskDto timeoutStoppingTask : timeoutStoppingTasks) {
				final String taskId = timeoutStoppingTask.getId().toHexString();
				clientMongoOperator.updateById(new Update(), taskStatusResource("stopped"), taskId, TaskDto.class);
			}
		} catch (Exception e) {
			logger.error("Scan force stopping data flow failed {}", e.getMessage(), e);
		}
	}

	/**
	 * 检查出错的编排任务，执行强制停止
	 */
	@Scheduled(fixedDelay = 5000L)
	public void errorOrStopTask() {
		Thread.currentThread().setName(String.format(ConnectorConstant.INTERNAL_STOP_TASK_THREAD, instanceNo));
		try {
			for (Map.Entry<String, TaskClient<TaskDto>> entry : taskClientMap.entrySet()) {
				TaskClient<TaskDto> taskClient = entry.getValue();
				final String taskId = taskClient.getTask().getId().toHexString();
				if (TmStatusService.isNotAllowReport(taskId)) {
					continue;
				}
				if (!taskClient.isRunning()) {
					taskLock.tryRun(taskId, () -> {
						// isRunning() is checked outside taskLock: the stop operation may have already reported and
						// removed this client, or a new run may have replaced it. Reporting again would hit the next run.
						if (taskClientMap.get(taskId) != taskClient) {
							logger.info("Skip reporting terminal status of task {}[{}], task client has been removed or replaced, taskRecordId: {}",
									taskClient.getTask().getName(), taskId, taskClient.getTask().getTaskRecordId());
							return;
						}
						StopTaskResource stopTaskResource = null;
						TerminalMode terminalMode = taskClient.getTerminalMode();
						if (heartbeatRecoveryOwnsRetry(taskClient, terminalMode)) return;
						if (TerminalMode.STOP_GRACEFUL == terminalMode) {
							stopTaskResource = StopTaskResource.STOPPED;
						} else if (TerminalMode.COMPLETE == terminalMode) {
                            // 确保任务启动周期大于 5 秒，让指标上报一次
                            if (System.currentTimeMillis() - taskClient.getCreateTime() < 5000) return;

                            stopTaskResource = StopTaskResource.COMPLETE;
                        } else if (TerminalMode.INTERNAL_STOP == terminalMode) {
							if (taskClient.stop()) {
								clearTaskCacheAfterStopped(taskClient);
								clearTaskRetryCache(taskId);
								closeThrottleRuntimeOnStop(taskClient.getTask(), true, "Task internally stopped");
							}
						} else {
							logger.warn("Task status to error: {}", terminalMode);
							TaskThrottleRuntime activeThrottle = TaskThrottleRuntimeRegistry.getInstance().getActive(taskId);
							if (activeThrottle != null && activeThrottle.isFenced()) {
								ObsLoggerFactory.getInstance().getObsLogger(taskClient.getTask())
										.warn("Task [{}] local auto-retry skipped because throttle runtime is fenced: {}",
												taskClient.getTask().getName(), activeThrottle.getFenceReason());
								TaskThrottleRuntimeRegistry.getInstance().markTaskStopping(taskId);
								if (taskClient.stop()) {
									clearTaskCacheAfterStopped(taskClient);
									clearTaskRetryCache(taskId);
									closeThrottleRuntimeOnStop(taskClient.getTask(), true,
											"Local task stopped after throttle fence: " + activeThrottle.getFenceReason());
								}
							} else if (activeThrottle != null && activeThrottle.getLogRetentionMonitor().shouldStopAutoRetry()) {
								stopTaskResource = StopTaskResource.RUN_ERROR;
								ObsLoggerFactory.getInstance().getObsLogger(taskClient.getTask())
										.warn("Task [{}] cannot auto-retry because CDC log position expired: {}",
												taskClient.getTask().getName(), activeThrottle.getLogRetentionMonitor().getExpiredReason());
							} else {
								TaskRetryService taskRetryService = TaskRetryFactory.getInstance().getTaskRetryService(taskId).orElse(null);
								if (null != taskRetryService) {
									TaskRetryService.TaskRetryResult taskRetryResult = taskRetryService.canTaskRetry(taskClient.getError());
									if (taskRetryResult.isCanRetry()) {
										TaskThrottleRuntimeRegistry.getInstance().markTaskStopping(taskId);
										boolean stop = taskClient.stop();
										if (stop) {
											TaskDto taskDto = safeQueryTaskById(taskId);
											RetryGuardDecision guardDecision = evaluateLocalAutoRetryGuard(taskDto, activeThrottle);
											if (guardDecision == RetryGuardDecision.PROCEED) {
												if (taskDto != null && taskDto.getDag() == null
														&& taskClient.getTask() != null && taskClient.getTask().getDag() != null) {
													taskDto.setDag(taskClient.getTask().getDag());
												}
												ConnectorConstant.TASK_STATUS_GAUGE.set(2, taskId, taskClient.getTask().getName(), taskClient.getTask().getSyncType());
												clearTaskCacheAfterStopped(taskClient);
												ObsLoggerFactory.getInstance().getObsLogger(taskClient.getTask()).info("Resume task[{}]", taskClient.getTask().getName());
												long retryStartTime = System.currentTimeMillis();
												sendStartTask(taskDto);
												taskRetryTimeMap.put(taskId, retryStartTime);
											} else if (guardDecision == RetryGuardDecision.ABORT_REPORT_STOPPED) {
												stopTaskResource = StopTaskResource.STOPPED;
												ObsLoggerFactory.getInstance().getObsLogger(taskClient.getTask())
														.info("Task [{}] local auto-retry skipped because task is stopping",
																taskClient.getTask().getName());
											} else if (guardDecision == RetryGuardDecision.ABORT_REPORT_RUN_ERROR) {
												stopTaskResource = StopTaskResource.RUN_ERROR;
												ObsLoggerFactory.getInstance().getObsLogger(taskClient.getTask())
														.warn("Task [{}] local auto-retry aborted with error by throttle guard",
																taskClient.getTask().getName());
											} else {
												clearTaskCacheAfterStopped(taskClient);
												clearTaskRetryCache(taskId);
												closeThrottleRuntimeOnStop(taskClient.getTask(), true,
														"Local auto-retry aborted: throttle authorization or task ownership changed");
												ObsLoggerFactory.getInstance().getObsLogger(taskClient.getTask())
														.warn("Task [{}] local auto-retry aborted locally because throttle authorization or task ownership changed",
																taskClient.getTask().getName());
											}
										}
									} else {
										stopTaskResource = StopTaskResource.RUN_ERROR;
										if (StringUtils.isNotBlank(taskRetryResult.getCantRetryReason())) {
											ObsLoggerFactory.getInstance().getObsLogger(taskClient.getTask())
													.info("Task [{}] cannot retry, reason: {}", taskClient.getTask().getName(), taskRetryResult.getCantRetryReason());
										}
									}
								} else {
									stopTaskResource = StopTaskResource.RUN_ERROR;
								}
							}
						}
						if (null != stopTaskResource) {
							taskClient.getTask().setSnapShotInterrupt(true);
							stopTaskAndClear(taskClient, stopTaskResource, taskId);
						}
					}, 1L, TimeUnit.SECONDS);
				}
			}
		} catch (Exception e) {
			logger.error("Scan force stopping data flow failed {}", e.getMessage(), e);
		}
	}




	private void scanAndInternalStopRescheduledTasks() {
		for (Map.Entry<String, TaskClient<TaskDto>> entry : taskClientMap.entrySet()) {
			TaskClient<TaskDto> taskClient = entry.getValue();
			if (taskClient == null || taskClient.getTask() == null || taskClient.getTask().getId() == null) {
				continue;
			}
			String taskId = taskClient.getTask().getId().toHexString();
			if (!isTaskRescheduledToAnotherAgent(taskId)) {
				TmStatusService.setAllowReport(taskId);
			} else if (taskClientMap.remove(taskId, taskClient)) {
				// The TM query above runs outside taskLock: meanwhile the stop operation may have removed this client,
				// or a new run may have replaced it. Removing by key would stop that new run, so remove only this client.
				internalStopTaskClientMap.put(taskId, taskClient);
				TmStatusService.removeTask(taskId);
				logger.info("TaskHA event=internal_stop_rescheduled_task taskId={} taskName={} localAgentId={}",
						taskId, taskClient.getTask().getName(), instanceNo);
			} else {
				logger.info("TaskHA event=skip_internal_stop_rescheduled_task taskId={} taskName={} localAgentId={} reason=task_client_removed_or_replaced",
						taskId, taskClient.getTask().getName(), instanceNo);
			}
		}
	}

	private boolean isTaskRescheduledToAnotherAgent(String taskId) {
		Criteria rescheduleCriteria = where("_id").is(taskId).andOperator(where("agentId").ne(instanceNo), where("agentId").ne(null));
		Query query = new Query(rescheduleCriteria);
		query.fields().include("id").include("status").include("agentId");
		final List<TaskDto> subTaskDtos = clientMongoOperator.find(query, ConnectorConstant.TASK_COLLECTION, TaskDto.class);
		return CollectionUtils.isNotEmpty(subTaskDtos);
	}

	private void internalStopTask() {
		Thread.currentThread().setName(String.format(ConnectorConstant.INTERNAL_STOP_TASK_THREAD, instanceNo));
		try {
			Iterator<Map.Entry<String, TaskClient<TaskDto>>> iterator = internalStopTaskClientMap.entrySet().iterator();
			while (iterator.hasNext()) {
				Map.Entry<String, TaskClient<TaskDto>> entry = iterator.next();
				TaskClient<TaskDto> taskClient = entry.getValue();
				final String taskId = taskClient.getTask().getId().toHexString();
				TaskThrottleRuntimeRegistry.getInstance().markTaskStopping(taskId);
				final boolean stop = taskClient.stop();
				if (stop) {
					// 清理必须异步、且必须在 taskLock 内登记，两点缺一不可：
					// 1) 本方法跑在 taskControlScheduler 上，而它是单线程的（ThreadPoolTaskScheduler 默认
					//    poolSize=1），同一条线程还驱动 scheduledTask（wait_run 扫描）与 forceStoppingTask，
					//    在这里同步 destroy 一旦阻塞，本引擎就再也扫不到待启动任务；
					// 2) 登记 cacheCleanupFutures 要与 startTask 的 defer 检查互斥，否则它可以插在
					//    defer 检查与其后 HazelcastTaskService 那次 registerCache 之间，让那次启动撞上清理标记。
					// 拿不到锁就留到下一轮（10s 后）再处理。
					if (!taskLock.tryRun(taskId, () -> scheduleCacheDestroy(taskClient), 1L, TimeUnit.SECONDS)) {
						logger.warn("Schedule cache destruction of internally stopped task {}[{}] failed because of task lock, will retry later",
								taskClient.getTask().getName(), taskId);
						continue;
					}
					clearTaskRetryCache(taskId);
					closeThrottleRuntimeOnStop(taskClient.getTask(), true, "Task internally stopped");
					ObsLoggerFactory.getInstance().removeTaskLoggerMarkRemove(taskClient.getTask());
					iterator.remove();
				}
			}
		} catch (InterruptedException e) {
			// taskLock.tryRun 会抛：中断意味着引擎在关停，重置中断位后交回调度线程，不当成扫描失败
			Thread.currentThread().interrupt();
			logger.info("Scan internal stopping data flow interrupted, will not continue this round");
		} catch (Exception e) {
			logger.error("Scan internal stopping data flow failed {}", e.getMessage(), e);
		}
	}

	private static void clearTaskRetryCache(String taskId) {
		TaskRetryFactory.getInstance().removeTaskRetryService(taskId);
		taskRetryTimeMap.remove(taskId);
	}

	protected void resetTaskRetryServiceIfNeed() {
		try {
			Iterator<Map.Entry<String, Long>> iterator = taskRetryTimeMap.entrySet().iterator();
			while (iterator.hasNext()){
				Map.Entry<String, Long> entry = iterator.next();
				String taskId = entry.getKey();
				Long taskRetryStartTimeMs = entry.getValue();
				if (StringUtils.isBlank(taskId) || null == taskRetryStartTimeMs) {
					continue;
				}
				TaskRetryService taskRetryService = TaskRetryFactory.getInstance().getTaskRetryService(taskId).orElse(null);
				if (null == taskRetryService) {
					continue;
				}
				long taskRetrySucceedTimeMs = TimeUnit.HOURS.toMillis(1L);
				long currentTimeMillis = System.currentTimeMillis();
				if (currentTimeMillis - taskRetryStartTimeMs >= taskRetrySucceedTimeMs) {
					// Silent-recovery fallback: drive milestone.retrying=false and clear functionRetryStatus
					// for each PDK invoker before releasing the engine-side retry state. Without this,
					// storeMilestone() keeps re-persisting retrying=true every 5s.
					HazelcastPdkBaseNode.triggerTaskRetryCleanupHooks(taskId);
					taskRetryService.reset();
					ObsLogger obsLogger = ObsLoggerFactory.getInstance().getObsLogger(taskId);
					if (null != obsLogger) {
						TaskClient<TaskDto> taskDtoTaskClient = taskClientMap.get(taskId);
						if (null != taskDtoTaskClient) {
							obsLogger.trace(String.format("Reset task [%s] retry time", taskDtoTaskClient.getTask().getName()));
						}
					}
					iterator.remove();
				}
			}
		} catch (Throwable ignored) {
		}
	}

	private void removeTask(String taskId) {
		taskClientMap.remove(taskId);
		TmStatusService.removeTask(taskId);
	}

	/**
	 * 查找超时未停止的编排任务
	 *
	 * @return
	 */
	protected List<TaskDto> findStoppingTasks() {
		long jobHeartTimeout = getJobHeartTimeout();
		long expiredTimeMillis = System.currentTimeMillis() - jobHeartTimeout;
		Criteria timeoutCriteria = where("status").is(TaskDto.STATUS_STOPPING)
				.orOperator(
						where("pingTime").lt(Double.valueOf(String.valueOf(expiredTimeMillis))),
						where("pingTime").is(null),
						where("pingTime").exists(false));

		Query query = new Query(timeoutCriteria);
		query.fields().include("id").include("status").include("agentId").include("taskRecordId");
		return clientMongoOperator.find(query, ConnectorConstant.TASK_COLLECTION, TaskDto.class);
	}

	/**
	 * 查找停止的编排任务
	 *
	 * @param taskId
	 * @return
	 */
	private TaskDto findStopTask(String taskId) {
		Criteria timeoutCriteria = where("_id").is(taskId)
				.orOperator(
						where("status").is(TaskDto.STATUS_STOPPING),
						where("status").is(TaskDto.STATUS_STOP)
				);

		Query query = new Query(timeoutCriteria);
		query.fields().include("id").include("status");
		final List<TaskDto> subTaskDtos = clientMongoOperator.find(query, ConnectorConstant.TASK_COLLECTION, TaskDto.class);
		return CollectionUtils.isNotEmpty(subTaskDtos) ? subTaskDtos.get(0) : null;
	}

	public boolean stopTaskCallAssignApi(TaskClient<TaskDto> taskClient, StopTaskResource stopTaskResource) {
		if (taskClient == null || taskClient.getTask() == null || StringUtils.isBlank(taskClient.getTask().getId().toHexString())) {
			return true;
		}
		TaskThrottleRuntimeRegistry.getInstance().markTaskStopping(taskClient.getTask().getId().toHexString());
		final boolean stop = taskClient.stop();
		if (stop) {
			if (stopTaskResource.equals(StopTaskResource.RUN_ERROR)) {
				ConnectorConstant.TASK_STATUS_GAUGE.set(1, taskClient.getTask().getId().toHexString(), taskClient.getTask().getName(), taskClient.getTask().getSyncType());
			}
			final TaskDto task = taskClient.getTask();
			final String taskName = task.getName();
			final String taskId = task.getId().toHexString();

			Optional.ofNullable(ObsLoggerFactory.getInstance().getObsLogger(taskId)).ifPresent(log -> log.info("Task stopped."));

			String resource = ConnectorConstant.TASK_COLLECTION + "/" + stopTaskResource.getResource();
			try {
				logger.info("Call {} api to modify task [{}] status", resource, taskName);
				AtomicBoolean success = new AtomicBoolean(true);
				CompletableFuture.runAsync(() -> {
					TaskOpRespDto taskOpRespDto = clientMongoOperator.updateById(new Update(), taskStatusResource(task, stopTaskResource.getResource()), taskId, TaskOpRespDto.class);
					if (CollectionUtils.isEmpty(taskOpRespDto.getSuccessIds())) {
						success.set(false);
					}
				}).join();
				return success.get();
			} catch (Exception e) {
				if (StringUtils.isNotBlank(e.getMessage()) && e.getMessage().contains("Transition.Not.Supported")) {
					// 违反TM状态机，说明该事件对TM当前状态已无意义（例如这一轮已结束、任务已被重新调度），不再重试，也不能改报 runError：
					// SCHEDULING/WAIT_RUN 接受 ERROR，改报会把刚拉起的新一轮打成 error（TAP-13143）
					logger.warn("Call api to modify task status to {} rejected by TM state machine, ignore it, message: {}", resource, e.getMessage());
					return true;
				} else {
					logger.warn("Call stop task api failed, api uri: {}, task: {}[{}]", resource, taskName, taskId, e);
				}
			}
		}
		return false;
	}

	private void clearTaskCacheAfterStopped(TaskClient<TaskDto> taskClient) {
		if (null == taskClient) {
			return;
		}
		String taskId = taskClient.getTask().getId().toHexString();
		try {
			removeTask(taskId);
			logger.trace("Remove memory task client succeed, task: {}[{}]",
					taskClient.getTask().getName(), taskClient.getTask().getId());
		} catch (Exception e) {
			throw new RuntimeException(String.format("Remove memory task client failed, task: %s[%s]",
				taskClient.getTask().getName(), taskClient.getTask().getId()), e);
		}
		scheduleCacheDestroy(taskClient);
	}

	private void scheduleCacheDestroy(TaskClient<TaskDto> taskClient) {
		TaskDto task = taskClient.getTask();
		String cacheName = taskClient.getCacheName();
		if (StringUtils.isEmpty(cacheName)) {
			return;
		}
		String taskId = task.getId().toHexString();
		CompletableFuture<Void> cleanupFuture = new CompletableFuture<>();
		CompletableFuture<Void> runningCleanup = cacheCleanupFutures.putIfAbsent(taskId, cleanupFuture);
		if (null != runningCleanup) {
			logger.warn("Cache destruction is already running, task: {}[{}]", task.getName(), taskId);
			return;
		}
		try {
			cacheCleanupThreadPool.execute(() -> runCacheDestroy(task, cacheName, cleanupFuture));
			warnIfCacheDestroyStuck(task, taskId, cleanupFuture);
		} catch (RejectedExecutionException e) {
			cacheCleanupFutures.remove(taskId, cleanupFuture);
			cleanupFuture.completeExceptionally(e);
			logger.warn("Submit cache destruction failed, task: {}[{}]", task.getName(), taskId, e);
		}
	}

	/**
	 * 同一任务的启动会一直等自己这一代缓存清理结束（不能带超时：destroy 是物理销毁，抢跑会抹掉新一代缓存的数据）。
	 * 所以清理卡死时任务确实会停在启动中，这里至少要把它喊出来，而不是静默等待。
	 */
	private void warnIfCacheDestroyStuck(TaskDto task, String taskId, CompletableFuture<Void> cleanupFuture) {
		CompletableFuture.runAsync(() -> {
			if (!cleanupFuture.isDone()) {
				logger.warn("Cache destruction of task {}[{}] has been running for over {} ms, "
								+ "starting this task stays deferred until it returns",
						task.getName(), taskId, CACHE_CLEANUP_STUCK_WARN_MS);
			}
		}, CompletableFuture.delayedExecutor(CACHE_CLEANUP_STUCK_WARN_MS, TimeUnit.MILLISECONDS));
	}

	private void runCacheDestroy(TaskDto task, String cacheName, CompletableFuture<Void> cleanupFuture) {
		String taskId = task.getId().toHexString();
		Throwable failure = null;
		try {
			messageDao.destroyCache(task, cacheName);
			logger.trace("Destroy memory task client cache succeed, task: {}[{}]", task.getName(), taskId);
		} catch (Throwable e) {
			failure = e;
			logger.error("Destroy memory task client cache failed, task: {}[{}]", task.getName(), taskId, e);
		} finally {
			// Remove only this cleanup generation before waking a deferred start. An older
			// cleanup must never clear a newer generation registered for the same task.
			cacheCleanupFutures.remove(taskId, cleanupFuture);
			if (null == failure) {
				cleanupFuture.complete(null);
			} else {
				cleanupFuture.completeExceptionally(failure);
			}
		}
	}

	private boolean deferStartUntilCacheCleanupCompletes(String taskId, TaskDto taskDto) {
		CompletableFuture<Void> cleanupFuture = cacheCleanupFutures.get(taskId);
		if (null == cleanupFuture) {
			return false;
		}
		TaskDto previous = startsWaitingForCacheCleanup.put(taskId, taskDto);
		if (null == previous) {
			cleanupFuture.whenComplete((ignored, throwable) -> {
				TaskDto waitingTask = startsWaitingForCacheCleanup.remove(taskId);
				if (null != waitingTask && !destroying) {
					if (null != throwable) {
						logger.warn("Cache destruction failed before restarting task {}[{}], continue starting",
								waitingTask.getName(), taskId, throwable);
					}
					sendStartTask(waitingTask);
				}
			});
		}
		logger.info("Defer starting task {}[{}] until cache destruction generation completes", taskDto.getName(), taskId);
		return true;
	}

	private void addAgentIdUpdate(Update update) {
		update.set("agentId", instanceNo);
	}

	private String taskStatusResource(String statusResource) {
		return new StringBuilder(ConnectorConstant.TASK_COLLECTION).append("/").append(statusResource).toString();
	}

	private String taskStatusResource(TaskDto taskDto, String statusResource) {
		StringBuilder resource = new StringBuilder(taskStatusResource(statusResource));
		List<String> queryParams = new ArrayList<>();
		if (StringUtils.isNotBlank(instanceNo)) {
			queryParams.add("agentId=" + encodeQueryParam(instanceNo));
		}
		if (taskDto != null && StringUtils.isNotBlank(taskDto.getTaskRecordId())) {
			queryParams.add("taskRecordId=" + encodeQueryParam(taskDto.getTaskRecordId()));
		}
		if (CollectionUtils.isNotEmpty(queryParams)) {
			resource.append("?").append(String.join("&", queryParams));
		}
		return resource.toString();
	}

	private String encodeQueryParam(String value) {
		return URLEncoder.encode(value, StandardCharsets.UTF_8);
	}

	private long getJobHeartTimeout() {
		return settingService.getLong("jobHeartTimeout", 60000L);
	}

	protected void stopTask(String taskId) {
		startsWaitingForCacheCleanup.remove(taskId);
		TaskClient<TaskDto> taskDtoTaskClient = taskClientMap.get(taskId);
		if (null == taskDtoTaskClient) {
			try {
				clientMongoOperator.updateById(new Update(), taskStatusResource(null, "stopped"), taskId, TaskDto.class);
				Optional.ofNullable(ObsLoggerFactory.getInstance().getObsLogger(taskId)).ifPresent(log -> log.info("This task already stopped."));
			} catch (Exception e) {
				logger.warn(e.getMessage(), e);
			}
			return;
		}
		taskDtoTaskClient.terminalMode(TerminalMode.STOP_GRACEFUL);
		taskDtoTaskClient.getTask().setSnapShotInterrupt(true);
		stopTaskAndClear(taskDtoTaskClient, StopTaskResource.STOPPED, taskId);
	}

	private void stopTaskAndClear(TaskClient<TaskDto> taskDtoTaskClient, StopTaskResource stopped, String taskId) {
		if (stopTaskCallAssignApi(taskDtoTaskClient, stopped)) {
			clearTaskCacheAfterStopped(taskDtoTaskClient);
			clearTaskRetryCache(taskId);
			closeThrottleRuntimeOnStop(taskDtoTaskClient.getTask(), true, "Task stopped cleanly: " + stopped);
			ObsLoggerFactory.getInstance().removeTaskLoggerMarkRemove(taskDtoTaskClient.getTask());
		}
	}

	public static String resolveThrottleTenantId(TaskDto taskDto, TaskThrottlePolicyDto policyDto) {
		if (policyDto != null && policyDto.getTenantId() != null && !policyDto.getTenantId().isBlank()) {
			return policyDto.getTenantId().trim();
		}
		if (taskDto != null && taskDto.getCustomId() != null && !taskDto.getCustomId().isBlank()) {
			return taskDto.getCustomId().trim();
		}
		if (taskDto != null && taskDto.getUserId() != null && !taskDto.getUserId().isBlank()) {
			return taskDto.getUserId().trim();
		}
		return "";
	}

	protected enum RetryGuardDecision {
		PROCEED,
		ABORT_LOCAL_ONLY,
		ABORT_REPORT_STOPPED,
		ABORT_REPORT_RUN_ERROR
	}

	protected boolean canProceedLocalAutoRetryWithThrottleGuard(TaskDto freshTaskDto, TaskThrottleRuntime activeThrottle) {
		return evaluateLocalAutoRetryGuard(freshTaskDto, activeThrottle) == RetryGuardDecision.PROCEED;
	}

	protected RetryGuardDecision evaluateLocalAutoRetryGuard(TaskDto freshTaskDto, TaskThrottleRuntime activeThrottle) {
		if (activeThrottle != null && activeThrottle.getLogRetentionMonitor().shouldStopAutoRetry()) {
			return RetryGuardDecision.ABORT_REPORT_RUN_ERROR;
		}
		if (activeThrottle != null && activeThrottle.isFenced()) {
			return RetryGuardDecision.ABORT_LOCAL_ONLY;
		}
		Map<String, Object> attrs = freshTaskDto != null ? freshTaskDto.getAttrs() : null;
		boolean freshProtected = attrs != null && Boolean.TRUE.equals(attrs.get("throttleProtected"));
		boolean runtimeProtected = activeThrottle != null && activeThrottle.isProtectedRun();
		if (!freshProtected && !runtimeProtected) {
			// Unthrottled / unprotected tasks follow baseline local retry behavior untouched.
			return RetryGuardDecision.PROCEED;
		}
		if (freshTaskDto == null) {
			return RetryGuardDecision.ABORT_LOCAL_ONLY;
		}
		String status = freshTaskDto.getStatus();
		if (TaskDto.STATUS_STOPPING.equals(status)) {
			return RetryGuardDecision.ABORT_REPORT_STOPPED;
		}
		if (TaskDto.STATUS_STOP.equals(status)) {
			return RetryGuardDecision.ABORT_LOCAL_ONLY;
		}
		String assignedAgent = freshTaskDto.getAgentId();
		if (assignedAgent != null && !assignedAgent.isBlank()
				&& instanceNo != null && !instanceNo.isBlank()
				&& !instanceNo.equals(assignedAgent)) {
			return RetryGuardDecision.ABORT_LOCAL_ONLY;
		}
		if (activeThrottle != null) {
			long localEpoch = activeThrottle.getRunKey().getRunEpoch();
			Object freshEpochObj = attrs != null ? attrs.get("throttleRunEpoch") : null;
			long freshEpoch = (freshEpochObj instanceof Number num) ? num.longValue() : -1L;
			if (freshEpoch > 0L && localEpoch > 0L && freshEpoch != localEpoch) {
				return RetryGuardDecision.ABORT_LOCAL_ONLY;
			}
			// Preserve active runEpoch & latest applied policy across local auto-retry (e.g. after runtime lazy activation or hot update).
			Map<String, Object> mutableAttrs = attrs != null ? new HashMap<>(attrs) : new HashMap<>();
			if (localEpoch > 0L) {
				mutableAttrs.put("throttleRunEpoch", localEpoch);
			}
			mutableAttrs.put("throttleProtected", true);
			TaskThrottlePolicyDto latestPolicy = activeThrottle.getLatestPolicyDto();
			if (latestPolicy != null) {
				mutableAttrs.put("throttlePolicy", latestPolicy);
			}
			freshTaskDto.setAttrs(mutableAttrs);
		}
		return RetryGuardDecision.PROCEED;
	}

	private void openThrottleRuntimeIfConfigured(TaskDto taskDto) {
		if (taskDto == null || taskDto.getId() == null) {
			return;
		}
		String taskId = taskDto.getId().toHexString();
		String taskKind = taskDto.getSyncType();
		Map<String, Object> attrs = taskDto.getAttrs();
		TaskThrottlePolicyDto policyDto = null;
		if (attrs != null) {
			Object policyObj = attrs.get("throttlePolicy");
			if (policyObj instanceof TaskThrottlePolicyDto dto) {
				policyDto = dto;
			} else if (policyObj instanceof Map<?, ?> policyMap) {
				try {
					com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper()
							.configure(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
					policyDto = mapper.convertValue(policyMap, TaskThrottlePolicyDto.class);
				} catch (Exception e) {
					logger.warn("Parse throttlePolicy from task attrs failed for task {}: {}", taskDto.getId(), e.getMessage());
				}
			}
		}
		String tenantId = resolveThrottleTenantId(taskDto, policyDto);
		TaskThrottleRuntimeRegistry registry = TaskThrottleRuntimeRegistry.getInstance();
		Map<String, Set<String>> topology = extractSourceToTargetTopology(taskDto);
		if (topology.isEmpty() && taskDto.getDag() == null) {
			topology = registry.getRunningTaskTopology(taskId);
		}
		registry.registerRunningTask(taskId, tenantId, taskKind, topology);
		if (attrs == null || (!attrs.containsKey("throttlePolicy") && !attrs.containsKey("throttleRunEpoch") && !attrs.containsKey("throttleProtected"))) {
			String normalizedKind = normalizeSupportedThrottleTaskKind(taskKind);
			if (normalizedKind == null) {
				return;
			}
			TaskThrottleRuntime meteringRuntime = registry.openRuntime(
					new TaskRunKey(tenantId, normalizedKind, taskId, 0L), null, false);
			if (meteringRuntime != null && !topology.isEmpty()) {
				meteringRuntime.registerTopology(topology);
			}
			return;
		}
		long runEpoch = 1L;
		Object epochObj = attrs.get("throttleRunEpoch");
		if (epochObj instanceof Number num && num.longValue() >= 0L) {
			runEpoch = num.longValue();
		}
		boolean protectedRun = Boolean.TRUE.equals(attrs.get("throttleProtected"));
		TaskRunKey runKey = new TaskRunKey(tenantId, taskKind, taskId, runEpoch);
		TaskThrottleRuntime runtime = registry.openRuntime(runKey, policyDto, protectedRun || policyDto != null);
		if (runtime != null && !topology.isEmpty()) {
			runtime.registerTopology(topology);
		}
	}

	private static String normalizeSupportedThrottleTaskKind(String rawKind) {
		if (rawKind == null || rawKind.isBlank()) {
			return null;
		}
		String trimmed = rawKind.trim();
		if ("sync".equalsIgnoreCase(trimmed)) {
			return "sync";
		}
		if ("migrate".equalsIgnoreCase(trimmed)) {
			return "migrate";
		}
		if ("logCollector".equalsIgnoreCase(trimmed) || "log_collector".equalsIgnoreCase(trimmed)) {
			return "logCollector";
		}
		return null;
	}

	public static Map<String, Set<String>> extractSourceToTargetTopology(TaskDto taskDto) {
		if (taskDto == null || taskDto.getDag() == null) {
			return Collections.emptyMap();
		}
		DAG dag = taskDto.getDag();
		List<Node> sources = dag.getSourceNodes();
		List<Node> targets = dag.getTargetNodes();
		if (CollectionUtils.isEmpty(sources) || CollectionUtils.isEmpty(targets)) {
			return Collections.emptyMap();
		}
		Set<String> targetIds = new HashSet<>();
		for (Node t : targets) {
			if (t != null && t.getId() != null && !t.getId().isBlank()) {
				targetIds.add(t.getId());
			}
		}
		if (targetIds.isEmpty()) {
			return Collections.emptyMap();
		}
		Map<String, Set<String>> adj = new HashMap<>();
		List<Edge> edges = dag.getEdges();
		if (CollectionUtils.isNotEmpty(edges)) {
			for (Edge edge : edges) {
				if (edge != null && edge.getSource() != null && edge.getTarget() != null) {
					adj.computeIfAbsent(edge.getSource(), k -> new HashSet<>()).add(edge.getTarget());
				}
			}
		}
		Map<String, Set<String>> topology = new HashMap<>();
		for (Node src : sources) {
			if (src == null || src.getId() == null || src.getId().isBlank()) {
				continue;
			}
			Set<String> visited = new HashSet<>();
			Set<String> reachableTargets = new HashSet<>();
			ArrayDeque<String> queue = new ArrayDeque<>();
			queue.add(src.getId());
			visited.add(src.getId());
			while (!queue.isEmpty()) {
				String cur = queue.poll();
				if (targetIds.contains(cur) && !cur.equals(src.getId())) {
					reachableTargets.add(cur);
				}
				for (String next : adj.getOrDefault(cur, Collections.emptySet())) {
					if (visited.add(next)) {
						queue.add(next);
					}
				}
			}
			if (!reachableTargets.isEmpty()) {
				topology.put(src.getId(), Collections.unmodifiableSet(reachableTargets));
			}
		}
		return Collections.unmodifiableMap(topology);
	}

	private void reportStartFailureThrottleStopEvidence(TaskDto taskDto, boolean neverExecutedWrites, String note) {
		if (taskDto == null || taskDto.getId() == null) {
			return;
		}
		String taskId = taskDto.getId().toHexString();
		TaskThrottleRuntimeRegistry registry = TaskThrottleRuntimeRegistry.getInstance();
		if (registry.getActive(taskId) != null) {
			closeThrottleRuntimeOnStop(taskDto, neverExecutedWrites, note);
			return;
		}
		registry.unregisterRunningTask(taskId);
		if (!neverExecutedWrites || agentThrottleSyncClient == null) {
			return;
		}
		Map<String, Object> attrs = taskDto.getAttrs();
		if (attrs == null || !Boolean.TRUE.equals(attrs.get("throttleProtected"))) {
			return;
		}
		Object epochObj = attrs.get("throttleRunEpoch");
		long runEpoch = (epochObj instanceof Number num) ? num.longValue() : 0L;
		if (runEpoch <= 0L) {
			return;
		}
		String currentAgentId = registry.getAgentId();
		if (currentAgentId == null || currentAgentId.isBlank() || "unknown-agent".equals(currentAgentId)) {
			currentAgentId = taskDto.getAgentId();
		}
		if (currentAgentId == null || currentAgentId.isBlank()) {
			return;
		}
		long now = System.currentTimeMillis();
		TaskThrottleStopEvidenceDto evidence = registry.signStopEvidence(TaskThrottleStopEvidenceDto.builder()
				.tenantId(resolveThrottleTenantId(taskDto, null))
				.taskKind(taskDto.getSyncType())
				.taskId(taskId)
				.oldAgentId(currentAgentId)
				.oldRunEpoch(runEpoch)
				.source(TaskThrottleStopEvidenceDto.SOURCE_AGENT_GRACEFUL_STOP)
				.evidenceRef(taskId + ":" + runEpoch + "#start-abort-" + now)
				.observedAt(now)
				.submittedBy("agent:" + currentAgentId)
				.processExited(false)
				.writeSettled(true)
				.note(note == null ? "Task failed before starting execution" : note)
				.build());
		try {
			agentThrottleSyncClient.reportStopEvidence(evidence);
		} catch (Exception e) {
			logger.warn("Report start-failure stop evidence failed for task {}: {}", taskId, e.getMessage());
		}
	}

	private void fenceThrottleRuntimeOnUncertainStop(TaskDto taskDto, String reason) {
		var taskOid = taskDto != null ? taskDto.getId() : null;
		if (taskOid == null) {
			return;
		}
		String taskId = taskOid.toHexString();
		TaskThrottleRuntimeRegistry registry = TaskThrottleRuntimeRegistry.getInstance();
		registry.unregisterRunningTask(taskId);
		registry.fenceRuntime(taskId, reason);
	}

	private void closeThrottleRuntimeOnStop(TaskDto taskDto, boolean writesSettled, String note) {
		closeThrottleRuntimeOnStop(taskDto, writesSettled, TaskThrottleRuntimeRegistry.DEFAULT_WRITER_SETTLE_TIMEOUT_MILLIS, note);
	}

	void closeThrottleRuntimeOnStop(TaskDto taskDto, boolean writesSettled, long settleTimeoutMillis, String note) {
		if (taskDto == null || taskDto.getId() == null) {
			return;
		}
		String taskId = taskDto.getId().toHexString();
		TaskThrottleRuntimeRegistry.getInstance().unregisterRunningTask(taskId);
		TaskThrottleStopEvidenceDto evidence = TaskThrottleRuntimeRegistry.getInstance()
				.closeRuntime(taskId, writesSettled, settleTimeoutMillis, note);
		if (evidence != null && writesSettled && !evidence.isWriteSettled()) {
			logger.warn("Throttle stop evidence for task {} downgraded to writeSettled=false because active target writes did not settle within {}ms",
					taskId, Math.max(0L, settleTimeoutMillis));
		}
		if (evidence != null && agentThrottleSyncClient != null) {
			try {
				agentThrottleSyncClient.reportStopEvidence(evidence);
			} catch (Exception e) {
				logger.warn("Report throttle stop evidence failed for task {}: {}", taskId, e.getMessage());
			}
		}
	}

	public TaskClient<TaskDto> getTaskClient(String taskId) {
		if (null == taskClientMap) {
			return null;
		}
		return taskClientMap.get(taskId);
	}

	/** Shares the normal start/stop lock. Never replace a task whose stop is unconfirmed. */
	public boolean recoverHeartbeatTask(TaskClient<TaskDto> expected,
			java.util.function.BooleanSupplier claim,
			java.util.function.BooleanSupplier allowRestart) throws InterruptedException {
		String taskId = expected.getTask().getId().toHexString();
		java.util.concurrent.atomic.AtomicBoolean started = new java.util.concurrent.atomic.AtomicBoolean();
		taskLock.tryRun(taskId, () -> {
			// A deliberate stop (user-initiated STOP_GRACEFUL, or an internal reschedule) must win
			// over recovery: let the normal stop path own it. An ERROR/COMPLETE terminal mode does
			// NOT bail out here, because heartbeatRecoveryOwnsRetry() makes errorOrStopTask() skip its
			// own stop/retry for exactly this client while a recovery is pending, expecting recovery to
			// take over the stop. Bailing out here as well would strand the task: nobody ever stops it,
			// and it dead-locks into BLOCKED once the recovery timeout elapses.
			TerminalMode currentTerminalMode = expected.getTerminalMode();
			if (taskClientMap.get(taskId) != expected
					|| currentTerminalMode == TerminalMode.STOP_GRACEFUL
					|| currentTerminalMode == TerminalMode.INTERNAL_STOP) return;
			TaskDto fresh = findHeartbeatRecoveryTask(taskId);
			if (!heartbeatOwnerMatches(expected.getTask(), fresh) || !claim.getAsBoolean()) return;
			if (!stopHeartbeatTask(expected)) return;
			fresh = findHeartbeatRecoveryTask(taskId);
			if (!heartbeatOwnerMatches(expected.getTask(), fresh) || !allowRestart.getAsBoolean()) return;
			// Fence the recovery request before removing the only local observer. A lost CAS
			// must leave the old client visible for the watchdog/TM to finish fencing it.
			clearTaskCacheAfterStopped(expected);
			// startTask rechecks the server state through the normal running transition.
			startTask(fresh);
			started.set(taskClientMap.get(taskId) != null);
		}, 1L, TimeUnit.SECONDS);
		return started.get();
	}

	protected TaskDto findHeartbeatRecoveryTask(String taskId) {
		return clientMongoOperator.findOne(Query.query(where("_id").is(taskId)), ConnectorConstant.TASK_COLLECTION, TaskDto.class);
	}

	protected boolean stopHeartbeatTask(TaskClient<TaskDto> client) {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
		do {
			if (client.stop()) return true;
			try { TimeUnit.MILLISECONDS.sleep(250); }
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				return false;
			}
		} while (System.nanoTime() < deadline);
		return false;
	}

	protected boolean heartbeatRecoveryOwnsRetry(TaskClient<TaskDto> client, TerminalMode terminalMode) {
		if (terminalMode == TerminalMode.STOP_GRACEFUL || terminalMode == TerminalMode.INTERNAL_STOP
				|| !HeartbeatWatchdog.enabled(client.getTask())) return false;
		TaskDto fresh = findHeartbeatRecoveryTask(client.getTask().getId().toHexString());
		// A deleted task must follow the normal terminal cleanup path. It no longer
		// has a recovery request that this engine can own.
		if (fresh == null) return false;
		Map<String, Object> recovery = HeartbeatWatchdog.attr(fresh, HeartbeatWatchdog.RECOVERY);
		String state = String.valueOf(recovery.get("state"));
		// A stop may complete after the 60-second recovery worker has returned. The ordinary
		// terminal scanner holds taskLock: confirm termination before releasing recovery ownership.
		if (("STOPPING".equals(state) || "BLOCKED".equals(state))
				&& heartbeatOwnerMatches(client.getTask(), fresh) && !client.isRunning() && client.stop()) {
			Map<String, Object> next = new LinkedHashMap<>(recovery);
			next.put("state", "FAILED");
			next.put("stopConfirmedAt", System.currentTimeMillis());
			if (clientMongoOperator.update(HeartbeatRecoveryProtocol.compare(fresh, recovery),
					HeartbeatRecoveryProtocol.write(next), ConnectorConstant.TASK_COLLECTION).getModifiedCount() == 1) {
				logger.warn("Heartbeat stop confirmed late for task {}; handing off to ordinary terminal cleanup", fresh.getId());
				return false;
			}
		}
		return HeartbeatWatchdog.pending(recovery);
	}

	private boolean heartbeatOwnerMatches(TaskDto previous, TaskDto current) {
		return current != null && TaskDto.STATUS_RUNNING.equals(current.getStatus())
				&& java.util.Objects.equals(previous.getAgentId(), current.getAgentId())
				&& java.util.Objects.equals(previous.getTaskRecordId(), current.getTaskRecordId())
				&& java.util.Objects.equals(previous.getLastStartDate(), current.getLastStartDate())
				&& HeartbeatWatchdog.enabled(current);
	}

	public Map<String, TaskClient<TaskDto>> getTaskClientMap() {
		return taskClientMap;
	}

	@Override
	public DataMap memory(String keyRegex, String memoryLevel) {
		DataMap dataMap = DataMap.create();
		DataMap taskMap = DataMap.create();
		taskClientMap.forEach((k, v) -> {
			DataMap task = DataMap.create();
			task.kv("task status", v.getTask().getStatus());
			if (v instanceof HazelcastTaskClient) {
				task.kv("jet status", ((HazelcastTaskClient) v).getJetStatus());
			}
			taskMap.kv(v.getTask().getName(), task);
		});
		dataMap.kv("task client map", taskMap);
		return dataMap;
	}

	protected enum StopTaskResource {
		STOPPED("stopped"),
		RUN_ERROR("runError"),
		COMPLETE("complete"),
		;
		private String resource;

		StopTaskResource(String resource) {
			this.resource = resource;
		}

		public String getResource() {
			return resource;
		}
	}

	/**
	 * 清理资源
	 */
	@PreDestroy
	public void destroy() {
		logger.info("Shutting down TapdataTaskScheduler resources");
		destroying = true;
		startsWaitingForCacheCleanup.clear();
		shutdownActiveThrottleRuntimesOnDestroy();

		// 关闭引擎启动任务调度器
		if (engineStartTaskScheduler != null && !engineStartTaskScheduler.isShutdown()) {
			logger.info("Shutting down engine start task scheduler");
			engineStartTaskScheduler.shutdown();
			try {
				if (!engineStartTaskScheduler.awaitTermination(30, TimeUnit.SECONDS)) {
					logger.warn("Engine start task scheduler did not terminate gracefully, forcing shutdown");
					engineStartTaskScheduler.shutdownNow();
				}
			} catch (InterruptedException e) {
				logger.warn("Interrupted while waiting for engine start task scheduler to terminate");
				engineStartTaskScheduler.shutdownNow();
				Thread.currentThread().interrupt();
			}
		}
		if (cacheCleanupThreadPool != null && !cacheCleanupThreadPool.isShutdown()) {
			cacheCleanupThreadPool.shutdownNow();
		}

		// 清空队列
		startupResumeRetryAttempts.clear();
		engineStartPendingTaskMap.clear();
		if (!engineStartTaskQueue.isEmpty()) {
			logger.info("Clearing {} remaining tasks from engine start task queue", engineStartTaskQueue.size());
			engineStartTaskQueue.clear();
		}

		logger.info("TapdataTaskScheduler resources cleanup completed");
	}

	protected void shutdownActiveThrottleRuntimesOnDestroy() {
		try {
			TaskThrottleRuntimeRegistry registry = TaskThrottleRuntimeRegistry.getInstance();
			for (String taskId : registry.getActiveTaskIds()) {
				TaskClient<TaskDto> client = taskClientMap == null ? null : taskClientMap.get(taskId);
				if (client != null && client.isRunning()) {
					try {
						registry.markTaskStopping(taskId);
						client.stop();
					} catch (Exception stopEx) {
						logger.warn("Stop running task {} during scheduler shutdown failed: {}", taskId, stopEx.getMessage());
					}
				}
			}
			registry.shutdownAllActiveRuntimes(5_000L, "Engine graceful shutdown");
			if (agentThrottleSyncClient != null) {
				agentThrottleSyncClient.shutdownGracefully();
			}
		} catch (Exception ex) {
			logger.warn("Shutdown active throttle runtimes on scheduler destroy failed: {}", ex.getMessage());
		}
	}

	public List<TaskDto> getRunningTaskInfos() {
		return taskClientMap.values()
				.stream()
				.filter(Objects::nonNull)
				.filter(TaskClient::isRunning)
				.map(TaskClient::getTask)
				.toList();
	}
}
