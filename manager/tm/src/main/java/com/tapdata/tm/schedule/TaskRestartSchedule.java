package com.tapdata.tm.schedule;

import com.tapdata.tm.Settings.constant.CategoryEnum;
import com.tapdata.tm.Settings.constant.KeyEnum;
import com.tapdata.tm.Settings.entity.Settings;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.commons.base.dto.BaseDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.heartbeat.HeartbeatRecoveryProtocol;
import com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.commons.alarm.Level;
import com.tapdata.tm.metadatadefinition.service.MetadataDefinitionService;
import com.tapdata.tm.monitoringlogs.service.MonitoringLogsService;
import com.tapdata.tm.statemachine.enums.DataFlowEvent;
import com.tapdata.tm.statemachine.model.StateMachineResult;
import com.tapdata.tm.statemachine.service.StateMachineService;
import com.tapdata.tm.task.service.TaskScheduleService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.task.service.TransformSchemaService;
import com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.utils.FunctionUtils;
import com.tapdata.tm.utils.MongoUtils;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.service.WorkerService;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;
import org.apache.commons.collections4.CollectionUtils;
import org.jetbrains.annotations.NotNull;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.text.MessageFormat;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * @Author: Zed
 * @Date: 2022/2/9
 * @Description:
 */
@Component
@Slf4j
@Setter(onMethod_ = {@Autowired})
public class TaskRestartSchedule {

    private TaskService taskService;
    private TaskScheduleService taskScheduleService;
    private UserService userService;
    private SettingsService settingsService;
    private WorkerService workerService;
    private MonitoringLogsService monitoringLogsService;
    private StateMachineService stateMachineService;
    private TransformSchemaService transformSchema;
    private MetadataDefinitionService metadataDefinitionService;
    @lombok.Setter(lombok.AccessLevel.NONE)
    @Autowired(required = false)
    private TaskThrottleExecutionGuardService taskThrottleExecutionGuardService;

    public void setTaskThrottleExecutionGuardService(TaskThrottleExecutionGuardService taskThrottleExecutionGuardService) {
        this.taskThrottleExecutionGuardService = taskThrottleExecutionGuardService;
    }

    /**
     * 定时重启任务，只要找到有重启标记，并且是停止状态的任务，就重启，每分钟启动一次
     */
    @Scheduled(fixedDelay = 60 * 1000)
    @SchedulerLock(name ="restartTask_lock", lockAtMostFor = "5s", lockAtLeastFor = "5s")
    public void restartTask() {
        Thread.currentThread().setName("taskSchedule-restartTask");
        //查询到所有需要重启的任务
        Criteria criteria = Criteria.where("restartFlag").is(true).and("status").is(TaskDto.STATUS_STOP);
        Query query = new Query(criteria);
        query.fields().include("_id", "restartUserId", "syncType", "dag");
        List<TaskDto> restartTasks = taskService.findAll(query);
        for (TaskDto task : restartTasks) {

            try {
                UserDetail user = userService.loadUserById(MongoUtils.toObjectId(task.getRestartUserId()));
                transformSchema.transformSchemaBeforeDynamicTableName(task, user);
                taskService.start(task.getId(), user, true);
            } catch (Exception e) {
                log.warn("restart subtask error, task id = {}, e = {}", task.getId(), e.getMessage());
            }
        }
    }

    @Scheduled(initialDelay = 10 * 1000, fixedDelay = 10 * 1000)
    @SchedulerLock(name ="engineRestartNeedStartTask_lock2", lockAtMostFor = "30s", lockAtLeastFor = "5s")
    public void engineRestartNeedStartTask() {
        Thread.currentThread().setName("taskSchedule-engineRestartNeedStartTask");

        //云版不需要这个重新调度的逻辑
        boolean isCloud = isCloud();
        long heartExpire = getHeartExpire();

        Criteria criteria = Criteria.where("status").is(TaskDto.STATUS_RUNNING)
                .and("pingTime").lt(System.currentTimeMillis() - heartExpire);
        List<TaskDto> all = taskService.findAll(new Query(criteria));

        if (CollectionUtils.isEmpty(all)) {
            return;
        } else {
            log.info("engineRestartNeedStartTask task size {}", all.size());
        }

        Map<String, UserDetail> userDetailMap = getUserDetailMap(all);
        Map<String, List<Worker>> userWorkerMap = this.getUserWorkMap();
        List<TaskDto> orderTask = metadataDefinitionService.orderTaskByTagPriority(all);
        for (TaskDto taskDto : orderTask) {
            // A heartbeat recovery must confirm the old writer stopped before replacing it.
            // Neither stale pingTime nor an expired recovery deadline is a fencing mechanism.
            // But only defer to it while there is fresh evidence that SOME engine watchdog is
            // actually monitoring this task (attrs.heartbeatHealth.reportedAt still fresh). Once a
            // recovery removes the local client (or a rejected/failed restart never attaches one),
            // the engine-side watchdog stops refreshing heartbeatHealth and this pingTime-based
            // fallback must remain the last resort — otherwise a task with no client anywhere would
            // stay RUNNING forever.
            boolean watchdogActivelyMonitoring = isHeartbeatHealthFresh(taskDto, heartExpire);
            String recoveryState = String.valueOf(HeartbeatWatchdog.attr(taskDto, HeartbeatWatchdog.RECOVERY).get("state"));
            // Missing heartbeats are not proof of termination (network partition / GC).
            // Only the owning engine can release these states after a confirmed stop.
            if ("STOPPING".equals(recoveryState) || "BLOCKED".equals(recoveryState)
                    || watchdogActivelyMonitoring
                    && (HeartbeatWatchdog.enabled(taskDto)
                    || HeartbeatWatchdog.pending(
                    HeartbeatWatchdog.attr(taskDto, HeartbeatWatchdog.RECOVERY)))) {
                logSkipReschedule("engineRestartNeedStartTask", taskDto, "heartbeat_recovery_requires_stop_confirmation");
                continue;
            }
            // The criteria already selected this RUNNING task because its task.pingTime is stale.
            // Re-confirm with a fresh read before demoting or marking stop-gate: the engine refreshes
            // task.pingTime only for tasks it is actually executing, so a fresh pingTime here means the
            // engine is genuinely running it (the batch list was momentarily behind) and it must be left alone.
            if (isTaskActiveOnAgent(taskDto, heartExpire)) {
                logSkipReschedule("engineRestartNeedStartTask", taskDto, "running_and_agent_pinging");
                continue;
            }
            if (taskThrottleExecutionGuardService != null && taskThrottleExecutionGuardService.shouldBlockTimeoutReschedule(taskDto)) {
                logSkipReschedule("engineRestartNeedStartTask", taskDto, "throttle_protected_requires_stop_evidence");
                continue;
            }
            UserDetail user = userDetailMap.get(taskDto.getUserId());
            if (null == user || restartInCloud(isCloud, taskDto, user)) continue;

            List<Worker> workerList = getUserWorkList(isCloud, userWorkerMap, user.getUserId());
            if (CollectionUtils.isNotEmpty(workerList)) {
                // This path reassigns the task to an engine (possibly the same one, after a crash)
                // without going through TaskServiceImpl.start(), so lastStartDate is NOT rotated and
                // nothing else would ever clear a stale pending heartbeatRecovery (in particular
                // BLOCKED) left over from the abandoned run. Left alone, heartbeatRecoveryOwnsRetry()
                // keys only on task id + pending-state, so it would silently swallow every ordinary
                // error retry and RUN_ERROR report for the brand-new engine attempt forever. Cancel it
                // here, fenced to the exact abandoned run (agentId/taskRecordId/lastStartDate
                // unchanged), mirroring what an explicit start() does.
                cancelStaleHeartbeatRecovery(taskDto);
                StateMachineResult stateMachineResult = stateMachineService.executeAboutTask(taskDto, DataFlowEvent.OVERTIME, user);
                if (stateMachineResult.isOk()) {
                    scheduleTaskSafely(taskDto, user);
                }
            }
        }
    }

    /**
     * No-op unless {@code taskDto} carries a pending (REQUESTED/STOPPING/VERIFYING/BLOCKED)
     * heartbeatRecovery. CAS-fenced to the exact run being abandoned so it cannot race a fresh
     * request/claim made by a still-alive engine or TM scan.
     */
    private void cancelStaleHeartbeatRecovery(TaskDto taskDto) {
        Map<String, Object> recovery = HeartbeatWatchdog.attr(taskDto, HeartbeatWatchdog.RECOVERY);
        if (!HeartbeatWatchdog.pending(recovery)) return;
        Map<String, Object> next = new LinkedHashMap<>(recovery);
        next.put("state", "CANCELLED");
        next.put("updatedAt", System.currentTimeMillis());
        Update update = HeartbeatRecoveryProtocol.write(next).unset("attrs." + HeartbeatWatchdog.HEALTH);
        taskService.update(HeartbeatRecoveryProtocol.compare(taskDto, recovery), update);
    }

    /**
     * Returns true iff the engine is actually executing the task right now — i.e. its
     * task-level heartbeat ({@code task.pingTime}) has been refreshed within {@code heartExpire}.
     * {@code TaskPingTimeMonitor} pings {@code pingTime} every 5s ONLY for tasks the engine is
     * running, so a fresh {@code pingTime} is direct evidence the assigned engine holds the task —
     * unlike "worker process alive", which says nothing about whether this particular task is
     * being executed (a stuck task shows no thread on the engine). Queried in MongoDB because
     * {@code pingTime} is persisted as an epoch-millis {@code long}; reading the {@code Date}
     * entity getter would mis-map it.
     */
    private boolean isTaskActiveOnAgent(TaskDto taskDto, long heartExpire) {
        if (Objects.isNull(taskDto) || Objects.isNull(taskDto.getId())) {
            return false;
        }
        Query query = Query.query(Criteria.where("_id").is(taskDto.getId())
                .and(TaskDto.PING_TIME_FIELD).gte(System.currentTimeMillis() - heartExpire));
        return taskService.count(query) > 0;
    }

    /**
     * Returns true iff some engine's {@code HeartbeatProgressWatchdog} scan has refreshed
     * {@code attrs.heartbeatHealth.reportedAt} within {@code heartExpire}. That field is only
     * written for a task while it is present in a live engine's {@code taskClientMap}, so a fresh
     * value is direct evidence the heartbeat recovery machinery still has an owner watching this
     * task. A stale/missing value means no engine is monitoring it at all — e.g. after a recovery
     * removed the old client but the restart silently failed to attach a new one — and the
     * pingTime-based fallback below must not be skipped in that case.
     */
    private boolean isHeartbeatHealthFresh(TaskDto taskDto, long heartExpire) {
        long reportedAt = HeartbeatWatchdog.number(
                HeartbeatWatchdog.attr(taskDto, HeartbeatWatchdog.HEALTH).get("reportedAt"), 0L);
        return reportedAt > 0 && (System.currentTimeMillis() - reportedAt) < heartExpire;
    }

    private final AtomicLong lastSkipWarnAt = new AtomicLong(0L);

    private void logSkipReschedule(String scheduler, TaskDto taskDto, String reason) {
        // Day-throttled warn — without this, every 10s scan that finds the same false-positive
        // would spam the log with the same message (≥ 8640 lines/day per affected task).
        warnThrottled(lastSkipWarnAt,
                () -> log.warn("TaskHA event=skip_reschedule scheduler={} taskId={} agentId={} reason={}",
                        scheduler, taskDto.getId().toHexString(), taskDto.getAgentId(), reason));
    }

    @NotNull
    private Map<String, UserDetail> getUserDetailMap(List<TaskDto> all) {
        List<String> userIds = all.stream().map(TaskDto::getUserId).distinct().collect(Collectors.toList());
        List<UserDetail> userByIdList = userService.getUserByIdList(userIds);
        return userByIdList.stream().collect(Collectors.toMap(UserDetail::getUserId, Function.identity(), (e1, e2) -> e1));
    }

    /**
     * Lower bound covers one missed 5s ping plus a 5s HTTP timeout — going below
     * this risks false-positive failover on transient network hiccups.
     */
    static final long MIN_JOB_HEART_TIMEOUT_MS = 25_000L;
    private static final long WARN_LOG_INTERVAL_MS = 24 * 60 * 60 * 1000L;
    private final AtomicLong lastMissingSettingWarnAt = new AtomicLong(0L);
    private final AtomicLong lastClampWarnAt = new AtomicLong(0L);

    private long getHeartExpire() {
        long heartExpire;
        Settings settings = settingsService.getByCategoryAndKey(CategoryEnum.JOB, KeyEnum.JOB_HEART_TIMEOUT);
        if (Objects.nonNull(settings) && Objects.nonNull(settings.getValue())) {
            heartExpire = Long.parseLong(settings.getValue().toString());
        } else {
            heartExpire = 300000L;
            warnThrottled(lastMissingSettingWarnAt,
                    () -> log.warn("getHeartExpire: JOB_HEART_TIMEOUT not found in Settings, using default {}ms", 300000L));
        }
        if (heartExpire < MIN_JOB_HEART_TIMEOUT_MS) {
            long original = heartExpire;
            heartExpire = MIN_JOB_HEART_TIMEOUT_MS;
            warnThrottled(lastClampWarnAt,
                    () -> log.warn("getHeartExpire: configured value {}ms is below minimum {}ms, clamping",
                            original, MIN_JOB_HEART_TIMEOUT_MS));
        }
        return heartExpire;
    }

    private void warnThrottled(AtomicLong lastAt, Runnable logFn) {
        long now = System.currentTimeMillis();
        long prev = lastAt.get();
        if (now - prev >= WARN_LOG_INTERVAL_MS && lastAt.compareAndSet(prev, now)) {
            logFn.run();
        }
    }



    /**
     * 对于少量因为tm线程终止导致的任务一直启动中（页面的直观显示），也就是调度中状态。做一些定时任务补救措施
     */
    @Scheduled(fixedDelay = 30 * 1000)
    @SchedulerLock(name ="schedulingTask_lock", lockAtMostFor = "10s", lockAtLeastFor = "10s")
    public void overTimeTask() {
        Thread.currentThread().setName("taskSchedule-schedulingTask");
        FunctionUtils.ignoreAnyError(this::stoppingTask);
        FunctionUtils.ignoreAnyError(this::schedulingTask);
        FunctionUtils.ignoreAnyError(this::waitRunTask);
    }

    public void stoppingTask() {
        long overTime = 30000L;
        Criteria criteria = Criteria.where("status").is(TaskDto.STATUS_STOPPING)
                .and("stopRetryTimes").lt(8)
                .and("last_updated").lt(new Date(System.currentTimeMillis() - overTime));
        List<TaskDto> all = taskService.findAll(Query.query(criteria));

        if (CollectionUtils.isEmpty(all)) {
            return;
        }

        List<String> userList = all.stream().map(BaseDto::getUserId).collect(Collectors.toList());
        Map<String, UserDetail> userMap = userService.getUserMapByIdList(userList);

        for (TaskDto taskDto : all) {
            int stopRetryTimes = taskDto.getStopRetryTimes();
            UserDetail userDetail = userMap.get(taskDto.getUserId());
            if (Objects.isNull(userDetail)) {
                continue;
            }

            if (stopRetryTimes >= 7) {
                CompletableFuture.runAsync(() -> {
                    String template = "The task is being stopped, the number of retries is {0}, it is recommended to try to force stop.";
                    String msg = MessageFormat.format(template, taskDto.getStopRetryTimes());
                    monitoringLogsService.startTaskErrorLog(taskDto, userDetail, msg, Level.WARN);
                });
                stateMachineService.executeAboutTask(taskDto, DataFlowEvent.OVERTIME, userDetail);
            } else {
                taskService.sendStoppingMsg(taskDto.getId().toHexString(), taskDto.getAgentId(), userDetail, false);
                Update update = Update.update("stopRetryTimes", taskDto.getStopRetryTimes() + 1).set("last_updated", taskDto.getLastUpdAt());
                taskService.updateById(taskDto.getId(), update, userDetail);
            }
        }
    }

    public void schedulingTask() {
        long timeout = 30000L;
        long heartExpire = getHeartExpire();
        Criteria criteria = Criteria.where("status").is(TaskDto.STATUS_SCHEDULING)
            .and("schedulingTime").lt(new Date(System.currentTimeMillis() - timeout));
        List<TaskDto> all = taskService.findAll(Query.query(criteria));

        if (CollectionUtils.isEmpty(all)) {
            return;
        }

        Map<String, UserDetail> userMap = this.getUserDetailMap(all);
        for (TaskDto taskDto : all) {
            String agentId = taskDto.getAgentId();
            UserDetail user = userMap.get(taskDto.getUserId());
            if (Objects.isNull(user)
                || (isCloud() && skipCloudEngineOffline(agentId, user))) {
                continue;
            }

            if (!isCloud()) {
                // Non-cloud: re-dispatch unless the assigned engine is actually executing this task
                // (fresh task.pingTime). A live worker *process* is NOT proof the task is running
                // (a stuck task shows no thread on the engine). Shared with the engine-online trigger.
                reDispatchIfIdle(taskDto, user, "schedulingTask");
                continue;
            }

            // Cloud: preserve the existing timeout-based behavior.
            if (Objects.nonNull(taskDto.getSchedulingTime()) && (
                System.currentTimeMillis() - taskDto.getSchedulingTime().getTime() > heartExpire)) {
                asyncTaskWarnLog(taskDto, user, "The engine[{0}] takes over the task with a timeout of {1}ms."
                    , agentId, timeout
                );
                stateMachineService.executeAboutTask(taskDto, DataFlowEvent.SCHEDULE_FAILED, user);
            } else {
                scheduleTaskSafely(taskDto, user);
            }
        }
    }

    /**
     * Immediately re-dispatch the tasks parked in SCHEDULING that belong to {@code agentId}
     * (or are unassigned), so a just-restarted engine takes them over without waiting for the
     * periodic poll. Returns the number of idle parked tasks it (re)dispatched.
     */
    public int reDispatchSchedulingTasksOf(String agentId) {
        if (agentId == null || agentId.trim().isEmpty()) {
            return 0;
        }
        // Parked tasks the restarted engine should reclaim: still SCHEDULING and either assigned to
        // this agent (manually-pinned tasks keep agentId) or unassigned (automatic tasks get agentId
        // cleared when the stop-time scheduling() found no live worker — see cloudTaskLimitNum).
        Criteria criteria = new Criteria().andOperator(
                Criteria.where("status").is(TaskDto.STATUS_SCHEDULING),
                new Criteria().orOperator(
                        Criteria.where("agentId").is(agentId),
                        Criteria.where("agentId").in(null, "")
                )
        );
        List<TaskDto> all = taskService.findAll(Query.query(criteria));
        if (CollectionUtils.isEmpty(all)) {
            return 0;
        }
        Map<String, UserDetail> userMap = getUserDetailMap(all);
        int redispatched = 0;
        for (TaskDto taskDto : all) {
            UserDetail user = userMap.get(taskDto.getUserId());
            if (Objects.isNull(user)) {
                continue;
            }
            if (reDispatchIfIdle(taskDto, user, "engineOnline")) {
                redispatched++;
            }
        }
        return redispatched;
    }

    /** Recent task pings distinguish active execution from a just-stopped task awaiting handover. */
    static final long TASK_ACTIVE_PING_WINDOW_MS = 15_000L;

    /**
     * Re-dispatch a single SCHEDULING task unless the assigned engine is actually executing it
     * (pingTime refreshed within TASK_ACTIVE_PING_WINDOW_MS). Returns true iff it was (re)dispatched. Shared by schedulingTask()
     * and the engine-online trigger so the "is the engine running it?" decision lives in one place.
     */
    private boolean reDispatchIfIdle(TaskDto taskDto, UserDetail user, String scheduler) {
        if (isTaskActiveOnAgent(taskDto, TASK_ACTIVE_PING_WINDOW_MS)) {
            logSkipReschedule(scheduler, taskDto, "scheduling_but_agent_running_task");
            return false;
        }
        // scheduling() re-selects an agent and moves SCHEDULING->WAIT_RUN; if none is available it
        // keeps the task in SCHEDULING for the next round. Guarded so one failure can't abort a scan.
        scheduleTaskSafely(taskDto, user);
        return true;
    }

    private void scheduleTaskSafely(TaskDto taskDto, UserDetail user) {
        FunctionUtils.ignoreAnyError(() -> {
            transformSchema.transformSchemaBeforeDynamicTableName(taskDto, user);
            taskScheduleService.scheduling(taskDto, user, true);
        });
    }

    private static final int ENGINE_ONLINE_MAX_ATTEMPTS = 6;
    private static final long ENGINE_ONLINE_RETRY_DELAY_MS = 2000L;
    private final ScheduledExecutorService engineOnlineExecutor =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "engine-online-redispatch");
                t.setDaemon(true);
                return t;
            });

    /**
     * Fired when an engine (re)connects (TM WebSocketServer.afterConnectionEstablished): immediately
     * re-dispatch its parked SCHEDULING tasks so a just-restarted engine takes them over without
     * waiting for the 30s poll. Runs off the caller's thread with a few bounded retries, because the
     * WS reconnect can land before the restarted worker's first heartbeat refreshes ping_time (so
     * cloudTaskLimitNum can select it). The 30s schedulingTask poll remains the guaranteed backstop.
     */
    public void onEngineOnlineAsync(String agentId) {
        if (agentId == null || agentId.trim().isEmpty() || isCloud()) {
            return;
        }
        scheduleEngineOnlineAttempt(agentId, 0);
    }

    private void scheduleEngineOnlineAttempt(String agentId, int attempt) {
        long delay = attempt == 0 ? 0L : ENGINE_ONLINE_RETRY_DELAY_MS;
        try {
            engineOnlineExecutor.schedule(() -> {
                int redispatched = 0;
                try {
                    redispatched = reDispatchSchedulingTasksOf(agentId);
                } catch (Throwable t) {
                    log.warn("TaskHA event=engine_online_redispatch_failed agentId={} attempt={} err={}", agentId, attempt, t.getMessage());
                }
                // Keep retrying while idle parked tasks remain (the worker may not be selectable yet);
                // stop once none remain or attempts are exhausted (30s poll is the final backstop).
                if (redispatched > 0 && attempt + 1 < ENGINE_ONLINE_MAX_ATTEMPTS) {
                    scheduleEngineOnlineAttempt(agentId, attempt + 1);
                }
            }, delay, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            log.warn("TaskHA event=engine_online_schedule_failed agentId={} err={}", agentId, e.getMessage());
        }
    }

    public void waitRunTask() {
        long heartExpire = getHeartExpire();
        Criteria criteria = Criteria.where("status").is(TaskDto.STATUS_WAIT_RUN)
                .and("scheduledTime").lt(new Date(System.currentTimeMillis() - heartExpire));
        List<TaskDto> all = taskService.findAll(Query.query(criteria));

        if (CollectionUtils.isEmpty(all)) {
            return;
        }

        Map<String, UserDetail> userMap = this.getUserDetailMap(all);
        for (TaskDto taskDto : all) {
            String agentId = taskDto.getAgentId();
            UserDetail user = userMap.get(taskDto.getUserId());
            if (Objects.isNull(user)
                || (isCloud() && skipCloudEngineOffline(agentId, user))) {
                continue;
            }

            asyncTaskWarnLog(taskDto, user, "The engine[{0}] takes over the task with a timeout of {1}ms."
                , agentId, heartExpire
            );
            StateMachineResult stateMachineResult = stateMachineService.executeAboutTask(taskDto, DataFlowEvent.OVERTIME, user);
            if (stateMachineResult.isOk()) {
                if (taskThrottleExecutionGuardService != null) {
                    taskThrottleExecutionGuardService.releaseUnstartedEpochIfPresent(
                            taskDto, "WAIT_RUN timeout before engine start");
                }
                try {
                    asyncTaskWarnLog(taskDto, user, "In the process of rescheduling tasks, the scheduling engine is {0}."
                        , agentId
                    );
                    taskScheduleService.scheduling(taskDto, user,true);
                } catch (Exception e) {
                    monitoringLogsService.startTaskErrorLog(taskDto, user, e, Level.ERROR);
                    throw e;
                }
            }
        }
    }

    private Map<String, List<Worker>> getUserWorkMap() {
        List<Worker> workers = workerService.findAvailableAgentBySystem(Collections.emptyList());
        AtomicReference<Map<String, List<Worker>>> userWorkerMap = new AtomicReference<>();
        Optional.ofNullable(workers).ifPresent(list -> userWorkerMap.set(list.stream().collect(Collectors.groupingBy(Worker::getUserId))));

        return userWorkerMap.get();
    }

    private boolean isCloud() {
        //云版不需要这个重新调度的逻辑
        Object buildProfile = settingsService.getValueByCategoryAndKey(CategoryEnum.SYSTEM, KeyEnum.BUILD_PROFILE);
        if (Objects.isNull(buildProfile)) {
            buildProfile = "DAAS";
        }
        return buildProfile.equals("CLOUD") || buildProfile.equals("DRS") || buildProfile.equals("DFS");
    }

    protected boolean skipCloudEngineOffline(String agentId, UserDetail user) {
        // 云版，只在引擎在线时重新调度
        String status = workerService.checkUsedAgent(agentId, user);
        if ("online".equals(status)) return false;

        log.debug("The cloud version does not need this rescheduling, engine: '{}', status {}", agentId, status);
        return true;
    }

    private boolean restartInCloud(boolean isCloud, TaskDto taskDto, UserDetail user) {
        if (isCloud) {
            // The online-engine branch sends the start message directly, without going through scheduling().
            if (taskScheduleService.rejectUnknownNodes(taskDto, user)) {
                return true;
            }
            String status = workerService.checkUsedAgent(taskDto.getAgentId(), user);
            if ("offline".equals(status)) {
                log.debug("The cloud version does not need this rescheduling");
                return true;
            } else if ("online".equals(status)) {
                var taskId = taskDto.getId();
                if (taskId == null) {
                    return true;
                }
                TaskThrottleExecutionGuardService.AuthorizationDecision decision = null;
                boolean startMsgSent = false;
                boolean epochReleased = false;
                try {
                    if (taskThrottleExecutionGuardService != null) {
                        decision = taskThrottleExecutionGuardService.authorizeStartOrTakeover(taskDto, taskDto.getAgentId());
                        if (!decision.allowed()) {
                            logSkipReschedule("restartInCloud", taskDto, "throttle_guard_blocked:" + decision.errorCode());
                            return true;
                        }
                        if (decision.protectedRun()) {
                            Query guardedQuery = TaskThrottleExecutionGuardService.buildGuardedRunningTaskThrottleAttrsQuery(
                                    taskId, taskDto.getAgentId(), decision.runEpoch());
                            Update attrUpdate = TaskThrottleExecutionGuardService.applyTaskThrottleAttrs(
                                    new Update(), taskDto, true, decision.runEpoch(), decision.policy());
                            com.mongodb.client.result.UpdateResult attrUpdateResult =
                                    taskService.update(guardedQuery, attrUpdate);
                            if (attrUpdateResult != null && attrUpdateResult.getMatchedCount() == 0L) {
                                releaseCloudRestartEpochIfNeeded(
                                        decision, taskId.toHexString(), taskDto.getAgentId(),
                                        "Cloud restart task no longer matched during throttle attrs update");
                                epochReleased = true;
                                return true;
                            }
                        } else {
                            Map<String, Object> existingAttrs = taskDto.getAttrs();
                            if (existingAttrs != null
                                    && (existingAttrs.containsKey("throttleRunEpoch")
                                    || existingAttrs.containsKey("throttleProtected")
                                    || existingAttrs.containsKey("throttlePolicy"))) {
                                Object observedEpochObj = existingAttrs.get("throttleRunEpoch");
                                Long observedEpoch = observedEpochObj instanceof Number num ? num.longValue() : null;
                                Query guardedUnsetQuery = TaskThrottleExecutionGuardService.buildGuardedRunningTaskThrottleAttrsQuery(
                                        taskId, taskDto.getAgentId(), observedEpoch);
                                Update unsetUpdate = TaskThrottleExecutionGuardService.applyTaskThrottleAttrs(
                                        new Update(), taskDto, false, 0L, null);
                                com.mongodb.client.result.UpdateResult unsetResult =
                                        taskService.update(guardedUnsetQuery, unsetUpdate);
                                if (unsetResult != null && unsetResult.getMatchedCount() == 0L) {
                                    logSkipReschedule("restartInCloud", taskDto, "throttle_attrs_unset_guard_mismatch");
                                    return true;
                                }
                            }
                        }
                    }
                    taskScheduleService.sendStartMsg(taskId.toHexString(), taskDto.getAgentId(), user);
                    startMsgSent = true;
                } catch (RuntimeException ex) {
                    if (!startMsgSent && !epochReleased) {
                        releaseCloudRestartEpochIfNeeded(
                                decision, taskId.toHexString(), taskDto.getAgentId(),
                                "Cloud restart failed before start message sent: " + ex.getMessage());
                    }
                    throw ex;
                }
                return true;
            }
        }
        return false;
    }

    private void releaseCloudRestartEpochIfNeeded(
            TaskThrottleExecutionGuardService.AuthorizationDecision decision,
            String taskId,
            String agentId,
            String reason) {
        if (taskThrottleExecutionGuardService == null || decision == null || !decision.protectedRun()) {
            return;
        }
        try {
            taskThrottleExecutionGuardService.releaseUnstartedEpoch(taskId, decision.runEpoch(), agentId, reason);
        } catch (RuntimeException releaseEx) {
            log.warn("Failed to release unstarted cloud restart epoch {} for task {} ({}): {}",
                    decision.runEpoch(), taskId, reason, releaseEx.getMessage());
        }
    }

    private List<Worker> getUserWorkList(boolean isCloud, Map<String, List<Worker>> userWorkerMap, String userId) {
        if (isCloud) {
            return userWorkerMap.get(userId);
        } else {
            return userWorkerMap.values().stream().flatMap(Collection::stream).collect(Collectors.toList());
        }
    }

    @Scheduled(fixedDelay = 60000)
    @SchedulerLock(name = "retrySchedulingFailedTask_lock", lockAtMostFor = "10s", lockAtLeastFor = "10s")
    public void retrySchedulingFailedTask() {
        Thread.currentThread().setName("taskSchedule-retrySchedulingFailed");
        if (isCloud()) return;

        Criteria criteria = Criteria.where("status").is(TaskDto.STATUS_SCHEDULE_FAILED)
                .and("last_updated").lt(new Date(System.currentTimeMillis() - 60000L));
        List<TaskDto> all = taskService.findAll(Query.query(criteria));
        if (CollectionUtils.isEmpty(all)) return;

        Map<String, UserDetail> userDetailMap = getUserDetailMap(all);
        Map<String, List<Worker>> userWorkerMap = this.getUserWorkMap();
        if (userWorkerMap == null || userWorkerMap.isEmpty()) return;

        for (TaskDto taskDto : all) {
            UserDetail user = userDetailMap.get(taskDto.getUserId());
            if (null == user) continue;
            List<Worker> workerList = getUserWorkList(false, userWorkerMap, user.getUserId());
            if (CollectionUtils.isNotEmpty(workerList)) {
                StateMachineResult result = stateMachineService.executeAboutTask(
                        taskDto, DataFlowEvent.OVERTIME, user);
                if (result.isOk()) {
                    log.info("Auto-retrying scheduling_failed task [{}]", taskDto.getName());
                    scheduleTaskSafely(taskDto, user);
                }
            }
        }
    }

    protected void asyncTaskWarnLog(TaskDto taskDto, UserDetail user, String template, Object... arguments) {
        CompletableFuture.runAsync(() -> {
            String msg = MessageFormat.format(template, arguments);
            monitoringLogsService.startTaskErrorLog(taskDto, user, msg, Level.WARN);
        });
    }

}
