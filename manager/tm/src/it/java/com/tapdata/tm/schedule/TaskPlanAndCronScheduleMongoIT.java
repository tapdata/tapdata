package com.tapdata.tm.schedule;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.UnknownNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.schedule.service.ScheduleService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.task.service.TransformSchemaService;
import com.tapdata.tm.taskrebalance.constant.TaskRebalanceJobStatus;
import com.tapdata.tm.taskrebalance.service.TaskRebalanceJobService;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.opentest4j.MultipleFailuresError;
import org.quartz.CronScheduleBuilder;
import org.quartz.CronTrigger;
import org.quartz.TriggerBuilder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.util.AopTestUtils;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

@Tag("tm-l1")
class TaskPlanAndCronScheduleMongoIT extends AbstractTmIntegrationTest {

    private static final String COLL_REBALANCE_JOB = "TaskRebalanceJob";
    private static final String COLL_MONITORING_LOGS = "monitoringLogs";

    @Autowired
    private MigrateDagSchedule migrateDagSchedule;

    @Autowired
    private ScheduleService scheduleService;

    @Autowired
    private TaskServiceImpl taskService;

    private UserDetail admin;
    private String agentId;
    private final List<ObjectId> trackedRebalanceJobIds = new ArrayList<>();
    private final List<ObjectId> trackedTaskIds = new ArrayList<>();

    @BeforeEach
    void setUpBase() {
        seed.forceBuildProfile("DAAS");
        holdScheduleLock("migrateDagPlanStartLock", Duration.ofMinutes(2));
        holdScheduleLock("startPlanCronTaskLock", Duration.ofMinutes(2));
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        admin = seed.seedAdminUser("it-tm034-" + suffix);
        agentId = "it-agent-tm034-" + suffix;
        seed.seedOnlineWorker(agentId, admin);
        trackedRebalanceJobIds.clear();
        trackedTaskIds.clear();
    }

    @AfterEach
    void cleanExtra() {
        seed.clearScheduleLock("migrateDagPlanStartLock");
        seed.clearScheduleLock("startPlanCronTaskLock");
        for (ObjectId jobId : trackedRebalanceJobIds) {
            mongoTemplate.getCollection(COLL_REBALANCE_JOB).deleteOne(new Document("_id", jobId));
        }
        for (ObjectId taskId : trackedTaskIds) {
            mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                    .deleteMany(new Document("taskId", taskId.toHexString()));
            mongoTemplate.getCollection(COLL_MONITORING_LOGS)
                    .deleteMany(new Document("taskId", taskId.toHexString()));
        }
    }

    @Test
    @DisplayName("TM-02-10: 定时计划启动（planStartDate）到期执行并 unset 标志，未到期不提前启动")
    void tm02_10_shouldStartDuePlanTaskAndUnsetFlagsWhileSkippingFuturePlanTask() {
        ObjectId dueTaskId = seedMigrateTaskWithPlan("plan-due", TaskDto.STATUS_WAIT_START, true,
                System.currentTimeMillis() - 10_000L, true, null);
        ObjectId futureTaskId = seedMigrateTaskWithPlan("plan-future", TaskDto.STATUS_WAIT_START, true,
                System.currentTimeMillis() + 3_600_000L, true, null);

        seed.clearScheduleLock("migrateDagPlanStartLock");
        migrateDagSchedule.migrateDagPlanStart();

        Document dueDoc = seed.findTaskDoc(dueTaskId);
        assertThat(dueDoc).isNotNull();
        assertThat(dueDoc.getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
        assertThat(dueDoc.containsKey("planStartDateFlag")).isFalse();
        assertThat(dueDoc.containsKey("planStartDate")).isFalse();

        Document futureDoc = seed.findTaskDoc(futureTaskId);
        assertThat(futureDoc).isNotNull();
        assertThat(futureDoc.getString("status")).isEqualTo(TaskDto.STATUS_WAIT_START);
        assertThat(futureDoc.getBoolean("planStartDateFlag")).isTrue();
        assertThat(futureDoc.getLong("planStartDate")).isGreaterThan(System.currentTimeMillis());
    }

    @Test
    @DisplayName("TM-02-11: Cron 每日单触发防重复建 TaskRecord、initial_sync+cdc 运行中 pause→renew→start 与超云并发拒启")
    void tm02_11_shouldExecuteCronIdempotentlyPauseRenewStartRunningCdcAndRecordCloudLimit() throws Exception {
        ObjectId initialTaskId = seedCronTask("cron-daily-idem", ParentTaskDto.TYPE_INITIAL_SYNC,
                TaskDto.STATUS_COMPLETE, "0 0 2 * * ?", true, System.currentTimeMillis() - 5_000L, true);

        taskService.startPlanCronTask();
        taskService.startPlanCronTask();

        long recordCount = mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                .countDocuments(new Document("taskId", initialTaskId.toHexString()));
        assertThat(recordCount).isEqualTo(1L);
        assertThat(seed.findTaskDoc(initialTaskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);

        ObjectId cdcTaskId = seedCronTask("cron-running-cdc", ParentTaskDto.TYPE_INITIAL_SYNC_CDC,
                TaskDto.STATUS_RUNNING, "0 0 3 * * ?", true, System.currentTimeMillis() - 5_000L, true);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", cdcTaskId), new Document("$set", new Document("agentId", agentId)));

        AtomicBoolean stopResponded = new AtomicBoolean(false);
        AtomicBoolean renewResponded = new AtomicBoolean(false);
        CompletableFuture<Void> cronFuture = CompletableFuture.runAsync(() -> taskService.startPlanCronTask());
        try {
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50), () -> {
                Document d = seed.findTaskDoc(cdcTaskId);
                if (d != null && TaskDto.STATUS_STOPPING.equals(d.getString("status")) && !stopResponded.get()) {
                    mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                            new Document("_id", cdcTaskId), new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
                    stopResponded.set(true);
                }
                if (d != null && TaskDto.STATUS_RENEWING.equals(d.getString("status")) && !renewResponded.get()) {
                    mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                            new Document("_id", cdcTaskId), new Document("$set", new Document("status", TaskDto.STATUS_WAIT_START)));
                    renewResponded.set(true);
                }
                return stopResponded.get() && renewResponded.get() && cronFuture.isDone();
            }, "运行中 initial_sync+cdc 周期任务应在 10s 内完成 pause→renew→start");

            cronFuture.get(5, TimeUnit.SECONDS);
        } finally {
            cronFuture.cancel(true);
        }
        assertThat(stopResponded.get()).isTrue();
        assertThat(renewResponded.get()).isTrue();
        assertThat(seed.findTaskDoc(cdcTaskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);

        seed.forceBuildProfile("CLOUD");
        String limitedAgent = "it-agent-cloud-lim-" + UUID.randomUUID().toString().substring(0, 8);
        ObjectId limitedWorkerId = seed.seedOnlineWorker(limitedAgent, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", limitedWorkerId),
                new Document("$set", new Document("agentTags", List.of("limitScheduleTask:1"))));
        seedRunningFillerTask(limitedAgent);
        seedRunningFillerTask(limitedAgent);

        ObjectId blockedCronId = seedCronTask("cron-cloud-limit", ParentTaskDto.TYPE_INITIAL_SYNC,
                TaskDto.STATUS_COMPLETE, "0 0 4 * * ?", true, System.currentTimeMillis() - 5_000L, true);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", blockedCronId), new Document("$set", new Document("agentId", limitedAgent)));

        TaskDto blockedDto = taskService.findById(blockedCronId, admin);
        scheduleService.executeTask(blockedDto);

        Document blockedDoc = seed.findTaskDoc(blockedCronId);
        assertThat(blockedDoc.getString("crontabScheduleMsg")).isEqualTo("Task.ScheduleLimit");
        assertThat(blockedDoc.getString("status")).isEqualTo(TaskDto.STATUS_COMPLETE);
        assertThat(mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                .countDocuments(new Document("taskId", blockedCronId.toHexString()))).isZero();
    }

    @Test
    @DisplayName("TM-03.4-01: Quartz CronTrigger 每日/每小时/跨月闰年下次触发时间计算边界")
    void tm034_01_shouldComputeQuartzCronNextFireTimeAcrossDailyHourlyAndLeapMonthBoundaries() {
        ZoneId zone = ZoneId.systemDefault();
        Date baseDaily = Date.from(LocalDateTime.of(2028, 2, 28, 10, 0, 0).atZone(zone).toInstant());
        CronTrigger dailyTrigger = TriggerBuilder.newTrigger().withIdentity("daily")
                .withSchedule(CronScheduleBuilder.cronSchedule("0 30 14 * * ?")).build();
        Date nextDaily = dailyTrigger.getFireTimeAfter(baseDaily);
        assertThat(nextDaily).isAfter(baseDaily);
        assertThat(nextDaily.toInstant().atZone(zone).toLocalDateTime())
                .isEqualTo(LocalDateTime.of(2028, 2, 28, 14, 30, 0));

        CronTrigger hourlyTrigger = TriggerBuilder.newTrigger().withIdentity("hourly")
                .withSchedule(CronScheduleBuilder.cronSchedule("0 0 * * * ?")).build();
        Date nextHourly = hourlyTrigger.getFireTimeAfter(baseDaily);
        assertThat(nextHourly).isAfter(baseDaily);
        assertThat(nextHourly.toInstant().atZone(zone).toLocalDateTime())
                .isEqualTo(LocalDateTime.of(2028, 2, 28, 11, 0, 0));

        Date leapEve = Date.from(LocalDateTime.of(2028, 2, 28, 23, 59, 0).atZone(zone).toInstant());
        CronTrigger midnightTrigger = TriggerBuilder.newTrigger().withIdentity("leap-midnight")
                .withSchedule(CronScheduleBuilder.cronSchedule("0 0 0 * * ? 2028")).build();
        Date leapDay = midnightTrigger.getFireTimeAfter(leapEve);
        Date marchFirst = midnightTrigger.getFireTimeAfter(leapDay);
        assertThat(leapDay.toInstant().atZone(zone).toLocalDateTime())
                .isEqualTo(LocalDateTime.of(2028, 2, 29, 0, 0, 0));
        assertThat(marchFirst.toInstant().atZone(zone).toLocalDateTime())
                .isEqualTo(LocalDateTime.of(2028, 3, 1, 0, 0, 0));
    }

    @Test
    @DisplayName("TM-03.4-02: 非法或空 Cron 表达式（5 段 Unix Cron / 空串 / 非法字段）抛出解析异常拒绝")
    void tm034_02_shouldRejectInvalidOrEmptyCronExpressions() {
        List<String> invalidExpressions = List.of("", "   ", "0 * * * *", "0 70 0 * * ?", "0 0 25 * * ?");
        for (String expr : invalidExpressions) {
            assertThrows(RuntimeException.class, () -> CronScheduleBuilder.cronSchedule(expr));
        }
    }

    @ParameterizedTest
    @CsvSource({
            "NULL_DATE,             REFRESH_AND_RETURN",
            "AFTER_NEW_FIRE_TIME,   REFRESH_AND_RETURN",
            "PAST_DUE,              EXECUTE",
            "BETWEEN_NOW_AND_NEXT,  NOOP_WAIT"
    })
    @DisplayName("TM-03.4-03: scheduleDate 四类窗口比较分支矩阵（真实 ScheduleService#executeTask + 真 Mongo 旁路核验）")
    void tm034_03_shouldEvaluateFourScheduleDateWindowComparisonBranches(String windowCase, String expectedOutcome) {
        String cronExpr = "0 0 0 1 1 ? 2099";
        CronTrigger trigger = TriggerBuilder.newTrigger().withIdentity("ref-2099")
                .withSchedule(CronScheduleBuilder.cronSchedule(cronExpr)).build();
        long expectedNextFireMs = trigger.getFireTimeAfter(trigger.getStartTime()).getTime();
        long now = System.currentTimeMillis();

        Long initialScheduleDate = switch (windowCase) {
            case "NULL_DATE" -> null;
            case "AFTER_NEW_FIRE_TIME" -> expectedNextFireMs + 86_400_000L;
            case "PAST_DUE" -> now - 10_000L;
            case "BETWEEN_NOW_AND_NEXT" -> now + 3_600_000L;
            default -> throw new IllegalArgumentException("Unexpected windowCase: " + windowCase);
        };

        ObjectId taskId = seedCronTask("win-" + windowCase.toLowerCase(), ParentTaskDto.TYPE_INITIAL_SYNC,
                TaskDto.STATUS_COMPLETE, cronExpr, true, initialScheduleDate, true);
        scheduleService.executeTask(taskService.findById(taskId, admin));

        Document after = seed.findTaskDoc(taskId);
        switch (expectedOutcome) {
            case "REFRESH_AND_RETURN" -> {
                assertThat(after.getLong("scheduleDate")).isEqualTo(expectedNextFireMs);
                assertThat(after.getString("status")).isEqualTo(TaskDto.STATUS_COMPLETE);
                assertThat(after.getString("crontabScheduleMsg")).isEmpty();
            }
            case "EXECUTE" -> assertThat(after.getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            case "NOOP_WAIT" -> {
                assertThat(after.getLong("scheduleDate")).isEqualTo(initialScheduleDate);
                assertThat(after.getString("status")).isEqualTo(TaskDto.STATUS_COMPLETE);
            }
            default -> throw new IllegalArgumentException("Unexpected expectedOutcome: " + expectedOutcome);
        }
    }

    @Test
    @DisplayName("TM-03.4-04: checkIsCronOrPlanTask 与 subCronOrPlanNum 计数抵扣边界与 null 防护")
    void tm034_04_shouldEvaluateCheckIsCronOrPlanTaskAndSubCronOrPlanNumBoundaries() {
        assertThrows(IllegalArgumentException.class, () -> taskService.checkIsCronOrPlanTask(null));

        ObjectId cronId = seedCronTask("sub-cron", ParentTaskDto.TYPE_INITIAL_SYNC,
                TaskDto.STATUS_WAIT_START, "0 0 1 * * ?", true, null, true);
        ObjectId planId = seedMigrateTaskWithPlan("sub-plan", TaskDto.STATUS_WAIT_START, true,
                System.currentTimeMillis() + 60_000L, true, null);
        ObjectId normalId = seedMigrateTaskWithPlan("sub-normal", TaskDto.STATUS_WAIT_START, false,
                null, true, null);

        TaskDto cronTask = taskService.findById(cronId, admin);
        TaskDto planTask = taskService.findById(planId, admin);
        TaskDto normalTask = taskService.findById(normalId, admin);

        assertThat(taskService.checkIsCronOrPlanTask(cronTask)).isTrue();
        assertThat(taskService.checkIsCronOrPlanTask(planTask)).isTrue();
        assertThat(taskService.checkIsCronOrPlanTask(normalTask)).isFalse();

        assertThat(taskService.subCronOrPlanNum(cronTask, 3)).isEqualTo(2);
        assertThat(taskService.subCronOrPlanNum(planTask, 1)).isEqualTo(0);
        assertThat(taskService.subCronOrPlanNum(cronTask, 0)).isEqualTo(0);
        assertThat(taskService.subCronOrPlanNum(normalTask, 3)).isEqualTo(3);
    }

    @Test
    @DisplayName("TM-03.4-05: startPlanMigrateDagTask 筛选边界（仅 transformed=true 且 crontabScheduleMsg==null 启动）")
    void tm034_05_shouldFilterStartPlanMigrateDagTaskByTransformedAndCrontabScheduleMsg() {
        long past = System.currentTimeMillis() - 10_000L;
        ObjectId eligibleId = seedMigrateTaskWithPlan("filter-ok", TaskDto.STATUS_WAIT_START, true, past, true, null);
        ObjectId notTransformedId = seedMigrateTaskWithPlan("filter-untx", TaskDto.STATUS_WAIT_START, true, past, false, null);
        ObjectId withMsgId = seedMigrateTaskWithPlan("filter-msg", TaskDto.STATUS_WAIT_START, true, past, true, "Task.ScheduleLimit");
        ObjectId stoppedId = seedMigrateTaskWithPlan("filter-stop", TaskDto.STATUS_STOP, true, past, true, null);

        taskService.startPlanMigrateDagTask();

        Document eligibleDoc = seed.findTaskDoc(eligibleId);
        assertThat(eligibleDoc.getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
        assertThat(eligibleDoc.containsKey("planStartDateFlag")).isFalse();
        assertThat(eligibleDoc.containsKey("planStartDate")).isFalse();

        assertThat(seed.findTaskDoc(notTransformedId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_START);
        assertThat(seed.findTaskDoc(notTransformedId).getBoolean("planStartDateFlag")).isTrue();
        assertThat(seed.findTaskDoc(withMsgId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_START);
        assertThat(seed.findTaskDoc(withMsgId).getBoolean("planStartDateFlag")).isTrue();
        assertThat(seed.findTaskDoc(stoppedId).getString("status")).isEqualTo(TaskDto.STATUS_STOP);
    }

    @Test
    @DisplayName("TM-03.4-06: startPlanMigrateDagTask 启动失败转 error、记录 ERROR 日志且保留 planStartDateFlag")
    void tm034_06_shouldTransitionPlanTaskToErrorAndPreserveFlagsWhenStartFails() {
        long past = System.currentTimeMillis() - 10_000L;
        ObjectId badTaskId = seedMigrateTaskWithPlan("plan-fail", TaskDto.STATUS_WAIT_START, true, past, true, null);
        UnknownNode unknown = new UnknownNode();
        unknown.setId("u-node-1");
        unknown.setName("unknown-node");
        unknown.setType("future_unsupported_node");
        Dag badDag = new Dag(List.of(new Edge("u-node-1", "u-node-1")), List.<Node>of(unknown));
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", badTaskId),
                new Document("$set", new Document("dag", Document.parse(com.tapdata.tm.commons.util.JsonUtil.toJsonUseJackson(badDag)))));

        taskService.startPlanMigrateDagTask();

        Document failedDoc = seed.findTaskDoc(badTaskId);
        assertThat(failedDoc.getString("status")).isEqualTo(TaskDto.STATUS_ERROR);
        assertThat(failedDoc.getBoolean("planStartDateFlag")).isTrue();
        assertThat(failedDoc.getLong("planStartDate")).isEqualTo(past);

        long errorLogs = mongoTemplate.getCollection(COLL_MONITORING_LOGS)
                .countDocuments(new Document("taskId", badTaskId.toHexString()).append("level", "ERROR"));
        assertThat(errorLogs).isGreaterThanOrEqualTo(1L);
    }

    @Test
    @DisplayName("TM-03.4-07: startPlanCronTask 筛选范围（initial_sync/initial_sync+cdc）与 6 排除态、cdc、已删边界")
    void tm034_07_shouldFilterStartPlanCronTaskScopeAndExcludeSixStatusesAndCdc() {
        ObjectId initialOk = seedCronTask("scope-init-ok", ParentTaskDto.TYPE_INITIAL_SYNC,
                TaskDto.STATUS_COMPLETE, "0 0 1 * * ?", true, null, true);
        ObjectId cdcOnly = seedCronTask("scope-cdc-only", ParentTaskDto.TYPE_CDC,
                TaskDto.STATUS_COMPLETE, "0 0 1 * * ?", true, null, true);
        ObjectId deletedTask = seedCronTask("scope-deleted", ParentTaskDto.TYPE_INITIAL_SYNC,
                TaskDto.STATUS_COMPLETE, "0 0 1 * * ?", true, null, true);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", deletedTask), new Document("$set", new Document("is_deleted", true)));
        ObjectId untransformed = seedCronTask("scope-untx", ParentTaskDto.TYPE_INITIAL_SYNC,
                TaskDto.STATUS_COMPLETE, "0 0 1 * * ?", true, null, false);

        List<String> excludedStatuses = List.of(
                TaskDto.STATUS_EDIT, TaskDto.STATUS_STOPPING, TaskDto.STATUS_RENEWING,
                TaskDto.STATUS_DELETING, TaskDto.STATUS_SCHEDULING, TaskDto.STATUS_DELETE_FAILED);
        List<ObjectId> excludedIds = new ArrayList<>();
        for (String st : excludedStatuses) {
            ObjectId exId = seedCronTask("scope-ex-" + st, ParentTaskDto.TYPE_INITIAL_SYNC,
                    st, "0 0 1 * * ?", true, null, true);
            if (TaskDto.STATUS_SCHEDULING.equals(st)) {
                mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                        new Document("_id", exId),
                        new Document("$set", new Document("schedulingTime", new Date())
                                .append("pingTime", System.currentTimeMillis())));
            }
            excludedIds.add(exId);
        }

        holdScheduleLock("startPlanCronTaskLock", Duration.ofSeconds(30));
        try {
            taskService.startPlanCronTask();
        } finally {
            seed.clearScheduleLock("startPlanCronTaskLock");
        }

        assertThat(seed.findTaskDoc(initialOk).getLong("scheduleDate")).isNotNull();
        assertThat(seed.findTaskDoc(cdcOnly).get("scheduleDate")).isNull();
        assertThat(seed.findTaskDoc(deletedTask).get("scheduleDate")).isNull();
        assertThat(seed.findTaskDoc(untransformed).get("scheduleDate")).isNull();
        for (ObjectId excludedId : excludedIds) {
            assertThat(seed.findTaskDoc(excludedId).get("scheduleDate")).isNull();
        }
    }

    @Test
    @DisplayName("TM-03.4-08: ScheduleService#executeTask 刷新 scheduleDate、清 crontabScheduleMsg 与非全量自动 renew")
    void tm034_08_shouldRefreshScheduleDateClearMsgAndAutoRenewNonInitialSyncTasks() {
        ObjectId initialNullDate = seedCronTask("refresh-init", ParentTaskDto.TYPE_INITIAL_SYNC,
                TaskDto.STATUS_COMPLETE, "0 0 23 * * ?", true, null, true);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", initialNullDate),
                new Document("$set", new Document("crontabScheduleMsg", "Task.ScheduleLimit")));

        scheduleService.executeTask(taskService.findById(initialNullDate, admin));

        Document initDoc = seed.findTaskDoc(initialNullDate);
        assertThat(initDoc.getLong("scheduleDate")).isGreaterThan(System.currentTimeMillis());
        assertThat(initDoc.getString("crontabScheduleMsg")).isEmpty();
        assertThat(initDoc.getString("status")).isEqualTo(TaskDto.STATUS_COMPLETE);

        long farFuture = System.currentTimeMillis() + 30L * 24 * 3600 * 1000L;
        ObjectId cdcStopTask = seedCronTask("refresh-cdc-stop", ParentTaskDto.TYPE_INITIAL_SYNC_CDC,
                TaskDto.STATUS_STOP, "0 0 * * * ?", true, farFuture, true);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", cdcStopTask),
                new Document("$set", new Document("crontabScheduleMsg", "stale-msg")));

        scheduleService.executeTask(taskService.findById(cdcStopTask, admin));

        Document cdcDoc = seed.findTaskDoc(cdcStopTask);
        assertThat(cdcDoc.getLong("scheduleDate")).isLessThan(farFuture);
        assertThat(cdcDoc.getString("crontabScheduleMsg")).isEmpty();
        assertThat(cdcDoc.getString("status")).isEqualTo(TaskDto.STATUS_RENEWING);
    }

    @Test
    @DisplayName("TM-03.4-09: ScheduleService#executeTask 状态互斥跳过、终态/待启分支与 exceptionally 吞错继续启动缺陷（TM-DEF-33）")
    void tm034_09_shouldHandleStateMutexTerminalBranchesAndExposeSpinExceptionSwallowDefect() throws Exception {
        long due = System.currentTimeMillis() - 10_000L;
        ObjectId schedulingId = seedCronTask("mutex-sched", ParentTaskDto.TYPE_INITIAL_SYNC,
                TaskDto.STATUS_SCHEDULING, "0 0 1 * * ?", true, due, true);
        ObjectId waitRunId = seedCronTask("mutex-wrun", ParentTaskDto.TYPE_INITIAL_SYNC,
                TaskDto.STATUS_WAIT_RUN, "0 0 1 * * ?", true, due, true);
        ObjectId runningInitId = seedCronTask("mutex-run-init", ParentTaskDto.TYPE_INITIAL_SYNC,
                TaskDto.STATUS_RUNNING, "0 0 1 * * ?", true, due, true);

        scheduleService.executeTask(taskService.findById(schedulingId, admin));
        scheduleService.executeTask(taskService.findById(waitRunId, admin));
        scheduleService.executeTask(taskService.findById(runningInitId, admin));

        assertThat(seed.findTaskDoc(schedulingId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULING);
        assertThat(seed.findTaskDoc(waitRunId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
        assertThat(seed.findTaskDoc(runningInitId).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);

        ObjectId waitStartId = seedCronTask("branch-wstart", ParentTaskDto.TYPE_INITIAL_SYNC_CDC,
                TaskDto.STATUS_WAIT_START, "0 0 1 * * ?", true, due, true);
        scheduleService.executeTask(taskService.findById(waitStartId, admin));
        assertThat(seed.findTaskDoc(waitStartId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);

        ObjectId errorTaskId = seedCronTask("branch-error", ParentTaskDto.TYPE_INITIAL_SYNC_CDC,
                TaskDto.STATUS_ERROR, "0 0 1 * * ?", true, due, true);
        CompletableFuture<Void> errorRun = CompletableFuture.runAsync(
                () -> scheduleService.executeTask(taskService.findById(errorTaskId, admin)));
        try {
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50), () -> {
                Document d = seed.findTaskDoc(errorTaskId);
                if (d != null && TaskDto.STATUS_RENEWING.equals(d.getString("status"))) {
                    mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                            new Document("_id", errorTaskId),
                            new Document("$set", new Document("status", TaskDto.STATUS_WAIT_START)));
                }
                return errorRun.isDone();
            }, "error 终态周期任务应完成 renew→wait_start→start");
            errorRun.get(5, TimeUnit.SECONDS);
            assertThat(seed.findTaskDoc(errorTaskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
        } finally {
            errorRun.cancel(true);
        }

        ObjectId blockedPauseTaskId = seedCronTask("defect-swallow", ParentTaskDto.TYPE_INITIAL_SYNC_CDC,
                TaskDto.STATUS_RUNNING, "0 0 1 * * ?", true, due, true);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", blockedPauseTaskId), new Document("$set", new Document("agentId", agentId)));

        ObjectId blockingJobId = new ObjectId();
        trackedRebalanceJobIds.add(blockingJobId);
        mongoTemplate.getCollection(COLL_REBALANCE_JOB).insertOne(new Document("_id", blockingJobId)
                .append("rebalanceId", new ObjectId().toHexString())
                .append("taskId", blockedPauseTaskId.toHexString())
                .append("status", TaskRebalanceJobStatus.STOPPING)
                .append("beginAt", new Date())
                .append("createTime", new Date())
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId()));

        Object targetSchedule = AopTestUtils.getUltimateTargetObject(scheduleService);
        TransformSchemaService origTransform = (TransformSchemaService) ReflectionTestUtils.getField(
                targetSchedule, "transformSchema");
        Object targetTaskService = AopTestUtils.getUltimateTargetObject(taskService);
        TaskRebalanceJobService origRebalanceJobSvc = (TaskRebalanceJobService) ReflectionTestUtils.getField(
                targetTaskService, "taskRebalanceJobService");

        AtomicInteger pauseBlockedCalls = new AtomicInteger(0);
        AtomicInteger transformCallsAfterPause = new AtomicInteger(0);
        AtomicInteger startCallsAfterPause = new AtomicInteger(0);

        TransformSchemaService observingTransform = mock(TransformSchemaService.class, delegatesTo(origTransform));
        doAnswer(inv -> {
            TaskDto target = inv.getArgument(0);
            if (target != null && blockedPauseTaskId.equals(target.getId())) {
                transformCallsAfterPause.incrementAndGet();
            }
            origTransform.transformSchemaBeforeDynamicTableName(inv.getArgument(0), inv.getArgument(1));
            return null;
        }).when(observingTransform).transformSchemaBeforeDynamicTableName(any(TaskDto.class), any(UserDetail.class));

        TaskRebalanceJobService observingRebalanceJobSvc = mock(
                TaskRebalanceJobService.class, delegatesTo(origRebalanceJobSvc));
        doAnswer(inv -> {
            String tid = inv.getArgument(0);
            boolean blocked = origRebalanceJobSvc.hasBlockingActiveJob(tid, inv.getArgument(1), inv.getArgument(2));
            if (blockedPauseTaskId.toHexString().equals(tid) && blocked) {
                StackTraceElement[] frames = Thread.currentThread().getStackTrace();
                boolean fromStart = Arrays.stream(frames).anyMatch(f ->
                        "startInternal".equals(f.getMethodName()) || "start".equals(f.getMethodName()));
                if (fromStart) {
                    startCallsAfterPause.incrementAndGet();
                } else {
                    pauseBlockedCalls.incrementAndGet();
                }
            }
            return blocked;
        }).when(observingRebalanceJobSvc).hasBlockingActiveJob(anyString(), anyLong(), any());

        ReflectionTestUtils.setField(targetSchedule, "transformSchema", observingTransform);
        ReflectionTestUtils.setField(targetTaskService, "taskRebalanceJobService", observingRebalanceJobSvc);
        try {
            // 不删重平衡锁、不人为强改任务状态、不依赖固定日志文案；真实跑完 pause 抛异常与 performTaskWithSpin 异常路径
            try {
                scheduleService.executeTask(taskService.findById(blockedPauseTaskId, admin));
            } catch (RuntimeException ex) {
                Throwable root = ex instanceof CompletionException && ex.getCause() != null ? ex.getCause() : ex;
                if (!(root instanceof BizException biz && "task.rebalance.taskRebalancing".equals(biz.getErrorCode()))) {
                    throw ex;
                }
            }
        } finally {
            ReflectionTestUtils.setField(targetSchedule, "transformSchema", origTransform);
            ReflectionTestUtils.setField(targetTaskService, "taskRebalanceJobService", origRebalanceJobSvc);
        }

        assertThat(pauseBlockedCalls.get())
                .as("pause must genuinely hit active rebalance lock")
                .isGreaterThanOrEqualTo(1);

        ItAssertions.expectKnownDefect(
                "tapdata/tapdata-baseit#16/TM-DEF-33",
                "ScheduleService#executeTask(L113-123) 的 exceptionally 吞掉 pause/renew 异常并返回正常值 \"error\" 且 performTaskWithSpin 超时后仍继续调用 transformSchema 与 taskService.start",
                AssertionError.class,
                err -> err instanceof MultipleFailuresError mfe
                        && mfe.getFailures().size() == 2
                        && mfe.getFailures().stream().anyMatch(f -> f.getMessage() != null
                                && f.getMessage().contains("transformSchema invocations after pause failure"))
                        && mfe.getFailures().stream().anyMatch(f -> f.getMessage() != null
                                && f.getMessage().contains("taskService.start invocations after pause failure")),
                () -> assertAll(
                        () -> assertThat(transformCallsAfterPause.get())
                                .as("transformSchema invocations after pause failure must be 0")
                                .isZero(),
                        () -> assertThat(startCallsAfterPause.get())
                                .as("taskService.start invocations after pause failure must be 0")
                                .isZero()
                )
        );
    }

    @Test
    @DisplayName("TM-03.4-10: 云版超限在 is_deleted/flag 守卫前写入 crontabScheduleMsg；未超限时已删/关开关直接 return")
    void tm034_10_shouldRecordCloudScheduleLimitBeforeGuardsAndRespectDeletedOrDisabledWhenWithinLimit() {
        seed.forceBuildProfile("CLOUD");
        String limitedAgent = "it-agent-ord-" + UUID.randomUUID().toString().substring(0, 8);
        ObjectId limitedWorkerId = seed.seedOnlineWorker(limitedAgent, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", limitedWorkerId),
                new Document("$set", new Document("agentTags", List.of("limitScheduleTask:1"))));
        seedRunningFillerTask(limitedAgent);
        seedRunningFillerTask(limitedAgent);

        ObjectId disabledOverLimit = seedCronTask("ord-disabled-over", ParentTaskDto.TYPE_INITIAL_SYNC,
                TaskDto.STATUS_COMPLETE, "0 0 1 * * ?", false, System.currentTimeMillis() - 5_000L, true);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", disabledOverLimit),
                new Document("$set", new Document("agentId", limitedAgent).append("is_deleted", true)));

        scheduleService.executeTask(taskService.findById(disabledOverLimit, admin));
        Document overDoc = seed.findTaskDoc(disabledOverLimit);
        assertThat(overDoc.getString("crontabScheduleMsg")).isEqualTo("Task.ScheduleLimit");
        assertThat(overDoc.getString("status")).isEqualTo(TaskDto.STATUS_COMPLETE);

        seed.forceBuildProfile("DAAS");
        ObjectId deletedWithinLimit = seedCronTask("ord-deleted-ok", ParentTaskDto.TYPE_INITIAL_SYNC,
                TaskDto.STATUS_COMPLETE, "0 0 1 * * ?", true, System.currentTimeMillis() - 5_000L, true);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", deletedWithinLimit), new Document("$set", new Document("is_deleted", true)));
        ObjectId flagOffWithinLimit = seedCronTask("ord-flagoff-ok", ParentTaskDto.TYPE_INITIAL_SYNC,
                TaskDto.STATUS_COMPLETE, "0 0 1 * * ?", false, System.currentTimeMillis() - 5_000L, true);

        scheduleService.executeTask(taskService.findById(deletedWithinLimit, admin));
        scheduleService.executeTask(taskService.findById(flagOffWithinLimit, admin));

        assertThat(seed.findTaskDoc(deletedWithinLimit).getString("status")).isEqualTo(TaskDto.STATUS_COMPLETE);
        assertThat(seed.findTaskDoc(flagOffWithinLimit).getString("status")).isEqualTo(TaskDto.STATUS_COMPLETE);
        assertThat(mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                .countDocuments(new Document("taskId", new Document("$in",
                        List.of(deletedWithinLimit.toHexString(), flagOffWithinLimit.toHexString()))))).isZero();
    }

    private ObjectId seedMigrateTaskWithPlan(
            String prefix, String status, boolean planFlag, Long planStartDate, boolean transformed, String cronMsg) {
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("src"), "Mysql", "mysql-pdk", null, admin);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "mysql-pdk", null, admin);
        ObjectId id = seed.seedMigrateTask(seed.uniqueName(prefix), status, srcConn, tgtConn, List.of("orders"), admin);
        Document set = new Document("planStartDateFlag", planFlag).append("transformed", transformed);
        if (planStartDate != null) {
            set.append("planStartDate", planStartDate);
        }
        if (cronMsg != null) {
            set.append("crontabScheduleMsg", cronMsg);
        }
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(new Document("_id", id), new Document("$set", set));
        trackedTaskIds.add(id);
        return id;
    }

    private ObjectId seedCronTask(
            String prefix, String type, String status, String cronExpr, boolean cronFlag, Long scheduleDate, boolean transformed) {
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("src"), "Mysql", "mysql-pdk", null, admin);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "mysql-pdk", null, admin);
        ObjectId id = seed.seedMigrateTask(seed.uniqueName(prefix), status, srcConn, tgtConn, List.of("orders"), admin);
        Document set = new Document("type", type)
                .append("crontabExpressionFlag", cronFlag)
                .append("crontabExpression", cronExpr)
                .append("transformed", transformed);
        if (scheduleDate != null) {
            set.append("scheduleDate", scheduleDate);
        }
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(new Document("_id", id), new Document("$set", set));
        trackedTaskIds.add(id);
        return id;
    }

    private void holdScheduleLock(String lockName, Duration duration) {
        Date now = new Date();
        Date until = new Date(now.getTime() + duration.toMillis());
        mongoTemplate.getCollection(TmTestData.COLL_SCHEDULE_LOCK).replaceOne(
                new Document("_id", lockName),
                new Document("_id", lockName)
                        .append("lockUntil", until)
                        .append("lockedAt", now)
                        .append("lockedBy", "it-test-holder"),
                new com.mongodb.client.model.ReplaceOptions().upsert(true));
    }

    private void seedRunningFillerTask(String targetAgentId) {
        ObjectId id = seed.seedTask(new Document()
                .append("name", seed.uniqueName("filler-run"))
                .append("syncType", "migrate")
                .append("type", "initial_sync+cdc")
                .append("status", TaskDto.STATUS_RUNNING)
                .append("agentId", targetAgentId)
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId())
                .append("createUser", admin.getUsername()));
        trackedTaskIds.add(id);
    }
}
