package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.flow.engine.V2.monitor.impl.TableMonitor;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryService;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-08.1 重试窗口、默认周期边界与 {@link TaskRetryService#canTaskRetry} 跨阶段守卫（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#148} 2 条 Fake-PDK 零外库用例：
 * {@code ENG-08.1-01}、{@code ENG-08.1-02}。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-08.1 TaskRetryService 重试窗口与跨阶段守卫（Fake-PDK）")
class FaultRetryWindowAndGuardFakePdkIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithoutDbForge();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-08.1-01 TaskRetryService 重试窗口、getMethodRetryDurationMinutes 保底 1L 与 getRetryTimes 回退边界")
    void eng08_1_01_retryDurationWindowFloorAndDefaultPeriodFallback() {
        TaskRetryFactory factory = TaskRetryFactory.getInstance();

        // 1. retryDurationMs <= 0（0 与负值）均归零，getMethodRetryDurationMs / Minutes 返回 0L，canTaskRetry 拒重试
        TaskDto zeroTask = newTaskDto(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDto negTask = newTaskDto(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        String zeroId = zeroTask.getId().toHexString();
        String negId = negTask.getId().toHexString();
        try {
            TaskRetryService zeroService = factory.getTaskRetryService(zeroTask, 0L, 1_000L, 3L);
            assertEquals(0L, zeroService.getMethodRetryDurationMs());
            assertEquals(0L, zeroService.getMethodRetryDurationMinutes());
            TaskRetryService.TaskRetryResult zeroResult = zeroService.canTaskRetry();
            assertFalse(zeroResult.isCanRetry());
            assertEquals("Max retry duration set to 0", zeroResult.getCantRetryReason());

            TaskRetryService negService = factory.getTaskRetryService(negTask, -5_000L, 1_000L, 3L);
            assertEquals(0L, negService.getMethodRetryDurationMs());
            assertEquals(0L, negService.getMethodRetryDurationMinutes());
            TaskRetryService.TaskRetryResult negResult = negService.canTaskRetry();
            assertFalse(negResult.isCanRetry());
            assertEquals("Max retry duration set to 0", negResult.getCantRetryReason());
        } finally {
            factory.removeTaskRetryService(zeroId);
            factory.removeTaskRetryService(negId);
        }

        // 2. retryDurationMs > 0 但剩余不足 1 分钟（如 20s）时，getMethodRetryDurationMinutes 保底返回 1L
        TaskDto shortTask = newTaskDto(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        String shortId = shortTask.getId().toHexString();
        try {
            TaskRetryService shortService = factory.getTaskRetryService(shortTask, 20_000L, 5_000L, 3L);
            assertTrue(shortService.getMethodRetryDurationMs() > 0L && shortService.getMethodRetryDurationMs() <= 15_000L,
                    "未 start 时方法重试时长受 methodRetryTime*interval 与总窗口双重上限约束");
            assertEquals(1L, shortService.getMethodRetryDurationMinutes(),
                    "retryDurationMs > 0 且不足 1 分钟时 getMethodRetryDurationMinutes 必须保底返回 1L");

            shortService.start();
            assertEquals(1L, shortService.getMethodRetryDurationMinutes(),
                    "已 start 且剩余不足 1 分钟时仍必须保底返回 1L");
        } finally {
            factory.removeTaskRetryService(shortId);
        }

        // 3. getRetryTimes(<=0) 回退 DEFAULT_RETRY_PERIOD_SECONDS(60s)，DEFAULT_FUNCTION_RETRY_TIME_SECOND(900)/60 = 15
        assertEquals(TimeUnit.MINUTES.toSeconds(15L), TaskRetryService.DEFAULT_FUNCTION_RETRY_TIME_SECOND);
        assertEquals(15L, TaskRetryService.getRetryTimes(0L), "retryIntervalSecond=0 必须回退 60s 得 15 次");
        assertEquals(15L, TaskRetryService.getRetryTimes(-5L), "retryIntervalSecond=-5 必须回退 60s 得 15 次");
        assertEquals(15L, TaskRetryService.getRetryTimes(60L));
        assertEquals(30L, TaskRetryService.getRetryTimes(30L));
    }

    @Test
    @DisplayName("ENG-08.1-02 TaskRetryService#canTaskRetry 未启动拒重试 vs TableMonitor.MetadataQueryException 跨阶段放行与超窗约束")
    void eng08_1_02_canTaskRetryNotStartedVsMetadataQueryExceptionCrossStageAndWindowLimit() {
        TaskRetryFactory factory = TaskRetryFactory.getInstance();
        TaskDto taskDto = newTaskDto(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        String taskId = taskDto.getId().toHexString();

        // 在 MockTM 写入全量阶段且无 syncProgress 的任务文档
        Map<String, Object> taskDoc = harness.runtime().toMap(taskDto);
        taskDoc.put("_id", taskId);
        taskDoc.put("status", TaskDto.STATUS_RUNNING);
        taskDoc.remove("attrs");
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, taskDoc);

        try {
            TaskRetryService service = factory.getTaskRetryService(taskDto, 30_000L, 1_000L, 3L);

            // 1. 未调用 start() 时 endRetryTimeMs == null -> 即使携带 MetadataQueryException 也拒绝重试
            TaskRetryService.TaskRetryResult notStarted = service.canTaskRetry(
                    new TableMonitor.MetadataQueryException(new RuntimeException("meta query err")));
            assertFalse(notStarted.isCanRetry());
            assertEquals("Task retry service not start", notStarted.getCantRetryReason());

            // 2. 启动后在全量阶段且无 syncProgress：普通异常拒绝重试
            service.start();
            assertNotNull(service.getStartRetryTimeMs());
            assertNotNull(service.getEndRetryTimeMs());

            TaskRetryService.TaskRetryResult normalFailure = service.canTaskRetry(new RuntimeException("normal snapshot err"));
            assertFalse(normalFailure.isCanRetry(), "全量无 syncProgress 时普通异常必须拒重试");
            assertEquals("Sync progress is empty", normalFailure.getCantRetryReason());

            // 3. cause 链包含 TableMonitor.MetadataQueryException（直接或嵌套包装）时跨阶段放行重试
            TableMonitor.MetadataQueryException directMetaEx =
                    new TableMonitor.MetadataQueryException(new RuntimeException("direct metadata failure"));
            assertTrue(service.canTaskRetry(directMetaEx).isCanRetry(),
                    "直接抛出 TableMonitor.MetadataQueryException 在全量阶段无 syncProgress 时必须放行重试");

            RuntimeException wrappedMetaEx = new RuntimeException("outer wrapper", directMetaEx);
            assertTrue(service.canTaskRetry(wrappedMetaEx).isCanRetry(),
                    "cause 链含 TableMonitor.MetadataQueryException 时必须跨阶段放行重试");

            // 4. 超出 endRetryTimeMs 重试窗口后，即便是 MetadataQueryException 也必须拒绝重试
            long expiredEnd = System.currentTimeMillis() - 10L;
            ReflectionTestUtils.setField(service, "endRetryTimeMs", expiredEnd);
            ItAwait.awaitUntil(Duration.ofSeconds(2), Duration.ofMillis(10),
                    () -> System.currentTimeMillis() > expiredEnd,
                    "当前时钟应超过已过期 endRetryTimeMs");
            TaskRetryService.TaskRetryResult expiredResult = service.canTaskRetry(wrappedMetaEx);
            assertFalse(expiredResult.isCanRetry(), "超窗后即便是 MetadataQueryException 也必须拒绝重试");
            assertNotNull(expiredResult.getCantRetryReason());
            assertTrue(expiredResult.getCantRetryReason().startsWith("Maximum retry time exceeded:"),
                    "超窗原因必须以 Maximum retry time exceeded 开头，实际=" + expiredResult.getCantRetryReason());
            assertEquals(0L, service.getMethodRetryDurationMs(), "超窗后 getMethodRetryDurationMs 必须返回 0L");
        } finally {
            factory.removeTaskRetryService(taskId);
            harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskId);
        }
    }

    private static TaskDto newTaskDto(String type) {
        TaskDto dto = new TaskDto();
        dto.setId(new ObjectId());
        dto.setName("it-eng081-" + dto.getId().toHexString());
        dto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        dto.setType(type);
        return dto;
    }
}
