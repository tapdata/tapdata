package com.tapdata.tm.it.harness;

import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.task.service.ILicenseService;
import com.tapdata.tm.task.service.TaskService;
import org.springframework.test.util.AopTestUtils;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import java.util.function.IntSupplier;

/**
 * 可控 License 授权与管道配额契约桩（包 5 · {@code C-06 / TM-16}）。
 * <p>
 * 在集成测试作用域内接管 {@link TaskService} 内部的 {@link ILicenseService} 委托，支持一键切换：
 * <ul>
 *   <li>合法激活放行（{@link #allowAll()}）；</li>
 *   <li>授权过期/零配额拦截（{@link #denyAll()}，触发真实 {@code Task.LicenseScheduleLimit}）；</li>
 *   <li>按活跃管道数动态配额拦截（{@link #withPipelineLimit(int, IntSupplier)}）；</li>
 *   <li>按任务/租户特征自定义规则（{@link #withRule(BiPredicate)}）。</li>
 * </ul>
 * {@link #close()} 时无条件还原原始 {@link ILicenseService} Bean，绝不污染同容器后续用例。
 */
public final class TestLicenseHarness implements AutoCloseable {

    private final Object targetTaskService;
    private final ILicenseService originalLicenseService;
    private final AtomicReference<BiPredicate<TaskDto, UserDetail>> rule = new AtomicReference<>((t, u) -> true);
    private final List<String> checkedTaskIds = new CopyOnWriteArrayList<>();
    private boolean closed;

    private TestLicenseHarness(Object targetTaskService, ILicenseService originalLicenseService) {
        this.targetTaskService = targetTaskService;
        this.originalLicenseService = originalLicenseService;
    }

    /** 挂载到 Spring 容器中的 {@link TaskService}（自动穿透代理定位 {@code TaskServiceImpl.iLicenseService}）。 */
    public static TestLicenseHarness attach(TaskService taskService) {
        Objects.requireNonNull(taskService, "taskService 不能为空");
        Object target = AopTestUtils.getUltimateTargetObject(taskService);
        ILicenseService original = (ILicenseService) ReflectionTestUtils.getField(target, "iLicenseService");
        TestLicenseHarness harness = new TestLicenseHarness(target, original);
        ILicenseService delegate = (taskDto, user) -> {
            String id = (taskDto != null && taskDto.getId() != null) ? taskDto.getId().toHexString() : "<null>";
            harness.checkedTaskIds.add(id);
            return harness.rule.get().test(taskDto, user);
        };
        ReflectionTestUtils.setField(target, "iLicenseService", delegate);
        return harness;
    }

    /** 模拟有效 License（放行所有任务启动）。 */
    public TestLicenseHarness allowAll() {
        rule.set((taskDto, user) -> true);
        return this;
    }

    /** 模拟 License 过期或配额耗尽（拦截所有任务启动并触发 {@code Task.LicenseScheduleLimit}）。 */
    public TestLicenseHarness denyAll() {
        rule.set((taskDto, user) -> false);
        return this;
    }

    /** 模拟最大运行管道配额限制（当 {@code currentActiveCount < maxAllowed} 时放行，否则拦截）。 */
    public TestLicenseHarness withPipelineLimit(int maxAllowed, IntSupplier currentActiveCount) {
        Objects.requireNonNull(currentActiveCount, "currentActiveCount 不能为空");
        rule.set((taskDto, user) -> currentActiveCount.getAsInt() < maxAllowed);
        return this;
    }

    /** 自定义按任务/用户维度判断是否放行（如特定 syncType / Feature Flag）。 */
    public TestLicenseHarness withRule(BiPredicate<TaskDto, UserDetail> customRule) {
        rule.set(Objects.requireNonNull(customRule, "customRule 不能为空"));
        return this;
    }

    public int checkCount() {
        return checkedTaskIds.size();
    }

    public List<String> checkedTaskIds() {
        return new ArrayList<>(checkedTaskIds);
    }

    public void resetCounters() {
        checkedTaskIds.clear();
    }

    @Override
    public void close() {
        if (!closed) {
            closed = true;
            ReflectionTestUtils.setField(targetTaskService, "iLicenseService", originalLicenseService);
        }
    }
}
