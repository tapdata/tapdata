package com.tapdata.tm.inspect.service;

import com.tapdata.tm.commons.inspect.CustomQueryConfig;
import com.tapdata.tm.commons.inspect.CustomQueryRequest;
import io.tapdata.modules.api.net.service.EngineMessageExecutionService;
import io.tapdata.pdk.apis.entity.message.EngineMessage;
import io.tapdata.pdk.apis.entity.message.ServiceCaller;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Batch 3 TM 开源单测：DI-12-14 自定义查询预览 RPC 并发限流与真实 DEADLINES 超时回调取消传播探针。
 */
@DisplayName("ENG-13.2/TM DI-12-14 自定义查询预览 RPC 并发配额与超时取消传播单测")
class CustomQueryPreviewRpcBatch3Test {

    @Test
    @DisplayName("DI-12-14 单用户并发上限 2 且生产 DEADLINES 超时后必须按请求 ID 向 Engine 传播取消防槽位泄漏")
    void shouldEnforcePerUserLimitAndPropagateCancelToEngineOnTimeout() throws Exception {
        List<ServiceCaller> dispatched = new ArrayList<>();
        CountDownLatch firstDispatched = new CountDownLatch(2);
        AtomicInteger cancelCalls = new AtomicInteger();

        EngineMessageExecutionService fakeExec = Mockito.mock(EngineMessageExecutionService.class);
        Mockito.doAnswer(inv -> {
            EngineMessage msg = inv.getArgument(0);
            BiConsumer<Object, Throwable> cb = inv.getArgument(1);
            if (msg instanceof ServiceCaller serviceCaller) {
                synchronized (dispatched) {
                    dispatched.add(serviceCaller);
                }
                if ("cancel".equalsIgnoreCase(serviceCaller.getMethod())) {
                    cancelCalls.incrementAndGet();
                    cb.accept(Boolean.TRUE, null);
                } else {
                    firstDispatched.countDown();
                }
            }
            return null;
        }).when(fakeExec).call(Mockito.any(EngineMessage.class), Mockito.any());

        CustomQueryPreviewRpc rpc = new CustomQueryPreviewRpc() {
            @Override
            protected EngineMessageExecutionService executionService() {
                return fakeExec;
            }
        };

        ScheduledThreadPoolExecutor deadlines =
                (ScheduledThreadPoolExecutor) ReflectionTestUtils.getField(CustomQueryPreviewRpc.class, "DEADLINES");
        Set<Runnable> baselineTasks = Set.copyOf(deadlines.getQueue());

        CustomQueryRequest req = new CustomQueryRequest();
        req.setConnectionId("507f1f77bcf86cd799439011");
        req.setKind("sql");
        req.setQuery("SELECT 1");
        req.setTimeoutSeconds(1);

        CompletableFuture<CustomQueryConfig.Snapshot> f1 = rpc.testAsync(req, "user-a");
        CompletableFuture<CustomQueryConfig.Snapshot> f2 = rpc.testAsync(req, "user-a");
        assertTrue(firstDispatched.await(5, TimeUnit.SECONDS));

        // 1. 单用户超过 2 个并发必须立即拒绝（正向行为硬断言）
        assertThrows(RejectedExecutionException.class, () -> rpc.testAsync(req, "user-a"),
                "单用户最多允许 2 个在途预览请求");

        // 2. 直接触发生产 DEADLINES 队列中刚注册的 2 个真实超时回调（timeout = 1 + 30 = 31s）
        List<Runnable> scheduledForThisTest = deadlines.getQueue().stream()
                .filter(task -> !baselineTasks.contains(task))
                .toList();
        assertEquals(2, scheduledForThisTest.size(), "CustomQueryPreviewRpc 必须为 2 个在途请求注册 2 个 deadline 任务");
        for (Runnable deadlineTask : scheduledForThisTest) {
            deadlineTask.run();
        }

        ExecutionException e1 = assertThrows(ExecutionException.class, () -> f1.get(2, TimeUnit.SECONDS));
        ExecutionException e2 = assertThrows(ExecutionException.class, () -> f2.get(2, TimeUnit.SECONDS));
        assertTrue(e1.getCause() instanceof TimeoutException && e1.getCause().getMessage().contains("31 seconds"));
        assertTrue(e2.getCause() instanceof TimeoutException && e2.getCause().getMessage().contains("31 seconds"));

        // 配额已释放，用户立刻可再发第 3 次（验证本地释放生效）
        CompletableFuture<CustomQueryConfig.Snapshot> f3 = rpc.testAsync(req, "user-a");
        f3.complete(new CustomQueryConfig.Snapshot());

        Set<String> dispatchedIds;
        synchronized (dispatched) {
            dispatchedIds = dispatched.stream()
                    .filter(c -> "test".equals(c.getMethod()))
                    .map(ServiceCaller::getId)
                    .collect(Collectors.toSet());
        }
        assertTrue(dispatchedIds.size() >= 2, "必须捕获到 2 个已派发预览请求的唯一请求 ID");

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#152/TM-DEF-09",
                "CustomQueryPreviewRpc.testAsync 真实 deadline 超时仅完成本地 Future 并释放本地配额，未按请求 ID 向 Engine 发送 cancel 导致远端活跃查询槽位持续泄漏",
                "expected: <true> but was: <false>",
                () -> assertTrue(cancelCalls.get() >= 2,
                        "2 个真实超时请求(" + dispatchedIds + ")应向 Engine 传播至少 2 次取消调用，实际 cancelCalls=" + cancelCalls.get())
        );
    }
}
