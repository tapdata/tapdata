package com.tapdata.tm.inspect.service;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.tapdata.tm.commons.inspect.CustomQueryConfig;
import com.tapdata.tm.commons.inspect.CustomQueryRequest;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.service.WorkerService;
import io.tapdata.modules.api.net.service.EngineMessageExecutionService;
import io.tapdata.pdk.apis.entity.message.EngineMessage;
import io.tapdata.pdk.apis.entity.message.ServiceCaller;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;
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
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Batch 3 TM 开源单测：DI-12-14 自定义查询预览 RPC 并发限流与真实 DEADLINES 超时回调取消传播探针。
 */
@DisplayName("ENG-13.2/TM DI-12-14 自定义查询预览 RPC 并发配额与超时取消传播单测")
class CustomQueryPreviewRpcBatch3Test {

    private CustomQueryRequest newRequest() {
        CustomQueryRequest req = new CustomQueryRequest();
        req.setConnectionId("507f1f77bcf86cd799439011");
        req.setKind("sql");
        req.setQuery("SELECT 1");
        req.setTimeoutSeconds(1);
        return req;
    }

    @Test
    @DisplayName("DI-12-14 单用户并发上限 2 且生产 DEADLINES 超时后必须按请求 ID 向 Engine 传播取消防槽位泄漏")
    void shouldEnforcePerUserLimitAndPropagateCancelToEngineOnTimeout() throws Exception {
        List<ServiceCaller> dispatched = new ArrayList<>();
        CountDownLatch firstDispatched = new CountDownLatch(2);
        CountDownLatch cancelsDispatched = new CountDownLatch(2);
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
                    cancelsDispatched.countDown();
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

        CustomQueryRequest req = newRequest();

        CompletableFuture<CustomQueryConfig.Snapshot> f1 = rpc.testAsync(req, "user-a");
        CompletableFuture<CustomQueryConfig.Snapshot> f2 = rpc.testAsync(req, "user-a");
        assertTrue(firstDispatched.await(5, TimeUnit.SECONDS));

        assertThrows(RejectedExecutionException.class, () -> rpc.testAsync(req, "user-a"),
                "单用户最多允许 2 个在途预览请求");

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

        assertTrue(cancelsDispatched.await(5, TimeUnit.SECONDS), "超时后取消 RPC 应在异步执行器内完成派发");

        CompletableFuture<CustomQueryConfig.Snapshot> f3 = rpc.testAsync(req, "user-a");
        f3.complete(new CustomQueryConfig.Snapshot());

        Set<String> dispatchedIds;
        Set<String> cancelledIds;
        synchronized (dispatched) {
            dispatchedIds = dispatched.stream()
                    .filter(c -> "test".equals(c.getMethod()))
                    .map(ServiceCaller::getId)
                    .collect(Collectors.toSet());
            cancelledIds = dispatched.stream()
                    .filter(c -> "cancel".equalsIgnoreCase(c.getMethod()))
                    .map(c -> String.valueOf(c.getArgs()[0]))
                    .collect(Collectors.toSet());
        }
        assertEquals(2, dispatchedIds.size(), "必须捕获到 2 个已派发预览请求的唯一请求 ID");
        assertEquals(2, cancelCalls.get(),
                "2 个真实超时请求(" + dispatchedIds + ")应向 Engine 传播 2 次取消调用，实际 cancelCalls=" + cancelCalls.get());
        assertEquals(dispatchedIds, cancelledIds, "取消请求携带的 ID 必须与超时预览请求 ID 完全一致");
    }

    @Test
    void shouldBindTestAndCancelToSameEngineProcessIdAndWarnOnFalse() throws Exception {
        Worker w1 = new Worker();
        w1.setProcessId("engine-1");
        Worker w2 = new Worker();
        w2.setProcessId("engine-2");
        WorkerService workerService = mock(WorkerService.class);
        when(workerService.findAvailableAgentBySystem(anyList())).thenReturn(List.of(w1, w2));

        List<ServiceCaller> callers = new ArrayList<>();
        CountDownLatch testDispatched = new CountDownLatch(1);
        CountDownLatch cancelDone = new CountDownLatch(1);
        EngineMessageExecutionService fakeExec = mock(EngineMessageExecutionService.class);
        Mockito.doAnswer(inv -> {
            ServiceCaller caller = inv.getArgument(0);
            BiConsumer<Object, Throwable> cb = inv.getArgument(1);
            synchronized (callers) {
                callers.add(caller);
            }
            if ("test".equals(caller.getMethod())) {
                testDispatched.countDown();
            } else if ("cancel".equals(caller.getMethod())) {
                cb.accept(Boolean.FALSE, null);
                cancelDone.countDown();
            }
            return null;
        }).when(fakeExec).call(Mockito.any(EngineMessage.class), Mockito.any());

        CustomQueryPreviewRpc rpc = new CustomQueryPreviewRpc() {
            @Override
            protected EngineMessageExecutionService executionService() {
                return fakeExec;
            }
        };
        rpc.setWorkerService(workerService);

        Logger logger = (Logger) LoggerFactory.getLogger(CustomQueryPreviewRpc.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            CompletableFuture<CustomQueryConfig.Snapshot> future = rpc.testAsync(newRequest(), "user-bind");
            assertTrue(testDispatched.await(5, TimeUnit.SECONDS));
            future.cancel(true);
            assertTrue(cancelDone.await(5, TimeUnit.SECONDS));

            ServiceCaller testCaller;
            ServiceCaller cancelCaller;
            synchronized (callers) {
                testCaller = callers.stream().filter(c -> "test".equals(c.getMethod())).findFirst().orElseThrow();
                cancelCaller = callers.stream().filter(c -> "cancel".equals(c.getMethod())).findFirst().orElseThrow();
            }
            assertEquals(1, testCaller.getSubscribeIds().size());
            assertEquals(testCaller.getSubscribeIds(), cancelCaller.getSubscribeIds());
            assertTrue(appender.list.stream().anyMatch(e ->
                    e.getLevel() == Level.WARN && e.getFormattedMessage().contains("Engine reported no active custom query preview to cancel")));
        } finally {
            logger.detachAppender(appender);
            appender.stop();
        }
    }

    @Test
    void shouldNotBlockDeadlineThreadWhenCancelCallBlocks() throws Exception {
        CountDownLatch testDispatched = new CountDownLatch(1);
        CountDownLatch cancelEntered = new CountDownLatch(1);
        CountDownLatch releaseCancel = new CountDownLatch(1);
        EngineMessageExecutionService fakeExec = mock(EngineMessageExecutionService.class);
        Mockito.doAnswer(inv -> {
            ServiceCaller caller = inv.getArgument(0);
            if ("test".equals(caller.getMethod())) {
                testDispatched.countDown();
            } else if ("cancel".equals(caller.getMethod())) {
                cancelEntered.countDown();
                releaseCancel.await(5, TimeUnit.SECONDS);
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
        try {
            CompletableFuture<CustomQueryConfig.Snapshot> future = rpc.testAsync(newRequest(), "user-nonblock");
            assertTrue(testDispatched.await(5, TimeUnit.SECONDS));
            Runnable deadlineTask = deadlines.getQueue().stream()
                    .filter(task -> !baselineTasks.contains(task))
                    .findFirst().orElseThrow();
            long startNanos = System.nanoTime();
            deadlineTask.run();
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            assertTrue(elapsedMs < 1000L, "DEADLINES 线程不得被阻塞型 cancel 拖死，实际耗时=" + elapsedMs + "ms");
            assertTrue(cancelEntered.await(5, TimeUnit.SECONDS));
            assertTrue(future.isCompletedExceptionally());
        } finally {
            releaseCancel.countDown();
        }
    }

    @Test
    void shouldNotDispatchTestAfterTimeoutAbort() throws Exception {
        CountDownLatch lookupEntered = new CountDownLatch(1);
        CountDownLatch releaseLookup = new CountDownLatch(1);
        AtomicInteger callCount = new AtomicInteger();
        EngineMessageExecutionService fakeExec = mock(EngineMessageExecutionService.class);
        Mockito.doAnswer(inv -> {
            callCount.incrementAndGet();
            return null;
        }).when(fakeExec).call(Mockito.any(EngineMessage.class), Mockito.any());

        CustomQueryPreviewRpc rpc = new CustomQueryPreviewRpc() {
            @Override
            protected EngineMessageExecutionService executionService() {
                lookupEntered.countDown();
                try {
                    releaseLookup.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return fakeExec;
            }
        };

        CompletableFuture<CustomQueryConfig.Snapshot> future = rpc.testAsync(newRequest(), "user-toctou");
        assertTrue(lookupEntered.await(5, TimeUnit.SECONDS));
        future.completeExceptionally(new TimeoutException("simulated timeout before dispatch"));
        releaseLookup.countDown();
        Thread.sleep(150);
        assertEquals(0, callCount.get(), "超时已触发后不得再向 Engine 派发 test 或 cancel");
    }
}
