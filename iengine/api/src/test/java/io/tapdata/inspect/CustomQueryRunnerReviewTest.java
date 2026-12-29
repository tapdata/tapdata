package io.tapdata.inspect;

import com.tapdata.tm.commons.inspect.*;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.source.ExecuteCommandFunction;
import io.tapdata.pdk.apis.entity.ExecuteResult;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class CustomQueryRunnerReviewTest {
    private ConnectorNode node(String id, ExecuteCommandFunction function) {
        ConnectorNode node = mock(ConnectorNode.class);
        ConnectorFunctions functions = mock(ConnectorFunctions.class);
        when(functions.getExecuteCommandFunction()).thenReturn(function);
        when(node.getConnectorFunctions()).thenReturn(functions);
        TapConnectorContext context = mock(TapConnectorContext.class, RETURNS_DEEP_STUBS);
        when(context.getSpecification().getId()).thenReturn(id);
        when(node.getConnectorContext()).thenReturn(context);
        doAnswer(call -> { ((Runnable) call.getArgument(0)).run(); return null; }).when(node).applyClassLoaderContext(any());
        return node;
    }
    private CustomQueryRequest request() {
        CustomQueryRequest request = new CustomQueryRequest();
        request.setConnectionId("connection"); request.setQuery("select 1"); request.setTimeoutSeconds(10);
        return request;
    }
    @Test void sqlReachesExecuteCommandUnchangedForRelationalAndPaimonConnections() {
        for (String connector : List.of("postgres", "mysql", "Paimon")) {
            String sql = "postgres".equals(connector) ? "  select payload #>> '{a,b}' from t  "
                    : "mysql".equals(connector) ? "select /*!50000 SQL_NO_CACHE */ * from `t`"
                    : "select count(*) from t where id > 1";
            for (boolean preview : List.of(true, false)) {
                AtomicInteger calls = new AtomicInteger();
                ConnectorNode node = node(connector, (ctx, cmd, consumer) -> {
                    calls.incrementAndGet();
                    assertEquals("executeQuery", cmd.getCommand());
                    assertEquals(sql, cmd.getParams().get("sql"));
                    consumer.accept(new ExecuteResult<>().result(List.of(Collections.singletonMap("value", 42L))));
                });
                CustomQueryRequest request = request(); request.setQuery(sql);
                CustomQueryRunner.execute(node, request, 20, preview, new CustomQueryConfig.SideSummary());
                assertEquals(1, calls.get());
            }
        }
    }
    @Test void paimonCountAndRowSetsRemainSupported() {
        for (Object result : List.of(42L, List.of(Collections.singletonMap("value", 42L)))) {
            AtomicInteger cleanups = new AtomicInteger();
            ConnectorNode node = node("Paimon", (ctx, cmd, consumer) ->
                consumer.accept(new ExecuteResult<>().result(result)));
            CustomQueryConfig.SideSummary summary = new CustomQueryConfig.SideSummary();
            CustomQueryConfig.Snapshot snapshot = CustomQueryRunner.execute(
                node, request(), 20, true, summary, cleanups::incrementAndGet);
            assertEquals(List.of(Collections.singletonMap("value", 42L)), snapshot.getRows());
            assertEquals("success", summary.getStatus());
            assertEquals(1, cleanups.get());
        }
    }
    @Test void saturationFinalizesSummaryAndCleansUpRejectedInvocationExactlyOnce() throws Exception {
        CountDownLatch occupied = new CountDownLatch(16), release = new CountDownLatch(1);
        ExecutorService callers = Executors.newFixedThreadPool(16);
        List<Future<?>> running = new ArrayList<>();
        ConnectorNode blocking = node("postgres", (ctx, cmd, consumer) -> { occupied.countDown(); release.await(); });
        try {
            for (int i = 0; i < 16; i++) running.add(callers.submit(() ->
                CustomQueryRunner.execute(blocking, request(), 20, true, new CustomQueryConfig.SideSummary())));
            assertTrue(occupied.await(5, TimeUnit.SECONDS));
            AtomicInteger cleanups = new AtomicInteger();
            CustomQueryConfig.SideSummary summary = new CustomQueryConfig.SideSummary();
            RejectedExecutionException error = assertThrows(RejectedExecutionException.class, () ->
                CustomQueryRunner.execute(blocking, request(), 20, true, summary, cleanups::incrementAndGet));
            assertTrue(error.getMessage().contains("capacity"));
            assertEquals("error", summary.getStatus());
            assertTrue(summary.getEndedAt() >= summary.getStartedAt());
            assertEquals(summary.getEndedAt() - summary.getStartedAt(), summary.getDurationMillis());
            assertEquals(1, cleanups.get());
        } finally {
            release.countDown();
            // Empty rows intentionally lack schema; these accepted invocations may fail on completion.
            for (Future<?> future : running) try { future.get(3, TimeUnit.SECONDS); } catch (ExecutionException expected) { }
            callers.shutdownNow(); assertTrue(callers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    @Test void externalCancellationStopsRunningQueryAndRunsDriverCancelAndCleanupOnce() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch cancelled = new CountDownLatch(1);
        CountDownLatch cleanupDone = new CountDownLatch(1);
        AtomicInteger driverCancels = new AtomicInteger();
        AtomicInteger cleanups = new AtomicInteger();
        AtomicBoolean externalCancelled = new AtomicBoolean();
        AtomicReference<Runnable> abortRef = new AtomicReference<>();

        ConnectorNode blocking = node("postgres", (ctx, cmd, consumer) -> {
            @SuppressWarnings("unchecked")
            Consumer<Runnable> registerCancel = (Consumer<Runnable>) cmd.getParams().get("inspectRegisterCancel");
            registerCancel.accept(() -> {
                driverCancels.incrementAndGet();
                cancelled.countDown();
            });
            started.countDown();
            cancelled.await(5, TimeUnit.SECONDS);
        });

        CustomQueryConfig.SideSummary summary = new CustomQueryConfig.SideSummary();
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            Future<CustomQueryConfig.Snapshot> running = caller.submit(() ->
                    CustomQueryRunner.execute(blocking, request(), 20, true, summary,
                            () -> { cleanups.incrementAndGet(); cleanupDone.countDown(); },
                            externalCancelled, abortRef::set));
            assertTrue(started.await(5, TimeUnit.SECONDS));
            long deadline = System.currentTimeMillis() + 5000L;
            while (abortRef.get() == null && System.currentTimeMillis() < deadline) {
                Thread.onSpinWait();
            }
            assertNotNull(abortRef.get());
            externalCancelled.set(true);
            abortRef.get().run();

            assertThrows(CancellationException.class, () -> {
                try { running.get(5, TimeUnit.SECONDS); }
                catch (ExecutionException e) { throw (RuntimeException) e.getCause(); }
            });
            assertTrue(cancelled.await(5, TimeUnit.SECONDS));
            assertTrue(cleanupDone.await(5, TimeUnit.SECONDS));
            assertEquals("cancelled", summary.getStatus());
            assertEquals(1, driverCancels.get());
            assertEquals(1, cleanups.get());
        } finally {
            caller.shutdownNow();
            caller.awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    @Test void cancellationBeforeWorkerStartsRunsCleanupOnce() throws Exception {
        Queue<Runnable> deferred = new ConcurrentLinkedQueue<>();
        ExecutorService manualExecutor = new AbstractExecutorService() {
            @Override public void shutdown() { }
            @Override public List<Runnable> shutdownNow() { return List.of(); }
            @Override public boolean isShutdown() { return false; }
            @Override public boolean isTerminated() { return false; }
            @Override public boolean awaitTermination(long timeout, TimeUnit unit) { return true; }
            @Override public void execute(Runnable command) { deferred.add(command); }
        };

        AtomicInteger executed = new AtomicInteger();
        AtomicInteger cleanups = new AtomicInteger();
        AtomicBoolean externalCancelled = new AtomicBoolean();
        AtomicReference<Runnable> abortRef = new AtomicReference<>();
        ConnectorNode node = node("postgres", (ctx, cmd, consumer) -> executed.incrementAndGet());
        CustomQueryConfig.SideSummary summary = new CustomQueryConfig.SideSummary();

        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            Future<CustomQueryConfig.Snapshot> running = caller.submit(() ->
                    CustomQueryRunner.executeWithExecutor(manualExecutor, node, request(), 20, true, summary,
                            cleanups::incrementAndGet, externalCancelled, abortRef::set));
            long deadline = System.currentTimeMillis() + 5000L;
            while (abortRef.get() == null && System.currentTimeMillis() < deadline) {
                Thread.onSpinWait();
            }
            assertNotNull(abortRef.get());
            externalCancelled.set(true);
            abortRef.get().run();

            assertThrows(CancellationException.class, () -> {
                try { running.get(5, TimeUnit.SECONDS); }
                catch (ExecutionException e) { throw (RuntimeException) e.getCause(); }
            });
            assertEquals("cancelled", summary.getStatus());
            assertEquals(1, cleanups.get());
            assertEquals(0, executed.get());

            Runnable queued = deferred.poll();
            if (queued != null) queued.run();
            assertEquals(1, cleanups.get());
            assertEquals(0, executed.get());
        } finally {
            caller.shutdownNow();
            caller.awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    @Test void registerCancelRunsEachActionOnceConcurrentlyAndAfterStop() throws Exception {
        AtomicInteger action1Runs = new AtomicInteger();
        AtomicInteger action2Runs = new AtomicInteger();
        CountDownLatch action1Registered = new CountDownLatch(1);
        CountDownLatch proceedStop = new CountDownLatch(1);
        CountDownLatch cleanupDone = new CountDownLatch(1);
        AtomicBoolean externalCancelled = new AtomicBoolean();
        AtomicReference<Runnable> abortRef = new AtomicReference<>();
        AtomicReference<Consumer<Runnable>> registerRef = new AtomicReference<>();

        ConnectorNode node = node("postgres", (ctx, cmd, consumer) -> {
            @SuppressWarnings("unchecked")
            Consumer<Runnable> registerCancel = (Consumer<Runnable>) cmd.getParams().get("inspectRegisterCancel");
            registerRef.set(registerCancel);
            registerCancel.accept(action1Runs::incrementAndGet);
            action1Registered.countDown();
            proceedStop.await(5, TimeUnit.SECONDS);
        });

        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            Future<CustomQueryConfig.Snapshot> running = pool.submit(() ->
                    CustomQueryRunner.execute(node, request(), 20, true, new CustomQueryConfig.SideSummary(),
                            cleanupDone::countDown, externalCancelled, abortRef::set));
            assertTrue(action1Registered.await(5, TimeUnit.SECONDS));
            long deadline = System.currentTimeMillis() + 5000L;
            while (abortRef.get() == null && System.currentTimeMillis() < deadline) {
                Thread.onSpinWait();
            }
            assertNotNull(abortRef.get());
            externalCancelled.set(true);
            CountDownLatch startGun = new CountDownLatch(1);
            List<Future<?>> aborts = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                aborts.add(pool.submit(() -> {
                    startGun.await();
                    abortRef.get().run();
                    return null;
                }));
            }
            startGun.countDown();
            for (Future<?> abort : aborts) abort.get(5, TimeUnit.SECONDS);
            proceedStop.countDown();

            assertThrows(CancellationException.class, () -> {
                try { running.get(5, TimeUnit.SECONDS); }
                catch (ExecutionException e) { throw (RuntimeException) e.getCause(); }
            });
            assertTrue(cleanupDone.await(5, TimeUnit.SECONDS));
            assertEquals(1, action1Runs.get());

            registerRef.get().accept(action2Runs::incrementAndGet);
            assertEquals(1, action2Runs.get());
        } finally {
            proceedStop.countDown();
            pool.shutdownNow();
            pool.awaitTermination(3, TimeUnit.SECONDS);
        }
    }
}
