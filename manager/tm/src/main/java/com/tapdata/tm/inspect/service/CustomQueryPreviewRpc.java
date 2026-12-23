package com.tapdata.tm.inspect.service;

import com.tapdata.tm.commons.inspect.CustomQueryConfig;
import com.tapdata.tm.commons.inspect.CustomQueryRequest;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.modules.api.net.service.EngineMessageExecutionService;
import io.tapdata.pdk.apis.entity.message.ServiceCaller;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** Asynchronous preview RPC with bounded dispatch and at most two outstanding requests per user. */
@Slf4j
@Service
public class CustomQueryPreviewRpc {
    private static final ExecutorService DISPATCH = new ThreadPoolExecutor(0, 16, 60, TimeUnit.SECONDS,
            new SynchronousQueue<>(), r -> { Thread t = new Thread(r, "inspect-preview-rpc"); t.setDaemon(true); return t; });
    private static final ScheduledThreadPoolExecutor DEADLINES = new ScheduledThreadPoolExecutor(1,
            r -> { Thread t = new Thread(r, "inspect-preview-deadline"); t.setDaemon(true); return t; });
    static { DEADLINES.setRemoveOnCancelPolicy(true); }
    private final ConcurrentHashMap<String, Integer> activeUsers = new ConcurrentHashMap<>();
    private final Semaphore capacity = new Semaphore(16);

    protected EngineMessageExecutionService executionService() {
        return InstanceFactory.instance(EngineMessageExecutionService.class, true);
    }

    public CompletableFuture<CustomQueryConfig.Snapshot> testAsync(CustomQueryRequest request, String userId) {
        request.validate();
        if (userId == null || userId.isEmpty()) throw new IllegalArgumentException("Authenticated user is required");
        AtomicBoolean acquired = new AtomicBoolean();
        activeUsers.compute(userId, (key, count) -> {
            int current = count == null ? 0 : count;
            if (current >= 2 || !capacity.tryAcquire()) return count;
            acquired.set(true); return current + 1;
        });
        if (!acquired.get()) throw new RejectedExecutionException("Too many concurrent custom query previews; try again later");
        String requestId = UUID.randomUUID().toString();
        CustomQueryRequest dispatchRequest = copyWithRequestId(request, requestId);
        CompletableFuture<CustomQueryConfig.Snapshot> result = new CompletableFuture<>();
        AtomicBoolean aborted = new AtomicBoolean();
        AtomicBoolean dispatched = new AtomicBoolean();
        AtomicBoolean completed = new AtomicBoolean();
        AtomicBoolean cancelSent = new AtomicBoolean();
        AtomicReference<EngineMessageExecutionService> executionRef = new AtomicReference<>();
        long timeout = request.getTimeoutSeconds() + 30L;
        ScheduledFuture<?> deadline = DEADLINES.schedule(() -> result.completeExceptionally(
                new TimeoutException("Custom query preview RPC timed out after " + timeout + " seconds")), timeout, TimeUnit.SECONDS);
        result.whenComplete((data, failure) -> {
            deadline.cancel(false);
            activeUsers.computeIfPresent(userId, (key, count) -> count == 1 ? null : count - 1);
            capacity.release();
            if (failure instanceof TimeoutException || failure instanceof CancellationException) {
                aborted.set(true);
                sendCancelIfNeeded(requestId, executionRef, dispatched, completed, cancelSent);
            }
        });
        try {
            DISPATCH.execute(() -> {
                try {
                    EngineMessageExecutionService execution = executionService();
                    if (execution == null) throw new IllegalStateException("Engine execution service is unavailable");
                    if (result.isDone() || aborted.get()) return;
                    ServiceCaller caller = ServiceCaller.create(requestId).className("CustomQueryPreviewService")
                            .method("test").args(new Object[]{dispatchRequest});
                    caller.setReturnClass(CustomQueryConfig.Snapshot.class.getName());
                    executionRef.set(execution);
                    dispatched.set(true);
                    execution.call(caller, (data, failure) -> {
                        completed.set(true);
                        if (failure != null) result.completeExceptionally(failure);
                        else if (data instanceof CustomQueryConfig.Snapshot) result.complete((CustomQueryConfig.Snapshot) data);
                        else result.completeExceptionally(new IllegalStateException("Invalid custom query preview response"));
                    });
                    if (aborted.get()) {
                        sendCancelIfNeeded(requestId, executionRef, dispatched, completed, cancelSent);
                    }
                } catch (Error e) {
                    result.completeExceptionally(e);
                    throw e;
                } catch (Exception e) {
                    result.completeExceptionally(e);
                }
            });
        } catch (RejectedExecutionException e) {
            result.completeExceptionally(e);
        }
        return result;
    }

    private static CustomQueryRequest copyWithRequestId(CustomQueryRequest source, String requestId) {
        CustomQueryRequest copy = new CustomQueryRequest();
        copy.setConnectionId(source.getConnectionId());
        copy.setQuery(source.getQuery());
        copy.setKind(source.getKind());
        copy.setCollection(source.getCollection());
        copy.setTimezone(source.getTimezone());
        copy.setTimeoutSeconds(source.getTimeoutSeconds());
        copy.setIgnoreCase(source.isIgnoreCase());
        copy.setRequestId(requestId);
        return copy;
    }

    private void sendCancelIfNeeded(String requestId,
                                    AtomicReference<EngineMessageExecutionService> executionRef,
                                    AtomicBoolean dispatched,
                                    AtomicBoolean completed,
                                    AtomicBoolean cancelSent) {
        if (!dispatched.get() || completed.get()) {
            return;
        }
        EngineMessageExecutionService execution = executionRef.get();
        if (execution == null || !cancelSent.compareAndSet(false, true)) {
            return;
        }
        ServiceCaller cancelCaller = ServiceCaller.create(UUID.randomUUID().toString())
                .className("CustomQueryPreviewService")
                .method("cancel")
                .args(new Object[]{requestId});
        cancelCaller.setReturnClass(Boolean.class.getName());
        try {
            execution.call(cancelCaller, (data, failure) -> {
                if (failure != null) {
                    log.warn("Failed to cancel custom query preview {}: {}", requestId, failure.getMessage());
                }
            });
        } catch (Exception e) {
            log.warn("Failed to dispatch cancel for custom query preview {}: {}", requestId, e.getMessage());
        }
    }

    /** Synchronous adapter for non-HTTP callers; the controller uses testAsync. */
    public CustomQueryConfig.Snapshot test(CustomQueryRequest request) throws Exception {
        CompletableFuture<CustomQueryConfig.Snapshot> future = testAsync(request, "internal");
        try { return future.get(); }
        catch (ExecutionException e) {
            if (e.getCause() instanceof Exception) throw (Exception) e.getCause();
            if (e.getCause() instanceof Error) throw (Error) e.getCause();
            throw new IllegalStateException("Custom query preview failed", e.getCause());
        } catch (InterruptedException e) {
            future.cancel(true);
            Thread.currentThread().interrupt(); throw e;
        }
    }
}
