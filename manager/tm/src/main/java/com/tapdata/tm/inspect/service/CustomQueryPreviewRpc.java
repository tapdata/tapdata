package com.tapdata.tm.inspect.service;

import com.tapdata.tm.commons.inspect.CustomQueryConfig;
import com.tapdata.tm.commons.inspect.CustomQueryRequest;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.service.WorkerService;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.modules.api.net.service.EngineMessageExecutionService;
import io.tapdata.pdk.apis.entity.message.ServiceCaller;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.bson.types.ObjectId;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** Asynchronous preview RPC with bounded dispatch and at most two outstanding requests per user. */
@Slf4j
@Service
public class CustomQueryPreviewRpc {
    private static final ExecutorService DISPATCH = new ThreadPoolExecutor(0, 16, 60, TimeUnit.SECONDS,
            new SynchronousQueue<>(), r -> { Thread t = new Thread(r, "inspect-preview-rpc"); t.setDaemon(true); return t; });
    private static final ScheduledThreadPoolExecutor DEADLINES = new ScheduledThreadPoolExecutor(1,
            r -> { Thread t = new Thread(r, "inspect-preview-deadline"); t.setDaemon(true); return t; });
    private static final ThreadPoolExecutor CANCELS = new ThreadPoolExecutor(4, 4, 60, TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(64),
            r -> { Thread t = new Thread(r, "inspect-preview-cancel"); t.setDaemon(true); return t; },
            (r, executor) -> log.warn("Dropped custom query preview cancel task: cancel executor saturated"));
    static {
        DEADLINES.setRemoveOnCancelPolicy(true);
        CANCELS.allowCoreThreadTimeOut(true);
    }

    private final ConcurrentHashMap<String, Integer> activeUsers = new ConcurrentHashMap<>();
    private final Semaphore capacity = new Semaphore(16);
    private final AtomicInteger engineCursor = new AtomicInteger();

    @Setter(onMethod_ = {@Autowired(required = false)})
    private WorkerService workerService;
    @Setter(onMethod_ = {@Autowired(required = false)})
    private UserService userService;

    protected EngineMessageExecutionService executionService() {
        return InstanceFactory.instance(EngineMessageExecutionService.class, true);
    }

    protected String selectTargetEngineId(CustomQueryRequest request, String userId) {
        if (workerService == null) {
            return null;
        }
        UserDetail user = (userService != null && ObjectId.isValid(userId))
                ? userService.loadUserById(new ObjectId(userId))
                : null;
        List<Worker> workers = user != null
                ? workerService.findAvailableAgent(user)
                : workerService.findAvailableAgentBySystem(Collections.emptyList());
        List<String> processIds = new ArrayList<>();
        if (workers != null) {
            for (Worker worker : workers) {
                if (worker != null && worker.getProcessId() != null && !worker.getProcessId().isBlank()) {
                    processIds.add(worker.getProcessId());
                }
            }
        }
        if (processIds.isEmpty()) {
            throw new IllegalStateException("No available engine for custom query preview");
        }
        return processIds.get(Math.floorMod(engineCursor.getAndIncrement(), processIds.size()));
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
        Object stateLock = new Object();
        AtomicBoolean aborted = new AtomicBoolean();
        AtomicBoolean dispatched = new AtomicBoolean();
        AtomicBoolean completed = new AtomicBoolean();
        AtomicBoolean cancelSent = new AtomicBoolean();
        AtomicReference<EngineMessageExecutionService> executionRef = new AtomicReference<>();
        AtomicReference<String> targetEngineRef = new AtomicReference<>();
        long timeout = request.getTimeoutSeconds() + 30L;
        ScheduledFuture<?> deadline = DEADLINES.schedule(() -> result.completeExceptionally(
                new TimeoutException("Custom query preview RPC timed out after " + timeout + " seconds")), timeout, TimeUnit.SECONDS);
        result.whenComplete((data, failure) -> {
            deadline.cancel(false);
            activeUsers.computeIfPresent(userId, (key, count) -> count == 1 ? null : count - 1);
            capacity.release();
            if (failure instanceof TimeoutException || failure instanceof CancellationException) {
                EngineMessageExecutionService executionToCancel = null;
                String engineToCancel = null;
                synchronized (stateLock) {
                    aborted.set(true);
                    if (dispatched.get() && !completed.get() && cancelSent.compareAndSet(false, true)) {
                        executionToCancel = executionRef.get();
                        engineToCancel = targetEngineRef.get();
                    }
                }
                if (executionToCancel != null) {
                    dispatchCancelAsync(requestId, engineToCancel, executionToCancel);
                }
            }
        });
        try {
            DISPATCH.execute(() -> {
                try {
                    EngineMessageExecutionService execution = executionService();
                    if (execution == null) throw new IllegalStateException("Engine execution service is unavailable");
                    String targetEngineId = selectTargetEngineId(dispatchRequest, userId);
                    ServiceCaller caller = ServiceCaller.create(requestId).className("CustomQueryPreviewService")
                            .method("test").args(new Object[]{dispatchRequest});
                    caller.setReturnClass(CustomQueryConfig.Snapshot.class.getName());
                    if (targetEngineId != null && !targetEngineId.isBlank()) {
                        caller.subscribeIds("processId_" + targetEngineId);
                    }
                    synchronized (stateLock) {
                        if (result.isDone() || aborted.get()) {
                            return;
                        }
                        executionRef.set(execution);
                        targetEngineRef.set(targetEngineId);
                        dispatched.set(true);
                    }
                    execution.call(caller, (data, failure) -> {
                        synchronized (stateLock) {
                            completed.set(true);
                        }
                        if (failure != null) result.completeExceptionally(failure);
                        else if (data instanceof CustomQueryConfig.Snapshot) result.complete((CustomQueryConfig.Snapshot) data);
                        else result.completeExceptionally(new IllegalStateException("Invalid custom query preview response"));
                    });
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

    private void dispatchCancelAsync(String requestId, String targetEngineId, EngineMessageExecutionService execution) {
        ServiceCaller cancelCaller = ServiceCaller.create(UUID.randomUUID().toString())
                .className("CustomQueryPreviewService")
                .method("cancel")
                .args(new Object[]{requestId});
        cancelCaller.setReturnClass(Boolean.class.getName());
        if (targetEngineId != null && !targetEngineId.isBlank()) {
            cancelCaller.subscribeIds("processId_" + targetEngineId);
        }
        CANCELS.execute(() -> {
            try {
                execution.call(cancelCaller, (data, failure) -> {
                    if (failure != null) {
                        log.warn("Failed to cancel custom query preview {}: {}", requestId, failure.getMessage());
                    } else if (Boolean.FALSE.equals(data)) {
                        log.warn("Engine reported no active custom query preview to cancel for {}", requestId);
                    }
                });
            } catch (Exception e) {
                log.warn("Failed to dispatch cancel for custom query preview {}: {}", requestId, e.getMessage());
            }
        });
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
