package com.tapdata.tm.task.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.bean.SourceDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.config.component.ProductComponent;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.task.service.FileSchemaRefreshStore.Operation;
import com.tapdata.tm.worker.dto.WorkerExpireDto;
import com.tapdata.tm.worker.service.WorkerService;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.modules.api.net.service.EngineMessageExecutionService;
import io.tapdata.pdk.apis.entity.message.ServiceCaller;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.util.UriComponentsBuilder;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.concurrent.RejectedExecutionException;

@Service
@Slf4j
public class FileSchemaRefreshService {
    private final FileSchemaRefreshStore store;
    private final TransformSchemaService transforms;
    private final TaskService tasks;
    private final ProductComponent product;
    private final WorkerService workers;
    private final AgentGroupService agentGroups;
    private final Executor discoveryExecutor;

    public FileSchemaRefreshService(FileSchemaRefreshStore store, TransformSchemaService transforms,
                                    TaskService tasks, ProductComponent product, WorkerService workers,
                                    AgentGroupService agentGroups,
                                    @Qualifier("FileSchemaRefreshExecutor") Executor discoveryExecutor) {
        this.store = store;
        this.transforms = transforms;
        this.tasks = tasks;
        this.product = product;
        this.workers = workers;
        this.agentGroups = agentGroups;
        this.discoveryExecutor = discoveryExecutor;
    }

    public static final class RefreshRequestException extends ResponseStatusException {
        public RefreshRequestException(HttpStatus status, String errorCode) {
            super(status, errorCode);
        }
    }

    public record Request(String requestId, String expectedEditVersion) {}

    public record Result(String requestId, String operationId, String statusUrl, String status,
                         String transformId, String modelVersion, String errorCode) {}

    public record PublishedModel(String operationId, String modelVersion, MetadataInstancesDto model) {}

    public record Discovery(String operationId, String taskId, String nodeId, MetadataInstancesDto model) {}

    public Result start(TaskDto task, String nodeId, Request request, UserDetail user) {
        if (request == null || StringUtils.isBlank(request.requestId()) || request.requestId().length() > 128
                || StringUtils.isBlank(request.expectedEditVersion())) {
            throw new RefreshRequestException(HttpStatus.BAD_REQUEST, "INVALID_REFRESH_REQUEST");
        }
        String key = task.getId().toHexString() + ":" + nodeId.length() + ":" + nodeId + request.requestId();
        String id = UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8)).toString();
        Operation existing = store.find(id);
        if (existing != null) {
            return replay(existing, request);
        }
        if (!request.expectedEditVersion().equals(task.getEditVersion())) {
            throw new RefreshRequestException(HttpStatus.CONFLICT, "TASK_VERSION_CHANGED");
        }
        TableNode node = checkedNode(task, nodeId);
        validateFileNode(node);

        Operation operation = new Operation();
        operation.setId(id);
        operation.setTaskId(task.getId());
        operation.setNodeId(nodeId);
        operation.setRequestId(request.requestId());
        operation.setEditVersion(request.expectedEditVersion());
        operation.setInputFingerprint(FileSchemaRefreshStore.inputFingerprint(node));
        operation.setState("PENDING");
        operation.setDeadline(Date.from(Instant.now().plusSeconds(90)));
        try {
            store.insert(operation);
        } catch (DuplicateKeyException duplicate) {
            return replay(store.find(id), request);
        }

        try {
            requestDiscovery(operation, task, node, user);
        } catch (RuntimeException rejected) {
            log.warn("File model discovery dispatch failed for operation {}", id, rejected);
            store.stop(operation, "FAILED", "DISCOVERY_FAILED");
        }
        return result(store.find(id));
    }

    public Result status(TaskDto task, String nodeId, String operationId) {
        return result(store.expire(findOperation(task, nodeId, operationId)));
    }

    public PublishedModel publishedModel(TaskDto task, String nodeId, String operationId) {
        Operation operation = store.expire(findOperation(task, nodeId, operationId));
        if (!"SUCCEEDED".equals(operation.getState()) || operation.getPublishedModel() == null) {
            throw new RefreshRequestException(HttpStatus.CONFLICT, "REFRESH_MODEL_UNAVAILABLE");
        }
        MetadataInstancesDto model = operation.getPublishedModel();
        MetadataInstancesDto.sortField(model.getFields());
        return new PublishedModel(operation.getId(), operation.getTransformId(), model);
    }

    private Operation findOperation(TaskDto task, String nodeId, String operationId) {
        Operation operation = store.find(operationId);
        if (operation == null || !task.getId().equals(operation.getTaskId()) || !nodeId.equals(operation.getNodeId())) {
            throw new RefreshRequestException(HttpStatus.NOT_FOUND, "FILE_REFRESH_NOT_FOUND");
        }
        return operation;
    }

    private Result replay(Operation operation, Request request) {
        if (!request.expectedEditVersion().equals(operation.getEditVersion())) {
            throw new RefreshRequestException(HttpStatus.CONFLICT, "REFRESH_REQUEST_REUSED");
        }
        return result(store.expire(operation));
    }

    private static Result result(Operation operation) {
        String url = UriComponentsBuilder.fromPath("/api/task").pathSegment(operation.getTaskId().toHexString(),
                "nodes", operation.getNodeId(), "file-schema-refresh", operation.getId()).build().encode().toUriString();
        String version = "SUCCEEDED".equals(operation.getState()) ? operation.getTransformId() : null;
        return new Result(operation.getRequestId(), operation.getId(), url, operation.getState(),
                operation.getTransformId(), version, operation.getErrorCode());
    }

    private static TableNode checkedNode(TaskDto task, String nodeId) {
        Node<?> node = task.getDag() == null ? null : task.getDag().getNode(nodeId);
        if (!(node instanceof TableNode table) || !TransformSchemaService.fileSource(table)
                || task.getDag().getSourceNodes().stream().noneMatch(source -> nodeId.equals(source.getId()))) {
            throw new RefreshRequestException(HttpStatus.BAD_REQUEST, "FILE_SOURCE_NODE_REQUIRED");
        }
        return table;
    }

    void requestDiscovery(Operation operation, TaskDto task, TableNode node, UserDetail user) {
        dispatch(operation.getId(), task, node, user, (payload, error) -> {
            try {
                discoveryExecutor.execute(() -> discovered(operation, user, payload, error));
            } catch (RejectedExecutionException rejected) {
                log.warn("File model discovery callback rejected for operation {}", operation.getId());
                store.stopDiscovery(operation, "FAILED", "DISCOVERY_FAILED");
            }
        });
    }

    static void validateFileNode(TableNode node) {
        if (node == null || StringUtils.isBlank(node.getId())) {
            throw new RefreshRequestException(HttpStatus.BAD_REQUEST, "FILE_SOURCE_NODE_REQUIRED");
        }
        if (StringUtils.isBlank(node.getTableName()) || StringUtils.isBlank(node.getConnectionId())) {
            throw new RefreshRequestException(HttpStatus.BAD_REQUEST, "FILE_MODEL_NOT_CONFIGURED");
        }
    }

    // EngineMessageExecutionService has no remote cancellation. Limit abandoned work on failure.
    private static final int MAX_IN_FLIGHT = 2;
    public static final int RELOAD_PHASE_TIMEOUT_MS = 30_000;

    static long discoveryBudget(int sources) {
        return (((long) sources + MAX_IN_FLIGHT - 1) / MAX_IN_FLIGHT) * RELOAD_PHASE_TIMEOUT_MS;
    }

    public static long reloadRequestTimeout(int sources) {
        // Two initial waits, then the preparation lease and a fresh transform lease. Leave a
        // separate margin for servlet scheduling, dispatch and the final Mongo transaction.
        return 3L * RELOAD_PHASE_TIMEOUT_MS + discoveryBudget(sources)
                + 2L * FileSchemaRefreshStore.ORDINARY_LEASE_MILLIS;
    }

    private record Pending(String id, TableNode node, CompletableFuture<Object> reply, long deadline) {}
    private record Completed(Pending pending, long receivedAt) {}

    long reloadClockMillis() {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime());
    }

    // Each slot gets its own time budget. A hung request must not hide a faster failure or
    // acquire extra time whenever another slot is reused.
    Map<String, MetadataInstancesDto> discoverReload(TaskDto task, Map<String, TableNode> nodes,
                                                     UserDetail user, long timeoutMillis) {
        nodes.values().forEach(FileSchemaRefreshService::validateFileNode);
        var remaining = nodes.values().iterator();
        var completed = new ArrayBlockingQueue<Completed>(MAX_IN_FLIGHT);
        Map<String, Pending> active = new LinkedHashMap<>();
        Map<String, MetadataInstancesDto> inputs = new HashMap<>();
        String nodeId = null;
        try {
            while (remaining.hasNext() || !active.isEmpty()) {
                checkReloadInterrupted();
                Completed ready = completed.poll();
                if (ready == null) {
                    long now = reloadClockMillis();
                    long wait = active.isEmpty() ? timeoutMillis : active.values().iterator().next().deadline() - now;
                    if (wait > 0 && remaining.hasNext() && active.size() < MAX_IN_FLIGHT) {
                        TableNode node = remaining.next();
                        nodeId = node.getId();
                        var pending = new Pending(UUID.randomUUID().toString(), node,
                                new CompletableFuture<>(), now + timeoutMillis);
                        active.put(pending.id(), pending);
                        pending.reply().whenComplete((value, error) ->
                                completed.add(new Completed(pending, reloadClockMillis())));
                        dispatch(pending.id(), task, node, user, (payload, error) -> {
                            if (error == null) {
                                pending.reply().complete(payload);
                            } else {
                                pending.reply().completeExceptionally(error);
                            }
                        });
                        continue;
                    }
                    ready = completed.poll(Math.max(0, wait), TimeUnit.MILLISECONDS);
                }
                if (ready == null || ready.receivedAt() > ready.pending().deadline()) {
                    throw new RefreshRequestException(HttpStatus.GATEWAY_TIMEOUT, "FILE_SCHEMA_LOAD_TIMEOUT");
                }
                Pending pending = active.remove(ready.pending().id());
                nodeId = pending.node().getId();
                inputs.put(nodeId, readReloadModel(task, pending));
            }
            return inputs;
        } catch (RefreshRequestException error) {
            throw error;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new RefreshRequestException(HttpStatus.SERVICE_UNAVAILABLE, "FILE_SCHEMA_LOAD_INTERRUPTED");
        } catch (JsonProcessingException | ExecutionException | RuntimeException failure) {
            log.warn("File model reload failed for task {} node {}: {}", task.getId(), nodeId, failureSummary(failure));
            throw new RefreshRequestException(HttpStatus.BAD_GATEWAY, "FILE_SCHEMA_LOAD_FAILED");
        } finally {
            active.values().forEach(pending -> pending.reply().cancel(false));
        }
    }

    // Messages may contain raw files or credentials. Bound both the cause chain and frame count.
    static String failureSummary(Throwable failure) {
        StringBuilder summary = new StringBuilder();
        for (int i = 0; failure != null && i < 3; i++, failure = failure.getCause()) {
            if (i > 0) {
                summary.append(" caused by ");
            }
            summary.append(failure.getClass().getName());
            Arrays.stream(failure.getStackTrace()).limit(3).forEach(frame ->
                    summary.append(" at ").append(frame.getClassName()).append('.')
                            .append(frame.getMethodName()).append(':').append(frame.getLineNumber()));
        }
        return summary.substring(0, Math.min(1024, summary.length()));
    }

    private static MetadataInstancesDto readReloadModel(TaskDto task, Pending ready)
            throws InterruptedException, ExecutionException, JsonProcessingException {
        Object payload = ready.reply().get();
        Discovery response = payload instanceof String json
                ? JsonUtil.parseJsonUseJacksonOrThrow(json, Discovery.class) : null;
        if (response == null || !ready.id().equals(response.operationId())
                || !task.getId().toHexString().equals(response.taskId())
                || !ready.node().getId().equals(response.nodeId())
                || response.model() == null || response.model().getFields() == null
                || response.model().getFields().isEmpty()) {
            log.warn("Invalid file model response for task {} node {} operation {}",
                    task.getId(), ready.node().getId(), ready.id());
            throw new RefreshRequestException(HttpStatus.BAD_GATEWAY, "FILE_SCHEMA_LOAD_FAILED");
        }
        bindModel(response.model(), task, ready.node());
        return response.model();
    }

    static void checkReloadInterrupted() {
        if (Thread.currentThread().isInterrupted()) {
            throw new RefreshRequestException(HttpStatus.SERVICE_UNAVAILABLE, "FILE_SCHEMA_LOAD_INTERRUPTED");
        }
    }

    static long remainingReloadTime(long deadline) {
        checkReloadInterrupted();
        long remaining = deadline - System.currentTimeMillis();
        if (remaining <= 0) {
            throw new RefreshRequestException(HttpStatus.GATEWAY_TIMEOUT, "FILE_SCHEMA_LOAD_TIMEOUT");
        }
        return remaining;
    }

    private static void bindModel(MetadataInstancesDto model, TaskDto task, TableNode node) {
        SourceDto source = new SourceDto();
        source.set_id(node.getConnectionId());
        model.setSource(source);
        model.setNodeId(node.getId());
        model.setTaskId(task.getId().toHexString());
    }

    private void dispatch(String requestId, TaskDto task, TableNode node, UserDetail user,
                          BiConsumer<Object, Throwable> callback) {
        Map<String, Object> config = node.getNodeConfig() == null ? new HashMap<>() : new HashMap<>(node.getNodeConfig());
        config.put("file", "file");
        config.put("nodeId", node.getId());
        config.put("modelName", node.getTableName());
        ServiceCaller request = ServiceCaller.create(requestId).className("DiscoverSchemaService")
                .method("discoverFileModel").args(new Object[]{requestId, task.getId().toHexString(),
                        node.getId(), node.getConnectionId(), node.getTableName(), config});
        request.setReturnClass(String.class.getName());
        if (product.isCloud()) {
            request.subscribeIds("userId_" + user.getUserId());
            WorkerExpireDto worker = workers.getShareWorker(user);
            if (worker != null) {
                request.orSubscribeIdSets(Set.of("userId_" + worker.getShareTmUserId()));
            }
        } else {
            routeDiscovery(request, task, user);
        }
        EngineMessageExecutionService execution = InstanceFactory.instance(EngineMessageExecutionService.class, true);
        if (execution == null) {
            throw new IllegalStateException("Engine execution service is unavailable");
        }
        try {
            execution.call(request, callback);
        } catch (Exception error) {
            throw new IllegalStateException("File model discovery dispatch failed", error);
        }
    }

    private void routeDiscovery(ServiceCaller request, TaskDto task, UserDetail user) {
        String agentId = task.getAgentId();
        if (AccessNodeTypeEnum.isManually(task.getAccessNodeType())) {
            var candidates = agentGroups.getProcessNodeListWithGroup(task, user);
            if (candidates == null || candidates.isEmpty()) {
                throw new IllegalStateException("No configured engine for file model discovery");
            }
            if (StringUtils.isBlank(agentId) || !candidates.contains(agentId)) {
                candidates.forEach(id -> request.orSubscribeIdSets(Set.of("processId_" + id)));
                return;
            }
        }
        if (StringUtils.isNotBlank(agentId)) {
            request.subscribeIds("processId_" + agentId);
        }
    }

    void discovered(Operation operation, UserDetail user, Object payload, Throwable error) {
        Operation current = store.expire(store.find(operation.getId()));
        if (current == null || !"PENDING".equals(current.getState())) {
            return;
        }
        if (error != null || !(payload instanceof String json)) {
            store.stopDiscovery(current, "FAILED", "DISCOVERY_FAILED");
            return;
        }
        Discovery response;
        try {
            response = JsonUtil.parseJsonUseJacksonOrThrow(json, Discovery.class);
        } catch (JsonProcessingException | RuntimeException failure) {
            log.warn("Invalid file model discovery response for operation {}", current.getId());
            store.stopDiscovery(current, "FAILED", "DISCOVERY_FAILED");
            return;
        }
        if (response == null || !Objects.equals(response.operationId(), current.getId())
                || !Objects.equals(response.taskId(), current.getTaskId().toHexString())
                || !Objects.equals(response.nodeId(), current.getNodeId())) {
            store.stopDiscovery(current, "FAILED", "DISCOVERY_RESULT_MISMATCH");
            return;
        }
        MetadataInstancesDto model = response.model();
        if (model == null || model.getFields() == null || model.getFields().isEmpty()) {
            store.stopDiscovery(current, "FAILED", "EMPTY_MODEL");
            return;
        }
        try {
            TaskDto task = tasks.checkExistById(current.getTaskId(), user);
            if (!Objects.equals(task.getEditVersion(), current.getEditVersion())) {
                store.stopDiscovery(current, "SUPERSEDED", "TASK_VERSION_CHANGED");
                return;
            }
            TableNode node = checkedNode(task, current.getNodeId());
            if (!Objects.equals(FileSchemaRefreshStore.inputFingerprint(node), current.getInputFingerprint())) {
                store.stopDiscovery(current, "SUPERSEDED", "TASK_VERSION_CHANGED");
                return;
            }
            bindModel(model, task, node);
            current.setModel(model);
            if (!transforms.transformRefreshedFileModel(task, current, user)) {
                if (FileSchemaRefreshStore.isExpired(current)) {
                    store.stopDiscovery(current, "FAILED", "REFRESH_TIMEOUT");
                } else {
                    transforms.retryFileTransform(() -> discovered(operation, user, payload, null),
                            () -> store.stopDiscovery(current, "FAILED", "TRANSFORM_FAILED"));
                }
            }
        } catch (RuntimeException failure) {
            log.warn("File model transformation failed for operation {}", current.getId(), failure);
            store.stop(current, "FAILED", "TRANSFORM_FAILED");
        }
    }
}
