package com.tapdata.tm.task.service;

import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.config.component.ProductComponent;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.task.service.FileSchemaRefreshService.Discovery;
import com.tapdata.tm.task.service.FileSchemaRefreshService.RefreshRequestException;
import com.tapdata.tm.task.service.FileSchemaRefreshService.Request;
import com.tapdata.tm.task.service.FileSchemaRefreshStore.Operation;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.modules.api.net.service.EngineMessageExecutionService;
import io.tapdata.pdk.apis.entity.message.ServiceCaller;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.http.HttpStatus;

import java.util.Collections;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class FileSchemaRefreshServiceTest {
    private final FileSchemaRefreshStore store = mock(FileSchemaRefreshStore.class);
    private final TransformSchemaService transforms = mock(TransformSchemaService.class);
    private final TaskService tasks = mock(TaskService.class);
    private final FileSchemaRefreshService service = new FileSchemaRefreshService(
            store, transforms, tasks, null, null, null, Runnable::run);
    private final UserDetail user = mock(UserDetail.class);
    private final TaskDto task = new TaskDto();
    private final Operation operation = new Operation();

    @BeforeEach
    void prepare() {
        task.setId(new ObjectId());
        task.setEditVersion("version-1");
        operation.setId(UUID.randomUUID().toString());
        operation.setTaskId(task.getId());
        operation.setNodeId("node-a");
        operation.setRequestId("request-a");
        operation.setState("PENDING");
        when(store.find(operation.getId())).thenReturn(operation);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void routesDiscoveryToTheTaskEnginesAndProcessesTheReplyOffTheCallback(boolean alreadyAssigned) {
        ProductComponent product = mock(ProductComponent.class);
        AgentGroupService groups = mock(AgentGroupService.class);
        EngineMessageExecutionService execution = mock(EngineMessageExecutionService.class);
        var queued = new ArrayDeque<Runnable>();
        var routed = new FileSchemaRefreshService(store, transforms, tasks, product, null, groups, queued::add);
        var node = new TableNode();
        node.setId(operation.getNodeId());
        node.setTableName("same_model");
        task.setAccessNodeType(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name());
        task.setAgentId(alreadyAssigned ? "engine-a" : null);
        when(groups.getProcessNodeListWithGroup(task, user)).thenReturn(List.of("engine-a", "engine-b"));
        when(store.expire(operation)).thenReturn(operation);
        doAnswer(call -> {
            ServiceCaller request = call.getArgument(0);
            if (alreadyAssigned) {
                assertThat(request.getSubscribeIds()).containsExactly("processId_engine-a");
            } else {
                assertThat(request.getOrSubscribeIds()).containsExactly(
                        Set.of("processId_engine-a"), Set.of("processId_engine-b"));
            }
            BiConsumer<Object, Throwable> callback = call.getArgument(1);
            callback.accept("{", null);
            return null;
        }).when(execution).call(any(), any());

        try (var instances = mockStatic(InstanceFactory.class)) {
            instances.when(() -> InstanceFactory.instance(EngineMessageExecutionService.class, true)).thenReturn(execution);
            routed.requestDiscovery(operation, task, node, user);
        }

        verifyNoInteractions(store);
        assertThat(queued).hasSize(1);
        queued.remove().run();
        verify(store).stopDiscovery(operation, "FAILED", "DISCOVERY_FAILED");
    }

    @Test
    void missingSourceNodeReturnsBadRequestBeforeStartingRefresh() {
        assertThatThrownBy(() -> service.start(task, "node-a", new Request("new-request", "version-1"), user))
                .isInstanceOfSatisfying(RefreshRequestException.class, error -> {
                    assertThat(error.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                    assertThat(error.getReason()).isEqualTo("FILE_SOURCE_NODE_REQUIRED");
                });
        verifyNoInteractions(transforms, tasks);
    }

    @Test
    void staleVersionReturnsConflictBeforeDiscovery() {
        assertThatThrownBy(() -> service.start(task, "node-a", new Request("new-request", "version-0"), user))
                .isInstanceOfSatisfying(RefreshRequestException.class, error -> {
                    assertThat(error.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
                    assertThat(error.getReason()).isEqualTo("TASK_VERSION_CHANGED");
                });
        verifyNoInteractions(transforms, tasks);
    }

    @Test
    void replayReturnsOriginalStateEvenAfterTaskChanges() {
        operation.setEditVersion("version-0");
        operation.setState("SUCCEEDED");
        operation.setTransformId("1796952000450");
        when(store.find(anyString())).thenReturn(operation);
        when(store.expire(operation)).thenReturn(operation);

        assertThat(service.start(task, "node-a", new Request("request-a", "version-0"), user))
                .satisfies(result -> {
                    assertThat(result.operationId()).isEqualTo(operation.getId());
                    assertThat(result.status()).isEqualTo("SUCCEEDED");
                    assertThat(result.modelVersion()).isEqualTo(operation.getTransformId());
                    assertThat(result.statusUrl()).isEqualTo("/api/task/" + task.getId().toHexString()
                            + "/nodes/node-a/file-schema-refresh/" + operation.getId());
                });
        assertThatThrownBy(() -> service.start(task, "node-a", new Request("request-a", "version-1"), user))
                .isInstanceOfSatisfying(RefreshRequestException.class,
                        error -> assertThat(error.getReason()).isEqualTo("REFRESH_REQUEST_REUSED"));
        verifyNoInteractions(transforms, tasks);
    }

    @Test
    void invalidDiscoveryJsonFailsWithoutStartingTransform() {
        when(store.expire(operation)).thenReturn(operation);

        service.discovered(operation, user, "{", null);

        verify(store).stopDiscovery(operation, "FAILED", "DISCOVERY_FAILED");
        verifyNoInteractions(transforms, tasks);
    }

    @Test
    void mismatchedDiscoveryNeverReachesTransform() {
        when(store.expire(operation)).thenReturn(operation);
        String result = JsonUtil.toJsonUseJackson(new Discovery(operation.getId(), new ObjectId().toHexString(),
                operation.getNodeId(), null));
        service.discovered(operation, user, result, null);
        verify(store).stopDiscovery(operation, "FAILED", "DISCOVERY_RESULT_MISMATCH");
        verifyNoInteractions(transforms, tasks);
    }

    @Test
    void emptyDiscoveryNeverReachesTransform() {
        when(store.expire(operation)).thenReturn(operation);
        String result = JsonUtil.toJsonUseJackson(new Discovery(operation.getId(), task.getId().toHexString(),
                operation.getNodeId(), new MetadataInstancesDto()));
        service.discovered(operation, user, result, null);
        verify(store).stopDiscovery(operation, "FAILED", "EMPTY_MODEL");
        verifyNoInteractions(transforms, tasks);
    }

    @Test
    void exactReadReturnsPublishedModelForThisTaskAndNode() {
        when(store.expire(operation)).thenReturn(operation);
        operation.setState("SUCCEEDED");
        operation.setTransformId("1796952000450");
        MetadataInstancesDto published = new MetadataInstancesDto();
        published.setFields(Collections.emptyList());
        operation.setPublishedModel(published);

        assertThat(service.publishedModel(task, "node-a", operation.getId())).satisfies(result -> {
            assertThat(result.operationId()).isEqualTo(operation.getId());
            assertThat(result.modelVersion()).isEqualTo(operation.getTransformId());
            assertThat(result.model()).isSameAs(published);
        });
        assertThatThrownBy(() -> service.publishedModel(task, "node-b", operation.getId()))
                .isInstanceOfSatisfying(RefreshRequestException.class,
                        error -> assertThat(error.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND));
    }

    @Test
    void readingSnapshotChecksExpiryBeforeReportingUnavailable() {
        operation.setState("RUNNING");
        when(store.expire(operation)).thenAnswer(invocation -> {
            operation.setState("FAILED");
            operation.setErrorCode("REFRESH_TIMEOUT");
            return operation;
        });

        assertThatThrownBy(() -> service.publishedModel(task, "node-a", operation.getId()))
                .isInstanceOfSatisfying(RefreshRequestException.class,
                        error -> assertThat(error.getReason()).isEqualTo("REFRESH_MODEL_UNAVAILABLE"));
        verify(store).expire(operation);
    }

    @Test
    void discoveryCallbackWithClearedConfigurationSupersedesOperation() {
        when(store.expire(operation)).thenReturn(operation);
        when(tasks.checkExistById(task.getId(), user)).thenReturn(task);
        operation.setEditVersion("version-0");
        MetadataInstancesDto model = new MetadataInstancesDto();
        model.setFields(Collections.singletonList(new Field()));
        String result = JsonUtil.toJsonUseJackson(new Discovery(operation.getId(), task.getId().toHexString(),
                "node-a", model));

        service.discovered(operation, user, result, null);

        verify(store).stopDiscovery(operation, "SUPERSEDED", "TASK_VERSION_CHANGED");
        verifyNoInteractions(transforms);
    }

    @ParameterizedTest
    @ValueSource(strings = {"csv", "excel"})
    void reloadUsesNodeConfigAndRejectsRepliesForAnotherSource(String type) {
        ProductComponent product = mock(ProductComponent.class);
        EngineMessageExecutionService execution = mock(EngineMessageExecutionService.class);
        var routed = new FileSchemaRefreshService(store, transforms, tasks, product, null, null, Runnable::run);
        TableNode node = new TableNode();
        node.setId("source");
        node.setDatabaseType(type);
        node.setTableName("file");
        node.setConnectionId(new ObjectId().toHexString());
        node.setNodeConfig(Map.of("header", "name,id,extra"));
        task.setAgentId("engine-a");
        var model = new MetadataInstancesDto();
        Field field = new Field();
        field.setFieldName("extra");
        model.setFields(List.of(field));
        var replies = new ArrayDeque<>(List.of("source", "other"));
        doAnswer(call -> {
            ServiceCaller request = call.getArgument(0);
            Object[] args = request.getArgs();
            assertThat(((Map<?, ?>) args[5]).get("header")).isEqualTo("name,id,extra");
            BiConsumer<Object, Throwable> callback = call.getArgument(1);
            callback.accept(JsonUtil.toJsonUseJackson(new Discovery((String) args[0],
                    task.getId().toHexString(), replies.remove(), model)), null);
            return null;
        }).when(execution).call(any(), any());
        try (var instances = mockStatic(InstanceFactory.class)) {
            instances.when(() -> InstanceFactory.instance(EngineMessageExecutionService.class, true)).thenReturn(execution);
            var sources = Map.of(node.getId(), node);
            var input = routed.discoverReload(task, sources, user, Long.MAX_VALUE).get("source");
            assertThat(input.getFields().get(0).getFieldName()).isEqualTo("extra");
            assertThat(input.getNodeId()).isEqualTo(node.getId());
            assertThat(input.getTaskId()).isEqualTo(task.getId().toHexString());
            assertThatThrownBy(() -> routed.discoverReload(task, sources, user, Long.MAX_VALUE))
                    .isInstanceOf(RefreshRequestException.class).hasMessageContaining("FILE_SCHEMA_LOAD_FAILED");
            assertThatThrownBy(() -> routed.discoverReload(task, sources, user, 0))
                    .isInstanceOf(RefreshRequestException.class).hasMessageContaining("FILE_SCHEMA_LOAD_TIMEOUT");
        }
        verifyNoInteractions(store, transforms);
    }

    @Test
    void missingFileNodeIdRejectsEntireBatchBeforeDispatch() {
        var execution = mock(EngineMessageExecutionService.class);
        var routed = new FileSchemaRefreshService(store, transforms, tasks, mock(ProductComponent.class), null, null, Runnable::run);
        TableNode valid = new TableNode();
        valid.setId("source");
        var sources = new java.util.LinkedHashMap<String, TableNode>();
        sources.put("source", valid);
        TableNode missing = new TableNode();
        missing.setId(null);
        sources.put(null, missing);
        doAnswer(call -> { throw new AssertionError("Unexpected dispatch"); }).when(execution).call(any(), any());
        try (var instances = mockStatic(InstanceFactory.class)) {
            instances.when(() -> InstanceFactory.instance(EngineMessageExecutionService.class, true)).thenReturn(execution);
            assertThatThrownBy(() -> routed.discoverReload(task, sources, user, Long.MAX_VALUE))
                    .isInstanceOfSatisfying(RefreshRequestException.class, error -> {
                        assertThat(error.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                        assertThat(error.getReason()).isEqualTo("FILE_SOURCE_NODE_REQUIRED");
                    });
            verifyNoInteractions(execution);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing-engine", "dispatch", "parse"})
    void reloadMapsEngineFailuresToBadGateway(String failure) {
        var execution = mock(EngineMessageExecutionService.class);
        var routed = new FileSchemaRefreshService(store, transforms, tasks, mock(ProductComponent.class), null, null, Runnable::run);
        TableNode source = new TableNode();
        source.setId("source");
        task.setAgentId("engine-a");
        doAnswer(call -> {
            if ("dispatch".equals(failure)) {
                throw new IllegalStateException("unavailable");
            }
            BiConsumer<Object, Throwable> callback = call.getArgument(1);
            callback.accept("invalid", null);
            return null;
        }).when(execution).call(any(), any());
        try (var instances = mockStatic(InstanceFactory.class); var json = mockStatic(JsonUtil.class)) {
            if (!"missing-engine".equals(failure)) {
                instances.when(() -> InstanceFactory.instance(EngineMessageExecutionService.class, true)).thenReturn(execution);
            }
            json.when(() -> JsonUtil.parseJsonUseJacksonOrThrow("invalid", Discovery.class))
                    .thenThrow(new IllegalArgumentException("invalid model"));
            assertThatThrownBy(() -> routed.discoverReload(task, Map.of("source", source), user, Long.MAX_VALUE))
                    .isInstanceOfSatisfying(RefreshRequestException.class, error -> {
                        assertThat(error.getStatusCode()).isEqualTo(HttpStatus.BAD_GATEWAY);
                        assertThat(error.getReason()).isEqualTo("FILE_SCHEMA_LOAD_FAILED");
                    });
            if ("parse".equals(failure)) {
                json.verify(() -> JsonUtil.parseJsonUseJacksonOrThrow("invalid", Discovery.class));
            }
        }
    }

    @Test
    void discoveryRetriesAfterAnotherTransformReleasesTheTask() {
        TableNode source = new TableNode();
        source.setId(operation.getNodeId());
        source.setDatabaseType("csv");
        source.setTableName("same_model");
        source.setConnectionId(new ObjectId().toHexString());
        DAG dag = mock(DAG.class);
        doReturn(source).when(dag).getNode(source.getId());
        when(dag.getSourceNodes()).thenReturn(List.of(source));
        task.setDag(dag);
        operation.setEditVersion(task.getEditVersion());
        operation.setInputFingerprint(FileSchemaRefreshStore.inputFingerprint(source));
        when(store.expire(operation)).thenReturn(operation);
        when(tasks.checkExistById(task.getId(), user)).thenReturn(task);
        when(transforms.transformRefreshedFileModel(task, operation, user)).thenReturn(false, true);
        MetadataInstancesDto model = new MetadataInstancesDto();
        model.setFields(List.of(new Field()));
        String result = JsonUtil.toJsonUseJackson(new Discovery(operation.getId(), task.getId().toHexString(),
                source.getId(), model));

        service.discovered(operation, user, result, null);
        ArgumentCaptor<Runnable> retry = ArgumentCaptor.forClass(Runnable.class);
        verify(transforms).retryFileTransform(retry.capture(), any());
        retry.getValue().run();

        verify(transforms, times(2)).transformRefreshedFileModel(task, operation, user);
        verify(store, never()).stopDiscovery(any(), any(), any());
    }
}
