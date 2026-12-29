package com.tapdata.tm.task.service;

import com.tapdata.tm.base.handler.ExceptionHandler;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.config.ScheduleConfig;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.task.controller.TaskController;
import com.tapdata.tm.commons.schema.TransformerWsMessageDto;
import com.tapdata.tm.commons.schema.TransformerWsMessageResult;
import com.tapdata.tm.commons.task.dto.Message;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.transform.service.MetadataTransformerService;
import com.tapdata.tm.commons.util.MetaDataBuilderUtils;
import com.tapdata.tm.metadatainstance.repository.MetadataInstancesRepository;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesServiceImpl;
import com.tapdata.tm.config.security.UserDetail;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.metadatainstance.entity.MetadataInstancesEntity;
import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.service.FileSchemaRefreshStore.Operation;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;
import static org.springframework.data.mongodb.core.query.Criteria.where;
import static org.springframework.data.mongodb.core.query.Query.query;
import static org.springframework.data.mongodb.core.query.Update.update;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Tag("tm-l1")
@RequiresMongo
@Timeout(30)
class FileSchemaRefreshStoreIT {
    private MongoClient client;
    private MongoTemplate mongo;
    private FileSchemaRefreshStore store;

    @BeforeEach
    void setUp() {
        String mongoUri = MongoTestGate.requireMongoUri();
        String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "file_model_refresh");
        client = MongoClients.create(mongoUri);
        mongo = new MongoTemplate(client, dbName);
        clearTestCollections();
        store = new FileSchemaRefreshStore(mongo);
    }

    @AfterEach
    void tearDown() {
        clearTestCollections();
        client.close();
    }

    private void clearTestCollections() {
        // 仅清理本用例写入的 3 个集合文档，避免在共享租约库下 drop 整库误删其它 IT 的 startup patches 集合与索引
        mongo.getCollection("FileSchemaRefreshOperation").deleteMany(new Document());
        mongo.getCollection(mongo.getCollectionName(TaskEntity.class)).deleteMany(new Document());
        mongo.getCollection(mongo.getCollectionName(MetadataInstancesEntity.class)).deleteMany(new Document());
    }

    @ParameterizedTest
    @CsvSource({
            "success, 200, ok, new",
            "engine-error, 502, FILE_SCHEMA_LOAD_FAILED, old",
            "edit, 409, FILE_SCHEMA_RELOAD_CONFLICT, old",
            "delete, 409, FILE_SCHEMA_RELOAD_CONFLICT, old",
            "timeout, 504, FILE_SCHEMA_LOAD_TIMEOUT, old",
            "ddl, 409, FILE_SCHEMA_RELOAD_CONFLICT, ddl",
            "rollback, 502, FILE_SCHEMA_LOAD_FAILED, old"
    })
    void jsReloadWaitsForTheMatchingPublicationOnAnotherInstance(String scenario, int expected, String code,
                                                                String fieldsAfter) throws Exception {
        var task = task();
        var dag = mock(DAG.class);
        var source = node("A.xlsx");
        source.setDatabaseType("excel");
        when(dag.getSourceNodes()).thenReturn(List.of(source));
        task.setDag(dag);
        task.setSyncType("sync");
        var user = mock(UserDetail.class);
        var sent = new CompletableFuture<String>();
        var request = mock(TransformSchemaService.class);
        when(request.checkTaskContainJs(task)).thenReturn(true);
        doAnswer(call -> {
            sent.complete(call.<TransformerWsMessageDto>getArgument(0).getOptions().getUuid());
            return null;
        }).when(request).sendTransformer(any(), eq(user));
        var controller = reloadController(task, user, request);
        var pool = new ScheduleConfig().fileSchemaReloadExecutor();
        pool.initialize();
        controller.setFileSchemaReloadExecutor(pool);
        try (var permissions = mockStatic(DataPermissionHelper.class)) {
            permissions.when(() -> DataPermissionHelper.checkOfQuery(eq(user), any(), any(), any(), any(), any(), any()))
                    .thenAnswer(invocation -> ((java.util.function.Supplier<?>) invocation.getArgument(5)).get());
            var mvc = MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new ExceptionHandler()).build();
            var response = mvc.perform(put("/api/task/" + task.getId().toHexString() + "/re-schemas")).andReturn();
            String id = sent.get(5, TimeUnit.SECONDS);
            assertThatThrownBy(() -> response.getAsyncResult(100)).isInstanceOf(IllegalStateException.class);
            var result = new TransformerWsMessageResult();
            var callback = reloadCallback(task, user, id, scenario, result);
            if ("rollback".equals(scenario)) {
                assertThatThrownBy(() -> callback.transformerResult(user, result, false))
                        .isInstanceOf(IllegalStateException.class);
            } else if (!"timeout".equals(scenario)) {
                callback.transformerResult(user, result, false);
            }
            response.getAsyncResult(5_000);
            mvc.perform(asyncDispatch(response)).andExpect(status().is(expected)).andExpect(jsonPath("$.code").value(code));
            if ("success".equals(scenario)) {
                assertThat(store.reloadResult(task, id, true)).isEqualTo(FileSchemaRefreshStore.ReloadResult.PUBLISHED);
            }
            // A missing engine response may arrive after the caller has already observed a timeout.
            if ("timeout".equals(scenario)) {
                callback.transformerResult(user, result, false);
                task.setTransformUuid(id);
                assertThat(store.beginOrdinaryTransform(task, id + "1", Set.of("source"))).isTrue();
            }
            assertThat(fields(task.getId())).isEqualTo(fieldsAfter);
        } finally {
            pool.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({"timeout, 504, FILE_SCHEMA_LOAD_TIMEOUT", "edit, 409, FILE_SCHEMA_RELOAD_CONFLICT"})
    void localReloadReportsThePublicationOutcome(String scenario, int expected, String code) throws Exception {
        var task = task();
        var dag = mock(DAG.class);
        var source = node("input.csv");
        source.setDatabaseType("csv");
        when(dag.getSourceNodes()).thenReturn(List.of(source));
        task.setDag(dag);
        task.setSyncType("sync");
        var user = mock(UserDetail.class);
        var request = mock(TransformSchemaService.class);
        var tasks = mock(TaskService.class);
        when(tasks.checkExistById(task.getId(), "transformUuid", "dag")).thenReturn(task);
        ReflectionTestUtils.setField(request, "taskService", tasks);
        // Change ownership or expire the renewed lease while the local DAG transform is executing.
        when(dag.transformSchema(isNull(), any(), any(DAG.Options.class))).thenAnswer(call -> {
            var change = "timeout".equals(scenario) ? update("fileModelOrdinaryDeadline", new Date(0))
                    : update("editVersion", "new-edit");
            mongo.updateFirst(query(where("_id").is(task.getId())), change, TaskEntity.class);
            return Map.of();
        });
        var controller = reloadController(task, user, request);
        var pool = new ScheduleConfig().fileSchemaReloadExecutor();
        pool.initialize();
        controller.setFileSchemaReloadExecutor(pool);
        try (var permissions = mockStatic(DataPermissionHelper.class)) {
            permissions.when(() -> DataPermissionHelper.checkOfQuery(eq(user), any(), any(), any(), any(), any(), any()))
                    .thenAnswer(invocation -> ((java.util.function.Supplier<?>) invocation.getArgument(5)).get());
            var mvc = MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new ExceptionHandler()).build();
            var response = mvc.perform(put("/api/task/" + task.getId().toHexString() + "/re-schemas")).andReturn();
            response.getAsyncResult(5_000);
            mvc.perform(asyncDispatch(response)).andExpect(status().is(expected)).andExpect(jsonPath("$.code").value(code));
            assertThat(fields(task.getId())).isEqualTo("old");
            verify(request, never()).sendTransformer(any(), any());
            if ("timeout".equals(scenario)) {
                assertThat(taskRow(task).getString("fileModelReloadResult")).isEqualTo("TIMED_OUT");
            }
        } finally {
            pool.shutdown();
        }
    }

    private TaskController reloadController(TaskDto task, UserDetail user, TransformSchemaService request) {
        var discovery = mock(FileSchemaRefreshService.class);
        ReflectionTestUtils.setField(request, "fileSchemaRefreshStore", store);
        ReflectionTestUtils.setField(request, "fileSchemaRefreshService", discovery);
        ReflectionTestUtils.setField(request, "dataSourceService", mock(DataSourceService.class));
        ReflectionTestUtils.setField(request, "metadataInstancesService", mock(MetadataInstancesService.class));
        ReflectionTestUtils.setField(request, "metadataTransformerService", mock(MetadataTransformerService.class));
        when(discovery.discoverReload(eq(task), anyMap(), eq(user), anyLong())).thenReturn(Map.of("source", model("new")));
        doCallRealMethod().when(request).transformReloadedFileSchema(task, user, Set.of("source"), Long.MAX_VALUE);

        var controller = new TaskController() {
            @Override
            public UserDetail getLoginUser() {
                return user;
            }
        };
        var endpoint = mock(TaskService.class);
        controller.setTaskService(endpoint);
        when(endpoint.findById(eq(task.getId()), any(com.tapdata.tm.base.dto.Field.class))).thenReturn(task);
        // Connection loading is covered separately. Enter the real refresh after it is ready.
        doAnswer(call -> {
            request.transformReloadedFileSchema(task, user, Set.of("source"), Long.MAX_VALUE);
            return null;
        }).when(endpoint).refreshSchemas(task, null, null, user);
        return controller;
    }

    private TransformSchemaService reloadCallback(TaskDto task, UserDetail user, String id, String scenario,
                                                  TransformerWsMessageResult result) {
        var callback = mock(TransformSchemaService.class);
        var otherStore = new FileSchemaRefreshStore(mongo);
        var tasks = mock(TaskService.class);
        when(tasks.checkExistById(task.getId(), "transformUuid", "dag")).thenReturn(task);
        ReflectionTestUtils.setField(callback, "taskService", tasks);
        ReflectionTestUtils.setField(callback, "fileSchemaRefreshStore", otherStore);
        ReflectionTestUtils.setField(callback, "ldpService", mock(LdpService.class));
        var metadata = mock(MetadataInstancesService.class);
        ReflectionTestUtils.setField(callback, "metadataInstancesService", metadata);
        doAnswer(call -> {
            setFields(task.getId(), "new");
            if (!"rollback".equals(scenario)) {
                mongo.insert(new Document("taskId", task.getId().toHexString()).append("nodeId", "source")
                        .append("qualified_name", "source").append("transformUuid", id)
                        .append("fields", List.of(new Document("fieldName", "new"))),
                        mongo.getCollectionName(MetadataInstancesEntity.class));
            }
            return 1;
        }).when(metadata).bulkSave(any(), any(), eq(user), eq(false), eq(task.getId().toHexString()), eq(id));
        result.setTaskId(task.getId().toHexString());
        result.setTransformUuid(id);
        doCallRealMethod().when(callback).transformerResult(user, result, false);
        var byId = query(where("_id").is(task.getId()));
        switch (scenario) {
            case "delete" -> mongo.updateFirst(byId, update("is_deleted", true), TaskEntity.class);
            case "engine-error" -> result.setTransformSchema(Map.of("source",
                    List.of(new Message("error", "failed", null, null))));
            case "edit" -> mongo.updateFirst(byId, update("editVersion", "new-edit"), TaskEntity.class);
            case "ddl" -> otherStore.publishRuntimeDdl(task.getId(), () -> setFields(task.getId(), "ddl"));
            case "timeout" -> mongo.updateFirst(byId, update("fileModelOrdinaryDeadline", new Date(0)), TaskEntity.class);
        }
        return callback;
    }

    @Test
    void queuedAutosaveCannotRedispatchAfterStartupRecoveryPublishes() {
        TaskDto task = task();
        DAG dag = mock(DAG.class);
        TableNode source = node("A.xlsx");
        source.setDatabaseType("excel");
        when(dag.getSourceNodes()).thenReturn(List.of(source));
        task.setDag(dag);
        TaskService tasks = mock(TaskService.class);
        when(tasks.checkExistById(task.getId())).thenReturn(task);
        TransformSchemaService transforms = mock(TransformSchemaService.class);
        ReflectionTestUtils.setField(transforms, "taskService", tasks);
        ReflectionTestUtils.setField(transforms, "fileSchemaRefreshStore", store);
        UserDetail user = mock(UserDetail.class);
        when(transforms.getTransformParam(task, user)).thenThrow(new AssertionError("Recovered edit dispatched twice"));
        doCallRealMethod().when(transforms).transformSavedFileTask(task.getId(), task.getEditVersion(), user);

        assertThat(store.beginPendingTransform(task, "1001")).isTrue();
        task.setTransformUuid("1001");
        task.setTransformed(false);
        transforms.transformSavedFileTask(task.getId(), task.getEditVersion(), user);
        ArgumentCaptor<Runnable> retry = ArgumentCaptor.forClass(Runnable.class);
        verify(transforms).retryFileTransform(retry.capture(), any());
        publishReady(task, "1001");
        // The retry read the pending snapshot just before the recovery transaction committed.
        retry.getValue().run();
        task.setTransformed(true);
        transforms.transformSavedFileTask(task.getId(), task.getEditVersion(), user);
        verify(transforms, never()).getTransformParam(task, user);
        TaskEntity saved = mongo.findById(task.getId(), TaskEntity.class);
        assertThat(saved.getTransformed()).isTrue();
        assertThat(saved.getTransformUuid()).isEqualTo("1001");
    }

    @Test
    void runtimeDdlSupersedesAnOlderTitleRefreshOnlyOnCommit() {
        TaskDto task = task();
        Operation refresh = pending(task, node("A.xlsx"));
        assertThat(store.begin(refresh, "1001", model("stale"))).isTrue();
        refresh.setTransformId("1001");
        assertThatThrownBy(() -> store.publishRuntimeDdl(task.getId(), () -> {
            setFields(task.getId(), "partial");
            throw new IllegalStateException("history failed");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(fields(task.getId())).isEqualTo("old");
        assertThat(store.find(refresh.getId()).getState()).isEqualTo("RUNNING");

        store.publishRuntimeDdl(task.getId(), () -> setFields(task.getId(), "ddl"));
        assertThat(store.find(refresh.getId()).getState()).isEqualTo("SUPERSEDED");
        assertThat(store.publish(refresh, () -> {
            setFields(task.getId(), "stale");
            return model("stale");
        })).isFalse();
        assertThat(fields(task.getId())).isEqualTo("ddl");
    }

    @Test
    void runtimeDdlPreventsLateOrdinaryPublication() {
        TaskDto task = task();
        assertThat(store.beginOrdinaryTransform(task, "1001")).isTrue();
        store.publishRuntimeDdl(task.getId(), () -> setFields(task.getId(), "ddl"));
        assertThat(store.publishOrdinary(task.getId(), "1001", () -> setFields(task.getId(), "stale"))).isFalse();
        assertThat(fields(task.getId())).isEqualTo("ddl");
    }

    @Test
    void expiredOrdinaryClaimCannotOverwriteItsSuccessor() {
        TaskDto task = task();
        assertThat(store.beginOrdinaryTransform(task, "1001")).isTrue();
        mongo.updateFirst(query(where("_id").is(task.getId())), update("fileModelOrdinaryDeadline", new Date(0)),
                TaskEntity.class);
        assertThat(store.begin(pending(task, node("A.xlsx")), "1002", model("new"))).isTrue();
        assertThat(store.publishOrdinary(task.getId(), "1001", () -> setFields(task.getId(), "late"))).isFalse();
        assertThat(fields(task.getId())).isEqualTo("old");
    }

    @Test
    void slowAutosaveCanFinishIfNoNewerTransformHasClaimedTheTask() {
        TaskDto task = task();
        assertThat(store.beginOrdinaryTransform(task, "1001")).isTrue();
        mongo.updateFirst(query(where("_id").is(task.getId())),
                update("fileModelOrdinaryDeadline", Date.from(Instant.now().minusSeconds(5))), TaskEntity.class);
        publishReady(task, "1001");
    }

    @Test
    void renewalStartsFreshTransformWindowAndPublicationFinishesOnlyOnce() {
        TaskDto task = task();
        assertThat(store.beginOrdinaryTransform(task, "1001", Set.of("a"))).isTrue();
        mongo.updateFirst(query(where("_id").is(task.getId())),
                update("fileModelOrdinaryDeadline", Date.from(Instant.now().plusSeconds(5))), TaskEntity.class);
        long start = System.currentTimeMillis();
        assertThat(store.renewReload(task.getId(), "1001")).isTrue();
        assertThat(taskRow(task).getDate("fileModelOrdinaryDeadline").getTime())
                .isGreaterThanOrEqualTo(start + FileSchemaRefreshStore.ORDINARY_LEASE_MILLIS);
        String collection = mongo.getCollectionName(MetadataInstancesEntity.class);
        assertThat(store.publishOrdinary(task.getId(), "1001", () ->
                mongo.insert(new Document("taskId", task.getId().toHexString()).append("nodeId", "a")
                        .append("qualified_name", "a").append("transformUuid", "1001")
                        .append("fields", List.of(new Document("fieldName", "new"))), collection))).isTrue();
        assertThat(store.renewReload(task.getId(), "1001")).isFalse();
        assertThat(store.publishOrdinary(task.getId(), "1001", () -> setFields(task.getId(), "late"))).isFalse();
        assertThat(taskRow(task).getString("transformStatus")).isEqualTo("done");
    }

    @ParameterizedTest
    @ValueSource(strings = {"expired", "superseded", "edit", "deleted", "ddl"})
    void renewalAndPublicationNeverReviveLostClaim(String reason) {
        TaskDto task = task();
        assertThat(store.beginOrdinaryTransform(task, "1001", Set.of("source"))).isTrue();
        var byId = query(where("_id").is(task.getId()));
        switch (reason) {
            case "edit" -> mongo.updateFirst(byId, update("editVersion", "new-edit"), TaskEntity.class);
            case "deleted" -> mongo.updateFirst(byId, update("is_deleted", true), TaskEntity.class);
            case "ddl" -> store.publishRuntimeDdl(task.getId(), () -> setFields(task.getId(), "ddl"));
            default -> {
                mongo.updateFirst(byId, update("fileModelOrdinaryDeadline", new Date(0)), TaskEntity.class);
                if ("superseded".equals(reason)) {
                    task.setTransformUuid("1001");
                    assertThat(store.beginOrdinaryTransform(task, "1002", Set.of("source"))).isTrue();
                }
            }
        }
        assertThat(store.renewReload(task.getId(), "1001")).isFalse();
        assertThat(store.publishOrdinary(task.getId(), "1001", () -> setFields(task.getId(), "late"))).isFalse();
        assertThat(fields(task.getId())).isEqualTo("ddl".equals(reason) ? "ddl" : "old");
        if ("superseded".equals(reason)) {
            assertThat(taskRow(task).getString("transformStatus")).isEqualTo("running");
            assertThat(store.renewReload(task.getId(), "1002")).isTrue();
        }
        if ("expired".equals(reason) || "ddl".equals(reason)) {
            assertThat(taskRow(task).getString("transformStatus")).isEqualTo("error");
        }
    }

    @Test
    void leaseLostDuringPublicationRollsBackModelsAndReceipt() {
        var task = task();
        assertThat(store.beginOrdinaryTransform(task, "1001", Set.of("source"))).isTrue();
        String collection = mongo.getCollectionName(MetadataInstancesEntity.class);
        assertThat(store.publishOrdinary(task.getId(), "1001", () -> {
            setFields(task.getId(), "new");
            mongo.insert(new Document("taskId", task.getId().toHexString()).append("nodeId", "source")
                    .append("qualified_name", "source").append("transformUuid", "1001")
                    .append("fields", List.of(new Document("fieldName", "new"))), collection);
            mongo.updateFirst(query(where("_id").is(task.getId())),
                    update("fileModelOrdinaryDeadline", new Date(0)), TaskEntity.class);
        })).isFalse();
        assertThat(fields(task.getId())).isEqualTo("old");
        assertThat(mongo.count(query(where("transformUuid").is("1001")), collection)).isZero();
        assertThat(taskRow(task).getString("transformStatus")).isEqualTo("error");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void timeoutWinsAgainstLateFailureRegardlessOfPollOrder(boolean pollFirst) {
        var task = task();
        assertThat(store.beginOrdinaryTransform(task, "1001", Set.of("source"))).isTrue();
        if (pollFirst) {
            assertThat(store.reloadResult(task, "1001", true)).isEqualTo(FileSchemaRefreshStore.ReloadResult.TIMED_OUT);
        } else {
            mongo.updateFirst(query(where("_id").is(task.getId())),
                    update("fileModelOrdinaryDeadline", new Date(0)), TaskEntity.class);
        }
        store.finishOrdinaryTransform(task.getId(), "1001");
        assertThat(store.reloadResult(task, "1001", false)).isEqualTo(FileSchemaRefreshStore.ReloadResult.TIMED_OUT);
        assertThat(taskRow(task).getString("transformStatus")).isEqualTo("error");
    }

    @Test
    void reloadReceiptsApplyOnlyToTheirOwnEditAndTransform() {
        var first = task();
        var second = task();
        var ids = List.of(first.getId(), second.getId());
        assertThat(store.beginOrdinaryTransform(first, "1001", Set.of("source"))).isTrue();
        assertThat(store.beginOrdinaryTransform(second, "1001", Set.of("source"))).isTrue();
        assertThat(store.currentReloads(ids)).containsEntry(first.getId(), FileSchemaRefreshStore.ReloadResult.RUNNING);
        store.finishOrdinaryTransform(second.getId(), "1001");
        assertThat(store.currentReloads(ids)).containsEntry(second.getId(), FileSchemaRefreshStore.ReloadResult.FAILED);
        mongo.updateFirst(query(where("_id").is(first.getId())), update("editVersion", "v2"), TaskEntity.class);
        second.setTransformUuid("1001");
        assertThat(store.beginOrdinaryTransform(second, "1002")).isTrue();
        assertThat(store.currentReloads(ids)).isEmpty();
        assertThat(store.reloadResult(first, "1001", false)).isEqualTo(FileSchemaRefreshStore.ReloadResult.SUPERSEDED);
        assertThat(store.reloadResult(second, "1001", false)).isEqualTo(FileSchemaRefreshStore.ReloadResult.SUPERSEDED);
    }

    @Test
    void reloadClaimCoversMultipleDiscoveryWavesAndRecordsFailure() {
        TaskDto task = task();
        long start = System.currentTimeMillis();
        assertThat(store.beginOrdinaryTransform(task, "1001", Set.of("a", "b", "c"))).isTrue();
        Document row = taskRow(task);
        assertThat(row.getDate("fileModelOrdinaryDeadline").getTime())
                .isGreaterThanOrEqualTo(start + 60_000 + FileSchemaRefreshStore.ORDINARY_LEASE_MILLIS);
        assertThat(row.getString("transformStatus")).isEqualTo("running");
        store.finishOrdinaryTransform(task.getId(), "1001");
        assertThat(taskRow(task).getString("transformStatus")).isEqualTo("error");
    }

    private Document taskRow(TaskDto task) {
        return mongo.findById(task.getId(), Document.class, mongo.getCollectionName(TaskEntity.class));
    }

    @ParameterizedTest
    @ValueSource(strings = {"deleted", "deleting", "delete_failed"})
    void deletedTaskCannotKeepSaveWaitAliveOrBeReclaimed(String state) {
        TaskDto task = task();
        assertThat(store.beginOrdinaryTransform(task, "1001")).isTrue();
        mongo.updateFirst(query(where("_id").is(task.getId())),
                "deleted".equals(state) ? update("is_deleted", true) : update("status", state), TaskEntity.class);
        assertThat(store.savingFileEdit(task)).isFalse();
        store.finishOrdinaryTransform(task.getId(), "1001");
        task.setTransformUuid("1001");
        assertThat(store.beginOrdinaryTransform(task, "1002", Set.of("file"))).isFalse();
    }

    @Test
    void reloadCanClaimFailedAutosaveOnlyAfterReleaseAndWithFreshSnapshot() {
        TaskDto task = task();
        assertThat(store.beginOrdinaryTransform(task, "1001")).isTrue();
        assertThat(store.savingFileEdit(task)).isTrue();
        store.finishOrdinaryTransform(task.getId(), "1001");
        assertThat(store.savingFileEdit(task)).isFalse();
        var current = mongo.findById(task.getId(), TaskEntity.class);
        assertThat(current.getTransformed()).isFalse();
        assertThat(store.beginOrdinaryTransform(task, "1002", Set.of("source"))).isFalse();
        task.setTransformUuid(current.getTransformUuid());
        assertThat(store.beginOrdinaryTransform(task, "1002", Set.of("source"))).isTrue();
        assertThat(store.beginOrdinaryTransform(task, "1003", Set.of("source"))).isFalse();
        assertThat(fields(task.getId())).isEqualTo("old");
    }

    @Test
    void reloadAfterAutosavePublishesBothModelsInOneVersion() {
        TaskDto task = task();
        assertThat(store.beginOrdinaryTransform(task, "1001")).isTrue();
        assertThat(store.savingFileEdit(task)).isTrue();
        task.setTransformUuid("1001");
        publishReady(task, "1001");
        assertThat(store.savingFileEdit(task)).isFalse();
        assertThat(store.beginOrdinaryTransform(task, "1002", Set.of("source"))).isTrue();
        assertThat(store.savingFileEdit(task)).isFalse();
        String collection = mongo.getCollectionName(MetadataInstancesEntity.class);
        for (String id : List.of("source", "target")) {
            mongo.insert(new Document("taskId", task.getId().toHexString()).append("nodeId", id)
                    .append("qualified_name", id).append("transformUuid", "1001")
                    .append("fields", List.of(new Document("fieldName", "old"))), collection);
        }
        assertThat(store.publishOrdinary(task.getId(), "1002", () ->
                mongo.updateMulti(query(where("taskId").is(task.getId().toHexString())),
                        update("transformUuid", "1002").set("fields.0.fieldName", "extra"), collection))).isTrue();
        assertThat(mongo.count(query(where("transformUuid").is("1002").and("fields.0.fieldName").is("extra")),
                collection)).isEqualTo(2);
    }

    @Test
    void sameEditReloadCannotPreemptAutosaveAndAutosaveCannotPreemptReload() {
        TaskDto task = task();
        assertThat(store.beginOrdinaryTransform(task, "1001")).isTrue();
        task.setTransformUuid("1001");
        assertThat(store.beginOrdinaryTransform(task, "1002", Set.of("source"))).isFalse();
        assertThat(store.beginPendingTransform(task, "1002")).isFalse();
        publishReady(task, "1001");
        assertThat(store.beginPendingTransform(task, "1002")).isFalse();
        assertThat(store.beginOrdinaryTransform(task, "1002", Set.of("source"))).isTrue();
        task.setTransformUuid("1002");
        assertThat(store.beginOrdinaryTransform(task, "1003")).isFalse();
        store.finishOrdinaryTransform(task.getId(), "1002");
        assertThat(mongo.findById(task.getId(), TaskEntity.class).getTransformed()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void startCanRecoverAfterLostCallbackOrFailedDispatch(boolean lostCallback) {
        TaskDto task = task();
        long beforeClaim = System.currentTimeMillis();
        assertThat(store.beginOrdinaryTransform(task, "1001")).isTrue();
        task.setTransformUuid("1001");
        long leaseEnd = store.ordinaryLeaseEnd(task);
        assertThat(leaseEnd).isBetween(beforeClaim + 90_000, System.currentTimeMillis() + 90_000);
        assertThat(store.beginPendingTransform(task, "1002")).isFalse();
        if (lostCallback) {
            mongo.updateFirst(query(where("_id").is(task.getId())), update("fileModelOrdinaryDeadline", new Date(0)),
                    TaskEntity.class);
        } else {
            store.finishOrdinaryTransform(task.getId(), "1001");
        }
        assertThat(store.ordinaryLeaseEnd(task)).isZero();
        assertThat(store.beginPendingTransform(task, "1002")).isTrue();
        assertThat(store.publishOrdinary(task.getId(), "1001", () -> setFields(task.getId(), "late"))).isFalse();
        publishReady(task, "1002");
    }

    private void publishReady(TaskDto task, String transformId) {
        assertThat(store.publishOrdinary(task.getId(), transformId, () ->
                mongo.updateFirst(query(where("_id").is(task.getId())), update("transformed", true), TaskEntity.class)))
                .isTrue();
        assertThat(mongo.findById(task.getId(), TaskEntity.class).getTransformed()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void incompleteReloadRollsBackAllModelsAndPreservesReadiness(boolean ready) {
        TaskDto task = task();
        mongo.updateFirst(query(where("_id").is(task.getId())), update("transformed", ready), TaskEntity.class);
        String taskId = task.getId().toHexString();
        String collection = mongo.getCollectionName(MetadataInstancesEntity.class);
        for (String id : List.of("a", "b")) {
            mongo.insert(new Document("taskId", taskId).append("nodeId", id).append("qualified_name", id)
                    .append("transformUuid", "1000").append("fields", List.of(new Document("fieldName", id))), collection);
        }
        assertThat(store.beginOrdinaryTransform(task, "1001", Set.of("a"))).isTrue();
        assertThatThrownBy(() -> store.publishOrdinary(task.getId(), "1001", () -> {
            mongo.updateFirst(query(where("nodeId").is("a")), update("transformUuid", "1001"), collection);
            mongo.remove(query(where("nodeId").is("b")), collection);
        })).isInstanceOf(IllegalStateException.class).hasMessageContaining("Incomplete");
        assertThat(mongo.count(query(where("transformUuid").is("1000")), collection)).isEqualTo(2);
        assertThat(mongo.findById(task.getId(), TaskEntity.class).getTransformed()).isEqualTo(ready);
        assertThat(store.begin(pending(task, node("A.xlsx")), "1002", model("new"))).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {"csv", "excel"})
    void partialReloadCannotDeletePreviouslyPublishedFileModels(String type) {
        var service = new MetadataInstancesServiceImpl(new MetadataInstancesRepository(mongo)) {
            @Override
            public void beforeCreateOrUpdate(MetadataInstancesDto data, UserDetail user) {
                // Connection enrichment is independent of the logical model key.
            }
        };
        TaskDto task = task();
        String taskId = task.getId().toHexString();
        String connection = new ObjectId().toHexString();
        var user = new UserDetail(new ObjectId().toHexString(), "test", "test", "test", List.of());
        var models = new java.util.ArrayList<MetadataInstancesDto>();
        for (String id : List.of("a", "b")) {
            MetadataInstancesDto model = new MetadataInstancesDto();
            model.setNodeId(id);
            model.setTaskId(taskId);
            model.setLastUpdate(1L);
            model.setQualifiedName(MetaDataBuilderUtils.generatePdkQualifiedName("table", connection,
                    id, type, "test", "1", taskId));
            Field field = new Field();
            field.setFieldName(id + "_only");
            model.setFields(List.of(field));
            models.add(model);
        }
        try (var permissions = org.mockito.Mockito.mockStatic(com.tapdata.tm.permissions.DataPermissionHelper.class)) {
            assertThat(store.beginOrdinaryTransform(task, "1002", Set.of("a", "b"))).isTrue();
            assertThat(store.publishOrdinary(task.getId(), "1002",
                    () -> service.bulkSave(models, null, user, false, taskId, "1002"))).isTrue();
            task.setTransformUuid("1002");
            assertThat(store.beginOrdinaryTransform(task, "1003", Set.of("a", "b"))).isTrue();
            assertThatThrownBy(() -> store.publishOrdinary(task.getId(), "1003", () ->
                    service.bulkSave(new java.util.ArrayList<>(models.subList(0, 1)), null, user, false, taskId, "1003")))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("Incomplete");
        }
        var persisted = mongo.findAll(MetadataInstancesEntity.class);
        assertThat(persisted).extracting(MetadataInstancesEntity::getNodeId).containsExactlyInAnyOrder("a", "b");
        assertThat(persisted).allSatisfy(model -> {
            assertThat(model.getTransformUuid()).isEqualTo("1002");
            assertThat(model.getFields().get(0).getFieldName()).isEqualTo(model.getNodeId() + "_only");
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"xlsx", "csv"})
    void simultaneousRequestsWithTheSameConnectionAndModelKeepTheirOwnFields(String extension) throws Exception {
        TaskDto first = task();
        TaskDto second = task();
        TableNode firstNode = node("A." + extension);
        TableNode secondNode = node("B." + extension);
        Operation firstOperation = pending(first, firstNode);
        Operation secondOperation = pending(second, secondNode);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var barrier = new CyclicBarrier(2);
            var a = pool.submit(() -> {
                barrier.await();
                refresh(firstOperation, "1001", "first_only");
                return null;
            });
            var b = pool.submit(() -> {
                barrier.await();
                refresh(secondOperation, "1001", "second_only");
                return null;
            });
            a.get();
            b.get();
        } finally {
            pool.shutdownNow();
        }

        FileSchemaRefreshStore reopened = new FileSchemaRefreshStore(mongo);
        assertThat(reopened.find(firstOperation.getId()).getTaskId()).isEqualTo(first.getId());
        assertThat(reopened.find(secondOperation.getId()).getTaskId()).isEqualTo(second.getId());
        assertThat(reopened.published(first.getId(), firstNode).getModel().getFields().get(0).getFieldName()).isEqualTo("first_only");
        assertThat(reopened.published(second.getId(), secondNode).getModel().getFields().get(0).getFieldName()).isEqualTo("second_only");
        assertThat(reopened.published(first.getId(), secondNode)).isNull();
        assertThat(fields(first.getId())).isEqualTo("first_only");
        assertThat(fields(second.getId())).isEqualTo("second_only");
    }

    @Test
    void recordsLegacyInputUsingTheRawTableNameAndTheTaskConnection() {
        TableNode node = node("A.xlsx");
        node.setConnectionId(new ObjectId().toHexString());
        node.setTableName("raw_name");
        node.setTablePrefix("renamed_");
        String taskId = new ObjectId().toHexString();
        var models = mongo.getCollection(mongo.getCollectionName(MetadataInstancesEntity.class));
        ObjectId matching = new ObjectId();
        ObjectId matchingLegacyConnection = new ObjectId();
        ObjectId differentTask = new ObjectId();
        ObjectId differentConnection = new ObjectId();
        models.insertMany(List.of(
                legacyModel(matching, taskId, node.getConnectionId()),
                legacyModel(matchingLegacyConnection, taskId, node.getConnectionId())
                        .append("source", new Document("id", new ObjectId(node.getConnectionId()))),
                legacyModel(differentTask, new ObjectId().toHexString(), node.getConnectionId()),
                legacyModel(differentConnection, taskId, new ObjectId().toHexString())));

        store.recordLegacyInput(new ObjectId(taskId), node, true);

        assertThat(models.find(new Document("_id", matching)).first())
                .containsEntry("fileModelInputFingerprint", FileSchemaRefreshStore.inputFingerprint(node));
        assertThat(models.find(new Document("_id", matchingLegacyConnection)).first())
                .containsEntry("fileModelInputFingerprint", FileSchemaRefreshStore.inputFingerprint(node));
        assertThat(models.find(new Document("_id", differentTask)).first()).doesNotContainKey("fileModelInputFingerprint");
        assertThat(models.find(new Document("_id", differentConnection)).first()).doesNotContainKey("fileModelInputFingerprint");
    }

    private Document legacyModel(ObjectId id, String taskId, String connectionId) {
        return new Document("_id", id).append("taskId", taskId).append("original_name", "raw_name")
                .append("source", new Document("_id", connectionId));
    }

    @Test
    void oldAutosaveResultCannotCompleteOrOverwriteTheRefresh() {
        TaskDto task = task();
        TableNode node = node("A.xlsx");
        assertThat(store.beginOrdinaryTransform(task, "1001")).isTrue();
        Operation refresh = pending(task, node);
        assertThat(store.begin(refresh, "1002", model("fresh"))).isFalse();
        assertThat(store.find(refresh.getId()).getState()).isEqualTo("PENDING");
        assertThat(store.publishOrdinary(task.getId(), "1001", () -> setFields(task.getId(), "saved"))).isTrue();
        assertThat(store.begin(refresh, "1002", model("fresh"))).isTrue();
        refresh.setTransformId("1002");

        store.publishOrdinary(task.getId(), "1001", () -> setFields(task.getId(), "wrong"));
        assertThat(store.find(refresh.getId()).getState()).isEqualTo("RUNNING");
        assertThat(fields(task.getId())).isEqualTo("saved");
        assertThat(store.beginOrdinaryTransform(task, "1003")).isFalse();

        assertThat(store.publish(refresh, () -> {
            setFields(task.getId(), "fresh");
            return model("fresh");
        })).isTrue();
        store.publishOrdinary(task.getId(), "1001", () -> setFields(task.getId(), "wrong"));
        store.publishOrdinary(task.getId(), "1002", () -> setFields(task.getId(), "missing operation id"));
        assertThat(fields(task.getId())).isEqualTo("fresh");
        assertThat(store.find(refresh.getId()).getState()).isEqualTo("SUCCEEDED");
        refresh(pending(task, node), "1003", "newer");
        assertThat(fields(task.getId())).isEqualTo("newer");
        assertThat(store.find(refresh.getId()).getPublishedModel().getFields().get(0).getFieldName()).isEqualTo("fresh");
    }

    @Test
    void sameTaskRefreshWaitsForTheOtherNodeToPublishBeforeReadingModels() {
        TaskDto task = task();
        TableNode excel = node("A.xlsx");
        TableNode csv = node("B.csv");
        csv.setId("csv");
        Operation first = pending(task, excel);
        Operation second = pending(task, csv);
        assertThat(store.begin(first, "1001", model("A2"))).isTrue();
        first.setTransformId("1001");
        assertThat(store.begin(second, "1002", model("B2"))).isFalse();
        assertThat(store.find(second.getId()).getState()).isEqualTo("PENDING");

        assertThat(store.publish(first, () -> {
            setFields(task.getId(), "A2,B1");
            return model("A2");
        })).isTrue();
        assertThat(store.begin(second, "1003", model("B2"))).isTrue();
        second.setTransformId("1003");
        String latest = fields(task.getId());
        assertThat(store.publish(second, () -> {
            setFields(task.getId(), latest.replace("B1", "B2"));
            return model("B2");
        })).isTrue();
        assertThat(fields(task.getId())).isEqualTo("A2,B2");
    }

    @Test
    void simultaneousClaimsForOneTaskLeaveTheOtherRefreshPending() throws Exception {
        TaskDto task = task();
        TableNode excel = node("A.xlsx");
        TableNode csv = node("B.csv");
        csv.setId("csv");
        Operation first = pending(task, excel);
        Operation second = pending(task, csv);
        var start = new CyclicBarrier(2);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var firstClaim = pool.submit(() -> {
                start.await();
                return store.begin(first, "1001", model("A2"));
            });
            var secondClaim = pool.submit(() -> {
                start.await();
                return store.begin(second, "1002", model("B2"));
            });
            assertThat(firstClaim.get()).isNotEqualTo(secondClaim.get());
            assertThat(List.of(store.find(first.getId()).getState(), store.find(second.getId()).getState()))
                    .containsExactlyInAnyOrder("RUNNING", "PENDING");
        } finally {
            pool.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"TRANSFORM_FAILED", "REFRESH_TIMEOUT"})
    void failedRefreshDoesNotInvalidateTheCompletedAutosave(String failure) {
        TaskDto task = task();
        Operation refresh = pending(task, node("A.xlsx"));
        assertThat(store.beginOrdinaryTransform(task, "1001")).isTrue();
        assertThat(store.begin(refresh, "1002", model("fresh"))).isFalse();
        assertThat(store.publishOrdinary(task.getId(), "1001", () -> {
            setFields(task.getId(), "autosaved");
            mongo.updateFirst(query(where("_id").is(task.getId())), update("transformed", true), TaskEntity.class);
        })).isTrue();
        assertThat(store.begin(refresh, "1002", model("fresh"))).isTrue();
        refresh.setTransformId("1002");
        if ("REFRESH_TIMEOUT".equals(failure)) {
            refresh.setDeadline(new Date(0));
            store.expire(refresh);
        } else {
            store.stop(refresh, "FAILED", failure);
        }
        assertThat(store.find(refresh.getId()).getErrorCode()).isEqualTo(failure);
        assertThat(fields(task.getId())).isEqualTo("autosaved");
        assertThat(mongo.findById(task.getId(), TaskEntity.class).getTransformed()).isTrue();
    }

    @Test
    void newlySavedEditSupersedesActiveRefreshAndCanPublish() {
        TaskDto task = task();
        Operation refresh = pending(task, node("A.xlsx"));
        assertThat(store.begin(refresh, "1001", model("refresh"))).isTrue();
        refresh.setTransformId("1001");

        mongo.updateFirst(query(where("_id").is(task.getId())), update("editVersion", "edit-2"),
                TaskEntity.class);
        task.setEditVersion("edit-2");
        task.setTransformUuid("1001");
        assertThat(store.beginOrdinaryTransform(task, "1002")).isTrue();

        Operation stopped = store.find(refresh.getId());
        assertThat(stopped.getState()).isEqualTo("SUPERSEDED");
        assertThat(stopped.getErrorCode()).isEqualTo("TASK_VERSION_CHANGED");
        assertThat(store.publish(refresh, () -> {
            setFields(task.getId(), "stale refresh");
            return model("stale refresh");
        })).isFalse();
        store.publishOrdinary(task.getId(), "1002", () -> setFields(task.getId(), "saved edit"));
        assertThat(fields(task.getId())).isEqualTo("saved edit");
    }

    @Test
    void ordinaryTransformPublishesOnlyForItsSavedEditVersion() {
        TaskDto task = task();
        assertThat(store.beginOrdinaryTransform(task, "1001")).isTrue();
        store.publishOrdinary(task.getId(), "1001", () -> setFields(task.getId(), "saved"));
        assertThat(fields(task.getId())).isEqualTo("saved");

        task.setTransformUuid("1001");
        assertThat(store.beginOrdinaryTransform(task, "1002")).isTrue();
        mongo.updateFirst(query(where("_id").is(task.getId())), update("editVersion", "edit-2"),
                TaskEntity.class);
        store.publishOrdinary(task.getId(), "1002", () -> setFields(task.getId(), "wrong"));
        assertThat(fields(task.getId())).isEqualTo("saved");
    }

    @Test
    void failedOrStaleConnectionReloadDoesNotRemoveThePublishedModel() {
        TaskDto task = task();
        assertThat(store.beginOrdinaryTransform(task, "1001")).isTrue();
        assertThatThrownBy(() -> store.publishOrdinary(task.getId(), "1001", () -> {
            setFields(task.getId(), "failed reload");
            throw new IllegalStateException("controlled reload publication failure");
        })).isInstanceOf(IllegalStateException.class);
        store.finishOrdinaryTransform(task.getId(), "1001");
        assertThat(fields(task.getId())).isEqualTo("old");

        refresh(pending(task, node("A.xlsx")), "1002", "title refresh");
        assertThat(store.publishOrdinary(task.getId(), "1001", () -> setFields(task.getId(), "stale reload"))).isFalse();
        assertThat(fields(task.getId())).isEqualTo("title refresh");
    }

    @Test
    void failedDiscoveryEmptyModelAndFailedPublicationKeepPersistedFields() {
        TaskDto task = task();
        TableNode node = node("A.xlsx");
        refresh(pending(task, node), "1001", "published");
        for (String reason : List.of("DISCOVERY_FAILED", "EMPTY_MODEL")) {
            Operation operation = pending(task, node);
            store.stopDiscovery(operation, "FAILED", reason);
            assertThat(store.find(operation.getId()).getErrorCode()).isEqualTo(reason);
            assertThat(fields(task.getId())).isEqualTo("published");
        }

        Operation operation = pending(task, node);
        assertThat(store.begin(operation, "1002", model("wrong"))).isTrue();
        operation.setTransformId("1002");
        assertThatThrownBy(() -> store.publish(operation, () -> {
            setFields(task.getId(), "wrong");
            throw new IllegalStateException("controlled publication failure");
        })).isInstanceOf(IllegalStateException.class);
        store.stop(operation, "FAILED", "TRANSFORM_FAILED");

        FileSchemaRefreshStore reopened = new FileSchemaRefreshStore(mongo);
        assertThat(reopened.find(operation.getId()).getState()).isEqualTo("FAILED");
        assertThat(reopened.published(task.getId(), node).getModel().getFields().get(0).getFieldName()).isEqualTo("published");
        assertThat(fields(task.getId())).isEqualTo("published");
    }

    private void refresh(Operation operation, String transformId, String field) {
        assertThat(store.begin(operation, transformId, model(field))).isTrue();
        operation.setTransformId(transformId);
        assertThat(store.publish(operation, () -> {
            setFields(operation.getTaskId(), field);
            return model(field);
        })).isTrue();
    }

    private TaskDto task() {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setEditVersion("edit-1");
        mongo.insert(new Document("_id", task.getId()).append("editVersion", "edit-1"),
                mongo.getCollectionName(TaskEntity.class));
        mongo.insert(new Document("_id", task.getId()).append("field", "old"), "TestNodeModel");
        return task;
    }

    private void setFields(ObjectId taskId, String value) {
        mongo.updateFirst(query(where("_id").is(taskId)), update("field", value), "TestNodeModel");
    }

    private String fields(ObjectId id) {
        return mongo.findById(id, Document.class, "TestNodeModel").getString("field");
    }

    private static TableNode node(String file) {
        TableNode node = new TableNode();
        node.setId("source");
        node.setConnectionId("connection");
        node.setTableName("same_model");
        node.setNodeConfig(Map.of("includePattern", file));
        return node;
    }

    private static MetadataInstancesDto model(String name) {
        MetadataInstancesDto model = new MetadataInstancesDto();
        model.setName("same_model");
        Field field = new Field();
        field.setFieldName(name);
        model.setFields(List.of(field));
        return model;
    }

    private Operation pending(TaskDto task, TableNode node) {
        Operation operation = new Operation();
        operation.setId(UUID.randomUUID().toString());
        operation.setTaskId(task.getId());
        operation.setNodeId(node.getId());
        operation.setRequestId(operation.getId());
        operation.setEditVersion(task.getEditVersion());
        operation.setInputFingerprint(FileSchemaRefreshStore.inputFingerprint(node));
        operation.setState("PENDING");
        operation.setDeadline(Date.from(Instant.now().plusSeconds(60)));
        return store.insert(operation);
    }
}
