package com.tapdata.tm.task.service;

import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.DAGDataServiceImpl;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.NodeEnum;
import com.tapdata.tm.commons.dag.logCollector.LogCollecotrConnConfig;
import com.tapdata.tm.commons.dag.logCollector.LogCollectorNode;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.CustomProcessorNode;
import com.tapdata.tm.commons.dag.process.JsProcessorNode;
import com.tapdata.tm.commons.dag.process.script.py.PyProcessNode;
import com.tapdata.tm.commons.schema.*;
import com.tapdata.tm.commons.schema.bean.SourceTypeEnum;
import com.tapdata.tm.commons.task.dto.Message;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceDefinitionService;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.messagequeue.dto.MessageQueueDto;
import com.tapdata.tm.messagequeue.service.MessageQueueService;
import com.tapdata.tm.metadataInstancesCompare.service.MetadataInstancesCompareService;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.transform.service.MetadataTransformerService;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.utils.GZIPUtil;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.service.WorkerService;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.internal.verification.Times;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.HttpStatus;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.server.ResponseStatusException;

import java.util.*;
import java.util.stream.Collectors;

import static org.mockito.Mockito.*;

class TransformSchemaServiceTest {
    private TransformSchemaService transformSchemaService;
    private DataSourceService dataSourceService;
    private MetadataInstancesService metadataInstancesService;
    private MetadataTransformerService metadataTransformerService;
    private DataSourceDefinitionService definitionService;
    private MetadataInstancesCompareService metadataInstancesCompareService;
    MessageQueueService messageQueueService;
    AgentGroupService agentGroupService;
    WorkerService workerService;
    UserDetail user;
    TaskService taskService;

    @BeforeEach
    void buildTransformSchemaService(){
        transformSchemaService = mock(TransformSchemaService.class);
        dataSourceService = mock(DataSourceService.class);
        ReflectionTestUtils.setField(transformSchemaService,"dataSourceService",dataSourceService);
        metadataInstancesService = mock(MetadataInstancesService.class);
        ReflectionTestUtils.setField(transformSchemaService,"metadataInstancesService",metadataInstancesService);
        metadataTransformerService = mock(MetadataTransformerService.class);
        ReflectionTestUtils.setField(transformSchemaService,"metadataTransformerService",metadataTransformerService);
        definitionService = mock(DataSourceDefinitionService.class);
        ReflectionTestUtils.setField(transformSchemaService,"definitionService",definitionService);
        messageQueueService = mock(MessageQueueService.class);
        ReflectionTestUtils.setField(transformSchemaService,"messageQueueService",messageQueueService);
        agentGroupService = mock(AgentGroupService.class);
        ReflectionTestUtils.setField(transformSchemaService,"agentGroupService",agentGroupService);
        workerService = mock(WorkerService.class);
        ReflectionTestUtils.setField(transformSchemaService,"workerService",workerService);
        taskService = mock(TaskService.class);
        ReflectionTestUtils.setField(transformSchemaService,"taskService",taskService);
        metadataInstancesCompareService = mock(MetadataInstancesCompareService.class);
        ReflectionTestUtils.setField(transformSchemaService,"metadataInstancesCompareService",metadataInstancesCompareService);
        user = mock(UserDetail.class);
    }

    @Test
    void startRecoveryRedispatchesPythonOnlyAfterAcquiringTheSavedEdit() {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setEditVersion("edit");
        DAG dag = mock(DAG.class);
        TableNode source = new TableNode();
        source.setDatabaseType("excel");
        when(dag.getSourceNodes()).thenReturn(List.of(source));
        when(dag.getNodes()).thenReturn(List.of(source, mock(PyProcessNode.class)));
        task.setDag(dag);
        FileSchemaRefreshStore store = mock(FileSchemaRefreshStore.class);
        ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
        when(taskService.checkExistById(task.getId(), user)).thenReturn(task);
        when(store.beginPendingTransform(eq(task), anyString())).thenReturn(false, true);
        TransformerWsMessageDto parameters = mock(TransformerWsMessageDto.class);
        when(parameters.getOptions()).thenReturn(new DAG.Options());
        when(transformSchemaService.getTransformParam(task, user)).thenReturn(parameters);
        when(transformSchemaService.checkTaskContainJs(task)).thenCallRealMethod();
        when(transformSchemaService.recoverFileTransformOnStart(task, user)).thenCallRealMethod();
        Assertions.assertFalse(transformSchemaService.recoverFileTransformOnStart(task, user));
        verify(transformSchemaService, never()).sendTransformer(any(), any());
        Assertions.assertTrue(transformSchemaService.recoverFileTransformOnStart(task, user));
        verify(transformSchemaService).sendTransformer(parameters, user);
        verify(store).beginPendingTransform(task, parameters.getOptions().getUuid());
    }

    @ParameterizedTest
    @CsvSource({"false,true,true", "false,false,true", "false,false,false", "true,true,true", "true,false,false"})
    void reloadWaitsForAutosaveButNeverClaimsANewerEdit(boolean changed, boolean transformed, boolean observedSave) {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setEditVersion("v1");
        TaskDto latest = new TaskDto();
        latest.setId(task.getId());
        latest.setEditVersion(changed ? "v2" : "v1");
        latest.setTransformUuid("123");
        latest.setTransformed(transformed);
        task.setTransformed(true);
        DAG dag = mock(DAG.class);
        TableNode node = new TableNode();
        node.setDatabaseType("csv");
        node.setId("file");
        node.setTableName("orders");
        node.setConnectionId(new ObjectId().toHexString());
        TableNode sibling = new TableNode();
        sibling.setId("sibling");
        sibling.setDatabaseType("csv");
        sibling.setTableName("items");
        sibling.setConnectionId(node.getConnectionId());
        when(dag.getSourceNodes()).thenReturn(List.of(node, sibling));
        task.setDag(dag);
        latest.setDag(dag);
        when(taskService.checkExistById(task.getId(), user)).thenReturn(latest);
        var store = mock(FileSchemaRefreshStore.class);
        var discovery = mock(FileSchemaRefreshService.class);
        ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
        ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshService", discovery);
        when(store.savingFileEdit(same(task))).thenReturn(observedSave, false);
        when(store.beginOrdinaryTransform(same(latest), anyString(), eq(Set.of("file")))).thenReturn(true);
        when(discovery.discoverReload(same(latest), anyMap(), eq(user), anyLong()))
                .thenThrow(new IllegalStateException("discovery stopped"));
        long started = System.currentTimeMillis();
        long deadline = started + 5_000;
        doCallRealMethod().when(transformSchemaService).transformReloadedFileSchema(task, user, Set.of("file"), deadline);
        RuntimeException failure = Assertions.assertThrows(RuntimeException.class,
                () -> transformSchemaService.transformReloadedFileSchema(task, user, Set.of("file"), deadline));
        verify(store).beginOrdinaryTransform(same(task), anyString(), eq(Set.of("file")));
        if (changed) {
            Assertions.assertEquals(HttpStatus.CONFLICT, ((ResponseStatusException) failure).getStatusCode());
            verifyNoInteractions(discovery);
            verify(store, never()).beginOrdinaryTransform(same(latest), anyString(), anySet());
        } else {
            Assertions.assertEquals("discovery stopped", failure.getMessage());
            verify(discovery).discoverReload(same(latest), anyMap(), eq(user),
                    eq(30_000L));
            verify(store).finishOrdinaryTransform(eq(task.getId()), anyString());
        }
    }

    @ParameterizedTest
    @CsvSource({
            "true, true, PUBLISHED", "false, true, PUBLISHED",
            "true, true, SUPERSEDED", "false, true, SUPERSEDED",
            "true, false, SUPERSEDED", "false, false, SUPERSEDED",
            "true, true, TIMED_OUT", "false, true, TIMED_OUT",
            "true, false, TIMED_OUT", "false, false, TIMED_OUT"
    })
    void wholeReloadRequiresLiveLeaseAndLocalPublication(boolean withJs, boolean renewed,
                                                         FileSchemaRefreshStore.ReloadResult receipt) {
        boolean published = receipt == FileSchemaRefreshStore.ReloadResult.PUBLISHED;
        var task = new TaskDto();
        task.setId(new ObjectId());
        task.setEditVersion("v1");
        task.setSyncType("sync");
        var dag = mock(DAG.class);
        task.setDag(dag);
        var file = new TableNode();
        file.setId("source");
        file.setDag(dag);
        file.setTableName("file");
        file.setDatabaseType("csv");
        var connection = mock(DataSourceConnectionDto.class);
        when(connection.getId()).thenReturn(new ObjectId());
        when(connection.getDatabase_type()).thenReturn("csv");
        file.setConnectionId(connection.getId().toHexString());
        when(dag.getNodes()).thenReturn(List.of(file));
        when(dag.getSourceNodes()).thenReturn(List.of(file));
        when(dataSourceService.findAll(any(Query.class))).thenReturn(List.of(connection));
        var definition = mock(DataSourceDefinitionDto.class);
        when(definition.getType()).thenReturn("csv");
        when(definitionService.getByDataSourceType(anyList(), eq(user))).thenReturn(List.of(definition));
        when(metadataInstancesService.getQualifiedNameByNodeId(eq(file), eq(user), eq(connection),
                eq(definition), anyString())).thenReturn("file_" + task.getId().toHexString());
        var store = mock(FileSchemaRefreshStore.class);
        var discovery = mock(FileSchemaRefreshService.class);
        ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
        ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshService", discovery);
        when(store.beginOrdinaryTransform(same(task), anyString(), eq(Set.of("source")))).thenReturn(true);
        var model = new MetadataInstancesDto();
        var source = new com.tapdata.tm.commons.schema.bean.SourceDto();
        source.set_id(file.getConnectionId());
        model.setSource(source);
        model.setTaskId(task.getId().toHexString());
        model.setNodeId(file.getId());
        model.setName(file.getTableName());
        List<String> expected = List.of("name", "id", "extra", "value");
        model.setFields(expected.stream().map(name -> {
            Field field = new Field();
            field.setFieldName(name);
            return field;
        }).collect(Collectors.toList()));
        when(discovery.discoverReload(eq(task), eq(Map.of("source", file)), eq(user), anyLong()))
                .thenReturn(Map.of("source", model));
        when(transformSchemaService.checkTaskContainJs(task)).thenReturn(withJs);
        doCallRealMethod().when(transformSchemaService).transformReloadedFileSchema(task, user, Set.of("source"), Long.MAX_VALUE);
        when(store.renewReload(eq(task.getId()), anyString())).thenReturn(renewed);
        when(store.reloadResult(same(task), anyString(), eq(false))).thenReturn(receipt);
        when(taskService.checkExistById(task.getId(), "transformUuid", "dag")).thenReturn(task);
        when(store.publishOrdinary(eq(task.getId()), anyString(), any())).thenReturn(published);
        ReflectionTestUtils.setField(transformSchemaService, "ldpService", mock(LdpService.class));
        if (!renewed || !published) {
            var failure = Assertions.assertThrows(ResponseStatusException.class,
                    () -> transformSchemaService.transformReloadedFileSchema(task, user, Set.of("source"), Long.MAX_VALUE));
            boolean expired = receipt == FileSchemaRefreshStore.ReloadResult.TIMED_OUT;
            Assertions.assertEquals(expired ? HttpStatus.GATEWAY_TIMEOUT : HttpStatus.CONFLICT, failure.getStatusCode());
            Assertions.assertEquals(expired ? "FILE_SCHEMA_LOAD_TIMEOUT" : "FILE_SCHEMA_RELOAD_CONFLICT", failure.getReason());
            verify(store).finishOrdinaryTransform(eq(task.getId()), anyString());
            if (!renewed) {
                verify(transformSchemaService, never()).sendTransformer(any(), any());
                verify(dag, never()).transformSchema(any(), any(), any());
            } else if (withJs) {
                verify(transformSchemaService).sendTransformer(any(), eq(user));
            } else {
                verify(store).publishOrdinary(eq(task.getId()), anyString(), any());
            }
            return;
        }
        transformSchemaService.transformReloadedFileSchema(task, user, Set.of("source"), Long.MAX_VALUE);
        var order = inOrder(discovery, store);
        order.verify(discovery).discoverReload(same(task), anyMap(), eq(user), eq(30_000L));
        order.verify(store).renewReload(eq(task.getId()), anyString());
        DAGDataServiceImpl data;
        if (withJs) {
            var sent = org.mockito.ArgumentCaptor.forClass(TransformerWsMessageDto.class);
            verify(transformSchemaService).sendTransformer(sent.capture(), eq(user));
            data = new DAGDataServiceImpl(sent.getValue());
        } else {
            var local = org.mockito.ArgumentCaptor.forClass(DAGDataServiceImpl.class);
            verify(dag).transformSchema(isNull(), local.capture(), any(DAG.Options.class));
            data = local.getValue();
        }
        Schema schema = ReflectionTestUtils.invokeMethod(data, "loadScopedFileSchema", file);
        Assertions.assertNotNull(schema);
        Assertions.assertEquals(expected, schema.getFields().stream().map(Field::getFieldName).toList());
    }

    @Test
    void expiredWaitNeverClearsOrStartsThePendingSave() {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        FileSchemaRefreshStore store = mock(FileSchemaRefreshStore.class);
        ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
        when(store.savingFileEdit(task)).thenReturn(true);
        doCallRealMethod().when(transformSchemaService).transformReloadedFileSchema(task, user, Set.of(), 0);
        var error = Assertions.assertThrows(ResponseStatusException.class,
                () -> transformSchemaService.transformReloadedFileSchema(task, user, Set.of(), 0));
        Assertions.assertEquals(HttpStatus.GATEWAY_TIMEOUT, error.getStatusCode());
        Assertions.assertEquals("FILE_SCHEMA_LOAD_TIMEOUT", error.getReason());
        verify(store, never()).finishOrdinaryTransform(any(), anyString());
        verifyNoInteractions(taskService);
    }

    @Test
    void releasedSaveDoesNotRetryAfterDeadline() {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setEditVersion("v1");
        var store = mock(FileSchemaRefreshStore.class);
        ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
        doCallRealMethod().when(transformSchemaService).transformReloadedFileSchema(task, user, Set.of(), 0);
        var error = Assertions.assertThrows(ResponseStatusException.class,
                () -> transformSchemaService.transformReloadedFileSchema(task, user, Set.of(), 0));
        Assertions.assertEquals(HttpStatus.GATEWAY_TIMEOUT, error.getStatusCode());
        verifyNoInteractions(taskService);
        verify(store, never()).finishOrdinaryTransform(any(), anyString());
    }

    @ParameterizedTest
    @ValueSource(strings = {"Task.NotFound", "Permission.Denied"})
    void deletedTaskAfterSaveIsAConflictButOtherErrorsPropagate(String code) {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        var store = mock(FileSchemaRefreshStore.class);
        ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
        var cause = new BizException(code);
        when(taskService.checkExistById(task.getId(), user)).thenThrow(cause);
        doCallRealMethod().when(transformSchemaService).transformReloadedFileSchema(task, user, Set.of(), Long.MAX_VALUE);
        var failure = Assertions.assertThrows(RuntimeException.class,
                () -> transformSchemaService.transformReloadedFileSchema(task, user, Set.of(), Long.MAX_VALUE));
        if (TaskServiceImpl.TASK_NOT_FOUND.equals(code)) {
            var conflict = Assertions.assertInstanceOf(ResponseStatusException.class, failure);
            Assertions.assertEquals(HttpStatus.CONFLICT, conflict.getStatusCode());
            Assertions.assertEquals("FILE_SCHEMA_RELOAD_CONFLICT", conflict.getReason());
        } else {
            Assertions.assertSame(cause, failure);
        }
    }

    @Test
    void fencedConnectionReloadReportsConflictWithoutClearingModels() {
        TaskDto task = new TaskDto();
        FileSchemaRefreshStore store = mock(FileSchemaRefreshStore.class);
        ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
        doCallRealMethod().when(transformSchemaService).transformReloadedFileSchema(task, user, Set.of(), Long.MAX_VALUE);

        ResponseStatusException error = Assertions.assertThrows(ResponseStatusException.class,
                () -> transformSchemaService.transformReloadedFileSchema(task, user, Set.of(), Long.MAX_VALUE));

        Assertions.assertEquals(HttpStatus.CONFLICT, error.getStatusCode());
    }

    @Test
    void waitingRefreshDoesNotLoadModelsBeforeAcquiringTheTaskFence() {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setDag(mock(DAG.class));
        FileSchemaRefreshStore store = mock(FileSchemaRefreshStore.class);
        ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
        FileSchemaRefreshStore.Operation operation = new FileSchemaRefreshStore.Operation();
        doCallRealMethod().when(transformSchemaService).transformRefreshedFileModel(task, operation, user);

        Assertions.assertFalse(transformSchemaService.transformRefreshedFileModel(task, operation, user));

        verify(store).begin(eq(operation), anyString(), isNull());
        verifyNoInteractions(metadataInstancesService, taskService);
        verify(transformSchemaService, never()).sendTransformer(any(), any());
    }

    @Nested
    class FilePreviewTest {
        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void enginePreviewIsRejectedBeforeTransforming(boolean custom) {
            TaskDto draft = new TaskDto();
            DAG dag = mock(DAG.class);
            draft.setDag(dag);
            when(dag.getNodes()).thenReturn(List.of(custom ? new CustomProcessorNode() : new JsProcessorNode()));
            doCallRealMethod().when(transformSchemaService).checkTaskContainJs(draft);
            doCallRealMethod().when(transformSchemaService).previewFileTask(draft, user, null);

            ResponseStatusException error = Assertions.assertThrows(ResponseStatusException.class,
                    () -> transformSchemaService.previewFileTask(draft, user, null));

            Assertions.assertEquals(HttpStatus.BAD_REQUEST, error.getStatusCode());
            Assertions.assertEquals("FILE_SCHEMA_PREVIEW_REQUIRES_ENGINE", error.getReason());
            verify(dag, never()).transformSchema(any(), any(), any());
            verifyNoInteractions(taskService, messageQueueService, metadataInstancesService);
        }

        @ParameterizedTest
        @ValueSource(strings = {"detached", "stale", "missing-version", "matching-version", "error", "missing-model", "empty-model"})
        void filePreviewDeductsSubmittedDagWithoutPublishing(String scenario) {
            TaskDto draft = new TaskDto();
            DAG dag = mock(DAG.class);
            draft.setDag(dag);
            if (!"missing-version".equals(scenario)) {
                draft.setEditVersion("draft-version");
            }
            if (!"detached".equals(scenario)) {
                draft.setId(new ObjectId());
            }
            if ("matching-version".equals(scenario)) {
                draft.setEditVersion("saved-version");
            }
            TableNode source = new TableNode();
            source.setId("file-source");
            source.setDatabaseType("excel");
            when(dag.getSourceNodes()).thenReturn(List.of(source));
            FileSchemaRefreshStore store = mock(FileSchemaRefreshStore.class);
            ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
            doCallRealMethod().when(transformSchemaService).previewFileTask(draft, user, null);
            if ("error".equals(scenario)) {
                when(dag.transformSchema(isNull(), any(), any())).thenReturn(
                        Map.of("node", List.of(new Message("error", "bad config", null, null))));
            } else if (!"missing-model".equals(scenario)) {
                Schema schema = new Schema();
                schema.setFields("empty-model".equals(scenario) ? List.of() : List.of(new Field()));
                when(dag.transformSchema(isNull(), any(), any())).thenAnswer(call -> {
                    source.setSchema(schema);
                    return Map.of();
                });
            }
            if (Set.of("error", "missing-model", "empty-model").contains(scenario)) {
                ResponseStatusException error = Assertions.assertThrows(ResponseStatusException.class,
                        () -> transformSchemaService.previewFileTask(draft, user, null));
                Assertions.assertEquals(HttpStatus.BAD_REQUEST, error.getStatusCode());
                Assertions.assertEquals("FILE_SCHEMA_PREVIEW_FAILED", error.getReason());
            } else {
                transformSchemaService.previewFileTask(draft, user, null);
            }

            verify(dag).transformSchema(isNull(), any(), any());
            verifyNoInteractions(store, taskService);
            verify(transformSchemaService, never()).sendTransformer(any(), any());
        }
    }

    @Test
    void fileTransformsUseDistinctIdsInTheSameMillisecondAndAdvancePastTheSavedId() {
        TaskDto task = new TaskDto();
        long now = System.currentTimeMillis();
        String first = TransformSchemaService.nextFileTransformId(task, now);
        String second = TransformSchemaService.nextFileTransformId(task, now);
        long saved = Long.parseLong(second) + 10;
        task.setTransformUuid(String.valueOf(saved));
        String third = TransformSchemaService.nextFileTransformId(task, now);

        Assertions.assertTrue(Long.parseLong(first) < Long.parseLong(second));
        Assertions.assertTrue(saved < Long.parseLong(third));
    }

    @Nested
    class getTransformParamTest {
        @ParameterizedTest
        @ValueSource(strings = {"unique", "stale", "ambiguous-model", "ambiguous-node"})
        void resolvesLegacyFileInputOnlyWhenItBelongsToTheCurrentSource(String scenario) {
            TaskDto task = new TaskDto();
            task.setId(new ObjectId());
            DAG dag = mock(DAG.class);
            task.setDag(dag);
            TableNode file = new TableNode();
            file.setDag(dag);
            file.setId("file");
            file.setDatabaseType("csv");
            file.setConnectionId(new ObjectId().toHexString());
            file.setTableName("raw_name");
            TableNode sibling = new TableNode();
            sibling.setDag(dag);
            sibling.setId("sibling");
            sibling.setConnectionId(file.getConnectionId());
            sibling.setTableName(file.getTableName());
            when(dag.getNodes()).thenReturn("ambiguous-node".equals(scenario) ? List.of(file, sibling) : List.of(file));
            when(dag.getSourceNodes()).thenReturn(List.of(file));
            MetadataInstancesDto legacy = new MetadataInstancesDto();
            legacy.setTaskId(task.getId().toHexString());
            legacy.setOriginalName(file.getTableName());
            legacy.setQualifiedName("historical-qualified-name");
            if ("stale".equals(scenario)) {
                legacy.setFileModelInputFingerprint("different-file");
            }
            when(metadataInstancesService.findAllDto(any(Query.class), eq(user))).thenAnswer(call -> {
                Query query = call.getArgument(0);
                if (query.getLimit() != 2) {
                    return new ArrayList<>(List.of(legacy));
                }
                Assertions.assertTrue(query.getQueryObject().toJson().contains(task.getId().toHexString()));
                Assertions.assertTrue(query.getQueryObject().toJson().contains(file.getConnectionId()));
                Assertions.assertTrue(query.getQueryObject().toJson().contains(file.getTableName()));
                return "ambiguous-model".equals(scenario) ? List.of(legacy, new MetadataInstancesDto()) : List.of(legacy);
            });
            FileSchemaRefreshStore store = mock(FileSchemaRefreshStore.class);
            ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
            doCallRealMethod().when(transformSchemaService).getTransformParam(task, user, null, true);

            TransformerWsMessageDto parameters = transformSchemaService.getTransformParam(task, user, null, true);

            if ("unique".equals(scenario)) {
                Assertions.assertSame(legacy, parameters.getFileModelsByNode().get(file.getId()));
            } else {
                Assertions.assertFalse(parameters.getFileModelsByNode().containsKey(file.getId()));
            }
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void preservesPersistedFileFieldsAndOnlyFallsBackToPublishedOutput(boolean hasFingerprint) {
            TaskDto task = new TaskDto();
            task.setId(new ObjectId());
            DAG dag = mock(DAG.class);
            task.setDag(dag);
            TableNode savedNode = new TableNode();
            savedNode.setId("saved-file");
            savedNode.setDatabaseType("excel");
            TableNode sibling = new TableNode();
            sibling.setId("sibling-file");
            sibling.setDatabaseType("csv");
            TableNode edited = new TableNode();
            edited.setId("edited-file");
            edited.setDatabaseType("csv");
            edited.setTableName("new-table");
            when(dag.getSourceNodes()).thenReturn(List.of(savedNode, sibling, edited));

            MetadataInstancesDto savedModel = new MetadataInstancesDto();
            savedModel.setTaskId(task.getId().toHexString());
            savedModel.setNodeId(savedNode.getId());
            if (hasFingerprint) {
                savedModel.setFileModelInputFingerprint(FileSchemaRefreshStore.inputFingerprint(savedNode));
            }
            MetadataInstancesDto staleModel = new MetadataInstancesDto();
            staleModel.setTaskId(task.getId().toHexString());
            staleModel.setNodeId(edited.getId());
            staleModel.setFileModelInputFingerprint("old-fingerprint");
            when(metadataInstancesService.findAllDto(any(Query.class), eq(user)))
                    .thenReturn(new ArrayList<>(List.of(savedModel, staleModel)));
            FileSchemaRefreshStore store = mock(FileSchemaRefreshStore.class);
            ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
            FileSchemaRefreshStore.Operation previous = new FileSchemaRefreshStore.Operation();
            previous.setModel(new MetadataInstancesDto());
            previous.setPublishedModel(new MetadataInstancesDto());
            when(store.published(task.getId(), sibling)).thenReturn(previous);
            doCallRealMethod().when(transformSchemaService).getTransformParam(task, user, null, true);

            TransformerWsMessageDto parameters = transformSchemaService.getTransformParam(task, user, null, true);

            Assertions.assertSame(savedModel, parameters.getFileModelsByNode().get(savedNode.getId()));
            Assertions.assertSame(previous.getPublishedModel(), parameters.getFileModelsByNode().get(sibling.getId()));
            Assertions.assertFalse(parameters.getFileModelsByNode().containsKey(edited.getId()));
            Assertions.assertFalse(parameters.getMetadataInstancesDtoList().contains(staleModel));
            verify(store, never()).published(task.getId(), savedNode);
        }

        @Test
        void testGetTransformParamSimple(){
            TaskDto taskDto = new TaskDto();
            DAG dag = mock(DAG.class);
            taskDto.setDag(dag);
            taskDto.setId(new ObjectId());
            List<String> includes = new ArrayList<>();
            boolean allParam = true;
            doAnswer(invocation -> {
                Node.EventListener<Object> listener = invocation.getArgument(0);
                listener.schemaTransformResult("node1",null,new ArrayList<>());
                listener.onTransfer(null,null,new ArrayList<>(),"node1");
                return null;
            }).when(dag).addNodeEventListener(any());
            doCallRealMethod().when(transformSchemaService).getTransformParam(taskDto,user,includes,allParam);
            TransformerWsMessageDto actual = transformSchemaService.getTransformParam(taskDto, user, includes, allParam);
            verify(metadataTransformerService,new Times(1)).findAllDto(any(),any());
        }
        @Test
        void testGetTransformParamWithTableNode(){
            TaskDto taskDto = new TaskDto();
            DAG dag = mock(DAG.class);
            taskDto.setDag(dag);
            taskDto.setId(new ObjectId());
            UserDetail user = mock(UserDetail.class);
            List<String> includes = new ArrayList<>();
            boolean allParam = false;
            doNothing().when(dag).addNodeEventListener(any());
            List<Node> dagNodes = new ArrayList<>();
            Node node1 = new TableNode();
            List<DataSourceConnectionDto> dataSources = new ArrayList<>();
            DataSourceConnectionDto dataSourceConnectionDto = mock(DataSourceConnectionDto.class);
            when(dataSourceConnectionDto.getId()).thenReturn(new ObjectId());
            when(dataSourceConnectionDto.getDatabase_type()).thenReturn("mongodb");
            List<DataSourceDefinitionDto> definitionDtos = new ArrayList<>();
            DataSourceDefinitionDto dataSourceDefinitionDto = mock(DataSourceDefinitionDto.class);
            definitionDtos.add(dataSourceDefinitionDto);
            when(dataSourceDefinitionDto.getType()).thenReturn("mongodb");
            when(definitionService.getByDataSourceType(anyList(),any())).thenReturn(definitionDtos);
            when(metadataInstancesService.getQualifiedNameByNodeId(node1, user, dataSourceConnectionDto, dataSourceDefinitionDto, taskDto.getId().toHexString())).thenReturn("qualified_name");
            dataSources.add(dataSourceConnectionDto);
            Map<String, DataSourceConnectionDto> dataSourceMap = dataSources.stream().collect(Collectors.toMap(d -> d.getId().toHexString(), d -> d, (d1, d2) -> d1));
            node1.setDag(mock(DAG.class));
            for (String s : dataSourceMap.keySet()) {
                ((TableNode)node1).setConnectionId(s);
            }
            dagNodes.add(node1);
            List<String> connectionIds = dagNodes.stream().filter(n -> n instanceof DataParentNode).map(n -> ((DataParentNode) n).getConnectionId()).collect(Collectors.toList());
            Criteria idCriteria = Criteria.where("_id").in(connectionIds);
            Query query = new Query(idCriteria);
            when(dataSourceService.findAll(query)).thenReturn(dataSources);
            when(dag.getNodes()).thenReturn(dagNodes);
            doCallRealMethod().when(transformSchemaService).getTransformParam(taskDto,user,includes,allParam);
            transformSchemaService.getTransformParam(taskDto, user, includes, allParam);
            verify(metadataTransformerService,new Times(1)).findAllDto(any(),any());
        }
        @Test
        void testGetTransformParamWithDatabaseNode(){
            TaskDto taskDto = new TaskDto();
            DAG dag = mock(DAG.class);
            taskDto.setDag(dag);
            taskDto.setId(new ObjectId());
            List<String> includes = new ArrayList<>();
            boolean allParam = false;
            doNothing().when(dag).addNodeEventListener(any());
            List<Node> dagNodes = new ArrayList<>();
            Node node1 = new DatabaseNode();
            List<DataSourceConnectionDto> dataSources = new ArrayList<>();
            DataSourceConnectionDto dataSourceConnectionDto = mock(DataSourceConnectionDto.class);
            when(dataSourceConnectionDto.getId()).thenReturn(new ObjectId());
            when(dataSourceConnectionDto.getDatabase_type()).thenReturn("mongodb");
            List<DataSourceDefinitionDto> definitionDtos = new ArrayList<>();
            DataSourceDefinitionDto dataSourceDefinitionDto = mock(DataSourceDefinitionDto.class);
            definitionDtos.add(dataSourceDefinitionDto);
            when(dataSourceDefinitionDto.getType()).thenReturn("mongodb");
            when(definitionService.getByDataSourceType(anyList(),any())).thenReturn(definitionDtos);
            when(metadataInstancesService.getQualifiedNameByNodeId(node1, user, dataSourceConnectionDto, dataSourceDefinitionDto, taskDto.getId().toHexString())).thenReturn("qualified_name");
            dataSources.add(dataSourceConnectionDto);
            Map<String, DataSourceConnectionDto> dataSourceMap = dataSources.stream().collect(Collectors.toMap(d -> d.getId().toHexString(), d -> d, (d1, d2) -> d1));
            node1.setDag(mock(DAG.class));
            for (String s : dataSourceMap.keySet()) {
                ((DatabaseNode)node1).setConnectionId(s);
            }
            dagNodes.add(node1);
            List<String> connectionIds = dagNodes.stream().filter(n -> n instanceof DataParentNode).map(n -> ((DataParentNode) n).getConnectionId()).collect(Collectors.toList());
            Criteria idCriteria = Criteria.where("_id").in(connectionIds);
            Query query = new Query(idCriteria);
            when(dataSourceService.findAll(query)).thenReturn(dataSources);
            when(dag.getNodes()).thenReturn(dagNodes);
            doCallRealMethod().when(transformSchemaService).getTransformParam(taskDto,user,includes,allParam);
            transformSchemaService.getTransformParam(taskDto, user, includes, allParam);
            verify(metadataTransformerService,new Times(1)).findAllDto(any(),any());
        }
    }

    @Nested
    class SendTransformerTest {
        TransformerWsMessageDto wsMessageDto;
        TaskDto taskDto;
        Map<String, DataSourceDefinitionDto> definitionDtoMap;
        DataSourceDefinitionDto dataSourceDefinitionDto;
        List<Worker> availableAgent;
        Worker worker;

        Base64.Encoder encoder;

        @BeforeEach
        void init() {
            encoder = mock(Base64.Encoder.class);

            wsMessageDto = mock(TransformerWsMessageDto.class);
            taskDto = mock(TaskDto.class);
            when(wsMessageDto.getTaskDto()).thenReturn(taskDto);
            definitionDtoMap = new HashMap<>();
            dataSourceDefinitionDto = mock(DataSourceDefinitionDto.class);
            doNothing().when(dataSourceDefinitionDto).setProperties(null);
            definitionDtoMap.put("key", dataSourceDefinitionDto);
            when(wsMessageDto.getDefinitionDtoMap()).thenReturn(definitionDtoMap);

            when(taskDto.getAccessNodeType()).thenReturn(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());

            doNothing().when(messageQueueService).sendMessage(any(MessageQueueDto.class));
            doCallRealMethod().when(transformSchemaService).sendTransformer(wsMessageDto, user);
            worker = mock(Worker.class);
            availableAgent = new ArrayList<>();
            availableAgent.add(worker);
            when(worker.getProcessId()).thenReturn("id");
            when(agentGroupService.getProcessNodeListWithGroup(taskDto, user)).thenReturn(mock(List.class));
            when(workerService.findAvailableAgentByAccessNode(any(UserDetail.class), anyList())).thenReturn(availableAgent);
            when(workerService.findAvailableAgent(user)).thenReturn(availableAgent);
        }

        @Test
        void missingWorkerReportsFileDispatchFailure() {
            TableNode source = new TableNode();
            source.setDatabaseType("excel");
            DAG dag = mock(DAG.class);
            when(dag.getSourceNodes()).thenReturn(List.of(source));
            when(taskDto.getDag()).thenReturn(dag);
            availableAgent.clear();
            Assertions.assertThrows(IllegalStateException.class, () -> transformSchemaService.sendTransformer(wsMessageDto, user));
            verify(messageQueueService, never()).sendMessage(any(MessageQueueDto.class));
        }

        void assertVerify(int definitionDtoMapTimes,String json,
                          int setProperties, int getAccessNodeType,
                          int getProcessNodeListWithGroup,
                          int findAvailableAgentByAccessNode,
                          int findAvailableAgent,
                          int getProcessId) {
            when(encoder.encode(any(byte[].class))).thenReturn(new byte[0]);
            try(MockedStatic<JsonUtil> ju = mockStatic(JsonUtil.class);
                MockedStatic<GZIPUtil> gu = mockStatic(GZIPUtil.class);
                MockedStatic<Base64> b6 = mockStatic(Base64.class)) {
                ju.when(() -> JsonUtil.toJsonUseJackson(wsMessageDto)).thenReturn(json);
                gu.when(() -> GZIPUtil.gzip(any(byte[].class))).thenReturn(new byte[0]);
                b6.when(Base64::getEncoder).thenReturn(encoder);
                Assertions.assertDoesNotThrow(() -> transformSchemaService.sendTransformer(wsMessageDto, user));
                verify(wsMessageDto, times(1)).getTaskDto();
                verify(wsMessageDto, times(definitionDtoMapTimes)).getDefinitionDtoMap();
                verify(dataSourceDefinitionDto, times(setProperties * definitionDtoMap.size())).setProperties(null);
                verify(taskDto, times(getAccessNodeType)).getAccessNodeType();
                verify(agentGroupService, times(getProcessNodeListWithGroup)).getProcessNodeListWithGroup(taskDto, user);
                verify(workerService, times(findAvailableAgentByAccessNode)).findAvailableAgentByAccessNode(any(UserDetail.class), anyList());
                verify(workerService, times(findAvailableAgent)).findAvailableAgent(user);
                verify(worker, times(getProcessId)).getProcessId();
            }
        }

        @Test
        void testNormal() {
            assertVerify(1, "{}",
                    1, 2,
                    1,
                    1,
                    0,
                    1);
        }

        @Test
        void testTaskDtoIsNull() {
            when(wsMessageDto.getTaskDto()).thenReturn(null);
            assertVerify(0, "{}",
                    0, 0,
                    0,
                    0,
                    0,
                    0);
        }

        @Test
        void testDataSourceDefinitionMapIsNull() {
            when(wsMessageDto.getDefinitionDtoMap()).thenReturn(null);
            assertVerify(1, "{}",
                    0, 2,
                    1,
                    1,
                    0,
                    1);
        }

        @Test
        void testAccessNodeTypeIsBlank() {
            when(taskDto.getAccessNodeType()).thenReturn(null);
            assertVerify(1, "{}",
                    1, 1,
                    0,
                    0,
                    1,
                    1);
        }

        @Test
        void testAccessNodeTypeNotBlankButNotIsManually() {
            when(taskDto.getAccessNodeType()).thenReturn("accessNodeType");
            assertVerify(1, "{}",
                    1, 2,
                    0,
                    0,
                    1,
                    1);
        }

        @Test
        void testAvailableAgentIsEmpty() {
            when(workerService.findAvailableAgentByAccessNode(any(UserDetail.class), anyList())).thenReturn(null);
            assertVerify(1, "{}",
                    1, 2,
                    1,
                    1,
                    0,
                    0);
        }

        @Test
        void testWsMessageDtoJsonIsNull() {
            assertVerify(1, null,
                    1, 2,
                    1,
                    1,
                    0,
                    1);
        }
    }

    @Nested
    class TransformSchemaTest {
        TaskDto taskDto;
        DAG dag;
        List<Node> targets;
        TableNode target;
        CacheNode cacheNode;
        ObjectId taskId;
        @BeforeEach
        void init() {
            taskId = mock(ObjectId.class);
            target = mock(TableNode.class);
            when(target.getType()).thenReturn(NodeEnum.database.name());
            when(target.getNeedDynamicTableName()).thenReturn(true);
            targets = new ArrayList<>();
            targets.add(target);
            cacheNode = mock(CacheNode.class);
            when(cacheNode.getType()).thenReturn(NodeEnum.mem_cache.name());
            targets.add(cacheNode);

            taskDto = mock(TaskDto.class);
            dag = mock(DAG.class);
            when(taskDto.getDag()).thenReturn(dag);
            when(dag.getTargets()).thenReturn(targets);
            when(taskDto.getId()).thenReturn(taskId);
            when(taskDto.getSyncType()).thenReturn(TaskDto.SYNC_TYPE_SYNC);
        }
        @Test
        void testTransformSchema() {
            TransformerWsMessageDto transformParam = new TransformerWsMessageDto();
            transformParam.setMetadataInstancesDtoList(new ArrayList<>());
            transformParam.setOptions(mock(DAG.Options.class));
            doCallRealMethod().when(transformSchemaService).transformSchema(taskDto, transformParam, false, user);
            transformSchemaService.transformSchema(taskDto, transformParam, false, user);
            verify(taskService).update(Query.query(Criteria.where("_id").is(taskDto.getId())), Update.update("transformUuid", transformParam.getOptions().getUuid()).set("transformed", false));
        }

        @Nested
        class TransformSchemaBeforeDynamicTableNameTest {
            @BeforeEach
            void init() {
                doNothing().when(transformSchemaService).transformSchemaAndUpdateTask(taskDto, user);
                doCallRealMethod().when(transformSchemaService).transformSchemaBeforeDynamicTableName(taskDto, user);
            }

            @Test
            void testNormal() {
                transformSchemaService.transformSchemaBeforeDynamicTableName(taskDto, user);
                verify(taskDto).getSyncType();
                verify(taskDto).getDag();
                verify(dag).getTargets();
                verify(target).getNeedDynamicTableName();
                verify(transformSchemaService).transformSchemaAndUpdateTask(taskDto, user);
            }
            @Test
            void testTaskNotSync() {
                when(taskDto.getSyncType()).thenReturn(TaskDto.SYNC_TYPE_MIGRATE);
                transformSchemaService.transformSchemaBeforeDynamicTableName(taskDto, user);
                verify(taskDto).getSyncType();
                verify(taskDto, times(0)).getDag();
                verify(dag, times(0)).getTargets();
                verify(target, times(0)).getNeedDynamicTableName();
                verify(transformSchemaService, times(0)).transformSchemaAndUpdateTask(taskDto, user);
            }
            @Test
            void testNotNeedDynamicTableName() {
                when(target.getNeedDynamicTableName()).thenReturn(false);
                transformSchemaService.transformSchemaBeforeDynamicTableName(taskDto, user);
                verify(taskDto).getSyncType();
                verify(taskDto).getDag();
                verify(dag).getTargets();
                verify(target).getNeedDynamicTableName();
                verify(transformSchemaService, times(0)).transformSchemaAndUpdateTask(taskDto, user);
            }
        }

        @Nested
        class TransformSchemaAndUpdateTaskTest {

            @BeforeEach
            void init() {
                when(dag.getNodes()).thenReturn(targets);
                doNothing().when(transformSchemaService).transformSchema(dag, user, taskId);
                doCallRealMethod().when(transformSchemaService).transformSchemaAndUpdateTask(taskDto, user);
                when(taskService.updateById(any(ObjectId.class), any(Update.class), any(UserDetail.class))).thenReturn(mock(UpdateResult.class));
            }

            @Test
            void testNormal() {
                transformSchemaService.transformSchemaAndUpdateTask(taskDto, user);
                verify(taskDto).getDag();
                verify(taskDto).getId();
                verify(transformSchemaService).transformSchema(dag, user, taskId);
                verify(dag).getNodes();
                verify(target).getType();
                verify(cacheNode).getType();
                verify(taskService, times(0)).updateById(any(ObjectId.class), any(Update.class), any(UserDetail.class));
            }

            @Test
            void testContainsJs() {
                when(cacheNode.getType()).thenReturn(NodeEnum.join_processor.name());
                transformSchemaService.transformSchemaAndUpdateTask(taskDto, user);
                verify(taskDto).getDag();
                verify(taskDto).getId();
                verify(transformSchemaService).transformSchema(dag, user, taskId);
                verify(dag).getNodes();
                verify(target).getType();
                verify(cacheNode).getType();
                verify(taskService).updateById(any(ObjectId.class), any(Update.class), any(UserDetail.class));
            }
        }
        @Nested
        class getLogCollectorMetadataInstancesDtoTest{
            @Test
            void testMain(){
                DAG dag1 = mock(DAG.class);
                List<Node> nodes = new ArrayList<>();
                LogCollectorNode logCollectorNode = new LogCollectorNode();
                logCollectorNode.setId("LogCollectorNode");
                Map<String, LogCollecotrConnConfig> connConfigMap = new HashMap<>();
                LogCollecotrConnConfig logCollecotrConnConfig1 = new LogCollecotrConnConfig();
                logCollecotrConnConfig1.setConnectionId("c_1");
                logCollecotrConnConfig1.setTableNames(Arrays.asList("test1"));
                LogCollecotrConnConfig logCollecotrConnConfig2 = new LogCollecotrConnConfig();
                logCollecotrConnConfig2.setConnectionId("c_2");
                logCollecotrConnConfig2.setTableNames(Arrays.asList("test2"));
                connConfigMap.put("c_1",logCollecotrConnConfig1);
                connConfigMap.put("c_2",logCollecotrConnConfig2);
                logCollectorNode.setLogCollectorConnConfigs(connConfigMap);
                nodes.add(logCollectorNode);
                when(dag1.getNodes()).thenReturn(nodes);
                MetadataInstancesDto metadataInstancesDto1 = new MetadataInstancesDto();
                metadataInstancesDto1.setSourceType(SourceTypeEnum.VIRTUAL.name());
                metadataInstancesDto1.setNodeId("LogCollectorNode");
                metadataInstancesDto1.setOriginalName("name1");
                metadataInstancesDto1.setQualifiedName("test1");
                metadataInstancesDto1.setMetaType("table");
                MetadataInstancesDto metadataInstancesDto2 = new MetadataInstancesDto();
                metadataInstancesDto2.setSourceType(SourceTypeEnum.VIRTUAL.name());
                metadataInstancesDto2.setNodeId("test");
                metadataInstancesDto2.setOriginalName("name2");
                metadataInstancesDto2.setQualifiedName("test2");
                metadataInstancesDto2.setMetaType("table");
                Map<String,String> logMap = new HashMap<>();
                logMap.put("c_1","name1");
                logMap.put("c_2","name1");
                when(metadataInstancesService.findKVByNode("LogCollectorNode")).thenReturn(logMap);
                when(metadataInstancesService.findAllDto(any(),any())).thenReturn(Arrays.asList(metadataInstancesDto1,metadataInstancesDto2));
                List<MetadataInstancesDto> result = new ArrayList<>();
                UserDetail userDetail = mock(UserDetail.class);
                doCallRealMethod().when(transformSchemaService).getLogCollectorMetadataInstancesDto(dag1,userDetail,result);
                transformSchemaService.getLogCollectorMetadataInstancesDto(dag1,userDetail,result);
                Assertions.assertEquals(2,result.size());
            }

            @Test
            void testLogKvIsEmpty(){
                DAG dag1 = mock(DAG.class);
                List<Node> nodes = new ArrayList<>();
                LogCollectorNode logCollectorNode = new LogCollectorNode();
                logCollectorNode.setId("LogCollectorNode");
                Map<String, LogCollecotrConnConfig> connConfigMap = new HashMap<>();
                LogCollecotrConnConfig logCollecotrConnConfig1 = new LogCollecotrConnConfig();
                logCollecotrConnConfig1.setConnectionId("c_1");
                logCollecotrConnConfig1.setTableNames(Arrays.asList("test1"));
                LogCollecotrConnConfig logCollecotrConnConfig2 = new LogCollecotrConnConfig();
                logCollecotrConnConfig2.setConnectionId("c_2");
                logCollecotrConnConfig2.setTableNames(Arrays.asList("test2"));
                connConfigMap.put("c_1",logCollecotrConnConfig1);
                connConfigMap.put("c_2",logCollecotrConnConfig2);
                logCollectorNode.setLogCollectorConnConfigs(connConfigMap);
                nodes.add(logCollectorNode);
                when(dag1.getNodes()).thenReturn(nodes);
                Map<String,String> logMap = new HashMap<>();
                when(metadataInstancesService.findKVByNode("LogCollectorNode")).thenReturn(logMap);
                List<MetadataInstancesDto> result = new ArrayList<>();
                UserDetail userDetail = mock(UserDetail.class);
                doCallRealMethod().when(transformSchemaService).getLogCollectorMetadataInstancesDto(dag1,userDetail,result);
                transformSchemaService.getLogCollectorMetadataInstancesDto(dag1,userDetail,result);
                Assertions.assertEquals(0,result.size());
            }
        }

        @Test
        void testConnConfigMapIsNull(){
            DAG dag1 = mock(DAG.class);
            List<Node> nodes = new ArrayList<>();
            LogCollectorNode logCollectorNode = new LogCollectorNode();
            logCollectorNode.setId("LogCollectorNode");
            logCollectorNode.setConnectionIds(Arrays.asList("c_1"));
            logCollectorNode.setTableNames(Arrays.asList("test1"));
            nodes.add(logCollectorNode);
            when(dag1.getNodes()).thenReturn(nodes);
            MetadataInstancesDto metadataInstancesDto1 = new MetadataInstancesDto();
            metadataInstancesDto1.setSourceType(SourceTypeEnum.VIRTUAL.name());
            metadataInstancesDto1.setNodeId("LogCollectorNode");
            metadataInstancesDto1.setOriginalName("name1");
            metadataInstancesDto1.setQualifiedName("test1");
            metadataInstancesDto1.setMetaType("table");
            when(metadataInstancesService.findAllDto(any(),any())).thenReturn(Arrays.asList(metadataInstancesDto1));
            List<MetadataInstancesDto> result = new ArrayList<>();
            UserDetail userDetail = mock(UserDetail.class);
            doCallRealMethod().when(transformSchemaService).getLogCollectorMetadataInstancesDto(dag1,userDetail,result);
            transformSchemaService.getLogCollectorMetadataInstancesDto(dag1,userDetail,result);
            Assertions.assertEquals(0,result.size());
        }
    }
    @Nested
    class GetTableNodeSameMetadataInstancesTest{
        @Test
        void test_main(){
            TaskDto taskDto = new TaskDto();
            taskDto.setId(new ObjectId());
            DAG dag = mock(DAG.class);
            List<Node> nodes = new ArrayList<>();
            TableNode tableNode1 = new TableNode();
            tableNode1.setId("tableNode1");
            TableNode tableNode2 = new TableNode();
            tableNode2.setId("tableNode2");
            nodes.add(tableNode1);
            nodes.add(tableNode2);
            when(dag.getSourceNodes()).thenReturn(nodes);
            when(metadataInstancesService.getQualifiedNameByNodeId(any(),any(),any(),any(),any())).thenReturn("test");
            taskDto.setDag(dag);
            doCallRealMethod().when(transformSchemaService).getTableNodeSameMetadataInstances(any(),any());
            Map<String,List<String>> result = transformSchemaService.getTableNodeSameMetadataInstances(taskDto,mock(UserDetail.class));
            result.get("test").forEach(s -> Assertions.assertTrue(s.equals("tableNode1") || s.equals("tableNode2")));
        }

        @Test
        void test_tableNodeIsEmpty(){
            TaskDto taskDto = new TaskDto();
            taskDto.setId(new ObjectId());
            DAG dag = mock(DAG.class);
            List<Node> nodes = new ArrayList<>();
            DatabaseNode databaseNode = new DatabaseNode();
            nodes.add(databaseNode);
            when(dag.getSourceNodes()).thenReturn(nodes);
            when(metadataInstancesService.getQualifiedNameByNodeId(any(),any(),any(),any(),any())).thenReturn("test");
            taskDto.setDag(dag);
            doCallRealMethod().when(transformSchemaService).getTableNodeSameMetadataInstances(any(),any());
            Map<String,List<String>> result = transformSchemaService.getTableNodeSameMetadataInstances(taskDto,mock(UserDetail.class));
            Assertions.assertEquals(0,result.size());
        }

    }

    @Nested
    class transformerResultTest {
        UserDetail user;
        TransformerWsMessageResult result;
        boolean saveHistory;
        LdpService ldpService;
        @BeforeEach
        void beforeEach() {
            user = mock(UserDetail.class);
            result = mock(TransformerWsMessageResult.class);
            saveHistory = true;
            ldpService = mock(LdpService.class);
            ReflectionTestUtils.setField(transformSchemaService, "ldpService", ldpService);
        }
        @Test
        void testTransformerResultSimple() {
            List<String> batchRemoveMetaDataList = new ArrayList<>();
            batchRemoveMetaDataList.add("T_mongodb_io_tapdata_1_0-SNAPSHOT_TEST_63468098c87faf3ba64fece0");
            when(result.getBatchRemoveMetaDataList()).thenReturn(batchRemoveMetaDataList);
            when(result.getTaskId()).thenReturn("6720c4a18c6b586b9e1b493b");
            when(taskService.checkExistById(any(ObjectId.class), eq("transformUuid"), eq("dag"))).thenReturn(mock(TaskDto.class));
            doCallRealMethod().when(transformSchemaService).transformerResult(user, result, saveHistory);
            transformSchemaService.transformerResult(user, result, saveHistory);
            verify(ldpService, new Times(1)).afterLdpTask(anyString(), any(UserDetail.class));
        }

        @Test
        void failedFileReloadCallbackReleasesTheOrdinaryClaimWithoutPublishingModels() {
            ObjectId taskId = new ObjectId();
            DAG dag = mock(DAG.class);
            TableNode source = new TableNode();
            source.setDatabaseType("csv");
            when(dag.getSourceNodes()).thenReturn(List.of(source));
            TaskDto task = new TaskDto();
            task.setDag(dag);
            FileSchemaRefreshStore store = mock(FileSchemaRefreshStore.class);
            ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
            when(taskService.checkExistById(taskId, "transformUuid", "dag")).thenReturn(task);
            when(result.getTaskId()).thenReturn(taskId.toHexString());
            when(result.getTransformUuid()).thenReturn("1002");
            when(result.getTransformSchema()).thenReturn(Map.of(taskId.toHexString(),
                    List.of(new Message("error", "file reload failed", null, null))));
            doCallRealMethod().when(transformSchemaService).transformerResult(user, result, false);

            transformSchemaService.transformerResult(user, result, false);

            verify(store).finishOrdinaryTransform(taskId, "1002");
            verifyNoMoreInteractions(store);
            verifyNoInteractions(metadataInstancesService, ldpService);
        }

        @Test
        void fileRefreshCallbackMustMatchItsOperationTaskAndTransform() {
            ObjectId taskId = new ObjectId();
            FileSchemaRefreshStore store = mock(FileSchemaRefreshStore.class);
            ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
            when(taskService.checkExistById(taskId, "transformUuid", "dag")).thenReturn(new TaskDto());
            when(result.getTaskId()).thenReturn(taskId.toHexString());
            when(result.getFileRefreshOperationId()).thenReturn("operation");
            when(result.getTransformUuid()).thenReturn("1002");
            doCallRealMethod().when(transformSchemaService).transformerResult(user, result, false);

            FileSchemaRefreshStore.Operation operation = new FileSchemaRefreshStore.Operation();
            operation.setState("RUNNING");
            operation.setTaskId(new ObjectId());
            operation.setTransformId("1002");
            when(store.find("operation")).thenReturn(operation);

            transformSchemaService.transformerResult(user, result, false);
            operation.setTaskId(taskId);
            operation.setTransformId("1001");
            transformSchemaService.transformerResult(user, result, false);
            verify(store, times(2)).find("operation");
            verifyNoMoreInteractions(store);
            verifyNoInteractions(ldpService);

            operation.setTransformId("1002");
            transformSchemaService.transformerResult(user, result, false);
            verify(store).stop(operation, "FAILED", "TRANSFORM_FAILED");
        }

        @ParameterizedTest
        @ValueSource(strings = {"ordinary", "history", "history-v2"})
        void skippedOrdinaryFileResultDoesNotUpdateLdpOrDag(String callback) {
            ObjectId taskId = new ObjectId();
            DAG dag = mock(DAG.class);
            TableNode source = new TableNode();
            source.setDatabaseType("csv");
            when(dag.getSourceNodes()).thenReturn(List.of(source));
            TaskDto task = new TaskDto();
            task.setDag(dag);
            FileSchemaRefreshStore store = mock(FileSchemaRefreshStore.class);
            ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
            when(taskService.checkExistById(taskId, "transformUuid", "dag")).thenReturn(task);
            when(result.getTaskId()).thenReturn(taskId.toHexString());
            when(result.getTransformUuid()).thenReturn("1002");
            if ("history-v2".equals(callback)) {
                Runnable saveLegacyDag = mock(Runnable.class);
                doCallRealMethod().when(transformSchemaService).transformerResultWithHistoryV2(user, result, saveLegacyDag);
                transformSchemaService.transformerResultWithHistoryV2(user, result, saveLegacyDag);
                verifyNoInteractions(saveLegacyDag);
            } else {
                boolean withHistory = "history".equals(callback);
                doCallRealMethod().when(transformSchemaService).transformerResult(user, result, withHistory);
                transformSchemaService.transformerResult(user, result, withHistory);
            }

            verify(store).publishOrdinary(eq(taskId), eq("1002"), any(Runnable.class));
            verifyNoInteractions(ldpService);
            verify(taskService, never()).updateDag(any(), any(), anyBoolean());
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void lateRefreshReportsTimeout(boolean expiresDuringPublication) {
            ObjectId taskId = new ObjectId();
            FileSchemaRefreshStore store = mock(FileSchemaRefreshStore.class);
            ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
            when(taskService.checkExistById(taskId, "transformUuid", "dag")).thenReturn(new TaskDto());
            when(result.getTaskId()).thenReturn(taskId.toHexString());
            when(result.getFileRefreshOperationId()).thenReturn("operation");
            when(result.getTransformUuid()).thenReturn("1002");
            when(result.getTransformedFileNodes()).thenReturn(List.of("source"));
            doCallRealMethod().when(transformSchemaService).transformerResult(user, result, false);

            FileSchemaRefreshStore.Operation operation = new FileSchemaRefreshStore.Operation();
            operation.setState("RUNNING");
            operation.setTaskId(taskId);
            operation.setNodeId("source");
            operation.setTransformId("1002");
            operation.setDeadline(expiresDuringPublication ? new Date(Long.MAX_VALUE) : new Date(0));
            when(store.find("operation")).thenReturn(operation);
            if (expiresDuringPublication) {
                doAnswer(invocation -> {
                    operation.setDeadline(new Date(0));
                    return false;
                }).when(store).publish(eq(operation), any());
            }

            transformSchemaService.transformerResult(user, result, false);

            verify(store, times(expiresDuringPublication ? 1 : 0)).publish(eq(operation), any());
            verify(store).stop(operation, "FAILED", "REFRESH_TIMEOUT");
            verifyNoInteractions(ldpService);
        }

        @ParameterizedTest
        @ValueSource(strings = {"insert", "update", "remove"})
        void runtimeHistoryDeltaWithoutTransformIdKeepsTheSavedDag(String kind) {
            ObjectId id = new ObjectId();
            TableNode source = new TableNode();
            source.setDatabaseType("excel");
            DAG savedDag = mock(DAG.class);
            when(savedDag.getSourceNodes()).thenReturn(List.of(source));
            TaskDto saved = new TaskDto();
            saved.setId(id);
            saved.setDag(savedDag);
            when(taskService.checkExistById(id, "transformUuid", "dag")).thenReturn(saved);
            when(taskService.checkExistById(id, "dag")).thenReturn(saved);
            FileSchemaRefreshStore store = mock(FileSchemaRefreshStore.class);
            ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
            doAnswer(call -> {
                call.<Runnable>getArgument(1).run();
                return null;
            }).when(store).publishRuntimeDdl(eq(id), any());
            TransformerWsMessageResult delta = new TransformerWsMessageResult();
            delta.setTaskId(id.toHexString());
            delta.setDag(mock(DAG.class));
            delta.setTransformSchema(new HashMap<>());
            delta.setBatchInsertMetaDataList(new ArrayList<>());
            delta.setBatchMetadataUpdateMap(new HashMap<>());
            delta.setBatchRemoveMetaDataList(new ArrayList<>());
            switch (kind) {
                case "insert" -> delta.getBatchInsertMetaDataList().add(new MetadataInstancesDto());
                case "update" -> delta.getBatchMetadataUpdateMap().put("table", new MetadataInstancesDto());
                case "remove" -> delta.getBatchRemoveMetaDataList().add("table");
            }

            doCallRealMethod().when(transformSchemaService).transformerResult(user, delta, false);
            transformSchemaService.transformerResult(user, delta, false);
            verifyNoInteractions(store, metadataInstancesService, ldpService);
            Runnable saveLegacyDag = mock(Runnable.class);
            doCallRealMethod().when(transformSchemaService).transformerResultWithHistoryV2(user, delta, saveLegacyDag);
            transformSchemaService.transformerResultWithHistoryV2(user, delta, saveLegacyDag);
            verifyNoInteractions(saveLegacyDag);

            verify(store).publishRuntimeDdl(eq(id), any());
            verifyNoMoreInteractions(store);
            verify(metadataInstancesService).bulkSave(delta.getBatchInsertMetaDataList(),
                    delta.getBatchMetadataUpdateMap(), user, true, id.toHexString(), null);
            if ("remove".equals(kind)) {
                verify(metadataInstancesService).deleteAll(any(Query.class), eq(user));
                Assertions.assertTrue(delta.getBatchRemoveMetaDataList().contains("table_" + id.toHexString()));
            }
            verify(taskService).updateDag(same(saved), eq(user), eq(true));
            verify(ldpService).afterLdpTask(id.toHexString(), user);
        }

        @Test
        void fileHistoryPublicationUsesTheCurrentTransformVersion() {
            ObjectId taskId = new ObjectId();
            DAG dag = mock(DAG.class);
            TableNode source = new TableNode();
            source.setDatabaseType("csv");
            when(dag.getSourceNodes()).thenReturn(List.of(source));
            TaskDto task = new TaskDto();
            task.setDag(dag);
            FileSchemaRefreshStore store = mock(FileSchemaRefreshStore.class);
            ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", store);
            when(taskService.checkExistById(taskId, "transformUuid", "dag")).thenReturn(task);
            when(result.getTaskId()).thenReturn(taskId.toHexString());
            when(result.getTransformUuid()).thenReturn("1002");
            doAnswer(invocation -> {
                invocation.<Runnable>getArgument(2).run();
                return true;
            }).when(store).publishOrdinary(eq(taskId), eq("1002"), any(Runnable.class));
            Runnable saveLegacyDag = mock(Runnable.class);
            doCallRealMethod().when(transformSchemaService).transformerResultWithHistoryV2(user, result, saveLegacyDag);
            transformSchemaService.transformerResultWithHistoryV2(user, result, saveLegacyDag);
            verifyNoInteractions(saveLegacyDag);

            verify(metadataInstancesService).bulkSave(any(), any(), eq(user), eq(false),
                    eq(taskId.toHexString()), eq("1002"));
            verify(taskService, never()).updateDag(any(), any(), anyBoolean());
            verify(ldpService).afterLdpTask(taskId.toHexString(), user);
        }

        @Test
        void testTransformerResultWithTransformUuid() {
            List<String> batchRemoveMetaDataList = new ArrayList<>();
            batchRemoveMetaDataList.add("T_mongodb_io_tapdata_1_0-SNAPSHOT_TEST_63468098c87faf3ba64fece0");
            when(result.getBatchRemoveMetaDataList()).thenReturn(batchRemoveMetaDataList);
            when(result.getTaskId()).thenReturn("6720c4a18c6b586b9e1b493b");
            when(result.getTransformUuid()).thenReturn("6720c4a18c6b586b9e1b493b");
            when(taskService.checkExistById(any(ObjectId.class), eq("transformUuid"), eq("dag"))).thenReturn(mock(TaskDto.class));
            doCallRealMethod().when(transformSchemaService).transformerResult(user, result, saveHistory);
            transformSchemaService.transformerResult(user, result, saveHistory);
            verify(ldpService, new Times(1)).afterLdpTask(anyString(), any(UserDetail.class));
        }

        @Test
        void staleDatabaseEditVersionIsBlockedAtEntryClaimAndResultPersistence() {
            ObjectId taskId = new ObjectId();
            DAG dagV2 = mock(DAG.class);
            when(dagV2.getSourceNodes()).thenReturn(List.of());
            TaskDto currentV3 = new TaskDto();
            currentV3.setId(taskId);
            currentV3.setEditVersion("v3");
            currentV3.setTransformUuid("2000");

            // 1. Entry guard skips stale editVersion before touching DB or transforming
            when(taskService.checkExistById(taskId)).thenReturn(currentV3);
            doCallRealMethod().when(transformSchemaService).transformSchema(dagV2, user, taskId, "v2");
            transformSchemaService.transformSchema(dagV2, user, taskId, "v2");
            verify(taskService, never()).update(any(Query.class), any(Update.class));
            verify(dagV2, never()).transformSchema(any(), any(), any());

            // 2. Claim guard skips when conditional update matches 0 docs
            TaskDto taskAtV2 = new TaskDto();
            taskAtV2.setId(taskId);
            taskAtV2.setEditVersion("v2");
            taskAtV2.setDag(dagV2);
            TransformerWsMessageDto param = new TransformerWsMessageDto();
            DAG.Options options = new DAG.Options();
            options.setUuid("3000");
            param.setOptions(options);
            when(taskService.checkExistById(taskId)).thenReturn(taskAtV2);
            when(transformSchemaService.getTransformParam(taskAtV2, user)).thenReturn(param);
            when(taskService.update(any(Query.class), any(Update.class))).thenReturn(UpdateResult.acknowledged(0, 0L, null));
            transformSchemaService.transformSchema(dagV2, user, taskId, "v2");
            var claimQueryCaptor = org.mockito.ArgumentCaptor.forClass(Query.class);
            verify(taskService).update(claimQueryCaptor.capture(), any(Update.class));
            Assertions.assertEquals("v2", claimQueryCaptor.getValue().getQueryObject().get("editVersion"));
            verify(dagV2, never()).transformSchema(any(), any(), any());

            // 3. Result guard rejects stale editVersion even with higher transformUuid
            TransformerWsMessageResult staleResult = new TransformerWsMessageResult();
            staleResult.setTaskId(taskId.toHexString());
            staleResult.setTransformUuid("9999");
            staleResult.setEditVersion("v2");
            staleResult.setDag(dagV2);
            when(taskService.checkExistById(taskId, "transformUuid", "dag", "editVersion")).thenReturn(currentV3);
            doCallRealMethod().when(transformSchemaService).transformerResult(user, staleResult, false);
            transformSchemaService.transformerResult(user, staleResult, false);
            verifyNoInteractions(metadataInstancesService, ldpService);

            // 4. Matching editVersion includes editVersion condition on final task update
            TransformerWsMessageResult freshResult = new TransformerWsMessageResult();
            freshResult.setTaskId(taskId.toHexString());
            freshResult.setTransformUuid("9999");
            freshResult.setEditVersion("v3");
            freshResult.setDag(dagV2);
            doCallRealMethod().when(transformSchemaService).transformerResult(user, freshResult, false);
            transformSchemaService.transformerResult(user, freshResult, false);
            var persistQueryCaptor = org.mockito.ArgumentCaptor.forClass(Query.class);
            verify(taskService, times(2)).update(persistQueryCaptor.capture(), any(Update.class));
            List<?> andClauses = persistQueryCaptor.getAllValues().get(1).getQueryObject().getList("$and", Object.class);
            Assertions.assertNotNull(andClauses);
            Assertions.assertEquals("v3", ((org.bson.Document) andClauses.get(0)).getString("editVersion"));
        }
    }

}
