package com.tapdata.tm.task.controller;

import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.base.DataPermissionAction;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.schema.TransformerWsMessageResult;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.DataPermissionHelperImpl;
import com.tapdata.tm.permissions.IDataPermissionHelper;
import com.tapdata.tm.permissions.service.DataPermissionService;
import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.repository.TaskRepository;
import com.tapdata.tm.task.service.FileSchemaRefreshStore;
import com.tapdata.tm.task.service.LdpService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.task.service.TaskUpdateDagService;
import com.tapdata.tm.task.service.TransformSchemaService;
import com.tapdata.tm.utils.GZIPUtil;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class TaskControllerTransformerHistoryTest {
    private final ObjectId id = new ObjectId();
    private final String role = new ObjectId().toHexString();
    private final UserDetail user = new UserDetail(new ObjectId().toHexString(), "tenant", "editor", "", List.of());
    private final TaskEntity task = new TaskEntity();
    private final TransformerWsMessageResult result = new TransformerWsMessageResult();
    private final TaskRepository repository = mock(TaskRepository.class);
    private final TaskUpdateDagService dagWriter = mock(TaskUpdateDagService.class);
    private final MetadataInstancesService metadata = mock(MetadataInstancesService.class);
    private final LdpService ldp = mock(LdpService.class);
    private final TaskController controller = spy(new TaskController());
    private final TaskServiceImpl tasks = new TaskServiceImpl(repository);
    private final TransformSchemaService transforms = new TransformSchemaService(
            null, metadata, tasks, null, null, null, null, null, null, null, ldp);
    private IDataPermissionHelper originalHelper;
    private MockedStatic<DataPermissionService> permissions;

    @BeforeEach
    void setUp() {
        originalHelper = (IDataPermissionHelper) ReflectionTestUtils.getField(DataPermissionHelper.class, "iDataPermissionHelper");
        new DataPermissionHelper(new DataPermissionHelperImpl());
        permissions = mockStatic(DataPermissionService.class);
        var roles = mock(DataPermissionService.class);
        permissions.when(DataPermissionService::getInstance).thenReturn(roles);
        permissions.when(DataPermissionService::isCloud).thenReturn(false);
        when(roles.getRoleIds(user.getUserId())).thenReturn(Set.of(role));
        task.setId(id);
        task.setUserId(new ObjectId().toHexString());
        task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        task.setTransformUuid("11");
        task.setPermissions(List.of(new DataPermissionAction("Role", role, Set.of("Edit"))));
        when(repository.findById(eq(id), any(Field.class))).thenReturn(Optional.of(task));
        when(repository.findById(id, user)).thenReturn(Optional.of(task));
        when(repository.findOne(any(Query.class))).thenReturn(Optional.of(task));
        ReflectionTestUtils.setField(tasks, "taskUpdateDagService", dagWriter);
        ReflectionTestUtils.setField(tasks, "transformSchemaService", transforms);
        controller.setTaskService(tasks);
        controller.setTransformSchemaService(transforms);
        doReturn(user).when(controller).getLoginUser();
        result.setTaskId(id.toHexString());
        result.setTransformUuid("12");
        result.setDag(DAG.build(new Dag(List.of(), List.of())));
    }

    @AfterEach
    void restorePermissions() {
        new DataPermissionHelper(originalHelper);
        permissions.close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectsStoredShareCacheBeforeAnyHistoryWrites(boolean compressed) {
        task.setSyncType(TaskDto.SYNC_TYPE_MEM_CACHE);
        when(repository.count(any(Query.class), same(user))).thenReturn(1L);
        String payload = encode();
        var error = assertThrows(BizException.class, () -> {
            if (compressed) controller.transformerResultHistory(payload);
            else controller.transformerResultHistory(result);
        });
        assertEquals("Task.ShareCacheUseDedicatedUpdate", error.getErrorCode());
        assertNoWrites();
    }

    @Test
    void skippedFileRefreshDoesNotFallThroughToLegacyDagHistory() {
        FileSchemaRefreshStore store = mock(FileSchemaRefreshStore.class);
        ReflectionTestUtils.setField(transforms, "fileSchemaRefreshStore", store);
        result.setFileRefreshOperationId("expired");
        controller.transformerResultHistory(encode());
        verify(store).find("expired");
        assertNoWrites();
    }

    @Test
    void rejectsIncomingCacheNodeBeforeAnyHistoryWrites() {
        DAG dag = mock(DAG.class);
        when(dag.getNodes()).thenReturn(List.of(new CacheNode()));
        result.setDag(dag);
        var error = assertThrows(BizException.class, () -> controller.transformerResultHistory(result));
        assertEquals("Task.ShareCacheUseDedicatedUpdate", error.getErrorCode());
        assertNoWrites();
    }

    @ParameterizedTest
    @ValueSource(strings = {TaskDto.SYNC_TYPE_SYNC, TaskDto.SYNC_TYPE_MIGRATE})
    void collaboratorWithEditCanSaveOrdinaryTasks(String syncType) {
        task.setSyncType(syncType);
        TaskDto input = new TaskDto();
        input.setId(id);
        input.setDag(result.getDag());
        controller.updateDag(input);
        controller.updateDagAndHistory(input);
        controller.updateNode(id.toHexString(), "node", "{\"name\":\"updated\"}");
        controller.transformerResultHistory(encode());
        verify(dagWriter).updateDag(same(input), any(), same(user), eq(false));
        verify(dagWriter).updateDag(same(input), any(), same(user), eq(true));
        verify(dagWriter, times(2)).updateDag(any(), any(), same(user), eq(true));
        verify(repository).update(any(Query.class), any(Update.class), same(user));
        verify(metadata).bulkSave(any(), any(), same(user), eq(true), eq(id.toHexString()), eq("12"));
        verify(repository).update(any(Query.class), any(Update.class));
    }

    @Test
    void legacyHistorySavesMetadataWithoutAddingADagHistory() {
        controller.transformerResultHistory(result);
        verify(metadata).bulkSave(any(), any(), same(user), eq(true), eq(id.toHexString()), eq("12"));
        verify(repository).update(any(Query.class), any(Update.class));
        verifyNoInteractions(dagWriter);
    }

    @ParameterizedTest
    @ValueSource(strings = {TaskDto.SYNC_TYPE_SYNC, TaskDto.SYNC_TYPE_MIGRATE})
    void agentOwnerCanSaveWithoutAnExplicitRoleGrant(String syncType) {
        task.setSyncType(syncType);
        task.setUserId(user.getUserId());
        task.setPermissions(List.of());
        user.setAuthType(AuthType.ACCESS_CODE.getValue());
        controller.transformerResultHistory(encode());
        verify(dagWriter).updateDag(any(), any(), same(user), eq(true));
        verify(repository).update(any(Query.class), any(Update.class));
    }

    @Test
    void engineAndInternalResultsRetainUuidOrderingWithoutSavingHistory() {
        task.setSyncType(TaskDto.SYNC_TYPE_MEM_CACHE);
        user.setAuthType(AuthType.ACCESS_CODE.getValue());
        when(repository.count(any(Query.class), same(user))).thenReturn(1L);
        result.setTransformUuid("10");
        controller.transformerResult(encode());
        assertNoWrites();

        result.setTransformUuid("12");
        controller.transformerResult(encode());
        controller.transformerResult(result);
        transforms.transformerResult(user, result);
        verify(metadata, times(3)).bulkSave(any(), any(), same(user), eq(false), eq(id.toHexString()), eq("12"));
        verify(repository, times(3)).update(any(Query.class), any(Update.class));
        verifyNoInteractions(dagWriter);
    }

    private void assertNoWrites() {
        verifyNoInteractions(metadata, dagWriter, ldp);
        verify(repository, never()).update(any(Query.class), any(Update.class));
        verify(repository, never()).update(any(Query.class), any(Update.class), any(UserDetail.class));
    }

    private String encode() {
        byte[] json = JsonUtil.toJsonUseJackson(result).getBytes(StandardCharsets.UTF_8);
        return JsonUtil.toJson(Base64.getEncoder().encodeToString(GZIPUtil.gzip(json)));
    }
}
