package com.tapdata.tm.task.service;

import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceServiceImpl;
import com.tapdata.tm.externalStorage.service.ExternalStorageService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.task.controller.CacheTaskController;
import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.param.SaveShareCacheParam;
import com.tapdata.tm.task.repository.TaskRepository;
import com.tapdata.tm.worker.service.WorkerService;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** L2: exercise the PATCH handler through the TM save path, replacing external I/O. */
class ShareCacheSaveIT {
    private static final String CONNECTION = "507f1f77bcf86cd799439011";
    private static final String STORAGE = "507f1f77bcf86cd799439012";
    private static final List<String> BASE = List.of("product_id", "product_name");
    private static final List<String> WITH_PRICE = List.of("product_id", "product_name", "price");

    @ParameterizedTest
    @CsvSource({"true, true", "true, false", "false, true", "false, false"})
    @DisplayName("L2：重置后增删缓存字段均保存新版本，仅有启动权限时启动")
    void saveAfterReset(boolean addPrice, boolean canStart) {
        var id = new ObjectId();
        var user = mock(UserDetail.class);
        var service = mock(TaskServiceImpl.class);
        var repository = mock(TaskRepository.class);
        var connections = mock(DataSourceServiceImpl.class);
        var storageService = mock(ExternalStorageService.class);
        ReflectionTestUtils.setField(service, "repository", repository);
        ReflectionTestUtils.setField(service, "entityClass", TaskEntity.class);
        ReflectionTestUtils.setField(service, "dataSourceService", connections);
        ReflectionTestUtils.setField(service, "externalStorageService", storageService);
        ReflectionTestUtils.setField(service, "dateNodeService", mock(DateNodeService.class));
        ReflectionTestUtils.setField(service, "taskSaveService", mock(TaskSaveService.class));
        ReflectionTestUtils.setField(service, "workerService", mock(WorkerService.class));
        ReflectionTestUtils.setField(service, "transformSchemaService", mock(TransformSchemaService.class));
        var connection = new DataSourceConnectionDto();
        connection.setName("products");
        when(connections.findById(eq(new ObjectId(CONNECTION)), any(Field.class))).thenReturn(connection);
        var storage = new ExternalStorageDto();
        storage.setType("mongodb");
        when(storageService.findNotCheckById(STORAGE)).thenReturn(storage);
        when(repository.save(any(TaskEntity.class), same(user))).thenAnswer(call -> call.getArgument(0));

        doCallRealMethod().when(service).updateShareCacheTask(anyString(), any(), same(user), anyBoolean());
        doCallRealMethod().when(service).parseCacheToTaskDto(any(), any());
        doCallRealMethod().when(service).updateById(any(TaskDto.class), same(user));
        doCallRealMethod().when(service).checkTask(any(), same(user), eq(false));
        doCallRealMethod().when(service).updateShareCacheKeyRevision(any(), any());
        doCallRealMethod().when(service).getCacheNode(any());
        doCallRealMethod().when(service).save(any(TaskDto.class), same(user));
        doCallRealMethod().when(service).convertToEntity(eq(TaskEntity.class), any(TaskDto.class));

        // The request copy becomes EDIT during parsing. checkTask must use the persisted status.
        var stored = new TaskDto();
        stored.setId(id);
        service.parseCacheToTaskDto(request(addPrice ? BASE : WITH_PRICE), stored);
        stored.setStatus(TaskDto.STATUS_WAIT_START);
        ((CacheNode) service.getCacheNode(stored)).setCacheKeyRevision("old");
        var edit = new TaskDto();
        edit.setId(id);
        edit.setSnapshotDoneAt(100L);
        when(service.findById(id)).thenReturn(edit, stored);

        var controller = spy(new CacheTaskController());
        ReflectionTestUtils.setField(controller, "taskService", service);
        doReturn(user).when(controller).getLoginUser();
        var expected = addPrice ? WITH_PRICE : BASE;
        try (var permissions = mockStatic(DataPermissionHelper.class)) {
            permissions.when(() -> DataPermissionHelper.checkOfQuery(same(user), any(), any(), any(),
                    any(), any(), any())).thenAnswer(call -> {
                boolean start = call.getArgument(2) == DataPermissionActionEnums.Start;
                return call.<Supplier<?>>getArgument(start && !canStart ? 6 : 5).get();
            });
            controller.updateById(id.toHexString(), request(expected));
        }

        var saved = ArgumentCaptor.forClass(TaskEntity.class);
        verify(repository).save(saved.capture(), same(user));
        assertEquals(id, saved.getValue().getId());
        var cache = saved.getValue().getDag().getCacheNode().getFirst();
        assertEquals(expected, cache.getFields());
        assertNotNull(cache.getCacheKeyRevision());
        assertNotEquals("old", cache.getCacheKeyRevision());
        assertNull(saved.getValue().getSnapshotDoneAt());
        verify(service, times(canStart ? 1 : 0)).start(id, user);
    }

    private static SaveShareCacheParam request(List<String> fields) {
        var request = new SaveShareCacheParam();
        request.setName("products");
        request.setDag(Map.of("nodes", List.of(
                Map.of("tableName", "products", "connectionId", CONNECTION, "databaseType", "MongoDB",
                        "attrs", Map.of("fields", fields)),
                Map.of("cacheKeys", "product_id", "externalStorageId", STORAGE))));
        return request;
    }
}
