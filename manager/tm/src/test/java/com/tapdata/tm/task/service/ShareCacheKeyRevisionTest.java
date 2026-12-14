package com.tapdata.tm.task.service;

import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.externalStorage.service.ExternalStorageService;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ShareCacheKeyRevisionTest {
    @Test
    void changedKeysRestartFromSnapshotAndReturningToEarlierDefinitionUsesNewRevision() {
        var service = mock(TaskServiceImpl.class);
        var storageService = mock(ExternalStorageService.class);
        ReflectionTestUtils.setField(service, "externalStorageService", storageService);
        var storage = new ExternalStorageDto();
        storage.setId(new ObjectId());
        storage.setType("mongodb");
        when(storageService.findNotCheckById("mongo-storage")).thenReturn(storage);
        when(storageService.findOne(any(Query.class))).thenReturn(storage);

        var oldTask = new TaskDto();
        var editedTask = new TaskDto();
        editedTask.setShareCache(true);
        editedTask.setAttrs(new HashMap<>(Map.of("syncProgress", Map.of("edge", "old-cdc"),
                "SNAPSHOT_ORDER_LIST", "old-progress", "other", "keep")));
        editedTask.setSnapshotDoneAt(100L);
        editedTask.setCurrentEventTimestamp(200L);
        var previous = node("id", "revision-1");
        var current = node("payload", null);
        when(service.getCacheNode(same(oldTask))).thenReturn(previous);
        when(service.getCacheNode(same(editedTask))).thenReturn(current);
        doCallRealMethod().when(service).updateShareCacheKeyRevision(editedTask, oldTask);

        service.updateShareCacheKeyRevision(editedTask, oldTask);
        String revision = current.getCacheKeyRevision();
        assertNotNull(revision);
        assertNotEquals("revision-1", revision);
        assertEquals(Map.of("other", "keep"), editedTask.getAttrs());
        assertNull(editedTask.getSnapshotDoneAt());
        assertNull(editedTask.getCurrentEventTimestamp());

        previous.setCacheKeys("payload");
        previous.setCacheKeyRevision(revision);
        editedTask.setAttrs(new HashMap<>(Map.of("syncProgress", Map.of("edge", "current-cdc"))));
        current.setCacheKeyRevision(null);
        service.updateShareCacheKeyRevision(editedTask, oldTask);
        assertEquals(revision, current.getCacheKeyRevision());
        assertTrue(editedTask.getAttrs().containsKey("syncProgress"));

        current.setExternalStorageId(null);
        service.updateShareCacheKeyRevision(editedTask, oldTask);
        assertEquals(revision, current.getCacheKeyRevision());
        assertTrue(editedTask.getAttrs().containsKey("syncProgress"));

        current.setCacheKeys("id");
        service.updateShareCacheKeyRevision(editedTask, oldTask);
        assertNotEquals("revision-1", current.getCacheKeyRevision());
        assertNotEquals(revision, current.getCacheKeyRevision());
        assertFalse(editedTask.getAttrs().containsKey("syncProgress"));
    }

    private static CacheNode node(String keys, String revision) {
        var node = new CacheNode();
        node.setExternalStorageId("mongo-storage");
        node.setCacheKeys(keys);
        node.setCacheKeyRevision(revision);
        return node;
    }
}
