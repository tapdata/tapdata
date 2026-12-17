package com.tapdata.tm.task.service;

import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.externalStorage.service.ExternalStorageService;
import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.repository.TaskRepository;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.BeanUtils;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.HashMap;
import java.util.Map;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ShareCacheKeyRevisionTest {
    @ParameterizedTest
    @ValueSource(strings = {"cache-1", "abcdef123456abcdef123456"})
    @SuppressWarnings("unchecked")
    void publishedRevisionLookupKeepsCacheNameAsBsonString(String cacheName) {
        var client = mock(MongoClient.class);
        var database = mock(MongoDatabase.class);
        MongoCollection<Document> collection = mock(MongoCollection.class);
        FindIterable<Document> results = mock(FindIterable.class, RETURNS_SELF);
        when(client.getDatabase("test")).thenReturn(database);
        when(database.getCollection("CacheKeyRevisions", Document.class)).thenReturn(collection);
        when(collection.find(any(Bson.class), eq(Document.class))).thenReturn(results);
        String history = "eeeeeeee0000000000000000";
        when(results.first()).thenReturn(new Document("revision", history));
        var repository = mock(TaskRepository.class, CALLS_REAL_METHODS);
        doReturn(new MongoTemplate(client, "test")).when(repository).getMongoOperations();

        assertEquals(history, repository.findPublishedCacheKeyRevision(cacheName));

        var filter = ArgumentCaptor.forClass(Bson.class);
        verify(collection).find(filter.capture(), eq(Document.class));
        assertEquals(cacheName, filter.getValue().toBsonDocument().getString("_id").getValue());
    }

    @Test
    void groupImportWithMissingTaskIdResetsCopiedCacheBeforeInsert() {
        var repository = mock(TaskRepository.class);
        var service = mock(TaskServiceImpl.class);
        ReflectionTestUtils.setField(service, "repository", repository);
        when(repository.getMongoOperations()).thenReturn(mock(MongoTemplate.class));
        var task = new TaskDto();
        task.setId(new ObjectId());
        task.setName("imported");
        task.setSnapshotDoneAt(100L);
        task.setCurrentEventTimestamp(200L);
        task.setNodeCurrentEventTimestamp(Map.of("source", 200L));
        task.setAttrs(Map.of("syncProgress", Map.of("edge", "old-cdc"), "other", "keep"));
        var cache = node("id", "source-revision");
        cache.setCacheName("source-cache");
        var dag = mock(DAG.class);
        when(dag.getNodes()).thenReturn(List.of(cache));
        task.setDag(dag);
        var entity = new TaskEntity();
        when(service.convertToEntity(TaskEntity.class, task)).thenAnswer(call -> {
            BeanUtils.copyProperties(task, entity);
            return entity;
        });
        when(repository.importEntity(eq(entity), isNull())).thenReturn(entity);
        when(service.convertToDto(entity, TaskDto.class)).thenReturn(task);
        doCallRealMethod().when(service).handleGroupImportTaskMode(eq(task), isNull(), isNull(),
                anyList(), anyMap(), anyMap(), anyMap());

        service.handleGroupImportTaskMode(task, null, null, List.of(), new HashMap<>(), new HashMap<>(), new HashMap<>());

        verify(repository).importEntity(eq(entity), isNull());
        assertEquals("imported", cache.getCacheName());
        assertNull(cache.getCacheKeyRevision());
        assertEquals(TaskDto.TYPE_INITIAL_SYNC_CDC, entity.getType());
        assertNull(entity.getSnapshotDoneAt());
        assertNull(entity.getCurrentEventTimestamp());
        assertNull(entity.getNodeCurrentEventTimestamp());
        assertEquals(Map.of("other", "keep"), entity.getAttrs());
    }

    @ParameterizedTest
    @CsvSource({"wait_start, true", "stop, true", "running, false", "stopping, false", "renewing, false"})
    void projectionChangesRespectPersistedStatus(String status, boolean allowed) {
        var service = mock(TaskServiceImpl.class);
        var storageService = mock(ExternalStorageService.class);
        ReflectionTestUtils.setField(service, "externalStorageService", storageService);
        ReflectionTestUtils.setField(service, "repository", mock(TaskRepository.class));
        var storage = new ExternalStorageDto();
        storage.setType("mongodb");
        when(storageService.findNotCheckById("507f1f77bcf86cd799439011")).thenReturn(storage);

        var persisted = new TaskDto();
        persisted.setStatus(status);
        var edit = new TaskDto();
        edit.setStatus(TaskDto.STATUS_EDIT);
        edit.setSnapshotDoneAt(100L);
        var previous = node("id", "revision-1");
        previous.setFields(List.of("id", "name"));
        var current = node("id", null);
        current.setFields(List.of("id", "name", "price"));
        when(service.getCacheNode(same(persisted))).thenReturn(previous);
        when(service.getCacheNode(same(edit))).thenReturn(current);
        doCallRealMethod().when(service).updateShareCacheKeyRevision(edit, persisted);

        if (!allowed) {
            var error = assertThrows(BizException.class, () -> service.updateShareCacheKeyRevision(edit, persisted));
            assertEquals("Task.StartStatusInvalid", error.getErrorCode());
            assertNull(current.getCacheKeyRevision());
            assertEquals(100L, edit.getSnapshotDoneAt());
            return;
        }
        service.updateShareCacheKeyRevision(edit, persisted);
        assertNotNull(current.getCacheKeyRevision());
        assertNotEquals(previous.getCacheKeyRevision(), current.getCacheKeyRevision());
        assertNull(edit.getSnapshotDoneAt());
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = TaskDto.STATUS_WAIT_START)
    void changedKeysRestartFromSnapshotAndReturningToEarlierDefinitionUsesNewRevision(String status) {
        var service = mock(TaskServiceImpl.class);
        var storageService = mock(ExternalStorageService.class);
        ReflectionTestUtils.setField(service, "externalStorageService", storageService);
        var storage = new ExternalStorageDto();
        storage.setId(new ObjectId());
        storage.setType("mongodb");
        when(storageService.findNotCheckById("507f1f77bcf86cd799439011")).thenReturn(storage);
        when(storageService.findOne(any(Query.class))).thenReturn(storage);

        var oldTask = new TaskDto();
        var editedTask = new TaskDto();
        editedTask.setAttrs(new HashMap<>(Map.of("syncProgress", Map.of("edge", "old-cdc"),
                "SNAPSHOT_ORDER_LIST", "old-progress", "other", "keep",
                "edgeMilestones", Map.of(), "heartbeatWatchdog", Map.of(),
                "heartbeatHealth", Map.of(), "heartbeatRecovery", Map.of("state", "CIRCUIT_OPEN"))));
        editedTask.setMilestones(List.of());
        editedTask.setSnapshotDoneAt(100L);
        editedTask.setCurrentEventTimestamp(200L);
        editedTask.setNodeCurrentEventTimestamp(Map.of("source", 200L));
        oldTask.setStatus(status);
        var previous = node("id", "revision-1");
        var current = node("payload", null);
        previous.setCacheName("reused-cache");
        current.setCacheName("reused-cache");
        var repository = mock(TaskRepository.class);
        ReflectionTestUtils.setField(service, "repository", repository);
        when(repository.findPublishedCacheKeyRevision("reused-cache")).thenReturn("eeeeeeee0000000000000000");
        when(service.getCacheNode(same(oldTask))).thenReturn(previous);
        when(service.getCacheNode(same(editedTask))).thenReturn(current);
        doCallRealMethod().when(service).updateShareCacheKeyRevision(editedTask, oldTask);

        service.updateShareCacheKeyRevision(editedTask, oldTask);
        String revision = current.getCacheKeyRevision();
        assertNotNull(revision);
        assertEquals("eeeeeeee0000000000000001", revision);
        assertEquals(Map.of("other", "keep"), editedTask.getAttrs());
        assertNull(editedTask.getSnapshotDoneAt());
        assertNull(editedTask.getMilestones());
        assertNull(editedTask.getCurrentEventTimestamp());
        assertNull(editedTask.getNodeCurrentEventTimestamp());
        Document rotatedUpdate = mongoUpdate(editedTask);
        var unsets = rotatedUpdate.get("$unset", Document.class);
        assertEquals(java.util.Set.of("snapshotDoneAt", "currentEventTimestamp", "nodeCurrentEventTimestamp", "milestones"),
                unsets.keySet());
        var sets = rotatedUpdate.get("$set", Document.class);
        assertEquals(Map.of("other", "keep"), sets.get("attrs"));
        assertFalse(sets.containsKey("resetShareCacheTimestamps"));

        previous.setCacheKeys("payload");
        previous.setCacheKeyRevision(revision);
        previous.setFields(List.of("id", "payload"));
        current.setFields(List.of("payload", "id"));
        oldTask.setStatus(TaskDto.STATUS_RUNNING);
        editedTask.setAttrs(new HashMap<>(Map.of("syncProgress", Map.of("edge", "current-cdc"))));
        current.setCacheKeyRevision(null);
        service.updateShareCacheKeyRevision(editedTask, oldTask);
        assertEquals(revision, current.getCacheKeyRevision());
        assertTrue(editedTask.getAttrs().containsKey("syncProgress"));

        editedTask.setSnapshotDoneAt(300L);
        editedTask.setCurrentEventTimestamp(400L);
        editedTask.setNodeCurrentEventTimestamp(Map.of("source", 400L));
        current.setExternalStorageId(null);
        service.updateShareCacheKeyRevision(editedTask, oldTask);
        assertEquals(revision, current.getCacheKeyRevision());
        assertTrue(editedTask.getAttrs().containsKey("syncProgress"));

        var unchangedUpdate = mongoUpdate(editedTask);
        assertFalse(unchangedUpdate.containsKey("$unset"));
        assertEquals(300L, unchangedUpdate.get("$set", Document.class).get("snapshotDoneAt"));
        assertEquals(400L, unchangedUpdate.get("$set", Document.class).get("currentEventTimestamp"));
        assertEquals(Map.of("source", 400L), unchangedUpdate.get("$set", Document.class).get("nodeCurrentEventTimestamp"));

        var previousDag = mock(DAG.class);
        var currentDag = mock(DAG.class);
        var previousSource = new TableNode();
        previousSource.setConnectionId("source-connection");
        previousSource.setTableName("original-table");
        var currentSource = new TableNode();
        currentSource.setConnectionId("source-connection");
        currentSource.setTableName("replacement-table");
        when(previousDag.getSources()).thenReturn(List.of(previousSource));
        when(currentDag.getSources()).thenReturn(List.of(currentSource));
        oldTask.setDag(previousDag);
        editedTask.setDag(currentDag);
        oldTask.setStatus(TaskDto.STATUS_RUNNING);
        assertThrows(RuntimeException.class, () -> service.updateShareCacheKeyRevision(editedTask, oldTask));
        assertEquals(revision, current.getCacheKeyRevision());
        assertTrue(editedTask.getAttrs().containsKey("syncProgress"));
        oldTask.setStatus(TaskDto.STATUS_STOP);
        service.updateShareCacheKeyRevision(editedTask, oldTask);
        String sourceRevision = current.getCacheKeyRevision();
        assertNotEquals(revision, sourceRevision);
        assertFalse(editedTask.getAttrs().containsKey("syncProgress"));

        currentSource.setTableName("original-table");
        current.setCacheName("renamed-cache");
        when(repository.findPublishedCacheKeyRevision("renamed-cache")).thenReturn("ffffffff0000000000000000");
        current.setExternalStorageId("legacy-id");
        service.updateShareCacheKeyRevision(editedTask, oldTask);
        assertEquals("ffffffff0000000000000001", current.getCacheKeyRevision());
        verify(storageService, never()).findNotCheckById("legacy-id");
        assertNotEquals("revision-1", current.getCacheKeyRevision());
        assertNotEquals(sourceRevision, current.getCacheKeyRevision());
        assertFalse(editedTask.getAttrs().containsKey("syncProgress"));
    }

    @Test
    void nextRevisionAdvancesPastAnEarlierObjectIdCandidate() {
        assertEquals("66700000ffffffff0000000b", TaskServiceImpl.nextCacheKeyRevision(
                "66700000ffffffff0000000a", "667000000000000000000001"));
    }

    private static Document mongoUpdate(TaskDto dto) {
        var entity = new TaskEntity();
        BeanUtils.copyProperties(dto, entity);
        return mock(TaskRepository.class, CALLS_REAL_METHODS).buildUpdateSet(entity).getUpdateObject();
    }

    private static CacheNode node(String keys, String revision) {
        var node = new CacheNode();
        node.setExternalStorageId("507f1f77bcf86cd799439011");
        node.setCacheKeys(keys);
        node.setCacheKeyRevision(revision);
        return node;
    }
}
