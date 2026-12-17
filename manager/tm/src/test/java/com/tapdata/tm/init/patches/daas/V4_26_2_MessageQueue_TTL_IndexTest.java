package com.tapdata.tm.init.patches.daas;

import com.mongodb.client.ListIndexesIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.result.DeleteResult;
import com.mongodb.client.result.UpdateResult;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.mongodb.core.MongoTemplate;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class V4_26_2_MessageQueue_TTL_IndexTest {

    private static final Instant NOW = Instant.parse("2026-12-17T02:00:00Z");

    @SuppressWarnings("unchecked")
    private ListIndexesIterable<Document> mockIndexList(List<Document> docs) {
        ListIndexesIterable<Document> iterable = mock(ListIndexesIterable.class);
        when(iterable.into(any())).thenAnswer(inv -> {
            java.util.Collection<Document> target = inv.getArgument(0);
            target.addAll(docs);
            return target;
        });
        return iterable;
    }

    @Test
    @SuppressWarnings("unchecked")
    void migrateTightensExistingTtlViaCollModAddsCompoundIndexAndCleansBacklog() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        MongoDatabase database = mock(MongoDatabase.class);
        MongoCollection<Document> collection = mock(MongoCollection.class);
        when(mongoTemplate.getCollection(V4_26_2_MessageQueue_TTL_Index.COLLECTION_NAME)).thenReturn(collection);
        when(mongoTemplate.getDb()).thenReturn(database);

        Document legacyTtl = new Document("name", "last_updated_1")
                .append("key", new Document("last_updated", 1))
                .append("expireAfterSeconds", 2592000L);
        ListIndexesIterable<Document> indexList = mockIndexList(List.of(legacyTtl));
        when(collection.listIndexes()).thenReturn(indexList);
        when(collection.deleteMany(any(Bson.class))).thenReturn(DeleteResult.acknowledged(5L));
        when(collection.updateMany(any(Bson.class), any(Bson.class))).thenReturn(UpdateResult.acknowledged(2L, 2L, null));

        V4_26_2_MessageQueue_TTL_Index.migrate(mongoTemplate, Clock.fixed(NOW, ZoneOffset.UTC));

        ArgumentCaptor<Document> cmdCaptor = ArgumentCaptor.forClass(Document.class);
        verify(database, times(1)).runCommand(cmdCaptor.capture());
        Document cmd = cmdCaptor.getValue();
        assertEquals("MessageQueue", cmd.getString("collMod"));
        Document idx = cmd.get("index", Document.class);
        assertEquals(new Document("last_updated", 1), idx.get("keyPattern"));
        assertEquals(3600L, idx.getLong("expireAfterSeconds"));

        ArgumentCaptor<Bson> indexKeyCaptor = ArgumentCaptor.forClass(Bson.class);
        ArgumentCaptor<IndexOptions> optionsCaptor = ArgumentCaptor.forClass(IndexOptions.class);
        verify(collection, times(1)).createIndex(indexKeyCaptor.capture(), optionsCaptor.capture());
        assertEquals(new Document("receiver", 1).append("createTime", 1), indexKeyCaptor.getValue());
        assertEquals(V4_26_2_MessageQueue_TTL_Index.RECEIVER_CREATE_TIME_INDEX_NAME, optionsCaptor.getValue().getName());

        verify(collection, times(1)).deleteMany(any(Bson.class));
        verify(collection, times(1)).updateMany(any(Bson.class), any(Bson.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void migrateDropsAndRecreatesTtlWhenCollModFails() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        MongoDatabase database = mock(MongoDatabase.class);
        MongoCollection<Document> collection = mock(MongoCollection.class);
        when(mongoTemplate.getCollection(V4_26_2_MessageQueue_TTL_Index.COLLECTION_NAME)).thenReturn(collection);
        when(mongoTemplate.getDb()).thenReturn(database);

        Document legacyTtl = new Document("name", "last_updated_1")
                .append("key", new Document("last_updated", 1))
                .append("expireAfterSeconds", 2592000L);
        Document compound = new Document("name", "receiver_1_createTime_1")
                .append("key", new Document("receiver", 1).append("createTime", 1));
        ListIndexesIterable<Document> indexList = mockIndexList(List.of(legacyTtl, compound));
        when(collection.listIndexes()).thenReturn(indexList);
        when(database.runCommand(any(Document.class))).thenThrow(new RuntimeException("collMod unsupported"));
        when(collection.deleteMany(any(Bson.class))).thenReturn(DeleteResult.acknowledged(0L));
        when(collection.updateMany(any(Bson.class), any(Bson.class))).thenReturn(UpdateResult.acknowledged(0L, 0L, null));

        V4_26_2_MessageQueue_TTL_Index.migrate(mongoTemplate, Clock.fixed(NOW, ZoneOffset.UTC));

        verify(collection, times(1)).dropIndex("last_updated_1");
        verify(collection, times(1)).createIndex(eq(new Document("last_updated", 1)), any(IndexOptions.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void migrateIsIdempotentWhenIndexesAlreadyMatchTarget() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        MongoDatabase database = mock(MongoDatabase.class);
        MongoCollection<Document> collection = mock(MongoCollection.class);
        when(mongoTemplate.getCollection(V4_26_2_MessageQueue_TTL_Index.COLLECTION_NAME)).thenReturn(collection);
        when(mongoTemplate.getDb()).thenReturn(database);

        Document currentTtl = new Document("name", "last_updated_1")
                .append("key", new Document("last_updated", 1))
                .append("expireAfterSeconds", 3600L);
        Document compound = new Document("name", "receiver_1_createTime_1")
                .append("key", new Document("receiver", 1).append("createTime", 1));
        ListIndexesIterable<Document> indexList = mockIndexList(List.of(currentTtl, compound));
        when(collection.listIndexes()).thenReturn(indexList);
        when(collection.deleteMany(any(Bson.class))).thenReturn(DeleteResult.acknowledged(0L));
        when(collection.updateMany(any(Bson.class), any(Bson.class))).thenReturn(UpdateResult.acknowledged(0L, 0L, null));

        V4_26_2_MessageQueue_TTL_Index.migrate(mongoTemplate, Clock.fixed(NOW, ZoneOffset.UTC));

        verify(database, never()).runCommand(any(Document.class));
        verify(collection, never()).dropIndex(anyString());
        verify(collection, never()).createIndex(any(Bson.class), any(IndexOptions.class));
    }
}
