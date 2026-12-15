package com.tapdata.cache;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.mongodb.client.*;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@DisplayName("CacheInvalidationService Test")
class CacheInvalidationServiceTest {

    private HazelcastInstance hazelcastInstance;
    private MongoClient mongoClient;
    private MongoDatabase mongoDatabase;
    private MongoCollection<Document> mongoCollection;
    private CacheInvalidationService service;

    @BeforeEach
    void setUp() {
        hazelcastInstance = mock(HazelcastInstance.class);
        mongoClient = mock(MongoClient.class);
        mongoDatabase = mock(MongoDatabase.class);
        mongoCollection = mock(MongoCollection.class);

        when(mongoClient.getDatabase(anyString())).thenReturn(mongoDatabase);
        when(mongoDatabase.getCollection(anyString())).thenReturn(mongoCollection);
        when(mongoDatabase.runCommand(any(Document.class))).thenReturn(new Document("ok", 1));
    }

    @AfterEach
    void tearDown() {
        if (service != null && service.isRunning()) {
            service.stop();
        }
    }

    @Test
    void revisionPublicationReachesAnIndependentClusterOnPoll() {
        FindIterable<Document> revisionQuery = mock(FindIterable.class);
        FindIterable<Document> taskQuery = mock(FindIterable.class);
        when(mongoCollection.find(any(Bson.class))).thenReturn(taskQuery);
        when(taskQuery.projection(any(Bson.class))).thenReturn(taskQuery);
        var cacheNode = new Document("catalog", "memCache").append("cacheName", "cache")
                .append("cacheKeyRevision", "new");
        when(taskQuery.iterator()).thenAnswer(call -> cursorFor(
                new Document("dag", new Document("nodes", List.of(cacheNode)))));
        when(mongoCollection.find()).thenReturn(revisionQuery);
        when(revisionQuery.iterator()).thenAnswer(call -> cursorFor(new Document("_id", "cache").append("revision", "new")));

        HazelcastInstance writer = newIsolatedCluster();
        HazelcastInstance reader = null;
        try {
            reader = newIsolatedCluster();
            String mapName = CacheUtil.CACHE_NAME_PREFIX + "generation";
            IMap<String, String> publisherGenerations = writer.getMap(mapName);
            IMap<String, String> consumerGenerations = reader.getMap(mapName);
            consumerGenerations.put("cache", "active:old");
            service = new CacheInvalidationService(writer, mongoClient, "testDB", "writer");
            var consumer = new CacheInvalidationService(reader, mongoClient, "testDB", "reader");
            when(mongoCollection.findOneAndUpdate(any(Bson.class), any(Bson.class), any(FindOneAndUpdateOptions.class)))
                    .thenReturn(new Document("revision", "new"));
            service.publishCacheKeyRevision("cache", "new");
            assertThrows(IllegalStateException.class, () -> service.publishCacheKeyRevision("cache", "old"));
            assertEquals("key-revision:new", publisherGenerations.get("cache"));
            assertEquals("active:old", consumerGenerations.get("cache"));
            consumer.refreshCacheKeyRevisions();
            assertEquals("key-revision:new", consumerGenerations.get("cache"));

            consumerGenerations.put("cache", "active:restarted");
            consumer.refreshCacheKeyRevisions();
            assertEquals("key-revision:new", consumerGenerations.get("cache"));

            cacheNode.remove("cacheKeyRevision");
            consumerGenerations.put("cache", "key-revision:missed-latest");
            consumer.refreshCacheKeyRevisions();
            assertNull(consumerGenerations.get("cache"));
            consumerGenerations.put("cache", "active:replacement");
            consumer.refreshCacheKeyRevisions();
            assertEquals("active:replacement", consumerGenerations.get("cache"));
        } finally {
            if (reader != null) reader.shutdown();
            writer.shutdown();
        }
    }

    @SuppressWarnings("unchecked")
    private MongoCursor<Document> cursorFor(Document row) {
        MongoCursor<Document> cursor = mock(MongoCursor.class);
        when(cursor.hasNext()).thenReturn(true, false);
        when(cursor.next()).thenReturn(row);
        return cursor;
    }

    @Test
    void snapshotInvalidationsAreSplitBeforeTheyGrowTooLarge() {
        service = new CacheInvalidationService(hazelcastInstance, mongoClient, "testDB", "writer");
        String key = "键".repeat(200_000);
        service.publishSnapshotInvalidations("cache-map", List.of(key + "1", key + "2", key + "3"), true);

        var documents = org.mockito.ArgumentCaptor.forClass(Document.class);
        verify(mongoCollection, times(3)).insertOne(documents.capture());
        assertEquals(List.of(List.of(key + "1"), List.of(key + "2"), List.of(key + "3")),
                documents.getAllValues().stream().map(doc -> doc.getList("keys", String.class)).toList());
    }

    @Test
    void requiredSnapshotInvalidationRetriesAndReportsExhaustion() {
        service = new CacheInvalidationService(hazelcastInstance, mongoClient, "testDB", "writer");
        var transientFailure = new com.mongodb.MongoException("temporary notification write failure");
        doThrow(transientFailure).doReturn(null).when(mongoCollection).insertOne(any(Document.class));

        service.publishSnapshotInvalidations("cache-map", List.of("changed"), true);
        verify(mongoCollection, times(2)).insertOne(any(Document.class));

        clearInvocations(mongoCollection);
        doThrow(transientFailure).when(mongoCollection).insertOne(any(Document.class));
        var failure = assertThrows(IllegalStateException.class,
                () -> service.publishSnapshotInvalidations("cache-map", List.of("changed"), true));
        assertSame(transientFailure, failure.getCause());
        verify(mongoCollection, times(3)).insertOne(any(Document.class));
    }

    private static HazelcastInstance newIsolatedCluster() {
        Config config = new Config().setClusterName("cache-revision-" + UUID.randomUUID());
        var join = config.getNetworkConfig().getJoin();
        join.getAutoDetectionConfig().setEnabled(false);
        join.getMulticastConfig().setEnabled(false);
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        return Hazelcast.newHazelcastInstance(config);
    }

    @Nested
    @DisplayName("Constructor Tests")
    class ConstructorTests {

        @Test
        @DisplayName("Should create service with valid parameters")
        void testConstructorWithValidParameters() {
            service = new CacheInvalidationService(hazelcastInstance, mongoClient, "testDB", "test-node-id");
            assertNotNull(service);
            assertFalse(service.isRunning());
        }
    }

    @Nested
    @DisplayName("Start and Stop Tests")
    class StartStopTests {

        @Test
        @DisplayName("Should start service successfully")
        void testStart() {
            service = new CacheInvalidationService(hazelcastInstance, mongoClient, "testDB", "test-node-id");
            service.start();
            assertTrue(service.isRunning());
        }

        @Test
        @DisplayName("Should not start service twice")
        void testStartTwice() {
            service = new CacheInvalidationService(hazelcastInstance, mongoClient, "testDB", "test-node-id");
            service.start();
            service.start(); // Second start should be ignored
            assertTrue(service.isRunning());
        }

        @Test
        @DisplayName("Should stop service successfully")
        void testStop() throws InterruptedException {
            service = new CacheInvalidationService(hazelcastInstance, mongoClient, "testDB", "test-node-id");
            service.start();
            assertTrue(service.isRunning());
            
            service.stop();
            // Wait a bit for the thread to stop
            TimeUnit.MILLISECONDS.sleep(100);
            assertFalse(service.isRunning());
        }

        @Test
        @DisplayName("Should handle stop when not started")
        void testStopWhenNotStarted() {
            service = new CacheInvalidationService(hazelcastInstance, mongoClient, "testDB", "test-node-id");
            assertDoesNotThrow(() -> service.stop());
            assertFalse(service.isRunning());
        }

    }

    @Nested
    @DisplayName("Publish Invalidation Tests")
    class PublishInvalidationTests {
        @Test
        @DisplayName("Should handle MongoDB exception gracefully")
        void testPublishWithMongoException() {
            service = new CacheInvalidationService(hazelcastInstance, mongoClient, "testDB", "test-node-id");

            when(mongoCollection.insertOne(any(Document.class)))
                .thenThrow(new RuntimeException("MongoDB error"));

            // Should not throw exception
            assertDoesNotThrow(() -> service.publishInvalidation("testMap", "testKey"));
        }
    }

    @Nested
    @DisplayName("Process Invalidations Tests")
    class ProcessInvalidationsTests {

        private final ObjectId high = new ObjectId("67500000ffffff0000000001");
        private final ObjectId late = new ObjectId("675000000000010000000002");
        private final List<Document> rows = new ArrayList<>();
        private final IMap<String, Object> map = mock(IMap.class);
        private int payloadsRead;

        @BeforeEach
        void reader() {
            when(hazelcastInstance.<String, Object>getMap("cache")).thenReturn(map);
            when(mongoCollection.find()).thenAnswer(call -> query(new BsonDocument()));
            when(mongoCollection.find(any(Bson.class))).thenAnswer(call ->
                    query(call.<Bson>getArgument(0).toBsonDocument()));
            service = new CacheInvalidationService(hazelcastInstance, mongoClient, "testDB", "reader");
        }

        private Document event(ObjectId id) {
            Document row = new Document("_id", id).append("mapName", "cache").append("nodeId", "writer");
            rows.add(row);
            return row;
        }

        // Apply the driver's actual range and limit on every call, including the next poll.
        private FindIterable<Document> query(BsonDocument filter) {
            FindIterable<Document> query = mock(FindIterable.class, RETURNS_SELF);
            var limit = new AtomicInteger(Integer.MAX_VALUE);
            var idsOnly = new AtomicBoolean();
            var descending = new AtomicBoolean();
            doAnswer(call -> {
                descending.set(call.<Bson>getArgument(0).toBsonDocument().getInt32("_id").getValue() < 0);
                return query;
            }).when(query).sort(any(Bson.class));
            doAnswer(call -> {
                limit.set(call.getArgument(0));
                return query;
            }).when(query).limit(anyInt());
            doAnswer(call -> {
                assertEquals(new Document("_id", 1).toBsonDocument(), call.<Bson>getArgument(0).toBsonDocument());
                idsOnly.set(true);
                return query;
            }).when(query).projection(any(Bson.class));
            when(query.iterator()).thenAnswer(call -> {
                Comparator<Document> order = Comparator.comparing(row -> row.getObjectId("_id"));
                var iterator = rows.stream().filter(row -> matches(filter, row.getObjectId("_id")))
                        .sorted(descending.get() ? order.reversed() : order).limit(limit.get()).iterator();
                MongoCursor<Document> cursor = mock(MongoCursor.class, withSettings().stubOnly());
                when(cursor.hasNext()).thenAnswer(next -> iterator.hasNext());
                when(cursor.next()).thenAnswer(next -> {
                    Document row = iterator.next();
                    if (idsOnly.get()) return new Document("_id", row.getObjectId("_id"));
                    payloadsRead++;
                    return row;
                });
                return cursor;
            });
            return query;
        }

        private boolean matches(BsonDocument filter, ObjectId id) {
            if (filter.isEmpty()) return true;
            if (filter.containsKey("$and")) {
                return filter.getArray("$and").stream().allMatch(term -> matches(term.asDocument(), id));
            }
            var range = filter.getDocument("_id");
            if (range.containsKey("$in")) return range.getArray("$in").contains(new org.bson.BsonObjectId(id));
            return (!range.containsKey("$gt") || id.compareTo(range.getObjectId("$gt").getValue()) > 0)
                    && (!range.containsKey("$gte") || id.compareTo(range.getObjectId("$gte").getValue()) >= 0)
                    && (!range.containsKey("$lte") || id.compareTo(range.getObjectId("$lte").getValue()) <= 0);
        }

        @Test
        void emptyStartupAndReversedIdsInTheSameSecond() {
            service.initializeCursor();
            event(high).append("key", "first");
            service.checkAndEvictCache();
            event(late).append("key", "second");
            service.checkAndEvictCache();
            service.checkAndEvictCache();
            verify(map).evict("first");
            verify(map).evict("second");
            assertEquals(2, payloadsRead);
        }

        @Test
        void startupSkipsHistoryButAllowsLaterInsertsBelowTheInitialMaximum() {
            event(high).append("key", "old");
            service.initializeCursor();
            event(late).append("key", "new");
            service.checkAndEvictCache();
            verify(map, never()).evict("old");
            verify(map).evict("new");
        }

        @Test
        void retryAfterAnotherPublisherAdvancedTheCursor() {
            var writer = new CacheInvalidationService(hazelcastInstance, mongoClient, "testDB", "writer");
            doAnswer(call -> {
                event(high).append("nodeId", "other").append("key", "first");
                service.checkAndEvictCache();
                throw new com.mongodb.MongoException("first insert failed");
            }).doAnswer(call -> {
                rows.add(call.<Document>getArgument(0).append("_id", late));
                return null;
            }).when(mongoCollection).insertOne(any(Document.class));

            writer.publishSnapshotInvalidations("cache", List.of("retried"), true);
            service.checkAndEvictCache();
            verify(map).evict("first");
            verify(map).evict("retried");
        }

        @Test
        void inclusiveWindowDoesNotMoveTheHighWaterMarkBackwards() {
            event(high).append("key", "first");
            service.checkAndEvictCache();
            event(new ObjectId("674ffff60000000000000000")).append("key", "boundary");
            service.checkAndEvictCache();
            event(new ObjectId("674ffff5ffffffffffffffff")).append("key", "outside");
            service.checkAndEvictCache();
            verify(map).evict("boundary");
            verify(map, never()).evict("outside");
        }

        @Test
        void backlogContinuesPastTenThousandWithoutRereadingPayloads() {
            for (int i = 0; i < 10_005; i++) {
                event(new ObjectId(high.getTimestamp(), i)).append("key", "k" + i);
            }
            service.checkAndEvictCache();
            assertEquals(10_000, payloadsRead);
            service.checkAndEvictCache();
            assertEquals(10_005, payloadsRead);
            service.checkAndEvictCache();
            assertEquals(10_005, payloadsRead);
            verify(map).evict("k999");
            verify(map).evict("k1000");
            verify(map).evict("k10004");
        }

        @Test
        void lateBacklogResumesWhileNewEventsKeepArriving() {
            event(high).append("key", "first");
            service.checkAndEvictCache();
            for (int i = 0; i < 1002; i++) {
                event(new ObjectId(high.getTimestamp() - 1, i)).append("key", "late" + i);
            }
            event(new ObjectId(high.getTimestamp() + 1, 1)).append("key", "forward");
            service.checkAndEvictCache();
            verify(map).evict("forward");
            verify(map, never()).evict("late1001");
            service.checkAndEvictCache();
            verify(map).evict("late1001");
            verify(map).evict("late0");
            assertEquals(1004, payloadsRead);
        }

        @Test
        void cachePressureCanReplayButCannotSuppressAnUnseenNotification() throws Exception {
            event(high).append("key", "first");
            service.checkAndEvictCache();
            var field = CacheInvalidationService.class.getDeclaredField("seen");
            field.setAccessible(true);
            var cache = (com.google.common.cache.Cache<ObjectId, Boolean>) field.get(service);
            for (int i = 0; i < 65_000; i++) cache.put(new ObjectId(), Boolean.TRUE);
            cache.cleanUp();
            assertTrue(cache.size() <= 60_000);
            event(late).append("key", "late");
            service.checkAndEvictCache();
            verify(map).evict("late");
            verify(map, atLeastOnce()).evict("first");
        }

        @Test
        void failedEvictionsAreRetriedWithoutBlockingLaterEvents() {
            doThrow(new IllegalStateException("eviction failed")).doNothing().when(map).evictAll();
            when(map.evict("failed")).thenThrow(new IllegalStateException("eviction failed")).thenReturn(true);
            event(new ObjectId()).append("evictAll", true);
            event(new ObjectId()).append("key", "failed");
            event(new ObjectId()).append("key", "next");
            service.checkAndEvictCache();
            verify(map).evict("next");
            service.checkAndEvictCache();
            service.checkAndEvictCache();
            verify(map, times(2)).evictAll();
            verify(map, times(2)).evict("failed");
            verify(map).evict("next");
        }

        @Test
        void mixedEventsSkipSelfAndNullSnapshotKeys() {
            event(new ObjectId()).append("nodeId", "reader").append("key", "self");
            event(new ObjectId()).append("key", "single");
            event(new ObjectId()).append("keys", Arrays.asList(null, "a", "b"));
            event(new ObjectId()).append("evictAll", true);
            service.checkAndEvictCache();
            service.checkAndEvictCache();
            verify(map, never()).evict("self");
            verify(map).evict("single");
            verify(map).evict("a");
            verify(map).evict("b");
            verify(map).evictAll();
            assertEquals(4, payloadsRead);
        }
    }
}
