package com.tapdata.cache;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.mongodb.client.*;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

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

        @SuppressWarnings({"unchecked", "rawtypes"})
        private FindIterable<Document> stubFind(List<Document> firstBatch, List<Document> secondBatch) {
            FindIterable<Document> findIterable = mock(FindIterable.class);
            when(mongoCollection.find()).thenReturn(findIterable);
            when(mongoCollection.find(any(Bson.class))).thenReturn(findIterable);
            when(findIterable.sort(any(Bson.class))).thenReturn(findIterable);
            when(findIterable.limit(anyInt())).thenReturn(findIterable);
            when(findIterable.first()).thenReturn(null);

            final java.util.concurrent.atomic.AtomicInteger callCount = new java.util.concurrent.atomic.AtomicInteger(0);
            doAnswer(inv -> {
                Collection<Document> sink = inv.getArgument(0);
                int n = callCount.getAndIncrement();
                if (n == 0) sink.addAll(firstBatch);
                else if (n == 1) sink.addAll(secondBatch);
                return sink;
            }).when(findIterable).into(any(Collection.class));
            return findIterable;
        }

        @Test
        @DisplayName("Should handle eviction errors gracefully")
        @SuppressWarnings({"unchecked", "rawtypes"})
        void testProcessInvalidationsWithEvictError() throws Exception {
            IMap imap = mock(IMap.class);
            when(hazelcastInstance.getMap("testMap")).thenReturn(imap);
            when(imap.evict(anyString())).thenThrow(new RuntimeException("Evict error"));

            Document invalidationDoc = new Document()
                .append("_id", new ObjectId())
                .append("mapName", "testMap")
                .append("key", "testKey")
                .append("nodeId", "remote-node-" + UUID.randomUUID())
                .append("timestamp", System.currentTimeMillis());

            stubFind(Collections.singletonList(invalidationDoc), Collections.emptyList());

            service = new CacheInvalidationService(hazelcastInstance, mongoClient, "testDB", "test-node-id");

            assertDoesNotThrow(() -> {
                service.start();
                TimeUnit.SECONDS.sleep(6);
            });
            verify(imap, atLeastOnce()).evict("testKey");
        }

        @Test
        void bulkEvictionFailureDoesNotBlockLaterEvents() throws Exception {
            IMap<String, Object> map = mock(IMap.class);
            when(hazelcastInstance.<String, Object>getMap("cache")).thenReturn(map);
            doThrow(new IllegalStateException("Eviction failed")).when(map).evictAll();
            ObjectId firstId = new ObjectId();
            ObjectId lastId = new ObjectId();
            stubFind(List.of(new Document("_id", firstId).append("mapName", "cache").append("evictAll", true),
                    new Document("_id", lastId).append("mapName", "cache").append("key", "next")), List.of());
            service = new CacheInvalidationService(hazelcastInstance, mongoClient, "testDB", "reader");

            var poll = CacheInvalidationService.class.getDeclaredMethod("checkAndEvictCache");
            poll.setAccessible(true);
            poll.invoke(service);

            verify(map).evictAll();
            verify(map).evict("next");
            var cursor = CacheInvalidationService.class.getDeclaredField("lastSeenId");
            cursor.setAccessible(true);
            assertEquals(lastId, ((java.util.concurrent.atomic.AtomicReference<?>) cursor.get(service)).get());
        }

        @Test
        void snapshotBatchIgnoresNullKeys() throws Exception {
            IMap<String, Object> map = mock(IMap.class);
            when(hazelcastInstance.<String, Object>getMap("cache")).thenReturn(map);
            stubFind(List.of(new Document("_id", new ObjectId()).append("mapName", "cache")
                    .append("keys", Arrays.asList(null, "remaining"))), List.of());
            service = new CacheInvalidationService(hazelcastInstance, mongoClient, "testDB", "reader");

            var poll = CacheInvalidationService.class.getDeclaredMethod("checkAndEvictCache");
            poll.setAccessible(true);
            poll.invoke(service);

            verify(map, never()).evictAll();
            verify(map).evict("remaining");
        }

        @Test
        @DisplayName("Should skip events whose nodeId equals the local node id (self-eviction guard)")
        @SuppressWarnings({"unchecked", "rawtypes"})
        void testSelfEvictionFiltered() throws Exception {
            String localNodeId = "agent-" + UUID.randomUUID();

            IMap imap = mock(IMap.class);
            when(hazelcastInstance.getMap(anyString())).thenReturn(imap);

            Document selfDoc = new Document()
                .append("_id", new ObjectId())
                .append("mapName", "testMap")
                .append("key", "shouldNotEvict")
                .append("nodeId", localNodeId)
                .append("timestamp", System.currentTimeMillis());

            stubFind(Collections.singletonList(selfDoc), Collections.emptyList());

            service = new CacheInvalidationService(hazelcastInstance, mongoClient, "testDB", localNodeId);
            service.start();
            TimeUnit.SECONDS.sleep(6);

            verify(imap, never()).evict(anyString());
        }
    }
}
