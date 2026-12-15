package com.tapdata.cache;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.Projections;
import com.tapdata.constant.ConnectorConstant;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.Updates;
import lombok.Getter;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.bson.Document;

import org.bson.types.ObjectId;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

/**
 * 缓存失效通知服务
 * 用于在独立 Hazelcast 集群间通过 MongoDB 同步缓存失效事件
 * 
 * @author Tapdata
 */
public class CacheInvalidationService {
    
    private static final Logger logger = LogManager.getLogger(CacheInvalidationService.class);
    private static final String COLLECTION_NAME = "CacheInvalidations";
    static final String KEY_REVISION_PREFIX = "key-revision:";
    private static final String REVISION_COLLECTION = "CacheKeyRevisions";
    private static final int REVISION_BATCH_SIZE = 200;
    private static final int CHECK_INTERVAL_SECONDS = 5; // 每 5 秒检查一次
    private static final int BATCH_SIZE = 1000;
    private static final int MAX_PER_POLL = 10 * BATCH_SIZE;
    private static final int LOOKBACK_SECONDS = 2 * CHECK_INTERVAL_SECONDS;
    // Two polling intervals plus the boundary second. Only scan the _id index for replays.
    private static final int MAX_REPLAY_SCAN = 3 * MAX_PER_POLL;
    
    private final HazelcastInstance hazelcastInstance;
    private final MongoClient mongoClient;
    private final String databaseName;
    private final String localNodeId;
    private final ScheduledExecutorService scheduler;
    // Owned by the single polling thread. Only the forward scan advances the high-water mark.
    private ObjectId lastSeenId;
    private ObjectId replayAfter;
    private ObjectId replayThrough;
    private final Cache<ObjectId, Boolean> seen = CacheBuilder.newBuilder()
            .maximumSize(2L * MAX_REPLAY_SCAN)
            .expireAfterWrite(90, TimeUnit.SECONDS)
            .build();

    @Getter
    private volatile boolean running = false;
    
    public CacheInvalidationService(HazelcastInstance hazelcastInstance, MongoClient mongoClient, String databaseName, String nodeId) {
        this.hazelcastInstance = hazelcastInstance;
        this.mongoClient = mongoClient;
        this.databaseName = databaseName;
        if (nodeId == null || nodeId.isEmpty()) {
            this.localNodeId = UUID.randomUUID().toString();
            logger.warn("nodeId is blank, fall back to random UUID {}; self-eviction filter may be ineffective", this.localNodeId);
        } else {
            this.localNodeId = nodeId;
        }
        this.scheduler = Executors.newScheduledThreadPool(1, r -> {
            Thread t = new Thread(r, "cache-invalidation-checker");
            t.setDaemon(true);
            return t;
        });
        
        ensureIndexes();
        logger.info("Cache invalidation service initialized for database: {}, nodeId: {}", databaseName, localNodeId);
    }
    
    /**
     * 确保 MongoDB 集合有正确的索引
     */
    private void ensureIndexes() {
        try {
            MongoCollection<Document> collection = mongoClient.getDatabase(databaseName).getCollection(COLLECTION_NAME);
            
            // 创建 TTL 索引（自动清理 1 分钟前的记录）
            collection.createIndex(
                Indexes.ascending("ttl"),
                new IndexOptions().expireAfter(0L, TimeUnit.SECONDS)
            );
            
            logger.info("Cache invalidation indexes created successfully");
        } catch (Exception e) {
            logger.error("Failed to create cache invalidation indexes", e);
        }
    }
    
    /**
     * 启动失效事件监听
     */
    public void start() {
        if (running) {
            logger.warn("Cache invalidation service is already running");
            return;
        }
        
        running = true;
        initializeCursor();
        scheduler.scheduleAtFixedRate(
            () -> {
                refreshCacheKeyRevisions();
                checkAndEvictCache();
            },
            0,
            CHECK_INTERVAL_SECONDS,
            TimeUnit.SECONDS
        );
        
        logger.info("Cache invalidation service started, check interval: {} seconds", CHECK_INTERVAL_SECONDS);
    }
    
    /**
     * 停止失效事件监听
     */
    public void stop() {
        if (!running) {
            return;
        }
        
        running = false;
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(10, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        logger.info("Cache invalidation service stopped");
    }
    
    public void publishCacheKeyRevision(String cacheName, String revision) {
        if (!revision.equals(currentTaskRevision(cacheName))) {
            throw new IllegalStateException("Cannot start with a superseded cache revision: " + cacheName);
        }
        Document accepted = mongoClient.getDatabase(databaseName).getCollection(REVISION_COLLECTION).findOneAndUpdate(
                Filters.eq("_id", cacheName), Updates.max("revision", revision),
                new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER));
        if (accepted == null || !revision.equals(accepted.getString("revision"))) {
            throw new IllegalStateException("Cannot start with a superseded cache revision: " + cacheName);
        }
        if (!applyCacheKeyRevision(cacheName, revision, true)) {
            throw new IllegalStateException("Cannot apply cache key revision locally: " + cacheName);
        }
    }

    void refreshCacheKeyRevisions() {
        try (var revisions = mongoClient.getDatabase(databaseName).getCollection(REVISION_COLLECTION).find().iterator()) {
            while (revisions.hasNext()) {
                Map<String, String> batch = new LinkedHashMap<>();
                do {
                    Document revision = revisions.next();
                    batch.put(revision.getString("_id"), revision.getString("revision"));
                } while (batch.size() < REVISION_BATCH_SIZE && revisions.hasNext());
                Map<String, String> liveRevisions = readCurrentTaskRevisions(batch.keySet());
                IMap<String, String> generations = hazelcastInstance.getMap(CacheUtil.CACHE_NAME_PREFIX + "generation");
                batch.forEach((name, revision) -> {
                    if (revision == null) return;
                    String live = liveRevisions.get(name);
                    String generation = KEY_REVISION_PREFIX + revision;
                    String applied = generations.get(name);
                    if ((revision.equals(live) && !generation.equals(applied))
                            || (live == null && isKeyRevisionGeneration(applied))) {
                        // Recheck TM under the key lock before changing a generation.
                        applyCacheKeyRevision(name, revision, false);
                    }
                });
            }
        } catch (Exception e) {
            logger.warn("Failed to refresh shared cache key revisions", e);
        }
    }

    private String currentTaskRevision(String cacheName) {
        return readCurrentTaskRevisions(Set.of(cacheName)).get(cacheName);
    }

    private Map<String, String> readCurrentTaskRevisions(Set<String> cacheNames) {
        var cacheNode = Filters.and(Filters.eq("catalog", "memCache"), Filters.in("cacheName", cacheNames));
        var tasks = mongoClient.getDatabase(databaseName).getCollection(ConnectorConstant.TASK_COLLECTION)
                .find(Filters.and(Filters.ne("is_deleted", true), Filters.elemMatch("dag.nodes", cacheNode)))
                .projection(Projections.include("dag.nodes.catalog", "dag.nodes.cacheName", "dag.nodes.cacheKeyRevision"));
        Map<String, String> revisions = new HashMap<>();
        try (var cursor = tasks.iterator()) {
            while (cursor.hasNext()) {
                Document task = cursor.next();
                for (Document node : task.get("dag", Document.class).getList("nodes", Document.class)) {
                    String name = node.getString("cacheName");
                    if (name != null && "memCache".equals(node.getString("catalog")) && cacheNames.contains(name)) {
                        revisions.put(name, node.getString("cacheKeyRevision"));
                    }
                }
            }
        }
        return revisions;
    }

    private boolean applyCacheKeyRevision(String cacheName, String revision, boolean publishing) {
        if (revision == null) return false;
        String generation = KEY_REVISION_PREFIX + revision;
        IMap<String, String> generations = hazelcastInstance.getMap(CacheUtil.CACHE_NAME_PREFIX + "generation");
        try {
            if (!(publishing ? generations.tryLock(cacheName, 5, TimeUnit.SECONDS) : generations.tryLock(cacheName))) {
                return false;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
        try {
            String current = generations.get(cacheName);
            String taskRevision = currentTaskRevision(cacheName);
            if (taskRevision == null) {
                // A cluster may have missed the last published revision. Preserve active and destroy fences.
                if (isKeyRevisionGeneration(current)) {
                    generations.remove(cacheName, current);
                }
                return false;
            }
            if (!revision.equals(taskRevision)) return false;
            if (current != null && (current.startsWith("destroying:")
                    || (isKeyRevisionGeneration(current) && current.compareTo(generation) > 0))) {
                return false;
            }
            if (!generation.equals(current)) {
                generations.put(cacheName, generation);
            }
            return true;
        } finally {
            generations.unlock(cacheName);
        }
    }

    private static boolean isKeyRevisionGeneration(String generation) {
        return generation != null && generation.startsWith(KEY_REVISION_PREFIX);
    }

    public void publishSnapshotInvalidations(String mapName, Collection<String> keys, boolean deliveryRequired) {
        final int maxBatchBytes = 1024 * 1024;
        List<String> batch = new ArrayList<>();
        int batchBytes = 0;
        for (String key : keys) {
            int keyBytes = key.getBytes(StandardCharsets.UTF_8).length + 32;
            if (keyBytes > maxBatchBytes) {
                publishInvalidationDocument(new Document("mapName", mapName).append("evictAll", true), deliveryRequired);
                return;
            }
            if (batchBytes + keyBytes > maxBatchBytes) {
                publishInvalidationDocument(new Document("mapName", mapName).append("keys", batch), deliveryRequired);
                batch = new ArrayList<>();
                batchBytes = 0;
            }
            batch.add(key);
            batchBytes += keyBytes;
        }
        if (!batch.isEmpty()) {
            publishInvalidationDocument(new Document("mapName", mapName).append("keys", batch), deliveryRequired);
        }
    }

    /**
     * 发布缓存失效事件
     * 
     * @param mapName IMap 名称
     * @param key 失效的 key
     */
    public void publishInvalidation(String mapName, String key) {
        publishInvalidationDocument(new Document("mapName", mapName).append("key", key), false);
    }

    private void publishInvalidationDocument(Document invalidation, boolean deliveryRequired) {
        int maxAttempts = deliveryRequired ? 3 : 1;
        for (int attempt = 1; ; attempt++) {
            try {
                long now = System.currentTimeMillis();
                // Each attempt gets a fresh ObjectId. ObjectIds do not guarantee insertion order across publishers.
                Document notification = new Document(invalidation).append("nodeId", localNodeId)
                        .append("timestamp", now).append("ttl", new Date(now + 60000));
                mongoClient.getDatabase(databaseName).getCollection(COLLECTION_NAME).insertOne(notification);
                return;
            } catch (RuntimeException e) {
                if (attempt >= maxAttempts) {
                    if (deliveryRequired) {
                        throw new IllegalStateException("Cannot publish shared cache snapshot invalidation: "
                                + invalidation.getString("mapName"), e);
                    }
                    logger.error("Failed to publish cache invalidation: map={}", invalidation.getString("mapName"), e);
                    return;
                }
                try {
                    TimeUnit.MILLISECONDS.sleep(100L * attempt);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while publishing shared cache snapshot invalidation: "
                            + invalidation.getString("mapName"), interrupted);
                }
            }
        }
    }

    private static ObjectId windowStart(ObjectId high) {
        long millis = high.getDate().getTime() - TimeUnit.SECONDS.toMillis(LOOKBACK_SECONDS);
        return ObjectId.getSmallestWithDate(new Date(Math.max(0, millis)));
    }

    // Preserve the startup boundary without inventing a local ObjectId for an empty collection.
    void initializeCursor() {
        try (var ids = mongoClient.getDatabase(databaseName).getCollection(COLLECTION_NAME)
                .find().projection(Projections.include("_id")).sort(Sorts.descending("_id"))
                .batchSize(BATCH_SIZE).limit(MAX_REPLAY_SCAN).iterator()) {
            ObjectId lower = null;
            while (ids.hasNext()) {
                ObjectId id = ids.next().getObjectId("_id");
                if (lower == null) {
                    lastSeenId = id;
                    lower = windowStart(id);
                }
                if (id.compareTo(lower) < 0) break;
                seen.put(id, Boolean.TRUE);
            }
        } catch (Exception e) {
            logger.warn("Could not initialize cache invalidation cursor", e);
        }
    }

    void checkAndEvictCache() {
        try {
            MongoCollection<Document> collection = mongoClient.getDatabase(databaseName).getCollection(COLLECTION_NAME);
            int replayed = lastSeenId == null ? 0 : replayLateNotifications(collection);
            var filter = lastSeenId == null ? new Document() : Filters.gt("_id", lastSeenId);
            try (var events = collection.find(filter).sort(Sorts.ascending("_id"))
                    .batchSize(BATCH_SIZE).limit(MAX_PER_POLL - replayed).iterator()) {
                while (events.hasNext()) {
                    Document event = events.next();
                    ObjectId id = event.getObjectId("_id");
                    consume(event, id);
                    lastSeenId = id;
                }
            }
        } catch (Exception e) {
            logger.error("Error checking cache invalidation events", e);
        }
    }

    // Freeze the upper bound until this sweep finishes, even if forward traffic never stops.
    // At most one batch of late payloads per poll leaves at least 9,000 slots for new events.
    private int replayLateNotifications(MongoCollection<Document> collection) {
        ObjectId upper = replayThrough == null ? lastSeenId : replayThrough;
        var lower = replayAfter == null ? Filters.gte("_id", windowStart(upper)) : Filters.gt("_id", replayAfter);
        List<ObjectId> missing = new ArrayList<>();
        ObjectId resume = null;
        try (var ids = collection.find(Filters.and(lower, Filters.lte("_id", upper)))
                .projection(Projections.include("_id")).sort(Sorts.ascending("_id"))
                .batchSize(BATCH_SIZE).limit(MAX_REPLAY_SCAN).iterator()) {
            int scanned = 0;
            while (ids.hasNext()) {
                ObjectId id = ids.next().getObjectId("_id");
                if (seen.getIfPresent(id) == null) missing.add(id);
                if (++scanned == MAX_REPLAY_SCAN || missing.size() == BATCH_SIZE) {
                    if (id.compareTo(upper) < 0) resume = id;
                    break;
                }
            }
        }
        if (!missing.isEmpty()) {
            try (var events = collection.find(Filters.in("_id", missing)).iterator()) {
                while (events.hasNext()) {
                    Document event = events.next();
                    consume(event, event.getObjectId("_id"));
                }
            }
        }
        replayAfter = resume;
        replayThrough = resume == null ? null : upper;
        return missing.size();
    }

    private void consume(Document event, ObjectId id) {
        try {
            String mapName = event.getString("mapName");
            if (mapName != null && !localNodeId.equals(event.getString("nodeId"))) {
                String key = event.getString("key");
                if (key != null) {
                    evictCache(mapName, key);
                } else if (Boolean.TRUE.equals(event.getBoolean("evictAll"))) {
                    evictCache(mapName, null);
                } else {
                    List<String> keys = event.getList("keys", String.class);
                    if (keys != null) {
                        keys.stream().filter(Objects::nonNull).forEach(k -> evictCache(mapName, k));
                    }
                }
            }
            seen.put(id, Boolean.TRUE);
        } catch (RuntimeException e) {
            // Leave failed notifications eligible for the next sweep without blocking later events.
            logger.error("Failed to process cache invalidation {}", id, e);
        }
    }

    private void evictCache(String mapName, String key) {
        IMap<String, Object> map = hazelcastInstance.getMap(mapName);
        if (key == null) {
            map.evictAll();
        } else {
            map.evict(key);
        }
    }
}
