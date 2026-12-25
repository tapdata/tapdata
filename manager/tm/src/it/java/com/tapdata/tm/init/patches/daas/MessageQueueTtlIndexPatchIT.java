package com.tapdata.tm.init.patches.daas;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.IndexOptions;
import com.tapdata.tm.messagequeue.InMemoryMessageQueueMongo;
import com.tapdata.tm.messagequeue.MessageQueue;
import com.tapdata.tm.messagequeue.repository.MessageQueueRepository;
import io.tapdata.testsupport.MongoTestGate;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * L1 集成测试：验证 MessageQueueRepository 落库 createTime/last_updated、claimMessage 原子消费，
 * 以及 V4_26_2_MessageQueue_TTL_Index 对存量 30 天 TTL 索引、升级前无 last_updated 文档及超窗积压的幂等升级契约。
 * 当配置 TAPDATA_IT_MONGO_URI / TAPDATA_TEST_MONGO_URI 时直连隔离 MongoDB 库验证；否则在内存 Mongo 契约存储上无条件执行（CI 零跳过）。
 */
@Timeout(30)
@Tag("tm-l1-lite")
class MessageQueueTtlIndexPatchIT {

    private static final Instant FIXED_IN_MEMORY_NOW = Instant.parse("2026-12-17T02:00:00Z");

    private static String externalMongoUri() {
        MongoTestGate.Resolution resolution = MongoTestGate.probeConfigured();
        return resolution.isPresent() ? MongoTestGate.requireMongoUri() : null;
    }

    @Test
    @DisplayName("MessageQueueRepository新建文档同步写入createTime与last_updated，claimMessage原子删除且不可重复认领")
    void should_persist_create_time_and_last_updated_and_claim_atomically() {
        String uri = externalMongoUri();
        if (uri != null) {
            String dbName = MongoTestGate.resolveDatabaseName(uri, "tap13500_mq_repo");
            try (MongoClient client = MongoClients.create(uri)) {
                MongoTemplate mongoTemplate = new MongoTemplate(new SimpleMongoClientDatabaseFactory(client, dbName));
                try {
                    verifyRepositoryContract(mongoTemplate, mongoTemplate.getCollection("MessageQueue"));
                } finally {
                    MongoTestGate.cleanupDatabase(client, uri, dbName);
                }
            }
        } else {
            InMemoryMessageQueueMongo inMemory = new InMemoryMessageQueueMongo();
            MessageQueueRepository repository = new MessageQueueRepository(inMemory.template());

            MessageQueue entity = new MessageQueue();
            entity.setType("pipe");
            entity.setReceiver("engine-1");
            entity.setData("payload");
            repository.save(entity);

            assertNotNull(entity.getId());
            Document stored = inMemory.findRawById(entity.getId());
            assertNotNull(stored);
            assertNotNull(stored.getDate("createTime"), "createTime must be persisted");
            assertNotNull(stored.getDate("last_updated"), "last_updated must be persisted for TTL index");
            assertEquals(stored.getDate("createTime"), stored.getDate("last_updated"));

            assertTrue(repository.claimMessage(entity.getId()), "First claim must succeed");
            assertFalse(repository.claimMessage(entity.getId()), "Second claim must fail");
            assertNull(inMemory.findRawById(entity.getId()), "Claimed document must be removed");
        }
    }

    private static void verifyRepositoryContract(MongoTemplate mongoTemplate, MongoCollection<Document> collection) {
        MessageQueueRepository repository = new MessageQueueRepository(mongoTemplate);
        MessageQueue entity = new MessageQueue();
        entity.setType("pipe");
        entity.setReceiver("engine-1");
        entity.setData("payload");
        repository.save(entity);

        assertNotNull(entity.getId());
        Document stored = collection.find(new Document("_id", entity.getId())).first();
        assertNotNull(stored);
        assertNotNull(stored.getDate("createTime"));
        assertNotNull(stored.getDate("last_updated"));
        assertEquals(stored.getDate("createTime"), stored.getDate("last_updated"));

        assertTrue(repository.claimMessage(entity.getId()));
        assertFalse(repository.claimMessage(entity.getId()));
        assertNull(collection.find(new Document("_id", entity.getId())).first());
    }

    @Test
    @DisplayName("V4_26_2_MessageQueue_TTL_Index幂等收敛TTL至3600s、建立复合索引并清理超窗积压与升级前缺last_updated文档")
    void should_tighten_ttl_add_compound_index_clean_backlog_and_remain_idempotent() {
        String uri = externalMongoUri();
        if (uri != null) {
            // Use current wall clock on real MongoDB so the background TTL monitor never prematurely deletes recent docs
            Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
            String dbName = MongoTestGate.resolveDatabaseName(uri, "tap13500_mq_patch");
            try (MongoClient client = MongoClients.create(uri)) {
                MongoTemplate mongoTemplate = new MongoTemplate(new SimpleMongoClientDatabaseFactory(client, dbName));
                try {
                    MongoCollection<Document> col = mongoTemplate.getCollection(V4_26_2_MessageQueue_TTL_Index.COLLECTION_NAME);
                    col.createIndex(new Document("last_updated", 1),
                            new IndexOptions().name("last_updated_1").expireAfter(2592000L, TimeUnit.SECONDS));

                    ObjectId staleId = new ObjectId();
                    ObjectId missingCreateId = new ObjectId();
                    ObjectId recentLegacyMissingLastUpdId = new ObjectId();
                    ObjectId recentWithLastUpdId = new ObjectId();
                    Date preservedLastUpdated = Date.from(now.minusSeconds(300));

                    col.insertMany(List.of(
                            new Document("_id", staleId).append("receiver", "engine-1")
                                    .append("createTime", Date.from(now.minusSeconds(14L * 86400))),
                            new Document("_id", missingCreateId).append("receiver", "engine-1"),
                            new Document("_id", recentLegacyMissingLastUpdId).append("receiver", "engine-1")
                                    .append("createTime", Date.from(now.minusSeconds(60))),
                            new Document("_id", recentWithLastUpdId).append("receiver", "engine-1")
                                    .append("createTime", Date.from(now.minusSeconds(300)))
                                    .append("last_updated", preservedLastUpdated)
                    ));

                    Clock fixedClock = Clock.fixed(now, ZoneOffset.UTC);
                    V4_26_2_MessageQueue_TTL_Index.migrate(mongoTemplate, fixedClock);

                    assertPatchOutcome(col.listIndexes().into(new ArrayList<>()),
                            col.find(new Document("_id", staleId)).first(),
                            col.find(new Document("_id", missingCreateId)).first(),
                            col.find(new Document("_id", recentLegacyMissingLastUpdId)).first(),
                            col.find(new Document("_id", recentWithLastUpdId)).first(),
                            preservedLastUpdated);

                    // Second run must remain strictly idempotent
                    V4_26_2_MessageQueue_TTL_Index.migrate(mongoTemplate, fixedClock);
                    assertEquals(1L, col.countDocuments());
                } finally {
                    MongoTestGate.cleanupDatabase(client, uri, dbName);
                }
            }
        } else {
            Instant now = FIXED_IN_MEMORY_NOW;
            InMemoryMessageQueueMongo inMemory = new InMemoryMessageQueueMongo();
            inMemory.addRawIndex(new Document("name", "last_updated_1")
                    .append("key", new Document("last_updated", 1))
                    .append("expireAfterSeconds", 2592000L));

            ObjectId staleId = new ObjectId();
            ObjectId missingCreateId = new ObjectId();
            ObjectId recentLegacyMissingLastUpdId = new ObjectId();
            ObjectId recentWithLastUpdId = new ObjectId();
            Date preservedLastUpdated = Date.from(now.minusSeconds(300));

            inMemory.insertRawDocument(new Document("_id", staleId).append("receiver", "engine-1")
                    .append("createTime", Date.from(now.minusSeconds(14L * 86400))));
            inMemory.insertRawDocument(new Document("_id", missingCreateId).append("receiver", "engine-1"));
            inMemory.insertRawDocument(new Document("_id", recentLegacyMissingLastUpdId).append("receiver", "engine-1")
                    .append("createTime", Date.from(now.minusSeconds(60))));
            inMemory.insertRawDocument(new Document("_id", recentWithLastUpdId).append("receiver", "engine-1")
                    .append("createTime", Date.from(now.minusSeconds(300)))
                    .append("last_updated", preservedLastUpdated));

            Clock fixedClock = Clock.fixed(now, ZoneOffset.UTC);
            V4_26_2_MessageQueue_TTL_Index.migrate(inMemory.template(), fixedClock);

            assertPatchOutcome(inMemory.snapshotIndexes(),
                    inMemory.findRawById(staleId),
                    inMemory.findRawById(missingCreateId),
                    inMemory.findRawById(recentLegacyMissingLastUpdId),
                    inMemory.findRawById(recentWithLastUpdId),
                    preservedLastUpdated);

            // Second run must remain strictly idempotent
            V4_26_2_MessageQueue_TTL_Index.migrate(inMemory.template(), fixedClock);
            assertEquals(1L, inMemory.countDocuments());
            assertEquals(3, inMemory.snapshotIndexes().size());
        }
    }

    private static void assertPatchOutcome(
            List<Document> indexes,
            Document staleDoc,
            Document missingCreateDoc,
            Document recentLegacyMissingLastUpdDoc,
            Document recentWithLastUpdDoc,
            Date preservedLastUpdated) {
        Document ttlIdx = indexes.stream()
                .filter(idx -> new Document("last_updated", 1).equals(idx.get("key")))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Missing last_updated TTL index"));
        assertEquals(V4_26_2_MessageQueue_TTL_Index.TTL_SECONDS,
                ttlIdx.get("expireAfterSeconds", Number.class).longValue());

        boolean hasCompoundIndex = indexes.stream()
                .anyMatch(idx -> new Document("receiver", 1).append("createTime", 1).equals(idx.get("key")));
        assertTrue(hasCompoundIndex, "Missing (receiver, createTime) compound index");

        assertNull(staleDoc, "Backlog document older than TTL window must be deleted");
        assertNull(missingCreateDoc, "Document without createTime must be deleted");
        assertNull(recentLegacyMissingLastUpdDoc,
                "Pre-upgrade legacy document missing last_updated must be deleted to prevent rolling-upgrade replay");
        assertNotNull(recentWithLastUpdDoc, "Recent upgraded document with last_updated must be retained");
        assertEquals(preservedLastUpdated, recentWithLastUpdDoc.getDate("last_updated"),
                "Existing last_updated must not be overwritten");
    }
}
