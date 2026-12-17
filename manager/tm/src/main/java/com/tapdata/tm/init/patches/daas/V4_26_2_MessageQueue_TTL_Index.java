package com.tapdata.tm.init.patches.daas;

import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.result.DeleteResult;
import com.tapdata.tm.init.PatchType;
import com.tapdata.tm.init.PatchVersion;
import com.tapdata.tm.init.patches.AbsPatch;
import com.tapdata.tm.init.patches.PatchAnnotation;
import com.tapdata.tm.utils.SpringContextHelper;
import io.tapdata.utils.AppType;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.core.MongoTemplate;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Tightens {@code MessageQueue} TTL to 3600 seconds, adds {@code (receiver, createTime)} index,
 * and purges stale backlog documents and pre-upgrade legacy documents missing {@code last_updated}
 * so they cannot be replayed after upgrade.
 * <p>Uses patch version {@code 4.26-3} because {@code 4.26-2.json} already occupies {@code DAAS:4.26-2};
 * class name is kept for compatibility with separated business and IT commits.</p>
 */
@PatchAnnotation(appType = AppType.DAAS, version = "4.26-3")
public class V4_26_2_MessageQueue_TTL_Index extends AbsPatch {
    private static final Logger log = LoggerFactory.getLogger(V4_26_2_MessageQueue_TTL_Index.class);

    public static final String COLLECTION_NAME = "MessageQueue";
    public static final String TTL_INDEX_NAME = "last_updated_1";
    public static final String TTL_FALLBACK_INDEX_NAME = "last_updated_ttl_1";
    public static final String RECEIVER_CREATE_TIME_INDEX_NAME = "receiver_1_createTime_1";
    public static final String RECEIVER_CREATE_TIME_FALLBACK_INDEX_NAME = "receiver_createTime_idx";
    public static final long TTL_SECONDS = 3600L;
    static final int MONGO_ERROR_INDEX_NOT_FOUND = 27;

    public V4_26_2_MessageQueue_TTL_Index(PatchType type, PatchVersion version) {
        super(type, version);
    }

    @Override
    public void run() {
        log.info("Execute java patch: {}...", getClass().getName());
        MongoTemplate mongoTemplate = SpringContextHelper.getBean(MongoTemplate.class);
        if (mongoTemplate == null) {
            log.warn("MongoTemplate bean unavailable, skipping {}", getClass().getName());
            return;
        }
        migrate(mongoTemplate, Clock.systemUTC());
    }

    public static void migrate(MongoTemplate mongoTemplate) {
        migrate(mongoTemplate, Clock.systemUTC());
    }

    public static void migrate(MongoTemplate mongoTemplate, Clock clock) {
        Clock effectiveClock = clock == null ? Clock.systemUTC() : clock;
        MongoCollection<Document> collection = mongoTemplate.getCollection(COLLECTION_NAME);
        List<Document> indexes = listIndexesSafely(collection);
        ensureTtlIndex(mongoTemplate, collection, indexes);
        ensureReceiverCreateTimeIndex(collection, listIndexesSafely(collection));
        cleanupLegacyAndStale(collection, effectiveClock);
    }

    static void ensureTtlIndex(MongoTemplate mongoTemplate, MongoCollection<Document> collection, List<Document> indexes) {
        Document expectedKey = new Document("last_updated", 1);
        Document existingByKey = indexes.stream()
                .filter(index -> expectedKey.equals(index.get("key")))
                .findFirst()
                .orElse(null);

        String targetIndexName = TTL_INDEX_NAME;
        if (existingByKey != null) {
            Number expire = existingByKey.get("expireAfterSeconds", Number.class);
            if (expire != null && expire.longValue() == TTL_SECONDS) {
                return;
            }
            String existingName = existingByKey.getString("name");
            if (expire != null) {
                try {
                    mongoTemplate.getDb().runCommand(new Document("collMod", COLLECTION_NAME)
                            .append("index", new Document("keyPattern", expectedKey)
                                    .append("expireAfterSeconds", TTL_SECONDS)));
                    return;
                } catch (RuntimeException e) {
                    log.warn("collMod failed for {}.{} ({}), recreating TTL index", COLLECTION_NAME, existingName, e.getMessage());
                }
            }
            if (existingName != null) {
                dropIndexIgnoringNotFound(collection, existingName);
                targetIndexName = existingName;
            }
        } else {
            targetIndexName = resolveAvailableIndexName(indexes, TTL_INDEX_NAME, TTL_FALLBACK_INDEX_NAME);
            if (targetIndexName == null) {
                return;
            }
        }

        collection.createIndex(expectedKey, new IndexOptions()
                .name(targetIndexName)
                .expireAfter(TTL_SECONDS, TimeUnit.SECONDS)
                .background(true));
    }

    static void ensureReceiverCreateTimeIndex(MongoCollection<Document> collection, List<Document> indexes) {
        Document expectedKey = new Document("receiver", 1).append("createTime", 1);
        boolean keyExists = indexes.stream().anyMatch(index -> expectedKey.equals(index.get("key")));
        if (keyExists) {
            return;
        }
        String targetIndexName = resolveAvailableIndexName(
                indexes, RECEIVER_CREATE_TIME_INDEX_NAME, RECEIVER_CREATE_TIME_FALLBACK_INDEX_NAME);
        if (targetIndexName == null) {
            return;
        }
        collection.createIndex(expectedKey, new IndexOptions()
                .name(targetIndexName)
                .background(true));
    }

    static void cleanupLegacyAndStale(MongoCollection<Document> collection, Clock clock) {
        Date cutoff = Date.from(clock.instant().minusSeconds(TTL_SECONDS));

        DeleteResult deleted = collection.deleteMany(Filters.or(
                Filters.lt("createTime", cutoff),
                Filters.exists("createTime", false),
                Filters.exists("last_updated", false),
                Filters.eq("last_updated", null)
        ));
        log.info("MessageQueue patch completed: deletedLegacyOrStale={}", deleted.getDeletedCount());
    }

    private static void dropIndexIgnoringNotFound(MongoCollection<Document> collection, String indexName) {
        try {
            collection.dropIndex(indexName);
        } catch (MongoCommandException e) {
            if (e.getErrorCode() == MONGO_ERROR_INDEX_NOT_FOUND) {
                log.warn("Index {}.{} was already dropped concurrently, continuing index creation",
                        COLLECTION_NAME, indexName);
                return;
            }
            throw e;
        }
    }

    private static String resolveAvailableIndexName(List<Document> indexes, String preferredName, String fallbackName) {
        if (indexes.stream().noneMatch(index -> preferredName.equals(index.getString("name")))) {
            return preferredName;
        }
        if (indexes.stream().noneMatch(index -> fallbackName.equals(index.getString("name")))) {
            log.warn("Index name {} on {} exists with a different key pattern, creating index with fallback name {}",
                    preferredName, COLLECTION_NAME, fallbackName);
            return fallbackName;
        }
        log.warn("Skip creating index on {} because both {} and {} are occupied by different key patterns",
                COLLECTION_NAME, preferredName, fallbackName);
        return null;
    }

    private static List<Document> listIndexesSafely(MongoCollection<Document> collection) {
        List<Document> result = new ArrayList<>();
        try {
            collection.listIndexes().into(result);
        } catch (RuntimeException e) {
            log.debug("listIndexes returned error for {} (collection may not exist yet): {}", COLLECTION_NAME, e.getMessage());
        }
        return result;
    }
}
