package com.tapdata.tm.messagequeue;

import com.mongodb.MongoClientSettings;
import com.mongodb.client.ListIndexesIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.result.DeleteResult;
import com.mongodb.client.result.UpdateResult;
import org.bson.BsonArray;
import org.bson.BsonBoolean;
import org.bson.BsonDateTime;
import org.bson.BsonDocument;
import org.bson.BsonNull;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.convert.MongoConverter;
import org.springframework.data.mongodb.core.mapping.MongoMappingContext;
import org.springframework.data.mongodb.core.query.Query;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.Date;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Thread-safe in-memory MongoDB store dedicated to MessageQueue L1/L2 integration tests.
 * Supports atomic single-document removal, BSON query/update evaluation, index lifecycle, and collMod.
 */
public final class InMemoryMessageQueueMongo {

    private final Map<ObjectId, Document> documents = new LinkedHashMap<>();
    private final List<Document> indexes = new ArrayList<>();
    private final MongoTemplate mongoTemplate;
    private final MongoCollection<Document> collection;
    private final MongoDatabase database;

    @SuppressWarnings("unchecked")
    public InMemoryMessageQueueMongo() {
        indexes.add(new Document("name", "_id_").append("key", new Document("_id", 1)));

        this.mongoTemplate = mock(MongoTemplate.class);
        this.collection = mock(MongoCollection.class);
        this.database = mock(MongoDatabase.class);
        MongoConverter converter = mock(MongoConverter.class);
        MongoMappingContext mappingContext = new MongoMappingContext();

        when(mongoTemplate.getConverter()).thenReturn(converter);
        doReturn(mappingContext).when(converter).getMappingContext();
        when(mongoTemplate.getCollection("MessageQueue")).thenReturn(collection);
        when(mongoTemplate.getDb()).thenReturn(database);

        when(mongoTemplate.insert(any(MessageQueue.class), eq("MessageQueue"))).thenAnswer(inv -> {
            MessageQueue entity = inv.getArgument(0);
            insertEntity(entity);
            return entity;
        });

        when(mongoTemplate.find(any(Query.class), eq(MessageQueue.class), eq("MessageQueue"))).thenAnswer(inv -> {
            Query query = inv.getArgument(0);
            return findEntities(query);
        });

        when(mongoTemplate.find(any(Query.class), eq(MessageQueue.class))).thenAnswer(inv -> {
            Query query = inv.getArgument(0);
            return findEntities(query);
        });

        when(mongoTemplate.remove(any(Query.class), eq(MessageQueue.class), eq("MessageQueue"))).thenAnswer(inv -> {
            Query query = inv.getArgument(0);
            return removeByQuery(query);
        });

        when(collection.listIndexes()).thenAnswer(inv -> {
            ListIndexesIterable<Document> iterable = mock(ListIndexesIterable.class);
            List<Document> snapshot = snapshotIndexes();
            when(iterable.into(any())).thenAnswer(intoInv -> {
                Collection<Document> target = intoInv.getArgument(0);
                target.addAll(snapshot);
                return target;
            });
            return iterable;
        });

        when(collection.createIndex(any(Bson.class), any(IndexOptions.class))).thenAnswer(inv -> {
            Bson key = inv.getArgument(0);
            IndexOptions options = inv.getArgument(1);
            return createIndex(key, options);
        });

        org.mockito.Mockito.doAnswer(inv -> {
            String name = inv.getArgument(0);
            dropIndex(name);
            return null;
        }).when(collection).dropIndex(anyString());

        when(database.runCommand(any(Bson.class))).thenAnswer(inv -> {
            Bson cmd = inv.getArgument(0);
            return runCommand(cmd);
        });

        when(collection.deleteMany(any(Bson.class))).thenAnswer(inv -> {
            Bson filter = inv.getArgument(0);
            return deleteMany(filter);
        });

        when(collection.updateMany(any(Bson.class), any(Bson.class))).thenAnswer(inv -> {
            Bson filter = inv.getArgument(0);
            Bson update = inv.getArgument(1);
            return updateMany(filter, update);
        });
    }

    public MongoTemplate template() {
        return mongoTemplate;
    }

    public synchronized void insertRawDocument(Document doc) {
        Document copy = new Document(doc);
        ObjectId id = copy.getObjectId("_id");
        if (id == null) {
            id = new ObjectId();
            copy.put("_id", id);
        }
        documents.put(id, copy);
    }

    public synchronized void addRawIndex(Document indexDoc) {
        indexes.add(new Document(indexDoc));
    }

    public synchronized List<Document> snapshotDocuments() {
        List<Document> copy = new ArrayList<>(documents.size());
        for (Document doc : documents.values()) {
            copy.add(new Document(doc));
        }
        return copy;
    }

    public synchronized Document findRawById(ObjectId id) {
        Document doc = documents.get(id);
        return doc == null ? null : new Document(doc);
    }

    public synchronized List<Document> snapshotIndexes() {
        List<Document> copy = new ArrayList<>(indexes.size());
        for (Document idx : indexes) {
            copy.add(new Document(idx));
        }
        return copy;
    }

    public synchronized long countDocuments() {
        return documents.size();
    }

    private synchronized void insertEntity(MessageQueue entity) {
        ObjectId id = entity.getId();
        if (id == null) {
            id = new ObjectId();
            entity.setId(id);
        }
        Document doc = new Document("_id", id);
        if (entity.getType() != null) doc.put("type", entity.getType());
        if (entity.getData() != null) doc.put("data", entity.getData());
        if (entity.getSender() != null) doc.put("sender", entity.getSender());
        if (entity.getReceiver() != null) doc.put("receiver", entity.getReceiver());
        if (entity.getCreateAt() != null) doc.put("createTime", entity.getCreateAt());
        if (entity.getLastUpdAt() != null) doc.put("last_updated", entity.getLastUpdAt());
        documents.put(id, doc);
    }

    private synchronized List<MessageQueue> findEntities(Query query) {
        Document filter = query.getQueryObject();
        List<Document> matched = new ArrayList<>();
        for (Document doc : documents.values()) {
            if (matchesDocumentFilter(doc, filter)) {
                matched.add(doc);
            }
        }
        Document sortObj = query.getSortObject();
        if (sortObj != null && sortObj.containsKey("_id")) {
            int dir = sortObj.getInteger("_id", 1);
            matched.sort(dir >= 0
                    ? Comparator.comparing(d -> d.getObjectId("_id"))
                    : Comparator.comparing((Document d) -> d.getObjectId("_id")).reversed());
        }
        List<MessageQueue> result = new ArrayList<>(matched.size());
        for (Document doc : matched) {
            MessageQueue entity = new MessageQueue();
            entity.setId(doc.getObjectId("_id"));
            entity.setType(doc.getString("type"));
            entity.setData(doc.get("data"));
            entity.setSender(doc.getString("sender"));
            entity.setReceiver(doc.getString("receiver"));
            entity.setCreateAt(doc.getDate("createTime"));
            entity.setLastUpdAt(doc.getDate("last_updated"));
            result.add(entity);
        }
        return result;
    }

    private synchronized DeleteResult removeByQuery(Query query) {
        Document filter = query.getQueryObject();
        long removed = 0L;
        Iterator<Map.Entry<ObjectId, Document>> it = documents.entrySet().iterator();
        while (it.hasNext()) {
            if (matchesDocumentFilter(it.next().getValue(), filter)) {
                it.remove();
                removed++;
            }
        }
        return DeleteResult.acknowledged(removed);
    }

    private synchronized String createIndex(Bson key, IndexOptions options) {
        BsonDocument keyBson = key.toBsonDocument(Document.class, MongoClientSettings.getDefaultCodecRegistry());
        Document keyDoc = Document.parse(keyBson.toJson());
        String name = options.getName();
        Document idx = new Document("name", name).append("key", keyDoc);
        Long expire = options.getExpireAfter(TimeUnit.SECONDS);
        if (expire != null) {
            idx.append("expireAfterSeconds", expire);
        }
        if (options.isBackground()) {
            idx.append("background", true);
        }
        indexes.add(idx);
        return name;
    }

    private synchronized void dropIndex(String name) {
        indexes.removeIf(idx -> Objects.equals(name, idx.getString("name")));
    }

    private synchronized Document runCommand(Bson cmd) {
        BsonDocument bson = cmd.toBsonDocument(Document.class, MongoClientSettings.getDefaultCodecRegistry());
        if (bson.containsKey("collMod") && bson.containsKey("index")) {
            BsonDocument indexSpec = bson.getDocument("index");
            Document keyPattern = Document.parse(indexSpec.getDocument("keyPattern").toJson());
            long expire = indexSpec.getNumber("expireAfterSeconds").longValue();
            for (Document idx : indexes) {
                if (keyPattern.equals(idx.get("key"))) {
                    idx.put("expireAfterSeconds", expire);
                    return new Document("ok", 1.0);
                }
            }
            throw new IllegalStateException("Index not found for collMod: " + keyPattern);
        }
        return new Document("ok", 1.0);
    }

    private synchronized DeleteResult deleteMany(Bson filter) {
        BsonDocument bson = filter.toBsonDocument(Document.class, MongoClientSettings.getDefaultCodecRegistry());
        long deleted = 0L;
        Iterator<Map.Entry<ObjectId, Document>> it = documents.entrySet().iterator();
        while (it.hasNext()) {
            if (matchesBsonFilter(it.next().getValue(), bson)) {
                it.remove();
                deleted++;
            }
        }
        return DeleteResult.acknowledged(deleted);
    }

    private synchronized UpdateResult updateMany(Bson filter, Bson update) {
        BsonDocument filterBson = filter.toBsonDocument(Document.class, MongoClientSettings.getDefaultCodecRegistry());
        BsonDocument updateBson = update.toBsonDocument(Document.class, MongoClientSettings.getDefaultCodecRegistry());
        long matched = 0L;
        long modified = 0L;
        for (Document doc : documents.values()) {
            if (matchesBsonFilter(doc, filterBson)) {
                matched++;
                if (updateBson.containsKey("$set")) {
                    BsonDocument setDoc = updateBson.getDocument("$set");
                    for (Map.Entry<String, BsonValue> entry : setDoc.entrySet()) {
                        doc.put(entry.getKey(), fromBsonValue(entry.getValue()));
                    }
                    modified++;
                }
            }
        }
        return UpdateResult.acknowledged(matched, modified, null);
    }

    private static boolean matchesDocumentFilter(Document doc, Document filter) {
        for (Map.Entry<String, Object> entry : filter.entrySet()) {
            String field = entry.getKey();
            Object expected = entry.getValue();
            Object actual = doc.get(field);
            if (expected instanceof Document opDoc) {
                for (Map.Entry<String, Object> op : opDoc.entrySet()) {
                    switch (op.getKey()) {
                        case "$gte":
                            if (!(actual instanceof Date actualDate) || !(op.getValue() instanceof Date bound)
                                    || actualDate.before(bound)) {
                                return false;
                            }
                            break;
                        case "$gt":
                            if (actual instanceof ObjectId aId && op.getValue() instanceof ObjectId bId) {
                                if (aId.compareTo(bId) <= 0) return false;
                            } else if (actual instanceof Date aDate && op.getValue() instanceof Date bDate) {
                                if (!aDate.after(bDate)) return false;
                            } else {
                                return false;
                            }
                            break;
                        case "$in":
                            if (!(op.getValue() instanceof Collection<?> col) || !col.contains(actual)) {
                                return false;
                            }
                            break;
                        default:
                            throw new UnsupportedOperationException("Unsupported operator: " + op.getKey());
                    }
                }
            } else if (!Objects.equals(actual, expected)) {
                return false;
            }
        }
        return true;
    }

    private static boolean matchesBsonFilter(Document doc, BsonDocument filter) {
        for (Map.Entry<String, BsonValue> entry : filter.entrySet()) {
            String key = entry.getKey();
            BsonValue val = entry.getValue();
            if ("$or".equals(key)) {
                BsonArray arr = val.asArray();
                boolean any = false;
                for (BsonValue item : arr) {
                    if (matchesBsonFilter(doc, item.asDocument())) {
                        any = true;
                        break;
                    }
                }
                if (!any) return false;
            } else if (val.isDocument()) {
                BsonDocument opDoc = val.asDocument();
                for (Map.Entry<String, BsonValue> op : opDoc.entrySet()) {
                    switch (op.getKey()) {
                        case "$lt":
                            Object actualLt = doc.get(key);
                            if (!(actualLt instanceof Date actualDate) || !op.getValue().isDateTime()) {
                                return false;
                            }
                            if (actualDate.getTime() >= op.getValue().asDateTime().getValue()) {
                                return false;
                            }
                            break;
                        case "$exists":
                            boolean shouldExist = op.getValue().asBoolean().getValue();
                            if (doc.containsKey(key) != shouldExist) {
                                return false;
                            }
                            break;
                        case "$eq":
                            if (!Objects.equals(doc.get(key), fromBsonValue(op.getValue()))) {
                                return false;
                            }
                            break;
                        default:
                            throw new UnsupportedOperationException("Unsupported BSON operator: " + op.getKey());
                    }
                }
            } else if (val instanceof BsonNull) {
                if (doc.get(key) != null) {
                    return false;
                }
            } else if (!Objects.equals(doc.get(key), fromBsonValue(val))) {
                return false;
            }
        }
        return true;
    }

    private static Object fromBsonValue(BsonValue val) {
        if (val == null || val.isNull()) return null;
        if (val instanceof BsonDateTime dt) return new Date(dt.getValue());
        if (val instanceof BsonBoolean b) return b.getValue();
        if (val.isString()) return val.asString().getValue();
        if (val.isInt32()) return val.asInt32().getValue();
        if (val.isInt64()) return val.asInt64().getValue();
        if (val.isObjectId()) return val.asObjectId().getValue();
        return val;
    }
}
