package com.tapdata.tm.task.service;

import com.mongodb.MongoException;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.metadatainstance.entity.MetadataInstancesEntity;
import com.tapdata.tm.task.entity.TaskEntity;
import lombok.Data;
import org.bson.types.ObjectId;
import org.springframework.data.annotation.Id;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.Date;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.Supplier;

import static org.springframework.data.mongodb.core.query.Criteria.where;

@Component
public class FileSchemaRefreshStore {
    private static final String FENCE = "fileModelRefreshOperation";
    private static final String DEADLINE = "fileModelRefreshDeadline";
    private static final String TRANSFORM_ID = "transformUuid";
    private static final String ORDINARY_EDIT_VERSION = "fileModelOrdinaryEditVersion";
    private final MongoTemplate mongo;
    private final TransactionTemplate transaction;

    public FileSchemaRefreshStore(MongoTemplate mongo) {
        this.mongo = mongo;
        this.transaction = new TransactionTemplate(new MongoTransactionManager(mongo.getMongoDatabaseFactory()));
    }

    @Data
    @Document("FileSchemaRefreshOperation")
    public static class Operation {
        @Id
        private String id;
        private ObjectId taskId;
        private String nodeId;
        private String requestId;
        private String editVersion;
        private String inputFingerprint;
        private String state;
        private String transformId;
        private String errorCode;
        private Date deadline;
        private MetadataInstancesDto model;
        private MetadataInstancesDto publishedModel;
    }

    public Operation insert(Operation operation) {
        return mongo.insert(operation);
    }

    public Operation find(String id) {
        return mongo.findById(id, Operation.class);
    }

    public Operation published(ObjectId taskId, TableNode node) {
        return mongo.findOne(Query.query(where("taskId").is(taskId).and("nodeId").is(node.getId())
                        .and("inputFingerprint").is(inputFingerprint(node)).and("state").is("SUCCEEDED"))
                .with(Sort.by(Sort.Direction.DESC, "transformId")), Operation.class);
    }

    public static String inputFingerprint(TableNode node) {
        Map<String, Object> config = node.getNodeConfig() == null ? Map.of() : new TreeMap<>(node.getNodeConfig());
        String json = JsonUtil.toJsonUseJackson(new Object[]{node.getConnectionId(), node.getTableName(), config});
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(json.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    static Criteria legacyFileModel(TableNode node) {
        String connectionId = node.getConnectionId();
        return new Criteria().andOperator(
                where("nodeId").is(null).and("original_name").is(node.getTableName()),
                new Criteria().orOperator(where("source._id").is(connectionId),
                        where("source.id").is(new ObjectId(connectionId))));
    }

    void recordLegacyInput(ObjectId taskId, TableNode node, boolean uniqueSource) {
        Criteria model = where("nodeId").is(node.getId());
        if (uniqueSource) {
            model = new Criteria().orOperator(model, legacyFileModel(node));
        }
        mongo.updateMulti(Query.query(new Criteria().andOperator(
                        where("taskId").is(taskId.toHexString()).and("fileModelInputFingerprint").is(null), model)),
                Update.update("fileModelInputFingerprint", inputFingerprint(node)), MetadataInstancesEntity.class);
    }

    public boolean begin(Operation operation, String transformId, MetadataInstancesDto model) {
        try {
            return claimRefresh(operation, transformId, model);
        } catch (RuntimeException failure) {
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                if (cause instanceof MongoException mongoError
                        && mongoError.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)) {
                    return false;
                }
            }
            throw failure;
        }
    }

    private boolean claimRefresh(Operation operation, String transformId, MetadataInstancesDto model) {
        return Boolean.TRUE.equals(transaction.execute(status -> {
            Date now = new Date();
            if (mongo.updateFirst(Query.query(where("_id").is(operation.getId()).and("state").is("PENDING")
                            .and("deadline").gt(now)),
                    new Update().set("state", "RUNNING").set("transformId", transformId).set("model", model),
                    Operation.class).getMatchedCount() != 1) {
                return false;
            }
            if (mongo.updateFirst(Query.query(new Criteria().andOperator(
                            where("_id").is(operation.getTaskId()).and("editVersion").is(operation.getEditVersion()),
                            olderTransform(transformId), inactiveFence(now),
                            new Criteria().norOperator(where(ORDINARY_EDIT_VERSION).is(operation.getEditVersion())
                                    .and("transformed").is(false)))),
                    new Update().set(FENCE, operation.getId()).set(DEADLINE, operation.getDeadline())
                            .set(TRANSFORM_ID, transformId).unset(ORDINARY_EDIT_VERSION),
                    TaskEntity.class).getMatchedCount() != 1) {
                status.setRollbackOnly();
                return false;
            }
            return true;
        }));
    }

    public boolean beginOrdinaryTransform(TaskDto task, String transformId) {
        Criteria version = where("_id").is(task.getId()).and("editVersion").is(task.getEditVersion())
                .and(TRANSFORM_ID).is(task.getTransformUuid());
        Update begin = new Update().set(TRANSFORM_ID, transformId)
                .set(ORDINARY_EDIT_VERSION, task.getEditVersion()).set("transformed", false);
        if (mongo.updateFirst(Query.query(new Criteria().andOperator(version, olderTransform(transformId),
                inactiveFence(new Date()))), begin, TaskEntity.class).getMatchedCount() == 1) {
            return true;
        }

        return Boolean.TRUE.equals(transaction.execute(status -> {
            Query query = Query.query(new Criteria().andOperator(version, olderTransform(transformId)));
            query.fields().include(FENCE);
            var row = mongo.findOne(query, org.bson.Document.class, mongo.getCollectionName(TaskEntity.class));
            if (row == null) {
                return false;
            }
            String activeId = row.getString(FENCE);
            Operation active = activeId == null ? null : find(activeId);
            if (active == null || Objects.equals(active.getEditVersion(), task.getEditVersion())) {
                return mongo.updateFirst(Query.query(new Criteria().andOperator(version, olderTransform(transformId),
                        inactiveFence(new Date()))), begin, TaskEntity.class).getMatchedCount() == 1;
            }
            if (mongo.updateFirst(Query.query(new Criteria().andOperator(version, olderTransform(transformId),
                            where(FENCE).is(activeId))), begin.unset(FENCE).unset(DEADLINE),
                    TaskEntity.class).getMatchedCount() != 1) {
                return false;
            }
            change(active, "RUNNING", "SUPERSEDED", "TASK_VERSION_CHANGED");
            return true;
        }));
    }

    public boolean publishOrdinary(ObjectId taskId, String transformId, Runnable publication) {
        return Boolean.TRUE.equals(transaction.execute(status -> {
            // A real write locks the task row for the transaction before any model writes.
            if (mongo.updateFirst(Query.query(new Criteria().andOperator(
                            where("_id").is(taskId).and(TRANSFORM_ID).is(transformId),
                            inactiveFence(new Date()),
                            sameOrdinaryEditVersion())),
                    new Update().inc("fileModelPublishFence", 1), TaskEntity.class).getMatchedCount() != 1) {
                return false;
            }
            publication.run();
            finishOrdinaryTransform(taskId, transformId);
            return true;
        }));
    }

    void finishOrdinaryTransform(ObjectId taskId, String transformId) {
        mongo.updateFirst(Query.query(where("_id").is(taskId).and(TRANSFORM_ID).is(transformId)),
                new Update().unset(ORDINARY_EDIT_VERSION), TaskEntity.class);
    }

    public boolean publish(Operation operation, Supplier<MetadataInstancesDto> publication) {
        return Boolean.TRUE.equals(transaction.execute(status -> {
            if (mongo.updateFirst(Query.query(where("_id").is(operation.getTaskId())
                            .and(FENCE).is(operation.getId()).and(DEADLINE).gt(new Date())
                            .and("editVersion").is(operation.getEditVersion())
                            .and(TRANSFORM_ID).is(operation.getTransformId())),
                    new Update().inc("fileModelPublishFence", 1), TaskEntity.class).getMatchedCount() != 1) {
                return false;
            }
            MetadataInstancesDto publishedModel = Objects.requireNonNull(publication.get());
            if (mongo.updateFirst(Query.query(where("_id").is(operation.getId()).and("state").is("RUNNING")),
                    new Update().set("state", "SUCCEEDED").set("publishedModel", publishedModel),
                    Operation.class).getMatchedCount() != 1) {
                status.setRollbackOnly();
                return false;
            }
            clearFence(operation);
            return true;
        }));
    }

    static boolean isExpired(Operation operation) {
        return operation.getDeadline() != null && !operation.getDeadline().toInstant().isAfter(Instant.now());
    }

    public Operation expire(Operation operation) {
        if (operation != null && ("PENDING".equals(operation.getState()) || "RUNNING".equals(operation.getState()))
                && isExpired(operation)) {
            stop(operation, "FAILED", "REFRESH_TIMEOUT");
            return find(operation.getId());
        }
        return operation;
    }

    public void stop(Operation operation, String state, String errorCode) {
        transaction.executeWithoutResult(status -> {
            if (change(operation, "PENDING", state, errorCode) || change(operation, "RUNNING", state, errorCode)) {
                clearFence(operation);
            }
        });
    }

    public void stopDiscovery(Operation operation, String state, String errorCode) {
        change(operation, "PENDING", state, errorCode);
    }

    private boolean change(Operation operation, String before, String after, String errorCode) {
        Update update = new Update().set("state", after).set("errorCode", errorCode);
        if (!Objects.equals(after, "SUCCEEDED")) {
            update.unset("model");
        }
        return mongo.updateFirst(Query.query(where("_id").is(operation.getId()).and("state").is(before)),
                update, Operation.class).getMatchedCount() == 1;
    }

    private void clearFence(Operation operation) {
        mongo.updateFirst(Query.query(where("_id").is(operation.getTaskId()).and(FENCE).is(operation.getId())),
                new Update().unset(FENCE).unset(DEADLINE), TaskEntity.class);
    }

    private static Criteria sameOrdinaryEditVersion() {
        return Criteria.expr(() -> new org.bson.Document("$eq", List.of("$editVersion", "$" + ORDINARY_EDIT_VERSION)));
    }

    private static Criteria olderTransform(String transformId) {
        return new Criteria().orOperator(where(TRANSFORM_ID).is(null), where(TRANSFORM_ID).lt(transformId));
    }

    private static Criteria inactiveFence(Date now) {
        return new Criteria().orOperator(where(FENCE).is(null), where(DEADLINE).lte(now));
    }
}
