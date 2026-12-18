package com.tapdata.tm.task.service;

import com.mongodb.MongoException;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.MetadataTransformerDto;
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
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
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
    static final long ORDINARY_LEASE_MILLIS = 90_000L;
    private static final String ORDINARY_DEADLINE = "fileModelOrdinaryDeadline";
    private static final String RELOAD_SOURCES = "fileModelReloadSources";
    // One receipt per task. Retain the outcome after releasing the lease so that a different
    // TM instance can observe the committed publication without consulting historical progress.
    private static final String RELOAD_ID = "fileModelReloadId";
    private static final String RELOAD_EDIT = "fileModelReloadEditVersion";
    private static final String RELOAD_RESULT = "fileModelReloadResult";

    enum ReloadResult {
        RUNNING, PUBLISHED, FAILED, TIMED_OUT, SUPERSEDED;

        MetadataTransformerDto.StatusEnum status() {
            return switch (this) {
                case RUNNING -> MetadataTransformerDto.StatusEnum.running;
                case PUBLISHED -> MetadataTransformerDto.StatusEnum.done;
                default -> MetadataTransformerDto.StatusEnum.error;
            };
        }
    }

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
                            inactiveOrdinary(operation.getEditVersion(), now))),
                    new Update().set(FENCE, operation.getId()).set(DEADLINE, operation.getDeadline())
                            .set(TRANSFORM_ID, transformId).unset(ORDINARY_EDIT_VERSION)
                            .unset(ORDINARY_DEADLINE).unset(RELOAD_SOURCES),
                    TaskEntity.class).getMatchedCount() != 1) {
                status.setRollbackOnly();
                return false;
            }
            return true;
        }));
    }

    public boolean beginOrdinaryTransform(TaskDto task, String transformId) {
        return beginOrdinaryTransform(task, transformId, null);
    }

    boolean beginOrdinaryTransform(TaskDto task, String transformId, Set<String> reloadSources) {
        return beginOrdinaryTransform(task, transformId, reloadSources, false);
    }

    private static Criteria liveTask(ObjectId taskId) {
        return where("_id").is(taskId).and("is_deleted").ne(true)
                .and("status").nin(TaskDto.STATUS_DELETING, TaskDto.STATUS_DELETE_FAILED);
    }

    boolean savingFileEdit(TaskDto task) {
        return mongo.exists(Query.query(liveTask(task.getId()).and("editVersion").is(task.getEditVersion())
                .and(ORDINARY_EDIT_VERSION).is(task.getEditVersion()).and(ORDINARY_DEADLINE).gt(new Date())
                .and(RELOAD_SOURCES).exists(false).and("transformed").ne(true)), TaskEntity.class);
    }

    long ordinaryLeaseEnd(TaskDto task) {
        Query query = Query.query(where("_id").is(task.getId()).and("editVersion").is(task.getEditVersion())
                .and(ORDINARY_EDIT_VERSION).is(task.getEditVersion()).and("transformed").ne(true));
        query.fields().include(ORDINARY_DEADLINE);
        var row = mongo.findOne(query, org.bson.Document.class, mongo.getCollectionName(TaskEntity.class));
        Date deadline = row == null ? null : row.getDate(ORDINARY_DEADLINE);
        return deadline == null ? 0 : deadline.getTime();
    }

    boolean beginPendingTransform(TaskDto task, String transformId) {
        return beginOrdinaryTransform(task, transformId, null, true);
    }

    private boolean beginOrdinaryTransform(TaskDto task, String transformId, Set<String> reloadSources, boolean pendingOnly) {
        Criteria snapshot = liveTask(task.getId()).and("editVersion").is(task.getEditVersion())
                .and(TRANSFORM_ID).is(task.getTransformUuid());
        // Autosave and startup recovery compete for the same pending edit, including delayed retries.
        if (pendingOnly) {
            snapshot.and("transformed").ne(true);
        }
        Criteria version = new Criteria().andOperator(snapshot, inactiveOrdinary(task.getEditVersion(), new Date()));
        long preparation = reloadSources == null ? 0 : FileSchemaRefreshService.discoveryBudget(reloadSources.size());
        Update begin = new Update().set(TRANSFORM_ID, transformId)
                .set(ORDINARY_EDIT_VERSION, task.getEditVersion())
                .set(ORDINARY_DEADLINE, Date.from(Instant.now().plusMillis(preparation + ORDINARY_LEASE_MILLIS)));
        if (reloadSources == null) {
            begin.unset(RELOAD_SOURCES).set("transformed", false);
        } else {
            // Reload keeps the current edit and its published readiness until the atomic replacement.
            recordResult(begin.set(RELOAD_SOURCES, reloadSources)
                    .set(RELOAD_ID, transformId).set(RELOAD_EDIT, task.getEditVersion()), ReloadResult.RUNNING);
        }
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

    // Start a full transform window after discovery and DAG preparation. Never revive an
    // expired claim or overwrite the owner selected by a save, DDL or another refresh.
    boolean renewReload(ObjectId taskId, String transformId) {
        Date now = new Date();
        Query claim = Query.query(new Criteria().andOperator(
                liveTask(taskId).and(TRANSFORM_ID).is(transformId).and(RELOAD_SOURCES).exists(true)
                        .and(ORDINARY_DEADLINE).gt(now),
                sameOrdinaryEditVersion(), inactiveFence(now)));
        return mongo.updateFirst(claim, new Update().set(ORDINARY_DEADLINE,
                new Date(now.getTime() + ORDINARY_LEASE_MILLIS)), TaskEntity.class).getMatchedCount() == 1;
    }

    void publishRuntimeDdl(ObjectId taskId, Runnable publication) {
        transaction.executeWithoutResult(status -> {
            // A running transform read its inputs before this DDL. Invalidate it only if the delta commits.
            Query query = Query.query(where("_id").is(taskId));
            query.fields().include(FENCE).include(RELOAD_SOURCES);
            var row = mongo.findAndModify(query, new Update().inc("fileModelPublishFence", 1)
                            .unset(FENCE).unset(DEADLINE).unset(ORDINARY_EDIT_VERSION)
                            .unset(ORDINARY_DEADLINE).unset(RELOAD_SOURCES),
                    org.bson.Document.class, mongo.getCollectionName(TaskEntity.class));
            if (row == null) {
                throw new IllegalStateException("Task disappeared while publishing runtime DDL");
            }
            if (row.containsKey(RELOAD_SOURCES)) {
                // The same transaction invalidated the reload. Its callback can no longer clear running.
                mongo.updateFirst(Query.query(where("_id").is(taskId)),
                        recordResult(new Update(), ReloadResult.SUPERSEDED), TaskEntity.class);
            }
            String refreshId = row.getString(FENCE);
            if (refreshId != null) {
                Operation active = find(refreshId);
                if (active != null) {
                    change(active, "RUNNING", "SUPERSEDED", "REFRESH_SUPERSEDED");
                }
            }
            publication.run();
        });
    }

    public boolean publishOrdinary(ObjectId taskId, String transformId, Runnable publication) {
        try {
            boolean published = publishClaimedOrdinary(taskId, transformId, publication);
            if (!published) {
                failOwnedReload(taskId, transformId, ReloadResult.SUPERSEDED);
            }
            return published;
        } catch (RuntimeException failure) {
            finishOrdinaryTransform(taskId, transformId);
            throw failure;
        }
    }

    private boolean publishClaimedOrdinary(ObjectId taskId, String transformId, Runnable publication) {
        return Boolean.TRUE.equals(transaction.execute(status -> {
            // A real write locks the task row for the transaction before any model writes.
            // A slow autosave may finish after its lease, but only until a successor changes the transform ID.
            Date now = new Date();
            Query claim = Query.query(new Criteria().andOperator(
                    liveTask(taskId).and(TRANSFORM_ID).is(transformId).and(ORDINARY_EDIT_VERSION).exists(true),
                    new Criteria().orOperator(where(RELOAD_SOURCES).exists(false), where(ORDINARY_DEADLINE).gt(now)),
                    inactiveFence(now), sameOrdinaryEditVersion()));
            claim.fields().include(RELOAD_SOURCES);
            var row = mongo.findAndModify(claim, new Update().inc("fileModelPublishFence", 1),
                    org.bson.Document.class, mongo.getCollectionName(TaskEntity.class));
            if (row == null) {
                return false;
            }
            List<String> sources = row.getList(RELOAD_SOURCES, String.class);
            List<MetadataInstancesEntity> previous = sources == null ? List.of() : models(taskId, null);
            publication.run();
            if (sources != null) {
                verifyReload(previous, models(taskId, transformId), sources);
            }
            Update finish = releaseOrdinary();
            if (sources != null) {
                recordResult(finish, ReloadResult.PUBLISHED);
            }
            // A callback may enter with a valid lease and spend the remaining time writing models.
            // Roll back those writes if we can no longer commit the matching receipt.
            Criteria owner = liveTask(taskId).and(TRANSFORM_ID).is(transformId);
            if (sources != null) {
                owner.and(ORDINARY_DEADLINE).gt(new Date());
            }
            if (mongo.updateFirst(Query.query(new Criteria().andOperator(owner, sameOrdinaryEditVersion())),
                    finish, TaskEntity.class).getMatchedCount() != 1) {
                status.setRollbackOnly();
                return false;
            }
            return true;
        }));
    }

    private List<MetadataInstancesEntity> models(ObjectId taskId, String transformId) {
        Criteria criteria = where("taskId").is(taskId.toHexString()).and("is_deleted").ne(true)
                .and("fields.0").exists(true);
        if (transformId != null) {
            criteria.and(TRANSFORM_ID).is(transformId);
        }
        Query query = Query.query(criteria);
        query.fields().include("qualified_name").include("nodeId");
        return mongo.find(query, MetadataInstancesEntity.class);
    }

    private static void verifyReload(List<MetadataInstancesEntity> previous, List<MetadataInstancesEntity> current,
                                     List<String> sources) {
        Set<String> names = current.stream().map(MetadataInstancesEntity::getQualifiedName).collect(Collectors.toSet());
        Set<String> nodes = current.stream().map(MetadataInstancesEntity::getNodeId).collect(Collectors.toSet());
        if (!nodes.containsAll(sources) || previous.stream().anyMatch(model -> !names.contains(model.getQualifiedName()))) {
            long missingSources = sources.stream().filter(id -> !nodes.contains(id)).count();
            long missingModels = previous.stream().filter(model -> !names.contains(model.getQualifiedName())).count();
            throw new IllegalStateException("Incomplete file task model reload (missing sources: " + missingSources
                    + ", missing previous models: " + missingModels + ")");
        }
    }

    private static Update releaseOrdinary() {
        return new Update().unset(ORDINARY_EDIT_VERSION).unset(ORDINARY_DEADLINE).unset(RELOAD_SOURCES);
    }

    private static Update recordResult(Update update, ReloadResult result) {
        return update.set(RELOAD_RESULT, result.name()).set(TaskDto.FIELD_TRANSFORM_STATUS, result.status().name());
    }

    private boolean failOwnedReload(ObjectId taskId, String transformId, ReloadResult result) {
        Criteria own = liveTask(taskId).and(TRANSFORM_ID).is(transformId).and(RELOAD_SOURCES).exists(true);
        Query query = Query.query(new Criteria().andOperator(own, sameOrdinaryEditVersion()));
        if (result != ReloadResult.TIMED_OUT) {
            // If a late engine failure gets here before the polling request, it must not
            // turn a real deadline expiry into a conflict or a transform error.
            Query expired = Query.query(new Criteria().andOperator(own, sameOrdinaryEditVersion(),
                    where(ORDINARY_DEADLINE).lte(new Date())));
            if (mongo.updateFirst(expired, recordResult(releaseOrdinary(), ReloadResult.TIMED_OUT),
                    TaskEntity.class).getMatchedCount() == 1) {
                return true;
            }
        }
        return mongo.updateFirst(query, recordResult(releaseOrdinary(), result), TaskEntity.class)
                .getMatchedCount() == 1;
    }

    ReloadResult reloadResult(TaskDto task, String transformId, boolean timedOut) {
        Query query = Query.query(liveTask(task.getId()).and(TRANSFORM_ID).is(transformId)
                .and("editVersion").is(task.getEditVersion()).and(RELOAD_ID).is(transformId)
                .and(RELOAD_EDIT).is(task.getEditVersion()));
        query.fields().include(RELOAD_RESULT).include(ORDINARY_DEADLINE);
        var row = mongo.findOne(query, org.bson.Document.class, mongo.getCollectionName(TaskEntity.class));
        if (row == null) {
            return ReloadResult.SUPERSEDED;
        }
        ReloadResult result = outcome(row, new Date());
        if (result == ReloadResult.TIMED_OUT || (timedOut && result == ReloadResult.RUNNING)) {
            // The publisher may already hold the transaction lock. If it committed first,
            // read that outcome instead of returning a spurious timeout.
            if (!failOwnedReload(task.getId(), transformId, ReloadResult.TIMED_OUT)) {
                row = mongo.findOne(query, org.bson.Document.class, mongo.getCollectionName(TaskEntity.class));
                return row == null ? ReloadResult.SUPERSEDED : outcome(row, new Date());
            }
            return ReloadResult.TIMED_OUT;
        }
        return result;
    }

    private static ReloadResult outcome(org.bson.Document row, Date now) {
        if (!(row.get(RELOAD_RESULT) instanceof String value)) {
            return ReloadResult.FAILED;
        }
        ReloadResult result;
        try {
            result = ReloadResult.valueOf(value);
        } catch (IllegalArgumentException unknown) {
            return ReloadResult.FAILED;
        }
        if (result == ReloadResult.RUNNING) {
            Date deadline = row.getDate(ORDINARY_DEADLINE);
            if (deadline == null || !deadline.after(now)) {
                return ReloadResult.TIMED_OUT;
            }
        }
        return result;
    }

    Map<ObjectId, ReloadResult> currentReloads(List<ObjectId> taskIds) {
        Query query = Query.query(where("_id").in(taskIds).and(RELOAD_RESULT).exists(true));
        query.fields().include(TRANSFORM_ID).include("editVersion").include(RELOAD_ID)
                .include(RELOAD_EDIT).include(RELOAD_RESULT).include(ORDINARY_DEADLINE);
        Map<ObjectId, ReloadResult> results = new HashMap<>();
        Date now = new Date();
        for (var row : mongo.find(query, org.bson.Document.class, mongo.getCollectionName(TaskEntity.class))) {
            if (row.get(RELOAD_ID) == null || !Objects.equals(row.get(RELOAD_ID), row.get(TRANSFORM_ID))
                    || !Objects.equals(row.get(RELOAD_EDIT), row.get("editVersion"))) {
                continue;
            }
            results.put(row.getObjectId("_id"), outcome(row, now));
        }
        return results;
    }

    void finishOrdinaryTransform(ObjectId taskId, String transformId) {
        if (!failOwnedReload(taskId, transformId, ReloadResult.FAILED)) {
            mongo.updateFirst(Query.query(where("_id").is(taskId).and(TRANSFORM_ID).is(transformId)
                    .and(ORDINARY_EDIT_VERSION).exists(true).and(RELOAD_SOURCES).exists(false)),
                    releaseOrdinary(), TaskEntity.class);
        }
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

    private static Criteria inactiveOrdinary(String editVersion, Date now) {
        return new Criteria().norOperator(where(ORDINARY_EDIT_VERSION).is(editVersion).and(ORDINARY_DEADLINE).gt(now));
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
