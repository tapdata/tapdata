package com.tapdata.tm.task.service;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.metadatainstance.entity.MetadataInstancesEntity;
import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.service.FileSchemaRefreshStore.Operation;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.data.mongodb.core.MongoTemplate;

import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.data.mongodb.core.query.Criteria.where;
import static org.springframework.data.mongodb.core.query.Query.query;
import static org.springframework.data.mongodb.core.query.Update.update;

@Timeout(30)
@EnabledIfSystemProperty(named = "audit.it.mongoUri", matches = ".+")
class FileSchemaRefreshStoreIT {
    private MongoClient client;
    private MongoTemplate mongo;
    private FileSchemaRefreshStore store;

    @BeforeEach
    void setUp() {
        client = MongoClients.create(System.getProperty("audit.it.mongoUri"));
        mongo = new MongoTemplate(client, "file_model_refresh_" + UUID.randomUUID().toString().replace("-", ""));
        store = new FileSchemaRefreshStore(mongo);
    }

    @AfterEach
    void tearDown() {
        mongo.getDb().drop();
        client.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"xlsx", "csv"})
    void simultaneousRequestsWithTheSameConnectionAndModelKeepTheirOwnFields(String extension) throws Exception {
        TaskDto first = task();
        TaskDto second = task();
        TableNode firstNode = node("A." + extension);
        TableNode secondNode = node("B." + extension);
        Operation firstOperation = pending(first, firstNode);
        Operation secondOperation = pending(second, secondNode);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var barrier = new CyclicBarrier(2);
            var a = pool.submit(() -> {
                barrier.await();
                refresh(firstOperation, "1001", "first_only");
                return null;
            });
            var b = pool.submit(() -> {
                barrier.await();
                refresh(secondOperation, "1001", "second_only");
                return null;
            });
            a.get();
            b.get();
        } finally {
            pool.shutdownNow();
        }

        FileSchemaRefreshStore reopened = new FileSchemaRefreshStore(mongo);
        assertThat(reopened.find(firstOperation.getId()).getTaskId()).isEqualTo(first.getId());
        assertThat(reopened.find(secondOperation.getId()).getTaskId()).isEqualTo(second.getId());
        assertThat(reopened.published(first.getId(), firstNode).getModel().getFields().get(0).getFieldName()).isEqualTo("first_only");
        assertThat(reopened.published(second.getId(), secondNode).getModel().getFields().get(0).getFieldName()).isEqualTo("second_only");
        assertThat(reopened.published(first.getId(), secondNode)).isNull();
        assertThat(fields(first.getId())).isEqualTo("first_only");
        assertThat(fields(second.getId())).isEqualTo("second_only");
    }

    @Test
    void recordsLegacyInputUsingTheRawTableNameAndTheTaskConnection() {
        TableNode node = node("A.xlsx");
        node.setConnectionId(new ObjectId().toHexString());
        node.setTableName("raw_name");
        node.setTablePrefix("renamed_");
        String taskId = new ObjectId().toHexString();
        var models = mongo.getCollection(mongo.getCollectionName(MetadataInstancesEntity.class));
        ObjectId matching = new ObjectId();
        ObjectId matchingLegacyConnection = new ObjectId();
        ObjectId differentTask = new ObjectId();
        ObjectId differentConnection = new ObjectId();
        models.insertMany(List.of(
                legacyModel(matching, taskId, node.getConnectionId()),
                legacyModel(matchingLegacyConnection, taskId, node.getConnectionId())
                        .append("source", new Document("id", new ObjectId(node.getConnectionId()))),
                legacyModel(differentTask, new ObjectId().toHexString(), node.getConnectionId()),
                legacyModel(differentConnection, taskId, new ObjectId().toHexString())));

        store.recordLegacyInput(new ObjectId(taskId), node, true);

        assertThat(models.find(new Document("_id", matching)).first())
                .containsEntry("fileModelInputFingerprint", FileSchemaRefreshStore.inputFingerprint(node));
        assertThat(models.find(new Document("_id", matchingLegacyConnection)).first())
                .containsEntry("fileModelInputFingerprint", FileSchemaRefreshStore.inputFingerprint(node));
        assertThat(models.find(new Document("_id", differentTask)).first()).doesNotContainKey("fileModelInputFingerprint");
        assertThat(models.find(new Document("_id", differentConnection)).first()).doesNotContainKey("fileModelInputFingerprint");
    }

    private Document legacyModel(ObjectId id, String taskId, String connectionId) {
        return new Document("_id", id).append("taskId", taskId).append("original_name", "raw_name")
                .append("source", new Document("_id", connectionId));
    }

    @Test
    void oldAutosaveResultCannotCompleteOrOverwriteTheRefresh() {
        TaskDto task = task();
        TableNode node = node("A.xlsx");
        assertThat(store.beginOrdinaryTransform(task, "1001")).isTrue();
        Operation refresh = pending(task, node);
        assertThat(store.begin(refresh, "1002", model("fresh"))).isFalse();
        assertThat(store.find(refresh.getId()).getState()).isEqualTo("PENDING");
        assertThat(store.publishOrdinary(task.getId(), "1001", () -> setFields(task.getId(), "saved"))).isTrue();
        assertThat(store.begin(refresh, "1002", model("fresh"))).isTrue();
        refresh.setTransformId("1002");

        store.publishOrdinary(task.getId(), "1001", () -> setFields(task.getId(), "wrong"));
        assertThat(store.find(refresh.getId()).getState()).isEqualTo("RUNNING");
        assertThat(fields(task.getId())).isEqualTo("saved");
        assertThat(store.beginOrdinaryTransform(task, "1003")).isFalse();

        assertThat(store.publish(refresh, () -> {
            setFields(task.getId(), "fresh");
            return model("fresh");
        })).isTrue();
        store.publishOrdinary(task.getId(), "1001", () -> setFields(task.getId(), "wrong"));
        store.publishOrdinary(task.getId(), "1002", () -> setFields(task.getId(), "missing operation id"));
        assertThat(fields(task.getId())).isEqualTo("fresh");
        assertThat(store.find(refresh.getId()).getState()).isEqualTo("SUCCEEDED");
        refresh(pending(task, node), "1003", "newer");
        assertThat(fields(task.getId())).isEqualTo("newer");
        assertThat(store.find(refresh.getId()).getPublishedModel().getFields().get(0).getFieldName()).isEqualTo("fresh");
    }

    @Test
    void sameTaskRefreshWaitsForTheOtherNodeToPublishBeforeReadingModels() {
        TaskDto task = task();
        TableNode excel = node("A.xlsx");
        TableNode csv = node("B.csv");
        csv.setId("csv");
        Operation first = pending(task, excel);
        Operation second = pending(task, csv);
        assertThat(store.begin(first, "1001", model("A2"))).isTrue();
        first.setTransformId("1001");
        assertThat(store.begin(second, "1002", model("B2"))).isFalse();
        assertThat(store.find(second.getId()).getState()).isEqualTo("PENDING");

        assertThat(store.publish(first, () -> {
            setFields(task.getId(), "A2,B1");
            return model("A2");
        })).isTrue();
        assertThat(store.begin(second, "1003", model("B2"))).isTrue();
        second.setTransformId("1003");
        String latest = fields(task.getId());
        assertThat(store.publish(second, () -> {
            setFields(task.getId(), latest.replace("B1", "B2"));
            return model("B2");
        })).isTrue();
        assertThat(fields(task.getId())).isEqualTo("A2,B2");
    }

    @Test
    void simultaneousClaimsForOneTaskLeaveTheOtherRefreshPending() throws Exception {
        TaskDto task = task();
        TableNode excel = node("A.xlsx");
        TableNode csv = node("B.csv");
        csv.setId("csv");
        Operation first = pending(task, excel);
        Operation second = pending(task, csv);
        var start = new CyclicBarrier(2);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var firstClaim = pool.submit(() -> {
                start.await();
                return store.begin(first, "1001", model("A2"));
            });
            var secondClaim = pool.submit(() -> {
                start.await();
                return store.begin(second, "1002", model("B2"));
            });
            assertThat(firstClaim.get()).isNotEqualTo(secondClaim.get());
            assertThat(List.of(store.find(first.getId()).getState(), store.find(second.getId()).getState()))
                    .containsExactlyInAnyOrder("RUNNING", "PENDING");
        } finally {
            pool.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"TRANSFORM_FAILED", "REFRESH_TIMEOUT"})
    void failedRefreshDoesNotInvalidateTheCompletedAutosave(String failure) {
        TaskDto task = task();
        Operation refresh = pending(task, node("A.xlsx"));
        assertThat(store.beginOrdinaryTransform(task, "1001")).isTrue();
        assertThat(store.begin(refresh, "1002", model("fresh"))).isFalse();
        assertThat(store.publishOrdinary(task.getId(), "1001", () -> {
            setFields(task.getId(), "autosaved");
            mongo.updateFirst(query(where("_id").is(task.getId())), update("transformed", true), TaskEntity.class);
        })).isTrue();
        assertThat(store.begin(refresh, "1002", model("fresh"))).isTrue();
        refresh.setTransformId("1002");
        if ("REFRESH_TIMEOUT".equals(failure)) {
            refresh.setDeadline(new Date(0));
            store.expire(refresh);
        } else {
            store.stop(refresh, "FAILED", failure);
        }
        assertThat(store.find(refresh.getId()).getErrorCode()).isEqualTo(failure);
        assertThat(fields(task.getId())).isEqualTo("autosaved");
        assertThat(mongo.findById(task.getId(), TaskEntity.class).getTransformed()).isTrue();
    }

    @Test
    void newlySavedEditSupersedesActiveRefreshAndCanPublish() {
        TaskDto task = task();
        Operation refresh = pending(task, node("A.xlsx"));
        assertThat(store.begin(refresh, "1001", model("refresh"))).isTrue();
        refresh.setTransformId("1001");

        mongo.updateFirst(query(where("_id").is(task.getId())), update("editVersion", "edit-2"),
                TaskEntity.class);
        task.setEditVersion("edit-2");
        task.setTransformUuid("1001");
        assertThat(store.beginOrdinaryTransform(task, "1002")).isTrue();

        Operation stopped = store.find(refresh.getId());
        assertThat(stopped.getState()).isEqualTo("SUPERSEDED");
        assertThat(stopped.getErrorCode()).isEqualTo("TASK_VERSION_CHANGED");
        assertThat(store.publish(refresh, () -> {
            setFields(task.getId(), "stale refresh");
            return model("stale refresh");
        })).isFalse();
        store.publishOrdinary(task.getId(), "1002", () -> setFields(task.getId(), "saved edit"));
        assertThat(fields(task.getId())).isEqualTo("saved edit");
    }

    @Test
    void ordinaryTransformPublishesOnlyForItsSavedEditVersion() {
        TaskDto task = task();
        assertThat(store.beginOrdinaryTransform(task, "1001")).isTrue();
        store.publishOrdinary(task.getId(), "1001", () -> setFields(task.getId(), "saved"));
        assertThat(fields(task.getId())).isEqualTo("saved");

        task.setTransformUuid("1001");
        assertThat(store.beginOrdinaryTransform(task, "1002")).isTrue();
        mongo.updateFirst(query(where("_id").is(task.getId())), update("editVersion", "edit-2"),
                TaskEntity.class);
        store.publishOrdinary(task.getId(), "1002", () -> setFields(task.getId(), "wrong"));
        assertThat(fields(task.getId())).isEqualTo("saved");
    }

    @Test
    void failedOrStaleConnectionReloadDoesNotRemoveThePublishedModel() {
        TaskDto task = task();
        assertThat(store.beginOrdinaryTransform(task, "1001")).isTrue();
        assertThatThrownBy(() -> store.publishOrdinary(task.getId(), "1001", () -> {
            setFields(task.getId(), "failed reload");
            throw new IllegalStateException("controlled reload publication failure");
        })).isInstanceOf(IllegalStateException.class);
        store.finishOrdinaryTransform(task.getId(), "1001");
        assertThat(fields(task.getId())).isEqualTo("old");

        refresh(pending(task, node("A.xlsx")), "1002", "title refresh");
        assertThat(store.publishOrdinary(task.getId(), "1001", () -> setFields(task.getId(), "stale reload"))).isFalse();
        assertThat(fields(task.getId())).isEqualTo("title refresh");
    }

    @Test
    void failedDiscoveryEmptyModelAndFailedPublicationKeepPersistedFields() {
        TaskDto task = task();
        TableNode node = node("A.xlsx");
        refresh(pending(task, node), "1001", "published");
        for (String reason : List.of("DISCOVERY_FAILED", "EMPTY_MODEL")) {
            Operation operation = pending(task, node);
            store.stopDiscovery(operation, "FAILED", reason);
            assertThat(store.find(operation.getId()).getErrorCode()).isEqualTo(reason);
            assertThat(fields(task.getId())).isEqualTo("published");
        }

        Operation operation = pending(task, node);
        assertThat(store.begin(operation, "1002", model("wrong"))).isTrue();
        operation.setTransformId("1002");
        assertThatThrownBy(() -> store.publish(operation, () -> {
            setFields(task.getId(), "wrong");
            throw new IllegalStateException("controlled publication failure");
        })).isInstanceOf(IllegalStateException.class);
        store.stop(operation, "FAILED", "TRANSFORM_FAILED");

        FileSchemaRefreshStore reopened = new FileSchemaRefreshStore(mongo);
        assertThat(reopened.find(operation.getId()).getState()).isEqualTo("FAILED");
        assertThat(reopened.published(task.getId(), node).getModel().getFields().get(0).getFieldName()).isEqualTo("published");
        assertThat(fields(task.getId())).isEqualTo("published");
    }

    private void refresh(Operation operation, String transformId, String field) {
        assertThat(store.begin(operation, transformId, model(field))).isTrue();
        operation.setTransformId(transformId);
        assertThat(store.publish(operation, () -> {
            setFields(operation.getTaskId(), field);
            return model(field);
        })).isTrue();
    }

    private TaskDto task() {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setEditVersion("edit-1");
        mongo.insert(new Document("_id", task.getId()).append("editVersion", "edit-1"),
                mongo.getCollectionName(TaskEntity.class));
        mongo.insert(new Document("_id", task.getId()).append("field", "old"), "TestNodeModel");
        return task;
    }

    private void setFields(ObjectId taskId, String value) {
        mongo.updateFirst(query(where("_id").is(taskId)), update("field", value), "TestNodeModel");
    }

    private String fields(ObjectId id) {
        return mongo.findById(id, Document.class, "TestNodeModel").getString("field");
    }

    private static TableNode node(String file) {
        TableNode node = new TableNode();
        node.setId("source");
        node.setConnectionId("connection");
        node.setTableName("same_model");
        node.setNodeConfig(Map.of("includePattern", file));
        return node;
    }

    private static MetadataInstancesDto model(String name) {
        MetadataInstancesDto model = new MetadataInstancesDto();
        model.setName("same_model");
        Field field = new Field();
        field.setFieldName(name);
        model.setFields(List.of(field));
        return model;
    }

    private Operation pending(TaskDto task, TableNode node) {
        Operation operation = new Operation();
        operation.setId(UUID.randomUUID().toString());
        operation.setTaskId(task.getId());
        operation.setNodeId(node.getId());
        operation.setRequestId(operation.getId());
        operation.setEditVersion(task.getEditVersion());
        operation.setInputFingerprint(FileSchemaRefreshStore.inputFingerprint(node));
        operation.setState("PENDING");
        operation.setDeadline(Date.from(Instant.now().plusSeconds(60)));
        return store.insert(operation);
    }
}
