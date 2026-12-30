package io.tapdata.engine.it;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.CreateCollectionOptions;
import com.mongodb.client.model.ValidationOptions;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-07.6 同构 MongoDB↔MongoDB 双活多语句事务、异常吞没缺陷与 lsid 过滤边界（MongoDB 副本集）")
class DoubleActiveMongoIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithoutDbForge();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-07.6-06 同构 MongoDB↔MongoDB 双活手动多语句事务正常同步与对端整事务过滤")
    void eng07_6_06_mongoDoubleActiveManualMultiStatementTxAndWholeTxDrop() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("da_mtx");
        String t1 = pair.table() + "_c1";
        String t2 = pair.table() + "_c2";
        String uriA = String.valueOf(pair.sourceSpec().config.get("uri"));
        String dbAName = String.valueOf(pair.sourceSpec().config.get("database"));
        String uriB = String.valueOf(pair.targetSpec().config.get("uri"));
        String dbBName = String.valueOf(pair.targetSpec().config.get("database"));

        String taskA2B = harness.newObjectIdHex();
        String taskB2A = harness.newObjectIdHex();
        String srcNodeA = "da06-a-src-" + taskA2B.substring(16);
        String tgtNodeB = "da06-b-tgt-" + taskA2B.substring(16);
        String srcNodeB = "da06-b-src-" + taskB2A.substring(16);
        String tgtNodeA = "da06-a-tgt-" + taskB2A.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> pair.sourceMongo().dropCollection(t1));
        cleanup.register(() -> pair.sourceMongo().dropCollection(t2));
        cleanup.register(() -> pair.sourceMongo().dropCollection(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
        cleanup.register(() -> pair.targetMongo().dropCollection(t1));
        cleanup.register(() -> pair.targetMongo().dropCollection(t2));
        cleanup.register(() -> pair.targetMongo().dropCollection(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
        cleanup.register(() -> harness.stopIfRunning(taskA2B));
        cleanup.register(() -> harness.stopIfRunning(taskB2A));

        Throwable primary = null;
        try (MongoClient clientA = MongoClients.create(uriA);
             MongoClient clientB = MongoClients.create(uriB)) {
            MongoDatabase dbA = clientA.getDatabase(dbAName);
            MongoDatabase dbB = clientB.getDatabase(dbBName);
            dbA.createCollection(t1);
            dbA.createCollection(t2);
            dbB.createCollection(t1);
            dbB.createCollection(t2);

            startMongoDoubleActivePair(pair, List.of(t1, t2), taskA2B, taskB2A, srcNodeA, tgtNodeB, srcNodeB, tgtNodeA);

            // A 端手动多语句事务写多集合（不含 _tap_double_active）
            try (ClientSession s = clientA.startSession()) {
                s.startTransaction();
                dbA.getCollection(t1).insertOne(s, new Document("_id", 1).append("name", "tx1_a"));
                dbA.getCollection(t2).insertOne(s, new Document("_id", 2).append("name", "tx2_a"));
                s.commitTransaction();
            }

            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), t1, 1L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), t2, 1L, Duration.ofSeconds(45));

            Document markerB = dbB.getCollection(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE)
                    .find(new Document("_id", "aaaaaaaa")).first();
            assertNotNull(markerB, "B 端必须写入 _tap_double_active(_id='aaaaaaaa') 标记文档");
            Long tsB = markerB.getLong("ts");
            assertNotNull(tsB);

            // 验证 A 端 ChangeStream 凭 lsid UUID 整事务丢弃零回弹
            ItAssertions.assertRemainsTrue(Duration.ofSeconds(3), Duration.ofMillis(300), () -> {
                Document curB = dbB.getCollection(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE)
                        .find(new Document("_id", "aaaaaaaa")).first();
                Document curA = dbA.getCollection(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE)
                        .find(new Document("_id", "aaaaaaaa")).first();
                return curB != null && tsB.equals(curB.getLong("ts"))
                        && curA == null
                        && pair.sourceMongo().count(t1) == 1L
                        && pair.sourceMongo().count(t2) == 1L;
            }, "多语句事务同步后不得回弹刷新对端 _tap_double_active");

            harness.stopCleanly(taskA2B);
            harness.stopCleanly(taskB2A);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.6-07 MongodbWriter 双活自建事务异常被吞导致静默丢批缺陷核查")
    void eng07_6_07_mongodbWriterDoubleActiveSwallowsTransactionExceptionAndDropsBatch() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("da_swallow");
        String table = pair.table();
        String uriB = String.valueOf(pair.targetSpec().config.get("uri"));
        String dbBName = String.valueOf(pair.targetSpec().config.get("database"));
        String taskId = harness.newObjectIdHex();
        String srcNode = "da07-src-" + taskId.substring(16);
        String tgtNode = "da07-tgt-" + taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> pair.sourceMongo().dropCollection(table));
        cleanup.register(() -> pair.sourceMongo().dropCollection(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
        cleanup.register(() -> pair.targetMongo().dropCollection(table));
        cleanup.register(() -> pair.targetMongo().dropCollection(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try (MongoClient clientB = MongoClients.create(uriB)) {
            MongoDatabase dbB = clientB.getDatabase(dbBName);
            // 通过 $jsonSchema validator 强制要求 name 为 string，构造真实服务端写拒绝对照
            Document validator = new Document("$jsonSchema", new Document("bsonType", "object")
                    .append("required", List.of("name"))
                    .append("properties", new Document("name", new Document("bsonType", "string"))));
            dbB.createCollection(table, new CreateCollectionOptions()
                    .validationOptions(new ValidationOptions().validator(validator)));

            // 启动一个双活 Mongo→Mongo 任务以取得真实 mongodb-connector ClassLoader 与目标 ConnectorNode
            TaskDto task = Stage6DEoSupport.stampTaskForMetrics(TaskDtoBuilder.buildDoubleActiveTask(
                    taskId, "it-eng07607", pair.sourceSpec().id, pair.targetSpec().id, List.of(table)));
            Stage6DEoSupport.isolateNodes(task, srcNode, tgtNode);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNode, List.of(TaskFixture.TableModelSpec.table(table, mongoFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 90);

            ConnectorNode mongoTgtNode = Stage6DEoSupport.findRunningConnectorNode(
                    cn -> cn.getConnector() != null
                            && cn.getConnector().getClass().getName().contains("MongodbConnector")
                            && cn.getConnectorContext() != null
                            && cn.getConnectorContext().getNodeConfig() != null
                            && Boolean.TRUE.equals(cn.getConnectorContext().getNodeConfig().get("doubleActive")));
            if (mongoTgtNode == null) {
                throw new AssertionError("未找到 doubleActive=true 的 MongodbConnector 实例");
            }

            // 直接通过运行中双活目标 ConnectorNode 自身的 writeRecord 入口写入违例文档
            TapTable tapTable = new TapTable(table);
            tapTable.add(new TapField("_id", "INT32").tapType(new TapNumber().minValue(BigDecimal.valueOf(Integer.MIN_VALUE)).maxValue(BigDecimal.valueOf(Integer.MAX_VALUE))).primaryKeyPos(1));
            tapTable.add(new TapField("name", "STRING").tapType(new TapString(255L, false)));

            // 故意传整型 name=12345 触发真实 MongoDB $jsonSchema DocumentValidationFailure
            TapInsertRecordEvent invalidEv = TapInsertRecordEvent.create().table(table)
                    .after(new LinkedHashMap<>(Map.of("_id", 777, "name", 12345)));
            AtomicReference<Throwable> writeErr = new AtomicReference<>();
            Consumer<WriteListResult<io.tapdata.entity.event.dml.TapRecordEvent>> noop = r -> { };
            try {
                mongoTgtNode.getConnectorFunctions().getWriteRecordFunction()
                        .writeRecord(mongoTgtNode.getConnectorContext(), List.of(invalidEv), tapTable, noop);
            } catch (Throwable t) {
                writeErr.set(t);
            }
            long persistedCount = dbB.getCollection(table).countDocuments();
            boolean exactOldSilentDrop = writeErr.get() == null && persistedCount == 0L;
            boolean exactFixed = writeErr.get() != null && persistedCount == 0L;
            assertTrue(exactOldSilentDrop || exactFixed,
                    "出现非预期结果: writeErr=" + writeErr.get() + ", persistedCount=" + persistedCount);

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#147/ENG-DEF-TBD-6D-06",
                    "tapdata-connectors MongodbWriter#writeRecord (L114-L125) 在无外层 clientSession 自建事务分支 catch (Exception) 后仅 abortTransaction() 而未重新抛出，导致校验/写冲突异常被吞、整批静默丢失且返回成功",
                    "DocumentValidationFailure 后 writeRecord 必须向上抛出校验异常，不得静默吞没返回成功",
                    () -> {
                        Throwable err = writeErr.get();
                        assertNotNull(err, "DocumentValidationFailure 后 writeRecord 必须向上抛出校验异常，不得静默吞没返回成功（persistedCount=" + persistedCount + "）");
                        String errDesc = err.getClass().getName() + ": " + err.getMessage();
                        assertTrue(errDesc.contains("MongoWriteException")
                                        || errDesc.contains("TapCodeException")
                                        || errDesc.contains("validation")
                                        || errDesc.contains("121"),
                                "抛出的异常类型或消息应体现 MongoDB 校验失败（DocumentValidationFailure/121），实际=" + errDesc);
                    });

            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.6-08 MongodbV4StreamReader 双活 lsid 过滤边界与单边停启续读零震荡")
    void eng07_6_08_mongoDoubleActiveNoLsidPassthroughStopResumeAndSessionReuseBoundary() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("da_lsid");
        String table = pair.table();
        String uriA = String.valueOf(pair.sourceSpec().config.get("uri"));
        String dbAName = String.valueOf(pair.sourceSpec().config.get("database"));
        String uriB = String.valueOf(pair.targetSpec().config.get("uri"));
        String dbBName = String.valueOf(pair.targetSpec().config.get("database"));

        String taskA2B = harness.newObjectIdHex();
        String taskB2A = harness.newObjectIdHex();
        String srcNodeA = "da08-a-src-" + taskA2B.substring(16);
        String tgtNodeB = "da08-b-tgt-" + taskA2B.substring(16);
        String srcNodeB = "da08-b-src-" + taskB2A.substring(16);
        String tgtNodeA = "da08-a-tgt-" + taskB2A.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> pair.sourceMongo().dropCollection(table));
        cleanup.register(() -> pair.sourceMongo().dropCollection(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
        cleanup.register(() -> pair.targetMongo().dropCollection(table));
        cleanup.register(() -> pair.targetMongo().dropCollection(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
        cleanup.register(() -> harness.stopIfRunning(taskA2B));
        cleanup.register(() -> harness.stopIfRunning(taskB2A));

        Throwable primary = null;
        try (MongoClient clientA = MongoClients.create(uriA);
             MongoClient clientB = MongoClients.create(uriB)) {
            MongoDatabase dbA = clientA.getDatabase(dbAName);
            MongoDatabase dbB = clientB.getDatabase(dbBName);
            dbA.createCollection(table);
            dbB.createCollection(table);

            startMongoDoubleActivePair(pair, List.of(table), taskA2B, taskB2A, srcNodeA, tgtNodeB, srcNodeB, tgtNodeA);

            // 1. 无 lsid 的非事务业务写正常透传不被误滤
            dbA.getCollection(table).insertOne(new Document("_id", 1).append("name", "no_lsid"));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), table, 1L, Duration.ofSeconds(45));

            // 2. 单边停启续读零震荡
            harness.stopCleanly(taskB2A);
            dbA.getCollection(table).insertOne(new Document("_id", 2).append("name", "while_paused"));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), table, 2L, Duration.ofSeconds(45));

            Map<String, Object> docB2A = Stage6DEoSupport.stampTaskDocForMetrics(
                    harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskB2A));
            assertNotNull(docB2A);
            docB2A.put("status", TaskDto.STATUS_WAIT_RUN);
            harness.tm().upsert(EngineRuntime.TASK_COLLECTION, docB2A);
            harness.trackTask(taskB2A);
            harness.runtime().awaitTaskStatus(taskB2A, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskB2A, "CDC", 90);

            dbB.getCollection(table).insertOne(new Document("_id", 3).append("name", "from_b_resumed"));
            EngineFeatureHarness.awaitMongoCount(pair.sourceMongo(), table, 3L, Duration.ofSeconds(45));
            assertEquals(3L, pair.targetMongo().count(table));

            // 3. 核验同一 ClientSession 复用（同 lsid.id UUID、不同 txnNumber）触发仅比 lsid 未校验 txnNumber 的误滤边界
            try (ClientSession reused = clientA.startSession()) {
                reused.startTransaction();
                dbA.getCollection(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE).updateOne(
                        reused, new Document("_id", "aaaaaaaa"),
                        new Document("$set", new Document("ts", System.currentTimeMillis())),
                        new com.mongodb.client.model.UpdateOptions().upsert(true));
                dbA.getCollection(table).insertOne(reused, new Document("_id", 90).append("name", "filtered_tx1"));
                reused.commitTransaction();

                reused.startTransaction();
                dbA.getCollection(table).insertOne(reused, new Document("_id", 91).append("name", "same_lsid_new_txn"));
                reused.commitTransaction();
            }

            // 写入一条普通哨兵，确保 ChangeStream 已扫过 id=91
            dbA.getCollection(table).insertOne(new Document("_id", 99).append("name", "sentinel"));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(table, "_id", 99) != null,
                    "哨兵 id=99 必须已同步到目标 B");
            Document doc90 = pair.targetMongo().findFirstByField(table, "_id", 90);
            Document doc91 = pair.targetMongo().findFirstByField(table, "_id", 91);
            assertTrue(doc90 == null && (doc91 == null || "same_lsid_new_txn".equals(doc91.getString("name"))),
                    "出现非预期结果: doc90=" + doc90 + ", doc91=" + doc91);

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#147/ENG-DEF-TBD-6D-07",
                    "tapdata-connectors MongodbV4StreamReader#emit (L261-L271) 仅按 lsid.id UUID 过滤而忽略 txnNumber，同一 ClientSession 复用后的后续独立业务事务记录被静默误滤丢数",
                    "复用同一 ClientSession 后续独立事务 _id=91 不得被误滤",
                    () -> assertNotNull(doc91, "复用同一 ClientSession 后续独立事务 _id=91 不得被误滤"));

            harness.stopCleanly(taskA2B);
            harness.stopCleanly(taskB2A);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    private static void startMongoDoubleActivePair(
            EngineFeatureHarness.DbPair pair, List<String> tables,
            String taskA2B, String taskB2A,
            String srcNodeA, String tgtNodeB, String srcNodeB, String tgtNodeA) {
        List<TaskFixture.TableModelSpec> models = new ArrayList<>();
        for (String t : tables) {
            models.add(TaskFixture.TableModelSpec.table(t, mongoFields()));
        }
        TaskDto a2b = Stage6DEoSupport.stampTaskForMetrics(TaskDtoBuilder.buildDoubleActiveTask(
                taskA2B, "it-mongo-da-a2b", pair.sourceSpec().id, pair.targetSpec().id, tables));
        Stage6DEoSupport.isolateNodes(a2b, srcNodeA, tgtNodeB);
        TaskFixture.prepareCustom(harness.runtime(), a2b, List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(srcNodeA, models));
        harness.trackTask(taskA2B);
        harness.runtime().submitTask(a2b);
        harness.runtime().awaitTaskStatus(taskA2B, 90, TaskDto.STATUS_RUNNING);
        harness.runtime().awaitSyncStage(taskA2B, "CDC", 90);

        TaskDto b2a = Stage6DEoSupport.stampTaskForMetrics(TaskDtoBuilder.buildDoubleActiveTask(
                taskB2A, "it-mongo-da-b2a", pair.targetSpec().id, pair.sourceSpec().id, tables));
        Stage6DEoSupport.isolateNodes(b2a, srcNodeB, tgtNodeA);
        TaskFixture.prepareCustom(harness.runtime(), b2a, List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(srcNodeB, models));
        harness.trackTask(taskB2A);
        harness.runtime().submitTask(b2a);
        harness.runtime().awaitTaskStatus(taskB2A, 90, TaskDto.STATUS_RUNNING);
        harness.runtime().awaitSyncStage(taskB2A, "CDC", 90);
    }

    private static List<Field> mongoFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":256}", false, 2);
        return Arrays.asList(id, name);
    }
}
