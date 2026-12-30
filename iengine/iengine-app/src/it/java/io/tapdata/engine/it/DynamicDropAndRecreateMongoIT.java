package io.tapdata.engine.it;

import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-04.4 MongoDB 运行中动态删集合与删后重建")
class DynamicDropAndRecreateMongoIT {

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
    @DisplayName("ENG-04.4-09 MongoDB 副本集运行期 dropCollection 发出 TapDropTableEvent 且目标集合物理保留")
    void eng04_4_09_mongoDropCollectionKeepsTargetCollection() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("drp09");
        String prefix = "drp09_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String c1 = prefix + "_1";
        String c2 = prefix + "_2";
        String c3 = prefix + "_3";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "mgdrp09-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.targetMongo(), c1, c2, c3));
        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.sourceMongo(), c1, c2, c3));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceMongo().collection(c1).insertOne(new Document("_id", 1).append("name", "c1_init"));
            pair.sourceMongo().collection(c2).insertOne(new Document("_id", 2).append("name", "c2_init"));
            pair.sourceMongo().collection(c3).insertOne(new Document("_id", 3).append("name", "c3_init"));
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng044-09",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(c1, c2, c3));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(
                            TaskFixture.TableModelSpec.table(c1, Stage7ADynTableSupport.mongoIntPkFields()),
                            TaskFixture.TableModelSpec.table(c2, Stage7ADynTableSupport.mongoIntPkFields()),
                            TaskFixture.TableModelSpec.table(c3, Stage7ADynTableSupport.mongoIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), c2, 1L, Duration.ofSeconds(45));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceMongo().dropCollection(c2);
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);

            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId).contains("Drop table event will be ignored at sink node")
                            || Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId).contains("Found remove table(s)"),
                    "源 MongoDB 删除集合后必须触发动态删表事件");

            pair.sourceMongo().collection(c1).insertOne(new Document("_id", 11).append("name", "c1_cdc"));
            pair.sourceMongo().collection(c3).insertOne(new Document("_id", 31).append("name", "c3_cdc"));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), c1, 2L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), c3, 2L, Duration.ofSeconds(45));
            assertEquals(1L, pair.targetMongo().count(c2), "目标 MongoDB 的已删集合与历史文档必须完整保留");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.4-10 MongoDB 已删集合重新创建并写入新文档后移出 removeTables 恢复同步")
    void eng04_4_10_mongoRecreateDroppedCollectionResumesSync() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("drp10");
        String prefix = "drp10_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String c1 = prefix + "_1";
        String c2 = prefix + "_2";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "mgdrp10-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.targetMongo(), c1, c2));
        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.sourceMongo(), c1, c2));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceMongo().collection(c1).insertOne(new Document("_id", 1).append("name", "c1_init"));
            pair.sourceMongo().collection(c2).insertOne(new Document("_id", 2).append("name", "c2_old"));
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng044-10",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(c1, c2));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(
                            TaskFixture.TableModelSpec.table(c1, Stage7ADynTableSupport.mongoIntPkFields()),
                            TaskFixture.TableModelSpec.table(c2, Stage7ADynTableSupport.mongoIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), c2, 1L, Duration.ofSeconds(45));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceMongo().dropCollection(c2);
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> {
                        @SuppressWarnings("unchecked")
                        List<String> removed = (List<String>) org.springframework.test.util.ReflectionTestUtils.getField(srcNode, "removeTables");
                        return removed != null && removed.contains(c2);
                    },
                    "源集合删除后必须进入 removeTables");

            // 重建同名集合并写入新全量与增量文档
            pair.sourceMongo().collection(c2).insertOne(new Document("_id", 20).append("name", "c2_recreated_init"));
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(250),
                    () -> pair.targetMongo().findFirstByField(c2, "_id", 20) != null,
                    "重建集合后应移出 removeTables 并补齐新初始文档");

            pair.sourceMongo().collection(c2).insertOne(new Document("_id", 21).append("name", "c2_recreated_cdc"));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(250),
                    () -> pair.targetMongo().findFirstByField(c2, "_id", 21) != null,
                    "重建集合后后续 CDC 文档必须同步到目标库");
            assertNotNull(pair.targetMongo().findFirstByField(c2, "_id", 2), "原保留的历史文档不应丢失");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }
}
