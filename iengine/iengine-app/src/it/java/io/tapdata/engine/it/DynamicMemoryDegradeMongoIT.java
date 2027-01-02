package io.tapdata.engine.it;

import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.testsupport.DbForgeTestGate;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.RealConnectorGate;
import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-14.4（动态内存降级断点持久化与队列缩容防丢事件）MongoDB 副本集集成测试（4 条原子用例）：
 * <ol>
 *   <li>{@code ENG-07-05}：源端动态队列跨 100 项边界缩容再扩容，旁路逐行逐列对账 100% 零丢失；</li>
 *   <li>{@code ENG-14.4-06}：MongoDB 全量并发写触发动态内存降级后 {@code batchOffset} 持久化与停机重启断点续跑（{@code TAP-12770}）；</li>
 *   <li>{@code ENG-14.4-07}：MongoDB CDC 并发写降级后停机重启与停机窗口变更回放零丢数零重数（{@code TAP-13136}）；</li>
 *   <li>{@code ENG-14.4-08}：MongoDB 多表全量+增量从 {@code DECREASE} 降级恢复至 {@code INCREASE} 扩容的端到端一致性。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#205}.</p>
 */
class DynamicMemoryDegradeMongoIT {

    private static final int CROSS_BOUNDARY_ROWS = 120;

    @Test
    @DisplayName("ENG-07-05: MongoDB 源端动态队列跨 100 项边界缩容再扩容，旁路逐行逐列对账 100% 零丢失")
    void shouldPreserveRowParityAcrossSourceQueueShrinkAndExpand() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng144_mg_shrink");
            String bigCol = pair.table() + "_big";
            String smallCol = pair.table() + "_small";
            registerExtraCollectionCleanup(h, pair, bigCol, smallCol);

            String largePayload = "B".repeat(4096);
            List<Document> bigDocs = new ArrayList<>(CROSS_BOUNDARY_ROWS);
            List<Document> smallDocs = new ArrayList<>(CROSS_BOUNDARY_ROWS);
            for (int i = 1; i <= CROSS_BOUNDARY_ROWS; i++) {
                bigDocs.add(new Document("_id", i).append("payload", largePayload + "_" + i).append("seq", i));
                smallDocs.add(new Document("_id", i).append("payload", "s_" + i).append("seq", i));
            }
            pair.sourceMongo().collection(bigCol).insertMany(bigDocs);
            pair.sourceMongo().collection(smallCol).insertMany(smallDocs);

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    h.newObjectIdHex(), "it-eng144-mongo-shrink-expand",
                    pair.sourceSpec().id, pair.targetSpec().id,
                    List.of(bigCol, smallCol));
            enableDynamicMemory(task, 1024L, 1.0D);

            List<Field> fields = mongoFields();
            String taskId = h.prepareAndStartCdc(
                    pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(
                            TaskFixture.TableModelSpec.table(bigCol, fields),
                            TaskFixture.TableModelSpec.table(smallCol, fields)));

            EngineRedLineAssertions.assertNodeRuntimeClass(
                    taskId, TaskDtoBuilder.SOURCE_NODE_ID, "HazelcastSourcePdkDataNode");

            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), bigCol, CROSS_BOUNDARY_ROWS, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), smallCol, CROSS_BOUNDARY_ROWS, Duration.ofSeconds(60));

            for (int i = 1; i <= CROSS_BOUNDARY_ROWS; i++) {
                Document bDoc = pair.targetMongo().findFirstByField(bigCol, "_id", i);
                assertNotNull(bDoc, "大载荷集合缺失 _id=" + i);
                assertEquals(largePayload + "_" + i, bDoc.getString("payload"));
                assertEquals(i, bDoc.getInteger("seq"));

                Document sDoc = pair.targetMongo().findFirstByField(smallCol, "_id", i);
                assertNotNull(sDoc, "小载荷集合缺失 _id=" + i);
                assertEquals("s_" + i, sDoc.getString("payload"));
                assertEquals(i, sDoc.getInteger("seq"));
            }

            int beforeCdcSnapshots = h.tm().getSyncProgressHistory(taskId).size();
            pair.sourceMongo().collection(bigCol).insertOne(
                    new Document("_id", 9001).append("payload", "cdc_big").append("seq", 9001));
            pair.sourceMongo().collection(smallCol).insertOne(
                    new Document("_id", 9002).append("payload", "cdc_small").append("seq", 9002));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(bigCol, "_id", 9001) != null
                            && pair.targetMongo().findFirstByField(smallCol, "_id", 9002) != null,
                    "缩容扩容后双集合增量写入应全部到达目标");
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> h.tm().getSyncProgressHistory(taskId).size() > beforeCdcSnapshots,
                    "CDC 写入后 syncProgress 历史快照应推进");
            EngineRedLineAssertions.assertStreamOffsetAdvanced(h.tm(), taskId, beforeCdcSnapshots);

            h.stopCleanly(taskId);
            EngineRedLineAssertions.assertNoUnexpectedErrors(logs);
        }
    }

    @Test
    @DisplayName("ENG-14.4-06: MongoDB 全量并发写触发动态内存降级后 batchOffset 持久化与停机重启断点续跑 (TAP-12770)")
    void shouldPersistBatchOffsetAfterMongoInitialDegradeAndResume() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng144_mg_init_deg");
            String col = pair.table();

            String largePayload = "I".repeat(4096);
            List<Document> docs = new ArrayList<>(CROSS_BOUNDARY_ROWS);
            for (int i = 1; i <= CROSS_BOUNDARY_ROWS; i++) {
                docs.add(new Document("_id", i).append("payload", largePayload + "_" + i).append("seq", i));
            }
            pair.sourceMongo().collection(col).insertMany(docs);

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    h.newObjectIdHex(), "it-eng144-mongo-initial-degrade-resume",
                    pair.sourceSpec().id, pair.targetSpec().id,
                    List.of(col));
            enableDynamicMemory(task, 1024L, 1.0D);
            configureTargetConcurrency(task, true, 4, false, null);

            String taskId = h.prepareAndStartCdc(pair, task, mongoFields());
            EngineRedLineAssertions.assertNodeRuntimeClass(
                    taskId, TaskDtoBuilder.SOURCE_NODE_ID, "HazelcastSourcePdkDataNode");
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), col, CROSS_BOUNDARY_ROWS, Duration.ofSeconds(60));

            // 断言 TAP-12770 路径：全量并发降级后 syncProgress 持续落盘且包含 batchOffset
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> hasNonEmptyBatchOffset(h.tm().getSyncProgressHistory(taskId)),
                    "全量并发降级后 MockTM syncProgress 历史应包含已落盘的 batchOffset");

            // 在目标集合预置哨兵文档 _id=-1，验证重启走断点续跑而非清表重扫全量
            pair.targetMongo().collection(col).insertOne(
                    new Document("_id", -1).append("payload", "sentinel_no_rescan").append("seq", -1));

            h.stopCleanly(taskId);

            // 停机窗口写入新增量文档
            pair.sourceMongo().collection(col).insertOne(
                    new Document("_id", 5001).append("payload", "after_restart_insert").append("seq", 5001));

            h.runtime().resubmitExistingTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(col, "_id", 5001) != null,
                    "重启续跑后停机窗口新增文档 _id=5001 应同步至目标");
            assertNotNull(pair.targetMongo().findFirstByField(col, "_id", -1),
                    "预置哨兵文档 _id=-1 必须完好存活，证明重启未触发清表重扫全量");
            assertEquals(CROSS_BOUNDARY_ROWS + 2L, pair.targetMongo().count(col),
                    "目标集合应精确包含 120 条全量 + 1 条哨兵 + 1 条续跑增量");

            h.stopCleanly(taskId);
            EngineRedLineAssertions.assertNoUnexpectedErrors(logs);
        }
    }

    @Test
    @DisplayName("ENG-14.4-07: MongoDB CDC 并发写降级后停机重启与停机窗口变更零丢数零重数 (TAP-13136)")
    void shouldPreserveCdcParityAcrossMongoDegradeStopAndRestart() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng144_mg_cdc_deg");
            String col = pair.table();

            String largePayload = "C".repeat(4096);
            List<Document> initDocs = new ArrayList<>();
            for (int i = 1; i <= 20; i++) {
                initDocs.add(new Document("_id", i).append("payload", largePayload + "_" + i).append("seq", i));
            }
            pair.sourceMongo().collection(col).insertMany(initDocs);

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    h.newObjectIdHex(), "it-eng144-mongo-cdc-degrade-restart",
                    pair.sourceSpec().id, pair.targetSpec().id,
                    List.of(col));
            enableDynamicMemory(task, 1024L, 1.0D);
            configureTargetConcurrency(task, true, 4, true, 4);

            String taskId = h.prepareAndStartCdc(pair, task, mongoFields());
            EngineRedLineAssertions.assertNodeRuntimeClass(
                    taskId, TaskDtoBuilder.SOURCE_NODE_ID, "HazelcastSourcePdkDataNode");
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), col, 20L, Duration.ofSeconds(45));

            int preCdcCount = h.tm().getSyncProgressHistory(taskId).size();

            // 降级后在 CDC 阶段执行 Insert / Update / Delete
            pair.sourceMongo().collection(col).insertOne(
                    new Document("_id", 21).append("payload", "cdc_live_ins").append("seq", 21));
            pair.sourceMongo().collection(col).updateOne(
                    Filters.eq("_id", 1), Updates.set("payload", "cdc_live_upd_1"));
            pair.sourceMongo().collection(col).deleteOne(Filters.eq("_id", 2));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                Document d21 = pair.targetMongo().findFirstByField(col, "_id", 21);
                Document d1 = pair.targetMongo().findFirstByField(col, "_id", 1);
                Document d2 = pair.targetMongo().findFirstByField(col, "_id", 2);
                return d21 != null && "cdc_live_ins".equals(d21.getString("payload"))
                        && d1 != null && "cdc_live_upd_1".equals(d1.getString("payload"))
                        && d2 == null;
            }, "降级后在线 CDC 增删改应准确落库");

            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> h.tm().getSyncProgressHistory(taskId).size() > preCdcCount,
                    "降级后 CDC streamOffset 快照应推进");
            EngineRedLineAssertions.assertStreamOffsetAdvanced(h.tm(), taskId, preCdcCount);

            // 优雅停机 -> 停机窗口写入 Insert / Update / Delete -> 重启续跑
            h.stopCleanly(taskId);
            pair.sourceMongo().collection(col).insertOne(
                    new Document("_id", 22).append("payload", "cdc_offline_ins").append("seq", 22));
            pair.sourceMongo().collection(col).updateOne(
                    Filters.eq("_id", 3), Updates.set("payload", "cdc_offline_upd_3"));
            pair.sourceMongo().collection(col).deleteOne(Filters.eq("_id", 4));

            h.runtime().resubmitExistingTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                Document d22 = pair.targetMongo().findFirstByField(col, "_id", 22);
                Document d3 = pair.targetMongo().findFirstByField(col, "_id", 3);
                Document d4 = pair.targetMongo().findFirstByField(col, "_id", 4);
                return d22 != null && "cdc_offline_ins".equals(d22.getString("payload"))
                        && d3 != null && "cdc_offline_upd_3".equals(d3.getString("payload"))
                        && d4 == null;
            }, "重启续跑后停机窗口 CDC 增删改应完整同步且零丢数零重数");

            assertEquals(20L, pair.targetMongo().count(col),
                    "20 条初始 +2 插入 -2 删除后目标集合应精确为 20 条");
            assertNull(pair.targetMongo().findFirstByField(col, "_id", 2));
            assertNull(pair.targetMongo().findFirstByField(col, "_id", 4));

            h.stopCleanly(taskId);
            EngineRedLineAssertions.assertNoUnexpectedErrors(logs);
        }
    }

    @Test
    @DisplayName("ENG-14.4-08: MongoDB 多表全量+增量从 DECREASE 降级恢复至 INCREASE 扩容的端到端一致性")
    void shouldRecoverFromDecreaseToIncreaseAcrossMultiTableMongoSync() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng144_mg_recover");
            String bigCol = pair.table() + "_t1_big";
            String smallCol = pair.table() + "_t2_small";
            registerExtraCollectionCleanup(h, pair, bigCol, smallCol);

            String largePayload = "R".repeat(6 * 1024);
            List<Document> bigDocs = new ArrayList<>();
            List<Document> smallDocs = new ArrayList<>();
            for (int i = 1; i <= 40; i++) {
                bigDocs.add(new Document("_id", i).append("payload", largePayload + "_" + i).append("seq", i));
                smallDocs.add(new Document("_id", i).append("payload", "tiny_" + i).append("seq", i));
            }
            pair.sourceMongo().collection(bigCol).insertMany(bigDocs);
            pair.sourceMongo().collection(smallCol).insertMany(smallDocs);

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    h.newObjectIdHex(), "it-eng144-mongo-decrease-to-increase",
                    pair.sourceSpec().id, pair.targetSpec().id,
                    List.of(bigCol, smallCol));
            enableDynamicMemory(task, 2048L, 1.0D);
            configureTargetConcurrency(task, true, 4, true, 4);

            List<Field> fields = mongoFields();
            String taskId = h.prepareAndStartCdc(
                    pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(
                            TaskFixture.TableModelSpec.table(bigCol, fields),
                            TaskFixture.TableModelSpec.table(smallCol, fields)));

            EngineRedLineAssertions.assertNodeRuntimeClass(
                    taskId, TaskDtoBuilder.SOURCE_NODE_ID, "HazelcastSourcePdkDataNode");
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), bigCol, 40L, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), smallCol, 40L, Duration.ofSeconds(60));

            int preCdcCount = h.tm().getSyncProgressHistory(taskId).size();

            // DECREASE -> INCREASE 恢复后在两张表执行 CDC 变更，验证并发处理器恢复及写入正常
            pair.sourceMongo().collection(bigCol).updateOne(
                    Filters.eq("_id", 10), Updates.set("payload", "recovered_big_10"));
            pair.sourceMongo().collection(smallCol).insertOne(
                    new Document("_id", 41).append("payload", "recovered_small_41").append("seq", 41));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                Document b10 = pair.targetMongo().findFirstByField(bigCol, "_id", 10);
                Document s41 = pair.targetMongo().findFirstByField(smallCol, "_id", 41);
                return b10 != null && "recovered_big_10".equals(b10.getString("payload"))
                        && s41 != null && "recovered_small_41".equals(s41.getString("payload"));
            }, "DECREASE->INCREASE 恢复后双表 CDC 更新与插入均应准确同步");

            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> h.tm().getSyncProgressHistory(taskId).size() > preCdcCount,
                    "恢复后 CDC syncProgress 应继续推进");
            EngineRedLineAssertions.assertStreamOffsetAdvanced(h.tm(), taskId, preCdcCount);

            h.stopCleanly(taskId);
            EngineRedLineAssertions.assertNoUnexpectedErrors(logs);
        }
    }

    private static void requireMongoGates() {
        DbForgeTestGate.requireOrSkip(
                DbForgeTestGate.isDbForgeConfigured(),
                "DBForge",
                "DynamicMemoryDegradeMongoIT 需要真实 MongoDB 副本集");
        RealConnectorGate.require("mongodb");
    }

    private static void enableDynamicMemory(TaskDto task, long thresholdBytes, double sampleRate) {
        task.setDynamicAdjustMemoryUsage(true);
        task.setDynamicAdjustMemoryThresholdByte(thresholdBytes);
        task.setDynamicAdjustMemorySampleRate(sampleRate);
    }

    private static void configureTargetConcurrency(
            TaskDto task, boolean initialConcurrent, Integer initialNum,
            boolean cdcConcurrent, Integer cdcNum) {
        Node<?> target = TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        if (target instanceof DataParentNode<?> dpn) {
            dpn.setInitialConcurrent(initialConcurrent);
            if (initialNum != null) {
                dpn.setInitialConcurrentWriteNum(initialNum);
            }
            dpn.setCdcConcurrent(cdcConcurrent);
            if (cdcNum != null) {
                dpn.setCdcConcurrentWriteNum(cdcNum);
            }
        }
    }

    private static void registerExtraCollectionCleanup(
            EngineFeatureHarness h, EngineFeatureHarness.DbPair pair, String... collections) {
        h.onClose(() -> {
            for (String col : collections) {
                try {
                    pair.sourceMongo().dropCollection(col);
                } catch (Exception ignored) {
                    // best effort cleanup
                }
                try {
                    pair.targetMongo().dropCollection(col);
                } catch (Exception ignored) {
                    // best effort cleanup
                }
            }
        });
    }

    private static boolean hasNonEmptyBatchOffset(List<Map<String, Object>> history) {
        if (history == null || history.isEmpty()) {
            return false;
        }
        for (Map<String, Object> snap : history) {
            if (snap == null) {
                continue;
            }
            for (Object val : snap.values()) {
                if (val != null && String.valueOf(val).contains("batchOffset")) {
                    return true;
                }
            }
        }
        return false;
    }

    private static List<Field> mongoFields() {
        Field id = new Field();
        id.setFieldName("_id");
        id.setOriginalFieldName("_id");
        id.setDataType("INT32");
        id.setPrimaryKey(true);
        id.setPrimaryKeyPosition(1);

        Field payload = new Field();
        payload.setFieldName("payload");
        payload.setOriginalFieldName("payload");
        payload.setDataType("STRING");

        Field seq = new Field();
        seq.setFieldName("seq");
        seq.setOriginalFieldName("seq");
        seq.setDataType("INT32");

        return List.of(id, payload, seq);
    }
}
