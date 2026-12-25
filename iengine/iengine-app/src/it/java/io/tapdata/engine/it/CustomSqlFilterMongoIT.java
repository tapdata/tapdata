package io.tapdata.engine.it;

import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Date;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-03.5 增量流条件过滤（MongoDB 副本集真库端到端）")
class CustomSqlFilterMongoIT {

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
    @DisplayName("ENG-03.5-10 MongoDB 增量 INSERT/DELETE 条件过滤端到端落库零脏数据校验")
    void eng03_5_10_mongoIncrementalInsertAndDeleteFilterEndToEnd() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("csf10");
        String coll = pair.table();
        pair.sourceMongo().database().createCollection(coll);

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng035-10-mongo",
                pair.sourceSpec().id, coll,
                pair.targetSpec().id, coll,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDtoBuilder.configureTableFilter(task, true, List.of(op("amount", 100, QueryOperator.GTE)));

        String taskId = harness.prepareAndStartCdc(pair, task, mongoFilterFields());
        try {
            pair.sourceMongo().collection(coll).insertMany(List.of(
                    new Document("_id", "m1").append("amount", 100).append("status", "ok"),
                    new Document("_id", "m2").append("amount", 50).append("status", "drop"),
                    new Document("_id", "m3").append("amount", 250).append("status", "ok"),
                    new Document("_id", "m4").append("amount", 99).append("status", "drop")
            ));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(coll, "_id", "m3") != null
                            && pair.targetMongo().findFirstByField(coll, "_id", "m1") != null,
                    "命中条件的 m1/m3 应同步至目标 MongoDB 集合");
            assertNull(pair.targetMongo().findFirstByField(coll, "_id", "m2"), "未命中文档 m2(amount=50) 严禁渗入目标");
            assertNull(pair.targetMongo().findFirstByField(coll, "_id", "m4"), "未命中文档 m4(amount=99) 严禁渗入目标");
            assertEquals(2L, pair.targetMongo().count(coll));

            pair.sourceMongo().collection(coll).deleteOne(new Document("_id", "m3"));
            pair.sourceMongo().collection(coll).deleteOne(new Document("_id", "m2"));
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", "m_sentinel").append("amount", 300).append("status", "ok"));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(coll, "_id", "m_sentinel") != null
                            && pair.targetMongo().findFirstByField(coll, "_id", "m3") == null,
                    "删除 m3 后目标集合应收敛仅剩 m1 与哨兵 m_sentinel");
            assertEquals(2L, pair.targetMongo().count(coll));
            assertNotNull(pair.targetMongo().findFirstByField(coll, "_id", "m1"));
            assertNull(pair.targetMongo().findFirstByField(coll, "_id", "m2"));
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.5-11 MongoDB 无 before 增量 UPDATE 跨界转 INSERT/DELETE 端到端一致性校验")
    void eng03_5_11_mongoUpdateWithoutBeforeCrossesBoundaryToInsertAndDelete() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("csf11");
        String coll = pair.table();
        pair.sourceMongo().database().createCollection(coll);

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng035-11-mongo-upd",
                pair.sourceSpec().id, coll,
                pair.targetSpec().id, coll,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDtoBuilder.configureTableFilter(task, true, List.of(op("amount", 100, QueryOperator.GTE)));

        String taskId = harness.prepareAndStartCdc(pair, task, mongoFilterFields());
        try {
            // 1. 先写入未命中行 u1(amount=50) 与哨兵行 s1(amount=150)
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", "u1").append("amount", 50).append("status", "init"));
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", "s1").append("amount", 150).append("status", "sentinel"));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(coll, "_id", "s1") != null,
                    "哨兵行 s1 应先到达目标集合");
            assertNull(pair.targetMongo().findFirstByField(coll, "_id", "u1"), "未命中行 u1 初始不应在目标集合中");

            // 2. 无 before 更新 u1: amount 50 -> 200（命中过滤 -> 转 INSERT 写入目标）
            pair.sourceMongo().collection(coll).updateOne(
                    new Document("_id", "u1"),
                    new Document("$set", new Document("amount", 200).append("status", "entered")));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                Document doc = pair.targetMongo().findFirstByField(coll, "_id", "u1");
                return doc != null && Integer.valueOf(200).equals(doc.getInteger("amount"));
            }, "u1 更新为 amount=200 后应转为 INSERT 落入目标集合");

            // 3. 无 before 更新 u1: amount 200 -> 30（未命中过滤 -> 转 DELETE 凭主键删除目标行）
            pair.sourceMongo().collection(coll).updateOne(
                    new Document("_id", "u1"),
                    new Document("$set", new Document("amount", 30).append("status", "left")));
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", "s2").append("amount", 180).append("status", "sentinel2"));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(coll, "_id", "s2") != null
                            && pair.targetMongo().findFirstByField(coll, "_id", "u1") == null,
                    "u1 更新为 amount=30 后应转为 DELETE 从目标集合物理移除");
            assertEquals(2L, pair.targetMongo().count(coll), "目标集合最终应仅含哨兵 s1 与 s2，无残留脏文档");
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.5-12 MongoDB 连续整批全过滤借末条 HeartbeatEvent 推进 resumeToken 与停启不重放")
    void eng03_5_12_mongoAllFilteredBatchAdvancesResumeTokenAndSurvivesRestart() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("csf12");
        String coll = pair.table();
        pair.sourceMongo().database().createCollection(coll);

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng035-12-mongo-hb",
                pair.sourceSpec().id, coll,
                pair.targetSpec().id, coll,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDtoBuilder.configureTableFilter(task, true, List.of(op("amount", 1000, QueryOperator.GTE)));

        String taskId = harness.prepareAndStartCdc(pair, task, mongoFilterFields());
        try {
            List<Document> filteredDocs = new java.util.ArrayList<>(50);
            for (int i = 1; i <= 50; i++) {
                filteredDocs.add(new Document("_id", "drop_" + i).append("amount", i).append("status", "filtered"));
            }
            pair.sourceMongo().collection(coll).insertMany(filteredDocs);
            BsonTimestamp drop50Ts = pair.sourceMongo().latestOplogTimestampForDoc(coll, "drop_50");

            // 强断言解码后的 Change Stream resumeToken clusterTime 已达到或越过第 50 条被过滤文档 drop_50 的真实 oplog 时间戳
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300), () -> {
                EngineFeatureHarness.MongoStreamPosition pos =
                        EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId);
                return pos != null && pos.compareToTimestamp(drop50Ts) >= 0;
            }, "50 条全过滤文档应经末条 TapdataHeartbeatEvent 推进解码 resumeToken 越过第 50 条事件 ts=" + drop50Ts);
            EngineFeatureHarness.MongoStreamPosition posAfter50Filtered =
                    EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId);
            assertNotNull(posAfter50Filtered);
            assertEquals(0L, pair.targetMongo().count(coll), "50 条均不满足过滤条件，目标集合文档数必须保持 0");

            // 停机并无重置续跑重启，写入 1 条命中文档
            harness.stopCleanly(taskId);
            harness.runtime().resubmitExistingTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 90);

            pair.sourceMongo().collection(coll).insertOne(new Document("_id", "hit_after_restart").append("amount", 2000).append("status", "ok"));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(coll, "_id", "hit_after_restart") != null,
                    "重启后写入的命中文档应精确落库目标集合");
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200), () -> {
                EngineFeatureHarness.MongoStreamPosition posAfterRestart =
                        EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId);
                return posAfterRestart != null && posAfterRestart.compareTo(posAfter50Filtered) > 0;
            }, "重启后写入命中文档，解码 resumeToken 应从全过滤位点继续单调前移");
            assertEquals(1L, pair.targetMongo().count(coll), "停启续跑不应重放任何历史未命中文档");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(), "停启续跑应零 errorEvents");
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.5-13 MongoDB 源 null 字段值与 DateTime/String 多条件联合过滤端到端验证")
    void eng03_5_13_mongoNullFieldAndDateTimeStringMultiConditionFilter() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("csf13");
        String coll = pair.table();
        pair.sourceMongo().database().createCollection(coll);

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng035-13-mongo-multi",
                pair.sourceSpec().id, coll,
                pair.targetSpec().id, coll,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDtoBuilder.configureTableFilter(task, true, List.of(
                op("status", "open", 5),
                op("createdAt", "2024-06-01 06:00:00", QueryOperator.GT)));

        String taskId = harness.prepareAndStartCdc(pair, task, mongoFilterFields());
        try {
            Date beforeThreshold = Date.from(Instant.parse("2024-05-01T00:00:00Z"));
            Date afterThreshold = Date.from(Instant.parse("2024-07-01T00:00:00Z"));
            pair.sourceMongo().collection(coll).insertMany(List.of(
                    new Document("_id", "null_status").append("amount", 10).append("status", null).append("createdAt", afterThreshold),
                    new Document("_id", "closed_status").append("amount", 20).append("status", "closed").append("createdAt", afterThreshold),
                    new Document("_id", "old_time").append("amount", 30).append("status", "open").append("createdAt", beforeThreshold),
                    new Document("_id", "both_match").append("amount", 40).append("status", "open").append("createdAt", afterThreshold)
            ));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(coll, "_id", "both_match") != null,
                    "双条件均满足的 both_match 文档应落库目标集合");
            assertEquals(1L, pair.targetMongo().count(coll), "目标集合应仅包含 both_match 1 条文档");
            assertNull(pair.targetMongo().findFirstByField(coll, "_id", "null_status"), "status=null 应严格过滤且无 NPE");
            assertNull(pair.targetMongo().findFirstByField(coll, "_id", "closed_status"));
            assertNull(pair.targetMongo().findFirstByField(coll, "_id", "old_time"));
            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    private static List<Field> mongoFilterFields() {
        Field id = TaskFixture.field("_id", "STRING", "{\"type\":10,\"bytes\":16777216}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field amount = TaskFixture.field("amount", "INT32",
                "{\"type\":8,\"bit\":32,\"precision\":10,\"minValue\":-2147483648,\"maxValue\":2147483647}", false, 2);
        Field status = TaskFixture.field("status", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 3);
        Field createdAt = TaskFixture.field("createdAt", "DATE_TIME", "{\"type\":1,\"fraction\":3,\"defaultFraction\":3}", false, 4);
        return Arrays.asList(id, amount, status, createdAt);
    }

    private static QueryOperator op(String key, Object value, int operator) {
        QueryOperator qo = new QueryOperator();
        qo.setKey(key);
        qo.setValue(value);
        qo.setOperator(operator);
        return qo;
    }
}
