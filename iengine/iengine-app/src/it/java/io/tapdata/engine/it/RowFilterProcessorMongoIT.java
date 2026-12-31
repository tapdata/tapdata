package io.tapdata.engine.it;

import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import io.tapdata.testsupport.DbForgeTestGate;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RealConnectorGate;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-09.10（{@code ROW_FILTER_PROCESSOR}）MongoDB 副本集集成测试（4 条原子用例）：
 * <ol>
 *   <li>{@code ENG-09-10-05}：MongoDB 副本集全量与 Change Stream {@code retain}/{@code discard} 及嵌套文档空值与缺失字段过滤；</li>
 *   <li>{@code ENG-09-10-06}：MongoDB Change Stream 无 {@code before} 与开启 preimage 下更新跨过滤边界转删改并锁定节点事件克隆缺陷；</li>
 *   <li>{@code ENG-09-10-07}：MongoDB Change Stream 连续命中过滤后 {@code COMMIT_OFFSET} 持续推进 resumeToken 且重启续跑不回放；</li>
 *   <li>{@code ENG-09-10-08}：MongoDB 源端 CDC {@code DELETE} 事件在 {@code retain} 与 {@code discard} 模式下的 {@code before} 求值路由与目标旁路对账。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#182}.</p>
 */
class RowFilterProcessorMongoIT {

    @Test
    @DisplayName("ENG-09-10-05: MongoDB 副本集全量与 Change Stream retain/discard 及嵌套文档空值与缺失字段过滤")
    void shouldFilterMongoBatchAndCdcWithNestedNullAndMissingFields() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            // 1. retain 模式：嵌套文档字段、显式 null 与缺失字段安全评估
            EngineFeatureHarness.DbPair retainPair = h.mongoToMongo("rf_mongo_retain");
            String retainCol = retainPair.table();
            retainPair.sourceMongo().collection(retainCol).insertMany(List.of(
                    new Document("_id", 1).append("profile", new Document("tier", "vip")).append("score", 95),
                    new Document("_id", 2).append("profile", null).append("score", 99),
                    new Document("_id", 3).append("score", 80), // 缺失 profile 嵌套文档
                    new Document("_id", 4).append("profile", new Document("tier", "basic")).append("score", 100)
            ));

            TaskDto retainTask = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-rf-mongo-retain",
                            retainPair.sourceSpec().id, retainCol,
                            retainPair.targetSpec().id, retainCol)
                    .addRowFilter("rf-mongo-retain", "retain",
                            "record.missing_root == null && record.profile != null && record.profile.tier === 'vip'")
                    .build();

            String retainTaskId = h.prepareAndStartCdc(retainPair, retainTask, mongoFields());
            EngineFeatureHarness.awaitMongoCount(retainPair.targetMongo(), retainCol, 1L, Duration.ofSeconds(45));
            Document doc1 = retainPair.targetMongo().findFirstByField(retainCol, "_id", 1);
            assertNotNull(doc1);
            assertEquals("vip", doc1.get("profile", Document.class).getString("tier"));
            assertNull(retainPair.targetMongo().findFirstByField(retainCol, "_id", 2));
            assertNull(retainPair.targetMongo().findFirstByField(retainCol, "_id", 3));
            assertNull(retainPair.targetMongo().findFirstByField(retainCol, "_id", 4));

            // Change Stream 增量插入：null 嵌套、缺失嵌套与命中 vip 哨兵
            retainPair.sourceMongo().collection(retainCol).insertOne(
                    new Document("_id", 5).append("profile", null).append("score", 60));
            retainPair.sourceMongo().collection(retainCol).insertOne(
                    new Document("_id", 6).append("score", 70));
            retainPair.sourceMongo().collection(retainCol).insertOne(
                    new Document("_id", 7).append("profile", new Document("tier", "vip")).append("score", 88));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> retainPair.targetMongo().findFirstByField(retainCol, "_id", 7) != null,
                    "retain 模式 Change Stream 命中文档 _id=7 应落入目标集合");
            assertEquals(2L, retainPair.targetMongo().count(retainCol), "retain 模式目标集合应精确保留 2 条 (_id=1,7)");
            assertNull(retainPair.targetMongo().findFirstByField(retainCol, "_id", 5));
            assertNull(retainPair.targetMongo().findFirstByField(retainCol, "_id", 6));
            h.stopCleanly(retainTaskId);

            // 2. discard 模式：命中条件丢弃，缺失字段与 null 安全评估后保留
            EngineFeatureHarness.DbPair discardPair = h.mongoToMongo("rf_mongo_discard");
            String discardCol = discardPair.table();
            discardPair.sourceMongo().collection(discardCol).insertMany(List.of(
                    new Document("_id", 10).append("profile", new Document("tier", "blocked")),
                    new Document("_id", 11).append("profile", null),
                    new Document("_id", 12).append("score", 50)
            ));

            TaskDto discardTask = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-rf-mongo-discard",
                            discardPair.sourceSpec().id, discardCol,
                            discardPair.targetSpec().id, discardCol)
                    .addRowFilter("rf-mongo-discard", "discard",
                            "record.profile != null && record.profile.tier === 'blocked'")
                    .build();

            String discardTaskId = h.prepareAndStartCdc(discardPair, discardTask, mongoFields());
            EngineFeatureHarness.awaitMongoCount(discardPair.targetMongo(), discardCol, 2L, Duration.ofSeconds(45));
            assertNull(discardPair.targetMongo().findFirstByField(discardCol, "_id", 10));
            assertNotNull(discardPair.targetMongo().findFirstByField(discardCol, "_id", 11));
            assertNotNull(discardPair.targetMongo().findFirstByField(discardCol, "_id", 12));

            discardPair.sourceMongo().collection(discardCol).insertOne(
                    new Document("_id", 13).append("profile", new Document("tier", "blocked")));
            discardPair.sourceMongo().collection(discardCol).insertOne(
                    new Document("_id", 14).append("profile", new Document("tier", "normal")));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> discardPair.targetMongo().findFirstByField(discardCol, "_id", 14) != null,
                    "discard 模式 Change Stream 未命中文档 _id=14 应落入目标集合");
            assertEquals(3L, discardPair.targetMongo().count(discardCol), "discard 模式目标集合应精确保留 3 条 (_id=11,12,14)");
            assertNull(discardPair.targetMongo().findFirstByField(discardCol, "_id", 13));
            h.stopCleanly(discardTaskId);
        }
    }

    @Test
    @DisplayName("ENG-09-10-06: MongoDB Change Stream 无 before 与开启 preimage 下更新跨过滤边界转删改并锁定节点事件克隆缺陷")
    void shouldHandleMongoCdcUpdateBoundaryWithAndWithoutPreimage() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            // 1. 无 preimage（默认 Change Stream 无 before）下跨过滤边界更新
            runMongoUpdateBoundaryScenario(h, "rf_mongo_nopre", false);

            // 2. 开启 MongoDB 6 changeStreamPreAndPostImages 后跨过滤边界更新
            runMongoUpdateBoundaryScenario(h, "rf_mongo_pre", true);
        }
    }

    @Test
    @DisplayName("ENG-09-10-07: MongoDB Change Stream 连续命中过滤后 COMMIT_OFFSET 持续推进 resumeToken 且重启续跑不回放")
    void shouldAdvanceMongoResumeTokenOnFilteredCdcAndResumeCleanly() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("rf_mongo_resume");
            String col = pair.table();

            pair.sourceMongo().collection(col).insertOne(new Document("_id", 1).append("status", "PASS"));

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-rf-mongo-resume-token",
                            pair.sourceSpec().id, col,
                            pair.targetSpec().id, col)
                    .addRowFilter("rf-mongo-resume", "retain", "record.status === 'PASS'")
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, mongoFields());
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), col, 1L, Duration.ofSeconds(45));

            // 先捕获快照完成后的初始位点，再发 1 条通过的 CDC 事件并等待其 CDC streamOffset 真正落盘到 MockTM，避免延迟刷盘竞态
            String preCdcOffset = extractLatestStreamOffsetSignature(h.tm().getSyncProgressHistory(taskId));
            pair.sourceMongo().collection(col).insertOne(new Document("_id", 2).append("status", "PASS"));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(col, "_id", 2) != null,
                    "基线通过文档 _id=2 应落入目标");
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                String latest = extractLatestStreamOffsetSignature(h.tm().getSyncProgressHistory(taskId));
                return latest != null && !Objects.equals(preCdcOffset, latest);
            }, "应捕获到 _id=2 推进后的基线 CDC syncProgress.streamOffset");
            String baselineOffset = extractLatestStreamOffsetSignature(h.tm().getSyncProgressHistory(taskId));

            // 连续写入 5 条被过滤的 CDC 事件，断言目标文档数不变；
            // 同时锁定 ENG-DEF-RF-02：HazelcastProcessorNode.java:L132-L141 未构造 TapdataHeartbeatEvent 导致下游忽略 HeartbeatEvent、resumeToken 不推进
            for (int i = 100; i < 105; i++) {
                pair.sourceMongo().collection(col).insertOne(new Document("_id", i).append("status", "DROP"));
            }
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#182/ENG-DEF-RF-02",
                    "HazelcastProcessorNode.java:L132-L141 将 COMMIT_OFFSET 仅 setTapEvent(HeartbeatEvent) 未构造 TapdataHeartbeatEvent，导致 MongoDB 连续过滤 CDC 后 resumeToken 不推进",
                    "ENG-DEF-RF-02",
                    () -> ItAwait.awaitUntil(Duration.ofSeconds(6), Duration.ofMillis(300), () -> {
                        String current = extractLatestStreamOffsetSignature(h.tm().getSyncProgressHistory(taskId));
                        return current != null && !Objects.equals(baselineOffset, current);
                    }, "ENG-DEF-RF-02: 连续过滤 CDC 事件后 MongoDB syncProgress.streamOffset (resumeToken) 应推进，baseline=" + baselineOffset));
            assertEquals(2L, pair.targetMongo().count(col), "被过滤文档绝不能写入目标集合");

            // 优雅停机 -> 停机窗口写入 1 条被过滤与 1 条通过文档 -> 原地续跑验证不回放旧事件且新通过文档到达
            h.stopCleanly(taskId);
            pair.sourceMongo().collection(col).insertOne(new Document("_id", 106).append("status", "DROP"));
            pair.sourceMongo().collection(col).insertOne(new Document("_id", 3).append("status", "PASS"));

            h.runtime().resubmitExistingTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(col, "_id", 3) != null,
                    "续跑后停机窗口新增通过文档 _id=3 应同步至目标");
            assertEquals(3L, pair.targetMongo().count(col), "续跑后目标应精确为 3 条 (_id=1,2,3)，不应回放已过滤文档");
            assertNull(pair.targetMongo().findFirstByField(col, "_id", 106));

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-09-10-08: MongoDB 源端 CDC DELETE 事件在 retain 与 discard 模式下的 before 求值路由与目标旁路对账")
    void shouldRouteMongoCdcDeleteEventsUnderRetainAndDiscard() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            // 1. retain 模式：按 _id >= 100 保留（MongoDB Delete 事件的 before 必然包含 _id）
            EngineFeatureHarness.DbPair retainPair = h.mongoToMongo("rf_mongo_del_retain");
            String retainCol = retainPair.table();
            retainPair.sourceMongo().collection(retainCol).insertMany(List.of(
                    new Document("_id", 50).append("status", "LOW"),
                    new Document("_id", 100).append("status", "HIGH"),
                    new Document("_id", 101).append("status", "HIGH")
            ));

            TaskDto retainTask = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-rf-mongo-del-retain",
                            retainPair.sourceSpec().id, retainCol,
                            retainPair.targetSpec().id, retainCol)
                    .addRowFilter("rf-del-retain", "retain", "record._id >= 100")
                    .build();

            String retainTaskId = h.prepareAndStartCdc(retainPair, retainTask, mongoFields());
            EngineFeatureHarness.awaitMongoCount(retainPair.targetMongo(), retainCol, 2L, Duration.ofSeconds(45));
            assertNull(retainPair.targetMongo().findFirstByField(retainCol, "_id", 50));

            // 预置目标端哨兵文档 _id=50（若 _id=50 的源端 DELETE 未被过滤则会被误删）
            retainPair.targetMongo().collection(retainCol).insertOne(new Document("_id", 50).append("status", "SENTINEL"));

            // 删除源端 _id=50（不满足 retain，DELETE 应被过滤不删目标哨兵）与 _id=100（满足 retain，DELETE 应透传删目标）
            retainPair.sourceMongo().collection(retainCol).deleteOne(Filters.eq("_id", 50));
            retainPair.sourceMongo().collection(retainCol).deleteOne(Filters.eq("_id", 100));
            retainPair.sourceMongo().collection(retainCol).insertOne(new Document("_id", 102).append("status", "SENTINEL_END"));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> retainPair.targetMongo().findFirstByField(retainCol, "_id", 102) != null
                            && retainPair.targetMongo().findFirstByField(retainCol, "_id", 100) == null,
                    "retain 模式下 _id=100 的 DELETE 应透传删除目标文档，且末尾哨兵 _id=102 应到达");
            assertNotNull(retainPair.targetMongo().findFirstByField(retainCol, "_id", 50),
                    "retain 模式下 _id=50 不满足过滤条件，其源端 DELETE 应被过滤，目标预置哨兵行应完好存活");
            assertNotNull(retainPair.targetMongo().findFirstByField(retainCol, "_id", 101));
            h.stopCleanly(retainTaskId);

            // 2. discard 模式：按 _id >= 200 丢弃（_id < 200 保留并透传 DELETE，_id >= 200 丢弃 DELETE）
            EngineFeatureHarness.DbPair discardPair = h.mongoToMongo("rf_mongo_del_discard");
            String discardCol = discardPair.table();
            discardPair.sourceMongo().collection(discardCol).insertMany(List.of(
                    new Document("_id", 150).append("status", "KEEP"),
                    new Document("_id", 151).append("status", "KEEP"),
                    new Document("_id", 250).append("status", "DROP")
            ));

            TaskDto discardTask = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-rf-mongo-del-discard",
                            discardPair.sourceSpec().id, discardCol,
                            discardPair.targetSpec().id, discardCol)
                    .addRowFilter("rf-del-discard", "discard", "record._id >= 200")
                    .build();

            String discardTaskId = h.prepareAndStartCdc(discardPair, discardTask, mongoFields());
            EngineFeatureHarness.awaitMongoCount(discardPair.targetMongo(), discardCol, 2L, Duration.ofSeconds(45));
            assertNull(discardPair.targetMongo().findFirstByField(discardCol, "_id", 250));

            // 预置目标哨兵 _id=250（若 _id=250 的 DELETE 未被 discard 则会误删）
            discardPair.targetMongo().collection(discardCol).insertOne(new Document("_id", 250).append("status", "SENTINEL"));

            discardPair.sourceMongo().collection(discardCol).deleteOne(Filters.eq("_id", 250));
            discardPair.sourceMongo().collection(discardCol).deleteOne(Filters.eq("_id", 150));
            discardPair.sourceMongo().collection(discardCol).insertOne(new Document("_id", 152).append("status", "SENTINEL_END"));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> discardPair.targetMongo().findFirstByField(discardCol, "_id", 152) != null
                            && discardPair.targetMongo().findFirstByField(discardCol, "_id", 150) == null,
                    "discard 模式下 _id=150 的 DELETE 应透传删除目标文档，且末尾哨兵 _id=152 应到达");
            assertNotNull(discardPair.targetMongo().findFirstByField(discardCol, "_id", 250),
                    "discard 模式下 _id=250 命中丢弃条件，其源端 DELETE 应被拦截，目标预置哨兵行应完好存活");
            assertNotNull(discardPair.targetMongo().findFirstByField(discardCol, "_id", 151));
            h.stopCleanly(discardTaskId);
        }
    }

    private static void runMongoUpdateBoundaryScenario(
            EngineFeatureHarness h, String prefix, boolean enablePreimage) throws Exception {
        EngineFeatureHarness.DbPair pair = h.mongoToMongo(prefix);
        String col = pair.table();

        // 创建集合并按需开启 MongoDB 6 changeStreamPreAndPostImages
        pair.sourceMongo().collection(col).insertMany(List.of(
                new Document("_id", 1).append("amount", 200).append("label", "init_keep"),
                new Document("_id", 2).append("amount", 50).append("label", "init_drop"),
                new Document("_id", 3).append("amount", 300).append("label", "init_stay")
        ));
        if (enablePreimage) {
            pair.sourceMongo().database().runCommand(new Document("collMod", col)
                    .append("changeStreamPreAndPostImages", new Document("enabled", true)));
        }

        TaskDto task = TaskDtoBuilder.syncPipeline(
                        h.newObjectIdHex(), "it-" + prefix,
                        pair.sourceSpec().id, col,
                        pair.targetSpec().id, col)
                .addRowFilter("rf-" + prefix, "retain", "record.amount >= 100")
                .build();
        task.setRetryIntervalSecond(1L);
        task.setMaxRetryTimeMinute(1L);

        String taskId = h.prepareAndStartCdc(pair, task, mongoFields());
        EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), col, 2L, Duration.ofSeconds(45));
        assertNotNull(pair.targetMongo().findFirstByField(col, "_id", 1));
        assertNull(pair.targetMongo().findFirstByField(col, "_id", 2));
        assertNotNull(pair.targetMongo().findFirstByField(col, "_id", 3));

        // 1. 边界内更新（_id=3: 300 -> 350）正常收敛
        pair.sourceMongo().collection(col).updateOne(
                Filters.eq("_id", 3), Updates.combine(Updates.set("amount", 350), Updates.set("label", "stay_v2")));
        ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
            Document d = pair.targetMongo().findFirstByField(col, "_id", 3);
            return d != null && "stay_v2".equals(d.getString("label"));
        }, "边界内更新 _id=3 应在目标集合收敛为 stay_v2");

        // 2. 跨边界更新（不满足 -> 满足）：_id=2 从 50 -> 250，并写入中间哨兵 _id=5 确认处理完成
        pair.sourceMongo().collection(col).updateOne(
                Filters.eq("_id", 2), Updates.combine(Updates.set("amount", 250), Updates.set("label", "enter_filter")));
        pair.sourceMongo().collection(col).insertOne(new Document("_id", 5).append("amount", 600).append("label", "mid_sentinel"));
        ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                () -> pair.targetMongo().findFirstByField(col, "_id", 5) != null,
                "中间哨兵 _id=5 应在目标集合落库");

        if (enablePreimage) {
            // 开启 preimage 时 RowFilterProcessor 将 _id=2 转为 op="i"，但 ENG-DEF-RF-01 忽略 op 变更仍发 TapUpdateRecordEvent，
            // 在默认 ignore_on_nonexists 更新策略下目标端忽略该更新，导致 _id=2 未被插入。
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#182/ENG-DEF-RF-01",
                    "HazelcastProcessorNode.java:L142-L151 忽略 processedMessage.getOp()=\"i\"，开启 preimage 下 _id=2 跨边界进入过滤条件未转为 TapInsertRecordEvent",
                    "ENG-DEF-RF-01",
                    () -> assertNotNull(pair.targetMongo().findFirstByField(col, "_id", 2),
                            "ENG-DEF-RF-01: preimage=true 下 _id=2 跨边界进入过滤条件应转为 INSERT 落入目标集合"));
        } else {
            // 无 preimage 时 MongoDB Change Stream 不携带 before，RowFilterProcessor 仅见 after 满足条件而维持 op="u"，
            // 默认 ignore_on_nonexists 策略下目标端忽略不存在文档的更新，但链路保持健康（_id=5 已正常落库）。
            assertNull(pair.targetMongo().findFirstByField(col, "_id", 2),
                    "preimage=false 且默认更新策略下，无 before 的跨边界进入更新维持 op=u，目标端不插入 _id=2");
        }

        // 3. 跨边界更新（满足 -> 不满足）：_id=1 从 200 -> 10，预期转删目标存量文档；并写入末尾哨兵 _id=4
        pair.sourceMongo().collection(col).updateOne(
                Filters.eq("_id", 1), Updates.combine(Updates.set("amount", 10), Updates.set("label", "leave_filter")));
        pair.sourceMongo().collection(col).insertOne(new Document("_id", 4).append("amount", 500).append("label", "sentinel"));

        // 等待“修复路径：末尾哨兵 _id=4 落库”或“缺陷路径：ENG-DEF-RF-01 导致 MongodbWriter NPE 进入 functionRetryStatus”
        ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
            if (pair.targetMongo().findFirstByField(col, "_id", 4) != null) {
                return true;
            }
            Map<String, Object> taskDoc = h.runtime().getTask(taskId);
            Object retryStatus = taskDoc == null ? null : taskDoc.get("functionRetryStatus");
            Object status = taskDoc == null ? null : taskDoc.get("status");
            return (retryStatus != null && !String.valueOf(retryStatus).isBlank())
                    || "error".equals(status);
        }, "等待末尾哨兵 _id=4 落库或 ENG-DEF-RF-01 触发目标写入异常重试");

        // 锁定生产缺陷 ENG-DEF-RF-01：HazelcastProcessorNode.java:L142-L151 忽略 processedMessage.getOp()="d"，
        // 仍向下游发出 TapUpdateRecordEvent(after=null)，导致真实 MongoDB 目标端 DbKit.getAfterForUpdateMongo 抛 NPE
        // 并阻塞后续事件（_id=4 未落库且 _id=1 未被物理删除）。
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#182/ENG-DEF-RF-01",
                "HazelcastProcessorNode.java:L142-L151 忽略 processedMessage.getOp()，MongoDB Change Stream (preimage=" + enablePreimage + ") 更新跨边界转删失效且触发目标写入 after=null NPE",
                "ENG-DEF-RF-01",
                () -> {
                    assertNotNull(pair.targetMongo().findFirstByField(col, "_id", 4),
                            "ENG-DEF-RF-01: preimage=" + enablePreimage + " 下末尾哨兵 _id=4 应无阻塞落入目标集合");
                    assertNull(pair.targetMongo().findFirstByField(col, "_id", 1),
                            "ENG-DEF-RF-01: preimage=" + enablePreimage + " 下 _id=1 更新后不满足过滤条件，目标集合应删除 _id=1");
                });

        h.runtime().requestStopTask(taskId);
        h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped", TaskDto.STATUS_ERROR);
    }

    private static void requireMongoGates() {
        DbForgeTestGate.requireOrSkip(DbForgeProvisioner.enabled(), "DBForge/MongoDB",
                "RowFilterProcessorMongoIT 需要 DBForge 或本地 Docker MongoDB 副本集环境");
        RealConnectorGate.require("mongodb");
    }

    private static List<Field> mongoFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field status = TaskFixture.field("status", "STRING", "{\"type\":10}", false, 2);
        Field amount = TaskFixture.field("amount", "INT32", "{\"type\":8}", false, 3);
        Field score = TaskFixture.field("score", "INT32", "{\"type\":8}", false, 4);
        Field label = TaskFixture.field("label", "STRING", "{\"type\":10}", false, 5);
        return List.of(id, status, amount, score, label);
    }

    private static String extractLatestStreamOffsetSignature(List<Map<String, Object>> history) {
        if (history == null || history.isEmpty()) {
            return null;
        }
        for (int i = history.size() - 1; i >= 0; i--) {
            String found = findStreamOffsetRecursive(history.get(i));
            if (found != null && !found.isBlank() && !"{}".equals(found)) {
                return found;
            }
        }
        return null;
    }

    private static String findStreamOffsetRecursive(Object node) {
        if (node instanceof Map<?, ?> map) {
            for (String key : List.of("streamOffsetObj", "streamOffset")) {
                Object val = map.get(key);
                if (val != null) {
                    String s = String.valueOf(val);
                    if (!s.isBlank() && !"null".equals(s) && !"{}".equals(s)) {
                        return s;
                    }
                }
            }
            for (Object val : map.values()) {
                if (val instanceof Map<?, ?> || val instanceof List<?>) {
                    String nested = findStreamOffsetRecursive(val);
                    if (nested != null) {
                        return nested;
                    }
                } else if (val instanceof String s) {
                    String trimmed = s.trim();
                    if (trimmed.startsWith("{") && trimmed.endsWith("}")) {
                        try {
                            Map<?, ?> parsed = JsonUtil.parseJsonUseJackson(trimmed, Map.class);
                            String nested = findStreamOffsetRecursive(parsed);
                            if (nested != null) {
                                return nested;
                            }
                        } catch (Exception ignored) {
                            // ignore non-JSON strings
                        }
                    }
                }
            }
        } else if (node instanceof List<?> list) {
            for (int i = list.size() - 1; i >= 0; i--) {
                String nested = findStreamOffsetRecursive(list.get(i));
                if (nested != null) {
                    return nested;
                }
            }
        }
        return null;
    }
}
