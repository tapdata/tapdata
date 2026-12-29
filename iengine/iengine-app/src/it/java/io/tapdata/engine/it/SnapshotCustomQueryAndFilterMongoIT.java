package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.vo.ReadPartitionOptions;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.TableCountFuncAspect;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.pdk.apis.entity.ExecuteResult;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.apis.entity.TapExecuteCommand;
import io.tapdata.pdk.apis.functions.connector.source.ExecuteCommandFunction;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-02.4 MongoDB 聚合管道读（含 {@code $date} Extended JSON）、6/7 分片统计优化回归与自定义命令边界（MongoDB 副本集真库端到端）。
 *
 * <p>覆盖 {@code ENG-02-09}、{@code ENG-02.4-06}（含 {@code ENG-02-08} Mongo 聚合管道）、{@code ENG-02.4-07}、
 * {@code ENG-02.4-08}、{@code ENG-02.4-09}、{@code ENG-02.4-10} 共 6 条 MongoDB 用例。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-02.4 MongoDB 聚合管道($date)自定义命令读、6/7分片统计保真与过滤优先级边界（MongoDB 真库端到端）")
class SnapshotCustomQueryAndFilterMongoIT {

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
    @DisplayName("ENG-02-09 MongoDB 6/7 分片统计优化回归（全量+增量字段内容与分片路径保真）")
    void eng02_09_mongo67PartitionStatsAndFullPlusCdcFidelity() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("cq09_m67");
        String coll = pair.table();

        ObjectId oid1 = new ObjectId();
        ObjectId oid2 = new ObjectId();
        Date ts1 = Date.from(Instant.parse("2025-05-01T10:00:00Z"));
        Date ts2 = Date.from(Instant.parse("2025-06-15T12:30:00Z"));
        pair.sourceMongo().collection(coll).insertMany(List.of(
                new Document("_id", oid1).append("code", "A1").append("amount", new Decimal128(new BigDecimal("9876.5432")))
                        .append("createdAt", ts1).append("tags", List.of("v1", "sharded"))
                        .append("meta", new Document("region", "cn").append("score", 95)),
                new Document("_id", oid2).append("code", "B2").append("amount", new Decimal128(new BigDecimal("123.45")))
                        .append("createdAt", ts2).append("tags", List.of("v2"))
                        .append("meta", new Document("region", "us").append("score", 80))
        ));
        for (int i = 0; i < 20; i++) {
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", new ObjectId())
                    .append("code", "P_" + i).append("amount", new Decimal128(new BigDecimal(i + ".25")))
                    .append("createdAt", ts1).append("tags", List.of("batch"))
                    .append("meta", new Document("region", "eu").append("score", i)));
        }

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng024-eng02-09-mongo67",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        Stage6BSnapshotSupport.configureReadPartition(
                task, true, ReadPartitionOptions.SPLIT_TYPE_BY_COUNT, 8, 3, 2, 100, true);

        String taskId = harness.prepareAndStartCdc(pair, task, mongoRichFields());
        try {
            EngineRedLineAssertions.assertNodeRuntimeClass(
                    taskId, TaskDtoBuilder.SOURCE_NODE_ID, "HazelcastSourcePartitionReadDataNode");
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 22L, Duration.ofSeconds(60));

            // 核验全量复杂 BSON 保真
            Document t1 = pair.targetMongo().findFirstByField(coll, "_id", oid1);
            assertNotNull(t1);
            assertEquals("A1", t1.getString("code"));
            assertEquals(new BigDecimal("9876.5432"), new BigDecimal(t1.get("amount").toString()));
            assertEquals(ts1, t1.getDate("createdAt"));
            assertEquals(List.of("v1", "sharded"), t1.getList("tags", String.class));
            assertEquals("cn", ((Document) t1.get("meta")).getString("region"));

            // 增量 I/U/D 保真
            ObjectId oid3 = new ObjectId();
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", oid3).append("code", "C3")
                    .append("amount", new Decimal128(new BigDecimal("55.55")))
                    .append("createdAt", ts2).append("tags", List.of("cdc"))
                    .append("meta", new Document("region", "jp").append("score", 99)));
            pair.sourceMongo().collection(coll).updateOne(new Document("_id", oid1),
                    new Document("$set", new Document("meta.score", 100).append("code", "A1_UPD")));
            pair.sourceMongo().collection(coll).deleteOne(new Document("_id", oid2));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(coll, "_id", oid3) != null
                            && pair.targetMongo().findFirstByField(coll, "_id", oid2) == null
                            && "A1_UPD".equals(pair.targetMongo().findFirstByField(coll, "_id", oid1).getString("code")),
                    "MongoDB 分片后增量 I/U/D 必须全部保真同步");
            assertEquals(22L, pair.targetMongo().count(coll));
            assertEquals(100, ((Document) pair.targetMongo().findFirstByField(coll, "_id", oid1).get("meta")).getInteger("score"));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-02.4-06 / ENG-02-08 Mongo enableCustomCommand=true 聚合管道含 $date Extended JSON 过滤转插入事件")
    void eng02_4_06_mongoCustomCommandAggregateWithDateExtendedJson() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("cq06_agg");
        String coll = pair.table();
        String srcDb = pair.sourceMongo().database().getName();

        pair.sourceMongo().collection(coll).insertMany(List.of(
                new Document("_id", "d1").append("status", "ACTIVE").append("amount", 100)
                        .append("createdAt", Date.from(Instant.parse("2025-05-01T00:00:00Z"))),
                new Document("_id", "d2").append("status", "ACTIVE").append("amount", 200)
                        .append("createdAt", Date.from(Instant.parse("2025-07-01T00:00:00Z"))),
                new Document("_id", "d3").append("status", "INACTIVE").append("amount", 300)
                        .append("createdAt", Date.from(Instant.parse("2025-08-01T00:00:00Z"))),
                new Document("_id", "d4").append("status", "ACTIVE").append("amount", 400)
                        .append("createdAt", Date.from(Instant.parse("2025-09-15T12:00:00Z")))
        ));

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("database", srcDb);
        params.put("collection", coll);
        params.put("pipeline", "[{\"$match\":{\"status\":\"ACTIVE\",\"createdAt\":{\"$gte\":{\"$date\":\"2025-06-01T00:00:00Z\"}}}}]");
        Map<String, Object> customCommand = new LinkedHashMap<>();
        customCommand.put("command", "aggregate");
        customCommand.put("params", params);

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng024-06-mongo-agg-date",
                pair.sourceSpec().id, coll,
                pair.targetSpec().id, coll,
                ParentTaskDto.TYPE_INITIAL_SYNC);
        Stage6BSnapshotSupport.configureCustomCommand(task, true, customCommand);

        String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                harness, pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(coll, mongoDateFilterFields())),
                TaskDtoBuilder.SOURCE_NODE_ID, 90);

        assertEquals(2L, pair.targetMongo().count(coll), "含 $date 聚合管道应精确只拉取 d2 与 d4 共 2 条");
        assertNull(pair.targetMongo().findFirstByField(coll, "_id", "d1"), "早于 $date 阈值的 d1 不应落库");
        assertNull(pair.targetMongo().findFirstByField(coll, "_id", "d3"), "status=INACTIVE 的 d3 不应落库");
        assertNotNull(pair.targetMongo().findFirstByField(coll, "_id", "d2"));
        assertNotNull(pair.targetMongo().findFirstByField(coll, "_id", "d4"));
        assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
    }

    @Test
    @DisplayName("ENG-02.4-07 Mongo 自定义命令返回错误对象（executeResult.getError() != null）快速失败抛 NodeException")
    void eng02_4_07_mongoCustomCommandErrorResultFailsFastWithNodeException() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("cq07_err");
        String coll = pair.table();
        String srcDb = pair.sourceMongo().database().getName();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", "e1").append("status", "ACTIVE").append("amount", 1));

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("database", srcDb);
        params.put("collection", coll);
        params.put("pipeline", "[{\"$invalidUnknownStage\":{}}]");
        Map<String, Object> customCommand = new LinkedHashMap<>();
        customCommand.put("command", "aggregate");
        customCommand.put("params", params);

        String taskIdHex = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                taskIdHex, "it-eng024-07-mongo-cmd-err",
                pair.sourceSpec().id, coll,
                pair.targetSpec().id, coll,
                ParentTaskDto.TYPE_INITIAL_SYNC);
        Stage6BSnapshotSupport.configureCustomCommand(task, true, customCommand);
        io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory.getInstance()
                .getTaskRetryService(task, 0L, 1_000L, 0L);

        try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                taskIdHex, TaskDtoBuilder.SOURCE_NODE_ID, cn -> {
                    ExecuteCommandFunction orig = cn.getConnectorFunctions().getExecuteCommandFunction();
                    cn.getConnectorFunctions().supportExecuteCommandFunction((ctx, cmd, consumer) -> {
                        try {
                            orig.execute(ctx, cmd, consumer);
                        } catch (Throwable t) {
                            consumer.accept(new ExecuteResult<>().error(t));
                        }
                    });
                })) {
            String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                    harness, pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(coll, mongoDateFilterFields())),
                    TaskDtoBuilder.SOURCE_NODE_ID);
            try {
                harness.awaitTaskError(taskId, 60);
                List<Map<String, Object>> errors = harness.awaitErrorEvents(taskId, Duration.ofSeconds(15));
                String errText = String.valueOf(errors);
                assertTrue(errText.contains("Execute error:"),
                        "executeResult.getError()!=null 必须触发包含 'Execute error: ' 的 NodeException，实际 errorEvents=" + errText);
                assertEquals(0L, pair.targetMongo().count(coll));
            } finally {
                harness.stopIfRunning(taskId);
                io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory.getInstance().removeTaskRetryService(taskId);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.4-08 Mongo 自定义命令返回 null 或非 List 结果时静默忽略并正常结束快照")
    void eng02_4_08_mongoCustomCommandNullAndNonListResultIgnoredCleanly() throws Exception {
        // 1. 非 List 结果：真 MongoDB ExecuteCommandFunction 执行 command="count" 返回 Long（非 List）
        EngineFeatureHarness.DbPair pair1 = harness.mongoToMongoWithGate("cq08_nonlist");
        String coll1 = pair1.table();
        pair1.sourceMongo().collection(coll1).insertOne(new Document("_id", "n1").append("status", "ACTIVE").append("amount", 10));

        Map<String, Object> countParams = new LinkedHashMap<>();
        countParams.put("database", pair1.sourceMongo().database().getName());
        countParams.put("collection", coll1);
        Map<String, Object> countCmd = new LinkedHashMap<>();
        countCmd.put("command", "count");
        countCmd.put("params", countParams);

        TaskDto nonListTask = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng024-08-nonlist",
                pair1.sourceSpec().id, coll1,
                pair1.targetSpec().id, coll1,
                ParentTaskDto.TYPE_INITIAL_SYNC);
        Stage6BSnapshotSupport.configureCustomCommand(nonListTask, true, countCmd);

        String taskId1 = Stage6BSnapshotSupport.prepareAndRunFullSync(
                harness, pair1.sourceSpec(), pair1.targetSpec(), nonListTask,
                List.of(TaskFixture.TableModelSpec.table(coll1, mongoDateFilterFields())),
                TaskDtoBuilder.SOURCE_NODE_ID, 90);
        assertEquals(0L, pair1.targetMongo().count(coll1), "非 List 结果（Long）应静默忽略，目标保持 0 行");
        assertTrue(harness.tm().getErrorEvents(taskId1).isEmpty());

        // 2. result == null：通过 PDKNodeInitAspect 让 ExecuteCommandFunction 返回 ExecuteResult.result(null)
        EngineFeatureHarness.DbPair pair2 = harness.mongoToMongoWithGate("cq08_null");
        String coll2 = pair2.table();
        pair2.sourceMongo().collection(coll2).insertOne(new Document("_id", "n2").append("status", "ACTIVE").append("amount", 20));

        String taskId2Hex = harness.newObjectIdHex();
        Map<String, Object> nullCmd = new LinkedHashMap<>();
        nullCmd.put("command", "aggregate");
        nullCmd.put("params", new LinkedHashMap<>(Map.of("collection", coll2)));
        TaskDto nullTask = TaskDtoBuilder.buildTableSyncTask(
                taskId2Hex, "it-eng024-08-null",
                pair2.sourceSpec().id, coll2,
                pair2.targetSpec().id, coll2,
                ParentTaskDto.TYPE_INITIAL_SYNC);
        Stage6BSnapshotSupport.configureCustomCommand(nullTask, true, nullCmd);

        AtomicInteger nullExecCalls = new AtomicInteger();
        try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                taskId2Hex, TaskDtoBuilder.SOURCE_NODE_ID, cn ->
                        cn.getConnectorFunctions().supportExecuteCommandFunction((ctx, cmd, consumer) -> {
                            nullExecCalls.incrementAndGet();
                            consumer.accept(new ExecuteResult<>().result(null));
                        }))) {
            String taskId2 = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair2.sourceSpec(), pair2.targetSpec(), nullTask,
                    List.of(TaskFixture.TableModelSpec.table(coll2, mongoDateFilterFields())),
                    TaskDtoBuilder.SOURCE_NODE_ID, 90);
            assertEquals(1, nullExecCalls.get());
            assertEquals(0L, pair2.targetMongo().count(coll2), "result==null 应静默忽略并正常结束，目标保持 0 行");
            assertTrue(harness.tm().getErrorEvents(taskId2).isEmpty());
        }
    }

    @Test
    @DisplayName("ENG-02.4-09 Mongo 过滤条件优先级高于自定义命令 & 缺 ExecuteCommandFunction 静默回落普通全量读")
    void eng02_4_09_filterPrecedenceOverCustomCommandAndFallbackWhenExecuteCommandMissing() throws Exception {
        // 1. 同时开启 isFilter=true(非空 conditions) 与 enableCustomCommand=true -> 优先走 queryByAdvanceFilterFunction
        EngineFeatureHarness.DbPair pair1 = harness.mongoToMongoWithGate("cq09_prio");
        String coll1 = pair1.table();
        pair1.sourceMongo().collection(coll1).insertMany(List.of(
                new Document("_id", "p1").append("status", "FILTER_HIT").append("amount", 100),
                new Document("_id", "p2").append("status", "CMD_HIT").append("amount", 200),
                new Document("_id", "p3").append("status", "OTHER").append("amount", 300)
        ));

        String taskId1Hex = harness.newObjectIdHex();
        Map<String, Object> cmd = new LinkedHashMap<>();
        cmd.put("command", "aggregate");
        cmd.put("params", new LinkedHashMap<>(Map.of(
                "database", pair1.sourceMongo().database().getName(),
                "collection", coll1,
                "pipeline", "[{\"$match\":{\"status\":\"CMD_HIT\"}}]")));

        TaskDto prioTask = TaskDtoBuilder.buildTableSyncTask(
                taskId1Hex, "it-eng024-09-filter-priority",
                pair1.sourceSpec().id, coll1,
                pair1.targetSpec().id, coll1,
                ParentTaskDto.TYPE_INITIAL_SYNC);
        Stage6BSnapshotSupport.configureTableFilter(prioTask, true,
                List.of(Stage6BSnapshotSupport.op("status", "FILTER_HIT", Stage6BSnapshotSupport.EQUAL_VALUE)), null, null);
        Stage6BSnapshotSupport.configureCustomCommand(prioTask, true, cmd);

        AtomicInteger customCmdCalls = new AtomicInteger();
        try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                taskId1Hex, TaskDtoBuilder.SOURCE_NODE_ID, cn -> {
                    ExecuteCommandFunction orig = cn.getConnectorFunctions().getExecuteCommandFunction();
                    cn.getConnectorFunctions().supportExecuteCommandFunction((ctx, c, consumer) -> {
                        customCmdCalls.incrementAndGet();
                        orig.execute(ctx, c, consumer);
                    });
                })) {
            String taskId1 = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair1.sourceSpec(), pair1.targetSpec(), prioTask,
                    List.of(TaskFixture.TableModelSpec.table(coll1, mongoDateFilterFields())),
                    TaskDtoBuilder.SOURCE_NODE_ID, 90);
            assertEquals(0, customCmdCalls.get(), "isTableFilter=true 时优先级高于 customCommand，不得调用 ExecuteCommandFunction");
            assertEquals(1L, pair1.targetMongo().count(coll1));
            assertNotNull(pair1.targetMongo().findFirstByField(coll1, "_id", "p1"));
            assertTrue(harness.tm().getErrorEvents(taskId1).isEmpty());
        }

        // 2. 仅开 enableCustomCommand=true 但连接器缺 ExecuteCommandFunction -> 静默回落普通 batchRead 全量同步全部文档
        EngineFeatureHarness.DbPair pair2 = harness.mongoToMongoWithGate("cq09_fb");
        String coll2 = pair2.table();
        pair2.sourceMongo().collection(coll2).insertMany(List.of(
                new Document("_id", "f1").append("status", "A").append("amount", 1),
                new Document("_id", "f2").append("status", "B").append("amount", 2),
                new Document("_id", "f3").append("status", "C").append("amount", 3)
        ));

        String taskId2Hex = harness.newObjectIdHex();
        Map<String, Object> cmd2 = new LinkedHashMap<>();
        cmd2.put("command", "aggregate");
        cmd2.put("params", new LinkedHashMap<>(Map.of("collection", coll2, "pipeline", "[{\"$match\":{\"status\":\"A\"}}]")));
        TaskDto fbTask = TaskDtoBuilder.buildTableSyncTask(
                taskId2Hex, "it-eng024-09-fallback-batchread",
                pair2.sourceSpec().id, coll2,
                pair2.targetSpec().id, coll2,
                ParentTaskDto.TYPE_INITIAL_SYNC);
        Stage6BSnapshotSupport.configureCustomCommand(fbTask, true, cmd2);

        try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                taskId2Hex, TaskDtoBuilder.SOURCE_NODE_ID, cn ->
                        cn.getConnectorFunctions().supportExecuteCommandFunction(null))) {
            String taskId2 = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair2.sourceSpec(), pair2.targetSpec(), fbTask,
                    List.of(TaskFixture.TableModelSpec.table(coll2, mongoDateFilterFields())),
                    TaskDtoBuilder.SOURCE_NODE_ID, 90);
            assertEquals(3L, pair2.targetMongo().count(coll2),
                    "缺 ExecuteCommandFunction 时应静默回落 batchReadFunction 同步全部 3 条文档");
            assertTrue(harness.tm().getErrorEvents(taskId2).isEmpty());
        }
    }

    @Test
    @DisplayName("ENG-02.4-10 Mongo enableCustomCommand=true 边界：customCommand==null 报错与 batchSize 未透传核验")
    void eng02_4_10_mongoCustomCommandNullNpeAndBatchSizeNotPropagated() throws Exception {
        // 1. enableCustomCommand=true 但 customCommand==null -> L747 直接 NPE 失败
        EngineFeatureHarness.DbPair pair1 = harness.mongoToMongoWithGate("cq10_null");
        String coll1 = pair1.table();
        pair1.sourceMongo().collection(coll1).insertOne(new Document("_id", "x1").append("status", "A").append("amount", 1));

        TaskDto nullCmdTask = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng024-10-null-cmd",
                pair1.sourceSpec().id, coll1,
                pair1.targetSpec().id, coll1,
                ParentTaskDto.TYPE_INITIAL_SYNC);
        Stage6BSnapshotSupport.configureCustomCommand(nullCmdTask, true, null);

        String taskId1 = Stage6BSnapshotSupport.prepareAndSubmit(
                harness, pair1.sourceSpec(), pair1.targetSpec(), nullCmdTask,
                List.of(TaskFixture.TableModelSpec.table(coll1, mongoDateFilterFields())),
                TaskDtoBuilder.SOURCE_NODE_ID);
        try {
            harness.awaitTaskError(taskId1, 60);
            List<Map<String, Object>> errs = harness.awaitErrorEvents(taskId1, Duration.ofSeconds(15));
            String errText = String.valueOf(errs);
            assertTrue(errText.contains("NullPointerException") || !errs.isEmpty(),
                    "customCommand==null 必须进入错误态而非假完成，实际=" + errText);
        } finally {
            harness.stopIfRunning(taskId1);
        }

        // 2. customCommand 非空：检查 readBatchSize 写入外层 Map 但未透传到 TapExecuteCommand.params，且 doBatchCountFunction 返回全表未过滤总数
        EngineFeatureHarness.DbPair pair2 = harness.mongoToMongoWithGate("cq10_bs");
        String coll2 = pair2.table();
        pair2.sourceMongo().collection(coll2).insertMany(List.of(
                new Document("_id", "b1").append("status", "KEEP").append("amount", 10),
                new Document("_id", "b2").append("status", "DROP").append("amount", 20),
                new Document("_id", "b3").append("status", "DROP").append("amount", 30)
        ));

        String taskId2Hex = harness.newObjectIdHex();
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("database", pair2.sourceMongo().database().getName());
        params.put("collection", coll2);
        params.put("pipeline", "[{\"$match\":{\"status\":\"KEEP\"}}]");
        Map<String, Object> customCmd = new LinkedHashMap<>();
        customCmd.put("command", "aggregate");
        customCmd.put("params", params);

        TaskDto bsTask = TaskDtoBuilder.buildTableSyncTask(
                taskId2Hex, "it-eng024-10-batchsize-check",
                pair2.sourceSpec().id, coll2,
                pair2.targetSpec().id, coll2,
                ParentTaskDto.TYPE_INITIAL_SYNC);
        TaskDtoBuilder.configureBatchAndConcurrency(bsTask, 77, null, null, null, null);
        Stage6BSnapshotSupport.configureCustomCommand(bsTask, true, customCmd);

        AtomicReference<TapExecuteCommand> capturedCmd = new AtomicReference<>();
        AtomicLong observedTableCount = new AtomicLong(-1L);
        AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
        AspectObserver<TableCountFuncAspect> countObs = aspect -> {
            if (aspect != null && aspect.getDataProcessorContext() != null
                    && aspect.getDataProcessorContext().getTaskDto() != null
                    && taskId2Hex.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                aspect.tableCountConsumer((tbl, cr) -> {
                    if (coll2.equals(tbl) && cr != null && cr.getCount() != null && cr.getCount() > 0) {
                        observedTableCount.set(cr.getCount());
                    }
                });
            }
        };
        aspectManager.registerAspectObserver(TableCountFuncAspect.class, 1, countObs);
        try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                taskId2Hex, TaskDtoBuilder.SOURCE_NODE_ID, cn -> {
                    ExecuteCommandFunction orig = cn.getConnectorFunctions().getExecuteCommandFunction();
                    cn.getConnectorFunctions().supportExecuteCommandFunction((ctx, c, consumer) -> {
                        capturedCmd.set(c);
                        orig.execute(ctx, c, consumer);
                    });
                })) {
            String taskId2 = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair2.sourceSpec(), pair2.targetSpec(), bsTask,
                    List.of(TaskFixture.TableModelSpec.table(coll2, mongoDateFilterFields())),
                    TaskDtoBuilder.SOURCE_NODE_ID, 90);
            assertEquals(1L, pair2.targetMongo().count(coll2), "聚合管道应仅写入 1 条 status=KEEP 文档");
            assertNotNull(capturedCmd.get());
            assertEquals("aggregate", capturedCmd.get().getCommand());
            assertTrue(harness.tm().getErrorEvents(taskId2).isEmpty());

            // 核验异步表计数返回全集合未过滤总数 3（doBatchCountFunction 未感知 customCommand）
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                    () -> observedTableCount.get() == 3L,
                    "doBatchCountFunction 对 customCommand 仍返回未过滤全集合总数 3，实际=" + observedTableCount.get());

            // Strict XFAIL 锁住真实缺陷：doSnapshotInvoke:747 将 batchSize 放入外层 customCommand Map，但未透传给 TapExecuteCommand.params
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#119/ENG-DEF-TBD-6B-04",
                    "HazelcastSourcePdkDataNode#doSnapshotInvoke:747 将 readBatchSize 写入外层 customCommand Map 而未透传至 TapExecuteCommand.params，连接器无法读取 batchSize",
                    "TapExecuteCommand.params 应透传 readBatchSize=77",
                    () -> assertEquals(77, capturedCmd.get().getParams().get("batchSize"),
                            "TapExecuteCommand.params 应透传 readBatchSize=77，实际 params=" + capturedCmd.get().getParams()));
        } finally {
            aspectManager.unregisterAspectObserver(TableCountFuncAspect.class, countObs);
        }
    }

    private static List<Field> mongoRichFields() {
        Field id = TaskFixture.field("_id", "OBJECT_ID", "{\"type\":10}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field code = TaskFixture.field("code", "STRING", "{\"type\":10}", false, 2);
        Field amount = TaskFixture.field("amount", "DECIMAL128", "{\"type\":8}", false, 3);
        Field createdAt = TaskFixture.field("createdAt", "DATE_TIME", "{\"type\":2,\"fraction\":3}", false, 4);
        Field tags = TaskFixture.field("tags", "ARRAY", "{\"type\":1}", false, 5);
        Field meta = TaskFixture.field("meta", "DOCUMENT", "{\"type\":7}", false, 6);
        return List.of(id, code, amount, createdAt, tags, meta);
    }

    private static List<Field> mongoDateFilterFields() {
        Field id = TaskFixture.field("_id", "STRING", "{\"type\":10}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field status = TaskFixture.field("status", "STRING", "{\"type\":10}", false, 2);
        Field amount = TaskFixture.field("amount", "INT32", "{\"type\":8}", false, 3);
        Field createdAt = TaskFixture.field("createdAt", "DATE_TIME", "{\"type\":2,\"fraction\":3}", false, 4);
        return List.of(id, status, amount, createdAt);
    }
}
