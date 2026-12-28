package io.tapdata.engine.it;

import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.ConnHeartbeatUtils;
import io.tapdata.aspect.SourceCDCDelayAspect;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-03.3 流读模式、并发类型转换、心跳穿透与 ProcessControl（MongoDB 副本集真库端到端）")
class StreamReadModesAndCdcDelayMongoIT {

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
    @DisplayName("ENG-03.3-09 MongoDB 源 StreamReadFunction 叠加 toTapValueConcurrent=true 端到端全+增逐行对账")
    void eng03_3_09_mongoStreamReadWithConcurrentToTapValueEndToEndReconcile() {
        String prevEnable = System.getProperty(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_PROP_KEY);
        String prevNum = System.getProperty(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_NUM_PROP_KEY);
        System.setProperty(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_PROP_KEY, "true");
        System.setProperty(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_NUM_PROP_KEY, "4");
        try {
            EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("sr09_conc");
            String coll = pair.table();

            ObjectId initOid = new ObjectId();
            Date initDate = Date.from(Instant.parse("2025-01-15T08:30:00Z"));
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", initOid)
                    .append("price", new Decimal128(new BigDecimal("12345.6789")))
                    .append("createdAt", initDate)
                    .append("tags", List.of("init", "alpha"))
                    .append("nested", new Document("level", 1).append("flag", true)));

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng033-09-mongo-conc",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
            String taskId = harness.prepareAndStartCdc(pair, task, mongoComplexFields());
            try {
                // 并发转换运行时哨兵：验证 HazelcastSourcePdkBaseNode#initToTapValueConcurrent:429 真实拉起并发消费线程
                String expectedNodeMarker = "[" + TaskDtoBuilder.SOURCE_NODE_ID + "]";
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                        () -> Thread.getAllStackTraces().keySet().stream()
                                .anyMatch(t -> t.isAlive()
                                        && t.getName().contains("ToTapValue-Runner-")
                                        && t.getName().contains(expectedNodeMarker)),
                        "MongoDB 开启 SOURCE_TO_TAP_VALUE_CONCURRENT=true 后必须真实运行 ToTapValue-Runner 并发转换线程");

                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));

                // 先发一条基线增量更新取得可解码的 Change Stream resumeToken 基线位置
                pair.sourceMongo().collection(coll).updateOne(
                        new Document("_id", initOid),
                        new Document("$set", new Document("nested.level", 5)));
                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                    Document d = pair.targetMongo().findFirstByField(coll, "_id", initOid);
                    return d != null && d.get("nested", Document.class) != null
                            && Integer.valueOf(5).equals(d.get("nested", Document.class).getInteger("level"))
                            && EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId) != null;
                }, "基线增量更新后应采集到可解码的 MongoDB resumeToken 基线位点");
                EngineFeatureHarness.MongoStreamPosition posBefore =
                        EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId);

                ObjectId oid2 = new ObjectId();
                ObjectId oid3 = new ObjectId();
                Date cdcDate = Date.from(Instant.parse("2026-06-01T10:20:30Z"));
                pair.sourceMongo().collection(coll).insertMany(List.of(
                        new Document("_id", oid2)
                                .append("price", new Decimal128(new BigDecimal("99999.0001")))
                                .append("createdAt", cdcDate)
                                .append("tags", List.of("cdc", "beta", "gamma"))
                                .append("nested", new Document("level", 2).append("flag", false)),
                        new Document("_id", oid3)
                                .append("price", new Decimal128(new BigDecimal("1.50")))
                                .append("createdAt", cdcDate)
                                .append("tags", List.of("to_delete"))
                                .append("nested", new Document("level", 3).append("flag", true))
                ));
                pair.sourceMongo().collection(coll).updateOne(
                        new Document("_id", initOid),
                        new Document("$set", new Document("nested.level", 10).append("tags", List.of("updated", "v2"))));
                pair.sourceMongo().collection(coll).deleteOne(new Document("_id", oid3));

                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                    Document d1 = pair.targetMongo().findFirstByField(coll, "_id", initOid);
                    Document d2 = pair.targetMongo().findFirstByField(coll, "_id", oid2);
                    Document d3 = pair.targetMongo().findFirstByField(coll, "_id", oid3);
                    return d1 != null && d2 != null && d3 == null
                            && d1.get("nested", Document.class) != null
                            && Integer.valueOf(10).equals(d1.get("nested", Document.class).getInteger("level"));
                }, "并发类型转换下 MongoDB I/U/D 增量应收敛一致");

                assertEquals(2L, pair.targetMongo().count(coll));
                Document tgt1 = pair.targetMongo().findFirstByField(coll, "_id", initOid);
                Document tgt2 = pair.targetMongo().findFirstByField(coll, "_id", oid2);
                assertEquals(List.of("updated", "v2"), tgt1.getList("tags", String.class));
                assertEquals(initDate, tgt1.getDate("createdAt"), "全量文档 createdAt 时间戳应保真");
                assertEquals(0, new BigDecimal("99999.0001").compareTo(new BigDecimal(String.valueOf(tgt2.get("price")))));
                assertEquals(cdcDate, tgt2.getDate("createdAt"), "增量文档 createdAt 时间戳应保真");
                assertEquals(List.of("cdc", "beta", "gamma"), tgt2.getList("tags", String.class));
                assertEquals(2, tgt2.get("nested", Document.class).getInteger("level"));
                assertNull(pair.targetMongo().findFirstByField(coll, "_id", oid3));

                ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200), () -> {
                    EngineFeatureHarness.MongoStreamPosition posAfter =
                            EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId);
                    return posAfter != null && posAfter.compareTo(posBefore) > 0;
                }, "解码后的 MongoDB resumeToken 必须严格单调前移，before=" + posBefore);
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
            } finally {
                harness.stopCleanly(taskId);
            }
        } finally {
            restoreProp(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_PROP_KEY, prevEnable);
            restoreProp(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_NUM_PROP_KEY, prevNum);
        }
    }

    @Test
    @DisplayName("ENG-03.3-10 MongoDB 心跳事件端到端穿透链路（源转 HeartbeatEvent → 目标推位点且零脏表）")
    void eng03_3_10_mongoHeartbeatPenetrationEndToEndZeroDirtyCollection() {
        registerHeartbeatSchemaEndpoints();
        List<Long> observedDelays = new CopyOnWriteArrayList<>();
        AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
        AspectObserver<SourceCDCDelayAspect> delayObserver = aspect -> {
            if (aspect != null) {
                observedDelays.add(aspect.getDelay());
            }
        };
        aspectManager.registerAspectObserver(SourceCDCDelayAspect.class, 1, delayObserver);
        try {
            EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("sr10_hb");
            String coll = pair.table();
            pair.sourceSpec().heartbeatEnable(true);
            pair.sourceMongo().database().createCollection(coll);
            String hbInitId = "hb-init-" + coll;
            String hbLiveId = "hb-live-" + coll;
            pair.sourceMongo().collection(ConnHeartbeatUtils.TABLE_NAME).insertOne(
                    new Document("id", hbInitId).append("ts", new Date()));

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng033-10-mongo-hb",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
            String taskId = harness.prepareAndStartCdc(pair, task, mongoSimpleFields());
            try {
                // 仅向源库 _tapdata_heartbeat_table 写入新心跳，验证解码后的 Change Stream resumeToken 真实越过心跳写入 ts
                Document liveHbDoc = new Document("id", hbLiveId).append("ts", new Date());
                pair.sourceMongo().collection(ConnHeartbeatUtils.TABLE_NAME).insertOne(liveHbDoc);
                BsonTimestamp hb1Ts = pair.sourceMongo().latestOplogTimestampForDoc(
                        ConnHeartbeatUtils.TABLE_NAME, liveHbDoc.get("_id"));
                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300), () -> {
                    EngineFeatureHarness.MongoStreamPosition pos =
                            EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId);
                    return pos != null && pos.compareToTimestamp(hb1Ts) >= 0;
                }, "仅写源心跳表时目标端应推进解码 resumeToken 越过心跳 ts=" + hb1Ts);
                EngineFeatureHarness.MongoStreamPosition posAfterHb1 =
                        EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId);

                // 再等超过 5 秒节流窗口更新心跳，同时验证 SourceCDCDelayAspect 上报与 resumeToken 严格单调前移
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(500), () -> {
                    pair.sourceMongo().collection(ConnHeartbeatUtils.TABLE_NAME).updateOne(
                            new Document("id", hbLiveId),
                            new Document("$set", new Document("ts", new Date())));
                    return !observedDelays.isEmpty();
                }, "心跳表更新越过 5 秒节流窗口后应上报 SourceCDCDelayAspect");
                ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(250), () -> {
                    EngineFeatureHarness.MongoStreamPosition posAfterHb2 =
                            EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId);
                    return posAfterHb2 != null && posAfterHb2.compareTo(posAfterHb1) > 0;
                }, "续写心跳后解码 resumeToken 必须严格单调递增，before=" + posAfterHb1);

                assertFalse(pair.targetMongo().collectionExists(ConnHeartbeatUtils.TABLE_NAME),
                        "目标 MongoDB 绝不应创建或写入 _tapdata_heartbeat_table 脏集合");
                assertEquals(0L, pair.targetMongo().count(coll), "未写业务表时目标业务集合应保持 0 文档");
            } finally {
                harness.stopCleanly(taskId);
                pair.sourceMongo().collection(ConnHeartbeatUtils.TABLE_NAME)
                        .deleteMany(new Document("id", new Document("$in", List.of(hbInitId, hbLiveId))));
            }
        } finally {
            aspectManager.unregisterAspectObserver(SourceCDCDelayAspect.class, delayObserver);
            harness.tm().clearCustomEndpoints();
        }
    }

    @Test
    @DisplayName("ENG-03.3-11 StreamReadOneByOne + BatchAcceptor 聚批落真 MongoDB、Mongo 源安全回退与 clearRetryLabelIfRetrying")
    void eng03_3_11_oneByOneBatchAcceptorToMongoFallbackAndRetryLabelClear() throws Exception {
        // 1. Fake-PDK(supportOneByOneStreamRead) -> 真 MongoDB 目标：真实走通 doOneByOneCDC + BatchAcceptor 满批/小包落库
        EngineFeatureHarness.FakePdkToMongoPair oboPair = harness.fakePdkToMongoWithGate("sr11_obo");
        String oboTable = oboPair.table();
        oboPair.sourceSpec().capabilityIds(List.of("stream_read_one_by_one_function"));
        TaskDto oboTask = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng033-11-obo-mongo",
                oboPair.sourceSpec().id, oboTable,
                oboPair.targetSpec().id, oboTable,
                com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        oboTask.setAutoIncrementalBatchSize(true);
        TaskDtoBuilder.configureBatchAndConcurrency(oboTask, 50, 50, 200L, null, null);
        String oboTaskId = harness.prepareAndStartCdc(
                oboPair.sourceSpec(), oboPair.targetSpec(), oboTask,
                List.of(TaskFixture.TableModelSpec.table(oboTable, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            // 低频小包 + 高频连续写入均汇聚落入真 MongoDB 目标
            oboPair.source().emitInsert(oboTable, row(1, "small_pkt"));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> oboPair.targetMongo().findFirstByField(oboTable, "id", 1) != null,
                    "低频小包应经 BatchAcceptor 落入真 MongoDB 目标");

            for (int i = 2; i <= 25; i++) {
                oboPair.source().emitInsert(oboTable, row(i, "burst_" + i));
            }
            EngineFeatureHarness.awaitMongoCount(oboPair.targetMongo(), oboTable, 25L, Duration.ofSeconds(45));
            assertEquals("burst_25", oboPair.targetMongo().findFirstByField(oboTable, "id", 25).getString("name"));
            assertTrue(oboPair.source().streamReadOneByOneInvocations() >= 1, "应真实执行 StreamReadOneByOneFunction");
            assertEquals(0, oboPair.source().streamReadInvocations());
        } finally {
            harness.stopCleanly(oboTaskId);
        }

        // 2. 真 MongoDB 源开 autoIncrementalBatchSize=true（mongodb-connector 2.12.0 未注册 OneByOne）：安全回落批量 StreamRead 零报错
        EngineFeatureHarness.DbPair mongoPair = harness.mongoToMongoWithGate("sr11_fallback");
        String coll = mongoPair.table();
        mongoPair.sourceMongo().database().createCollection(coll);
        TaskDto mongoTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng033-11-mongo-fallback",
                mongoPair.sourceSpec().id, mongoPair.targetSpec().id, List.of(coll));
        mongoTask.setAutoIncrementalBatchSize(true);
        String mongoTaskId = harness.prepareAndStartCdc(mongoPair, mongoTask, mongoSimpleFields());
        try {
            mongoPair.sourceMongo().collection(coll).insertOne(new Document("_id", "fb-1").append("name", "fallback_ok"));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> mongoPair.targetMongo().findFirstByField(coll, "_id", "fb-1") != null,
                    "MongoDB 源未实现 OneByOne 时应安全回退 StreamReadConsumer 并完整落库");
            assertTrue(harness.tm().getErrorEvents(mongoTaskId).isEmpty());
        } finally {
            harness.stopCleanly(mongoTaskId);
        }

        // 3. 验证 clearRetryLabelIfRetrying 在重试态恢复时清除函数重试标签并触发回调
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto mockTask = new TaskDto();
        mockTask.setId(new ObjectId());
        mockTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        when(ctx.getTaskDto()).thenReturn(mockTask);
        HazelcastSourcePdkDataNode node = new HazelcastSourcePdkDataNode(ctx);
        PDKMethodInvoker invoker = mock(PDKMethodInvoker.class);
        HazelcastPdkBaseNode.TaskRetryLifeCycle lifeCycle = mock(HazelcastPdkBaseNode.TaskRetryLifeCycle.class);
        AtomicBoolean clearCalled = new AtomicBoolean(false);
        AtomicBoolean resetCalled = new AtomicBoolean(false);
        when(invoker.getRetryLifeCycle()).thenReturn(lifeCycle);
        when(lifeCycle.isRetrying()).thenReturn(true);
        when(invoker.getClearFunctionRetry()).thenReturn(() -> clearCalled.set(true));
        when(invoker.getResetRetry()).thenReturn(() -> resetCalled.set(true));

        Method clearMethod = HazelcastSourcePdkDataNode.class.getDeclaredMethod("clearRetryLabelIfRetrying", PDKMethodInvoker.class);
        clearMethod.setAccessible(true);
        clearMethod.invoke(node, invoker);

        verify(lifeCycle).success();
        assertTrue(clearCalled.get(), "clearFunctionRetry 必须被调用以清除函数重试状态标签");
        assertTrue(resetCalled.get(), "resetRetry 必须被调用");
    }

    @Test
    @DisplayName("ENG-03.3-12 MongoDB 源→支持 ProcessControlFunction 目标在 offsetCallbackEnable=true 时回调与异常上报")
    void eng03_3_12_mongoSourceToProcessControlTargetCallbackAndErrorPropagation() {
        registerHeartbeatSchemaEndpoints();
        try {
            EngineFeatureHarness.MongoToFakePdkPair pair = harness.mongoToFakePdkWithGate("sr12_pc");
            String coll = pair.table();
            pair.sourceSpec().heartbeatEnable(true);
            pair.targetSpec().capabilityIds(List.of(ConnectionOptions.FLUSH_OFFSET_CALLBACK));
            pair.sourceMongo().database().createCollection(coll);
            String pcInitId = "pc-hb-init-" + coll;
            String pcOkId = "pc-hb-1-" + coll;
            String pcErrId = "pc-hb-err-" + coll;
            pair.sourceMongo().collection(ConnHeartbeatUtils.TABLE_NAME).insertOne(
                    new Document("id", pcInitId).append("ts", new Date()));
            try {
                TaskDto task = TaskDtoBuilder.buildMigrateTask(
                        harness.newObjectIdHex(), "it-eng033-12-pc",
                        pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
                String taskId = harness.prepareAndStartCdc(
                        pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(TaskFixture.TableModelSpec.table(coll, mongoSimpleFields())));

                // 1. 正常心跳触发 ProcessControlFunction 回调，附带 streamOffset / syncStage / sourceTime / nodeIds
                pair.sourceMongo().collection(ConnHeartbeatUtils.TABLE_NAME).insertOne(
                        new Document("id", pcOkId).append("ts", new Date()));
                pair.target().awaitProcessControlEventCount(1, Duration.ofSeconds(45));

                Map<String, Object> first = pair.target().processControlEvents().get(0);
                assertEquals("HeartbeatEvent", first.get("type"));
                @SuppressWarnings("unchecked")
                Map<String, Object> info = (Map<String, Object>) first.get("info");
                assertNotNull(info);
                assertNotNull(info.get("streamOffset"), "HeartbeatEvent.info 应携带 streamOffset");
                assertNotNull(info.get("syncStage"), "HeartbeatEvent.info 应携带 syncStage");
                assertNotNull(info.get("sourceTime"), "HeartbeatEvent.info 应携带 sourceTime");
                assertNotNull(info.get("nodeIds"), "HeartbeatEvent.info 应携带 nodeIds");

                // 2. 注入 ProcessControlFunction 异常，验证交由 errorHandle 上报任务 error 并携带原始异常消息
                pair.target().injectProcessControlErrorOnce(new RuntimeException("it-process-control-failure"));
                pair.sourceMongo().collection(ConnHeartbeatUtils.TABLE_NAME).insertOne(
                        new Document("id", pcErrId).append("ts", new Date()));
                harness.awaitTaskError(taskId, 45);
                String pcErrors = String.valueOf(harness.awaitErrorEvents(taskId, Duration.ofSeconds(15)));
                assertTrue(pcErrors.contains("it-process-control-failure"),
                        "ProcessControlFunction 异常必须传递至 errorEvents，实际=" + pcErrors);
            } finally {
                pair.sourceMongo().collection(ConnHeartbeatUtils.TABLE_NAME)
                        .deleteMany(new Document("id", new Document("$in", List.of(pcInitId, pcOkId, pcErrId))));
            }
        } finally {
            harness.tm().clearCustomEndpoints();
        }
    }

    private static void registerHeartbeatSchemaEndpoints() {
        String hbQualifiedName = "mongo_it_heartbeat_qualified_name";
        String hbTableJson = """
                {
                  "code": "ok",
                  "data": {
                    "id": "_tapdata_heartbeat_table",
                    "name": "_tapdata_heartbeat_table",
                    "nameFieldMap": {
                      "id": {
                        "name": "id",
                        "dataType": "STRING",
                        "primaryKey": true,
                        "primaryKeyPos": 1,
                        "pos": 1,
                        "tapType": {"type": 10}
                      },
                      "ts": {
                        "name": "ts",
                        "dataType": "DATE_TIME",
                        "pos": 2,
                        "tapType": {"type": 1}
                      }
                    }
                  }
                }
                """;
        harness.tm().registerCustomEndpoint("GET", "MetadataInstances/node/heartbeatQualifiedName",
                (m, r, q, body) -> ("{\"code\":\"ok\",\"data\":\"" + hbQualifiedName + "\"}").getBytes(StandardCharsets.UTF_8));
        harness.tm().registerCustomEndpoint("GET", "MetadataInstances/tapTables",
                (m, r, q, body) -> hbTableJson.getBytes(StandardCharsets.UTF_8));
    }

    private static List<Field> mongoSimpleFields() {
        Field id = TaskFixture.field("_id", "STRING", "{\"type\":10}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10}", false, 2);
        return Arrays.asList(id, name);
    }

    private static List<Field> mongoComplexFields() {
        Field id = TaskFixture.field("_id", "STRING", "{\"type\":10,\"bytes\":16777216}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field price = TaskFixture.field("price", "DECIMAL128", "{\"type\":8,\"precision\":34,\"scale\":10}", false, 2);
        Field createdAt = TaskFixture.field("createdAt", "DATE_TIME", "{\"type\":1,\"fraction\":3,\"defaultFraction\":3}", false, 3);
        Field tags = TaskFixture.field("tags", "ARRAY", "{\"type\":2,\"bytes\":16777216}", false, 4);
        Field nested = TaskFixture.field("nested", "DOCUMENT", "{\"type\":4,\"bytes\":16777216}", false, 5);
        return Arrays.asList(id, price, createdAt, tags, nested);
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }

    private static void restoreProp(String key, String prev) {
        if (prev == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, prev);
        }
    }
}
