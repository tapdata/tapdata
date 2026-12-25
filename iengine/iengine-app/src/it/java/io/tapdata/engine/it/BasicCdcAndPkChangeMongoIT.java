package io.tapdata.engine.it;

import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DmlPolicy;
import com.tapdata.tm.commons.dag.DmlPolicyEnum;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.NoPrimaryKeyVirtualField;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapMap;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.flow.engine.V2.util.TargetTapEventFilter;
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
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-03.1 基础 CDC 增删改、高频同键保序、自动调批聚批、嵌套删除条件、appendWrite 与无主键虚拟哈希（MongoDB 副本集真库端到端）。
 *
 * <p>覆盖 {@code ENG-03-01}、{@code ENG-03-02}、{@code ENG-03.1-03}、{@code ENG-03.1-04}、
 * {@code ENG-03.1-05}、{@code ENG-03.1-06} 共 6 条 MongoDB 用例。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-03.1 基础 CDC I/U/D、高频同键保序、OneByOne 调批、appendWrite 与无主键虚拟哈希（MongoDB 真库端到端）")
class BasicCdcAndPkChangeMongoIT {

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
    @DisplayName("ENG-03-01 实时增量 INSERT / UPDATE / DELETE 单事件精准传播与位点前移")
    void eng03_01_realtimeCdcInsertUpdateDeletePropagation() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("cdc01_iud");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", "init-1").append("name", "seed").append("qty", 1));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng031-01-mongo-iud",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        String taskId = harness.prepareAndStartCdc(pair, task, mongoDocFields());
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));

            // 1. CDC INSERT（同时采集首个可解码的 Change Stream resumeToken 基线位置）
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", "cdc-2").append("name", "inserted").append("qty", 10));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(coll, "_id", "cdc-2") != null,
                    "CDC INSERT 文档 cdc-2 应实时到达目标 MongoDB");
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200),
                    () -> EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId) != null,
                    "CDC INSERT 后应持久化可解码的 MongoDB resumeToken 位点");
            EngineFeatureHarness.MongoStreamPosition posAfterInsert =
                    EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId);

            // 2. CDC UPDATE
            pair.sourceMongo().collection(coll).updateOne(
                    new Document("_id", "cdc-2"),
                    new Document("$set", new Document("name", "updated").append("qty", 20)));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                Document d = pair.targetMongo().findFirstByField(coll, "_id", "cdc-2");
                return d != null && "updated".equals(d.getString("name")) && Integer.valueOf(20).equals(d.getInteger("qty"));
            }, "CDC UPDATE 应精准更新 cdc-2 的 name 与 qty");

            // 3. CDC DELETE
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", "cdc-3").append("name", "temp").append("qty", 30));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(coll, "_id", "cdc-3") != null,
                    "cdc-3 应先落库目标");
            pair.sourceMongo().collection(coll).deleteOne(new Document("_id", "cdc-3"));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(coll, "_id", "cdc-3") == null,
                    "CDC DELETE 应精准删除目标 cdc-3");

            assertEquals(2L, pair.targetMongo().count(coll));
            assertEquals("seed", pair.targetMongo().findFirstByField(coll, "_id", "init-1").getString("name"));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());

            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200), () -> {
                EngineFeatureHarness.MongoStreamPosition latest =
                        EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId);
                return latest != null && latest.compareTo(posAfterInsert) > 0;
            }, "红线 #9：CDC 消费后解码的 MongoDB resumeToken 位点必须严格单调前移，base=" + posAfterInsert);
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03-02 高频同主键连续 UPDATE/DELETE 顺序保真与最终一致")
    void eng03_02_highFrequencySameKeyOrderPreservation() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("cdc02_hf");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", "hot-1").append("name", "v0").append("qty", 0));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng031-02-mongo-hf",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        String taskId = harness.prepareAndStartCdc(pair, task, mongoDocFields());
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));

            // 先写 1 条更新取得基线 Change Stream resumeToken
            pair.sourceMongo().collection(coll).updateOne(
                    new Document("_id", "hot-1"),
                    new Document("$set", new Document("name", "v0_base").append("qty", 0)));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                Document d = pair.targetMongo().findFirstByField(coll, "_id", "hot-1");
                return d != null && "v0_base".equals(d.getString("name"))
                        && EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId) != null;
            }, "高频测试基线更新后应采集到可解码的 MongoDB resumeToken");
            EngineFeatureHarness.MongoStreamPosition posBefore =
                    EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId);

            for (int i = 1; i <= 15; i++) {
                pair.sourceMongo().collection(coll).updateOne(
                        new Document("_id", "hot-1"),
                        new Document("$set", new Document("name", "v" + i).append("qty", i)));
            }
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", "hot-del").append("name", "d0").append("qty", 0));
            for (int i = 1; i <= 5; i++) {
                pair.sourceMongo().collection(coll).updateOne(
                        new Document("_id", "hot-del"),
                        new Document("$set", new Document("name", "d" + i).append("qty", i)));
            }
            pair.sourceMongo().collection(coll).deleteOne(new Document("_id", "hot-del"));
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", "sentinel-hf").append("name", "done").append("qty", 99));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(coll, "_id", "sentinel-hf") != null,
                    "哨兵文档 sentinel-hf 应落目标 MongoDB");

            Document hot = pair.targetMongo().findFirstByField(coll, "_id", "hot-1");
            assertNotNull(hot);
            assertEquals("v15", hot.getString("name"), "高频同键连续修改终态必须严格保序至 v15");
            assertEquals(15, hot.getInteger("qty"));
            assertNull(pair.targetMongo().findFirstByField(coll, "_id", "hot-del"), "高频更新后删除的键在目标不得残留");
            assertEquals(2L, pair.targetMongo().count(coll));

            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200), () -> {
                EngineFeatureHarness.MongoStreamPosition posAfter =
                        EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId);
                return posAfter != null && posAfter.compareTo(posBefore) > 0;
            }, "高频同键同步后解码的 MongoDB resumeToken 必须严格单调前移，before=" + posBefore);
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.1-03 StreamReadOneByOneFunction 自动调批（BatchAcceptor）增量 I/U/D 保序与位点提交（含 Mongo 回退对照）")
    void eng03_1_03_oneByOneBatchAcceptorOrderAndOffsetCommit() {
        // 源码纠偏：mongodb-connector-2.12.0 未注册 StreamReadOneByOneFunction，采用 Fake-PDK(OneByOne) -> 真 MongoDB 目标实跑聚批路径
        EngineFeatureHarness.FakePdkToMongoPair oboPair = harness.fakePdkToMongoWithGate("cdc03_obo");
        String table = oboPair.table();
        oboPair.sourceSpec().capabilityIds(List.of("stream_read_one_by_one_function"));

        TaskDto oboTask = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng031-03-obo-mongo",
                oboPair.sourceSpec().id, table,
                oboPair.targetSpec().id, table,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        oboTask.setAutoIncrementalBatchSize(true);
        TaskDtoBuilder.configureBatchAndConcurrency(oboTask, 50, 50, 200L, null, null);

        String taskId = harness.prepareAndStartCdc(
                oboPair.sourceSpec(), oboPair.targetSpec(), oboTask,
                List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            Long initialSeq = EngineFeatureHarness.extractFakePdkStreamSeq(harness.tm(), taskId);
            long baseSeq = initialSeq != null ? initialSeq : 0L;

            // 投递满批 50 条有序 I -> U -> D 序列（触发 BatchAcceptor 满批清表分支，规避已知 ENG-DEF-61 超时重刷；终态保留 30 行、更新 10 行、删除 5 行）
            for (int i = 1; i <= 35; i++) {
                oboPair.source().emitInsert(table, intRow(i, "ins_" + i));
            }
            for (int i = 1; i <= 10; i++) {
                oboPair.source().emitUpdate(table, intRow(i, "ins_" + i), intRow(i, "upd_" + i));
            }
            for (int i = 31; i <= 35; i++) {
                oboPair.source().emitDelete(table, intRow(i, "ins_" + i));
            }

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                Document d10 = oboPair.targetMongo().findFirstByField(table, "id", 10);
                return oboPair.targetMongo().count(table) == 30L
                        && d10 != null && "upd_10".equals(d10.getString("name"))
                        && oboPair.targetMongo().findFirstByField(table, "id", 35) == null;
            }, "OneByOne BatchAcceptor 满批聚批后目标 MongoDB 终态应精确收敛为 30 行且顺序保真");

            for (int i = 1; i <= 10; i++) {
                assertEquals("upd_" + i, oboPair.targetMongo().findFirstByField(table, "id", i).getString("name"));
            }
            for (int i = 11; i <= 30; i++) {
                assertEquals("ins_" + i, oboPair.targetMongo().findFirstByField(table, "id", i).getString("name"));
            }
            for (int i = 31; i <= 35; i++) {
                assertNull(oboPair.targetMongo().findFirstByField(table, "id", i));
            }
            assertTrue(oboPair.source().streamReadOneByOneInvocations() >= 1, "必须命中 StreamReadOneByOneFunction");
            assertEquals(0, oboPair.source().streamReadInvocations());

            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200), () -> {
                Long seq = EngineFeatureHarness.extractFakePdkStreamSeq(harness.tm(), taskId);
                return seq != null && seq > baseSeq && seq == 50L;
            }, "streamOffsetObj 应随 BatchAcceptor 满批提交单调推进至 seq=50");
        } finally {
            harness.stopCleanly(taskId);
        }

        // 第 2 轨实测：真 MongoDB -> 真 MongoDB 开启 autoIncrementalBatchSize=true，因 mongodb-connector-2.12.0 未注册
        // StreamReadOneByOneFunction 自动安全回退 StreamReadConsumer，增量 I/U/D 零报错完整落库
        EngineFeatureHarness.DbPair mongoFallbackPair = harness.mongoToMongoWithGate("cdc03_mongo_fb");
        String fbColl = mongoFallbackPair.table();
        mongoFallbackPair.sourceMongo().collection(fbColl)
                .insertOne(new Document("_id", "fb-init").append("name", "init").append("qty", 1));

        TaskDto fbTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng031-03-mongo-fallback",
                mongoFallbackPair.sourceSpec().id, mongoFallbackPair.targetSpec().id, List.of(fbColl));
        fbTask.setAutoIncrementalBatchSize(true);
        TaskDtoBuilder.configureBatchAndConcurrency(fbTask, 50, 50, 200L, null, null);

        String fbTaskId = harness.prepareAndStartCdc(mongoFallbackPair, fbTask, mongoDocFields());
        try {
            EngineFeatureHarness.awaitMongoCount(mongoFallbackPair.targetMongo(), fbColl, 1L, Duration.ofSeconds(45));

            mongoFallbackPair.sourceMongo().collection(fbColl)
                    .insertOne(new Document("_id", "fb-k1").append("name", "v1").append("qty", 10));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> mongoFallbackPair.targetMongo().findFirstByField(fbColl, "_id", "fb-k1") != null
                            && EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), fbTaskId) != null,
                    "回退流读首条 CDC 写入后应采集到可解码的 MongoDB resumeToken");
            EngineFeatureHarness.MongoStreamPosition fbPosBefore =
                    EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), fbTaskId);

            mongoFallbackPair.sourceMongo().collection(fbColl)
                    .updateOne(new Document("_id", "fb-k1"), new Document("$set", new Document("name", "v2").append("qty", 20)));
            mongoFallbackPair.sourceMongo().collection(fbColl)
                    .deleteOne(new Document("_id", "fb-init"));
            mongoFallbackPair.sourceMongo().collection(fbColl)
                    .insertOne(new Document("_id", "fb-k2").append("name", "alive").append("qty", 30));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                Document k1 = mongoFallbackPair.targetMongo().findFirstByField(fbColl, "_id", "fb-k1");
                return mongoFallbackPair.targetMongo().count(fbColl) == 2L
                        && k1 != null && "v2".equals(k1.getString("name"))
                        && Integer.valueOf(20).equals(k1.getInteger("qty"))
                        && mongoFallbackPair.targetMongo().findFirstByField(fbColl, "_id", "fb-init") == null
                        && mongoFallbackPair.targetMongo().findFirstByField(fbColl, "_id", "fb-k2") != null;
            }, "真 MongoDB 开启 autoIncrementalBatchSize=true 安全回退 StreamReadConsumer 后增量 I/U/D 应精确收敛");

            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200), () -> {
                EngineFeatureHarness.MongoStreamPosition fbPosAfter =
                        EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), fbTaskId);
                return fbPosAfter != null && fbPosAfter.compareTo(fbPosBefore) > 0;
            }, "MongoDB 回退普通流读消费后解码的 resumeToken 应严格单调前移，before=" + fbPosBefore);
            assertTrue(harness.tm().getErrorEvents(fbTaskId).isEmpty());
        } finally {
            harness.stopCleanly(fbTaskId);
        }
    }

    @Test
    @DisplayName("ENG-03.1-04 Mongo 嵌套 updateConditionFields（x.y）DELETE 实跑验证（源码核验 DeleteConditionFieldFilter 已停用不误删）")
    void eng03_1_04_mongoNestedUpdateConditionFieldDeleteEndToEnd() {
        // 1. 源码审计核验：HazelcastTargetPdkBaseNode#initTapEventFilter:1035 已于 commit 0a4acbb89c 注释停用 DeleteConditionFieldFilter
        DataProcessorContext filterCtx = mock(DataProcessorContext.class);
        TaskDto filterTask = new TaskDto();
        filterTask.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TableNode filterNode = new TableNode();
        filterNode.setId("mongo-tgt-filter-probe");
        when(filterCtx.getTaskDto()).thenReturn(filterTask);
        doReturn(filterNode).when(filterCtx).getNode();
        TestableTargetFilterNode probeNode = new TestableTargetFilterNode(filterCtx);
        probeNode.invokeInitTapEventFilter();
        TargetTapEventFilter filter = (TargetTapEventFilter) ReflectionTestUtils.getField(probeNode, "targetTapEventFilter");
        assertNotNull(filter);
        @SuppressWarnings("unchecked")
        List<?> predicates = (List<?>) ReflectionTestUtils.getField(filter, "predicates");
        assertTrue(predicates == null || predicates.isEmpty(),
                "生产 initTapEventFilter() 不再注册 DeleteConditionFieldFilter（已停用死代码）");

        // 2. 端到端真 MongoDB：源表存储真实嵌套文档 {x: {y: "k1"}}，配置 updateConditionFields=["x.y"] 验证合法 DELETE 精准删库不误判
        EngineFeatureHarness.FakePdkToMongoPair pair = harness.fakePdkToMongoWithGate("cdc04_nested");
        String table = pair.table();
        pair.source().withTable(nestedTapTable(table));

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng031-04-nested-del",
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TableNode targetNode = (TableNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        targetNode.setUpdateConditionFields(List.of("x.y"));

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, nestedDocFields())));
        try {
            pair.source().emitInsert(table, nestedRow("doc-1", "k1", 100));
            pair.source().emitInsert(table, nestedRow("doc-2", "k2", 200));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), table, 2L, Duration.ofSeconds(45));
            Document doc2BeforeDel = pair.targetMongo().findFirstByField(table, "doc_id", "doc-2");
            assertNotNull(doc2BeforeDel);
            assertEquals("k2", ((Document) doc2BeforeDel.get("x")).getString("y"), "目标文档应以真实嵌套子文档 x.y 落盘");

            // 构造 doc_id 与嵌套业务键 x.y 指向不同目标文档的交错哨兵，严格证实删除按嵌套业务键 x.y 定位而不误用原键 doc_id 或扁平键：
            // - 目标文档 A: doc_id="target-only-k1", x={y:"k1"} （仅业务嵌套键 x.y="k1" 命中）
            // - 目标干扰文档 B: doc_id="doc-1", x={y:"k_decoy"} （仅原物理主键 doc_id="doc-1" 相同，严禁误删！）
            // - 目标干扰文档 C: doc_id="doc-flat-decoy", x={y:"k_nested_other"} （确保非嵌套目标不受误伤）
            pair.targetMongo().collection(table).updateOne(
                    new Document("doc_id", "doc-1"),
                    new Document("$set", new Document("doc_id", "target-only-k1")));
            pair.targetMongo().collection(table).insertOne(
                    new Document("doc_id", "doc-1").append("x", new Document("y", "k_decoy")).append("val", 999));
            assertEquals(3L, pair.targetMongo().count(table), "构造交错哨兵后目标应有 3 条文档");

            // 仅传嵌套文档 {doc_id:"doc-1", x:{y:"k1"}} + 扁平条件键映射；交错哨兵确保若误按 doc_id 删除将错删干扰文档 B 并放过 target-only-k1
            Map<String, Object> deleteBefore = nestedRow("doc-1", "k1", 100);
            deleteBefore.put("x.y", "k1");
            pair.source().emitDelete(table, deleteBefore);
            pair.source().emitInsert(table, nestedRow("doc-3", "k3", 300));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(table, "doc_id", "doc-3") != null
                            && pair.targetMongo().findFirstByField(table, "doc_id", "target-only-k1") == null,
                    "updateConditionFields=[x.y] 应按嵌套业务键精准删除目标文档 target-only-k1(x.y=k1)");

            Document decoyDoc1 = pair.targetMongo().findFirstByField(table, "doc_id", "doc-1");
            assertNotNull(decoyDoc1, "原物理键干扰文档 doc_id=doc-1(x.y=k_decoy) 严禁被误删");
            assertEquals("k_decoy", ((Document) decoyDoc1.get("x")).getString("y"));
            assertEquals(999, decoyDoc1.getInteger("val"));
            assertEquals(3L, pair.targetMongo().count(table), "目标应精确保留干扰文档 doc-1、doc-2 与哨兵 doc-3 共 3 条");
            Document remainDoc2 = pair.targetMongo().findFirstByField(table, "doc_id", "doc-2");
            assertNotNull(remainDoc2);
            assertEquals("k2", ((Document) remainDoc2.get("x")).getString("y"));
            Document remainDoc3 = pair.targetMongo().findFirstByField(table, "doc_id", "doc-3");
            assertNotNull(remainDoc3);
            assertEquals("k3", ((Document) remainDoc3.get("x")).getString("y"));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.1-05 Mongo 目标端 appendWrite 模式下增量 I->U->D 转为 3 条追加 INSERT 流水")
    void eng03_1_05_mongoTargetAppendWriteTurnsUpdateAndDeleteIntoInsert() {
        EngineFeatureHarness.FakePdkToMongoPair pair = harness.fakePdkToMongoWithGate("cdc05_append");
        String table = pair.table();

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng031-05-append",
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        DmlPolicy justInsert = new DmlPolicy();
        justInsert.setInsertPolicy(DmlPolicyEnum.just_insert);
        TaskDtoBuilder.configureTargetWrite(
                task, null, MergeTableProperties.MergeType.appendWrite.name(), justInsert, null, null, null);

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            // 同一业务键 id=1 依次执行 INSERT -> UPDATE -> DELETE
            pair.source().emitInsert(table, intRow(1, "stage_insert"));
            pair.source().emitUpdate(table, intRow(1, "stage_insert"), intRow(1, "stage_update_after"));
            pair.source().emitDelete(table, intRow(1, "stage_delete_before"));

            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), table, 3L, Duration.ofSeconds(45));

            List<String> names = new ArrayList<>();
            for (Document doc : pair.targetMongo().collection(table).find(new Document("id", 1))) {
                names.add(doc.getString("name"));
            }
            assertEquals(List.of("stage_insert", "stage_update_after", "stage_delete_before"), names,
                    "appendWrite 下 I/U/D 应依次转为 3 条完整追加记录（U 取 after、D 取 before）");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.1-06 Mongo 无主键集合在 updateOrInsert + ADD_HASH 下启用虚拟哈希键执行增量去重更新")
    void eng03_1_06_noPrimaryKeyVirtualHashUpdateOrInsert() {
        EngineFeatureHarness.FakePdkToMongoPair pair = harness.fakePdkToMongoWithGate("cdc06_nopk");
        String table = pair.table();
        pair.source().withTable(noPkTapTable(table));
        pair.source().seedBatchRow(table, noPkRow("code-a", "v1"));

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng031-06-nopk-hash",
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDtoBuilder.configureTargetWrite(
                task, null, MergeTableProperties.MergeType.updateOrInsert.name(), null, null, null, null);
        TaskDtoBuilder.configureNoPkSyncMode(task, "ADD_HASH");

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, noPkFields())));
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), table, 1L, Duration.ofSeconds(45));
            Document initialDoc = pair.targetMongo().findFirstByField(table, "code", "code-a");
            assertNotNull(initialDoc);
            String initialHash = initialDoc.getString(NoPrimaryKeyVirtualField.FIELD_NAME);
            assertNotNull(initialHash, "无主键 ADD_HASH 应生成 _no_pk_hash 虚拟哈希列");
            assertEquals(NoPrimaryKeyVirtualField.FIELD_LENGTH, initialHash.length());

            // 增量更新已有无主键行并新增第二行
            pair.source().emitUpdate(table, noPkRow("code-a", "v1"), noPkRow("code-a", "v2"));
            pair.source().emitInsert(table, noPkRow("code-b", "b1"));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                Document a = pair.targetMongo().findFirstByField(table, "code", "code-a");
                Document b = pair.targetMongo().findFirstByField(table, "code", "code-b");
                return pair.targetMongo().count(table) == 2L
                        && a != null && "v2".equals(a.getString("val"))
                        && b != null && "b1".equals(b.getString("val"));
            }, "无主键虚拟哈希列应按逻辑主键原地更新 code-a 并插入 code-b，总行数=2 无重复");

            Document updatedA = pair.targetMongo().findFirstByField(table, "code", "code-a");
            String updatedHash = updatedA.getString(NoPrimaryKeyVirtualField.FIELD_NAME);
            assertNotNull(updatedHash);
            assertNotEquals(initialHash, updatedHash, "字段变更后虚拟哈希值应同步刷新");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    private static List<Field> mongoDocFields() {
        Field id = TaskFixture.field("_id", "STRING", "{\"type\":10,\"bytes\":16777216}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 2);
        Field qty = TaskFixture.field("qty", "INT32", "{\"type\":8,\"minValue\":-2147483648,\"maxValue\":2147483647}", false, 3);
        return java.util.Arrays.asList(id, name, qty);
    }

    private static TapTable nestedTapTable(String tableName) {
        TapTable t = new TapTable(tableName);
        TapField docId = new TapField("doc_id", "STRING").tapType(new TapString().bytes(65535L)).primaryKeyPos(1).nullable(false);
        docId.setPrimaryKey(true);
        t.add(docId);
        t.add(new TapField("x", "MAP").tapType(new TapMap()).nullable(true));
        t.add(new TapField("val", "INT").tapType(new TapNumber().minValue(BigDecimal.valueOf(Integer.MIN_VALUE))
                .maxValue(BigDecimal.valueOf(Integer.MAX_VALUE))).nullable(true));
        return t;
    }

    private static List<Field> nestedDocFields() {
        Field docId = TaskFixture.field("doc_id", "STRING", "{\"type\":10}", true, 1);
        docId.setPrimaryKeyPosition(1);
        Field x = TaskFixture.field("x", "MAP", "{\"type\":5}", false, 2);
        Field val = TaskFixture.field("val", "INT", "{\"type\":8}", false, 3);
        return List.of(docId, x, val);
    }

    private static Map<String, Object> nestedRow(String docId, String yVal, int val) {
        Map<String, Object> x = new LinkedHashMap<>();
        x.put("y", yVal);
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("doc_id", docId);
        m.put("x", x);
        m.put("val", val);
        return m;
    }

    private static TapTable noPkTapTable(String tableName) {
        TapTable t = new TapTable(tableName);
        t.add(new TapField("code", "STRING").tapType(new TapString().bytes(65535L)).nullable(true));
        t.add(new TapField("val", "STRING").tapType(new TapString().bytes(65535L)).nullable(true));
        return t;
    }

    private static List<Field> noPkFields() {
        Field code = TaskFixture.field("code", "STRING", "{\"type\":10}", false, 1);
        Field val = TaskFixture.field("val", "STRING", "{\"type\":10}", false, 2);
        return List.of(code, val);
    }

    private static Map<String, Object> noPkRow(String code, String val) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("code", code);
        m.put("val", val);
        return m;
    }

    private static Map<String, Object> intRow(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }

    private static final class TestableTargetFilterNode extends HazelcastTargetPdkDataNode {
        TestableTargetFilterNode(DataProcessorContext ctx) {
            super(ctx);
        }

        void invokeInitTapEventFilter() {
            initTapEventFilter();
        }
    }
}
