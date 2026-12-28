package io.tapdata.engine.it;

import com.hazelcast.jet.core.Outbox;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.TransformToTapValueResult;
import com.tapdata.entity.task.context.ProcessorBaseContext;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.dag.process.StandardJsProcessorNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.CacheRebuildStatus;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.value.TapArrayValue;
import io.tapdata.entity.schema.value.TapMapValue;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.node.hazelcast.HazelcastBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.NodeControlLayer;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.NodeController;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderController;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderControllerExCode_21;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderService;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskService;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-03.6 1→N 扇出克隆隔离、背压 {@code bucketIndex} 续发与 {@link SnapshotOrderController} 顺序控制边界（MongoDB 副本集真库端到端）。
 *
 * <p>覆盖 {@code ENG-03.6-01}、{@code ENG-03.6-02}、{@code ENG-03.6-06}、{@code ENG-03.6-07} 共 4 条 MongoDB 用例。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-03.6 1→N 扇出克隆隔离、bucketIndex 背压续发与 SnapshotOrderController 边界（MongoDB 真库端到端）")
class FanoutAndSnapshotOrderMongoIT {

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
    @DisplayName("ENG-03.6-01 Mongo 1→3 扇出克隆隔离边界：nodeIds/after 独立深拷贝与 info/transformToTapValueResult 边界核查")
    void eng03_6_01_mongoOneToThreeFanoutCloneIsolationAndShallowBoundary() {
        // 1. 精准验证 TapdataEvent#clone 字段隔离契约与浅拷贝边界
        TapdataEvent origin = new TapdataEvent();
        origin.addNodeId("src-1");
        Map<String, Object> info = new HashMap<>();
        List<String> sharedNestedList = new ArrayList<>(List.of("tag-a"));
        info.put("mutableList", sharedNestedList);
        info.put("k", "v1");
        origin.setInfo(info);
        TransformToTapValueResult transformRes = TransformToTapValueResult.create();
        origin.setTransformToTapValueResult(transformRes);

        Map<String, Object> nestedProfile = new LinkedHashMap<>();
        nestedProfile.put("city", "shenzhen");
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("_id", "u1");
        after.put("profile", nestedProfile);
        after.put("tags", new ArrayList<>(List.of("x", "y")));
        origin.setTapEvent(TapInsertRecordEvent.create().table("t").after(after).referenceTime(System.currentTimeMillis()));

        TapdataEvent cloned = (TapdataEvent) origin.clone();
        assertNotSame(origin.getNodeIds(), cloned.getNodeIds(), "clone 后 nodeIds 必须为独立 List");
        cloned.addNodeId("branch-1");
        assertEquals(List.of("src-1"), origin.getNodeIds(), "修改克隆体 nodeIds 不得污染原事件");

        Map<String, Object> clonedAfter = ((TapInsertRecordEvent) cloned.getTapEvent()).getAfter();
        assertNotSame(after, clonedAfter, "clone 后 tapEvent.after 必须独立拷贝");
        clonedAfter.put("branch_only", "b1");
        assertFalse(after.containsKey("branch_only"), "修改克隆体顶层字段不得污染原事件 after");

        // 核验 info 外层 Map 独立（不强迫绑定浅拷贝共享引用，以便深拷贝范围扩大的合理修法不会在包装外失败）
        @SuppressWarnings("unchecked")
        Map<String, Object> originInfoMap = (Map<String, Object>) ReflectionTestUtils.getField(origin, "info");
        @SuppressWarnings("unchecked")
        Map<String, Object> clonedInfoMap = (Map<String, Object>) ReflectionTestUtils.getField(cloned, "info");
        assertNotSame(originInfoMap, clonedInfoMap, "info 外层 Map 独立");
        clonedInfoMap.put("k", "v2");
        assertEquals("v1", origin.getInfo("k"));

        // 验证 toTapValue 后的 TapMapValue 与 TapArrayValue 原地修改隔离（以内容不被污染为业务契约，收入 XFAIL assertAll）
        Map<String, Object> origProfileMap = new LinkedHashMap<>();
        origProfileMap.put("city", "sh");
        List<Object> origTagsList = new ArrayList<>(List.of("gamma"));
        Map<String, Object> tapValAfter = new LinkedHashMap<>();
        tapValAfter.put("_id", "u2");
        tapValAfter.put("profile", new TapMapValue(origProfileMap));
        tapValAfter.put("tags", new TapArrayValue(origTagsList));
        TapdataEvent tapValOrigin = new TapdataEvent();
        tapValOrigin.setTapEvent(TapInsertRecordEvent.create().table("t").after(tapValAfter).referenceTime(System.currentTimeMillis()));
        TapdataEvent tapValCloned = (TapdataEvent) tapValOrigin.clone();
        Map<String, Object> tapValClonedAfter = ((TapInsertRecordEvent) tapValCloned.getTapEvent()).getAfter();
        TapMapValue clonedMapVal = (TapMapValue) tapValClonedAfter.get("profile");
        TapArrayValue clonedArrVal = (TapArrayValue) tapValClonedAfter.get("tags");
        clonedMapVal.getValue().put("city", "bj_mutated");
        clonedArrVal.getValue().add("mutated");
        Object origCityAfterCloneMutate = origProfileMap.get("city");
        List<Object> origTagsAfterCloneMutate = new ArrayList<>(origTagsList);

        // 2. 端到端真 MongoDB 单源（含嵌套文档与数组字段）扇出至 3 个下游目标分支（同目标库 3 独立集合，兼容本地 rs0 与 DBForge）
        EngineFeatureHarness.DbPair basePair = harness.mongoToMongoWithGate("fan01_m1");
        String coll = basePair.table();
        String tgtColl1 = coll + "_b1";
        String tgtColl2 = coll + "_b2";
        String tgtColl3 = coll + "_b3";
        harness.onClose(() -> {
            basePair.targetMongo().dropCollection(tgtColl1);
            basePair.targetMongo().dropCollection(tgtColl2);
            basePair.targetMongo().dropCollection(tgtColl3);
        });

        basePair.sourceMongo().collection(coll).insertOne(new Document("_id", "doc-1")
                .append("profile", new Document("city", "sz").append("level", 1))
                .append("tags", List.of("alpha", "beta"))
                .append("drop_me", "keep_in_b2_b3"));

        TaskDto fanoutTask = buildOneToThreeMongoFanoutTask(
                harness.newObjectIdHex(), "it-eng036-01-fanout3",
                basePair.sourceSpec().id, coll,
                basePair.targetSpec().id, tgtColl1, tgtColl2, tgtColl3);

        TaskFixture.prepareCustom(
                harness.runtime(), fanoutTask,
                List.of(basePair.sourceSpec(), basePair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(coll, mongoNestedFields()))));
        String taskId = harness.runtime().submitTask(fanoutTask);
        try {
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            EngineFeatureHarness.awaitMongoCount(basePair.targetMongo(), tgtColl1, 1L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitMongoCount(basePair.targetMongo(), tgtColl2, 1L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitMongoCount(basePair.targetMongo(), tgtColl3, 1L, Duration.ofSeconds(45));

            // CDC 写入第 2 条嵌套文档
            basePair.sourceMongo().collection(coll).insertOne(new Document("_id", "doc-2")
                    .append("profile", new Document("city", "sh").append("level", 2))
                    .append("tags", List.of("gamma"))
                    .append("drop_me", "orig_2"));

            EngineFeatureHarness.awaitMongoCount(basePair.targetMongo(), tgtColl1, 2L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitMongoCount(basePair.targetMongo(), tgtColl2, 2L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitMongoCount(basePair.targetMongo(), tgtColl3, 2L, Duration.ofSeconds(45));

            // 分支 1：原地增删顶层字段 + 改写嵌套 profile.city 与嵌套数组 tags.push('mutated')
            Document b1 = basePair.targetMongo().findFirstByField(tgtColl1, "_id", "doc-2");
            assertEquals("b1_added", b1.getString("branch1_flag"));
            assertEquals("bj_mutated", ((Document) b1.get("profile")).getString("city"));
            assertTrue(b1.getList("tags", String.class).contains("mutated"),
                    "分支 1 原地修改 tags.push('mutated') 应落库分支 1，实际=" + b1.get("tags"));
            assertNull(b1.get("drop_me"), "分支 1 删除 drop_me 应生效");
            assertNull(b1.get("branch2_flag"), "分支 2 字段不得污染分支 1");

            // 顶层标量对照组：分支 2 与分支 3 的顶层字段（drop_me / branch1_flag / branch2_flag）隔离完好
            Document b2 = basePair.targetMongo().findFirstByField(tgtColl2, "_id", "doc-2");
            assertEquals("b2_added", b2.getString("branch2_flag"));
            assertEquals("orig_2", b2.getString("drop_me"), "分支 1 顶层 delete drop_me 不得污染分支 2");
            assertNull(b2.get("branch1_flag"));

            Document b3 = basePair.targetMongo().findFirstByField(tgtColl3, "_id", "doc-2");
            assertEquals("orig_2", b3.getString("drop_me"), "分支 1 顶层 delete drop_me 不得污染分支 3");
            assertNull(b3.get("branch1_flag"));
            assertNull(b3.get("branch2_flag"));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());

            // 嵌套 TapMapValue + TapArrayValue 跨分支业务内容隔离正向期望（锁定 ENG-DEF-65；assertAll 互不遮蔽，全部修复后干净 XPASS）
            String b3City = ((Document) b3.get("profile")).getString("city");
            List<String> b3Tags = b3.getList("tags", String.class);
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#127/ENG-DEF-65",
                    "TapdataEvent#clone -> TapUtilsImpl#clone:46-75 对经 toTapValue 包装的 TapMapValue/TapArrayValue 落入 else 返回原引用，1→N 扇出任一分支 JS 原地改写嵌套对象或数组直接污染直通分支真实数据",
                    "ENG-DEF-65 嵌套克隆隔离",
                    () -> assertAll(
                            () -> assertEquals("sh", b3City,
                                    "ENG-DEF-65 嵌套克隆隔离[E2E-TapMapValue]: 直通分支 3 嵌套文档 profile.city 必须仍为 sh"),
                            () -> assertEquals(List.of("gamma"), b3Tags,
                                    "ENG-DEF-65 嵌套克隆隔离[E2E-TapArrayValue]: 直通分支 3 嵌套数组 tags 不得混入分支 1 的 mutated"),
                            () -> assertEquals("sh", origCityAfterCloneMutate,
                                    "ENG-DEF-65 嵌套克隆隔离[Clone-TapMapValue]: 修改克隆体 TapMapValue 内部 Map 不得污染原对象"),
                            () -> assertEquals(List.of("gamma"), origTagsAfterCloneMutate,
                                    "ENG-DEF-65 嵌套克隆隔离[Clone-TapArrayValue]: 修改克隆体 TapArrayValue 内部 List 不得污染原对象")
                    ));
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.6-02 1→2 扇出单分支背压阻塞与 bucketIndex 断点续发零重复")
    void eng03_6_02_mongoFanoutBackpressureAndBucketIndexResumeNoDuplicate() {
        // 1. 精确验证 HazelcastBaseNode#offer/tryEmit 背压时保留 bucketIndex=1、不回退重发 bucket 0，成功后归零
        Outbox mockOutbox = mock(Outbox.class);
        when(mockOutbox.bucketCount()).thenReturn(2);
        AtomicInteger bucket0Calls = new AtomicInteger(0);
        AtomicInteger bucket1Calls = new AtomicInteger(0);
        doAnswer(inv -> {
            bucket0Calls.incrementAndGet();
            return true;
        }).when(mockOutbox).offer(eq(0), any());
        doAnswer(inv -> bucket1Calls.incrementAndGet() >= 2)
                .when(mockOutbox).offer(eq(1), any());

        ProcessorBaseContext procCtx = mock(ProcessorBaseContext.class);
        TaskDto dummyTask = mock(TaskDto.class);
        when(dummyTask.getId()).thenReturn(new ObjectId());
        when(dummyTask.isPreviewTask()).thenReturn(false);
        when(procCtx.getTaskDto()).thenReturn(dummyTask);
        TableNode srcNode = new TableNode();
        srcNode.setId("src-fanout");
        org.mockito.Mockito.doReturn(srcNode).when(procCtx).getNode();

        BackpressureProbeNode probeNode = new BackpressureProbeNode(procCtx, mockOutbox);
        TapdataEvent event = new TapdataEvent();
        event.setTapEvent(TapInsertRecordEvent.create().table("t").after(Map.of("_id", "k1")).referenceTime(System.currentTimeMillis()));

        assertFalse(probeNode.callOffer(event), "bucket 1 背压返回 false 时 offer 必须返回 false");
        assertEquals(1, probeNode.currentBucketIndex(), "背压后必须保留 bucketIndex=1");
        assertEquals(1, bucket0Calls.get(), "bucket 0 仅发送 1 次");
        assertEquals(1, bucket1Calls.get(), "bucket 1 首次尝试 1 次");

        assertTrue(probeNode.callOffer(event), "背压解除后重调 offer 应成功返回 true");
        assertEquals(0, probeNode.currentBucketIndex(), "全部 bucket 完成后 bucketIndex 必须归零");
        assertEquals(1, bucket0Calls.get(), "断点续发严禁回退重发 bucket 0（零重复）");
        assertEquals(2, bucket1Calls.get(), "bucket 1 补发成功");

        // 2. 端到端真 MongoDB 源扇出至 2 个下游目标（分支 1 真 MongoDB 快写 + 分支 2 Fake-PDK 注入写延迟制造背压）
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("fan02_bp");
        String coll = pair.table();
        FakePdkHub.Endpoint slowTarget = FakePdkHub.createEndpoint("slow_tgt_" + coll).withDefaultTable(coll);
        harness.onClose(slowTarget::close);
        slowTarget.writeDelayMs(50L);
        TaskFixture.ConnSpec slowTargetSpec = TaskFixture.ConnSpec.fakePdk(harness.newObjectIdHex(), slowTarget.hubKey())
                .name("fake-slow-tgt-" + coll);

        TaskDto task = buildOneToTwoTableFanoutTask(
                harness.newObjectIdHex(), "it-eng036-02-backpressure",
                pair.sourceSpec().id, coll,
                pair.targetSpec().id, slowTargetSpec.id);

        pair.sourceMongo().database().createCollection(coll);
        TaskFixture.prepareCustom(
                harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec(), slowTargetSpec),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(coll, mongoSimpleFields()))));
        String taskId = harness.runtime().submitTask(task);
        try {
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Set<String> expectedIds = new HashSet<>();
            List<Document> batch = new ArrayList<>();
            for (int i = 1; i <= 15; i++) {
                String id = "bp-" + i;
                expectedIds.add(id);
                batch.add(new Document("_id", id).append("name", "val_" + i));
            }
            pair.sourceMongo().collection(coll).insertMany(batch);

            // 快分支先收敛，随后解除慢分支背压验证两目标行数与主键集合完全一致且无重复
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 15L, Duration.ofSeconds(45));
            slowTarget.writeDelayMs(0L);
            slowTarget.awaitTargetRowCount(coll, 15L, Duration.ofSeconds(45));

            Set<String> mongoIds = new HashSet<>();
            for (Document doc : pair.targetMongo().collection(coll).find()) {
                mongoIds.add(doc.getString("_id"));
            }
            assertEquals(expectedIds, mongoIds, "快分支 MongoDB 主键集合应精确等于源端");
            assertEquals(expectedIds, slowTarget.targetRows(coll).keySet(), "背压解除后慢分支主键集合应精确一致无遗漏");
            assertEquals(15, slowTarget.writtenRecords().size(), "慢分支写入记录总数应精确为 15（零重复）");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            slowTarget.writeDelayMs(0L);
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.6-06 SNAPSHOT_ORDER_LIST 非法格式拦截报 21008/21001 与局部 reFullRun 清除重排")
    void eng03_6_06_snapshotOrderListFormatError21008AndReFullRunRemoval() throws Exception {
        // 1. attrs.SNAPSHOT_ORDER_LIST 注入非 byte[]/String 对象 -> 21008 经 initSnapshotOrder 包装为 21001
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("fan06_order");
        String mainColl = pair.table() + "_main";
        String subColl = pair.table() + "_sub";
        String tgtColl = pair.table() + "_merged";
        harness.onClose(() -> {
            pair.sourceMongo().dropCollection(mainColl);
            pair.sourceMongo().dropCollection(subColl);
            pair.targetMongo().dropCollection(tgtColl);
        });
        pair.sourceMongo().collection(mainColl).insertOne(new Document("_id", "m1").append("title", "order-1"));
        pair.sourceMongo().collection(subColl).insertOne(new Document("_id", "s1").append("order_id", "m1").append("sku", "book"));

        TaskDto badOrderTask = TaskDtoBuilder.buildMergeTask(
                harness.newObjectIdHex(), "it-eng036-06-bad-format",
                pair.sourceSpec().id, mainColl,
                pair.sourceSpec().id, subColl,
                pair.targetSpec().id, tgtColl,
                "_id", "order_id", "items", true);
        badOrderTask.setAttrs(new LinkedHashMap<>(Map.of(
                SnapshotOrderService.SNAPSHOT_ORDER_LIST_KEY, Map.of("invalid", 42))));

        TaskFixture.prepareCustom(
                harness.runtime(), badOrderTask,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(
                        "merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainColl, mergeMainFields())),
                        "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subColl, mergeSubFields()))
                ));
        String badTaskId = harness.runtime().submitTask(badOrderTask);
        try {
            harness.awaitTaskError(badTaskId, 60);
            // initSnapshotOrder 在 Jet 启动前同步失败，错误日志与异常栈记录在 MonitoringLogs 中
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> harness.tm().getMonitoringLogs(badTaskId).stream().anyMatch(log -> {
                        String s = String.valueOf(log);
                        return s.contains(SnapshotOrderControllerExCode_21.SNAPSHOT_ORDER_LIST_FORMAT_ERROR)
                                || s.contains(SnapshotOrderControllerExCode_21.UNKNOWN_ERROR)
                                || s.contains("initSnapshotOrder");
                    }),
                    "非法 SNAPSHOT_ORDER_LIST 格式应在 MonitoringLogs 中记录 21008/21001/initSnapshotOrder 失败日志");
        } finally {
            harness.stopIfRunning(badTaskId);
        }

        // 同时直接校验 SnapshotOrderService#addController 精确抛出 21008
        TapCodeException directEx = assertThrows(TapCodeException.class,
                () -> SnapshotOrderService.getInstance().addController(badOrderTask));
        assertEquals(SnapshotOrderControllerExCode_21.SNAPSHOT_ORDER_LIST_FORMAT_ERROR, directEx.getCode());

        // 2. 合法主从合并运行后触发局部重建缓存 reFullRun：HazelcastTaskService#checkMergeTaskReBuildCache 清除 SNAPSHOT_ORDER_LIST_KEY
        TaskDto okMergeTask = TaskDtoBuilder.buildMergeTask(
                harness.newObjectIdHex(), "it-eng036-06-refull",
                pair.sourceSpec().id, mainColl,
                pair.sourceSpec().id, subColl,
                pair.targetSpec().id, tgtColl,
                "_id", "order_id", "item_detail", false);
        // MongodbMergeOperate#filter 要求主表 MergeTableProperties 同样显式声明 joinKeys
        MergeTableNode okMergeNode = (MergeTableNode) TaskDtoBuilder.findNode(okMergeTask, "merge-processor-node");
        okMergeNode.getMergeProperties().get(0).setJoinKeys(List.of(Map.of("source", "_id", "target", "_id")));
        TaskFixture.prepareCustom(
                harness.runtime(), okMergeTask,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(
                        "merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainColl, mergeMainFields())),
                        "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subColl, mergeSubFields()))
                ));
        String okTaskId = harness.runtime().submitTask(okMergeTask);
        try {
            harness.runtime().awaitTaskStatus(okTaskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(okTaskId, "CDC", 120);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), tgtColl, 1L, Duration.ofSeconds(45));
            Map<String, Object> storedTask = harness.tm().findById(EngineRuntime.TASK_COLLECTION, okTaskId);
            assertNotNull(storedTask);
            @SuppressWarnings("unchecked")
            Map<String, Object> persistedAttrs = (Map<String, Object>) storedTask.get("attrs");
            assertNotNull(persistedAttrs);
            assertNotNull(persistedAttrs.get(SnapshotOrderService.SNAPSHOT_ORDER_LIST_KEY),
                    "合法运行后 attrs.SNAPSHOT_ORDER_LIST 应已持久化");

            // 模拟局部重建缓存：子表 MergeTableProperties.cacheRebuildStatus = PENDING，调用生产 checkMergeTaskReBuildCache
            okMergeTask.setAttrs(new LinkedHashMap<>(persistedAttrs));
            MergeTableNode mergeNode = (MergeTableNode) TaskDtoBuilder.findNode(okMergeTask, "merge-processor-node");
            MergeTableProperties subProp = mergeNode.getMergeProperties().get(0).getChildren().get(0);
            subProp.setCacheRebuildStatus(CacheRebuildStatus.PENDING);

            HazelcastTaskService taskService = harness.runtime().getBean(HazelcastTaskService.class);
            Method checkRebuild = HazelcastTaskService.class.getDeclaredMethod("checkMergeTaskReBuildCache", TaskDto.class);
            checkRebuild.setAccessible(true);
            checkRebuild.invoke(taskService, okMergeTask);

            assertTrue(okMergeTask.isReFullRun(), "触发局部缓存重建后 taskDto.reFullRun 应为 true");
            assertFalse(okMergeTask.getAttrs().containsKey(SnapshotOrderService.SNAPSHOT_ORDER_LIST_KEY),
                    "局部 reFullRun 必须移除 attrs.SNAPSHOT_ORDER_LIST_KEY");
            TableNode subNode = (TableNode) TaskDtoBuilder.findNode(okMergeTask, "merge-sub-src");
            assertTrue(subNode.isReFullRun(), "受影响子源表节点应标记 reFullRun=true");

            SnapshotOrderController rebuilt = SnapshotOrderService.getInstance().addController(okMergeTask);
            assertEquals(2, rebuilt.getSnapshotOrderList().size(), "清除后应按最新依赖重新初始化 2 层顺序控制器");
        } finally {
            harness.stopCleanly(okTaskId);
        }
    }

    @Test
    @DisplayName("ENG-03.6-07 同层部分完成不提前唤醒、异常阻断下层（21002）及无合并节点异步回退")
    void eng03_6_07_sameLayerPartialFinishErrorBlocksNextAndNoMergeAsyncFallback() {
        // 1. 双节点同层对照：节点 A 提前 finish() 但节点 B 抛 RUNNER_ERROR(21002)，下层节点 C 保持 WAIT_RUN 不被提前唤醒
        TaskDto orderTask = new TaskDto();
        orderTask.setId(new ObjectId());
        orderTask.setName("it-eng036-07-layer-guard");
        TableNode nodeA = new TableNode();
        nodeA.setId("layer1-a");
        nodeA.setName("layer1-a");
        TableNode nodeB = new TableNode();
        nodeB.setId("layer1-b");
        nodeB.setName("layer1-b");
        TableNode nodeC = new TableNode();
        nodeC.setId("layer2-c");
        nodeC.setName("layer2-c");

        NodeController ctrlA = new NodeController(nodeA);
        ctrlA.running();
        NodeController ctrlB = new NodeController(nodeB);
        ctrlB.running();
        NodeController ctrlC = new NodeController(nodeC);
        List<NodeControlLayer> layers = List.of(
                new NodeControlLayer(List.of(ctrlA, ctrlB)),
                new NodeControlLayer(List.of(ctrlC))
        );
        com.tapdata.tm.commons.task.dto.Dag rawDag = new com.tapdata.tm.commons.task.dto.Dag();
        rawDag.setNodes(Arrays.asList(nodeA, nodeB, nodeC));
        rawDag.setEdges(List.of());
        orderTask.setDag(DAG.build(rawDag));

        SnapshotOrderController controller = SnapshotOrderController.create(orderTask, layers);
        controller.finish(nodeA);
        assertEquals(NodeController.FINISH, ctrlA.getStatus().get());
        assertEquals(NodeController.WAIT_RUN, ctrlC.getStatus().get(), "同层仅节点 A 完成时严禁提前唤醒下层节点 C");

        TapCodeException runnerEx = assertThrows(TapCodeException.class,
                () -> controller.runWithControl(nodeB, () -> {
                    throw new RuntimeException("it-layer1-b-snapshot-failed");
                }));
        assertEquals(SnapshotOrderControllerExCode_21.RUNNER_ERROR, runnerEx.getCode(),
                "节点 B 全量异常应被包装为 RUNNER_ERROR (21002)");
        assertEquals(NodeController.WAIT_RUN, ctrlC.getStatus().get(),
                "节点 B 异常未 finish 时下层节点 C 必须继续保持 WAIT_RUN");

        // 2. 无 MergeTableNode 的真实 MongoDB 普通多表任务：snapshotOrderList 为空、toString 返回异步文案、双表并发全量落库
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("fan07_async");
        String coll1 = pair.table() + "_t1";
        String coll2 = pair.table() + "_t2";
        harness.onClose(() -> {
            pair.sourceMongo().dropCollection(coll1);
            pair.sourceMongo().dropCollection(coll2);
            pair.targetMongo().dropCollection(coll1);
            pair.targetMongo().dropCollection(coll2);
        });
        pair.sourceMongo().collection(coll1).insertOne(new Document("_id", "a1").append("name", "t1_v1"));
        pair.sourceMongo().collection(coll2).insertOne(new Document("_id", "b1").append("name", "t2_v1"));

        TaskDto multiTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng036-07-no-merge-async",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll1, coll2));
        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), multiTask,
                List.of(
                        TaskFixture.TableModelSpec.table(coll1, mongoSimpleFields()),
                        TaskFixture.TableModelSpec.table(coll2, mongoSimpleFields())
                ));
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll1, 1L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll2, 1L, Duration.ofSeconds(45));

            SnapshotOrderController liveCtrl = SnapshotOrderService.getInstance().getController(taskId);
            assertNotNull(liveCtrl);
            assertTrue(liveCtrl.getSnapshotOrderList().isEmpty(), "无 MergeTableNode 时 snapshotOrderList 必须为空");
            assertEquals("Node performs snapshot read asynchronously", liveCtrl.toString(),
                    "无 MergeTableNode 时 toString() 必须返回异步读取文案");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    private static TaskDto buildOneToThreeMongoFanoutTask(
            String taskIdHex, String name,
            String sourceConnId, String sourceTable,
            String targetConnId, String tgtColl1, String tgtColl2, String tgtColl3) {
        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId(taskIdHex));
        taskDto.setName(name);
        taskDto.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        taskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        taskDto.setStatus(TaskDto.STATUS_WAIT_RUN);
        taskDto.setSourceId(sourceConnId);
        taskDto.setTargetId(targetConnId);
        taskDto.setShareCdcEnable(false);
        taskDto.setEnforceShareCdc(false);
        taskDto.setIsAutoInspect(false);
        taskDto.setIsSchedule(false);
        taskDto.setIsStopOnError(true);
        taskDto.setDoubleActive(false);

        TableNode src = new TableNode();
        src.setId(TaskDtoBuilder.SOURCE_NODE_ID);
        src.setName("src-" + sourceTable);
        src.setConnectionId(sourceConnId);
        src.setTableName(sourceTable);

        StandardJsProcessorNode js1 = new StandardJsProcessorNode();
        js1.setId("js-branch-1");
        js1.setName("js-branch-1");
        js1.setScript("function process(record) { record.branch1_flag = 'b1_added'; "
                + "if (record.profile) { record.profile.city = 'bj_mutated'; } "
                + "if (record.tags && record.tags.push) { record.tags.push('mutated'); } "
                + "delete record.drop_me; return record; }");

        StandardJsProcessorNode js2 = new StandardJsProcessorNode();
        js2.setId("js-branch-2");
        js2.setName("js-branch-2");
        js2.setScript("function process(record) { record.branch2_flag = 'b2_added'; return record; }");

        TableNode tgt1 = new TableNode();
        tgt1.setId("tgt-branch-1");
        tgt1.setName("tgt-branch-1");
        tgt1.setConnectionId(targetConnId);
        tgt1.setTableName(tgtColl1);

        TableNode tgt2 = new TableNode();
        tgt2.setId("tgt-branch-2");
        tgt2.setName("tgt-branch-2");
        tgt2.setConnectionId(targetConnId);
        tgt2.setTableName(tgtColl2);

        TableNode tgt3 = new TableNode();
        tgt3.setId("tgt-branch-3");
        tgt3.setName("tgt-branch-3");
        tgt3.setConnectionId(targetConnId);
        tgt3.setTableName(tgtColl3);

        List<Node> nodes = Arrays.asList(src, js1, js2, tgt1, tgt2, tgt3);
        List<Edge> edges = Arrays.asList(
                new Edge(src.getId(), js1.getId()),
                new Edge(js1.getId(), tgt1.getId()),
                new Edge(src.getId(), js2.getId()),
                new Edge(js2.getId(), tgt2.getId()),
                new Edge(src.getId(), tgt3.getId())
        );
        com.tapdata.tm.commons.task.dto.Dag rawDag = new com.tapdata.tm.commons.task.dto.Dag();
        rawDag.setNodes(nodes);
        rawDag.setEdges(edges);
        taskDto.setDag(DAG.build(rawDag));
        return taskDto;
    }

    private static final class BackpressureProbeNode extends HazelcastBaseNode {
        BackpressureProbeNode(ProcessorBaseContext ctx, Outbox outbox) {
            super(ctx);
            ReflectionTestUtils.setField(this, "outbox", outbox);
        }

        boolean callOffer(TapdataEvent event) {
            return offer(event);
        }

        int currentBucketIndex() {
            return bucketIndex;
        }
    }

    private static TaskDto buildOneToTwoTableFanoutTask(
            String taskIdHex, String name,
            String sourceConnId, String table,
            String fastTgtConnId, String slowTgtConnId) {
        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId(taskIdHex));
        taskDto.setName(name);
        taskDto.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        taskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        taskDto.setStatus(TaskDto.STATUS_WAIT_RUN);
        taskDto.setSourceId(sourceConnId);
        taskDto.setTargetId(fastTgtConnId);
        taskDto.setShareCdcEnable(false);
        taskDto.setEnforceShareCdc(false);
        taskDto.setIsAutoInspect(false);
        taskDto.setIsSchedule(false);
        taskDto.setIsStopOnError(true);
        taskDto.setDoubleActive(false);

        TableNode src = new TableNode();
        src.setId(TaskDtoBuilder.SOURCE_NODE_ID);
        src.setName("src-" + table);
        src.setConnectionId(sourceConnId);
        src.setTableName(table);

        TableNode fastTgt = new TableNode();
        fastTgt.setId("tgt-fast-mongo");
        fastTgt.setName("tgt-fast-mongo");
        fastTgt.setConnectionId(fastTgtConnId);
        fastTgt.setTableName(table);

        TableNode slowTgt = new TableNode();
        slowTgt.setId("tgt-slow-fake");
        slowTgt.setName("tgt-slow-fake");
        slowTgt.setConnectionId(slowTgtConnId);
        slowTgt.setTableName(table);

        com.tapdata.tm.commons.task.dto.Dag rawDag = new com.tapdata.tm.commons.task.dto.Dag();
        rawDag.setNodes(Arrays.asList(src, fastTgt, slowTgt));
        rawDag.setEdges(Arrays.asList(
                new Edge(src.getId(), fastTgt.getId()),
                new Edge(src.getId(), slowTgt.getId())
        ));
        taskDto.setDag(DAG.build(rawDag));
        return taskDto;
    }

    private static List<Field> mongoSimpleFields() {
        Field id = TaskFixture.field("_id", "STRING", "{\"type\":10,\"bytes\":16777216}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 2);
        return Arrays.asList(id, name);
    }

    private static List<Field> mongoNestedFields() {
        Field id = TaskFixture.field("_id", "STRING", "{\"type\":10,\"bytes\":16777216}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field profile = TaskFixture.field("profile", "DOCUMENT", "{\"type\":4,\"bytes\":16777216}", false, 2);
        Field tags = TaskFixture.field("tags", "ARRAY", "{\"type\":2,\"bytes\":16777216}", false, 3);
        Field dropMe = TaskFixture.field("drop_me", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 4);
        return Arrays.asList(id, profile, tags, dropMe);
    }

    private static List<Field> mergeMainFields() {
        Field id = TaskFixture.field("_id", "STRING", "{\"type\":10}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field title = TaskFixture.field("title", "STRING", "{\"type\":10}", false, 2);
        return List.of(id, title);
    }

    private static List<Field> mergeSubFields() {
        Field id = TaskFixture.field("_id", "STRING", "{\"type\":10}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field orderId = TaskFixture.field("order_id", "STRING", "{\"type\":10}", false, 2);
        Field sku = TaskFixture.field("sku", "STRING", "{\"type\":10}", false, 3);
        return List.of(id, orderId, sku);
    }
}
