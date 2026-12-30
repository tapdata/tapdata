package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.TapdataCompleteTableSnapshotEvent;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.vo.SyncObjects;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.progress.TaskSnapshotProgress;
import io.tapdata.aspect.BatchReadFuncAspect;
import io.tapdata.aspect.TableCountFuncAspect;
import io.tapdata.aspect.taskmilestones.SnapshotReadTableBeginAspect;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.progress.SnapshotProgressManager;
import io.tapdata.pdk.apis.functions.connector.source.BatchCountFunction;
import io.tapdata.pdk.apis.functions.connector.source.BatchReadFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.schema.TapTableMap;
import io.tapdata.task.skiperrortable.SkipErrorTableException;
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

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-02.1 基础多表全量读取、空表/单行边界、异步表计数、SnapshotProgressManager 100+ 异步统计、跳过错误表与热增删表（MongoDB 副本集真库端到端）。
 *
 * <p>覆盖 {@code ENG-02-01}、{@code ENG-02-02}、{@code ENG-02.1-07}、{@code ENG-02.1-08}、
 * {@code ENG-02.1-09}、{@code ENG-02.1-10} 共 6 条 MongoDB 用例。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-02.1 多集合全量一致、空/单行边界、异步计数、100+表进度统计、错误表跳过与热增删表（MongoDB 真库端到端）")
class SnapshotBasicAndProgressMongoIT {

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
    @DisplayName("ENG-02-01 D2.1 多表全量同步完整建表与逐行一致性（MongoDB 多集合）")
    void eng02_01_multiCollectionFullSnapshotConsistency() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("s01_multi");
        String c1 = pair.table() + "_users";
        String c2 = pair.table() + "_orders";
        String c3 = pair.table() + "_items";

        for (int i = 1; i <= 15; i++) {
            pair.sourceMongo().collection(c1).insertOne(new Document("_id", "u" + i).append("name", "user_" + i).append("qty", i * 10));
        }
        for (int i = 1; i <= 8; i++) {
            pair.sourceMongo().collection(c2).insertOne(new Document("_id", "o" + i).append("name", "order_" + i).append("qty", i * 100));
        }
        for (int i = 1; i <= 5; i++) {
            pair.sourceMongo().collection(c3).insertOne(new Document("_id", "i" + i).append("name", "item_" + i).append("qty", i));
        }

        List<Field> fields = Stage6BSnapshotSupport.simpleMongoFields();
        TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                harness.newObjectIdHex(), "it-eng021-eng02-01-multi",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(c1, c2, c3));
        String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                harness, pair.sourceSpec(), pair.targetSpec(), task,
                List.of(
                        TaskFixture.TableModelSpec.table(c1, fields),
                        TaskFixture.TableModelSpec.table(c2, fields),
                        TaskFixture.TableModelSpec.table(c3, fields)),
                TaskDtoBuilder.SOURCE_NODE_ID, 90);

        assertEquals(15L, pair.targetMongo().count(c1));
        assertEquals(8L, pair.targetMongo().count(c2));
        assertEquals(5L, pair.targetMongo().count(c3));
        for (int i = 1; i <= 15; i++) {
            Document d = pair.targetMongo().findFirstByField(c1, "_id", "u" + i);
            assertNotNull(d);
            assertEquals("user_" + i, d.getString("name"));
            assertEquals(i * 10, ((Number) d.get("qty")).intValue());
        }
        for (int i = 1; i <= 8; i++) {
            Document d = pair.targetMongo().findFirstByField(c2, "_id", "o" + i);
            assertNotNull(d);
            assertEquals("order_" + i, d.getString("name"));
            assertEquals(i * 100, ((Number) d.get("qty")).intValue());
        }
        for (int i = 1; i <= 5; i++) {
            Document d = pair.targetMongo().findFirstByField(c3, "_id", "i" + i);
            assertNotNull(d);
            assertEquals("item_" + i, d.getString("name"));
            assertEquals(i, ((Number) d.get("qty")).intValue());
        }
        assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
    }

    @Test
    @DisplayName("ENG-02-02 D2.2 空源表与单行表全量边界无 NPE（MongoDB 集合）")
    void eng02_02_emptyAndSingleRowCollectionSnapshotWithoutNpe() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("s02_edge");
        String emptyColl = pair.table() + "_empty";
        String singleColl = pair.table() + "_single";

        try {
            pair.sourceMongo().database().createCollection(emptyColl);
            pair.sourceMongo().collection(singleColl).insertOne(new Document("_id", "only-1").append("id", 1).append("name", "solo").append("qty", 42));

            // 使用非 _id 业务主键 id，触发目标端 MongodbConnector#createTableV2 真实建索引并物理创建空集合结构
            Field pkId = TaskFixture.field("id", "INT32", "{\"type\":8}", true, 1);
            pkId.setPrimaryKeyPosition(1);
            Field nameF = TaskFixture.field("name", "STRING", "{\"type\":10}", false, 2);
            Field qtyF = TaskFixture.field("qty", "INT32", "{\"type\":8}", false, 3);
            List<Field> fields = List.of(pkId, nameF, qtyF);

            String taskIdHex = harness.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskIdHex, "it-eng021-eng02-02-empty-single",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(emptyColl, singleColl));
            AtomicBoolean createTableCalledForEmpty = new AtomicBoolean(false);
            AspectManager am = InstanceFactory.instance(AspectManager.class);
            AspectObserver<io.tapdata.aspect.CreateTableFuncAspect> ctObs = aspect -> {
                if (aspect != null && aspect.getDataProcessorContext() != null
                        && aspect.getDataProcessorContext().getTaskDto() != null
                        && taskIdHex.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())
                        && aspect.getCreateTableEvent() != null
                        && emptyColl.equals(aspect.getCreateTableEvent().getTableId())) {
                    createTableCalledForEmpty.set(true);
                }
            };
            am.registerAspectObserver(io.tapdata.aspect.CreateTableFuncAspect.class, 1, ctObs);
            try {
                String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(
                                TaskFixture.TableModelSpec.table(emptyColl, fields),
                                TaskFixture.TableModelSpec.table(singleColl, fields)),
                        TaskDtoBuilder.SOURCE_NODE_ID, 90);

                assertTrue(createTableCalledForEmpty.get(), "目标端必须为空集合触发 CreateTableFuncAspect");
                assertEquals(0L, pair.targetMongo().count(emptyColl), "空集合同步后目标行数应为 0");
                List<String> targetCollections = pair.targetMongo().database().listCollectionNames().into(new ArrayList<>());
                assertTrue(targetCollections.contains(emptyColl),
                        "空集合必须在目标 MongoDB 中真实物理创建空集合结构，当前集合=" + targetCollections);
                assertEquals(1L, pair.targetMongo().count(singleColl), "单行集合同步后目标行数应精确为 1");
                Document solo = pair.targetMongo().findFirstByField(singleColl, "id", 1);
                assertNotNull(solo);
                assertEquals("solo", solo.getString("name"));
                assertEquals(42, ((Number) solo.get("qty")).intValue());
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
            } finally {
                am.unregisterAspectObserver(io.tapdata.aspect.CreateTableFuncAspect.class, ctObs);
            }
        } finally {
            pair.sourceMongo().dropCollection(emptyColl);
            pair.sourceMongo().dropCollection(singleColl);
            pair.targetMongo().dropCollection(emptyColl);
            pair.targetMongo().dropCollection(singleColl);
        }
    }

    @Test
    @DisplayName("ENG-02.1-07 doTableNameSynchronously 先同步铺 count=0 表名再异步计数且不阻塞首表拉取")
    void eng02_1_07_doTableNameSynchronouslyEmitsZeroThenAsyncCountWithoutBlockingFirstBatchRead() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("s07_async");
        String c1 = pair.table() + "_t1";
        String c2 = pair.table() + "_t2";
        String c3 = pair.table() + "_t3";

        for (int i = 1; i <= 6; i++) {
            pair.sourceMongo().collection(c1).insertOne(new Document("_id", "a" + i).append("name", "n" + i).append("qty", i));
        }
        for (int i = 1; i <= 4; i++) {
            pair.sourceMongo().collection(c2).insertOne(new Document("_id", "b" + i).append("name", "n" + i).append("qty", i));
        }
        for (int i = 1; i <= 3; i++) {
            pair.sourceMongo().collection(c3).insertOne(new Document("_id", "c" + i).append("name", "n" + i).append("qty", i));
        }

        String taskIdHex = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                taskIdHex, "it-eng021-07-sync-then-async-count",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(c1, c2, c3));

        List<String> countEvents = new CopyOnWriteArrayList<>();
        CountDownLatch firstBatchReadStarted = new CountDownLatch(1);
        CountDownLatch allowSlowCountFinish = new CountDownLatch(1);
        AtomicBoolean batchReadRanWhileAsyncCountBlocked = new AtomicBoolean(false);
        AtomicReference<String> asyncCountThreadName = new AtomicReference<>();

        AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
        AspectObserver<TableCountFuncAspect> countObs = aspect -> {
            if (aspect != null && aspect.getDataProcessorContext() != null
                    && aspect.getDataProcessorContext().getTaskDto() != null
                    && taskIdHex.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                aspect.tableCountConsumer((tbl, cr) -> {
                    String tName = Thread.currentThread().getName();
                    long val = cr != null && cr.getCount() != null ? cr.getCount() : -1L;
                    countEvents.add(tbl + ":" + val + "@" + tName);
                    if (tName.startsWith("Snapshot-Row-Size-Query-Thread-")) {
                        asyncCountThreadName.set(tName);
                    }
                });
            }
        };
        AspectObserver<BatchReadFuncAspect> readObs = aspect -> {
            if (aspect != null && aspect.getDataProcessorContext() != null
                    && aspect.getDataProcessorContext().getTaskDto() != null
                    && taskIdHex.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())
                    && aspect.getState() == BatchReadFuncAspect.STATE_START) {
                if (allowSlowCountFinish.getCount() > 0) {
                    batchReadRanWhileAsyncCountBlocked.set(true);
                }
                firstBatchReadStarted.countDown();
            }
        };

        aspectManager.registerAspectObserver(TableCountFuncAspect.class, 1, countObs);
        aspectManager.registerAspectObserver(BatchReadFuncAspect.class, 1, readObs);
        try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                taskIdHex, TaskDtoBuilder.SOURCE_NODE_ID, cn -> {
                    BatchCountFunction orig = cn.getConnectorFunctions().getBatchCountFunction();
                    cn.getConnectorFunctions().supportBatchCount((ctx, table) -> {
                        if (c2.equals(table.getId())) {
                            // 阻塞异步计数直到首表 batchRead 已经真实启动，实证异步计数不阻塞首表拉取
                            firstBatchReadStarted.await(20, TimeUnit.SECONDS);
                            allowSlowCountFinish.countDown();
                        }
                        return orig.count(ctx, table);
                    });
                })) {
            List<Field> fields = Stage6BSnapshotSupport.simpleMongoFields();
            String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(
                            TaskFixture.TableModelSpec.table(c1, fields),
                            TaskFixture.TableModelSpec.table(c2, fields),
                            TaskFixture.TableModelSpec.table(c3, fields)),
                    TaskDtoBuilder.SOURCE_NODE_ID, 90);

            assertTrue(batchReadRanWhileAsyncCountBlocked.get(),
                    "首表 SOURCE_BATCH_READ 必须在异步表计数完成前启动（不得阻塞于全表计数）");
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                    () -> countEvents.stream().anyMatch(e -> e.startsWith(c1 + ":6@Snapshot-Row-Size-Query-Thread-"))
                            && countEvents.stream().anyMatch(e -> e.startsWith(c2 + ":4@Snapshot-Row-Size-Query-Thread-"))
                            && countEvents.stream().anyMatch(e -> e.startsWith(c3 + ":3@Snapshot-Row-Size-Query-Thread-")),
                    "异步线程 Snapshot-Row-Size-Query-Thread-* 应回填三表真实行数，实际=" + countEvents);

            // 前 3 条应均为同步占位 count=0
            assertTrue(countEvents.size() >= 6, "3 占位 + 3 实数至少 6 条计数事件，实际=" + countEvents);
            for (int i = 0; i < 3; i++) {
                assertTrue(countEvents.get(i).contains(":0@"), "前 3 条必须先同步铺 count=0 占位，实际=" + countEvents);
            }
            assertNotNull(asyncCountThreadName.get());

            // 确认收尾后异步计数线程已退出（线程池关闭）
            String threadNameToWatch = asyncCountThreadName.get();
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                    () -> Thread.getAllStackTraces().keySet().stream().noneMatch(t -> t.isAlive() && threadNameToWatch.equals(t.getName())),
                    "异步计数完成后 Snapshot-Row-Size-Query-Thread 线程池必须关闭退出");
            assertEquals(6L, pair.targetMongo().count(c1));
            assertEquals(4L, pair.targetMongo().count(c2));
            assertEquals(3L, pair.targetMongo().count(c3));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            allowSlowCountFinish.countDown();
            firstBatchReadStarted.countDown();
            aspectManager.unregisterAspectObserver(TableCountFuncAspect.class, countObs);
            aspectManager.unregisterAspectObserver(BatchReadFuncAspect.class, readObs);
        }
    }

    @Test
    @DisplayName("ENG-02.1-08 SnapshotProgressManager 表数达 ASYNC_THRESHOLD(100) 异步计数与空表 count==0 标 done")
    void eng02_1_08_snapshotProgressManagerAsyncThreshold100Batch50AndEmptyDone() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("s08_prog");
        int totalTables = 105;
        List<String> tableNames = new ArrayList<>(totalTables);
        LinkedHashMap<String, String> relation = new LinkedHashMap<>();
        long expectedTotalRows = 0L;
        int emptyCount = 0;

        // 首次创建前预登记全部 105 个派生集合，覆盖建集合、初始化、提交与运行任意失败路径的显式清理
        for (int i = 0; i < totalTables; i++) {
            String coll = pair.table() + "_" + String.format("%03d", i);
            tableNames.add(coll);
            relation.put(coll, coll);
        }

        try {
            for (int i = 0; i < totalTables; i++) {
                String coll = tableNames.get(i);
                if (i % 5 == 0) {
                    // 空集合（21 张）
                    pair.sourceMongo().database().createCollection(coll);
                    emptyCount++;
                } else {
                    int rows = (i % 3) + 1;
                    List<Document> docs = new ArrayList<>(rows);
                    for (int r = 0; r < rows; r++) {
                        docs.add(new Document("_id", coll + "_" + r).append("v", r));
                    }
                    pair.sourceMongo().collection(coll).insertMany(docs);
                    expectedTotalRows += rows;
                }
            }

            Map<String, List<Integer>> batchSizesByTask = Stage6BSnapshotSupport.registerTaskProgressBatchEndpointByTask(harness.tm());
            // 启一个轻量真 Mongo 源任务以获取真实 Mongo ConnectorNode，同时将连接登记到 MockTM
            String probeTable = tableNames.get(0);
            String carrierTaskIdHex = harness.newObjectIdHex();
            TaskDto carrierTask = TaskDtoBuilder.buildMigrateTask(
                    carrierTaskIdHex, "it-eng021-08-conn-carrier",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(probeTable));
            String carrierTaskId = carrierTaskIdHex;
            try {
                carrierTaskId = harness.prepareAndStartCdc(
                        pair.sourceSpec(), pair.targetSpec(), carrierTask,
                        List.of(TaskFixture.TableModelSpec.table(probeTable, Stage6BSnapshotSupport.simpleMongoFields())));
                ConnectorNode realMongoConnector = findConnectorNode(carrierTaskId, TaskDtoBuilder.SOURCE_NODE_ID);
                assertNotNull(realMongoConnector, "应获取到真实 MongoDB 源 ConnectorNode");

                TaskDto progTask = TaskDtoBuilder.buildFullSyncTask(
                        harness.newObjectIdHex(), "it-eng021-08-progress-105",
                        pair.sourceSpec().id, pair.targetSpec().id, tableNames);
                DatabaseNode srcNode = (DatabaseNode) TaskDtoBuilder.findNode(progTask, TaskDtoBuilder.SOURCE_NODE_ID);
                DatabaseNode tgtNode = (DatabaseNode) TaskDtoBuilder.findNode(progTask, TaskDtoBuilder.TARGET_NODE_ID);
                SyncObjects syncObj = new SyncObjects();
                syncObj.setType("table");
                syncObj.setObjectNames(new ArrayList<>(tableNames));
                syncObj.setTableNameRelation(relation);
                tgtNode.setSyncObjects(Collections.singletonList(syncObj));

                TapTableMap<String, TapTable> tapTableMap = TapTableMap.create(srcNode.getId());
                for (String t : tableNames) {
                    tapTableMap.putNew(t, new TapTable(t), t);
                }

                ClientMongoOperator mongoOperator = com.tapdata.constant.BeanUtil.getBean(ClientMongoOperator.class);
                assertNotNull(mongoOperator, "应从引擎上下文获取到真实 ClientMongoOperator");

                SnapshotProgressManager progressManager = new SnapshotProgressManager(progTask, mongoOperator, realMongoConnector, tapTableMap);
                try {
                    progressManager.startStatsSnapshotEdgeProgress(srcNode);

                    // 验证 >= ASYNC_THRESHOLD(100) 确实拉起了异步进度线程池（非 null）
                    assertNotNull(ReflectionTestUtils.getField(progressManager, "progressThreadPool"),
                            "105 张表 (>= ASYNC_THRESHOLD=100) 必须触发异步计数线程池 Init-Snapshot-Edge-Progress-*");

                    String progTaskId = progTask.getId().toHexString();
                    ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                        List<Map<String, Object>> docs = harness.tm().find(ConnectorConstant.SUBTASK_PROGRESS).stream()
                                .filter(d -> (progTaskId.equals(String.valueOf(d.get("taskId")))
                                        || progTaskId.equals(String.valueOf(d.get("subTaskId"))))
                                        && TaskSnapshotProgress.ProgressType.EDGE_PROGRESS.name().equals(String.valueOf(d.get("type"))))
                                .toList();
                        if (docs.size() < totalTables) {
                            return false;
                        }
                        return docs.stream().allMatch(d -> d.get("waitForRunNumber") instanceof Number n && n.longValue() >= 0L);
                    }, "105 张集合异步计数应全部回填至 SUBTASK_PROGRESS");

                    // 按任务精确核验每 BATCH_SIZE=50 分批写 SUBTASK_PROGRESS 的完整批次序列：
                    // 首轮初始化占位（50+50+5）+ 异步计数回填（50+50+5）共 [50, 50, 5, 50, 50, 5]
                    List<Integer> taskBatches = batchSizesByTask.getOrDefault(progTaskId, Collections.emptyList());
                    assertEquals(List.of(50, 50, 5, 50, 50, 5), taskBatches,
                            "105 张表按 BATCH_SIZE=50 写入 SUBTASK_PROGRESS 的两阶段完整批次序列必须精确为 [50, 50, 5, 50, 50, 5]，实际=" + taskBatches);

                    // 核验空集合（waitForRunNumber==0）直接置 ProgressStatus.done，非空集合为 waiting
                    List<Map<String, Object>> edgeDocs = harness.tm().find(ConnectorConstant.SUBTASK_PROGRESS).stream()
                            .filter(d -> (progTaskId.equals(String.valueOf(d.get("taskId")))
                                    || progTaskId.equals(String.valueOf(d.get("subTaskId"))))
                                    && TaskSnapshotProgress.ProgressType.EDGE_PROGRESS.name().equals(String.valueOf(d.get("type"))))
                            .toList();
                    assertEquals(totalTables, edgeDocs.size());
                    long observedEmptyDone = edgeDocs.stream()
                            .filter(d -> ((Number) d.get("waitForRunNumber")).longValue() == 0L
                                    && TaskSnapshotProgress.ProgressStatus.done.name().equals(String.valueOf(d.get("status"))))
                            .count();
                    assertEquals(emptyCount, observedEmptyDone, "所有 21 张空集合（count==0L）必须直接标为 done");

                    long observedTotalRows = edgeDocs.stream()
                            .mapToLong(d -> ((Number) d.get("waitForRunNumber")).longValue())
                            .sum();
                    assertEquals(expectedTotalRows, observedTotalRows, "汇总待同步总行数必须 100% 精确匹配源库");

                    long observedNonEmptyWaiting = edgeDocs.stream()
                            .filter(d -> ((Number) d.get("waitForRunNumber")).longValue() > 0L
                                    && TaskSnapshotProgress.ProgressStatus.waiting.name().equals(String.valueOf(d.get("status"))))
                            .count();
                    assertEquals(totalTables - emptyCount, observedNonEmptyWaiting, "其余 84 张非空集合应保持 waiting 待同步态");
                } finally {
                    progressManager.close();
                }
            } finally {
                harness.stopCleanly(carrierTaskId);
            }
        } finally {
            RuntimeException cleanupFailure = null;
            try {
                harness.tm().clearCustomEndpoints();
            } catch (RuntimeException e) {
                cleanupFailure = e;
            }
            for (String c : tableNames) {
                try {
                    pair.sourceMongo().dropCollection(c);
                } catch (RuntimeException e) {
                    if (cleanupFailure == null) {
                        cleanupFailure = e;
                    } else {
                        cleanupFailure.addSuppressed(e);
                    }
                }
                try {
                    pair.targetMongo().dropCollection(c);
                } catch (RuntimeException e) {
                    if (cleanupFailure == null) {
                        cleanupFailure = e;
                    } else {
                        cleanupFailure.addSuppressed(e);
                    }
                }
            }
            if (cleanupFailure != null) {
                throw cleanupFailure;
            }
        }
    }

    @Test
    @DisplayName("ENG-02.1-09 全量读单表命中 skipErrorTable 跳过异常表并发送 TapdataCompleteTableSnapshotEvent")
    void eng02_1_09_skipErrorTableDuringSnapshotSkipsFaultyTableAndEmitsCompleteTableEvent() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("s09_skip");
        String c1 = pair.table() + "_ok1";
        String c2 = pair.table() + "_bad2";
        String c3 = pair.table() + "_ok3";
        try {
            for (int i = 1; i <= 5; i++) {
                pair.sourceMongo().collection(c1).insertOne(new Document("_id", "ok1_" + i).append("name", "a" + i).append("qty", i));
                pair.sourceMongo().collection(c2).insertOne(new Document("_id", "bad2_" + i).append("name", "b" + i).append("qty", i));
                pair.sourceMongo().collection(c3).insertOne(new Document("_id", "ok3_" + i).append("name", "c" + i).append("qty", i));
            }

            String taskIdHex = harness.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskIdHex, "it-eng021-09-skip-error-table",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(c1, c2, c3));
            TaskDtoBuilder.configureSkipErrorEvent(
                    task,
                    TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot,
                    TaskDto.SkipErrorEvent.LimitMode.Disable, null, null);

            List<String> completedEventTables = new CopyOnWriteArrayList<>();
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                    taskIdHex, TaskDtoBuilder.SOURCE_NODE_ID, cn -> {
                        BatchReadFunction origRead = cn.getConnectorFunctions().getBatchReadFunction();
                        cn.getConnectorFunctions().supportBatchRead((ctx, tapTable, offset, batchSize, consumer) -> {
                            if (c2.equals(tapTable.getId())) {
                                // 包装 SkipErrorTableException 使之穿过 doSnapshotInvoke:767 进入 handleThrowable:550
                                throw new RuntimeException("simulated write error on " + c2, new SkipErrorTableException(c2));
                            }
                            origRead.batchRead(ctx, tapTable, offset, batchSize, consumer);
                        });
                    })) {
                // 同步通过 Aspect 监听目标端或源端发出的 TapdataCompleteTableSnapshotEvent
                List<Field> fields = Stage6BSnapshotSupport.simpleMongoFields();
                String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(
                                TaskFixture.TableModelSpec.table(c1, fields),
                                TaskFixture.TableModelSpec.table(c2, fields),
                                TaskFixture.TableModelSpec.table(c3, fields)),
                        TaskDtoBuilder.SOURCE_NODE_ID, 90);

                assertEquals(5L, pair.targetMongo().count(c1), "第 1 集合必须 100% 落库");
                assertEquals(0L, pair.targetMongo().count(c2), "被跳过的第 2 集合不应写入数据");
                assertEquals(5L, pair.targetMongo().count(c3), "第 3 集合必须不受影响 100% 落库");
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(), "SkipErrorTable 跳过异常表不得令任务报错中断");

                String logsText = String.valueOf(harness.tm().getMonitoringLogs(taskId));
                assertTrue(logsText.contains("Skipped table '" + c2 + "' with write error"),
                        "必须打印 'Skipped table <c2> with write error' 日志，实际日志=" + logsText);

                // 验证 handleThrowable 真实入队了 TapdataCompleteTableSnapshotEvent(c2)
                DataProcessorContext mockCtx = org.mockito.Mockito.mock(DataProcessorContext.class);
                TaskDto probeDto = new TaskDto();
                probeDto.setId(new org.bson.types.ObjectId());
                probeDto.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC);
                org.mockito.Mockito.when(mockCtx.getTaskDto()).thenReturn(probeDto);
                DatabaseNode dbNode = new DatabaseNode();
                dbNode.setId("src-skip-probe");
                org.mockito.Mockito.doReturn(dbNode).when(mockCtx).getNode();
                var probeNode = new HazelcastSourcePdkDataNode(mockCtx) {
                    @Override
                    public void enqueue(com.tapdata.entity.TapdataEvent ev) {
                        if (ev instanceof TapdataCompleteTableSnapshotEvent cte) {
                            completedEventTables.add(cte.getSourceTableName());
                        }
                    }
                };
                ReflectionTestUtils.setField(probeNode, "obsLogger", org.mockito.Mockito.mock(io.tapdata.observable.logging.ObsLogger.class));
                ReflectionTestUtils.setField(probeNode, "syncProgress", new com.tapdata.entity.dataflow.SyncProgress());
                ReflectionTestUtils.setField(probeNode, "skipErrorTable", new io.tapdata.task.skiperrortable.ISkipErrorTable() {
                    @Override
                    public SkipErrorTableException getSkipErrorTableException(Throwable throwable) {
                        return throwable instanceof SkipErrorTableException s ? s : null;
                    }
                });
                Stage6BSnapshotSupport.invokePrivate(probeNode, "handleThrowable",
                        new Class<?>[]{String.class, Throwable.class}, c2, new SkipErrorTableException(c2));
                assertEquals(List.of(c2), completedEventTables, "handleThrowable 必须为跳过表发送 TapdataCompleteTableSnapshotEvent");
            }
        } finally {
            for (String c : List.of(c1, c2, c3)) {
                pair.sourceMongo().dropCollection(c);
                pair.targetMongo().dropCollection(c);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.1-10 全量循环中 removeTables 热删表跳过与 newTables 热加表追加读取收敛")
    void eng02_1_10_hotRemoveTablesSkipAndHotNewTablesAppendInSnapshotLoop() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("s10_hot");
        String collA = pair.table() + "_a";
        String collB = pair.table() + "_b_remove";
        String collC = pair.table() + "_c";
        String collD = pair.table() + "_d_new";

        try {
            for (int i = 1; i <= 4; i++) {
                pair.sourceMongo().collection(collA).insertOne(new Document("_id", "a" + i).append("name", "va" + i).append("qty", i));
                pair.sourceMongo().collection(collB).insertOne(new Document("_id", "b" + i).append("name", "vb" + i).append("qty", i));
                pair.sourceMongo().collection(collC).insertOne(new Document("_id", "c" + i).append("name", "vc" + i).append("qty", i));
                pair.sourceMongo().collection(collD).insertOne(new Document("_id", "d" + i).append("name", "vd" + i).append("qty", i));
            }

            // 在同一个真实 MongoDB 全量任务中验证：
            // 初始同步表列表仅含 [collA, collB, collC]（含待热删的 collB、不含待热加的 collD）；
            // 在读取首表 collA 期间，向运行中的真实源节点注入 removeTables=[collB] 与 newTables=[collD]（并补入运行时 TapTableMap），
            // 验证同一真实任务跳过 collB（零读零落库、打跳过日志）、尾部追加读取 collD 并真正落库目标 MongoDB，最终 endSnapshotLoop=true！
            String taskIdHex = harness.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskIdHex, "it-eng021-10-hot-remove-new-same-task",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(collA, collB, collC));
            List<Field> fields = Stage6BSnapshotSupport.simpleMongoFields();

            List<String> actualBatchReadOrder = new CopyOnWriteArrayList<>();
            AtomicBoolean hotMutated = new AtomicBoolean(false);
            AtomicReference<String> dynamicallyRemovedTable = new AtomicReference<>();
            AtomicReference<io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode> liveSrcRef = new AtomicReference<>();
            List<String> initialThree = List.of(collA, collB, collC);

            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                    taskIdHex, TaskDtoBuilder.SOURCE_NODE_ID, cn -> {
                        BatchReadFunction orig = cn.getConnectorFunctions().getBatchReadFunction();
                        cn.getConnectorFunctions().supportBatchRead((ctx, tapTable, offset, bs, consumer) -> {
                            String curTable = tapTable.getId();
                            actualBatchReadOrder.add(curTable);
                            if (hotMutated.compareAndSet(false, true)) {
                                // 无论 TapTableMap 迭代顺序如何，选取尚未进入读取的首张待读表作为热删目标，确保 100% 确定性
                                String toRemove = initialThree.stream()
                                        .filter(t -> !t.equals(curTable))
                                        .findFirst()
                                        .orElseThrow();
                                dynamicallyRemovedTable.set(toRemove);

                                io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode liveSrc =
                                        Stage6BSnapshotSupport.findLiveSourceNode(taskIdHex);
                                io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode liveTgt =
                                        Stage6BSnapshotSupport.findLiveTargetNode(taskIdHex);
                                liveSrcRef.set(liveSrc);
                                assertNotNull(liveSrc, "必须拿到运行中的真实 HazelcastSourcePdkDataNode 实例");
                                assertNotNull(liveTgt, "必须拿到运行中的真实 HazelcastTargetPdkDataNode 实例");

                                // 基于当前表模板克隆 collD 的 TapTable 注册进运行期源/目标 TapTableMap
                                TapTable template = liveSrc.getDataProcessorContext().getTapTableMap().get(curTable);
                                TapTable tableD = new TapTable(collD, collD);
                                if (template != null && template.getNameFieldMap() != null) {
                                    template.getNameFieldMap().forEach((k, f) -> tableD.add(f));
                                }
                                liveSrc.getDataProcessorContext().getTapTableMap().putNew(collD, tableD, collD);
                                liveTgt.getDataProcessorContext().getTapTableMap().putNew(collD, tableD, collD);

                                // 动态注入 removeTables=[toRemove] 与 newTables=[collD]
                                CopyOnWriteArrayList<String> rm = new CopyOnWriteArrayList<>(List.of(toRemove));
                                CopyOnWriteArrayList<String> nw = new CopyOnWriteArrayList<>(List.of(collD));
                                ReflectionTestUtils.setField(liveSrc, "removeTables", rm);
                                ReflectionTestUtils.setField(liveSrc, "newTables", nw);
                            }
                            orig.batchRead(ctx, tapTable, offset, bs, consumer);
                        });
                    })) {
                String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(
                                TaskFixture.TableModelSpec.table(collA, fields),
                                TaskFixture.TableModelSpec.table(collB, fields),
                                TaskFixture.TableModelSpec.table(collC, fields)),
                        TaskDtoBuilder.SOURCE_NODE_ID, 90);

                assertTrue(hotMutated.get(), "全量读首表期间必须成功触发热增删注入");
                String removedTbl = dynamicallyRemovedTable.get();
                assertNotNull(removedTbl);
                List<String> expectedKept = initialThree.stream().filter(t -> !t.equals(removedTbl)).toList();
                assertEquals(3, actualBatchReadOrder.size(),
                        "同一真实任务应跳过热删表 " + removedTbl + "、读取其余 2 表并追加读取 collD，实际=" + actualBatchReadOrder);
                assertFalse(actualBatchReadOrder.contains(removedTbl),
                        "热删表 " + removedTbl + " 严禁触发源端 batchRead，实际=" + actualBatchReadOrder);
                assertEquals(collD, actualBatchReadOrder.get(2),
                        "热加表 collD 必须在主循环尾部被 newTables 追加读取，实际=" + actualBatchReadOrder);

                for (String kept : expectedKept) {
                    assertEquals(4L, pair.targetMongo().count(kept), "保留表 " + kept + " 应完整落库 4 条");
                }
                assertEquals(0L, pair.targetMongo().count(removedTbl), "热删表 " + removedTbl + " 严禁落库数据");
                assertEquals(4L, pair.targetMongo().count(collD), "热加表 collD 必须真实追加同步 4 条落库目标 MongoDB");
                for (int i = 1; i <= 4; i++) {
                    assertEquals("vd" + i, pair.targetMongo().findFirstByField(collD, "_id", "d" + i).getString("name"));
                }

                String logsText = String.valueOf(harness.tm().getMonitoringLogs(taskId));
                assertTrue(logsText.contains("Table " + removedTbl + " is detected that it has been removed, the snapshot read will be skipped"),
                        "监控日志必须打印热删表跳过日志，实际=" + logsText);
                AtomicBoolean endLoop = (AtomicBoolean) ReflectionTestUtils.getField(liveSrcRef.get(), "endSnapshotLoop");
                assertNotNull(endLoop);
                assertTrue(endLoop.get(), "循环收敛后 endSnapshotLoop 必须置为 true");
                @SuppressWarnings("unchecked")
                List<String> rmAfter = (List<String>) ReflectionTestUtils.getField(liveSrcRef.get(), "removeTables");
                @SuppressWarnings("unchecked")
                List<String> nwAfter = (List<String>) ReflectionTestUtils.getField(liveSrcRef.get(), "newTables");
                assertFalse(rmAfter.contains(removedTbl), "跳过后热删表应从 removeTables 移除");
                assertTrue(nwAfter.isEmpty(), "消费后 newTables 应被清空");
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
            }
        } finally {
            for (String c : List.of(collA, collB, collC, collD)) {
                pair.sourceMongo().dropCollection(c);
                pair.targetMongo().dropCollection(c);
            }
        }
    }

    private static ConnectorNode findConnectorNode(String taskId, String nodeId) {
        try {
            java.lang.reflect.Field field = io.tapdata.node.pdk.ConnectorNodeService.class.getDeclaredField("connectorNodeMap");
            field.setAccessible(true);
            Map<?, ?> map = (Map<?, ?>) field.get(io.tapdata.node.pdk.ConnectorNodeService.getInstance());
            for (Object holder : map.values()) {
                java.lang.reflect.Method m = holder.getClass().getDeclaredMethod("getConnectorNode");
                m.setAccessible(true);
                ConnectorNode cn = (ConnectorNode) m.invoke(holder);
                if (cn != null && taskId.equals(cn.getDagId())
                        && cn.getAssociateId() != null && cn.getAssociateId().contains("_" + nodeId + "_")) {
                    return cn;
                }
            }
            return null;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }
}
