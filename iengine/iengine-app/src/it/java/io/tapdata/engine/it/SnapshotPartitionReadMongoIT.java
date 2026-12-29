package io.tapdata.engine.it;

import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.vo.ReadPartitionOptions;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.async.master.JobContext;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePartitionReadDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.PDKSourceContext;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.ReadPartitionContext;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.ReadPartitionHandler;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.ReadPartitionKVStorageHandler;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.ReadPartitionUnKVStorageHandler;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.entity.FilterResults;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.target.QueryByAdvanceFilterFunction;
import io.tapdata.pdk.apis.partition.ReadPartition;
import io.tapdata.pdk.apis.partition.TapPartitionFilter;
import io.tapdata.pdk.core.api.ConnectorNode;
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

import java.io.File;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-02.3 MongoDB 分片并行全量读：{@code hasKVStorage=false} 直推通道与 {@code hasKVStorage=true} 三阶段 KV 合并（MongoDB 副本集真库端到端）。
 *
 * <p>覆盖 {@code ENG-02.3-03}、{@code ENG-02.3-04} 共 2 条 MongoDB 用例。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-02.3 MongoDB 分片读 hasKVStorage=false 直推与 hasKVStorage=true 三阶段 KV 合并（MongoDB 真库端到端）")
class SnapshotPartitionReadMongoIT {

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
    @DisplayName("ENG-02.3-03 Mongo hasKVStorage=false 分片读直推通道（batchSize >> 1 且无本地 KV 存储目录）与 deleteFromPartition 空实现边界")
    void eng02_3_03_mongoUnKvStorageDirectPushHalfBatchSizeAndDeleteBoundary() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("part03_unkv");
        String coll = pair.table();
        List<Document> docs = new ArrayList<>();
        for (int i = 1; i <= 40; i++) {
            docs.add(new Document("_id", i).append("name", "unkv_" + i).append("qty", i * 10));
        }
        pair.sourceMongo().collection(coll).insertMany(docs);

        String taskIdHex = harness.newObjectIdHex();
        String srcNodeId = "mongo-unkv-" + Stage6BSnapshotSupport.randomSuffix();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                taskIdHex, "it-eng023-03-mongo-unkv",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        Stage6BSnapshotSupport.configureReadPartition(
                task, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 10, 4, 2, 200, false);

        List<Integer> observedFilterBatchSizes = new CopyOnWriteArrayList<>();
        File kvDir = new File("./partition_storage/" + srcNodeId);
        try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                taskIdHex, srcNodeId, cn -> {
                    QueryByAdvanceFilterFunction orig = cn.getConnectorFunctions().getQueryByAdvanceFilterFunction();
                    cn.getConnectorFunctions().supportQueryByAdvanceFilter((ctx, filter, table, consumer) -> {
                        if (filter != null && filter.getBatchSize() != null) {
                            observedFilterBatchSizes.add(filter.getBatchSize());
                        }
                        orig.query(ctx, filter, table, consumer);
                    });
                })) {
            List<Field> fields = mongoIntIdFields();
            String taskId = harness.prepareAndStartCdc(
                    pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(coll, fields)),
                    srcNodeId);
            try {
                EngineRedLineAssertions.assertNodeRuntimeClass(taskId, srcNodeId, "HazelcastSourcePartitionReadDataNode");
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 40L, Duration.ofSeconds(60));

                assertFalse(observedFilterBatchSizes.isEmpty(), "必须经 QueryByAdvanceFilterFunction 读取分片");
                assertTrue(observedFilterBatchSizes.stream().allMatch(bs -> bs == 100),
                        "hasKVStorage=false 时 ReadPartitionUnKVStorageHandler 必须下发 batchSize >> 1 (200>>1=100)，实际=" + observedFilterBatchSizes);
                assertFalse(kvDir.exists() && kvDir.list() != null && kvDir.list().length > 0,
                        "hasKVStorage=false 时不应在 ./partition_storage/" + srcNodeId + " 创建本地 KV 存储文件");

                // 验证分片结束后的增量同步一致
                pair.sourceMongo().collection(coll).insertOne(new Document("_id", 41).append("name", "cdc_41").append("qty", 410));
                pair.sourceMongo().collection(coll).updateOne(new Document("_id", 1), new Document("$set", new Document("name", "unkv_1_upd")));
                pair.sourceMongo().collection(coll).deleteOne(new Document("_id", 2));

                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                        () -> pair.targetMongo().findFirstByField(coll, "_id", 41) != null
                                && pair.targetMongo().findFirstByField(coll, "_id", 2) == null
                                && "unkv_1_upd".equals(pair.targetMongo().findFirstByField(coll, "_id", 1).getString("name")),
                        "分片结束后的 MongoDB 增量 I/U/D 必须全部收敛一致");
                assertEquals(40L, pair.targetMongo().count(coll));
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
            } finally {
                harness.stopCleanly(taskId);
            }
        }

        // 单独验证 ReadPartitionUnKVStorageHandler#deleteFromPartition:235-237 空实现导致跨分片主键变更不删旧键的真实缺陷
        List<TapEvent> forwardedEvents = new CopyOnWriteArrayList<>();
        HazelcastSourcePartitionReadDataNode mockNode = mock(HazelcastSourcePartitionReadDataNode.class);
        doAnswer(inv -> {
            @SuppressWarnings("unchecked")
            List<TapEvent> evs = (List<TapEvent>) inv.getArgument(0);
            forwardedEvents.addAll(evs);
            return null;
        }).when(mockNode).handleStreamEventsReceived(any(), any());
        DataProcessorContext mockCtx = mock(DataProcessorContext.class);
        DatabaseNode dbNode = new DatabaseNode();
        ReadPartitionOptions unKvOpts = new ReadPartitionOptions();
        unKvOpts.setEnable(true);
        unKvOpts.hasKVStorage(false);
        dbNode.setReadPartitionOptions(unKvOpts);
        doReturn(dbNode).when(mockCtx).getNode();
        when(mockNode.getProcessorBaseContext()).thenReturn(mockCtx);
        PDKSourceContext pdkSrcCtx = PDKSourceContext.create().sourcePdkDataNode(mockNode);

        ReadPartition rp = ReadPartition.create().id("p_unkv_0");
        ReadPartitionHandler handler = ReadPartitionHandler.createReadPartitionHandler(
                pdkSrcCtx, intPkTapTable(coll), rp, mockNode);
        assertInstanceOf(ReadPartitionUnKVStorageHandler.class, handler);

        TapDeleteRecordEvent oldKeyDelete = TapDeleteRecordEvent.create().table(coll).before(Map.of("_id", 10)).referenceTime(System.currentTimeMillis());
        oldKeyDelete.setTime(System.currentTimeMillis());
        handler.deleteFromPartition(oldKeyDelete, Map.of("_id", 10));

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#118/ENG-DEF-TBD-6B-03",
                "ReadPartitionUnKVStorageHandler#deleteFromPartition:235-237 为空实现，跨分片主键变更时静默丢弃旧主键 DELETE",
                "旧主键 DELETE 事件必须转发清理旧键",
                () -> assertEquals(1, forwardedEvents.size(),
                        "旧主键 DELETE 事件必须转发清理旧键，实际转发数=" + forwardedEvents.size()));
    }

    @Test
    @DisplayName("ENG-02.3-04 Mongo hasKVStorage=true 分片期间三阶段 KV 存储合并（含墓碑删除与发送期间补发）")
    void eng02_3_04_mongoKvStorageThreeStageMergeTombstoneAndDuringSendingReplay() throws Exception {
        // 1. 端到端真 MongoDB hasKVStorage=true 分片全量读 + 分片期间并发执行真实 MongoDB INSERT/UPDATE/DELETE
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("part04_kv");
        String coll = pair.table();
        List<Document> initDocs = new ArrayList<>();
        for (int i = 1; i <= 60; i++) {
            initDocs.add(new Document("_id", i).append("name", "init_" + i).append("qty", i));
        }
        pair.sourceMongo().collection(coll).insertMany(initDocs);

        String taskIdHex = harness.newObjectIdHex();
        String srcNodeId = "mongo-kv-" + Stage6BSnapshotSupport.randomSuffix();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                taskIdHex, "it-eng023-04-mongo-kv",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        Stage6BSnapshotSupport.configureReadPartition(
                task, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 15, 4, 2, 100, true);

        CountDownLatch inPartitionRead = new CountDownLatch(1);
        CountDownLatch concurrentDmlDone = new CountDownLatch(1);
        AtomicInteger partitionReads = new AtomicInteger(0);
        try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                taskIdHex, srcNodeId, cn -> {
                    QueryByAdvanceFilterFunction orig = cn.getConnectorFunctions().getQueryByAdvanceFilterFunction();
                    cn.getConnectorFunctions().supportQueryByAdvanceFilter((ctx, filter, table, consumer) -> {
                        if (partitionReads.incrementAndGet() == 1) {
                            inPartitionRead.countDown();
                            concurrentDmlDone.await(15, TimeUnit.SECONDS);
                        }
                        orig.query(ctx, filter, table, consumer);
                    });
                })) {
            List<Field> fields = mongoIntIdFields();
            String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                    harness, pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(coll, fields)),
                    srcNodeId);
            try {
                assertTrue(inPartitionRead.await(45, TimeUnit.SECONDS), "应进入首个分片读取阶段");
                // 在分片读进行期间向真 MongoDB 并发执行 INSERT / UPDATE / DELETE
                pair.sourceMongo().collection(coll).updateOne(new Document("_id", 5), new Document("$set", new Document("name", "upd_during_part")));
                pair.sourceMongo().collection(coll).deleteOne(new Document("_id", 6));
                pair.sourceMongo().collection(coll).insertOne(new Document("_id", 61).append("name", "ins_during_part").append("qty", 61));
                concurrentDmlDone.countDown();

                harness.runtime().awaitSyncStage(taskId, "CDC", 120);
                EngineRedLineAssertions.assertNodeRuntimeClass(taskId, srcNodeId, "HazelcastSourcePartitionReadDataNode");

                // 哨兵增量确认队列全部刷清
                pair.sourceMongo().collection(coll).insertOne(new Document("_id", 62).append("name", "sentinel_62").append("qty", 62));
                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                        () -> pair.targetMongo().findFirstByField(coll, "_id", 62) != null,
                        "哨兵文档 62 应到达目标 MongoDB");

                assertEquals(61L, pair.targetMongo().count(coll), "60 - 1(del 6) + 2(ins 61,62) 应精确为 61 条");
                assertNull(pair.targetMongo().findFirstByField(coll, "_id", 6), "分片期间删除的 _id=6 不得残留");
                assertEquals("upd_during_part", pair.targetMongo().findFirstByField(coll, "_id", 5).getString("name"));
                assertEquals("ins_during_part", pair.targetMongo().findFirstByField(coll, "_id", 61).getString("name"));
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
            } finally {
                concurrentDmlDone.countDown();
                harness.stopCleanly(taskId);
            }
        }

        // 2. 精确三阶段 KV 存储契约核验：
        // Phase A (partitionCDCStorage): _id=1 UPDATE 覆盖, _id=2 DELETE 写 __tapdata_record_deleted__ 墓碑, _id=3 新 INSERT
        // Phase B (handleSendingDataFromPartition): 发送期间到达 _id=4 的 TapRecordEvent 落入 kvStorageDuringSending
        // Phase C (handleFinishedPartition): 全量补发 kvStorageDuringSending 中的 _id=4，且 _id=2 因墓碑绝不误发
        List<TapEvent> snapshotSent = new CopyOnWriteArrayList<>();
        List<TapEvent> duringSendingReplayed = new CopyOnWriteArrayList<>();

        TapTable tapTable = intPkTapTable(coll);
        String probeNodeId = "kv-3stage-" + Stage6BSnapshotSupport.randomSuffix();
        String probeTaskId = new ObjectId().toHexString();
        DatabaseNode dbNode = org.mockito.Mockito.spy(new DatabaseNode());
        dbNode.setId(probeNodeId);
        doReturn(probeTaskId).when(dbNode).getTaskId();
        ReadPartitionOptions kvOpts = new ReadPartitionOptions();
        kvOpts.setEnable(true);
        kvOpts.hasKVStorage(true);
        dbNode.setReadPartitionOptions(kvOpts);

        DataProcessorContext mockCtx = mock(DataProcessorContext.class);
        TaskDto mockTask = new TaskDto();
        mockTask.setId(new ObjectId(probeTaskId));
        mockTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        when(mockCtx.getTaskDto()).thenReturn(mockTask);
        doReturn(dbNode).when(mockCtx).getNode();

        ConnectorFunctions fns = new ConnectorFunctions();
        fns.supportQueryByAdvanceFilter((ctx, filter, tbl, consumer) -> {
            FilterResults fr = new FilterResults();
            fr.add(new LinkedHashMap<>(Map.of("_id", 1, "name", "snap_1")));
            fr.add(new LinkedHashMap<>(Map.of("_id", 2, "name", "snap_2_deleted")));
            consumer.accept(fr);
        });
        ConnectorNode mockConn = mock(ConnectorNode.class);
        when(mockConn.getConnectorFunctions()).thenReturn(fns);
        when(mockConn.getConnectorContext()).thenReturn(mock(io.tapdata.pdk.apis.context.TapConnectorContext.class));
        when(mockConn.getConnectorClassLoader()).thenReturn(getClass().getClassLoader());
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(mockConn).applyClassLoaderContext(any(Runnable.class));

        HazelcastSourcePartitionReadDataNode kvNode = new HazelcastSourcePartitionReadDataNode(mockCtx) {
            @Override
            public boolean isRunning() {
                return true;
            }

            @Override
            public ConnectorNode getConnectorNode() {
                return mockConn;
            }

            @Override
            public io.tapdata.pdk.core.entity.params.PDKMethodInvoker createPdkMethodInvoker() {
                return io.tapdata.pdk.core.entity.params.PDKMethodInvoker.create().retryTimes(0).maxRetryTimeMinute(0L);
            }

            @Override
            public List<TapdataEvent> wrapTapdataEvent(List<TapEvent> events) {
                return events.stream().map(e -> {
                    TapdataEvent te = new TapdataEvent();
                    te.setTapEvent(e);
                    return te;
                }).collect(Collectors.toList());
            }

            @Override
            public void enqueue(TapdataEvent tapdataEvent) {
                if (tapdataEvent.getTapEvent() != null) {
                    snapshotSent.add(tapdataEvent.getTapEvent());
                }
            }

            @Override
            public void handleStreamEventsReceived(List<TapEvent> tapEvents, Object offsetObj) {
                if (tapEvents != null) {
                    duringSendingReplayed.addAll(tapEvents);
                }
            }
        };
        ReflectionTestUtils.setField(kvNode, "obsLogger", mock(ObsLogger.class));
        com.tapdata.entity.dataflow.SyncProgress sp = new com.tapdata.entity.dataflow.SyncProgress();
        sp.setBatchOffsetObj(new java.util.concurrent.ConcurrentHashMap<>());
        ReflectionTestUtils.setField(kvNode, "syncProgress", sp);

        PDKSourceContext pdkCtx = PDKSourceContext.create().sourcePdkDataNode(kvNode);
        ReadPartition rp = ReadPartition.create().id("p_kv_3stage_" + Stage6BSnapshotSupport.randomSuffix())
                .partitionFilter(TapPartitionFilter.create());
        ReadPartitionKVStorageHandler kvHandler = new ReadPartitionKVStorageHandler(pdkCtx, tapTable, rp, kvNode);

        JobContext jc = JobContext.create().context(
                ReadPartitionContext.create().pdkSourceContext(pdkCtx).table(tapTable).readPartition(rp));

        // 阶段 1：开启缓存流数据 + 读取分片进入 partitionSequenceStorage
        kvHandler.handleStartCachingStreamData(jc);
        kvHandler.handleReadPartition(jc);

        // 在发送前向 partitionCDCStorage 注入并发 UPDATE(_id=1)、DELETE(_id=2 墓碑)、INSERT(_id=3)
        // 注意：必须使用与 PartitionFieldParentHandler#getKeyFromData 相同的 LinkedHashMap 作为 KV 序列化 key
        TapUpdateRecordEvent u1 = TapUpdateRecordEvent.create().table(coll)
                .before(new LinkedHashMap<>(Map.of("_id", 1, "name", "snap_1")))
                .after(new LinkedHashMap<>(Map.of("_id", 1, "name", "cdc_merged_1"))).referenceTime(System.currentTimeMillis());
        TapDeleteRecordEvent d2 = TapDeleteRecordEvent.create().table(coll)
                .before(new LinkedHashMap<>(Map.of("_id", 2, "name", "snap_2_deleted"))).referenceTime(System.currentTimeMillis());
        TapInsertRecordEvent i3 = TapInsertRecordEvent.create().table(coll)
                .after(new LinkedHashMap<>(Map.of("_id", 3, "name", "cdc_new_3"))).referenceTime(System.currentTimeMillis());
        kvHandler.handleUpdateRecordEvent(u1, new LinkedHashMap<>(Map.of("_id", 1, "name", "cdc_merged_1")), new LinkedHashMap<>(Map.of("_id", 1)));
        kvHandler.handleDeleteRecordEvent(d2, new LinkedHashMap<>(Map.of("_id", 2)));
        kvHandler.handleInsertRecordEvent(i3, new LinkedHashMap<>(Map.of("_id", 3, "name", "cdc_new_3")), new LinkedHashMap<>(Map.of("_id", 3)));

        // 阶段 2：发送分片数据（合并 partitionSequenceStorage 与 partitionCDCStorage）
        kvHandler.handleSendingDataFromPartition(jc);

        // 发送期间（handleSendingDataFromPartition 已创建 kvStorageDuringSending，handleFinishedPartition 尚未执行）写入新事件 _id=4
        TapInsertRecordEvent during4 = TapInsertRecordEvent.create().table(coll)
                .after(new LinkedHashMap<>(Map.of("_id", 4, "name", "during_sending_4"))).referenceTime(System.currentTimeMillis());
        during4.setTime(System.currentTimeMillis());
        kvHandler.handleInsertRecordEvent(during4, new LinkedHashMap<>(Map.of("_id", 4, "name", "during_sending_4")), new LinkedHashMap<>(Map.of("_id", 4)));

        // 阶段 3：结束分片，补发 kvStorageDuringSending 中的事件并清理存储
        kvHandler.handleFinishedPartition(jc);

        Map<Object, Map<String, Object>> sentById = new LinkedHashMap<>();
        for (TapEvent ev : snapshotSent) {
            if (ev instanceof TapInsertRecordEvent ins) {
                sentById.put(ins.getAfter().get("_id"), ins.getAfter());
            }
        }
        assertEquals("cdc_merged_1", sentById.get(1).get("name"), "_id=1 应被 CDC UPDATE 合并覆盖");
        assertNull(sentById.get(2), "_id=2 命中 __tapdata_record_deleted__ 墓碑严禁误发");
        assertEquals("cdc_new_3", sentById.get(3).get("name"), "仅存在于 CDC 的 _id=3 应随分片补发");

        assertEquals(1, duringSendingReplayed.size(), "handleFinishedPartition 必须全量补发 kvStorageDuringSending 中记录");
        assertEquals(4, ((TapInsertRecordEvent) duringSendingReplayed.get(0)).getAfter().get("_id"));
        assertEquals("during_sending_4", ((TapInsertRecordEvent) duringSendingReplayed.get(0)).getAfter().get("name"));
    }

    private static List<Field> mongoIntIdFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10}", false, 2);
        Field qty = TaskFixture.field("qty", "INT32", "{\"type\":8}", false, 3);
        return List.of(id, name, qty);
    }

    private static TapTable intPkTapTable(String name) {
        TapTable t = new TapTable(name);
        TapField id = new TapField("_id", "INT32")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(Integer.MIN_VALUE)).maxValue(BigDecimal.valueOf(Integer.MAX_VALUE)))
                .primaryKeyPos(1).nullable(false);
        id.setPrimaryKey(true);
        t.add(id);
        t.add(new TapField("name", "STRING").tapType(new TapString().bytes(256L)));
        t.setIndexList(List.of(Stage6BSnapshotSupport.singleFieldPrimaryIndex("_id")));
        return t;
    }
}
