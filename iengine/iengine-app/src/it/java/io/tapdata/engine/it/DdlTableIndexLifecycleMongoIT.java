package io.tapdata.engine.it;

import com.mongodb.client.model.IndexOptions;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.event.ddl.table.TapAlterTableTTLEvent;
import io.tapdata.entity.event.ddl.table.TapClearTableEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.target.AlterTableTTLFunction;
import io.tapdata.pdk.apis.functions.connector.target.ClearTableFunction;
import io.tapdata.pdk.apis.functions.connector.target.CreateIndexFunction;
import io.tapdata.pdk.apis.functions.connector.target.QueryIndexesFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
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
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-06.2 MongoDB TTL 刷新、清表保索引、动态建索引与动态建集合（MongoDB 副本集真库端到端）。
 *
 * <p>覆盖 {@code ENG-06.2-05}～{@code ENG-06.2-08} 共 4 条 MongoDB 原子用例。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-06.2 MongoDB TTL 刷新、ClearTable、动态建索引与动态新建集合（MongoDB 副本集真库）")
class DdlTableIndexLifecycleMongoIT {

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
    @DisplayName("ENG-06.2-05 TapAlterTableTTLEvent 经 refreshTableTTL 刷新 MongoDB TTL 索引时长与缺函数静默跳过")
    void eng06_2_05_refreshTableTtlUpdatesMongoExpireAfterSecondsAndSkipsWhenAbsent() {
        EngineFeatureHarness.FakePdkToMongoPair pair = harness.fakePdkToMongoWithGate("ddl62_ttl");
        String coll = pair.table();
        DirectDbVerifiers.DirectMongoVerifier mongo = pair.targetMongo();

        // 在真实 Mongo 集合建立初始 expireAfterSeconds=60 的 TTL 索引
        mongo.collection(coll).insertOne(new Document("_id", 1).append("createdAt", new Date()));
        mongo.collection(coll).createIndex(
                new Document("createdAt", 1),
                new IndexOptions().name("idx_ttl_created").expireAfter(60L, TimeUnit.SECONDS));
        assertEquals(60L, findMongoIndexExpireAfterSeconds(mongo, coll, "idx_ttl_created"),
                "前置初始 Mongo TTL 索引应为 60s");

        // 1. 正向：挂载对接真实 Mongo collMod 的 AlterTableTTLFunction，验证 refreshTableTTL 通过 PDKMethod.TARGET_ALTER_TABLE 更新 expireAfterSeconds=3600
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto ttlTask = new TaskDto();
        ttlTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        when(ctx.getTaskDto()).thenReturn(ttlTask);
        DatabaseNode nodeDto = new DatabaseNode();
        nodeDto.setId("mongo-ttl-node");
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) nodeDto);

        ConnectorNode connectorNode = mock(ConnectorNode.class);
        TapConnectorContext connectorContext = mock(TapConnectorContext.class);
        when(connectorNode.getConnectorContext()).thenReturn(connectorContext);
        doAnswer(inv -> {
            Runnable r = inv.getArgument(0);
            r.run();
            return null;
        }).when(connectorNode).applyClassLoaderContext(any(Runnable.class));

        List<TapAlterTableTTLEvent> capturedEvents = new ArrayList<>();
        AlterTableTTLFunction realMongoTtlFn = (c, ev) -> {
            capturedEvents.add(ev);
            mongo.database().runCommand(new Document("collMod", ev.getTableId())
                    .append("index", new Document("keyPattern", new Document("createdAt", 1))
                            .append("expireAfterSeconds", ev.getDuration().getSeconds())));
        };
        ConnectorFunctions withTtl = new ConnectorFunctions();
        withTtl.supportAlterTableTTLFunction(realMongoTtlFn);
        when(connectorNode.getConnectorFunctions()).thenReturn(withTtl);

        TargetMongoAccess targetNode = new TargetMongoAccess(ctx, connectorNode, mock(ObsLogger.class));
        TapTable ttlTable = new TapTable(coll);
        ReflectionTestUtils.invokeMethod(targetNode, "refreshTableTTL", withTtl, ttlTable, Duration.ofHours(1));

        assertEquals(1, capturedEvents.size(), "refreshTableTTL 应下发 1 次 TapAlterTableTTLEvent");
        assertEquals(coll, capturedEvents.get(0).getTableId());
        assertEquals(Duration.ofHours(1), capturedEvents.get(0).getDuration());
        assertEquals(3600L, findMongoIndexExpireAfterSeconds(mongo, coll, "idx_ttl_created"),
                "旁路查 Mongo listIndexes 断言 expireAfterSeconds 已更新为 3600s");

        // 2. 负向：目标连接器缺 AlterTableTTLFunction（与现网 mongodb-connector-2.12.0 一致）时静默跳过不抛异常
        ConnectorFunctions withoutTtl = new ConnectorFunctions();
        assertDoesNotThrow(() -> ReflectionTestUtils.invokeMethod(
                targetNode, "refreshTableTTL", withoutTtl, ttlTable, Duration.ofHours(2)));
        assertEquals(3600L, findMongoIndexExpireAfterSeconds(mongo, coll, "idx_ttl_created"),
                "缺 AlterTableTTLFunction 时 Mongo TTL 索引应维持 3600s 不变");
    }

    @Test
    @DisplayName("ENG-06.2-06 MongoDB TapClearTableEvent 源端跳过模型修改、目标清表保留索引与缺 ClearTableFunction 红线 #2 对照")
    void eng06_2_06_mongoClearTableSkipsSourceSchemaChangePreservesIndexesAndChecksMissingFunctionRedLine() {
        EngineFeatureHarness.FakePdkToMongoPair pair = harness.fakePdkToMongoWithGate("ddl62_clr");
        String coll = pair.table();
        DirectDbVerifiers.DirectMongoVerifier mongo = pair.targetMongo();

        // 1. 源端核验：HazelcastSourcePdkBaseNode#handleSchemaChange:1769-1770 遇 TapClearTableEvent 直接返回，不触碰模型/DAG
        DataProcessorContext srcCtx = mock(DataProcessorContext.class);
        TaskDto srcClearTask = new TaskDto();
        srcClearTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        when(srcCtx.getTaskDto()).thenReturn(srcClearTask);
        SourceClearAccess srcNode = new SourceClearAccess(srcCtx);
        TapClearTableEvent clearEv = new TapClearTableEvent();
        clearEv.setTableId(coll);
        assertDoesNotThrow(() -> srcNode.callHandleSchemaChange(clearEv),
                "TapClearTableEvent 应在 handleSchemaChange L1769 直接返回不改内存模型");

        // 2. 目标端支持 ClearTableFunction 时：清空真实 Mongo 文档但集合与既有业务索引完好保留
        mongo.collection(coll).insertOne(new Document("_id", 1).append("name", "before_clear").append("code", "C1"));
        mongo.collection(coll).createIndex(new Document("code", 1), new IndexOptions().name("idx_code_keep"));
        assertEquals(1L, mongo.count(coll));

        DataProcessorContext tgtCtx = mock(DataProcessorContext.class);
        TaskDto tgtClearTask = new TaskDto();
        tgtClearTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        when(tgtCtx.getTaskDto()).thenReturn(tgtClearTask);
        DatabaseNode nodeDto = new DatabaseNode();
        nodeDto.setId("mongo-clear-node");
        when(tgtCtx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) nodeDto);
        ConnectorNode connectorNode = mock(ConnectorNode.class);
        when(connectorNode.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(connectorNode).applyClassLoaderContext(any(Runnable.class));

        ClearTableFunction realMongoClearFn = (c, ev) -> mongo.collection(ev.getTableId()).deleteMany(new Document());
        ConnectorFunctions withClear = new ConnectorFunctions();
        withClear.supportClearTable(realMongoClearFn);
        when(connectorNode.getConnectorFunctions()).thenReturn(withClear);

        TargetMongoAccess targetNode = new TargetMongoAccess(tgtCtx, connectorNode, mock(ObsLogger.class));
        assertTrue(targetNode.callExecuteTruncate(clearEv));
        assertEquals(0L, mongo.count(coll), "ClearTableFunction 应清空 Mongo 目标集合全部文档");
        assertTrue(mongo.indexNames(coll).contains("idx_code_keep"),
                "ClearTable 后既有业务索引 idx_code_keep 必须完好保留，实际=" + mongo.indexNames(coll));

        // 3. 端到端红线 #2 对照（现网 mongodb-connector-2.12.0 未注册 ClearTableFunction）：
        //    Fake-PDK 源发 TapClearTableEvent -> 真 Mongo 目标，executeTruncateFunction 静默跳过，必须以目标文档存活拦截假绿，且后续 CDC 正常写入
        pair.source().seedBatchRow(coll, mapOf("id", 10, "name", "seed_doc"));
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng062-06-" + coll,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(coll, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitMongoCount(mongo, coll, 1L, Duration.ofSeconds(60));
            pair.source().emitClearTable(coll).emitInsert(coll, mapOf("id", 11, "name", "after_clear_cdc"));
            EngineFeatureHarness.awaitMongoCount(mongo, coll, 2L, Duration.ofSeconds(60));
            assertNotNull(mongo.findFirstByField(coll, "id", 10),
                    "红线 #2 实证：现网 mongodb-connector 未注册 ClearTableFunction，目标静默跳过清表故旧文档 id=10 仍存在");
            assertNotNull(mongo.findFirstByField(coll, "id", 11), "后续 CDC 文档 id=11 必须准确落库");
            assertTrue(mongo.indexNames(coll).contains("idx_code_keep"), "集合既有索引完好保留");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-06.2-07 MongoDB 动态 TapCreateIndexEvent 落集合与全去重后空列表未短路缺陷（锁定 ENG-DEF-68）")
    void eng06_2_07_mongoDynamicCreateIndexAndEmptyListAfterDedupBug() {
        // 1. 端到端真 Mongo 目标：动态新增复合唯一降序索引成功落集合
        EngineFeatureHarness.FakePdkToMongoPair pair = harness.fakePdkToMongoWithGate("ddl62_idx");
        String coll = pair.table();
        DirectDbVerifiers.DirectMongoVerifier mongo = pair.targetMongo();
        pair.source().seedBatchRow(coll, mapOf("id", 1, "name", "seed"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng062-07-" + coll,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(coll, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitMongoCount(mongo, coll, 1L, Duration.ofSeconds(60));

            String idxName = "idx_biz_uniq_desc";
            TapIndex tapIdx = new TapIndex().name(idxName).unique(true).primary(false)
                    .indexField(new TapIndexField().name("name").fieldAsc(true))
                    .indexField(new TapIndexField().name("id").fieldAsc(false));
            TapCreateIndexEvent idxEv = new TapCreateIndexEvent();
            idxEv.setTableId(coll);
            idxEv.setIndexList(new ArrayList<>(List.of(tapIdx)));
            idxEv.setReferenceTime(System.currentTimeMillis());
            idxEv.setTime(System.currentTimeMillis());

            pair.source().emitEvent(idxEv).emitInsert(coll, mapOf("id", 2, "name", "after_idx"));
            EngineFeatureHarness.awaitMongoCount(mongo, coll, 2L, Duration.ofSeconds(60));

            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> mongo.indexNames(coll).contains(idxName),
                    "目标 Mongo 集合必须真实创建复合唯一降序索引 " + idxName);

            Document idxDoc = findMongoIndexDoc(mongo, coll, idxName);
            assertNotNull(idxDoc);
            assertEquals(Boolean.TRUE, idxDoc.get("unique"), "Mongo 索引 unique 必须为 true");
            Document key = (Document) idxDoc.get("key");
            assertEquals(1, key.get("name"), "首列 name 应为升序 1");
            assertEquals(-1, key.get("id"), "次列 id 应为降序 -1");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            harness.stopCleanly(taskId);
        }

        // 2. 锁定本仓缺陷 ENG-DEF-68：executeCreateIndexFunction:1058-1070 在全部索引命中 queryExistsIndexes 移除为空后
        //    缺少 CollectionUtils.isEmpty 短路保护（对比 syncIndex:574-577），仍以空 indexList 冗余调用 createIndexFunction
        TapTable tapTable = new TapTable(coll);
        TapTableMap<String, TapTable> tapTableMap = TapTableMap.create("mongo-idx-dedup-node");
        tapTableMap.putNew(coll, tapTable, "qn_" + coll);

        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto dedupTask = new TaskDto();
        dedupTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        when(ctx.getTaskDto()).thenReturn(dedupTask);
        DatabaseNode nodeDto = new DatabaseNode();
        nodeDto.setId("mongo-idx-dedup-node");
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) nodeDto);
        when(ctx.getTapTableMap()).thenReturn(tapTableMap);

        TapIndex existingIdx = new TapIndex().name("idx_dup_already").unique(false)
                .indexField(new TapIndexField().name("name").fieldAsc(true));

        AtomicInteger createIndexCalls = new AtomicInteger(0);
        List<Integer> receivedIndexListSizes = new ArrayList<>();
        CreateIndexFunction spyCreateFn = (c, t, ev) -> {
            createIndexCalls.incrementAndGet();
            receivedIndexListSizes.add(ev.getIndexList() == null ? -1 : ev.getIndexList().size());
        };
        QueryIndexesFunction queryFn = (c, t, consumer) -> consumer.accept(List.of(existingIdx));

        ConnectorFunctions funcs = new ConnectorFunctions();
        funcs.supportCreateIndex(spyCreateFn);
        funcs.supportQueryIndexes(queryFn);
        ConnectorNode connectorNode = mock(ConnectorNode.class);
        when(connectorNode.getConnectorFunctions()).thenReturn(funcs);
        when(connectorNode.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(connectorNode).applyClassLoaderContext(any(Runnable.class));

        TargetMongoAccess targetNode = new TargetMongoAccess(ctx, connectorNode, mock(ObsLogger.class));

        // 前置对照组（防假 XFAIL）：有新索引时必须调用 createIndexFunction 且传 1 个索引
        TapIndex freshIdx = new TapIndex().name("idx_fresh").unique(false)
                .indexField(new TapIndexField().name("id").fieldAsc(true));
        TapCreateIndexEvent freshEv = new TapCreateIndexEvent();
        freshEv.setTableId(coll);
        freshEv.setIndexList(new ArrayList<>(List.of(freshIdx)));
        targetNode.callExecuteCreateIndex(freshEv);
        assertEquals(1, createIndexCalls.get(), "对照组：有未存在新索引时应调用 1 次 createIndexFunction");
        assertEquals(List.of(1), receivedIndexListSizes);

        // 缺陷触发：全部索引均已存在，去重后 indexList 为空
        createIndexCalls.set(0);
        receivedIndexListSizes.clear();
        TapCreateIndexEvent allDupEv = new TapCreateIndexEvent();
        allDupEv.setTableId(coll);
        allDupEv.setIndexList(new ArrayList<>(List.of(
                new TapIndex().name("idx_dup_already").unique(false)
                        .indexField(new TapIndexField().name("name").fieldAsc(true)))));
        targetNode.callExecuteCreateIndex(allDupEv);

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#138/ENG-DEF-68",
                "HazelcastTargetPdkDataNode:1058-1070 executeCreateIndexFunction 全去重后未判 CollectionUtils.isEmpty 短路返回（对比 syncIndex:574-577），仍以空 indexList 冗余调用 createIndexFunction",
                "不应以空列表调用 createIndexFunction",
                () -> assertEquals(0, createIndexCalls.get(),
                        "全部索引已存在去重为空后应短路返回，不应以空列表调用 createIndexFunction，实际调用次数="
                                + createIndexCalls.get() + ", sizes=" + receivedIndexListSizes));
    }

    @Test
    @DisplayName("ENG-06.2-08 MongoDB 源端动态新建集合 TapCreateTableEvent 传播、元数据入库与后续 CDC")
    void eng06_2_08_mongoDynamicCreateTablePropagatesCreatesCollectionAndStreamsCdc() {
        EngineFeatureHarness.FakePdkToMongoPair pair = harness.fakePdkToMongoWithGate("ddl62_newcoll");
        String initColl = pair.table();
        String newColl = harness.uniqueTable("ddl62_dyncoll");
        DirectDbVerifiers.DirectMongoVerifier mongo = pair.targetMongo();
        harness.onClose(() -> mongo.dropCollection(newColl));

        pair.source().seedBatchRow(initColl, mapOf("id", 1, "name", "init_doc"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng062-08-" + initColl,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(initColl));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(initColl, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitMongoCount(mongo, initColl, 1L, Duration.ofSeconds(60));

            TapTable newTapTable = new TapTable(newColl);
            TapField idField = new TapField("id", "INT")
                    .tapType(new TapNumber().minValue(BigDecimal.valueOf(Integer.MIN_VALUE))
                            .maxValue(BigDecimal.valueOf(Integer.MAX_VALUE)))
                    .primaryKeyPos(1).nullable(false);
            idField.setPrimaryKey(true);
            TapField titleField = new TapField("title", "STRING").tapType(new TapString().bytes(128L)).nullable(true);
            newTapTable.add(idField);
            newTapTable.add(titleField);

            // 无 SKIP_TARGET_CREATE_TABLE 标记：源端 handleSchemaChange createNewTable + 目标物理建集合 + 紧随新集合 CDC 文档
            pair.source()
                    .emitCreateTable(newTapTable)
                    .emitInsert(newColl, mapOf("id", 101, "title", "hello_new_collection"));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> mongo.collectionExists(newColl),
                    "目标 MongoDB 必须通过 TapCreateTableEvent 创建新集合 " + newColl);
            EngineFeatureHarness.awaitMongoCount(mongo, newColl, 1L, Duration.ofSeconds(45));

            Document doc = mongo.findFirstByField(newColl, "id", 101);
            assertNotNull(doc, "新集合 CDC 文档 id=101 必须精准落库");
            assertEquals("hello_new_collection", doc.getString("title"));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "动态新建集合与后续 CDC 不应产生 errorEvents: " + harness.tm().getErrorEvents(taskId));
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    private static Document findMongoIndexDoc(
            DirectDbVerifiers.DirectMongoVerifier mongo, String coll, String indexName) {
        for (Document d : mongo.collection(coll).listIndexes()) {
            if (indexName.equals(d.getString("name"))) {
                return d;
            }
        }
        return null;
    }

    private static long findMongoIndexExpireAfterSeconds(
            DirectDbVerifiers.DirectMongoVerifier mongo, String coll, String indexName) {
        Document doc = findMongoIndexDoc(mongo, coll, indexName);
        assertNotNull(doc, "Mongo 集合 " + coll + " 缺少 TTL 索引 " + indexName);
        Object val = doc.get("expireAfterSeconds");
        assertNotNull(val, "Mongo 索引 " + indexName + " 缺少 expireAfterSeconds 字段: " + doc);
        return ((Number) val).longValue();
    }

    private static Map<String, Object> mapOf(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(String.valueOf(kv[i]), kv[i + 1]);
        }
        return m;
    }

    private static final class SourceClearAccess extends HazelcastSourcePdkDataNode {
        SourceClearAccess(DataProcessorContext ctx) {
            super(ctx);
        }

        void callHandleSchemaChange(io.tapdata.entity.event.TapEvent ev) {
            handleSchemaChange(ev);
        }
    }

    private static final class TargetMongoAccess extends HazelcastTargetPdkDataNode {
        private final ConnectorNode connectorNode;

        TargetMongoAccess(DataProcessorContext ctx, ConnectorNode connectorNode, ObsLogger obsLogger) {
            super(ctx);
            this.connectorNode = connectorNode;
            this.obsLogger = obsLogger;
        }

        @Override
        public ConnectorNode getConnectorNode() {
            return connectorNode;
        }

        boolean callExecuteTruncate(TapClearTableEvent ev) {
            return executeTruncateFunction(ev);
        }

        boolean callExecuteCreateIndex(TapCreateIndexEvent ev) {
            return executeCreateIndexFunction(ev);
        }
    }
}
