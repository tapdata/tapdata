package io.tapdata.engine.it;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.Connections;
import com.tapdata.entity.SyncStage;
import com.tapdata.entity.TapdataAdjustMemoryEvent;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.TapdataStartingCdcEvent;
import com.tapdata.entity.task.config.TaskConfig;
import com.tapdata.entity.task.config.TaskRetryConfig;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.exactlyonce.ExactlyOnceUtil;
import io.tapdata.flow.engine.V2.exactlyonce.write.CheckExactlyOnceWriteEnableResult;
import io.tapdata.flow.engine.V2.exactlyonce.write.OverflowToRocksDBSet;
import io.tapdata.flow.engine.V2.exception.TapExactlyOnceWriteExCode_22;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.flow.engine.V2.util.TargetTapEventFilter;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.pdk.core.async.AsyncUtils;
import io.tapdata.pdk.core.async.ThreadPoolExecutorEx;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.threadgroup.CpuMemoryCollector;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-07.5 Exactly-Once 压缩往返、缺键报错、MQ_MODE 分表加载、部分批失败与内存降级（MongoDB 真库）")
class ExactlyOnceMongoIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithoutDbForge();
        Stage6DEoSupport.registerEoSyntheticPdk(harness.tm());
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-04-12 exactly-once CDC 重复事件回放去重（零重零漏）")
    void eng04_12_mongoReplayDuplicateCdcEventsDeduplicatedZeroLoss() throws Exception {
        String taskId = harness.newObjectIdHex();
        String tgtNodeId = "eo-mongo-replay-tgt-" + taskId.substring(16);
        String table = harness.uniqueTable("eo_replay");
        String cacheColl = EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE;
        String assoc1 = "eo-r1-" + taskId.substring(16);
        String assoc2 = "eo-r2-" + taskId.substring(16);
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try (MongoTestGate.IsolatedMongoDatabase db = MongoTestGate.openReplicaSetDatabase("eo_replay");
             MongoClient client = MongoClients.create(MongoTestGate.withDatabase(db.uri(), db.databaseName()))) {
            MongoDatabase mongoDb = client.getDatabase(db.databaseName());
            TaskFixture.ConnSpec mongoSpec = registerMongoConn(harness.newObjectIdHex(), db);
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, mongoSpec.id));
            cleanup.register(() -> PDKIntegration.releaseAssociateId(assoc1));
            cleanup.register(() -> PDKIntegration.releaseAssociateId(assoc2));

            RealMongoTargetBundle first = openRealMongoTarget(
                    taskId, assoc1, mongoSpec, tgtNodeId, List.of(table), List.of(mongoBizTable(table, false)), cacheColl, "eo_replay_" + taskId.substring(16));
            cleanup.register(first::close);

            long t0 = System.currentTimeMillis() - 30_000L;
            TapdataEvent ev1 = cdcInsertEvent(table, "eo-r-1", t0, Map.of("_id", 1, "name", "alice"));
            TapdataEvent ev2 = cdcInsertEvent(table, "eo-r-2", t0 + 1000L, Map.of("_id", 2, "name", "bob"));
            invokeSkipAndProcess(first.node, List.of(ev1, ev2));

            assertEquals(2L, mongoDb.getCollection(table).countDocuments());
            assertEquals(1L, mongoDb.getCollection(cacheColl).countDocuments());

            // 重建目标节点与空缓存集合，真实穿过 HazelcastTargetPdkBaseNode#cacheExactlyOnceIds + uncompressV2 + split("\t")
            RealMongoTargetBundle restarted = openRealMongoTarget(
                    taskId, assoc2, mongoSpec, tgtNodeId, List.of(table), List.of(mongoBizTable(table, false)), cacheColl, "eo_replay2_" + taskId.substring(16));
            cleanup.register(restarted::close);

            TapdataEvent dup1 = cdcInsertEvent(table, "eo-r-1", t0, Map.of("_id", 1, "name", "alice_dup"));
            TapdataEvent dup2 = cdcInsertEvent(table, "eo-r-2", t0 + 1000L, Map.of("_id", 2, "name", "bob_dup"));
            TapdataEvent fresh3 = cdcInsertEvent(table, "eo-r-3", t0 + 2000L, Map.of("_id", 3, "name", "carol"));
            invokeSkipAndProcess(restarted.node, List.of(dup1, dup2, fresh3));

            assertTrue(restarted.eoSet.contains("eo-r-1") || mongoDb.getCollection(table).countDocuments() == 3L);
            assertEquals(3L, mongoDb.getCollection(table).countDocuments(), "回放重复事件后目标文档数必须精确为 3");
            assertNotNull(mongoDb.getCollection(table).find(new Document("name", "alice")).first(),
                    "真实 cacheExactlyOnceIds 解压恢复后已提交行 alice 必须保留");
            assertNull(mongoDb.getCollection(table).find(new Document("name", "alice_dup")).first(),
                    "重复回放不得覆盖或重复写入 alice_dup");
            assertNull(mongoDb.getCollection(table).find(new Document("name", "bob_dup")).first(),
                    "重复回放不得覆盖或重复写入 bob_dup");
            assertNotNull(mongoDb.getCollection(table).find(new Document("name", "carol")).first());
            assertEquals(2L, mongoDb.getCollection(cacheColl).countDocuments());
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04-14 exactly-once 部分批失败可定位且恢复仍精确一次")
    void eng04_14_mongoPartialBatchFailureLocatedAndRecoveredExactlyOnce() throws Exception {
        String taskId = harness.newObjectIdHex();
        String tgtNodeId = "eo-mongo-partial-" + taskId.substring(16);
        String table = harness.uniqueTable("eo_partial");
        String cacheColl = EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE;
        String assoc1 = "eo-p1-" + taskId.substring(16);
        String assoc2 = "eo-p2-" + taskId.substring(16);
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try (MongoTestGate.IsolatedMongoDatabase db = MongoTestGate.openReplicaSetDatabase("eo_partial");
             MongoClient client = MongoClients.create(MongoTestGate.withDatabase(db.uri(), db.databaseName()))) {
            MongoDatabase mongoDb = client.getDatabase(db.databaseName());
            MongoCollection<Document> bizColl = mongoDb.getCollection(table);
            bizColl.createIndex(Indexes.ascending("uk"), new IndexOptions().unique(true));
            bizColl.insertOne(new Document("_id", 900).append("uk", "dup-key").append("name", "seed"));

            TaskFixture.ConnSpec mongoSpec = registerMongoConn(harness.newObjectIdHex(), db);
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, mongoSpec.id));
            cleanup.register(() -> PDKIntegration.releaseAssociateId(assoc1));
            cleanup.register(() -> PDKIntegration.releaseAssociateId(assoc2));

            RealMongoTargetBundle first = openRealMongoTarget(
                    taskId, assoc1, mongoSpec, tgtNodeId, List.of(table), List.of(mongoBizTable(table, true)), cacheColl, "eo_partial_" + taskId.substring(16));
            cleanup.register(first::close);

            long t0 = System.currentTimeMillis() - 10_000L;
            TapdataEvent ok1 = cdcInsertEvent(table, "eo-p-1", t0, Map.of("_id", 1, "uk", "k1", "name", "ok1"));
            TapdataEvent badDup = cdcInsertEvent(table, "eo-p-bad", t0 + 100L, Map.of("_id", 2, "uk", "dup-key", "name", "bad"));
            TapdataEvent ok2 = cdcInsertEvent(table, "eo-p-2", t0 + 200L, Map.of("_id", 3, "uk", "k3", "name", "ok2"));

            Throwable writeErr = assertThrows(Throwable.class,
                    () -> invokeSkipAndProcess(first.node, List.of(ok1, badDup, ok2)));
            String errSummary = fullErrorChain(writeErr);
            assertTrue(errSummary.contains("dup-key") || errSummary.contains("E11000"),
                    "真实 mongodb-connector 部分批失败必须携带精确冲突定位信息，实际=" + errSummary);
            assertEquals(1L, bizColl.countDocuments(), "事务回滚后仅保留预置 seed 文档");
            assertEquals(0L, mongoDb.getCollection(cacheColl).countDocuments(), "回滚后缓存集合必须为 0 条");

            // 修复冲突后写入真实 MongoDB 事务
            TapdataEvent fixedDup = cdcInsertEvent(table, "eo-p-bad", t0 + 100L, Map.of("_id", 2, "uk", "k2-fixed", "name", "fixed"));
            invokeSkipAndProcess(first.node, List.of(ok1, fixedDup, ok2));
            assertEquals(4L, bizColl.countDocuments());
            assertEquals(1L, mongoDb.getCollection(cacheColl).countDocuments());

            // 新建节点通过真实 cacheExactlyOnceIds 从真 MongoDB 解压恢复，重放整批仍精确一次
            RealMongoTargetBundle restarted = openRealMongoTarget(
                    taskId, assoc2, mongoSpec, tgtNodeId, List.of(table), List.of(mongoBizTable(table, true)), cacheColl, "eo_partial2_" + taskId.substring(16));
            cleanup.register(restarted::close);
            invokeSkipAndProcess(restarted.node, List.of(ok1, fixedDup, ok2));
            assertEquals(4L, bizColl.countDocuments());
            assertEquals(1L, mongoDb.getCollection(cacheColl).countDocuments());
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.5-03 processExactlyOnceWriteCache 按表分组 \\t 拼接与 compressV2/uncompressV2 往返一致")
    void eng07_5_03_processExactlyOnceWriteCacheGroupCompressAndRoundTrip() throws Exception {
        String taskId = harness.newObjectIdHex();
        String tgtNodeId = "eo-mongo-grp-" + taskId.substring(16);
        String t1 = harness.uniqueTable("eo_grp_a");
        String t2 = harness.uniqueTable("eo_grp_b");
        String cacheColl = EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE;
        String assoc1 = "eo-g1-" + taskId.substring(16);
        String assoc2 = "eo-g2-" + taskId.substring(16);
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try (MongoTestGate.IsolatedMongoDatabase db = MongoTestGate.openReplicaSetDatabase("eo_grp");
             MongoClient client = MongoClients.create(MongoTestGate.withDatabase(db.uri(), db.databaseName()))) {
            MongoDatabase mongoDb = client.getDatabase(db.databaseName());
            TaskFixture.ConnSpec mongoSpec = registerMongoConn(harness.newObjectIdHex(), db);
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, mongoSpec.id));
            cleanup.register(() -> PDKIntegration.releaseAssociateId(assoc1));
            cleanup.register(() -> PDKIntegration.releaseAssociateId(assoc2));

            List<TapTable> bizTables = List.of(mongoBizTable(t1, false), mongoBizTable(t2, false));
            RealMongoTargetBundle first = openRealMongoTarget(
                    taskId, assoc1, mongoSpec, tgtNodeId, List.of(t1, t2), bizTables, cacheColl, "eo_grp_" + taskId.substring(16));
            cleanup.register(first::close);

            long base = System.currentTimeMillis() - 20_000L;
            List<TapdataEvent> batch = List.of(
                    cdcInsertEvent(t1, "id-a-1", base + 100L, Map.of("_id", 1, "name", "a1")),
                    cdcInsertEvent(t2, "id-b-1", base + 200L, Map.of("_id", 1, "name", "b1")),
                    cdcInsertEvent(t1, "id-a-2", base + 900L, Map.of("_id", 2, "name", "a2")),
                    cdcInsertEvent(t1, "id-a-3", base + 500L, Map.of("_id", 3, "name", "a3")),
                    cdcInsertEvent(t2, "id-b-2", base + 800L, Map.of("_id", 2, "name", "b2"))
            );
            invokeSkipAndProcess(first.node, batch);

            assertEquals(3L, mongoDb.getCollection(t1).countDocuments());
            assertEquals(2L, mongoDb.getCollection(t2).countDocuments());
            assertEquals(2L, mongoDb.getCollection(cacheColl).countDocuments(), "同批两张表必须按表合并为 2 条 cache 文档");

            Document docT1 = mongoDb.getCollection(cacheColl).find(new Document(ExactlyOnceUtil.TABLE_NAME_COL_NAME, t1)).first();
            Document docT2 = mongoDb.getCollection(cacheColl).find(new Document(ExactlyOnceUtil.TABLE_NAME_COL_NAME, t2)).first();
            assertNotNull(docT1);
            assertNotNull(docT2);
            assertEquals(base + 900L, docT1.getLong(ExactlyOnceUtil.TIMESTAMP_COL_NAME), "TIMESTAMP 必须取组内最大值");
            assertEquals(base + 800L, docT2.getLong(ExactlyOnceUtil.TIMESTAMP_COL_NAME), "TIMESTAMP 必须取组内最大值");

            assertEquals(List.of("id-a-1", "id-a-2", "id-a-3"),
                    Stage6DEoSupport.uncompressIds(docT1.getString(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME)));
            assertEquals(List.of("id-b-1", "id-b-2"),
                    Stage6DEoSupport.uncompressIds(docT2.getString(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME)));

            // 新建节点走真实 cacheExactlyOnceIds（queryByAdvanceFilter + uncompressV2 + split("\t")）恢复并验证 100% 去重
            RealMongoTargetBundle restarted = openRealMongoTarget(
                    taskId, assoc2, mongoSpec, tgtNodeId, List.of(t1, t2), bizTables, cacheColl, "eo_grp2_" + taskId.substring(16));
            cleanup.register(restarted::close);
            invokeSkipAndProcess(restarted.node, batch);

            assertEquals(3L, mongoDb.getCollection(t1).countDocuments());
            assertEquals(2L, mongoDb.getCollection(t2).countDocuments());
            assertEquals(2L, mongoDb.getCollection(cacheColl).countDocuments());
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.5-04 exactly-once 事件缺少 exactlyOnceId 或时间戳时精准报错 22008 / 22006")
    void eng07_5_04_missingExactlyOnceIdOrTimestampThrows22008And22006() throws Exception {
        String taskId = harness.newObjectIdHex();
        String tgtNodeId = "eo-mongo-miss-" + taskId.substring(16);
        String table = harness.uniqueTable("eo_miss");
        String cacheColl = EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE;
        String assoc = "eo-m4-" + taskId.substring(16);
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try (MongoTestGate.IsolatedMongoDatabase db = MongoTestGate.openReplicaSetDatabase("eo_miss");
             MongoClient client = MongoClients.create(MongoTestGate.withDatabase(db.uri(), db.databaseName()))) {
            MongoDatabase mongoDb = client.getDatabase(db.databaseName());
            TaskFixture.ConnSpec mongoSpec = registerMongoConn(harness.newObjectIdHex(), db);
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, mongoSpec.id));
            cleanup.register(() -> PDKIntegration.releaseAssociateId(assoc));

            RealMongoTargetBundle bundle = openRealMongoTarget(
                    taskId, assoc, mongoSpec, tgtNodeId, List.of(table), List.of(mongoBizTable(table, false)), cacheColl, "eo_miss_" + taskId.substring(16));
            cleanup.register(bundle::close);

            for (String blankId : Arrays.asList(null, "", "   ")) {
                TapdataEvent blankEv = cdcInsertEvent(table, blankId, System.currentTimeMillis(), Map.of("_id", 1, "name", "x"));
                TapCodeException ex = assertThrows(TapCodeException.class,
                        () -> ReflectionTestUtils.invokeMethod(bundle.node, "handleExactlyOnceWriteCacheIfNeed", blankEv, new ArrayList<TapRecordEvent>()));
                assertEquals(TapExactlyOnceWriteExCode_22.EXACTLY_ONCE_ID_IS_BLANK, ex.getCode());
                assertEquals("22008", ex.getCode());
            }

            TapInsertRecordEvent noTsRecord = TapInsertRecordEvent.create().table(table).after(new LinkedHashMap<>(Map.of("_id", 2, "name", "y")));
            noTsRecord.setExactlyOnceId("eo-no-ts");
            noTsRecord.setReferenceTime(null);
            TapdataEvent noTsEv = new TapdataEvent();
            noTsEv.setSyncStage(SyncStage.CDC);
            noTsEv.setTapEvent(noTsRecord);
            TapCodeException tsEx = assertThrows(TapCodeException.class,
                    () -> ReflectionTestUtils.invokeMethod(bundle.node, "handleExactlyOnceWriteCacheIfNeed", noTsEv, new ArrayList<TapRecordEvent>()));
            assertEquals(TapExactlyOnceWriteExCode_22.WRITE_CACHE_FAILED_TIMESTAMP_IS_NULL, tsEx.getCode());
            assertEquals("22006", tsEx.getCode());

            assertEquals(0L, mongoDb.getCollection(cacheColl).countDocuments(), "缺键/缺时间戳绝不得写入残缺缓存文档");
            assertEquals(0L, mongoDb.getCollection(table).countDocuments());
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.5-05 MQ_MODE 分表 _TAP_EXACTLY_ONCE_CACHE_<nodeId>、TTL 刷新与区间 batchRead 加载闭环")
    void eng07_5_05_mqModePerNodeTableTtlRefreshAndBatchReadRangeLoad() throws Exception {
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        String taskId = harness.newObjectIdHex();
        String srcConnId = harness.newObjectIdHex();
        String mqConnId = harness.newObjectIdHex();
        String rawNodeId = "mq-node-" + taskId.substring(16);
        String expectedCacheTable = "_TAP_EXACTLY_ONCE_CACHE_" + rawNodeId.replace("-", "");
        String assocId = "eo-mq-load-" + taskId.substring(16);
        String table = harness.uniqueTable("eo_mq");

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try (MongoTestGate.IsolatedMongoDatabase db = MongoTestGate.openReplicaSetDatabase("eo_mq");
             MongoClient client = MongoClients.create(MongoTestGate.withDatabase(db.uri(), db.databaseName()));
             Stage6DEoSupport.EoEndpoint srcEp = Stage6DEoSupport.EoEndpoint.create("mq_src");
             Stage6DEoSupport.EoEndpoint mqEp = Stage6DEoSupport.EoEndpoint.create("mq_load")) {
            MongoDatabase mongoDb = client.getDatabase(db.databaseName());
            cleanup.register(() -> PDKIntegration.releaseAssociateId(assocId));
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, srcConnId));
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, mqConnId));

            // 让 MQ 连接器回调真实读写目标 MongoDB 分表集合，避免脱离连接器的假挂靠
            mqEp.setWriteConsumer((collName, docMap) -> mongoDb.getCollection(collName).insertOne(new Document(docMap)));
            mqEp.setBatchReadSupplier(collName -> {
                List<Map<String, Object>> out = new ArrayList<>();
                for (Document d : mongoDb.getCollection(collName).find().sort(Indexes.ascending(ExactlyOnceUtil.TIMESTAMP_COL_NAME))) {
                    Map<String, Object> m = new LinkedHashMap<>();
                    d.forEach(m::put);
                    out.add(m);
                }
                return out;
            });

            Stage6DEoSupport.registerEoConnection(harness.tm(), srcConnId, "mq-src",
                    Stage6DEoSupport.EO_PDK_ID, Stage6DEoSupport.EO_PDK_HASH, srcEp.hubKey());
            Stage6DEoSupport.registerEoConnection(harness.tm(), mqConnId, "mq-tgt",
                    Stage6DEoSupport.EO_MQ_PDK_ID, Stage6DEoSupport.EO_MQ_PDK_HASH, mqEp.hubKey());

            TableNode srcNode = Stage6DEoSupport.tableNode("src-mq", srcConnId, table);
            TableNode tgtNode = Stage6DEoSupport.tableNode(rawNodeId, mqConnId, table);
            tgtNode.setIncrementExactlyOnceEnable(true);
            tgtNode.setIncrementExactlyOnceEnableTimeWindowDay(5);
            TaskDto task = Stage6DEoSupport.stampTaskForMetrics(new TaskDto());
            task.setId(new ObjectId(taskId));
            task.setName("it-eo-mq-05");
            task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
            task.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
            task.setDag(DAG.build(new Dag(List.of(new Edge(srcNode.getId(), tgtNode.getId())), List.of(srcNode, tgtNode))));

            ConnectorNode mqConnector = Stage6DEoSupport.buildEoConnector(
                    operator, taskId, assocId, Stage6DEoSupport.EO_MQ_PDK_ID, Stage6DEoSupport.EO_MQ_PDK_HASH,
                    Stage6DEoSupport.EO_MQ_JAR_NAME, mqEp.hubKey(), tgtNode);

            TapTableMap<String, TapTable> tableMap = TapTableMap.create(rawNodeId);
            Connections targetConn = new Connections();
            targetConn.setId(mqConnId);
            DataProcessorContext ctx = DataProcessorContext.newBuilder()
                    .withTaskDto(task)
                    .withNode(tgtNode)
                    .withTargetConn(targetConn)
                    .withTaskConfig(TaskConfig.create()
                            .taskRetryConfig(TaskRetryConfig.create().retryIntervalSecond(1L).maxRetryTimeSecond(0L)))
                    .withTapTableMap(tableMap)
                    .build();
            HazelcastTargetPdkDataNode node = spy(new HazelcastTargetPdkDataNode(ctx));
            ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
            ReflectionTestUtils.setField(node, "clientMongoOperator", operator);
            ReflectionTestUtils.setField(node, "running", new AtomicBoolean(true));
            ReflectionTestUtils.setField(node, "writeStrategy", "updateOrInsert");
            ReflectionTestUtils.setField(node, "everHandleTapTablePrimaryKeysMap", new ConcurrentHashMap<String, Boolean>());
            ReflectionTestUtils.setField(node, "exactlyOncePdkMethodInvokerMap", new ConcurrentHashMap<String, PDKMethodInvoker>());
            doReturn(mqConnector).when(node).getConnectorNode();

            ReflectionTestUtils.invokeMethod(node, "initExactlyOnceWriteIfNeed");
            assertEquals(List.of(expectedCacheTable), mqEp.createdTables());
            assertEquals(1, mqEp.ttlEvents().size());
            assertEquals(expectedCacheTable, mqEp.ttlEvents().get(0).get("tableId"));
            assertEquals(Duration.ofDays(5), mqEp.ttlEvents().get(0).get("duration"));

            // 通过 MQ 连接器自身 writeRecord 写入分表历史数据与未来区间外数据
            long base = System.currentTimeMillis() - 600_000L;
            String compressedInRange = Stage6DEoSupport.compressIds("mq-old-1", "mq-old-2");
            String compressedTooNew = Stage6DEoSupport.compressIds("mq-future-1");
            TapTable cacheTableModel = tableMap.get(expectedCacheTable);
            try {
                mqConnector.getConnectorFunctions().getWriteRecordFunction().writeRecord(
                        mqConnector.getConnectorContext(),
                        List.of(
                                TapInsertRecordEvent.create().table(expectedCacheTable).after(new LinkedHashMap<>(Map.of(
                                        ExactlyOnceUtil.TABLE_NAME_COL_NAME, table,
                                        ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME, compressedInRange,
                                        ExactlyOnceUtil.TIMESTAMP_COL_NAME, base + 1000L))),
                                TapInsertRecordEvent.create().table(expectedCacheTable).after(new LinkedHashMap<>(Map.of(
                                        ExactlyOnceUtil.TABLE_NAME_COL_NAME, table,
                                        ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME, compressedTooNew,
                                        ExactlyOnceUtil.TIMESTAMP_COL_NAME, base + 999_999L)))
                        ),
                        cacheTableModel,
                        r -> { });
            } catch (Throwable t) {
                throw new RuntimeException("MQ writeRecord failed", t);
            }
            assertEquals(2L, mongoDb.getCollection(expectedCacheTable).countDocuments());

            ReflectionTestUtils.setField(node, "earliestTimestamp", base + 50_000L);
            OverflowToRocksDBSet eoSet = (OverflowToRocksDBSet) ReflectionTestUtils.getField(node, "exactlyOnceCache");
            cleanup.register(eoSet::close);

            TapdataEvent dupInRange = cdcInsertEvent(table, "mq-old-1", base + 10_000L, Map.of("_id", 1));
            Boolean skipped = ReflectionTestUtils.invokeMethod(
                    node, "skipExactlyOnceEvent", dupInRange, (TapRecordEvent) dupInRange.getTapEvent(),
                    new AtomicBoolean(false), new ArrayList<TapRecordEvent>());
            assertTrue(Boolean.TRUE.equals(skipped), "区间内历史 ID 必须通过 batchRead 加载并命中去重");
            assertEquals(1, mqEp.batchReadCalls().size());
            assertEquals(expectedCacheTable, mqEp.batchReadCalls().get(0).get("table"));
            assertEquals(base + 10_000L - 5 * 60 * 1000L, mqEp.batchReadCalls().get(0).get("offset"));
            assertTrue(eoSet.contains("mq-old-2"));
            assertFalse(eoSet.contains("mq-future-1"), "超出 toTime 的记录必须在 StopBatchReadException 后被截断不载入");

            // 防重加载断言：第 2 次事件时间戳 >= earliestTimestamp 时不得再次触发 batchRead
            TapdataEvent laterDup = cdcInsertEvent(table, "mq-old-2", base + 60_000L, Map.of("_id", 2));
            ReflectionTestUtils.invokeMethod(
                    node, "skipExactlyOnceEvent", laterDup, (TapRecordEvent) laterDup.getTapEvent(),
                    new AtomicBoolean(false), new ArrayList<TapRecordEvent>());
            assertEquals(1, mqEp.batchReadCalls().size(), "timestamp >= earliestTimestamp 时不得重复调用 batchRead 加载");
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.5-06 exactly-once 叠加 CDC 内存降级（DECREASE/INCREASE）停启并发写零丢零重")
    void eng07_5_06_exactlyOnceWithMemoryAdjustDecreaseIncreaseZeroLossZeroDup() throws Exception {
        String taskId = harness.newObjectIdHex();
        String tgtNodeId = "eo-mongo-mem-" + taskId.substring(16);
        String table = harness.uniqueTable("eo_mem");
        String cacheColl = EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE;
        String assoc1 = "eo-mem1-" + taskId.substring(16);
        String assoc2 = "eo-mem2-" + taskId.substring(16);
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try (MongoTestGate.IsolatedMongoDatabase db = MongoTestGate.openReplicaSetDatabase("eo_mem");
             MongoClient client = MongoClients.create(MongoTestGate.withDatabase(db.uri(), db.databaseName()))) {
            MongoDatabase mongoDb = client.getDatabase(db.databaseName());
            TaskFixture.ConnSpec mongoSpec = registerMongoConn(harness.newObjectIdHex(), db);
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, mongoSpec.id));
            cleanup.register(() -> PDKIntegration.releaseAssociateId(assoc1));
            cleanup.register(() -> PDKIntegration.releaseAssociateId(assoc2));

            RealMongoTargetBundle bundle = openRealMongoTarget(
                    taskId, assoc1, mongoSpec, tgtNodeId, List.of(table), List.of(mongoBizTable(table, false)), cacheColl, "eo_mem_" + taskId.substring(16));
            cleanup.register(bundle::close);

            // 配置真实队列与消费线程，使事件真正流经 tapEventQueue -> tapEventProcessQueue -> cdcPartitionConcurrentProcessor
            HazelcastTargetPdkDataNode node = bundle.node;
            ReflectionTestUtils.setField(node, "cdcConcurrent", true);
            ReflectionTestUtils.setField(node, "cdcConcurrentWriteNum", 2);
            ReflectionTestUtils.setField(node, "originalWriteQueueCapacity", 100);
            ReflectionTestUtils.setField(node, "writeQueueCapacity", 100);
            ReflectionTestUtils.setField(node, "targetBatch", 10);
            ReflectionTestUtils.setField(node, "targetBatchIntervalMs", 50L);
            ReflectionTestUtils.setField(node, "tapEventQueue", new LinkedBlockingQueue<TapdataEvent>(100));
            ReflectionTestUtils.setField(node, "tapEventProcessQueue", new LinkedBlockingQueue<TapdataEvent>(100));
            ReflectionTestUtils.setField(node, "codecsFilterManager", TapCodecsFilterManager.create(node.getConnectorNode().getCodecsFilterManager().getCodecsRegistry()));
            ReflectionTestUtils.setField(node, "targetTapEventFilter", TargetTapEventFilter.create());
            ThreadPoolExecutorEx initPool = AsyncUtils.createThreadPoolExecutor(
                    "it-eo-mem-init-" + taskId.substring(16), 2, Thread.currentThread().getThreadGroup(), "EO-MEM");
            ReflectionTestUtils.setField(node, "queueConsumerThreadPool", initPool);
            cleanup.register(() -> shutdownNodePools(node, tgtNodeId));

            ReflectionTestUtils.invokeMethod(node, "initTargetQueueConsumer");
            ReflectionTestUtils.invokeMethod(node, "handleTapdataAdjustMemoryEvent",
                    new TapdataAdjustMemoryEvent(TapdataAdjustMemoryEvent.INCREASE, 2.0));
            assertNotNull(ReflectionTestUtils.getField(node, "cdcPartitionConcurrentProcessor"), "INCREASE 后应启动 cdcPartitionConcurrentProcessor");

            long base = System.currentTimeMillis() - 15_000L;
            enqueueEvent(node, new TapdataStartingCdcEvent());
            enqueueEvent(node, cdcInsertEvent(table, "eo-m-1", base + 100L, Map.of("_id", 1, "name", "m1")));
            enqueueEvent(node, cdcInsertEvent(table, "eo-m-2", base + 200L, Map.of("_id", 2, "name", "m2")));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                    () -> mongoDb.getCollection(table).countDocuments() == 2L
                            && mongoDb.getCollection(cacheColl).countDocuments() >= 1L,
                    "首批事件经真实队列与并发写处理器落库");

            // 排空队列后注入 DECREASE 停止并发写处理器并缩容写队列
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50),
                    () -> queueEmpty(node), "DECREASE 前待队列排空");
            ReflectionTestUtils.invokeMethod(node, "handleTapdataAdjustMemoryEvent",
                    new TapdataAdjustMemoryEvent(TapdataAdjustMemoryEvent.DECREASE, 2.0));
            assertNull(ReflectionTestUtils.getField(node, "cdcPartitionConcurrentProcessor"),
                    "DECREASE 后必须停止并置空 cdcPartitionConcurrentProcessor");
            int shrunkCap = (int) ReflectionTestUtils.getField(node, "writeQueueCapacity");
            assertTrue(shrunkCap < 100, "DECREASE 后 writeQueueCapacity 必须缩小，实际=" + shrunkCap);

            // 降级串行态经真实队列写入 eo-m-3
            enqueueEvent(node, cdcInsertEvent(table, "eo-m-3", base + 300L, Map.of("_id", 3, "name", "m3")));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                    () -> mongoDb.getCollection(table).countDocuments() == 3L,
                    "DECREASE 串行态写入 eo-m-3 必须落库");

            // 排空队列后注入 INCREASE 恢复并发写处理器与原队列容量
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50),
                    () -> queueEmpty(node), "INCREASE 前待队列排空");
            ReflectionTestUtils.invokeMethod(node, "handleTapdataAdjustMemoryEvent",
                    new TapdataAdjustMemoryEvent(TapdataAdjustMemoryEvent.INCREASE, 2.0));
            assertNotNull(ReflectionTestUtils.getField(node, "cdcPartitionConcurrentProcessor"),
                    "INCREASE 后必须恢复 cdcPartitionConcurrentProcessor");
            assertEquals(100, (int) ReflectionTestUtils.getField(node, "writeQueueCapacity"));

            enqueueEvent(node, cdcInsertEvent(table, "eo-m-4", base + 400L, Map.of("_id", 4, "name", "m4")));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                    () -> mongoDb.getCollection(table).countDocuments() == 4L,
                    "INCREASE 并发态写入 eo-m-4 必须落库");

            // 停启切换后新建节点通过真实 cacheExactlyOnceIds 加载历史缓存并回放重复窗口，断言零丢零重
            RealMongoTargetBundle restarted = openRealMongoTarget(
                    taskId, assoc2, mongoSpec, tgtNodeId, List.of(table), List.of(mongoBizTable(table, false)), cacheColl, "eo_mem2_" + taskId.substring(16));
            cleanup.register(restarted::close);
            invokeSkipAndProcess(restarted.node, List.of(
                    cdcInsertEvent(table, "eo-m-1", base + 100L, Map.of("_id", 1, "name", "m1_dup")),
                    cdcInsertEvent(table, "eo-m-2", base + 200L, Map.of("_id", 2, "name", "m2_dup"))
            ));

            assertEquals(4L, mongoDb.getCollection(table).countDocuments(), "降级/恢复切换及回放重复后必须精确 4 行零丢零重");
            for (String expectedName : List.of("m1", "m2", "m3", "m4")) {
                assertNotNull(mongoDb.getCollection(table).find(new Document("name", expectedName)).first(),
                        "降级/恢复切换后必须保留文档 name=" + expectedName);
            }
            assertNull(mongoDb.getCollection(table).find(new Document("name", "m1_dup")).first(), "重复回放 m1_dup 不得落库");
            assertNull(mongoDb.getCollection(table).find(new Document("name", "m2_dup")).first(), "重复回放 m2_dup 不得落库");
            assertTrue(mongoDb.getCollection(cacheColl).countDocuments() >= 1L);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @SuppressWarnings("unchecked")
    private static void enqueueEvent(HazelcastTargetPdkDataNode node, TapdataEvent event) throws InterruptedException {
        LinkedBlockingQueue<TapdataEvent> q = (LinkedBlockingQueue<TapdataEvent>) ReflectionTestUtils.getField(node, "tapEventQueue");
        q.put(event);
    }

    @SuppressWarnings("unchecked")
    private static boolean queueEmpty(HazelcastTargetPdkDataNode node) {
        LinkedBlockingQueue<TapdataEvent> q1 = (LinkedBlockingQueue<TapdataEvent>) ReflectionTestUtils.getField(node, "tapEventQueue");
        LinkedBlockingQueue<TapdataEvent> q2 = (LinkedBlockingQueue<TapdataEvent>) ReflectionTestUtils.getField(node, "tapEventProcessQueue");
        return q1.isEmpty() && q2.isEmpty();
    }

    private static void shutdownNodePools(HazelcastTargetPdkDataNode node, String tgtNodeId) throws Exception {
        try {
            ReflectionTestUtils.setField(node, "running", new AtomicBoolean(false));
            Object proc = ReflectionTestUtils.getField(node, "cdcPartitionConcurrentProcessor");
            if (proc != null) {
                ReflectionTestUtils.invokeMethod(proc, "stopAndAwaitRunningTasks", 15L, TimeUnit.SECONDS);
                ReflectionTestUtils.setField(node, "cdcPartitionConcurrentProcessor", null);
            }
            Object pool = ReflectionTestUtils.getField(node, "queueConsumerThreadPool");
            if (pool instanceof ExecutorService es) {
                es.shutdownNow();
                es.awaitTermination(15, TimeUnit.SECONDS);
            }
        } finally {
            CpuMemoryCollector.unregisterTask(tgtNodeId);
        }
    }

    private static TaskFixture.ConnSpec registerMongoConn(String connId, MongoTestGate.IsolatedMongoDatabase db) {
        String uri = MongoTestGate.withDatabase(db.uri(), db.databaseName());
        TaskFixture.ConnSpec spec = TaskFixture.ConnSpec.mongodbUri(connId, uri, db.databaseName())
                .name("eo-real-mongo-" + connId.substring(16))
                .capabilityIds(List.of(ConnectionOptions.CAPABILITY_SOURCE_SUPPORT_EXACTLY_ONCE));
        TaskFixture.prepareCustom(harness.runtime(), Stage6DEoSupport.stampTaskForMetrics(
                TaskDtoBuilder.buildMigrateTask(harness.newObjectIdHex(), "it-seed-meta", connId, connId, List.of("seed"))),
                List.of(spec), Collections.emptyMap());
        return spec;
    }

    private static TapTable mongoBizTable(String name, boolean includeUk) {
        TapTable t = new TapTable(name);
        t.add(new TapField("_id", "INT32")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(Integer.MIN_VALUE)).maxValue(BigDecimal.valueOf(Integer.MAX_VALUE)))
                .primaryKeyPos(1));
        t.add(new TapField("name", "STRING").tapType(new TapString(255L, false)));
        if (includeUk) {
            t.add(new TapField("uk", "STRING").tapType(new TapString(255L, false)));
        }
        return t;
    }

    private static final class RealMongoTargetBundle implements AutoCloseable {
        final HazelcastTargetPdkDataNode node;
        final ConnectorNode connectorNode;
        final OverflowToRocksDBSet eoSet;
        final String assocId;

        RealMongoTargetBundle(HazelcastTargetPdkDataNode node, ConnectorNode connectorNode, OverflowToRocksDBSet eoSet, String assocId) {
            this.node = node;
            this.connectorNode = connectorNode;
            this.eoSet = eoSet;
            this.assocId = assocId;
        }

        @Override
        public void close() throws Exception {
            Throwable first = null;
            try {
                eoSet.close();
            } catch (Throwable t) {
                first = t;
            }
            try {
                connectorNode.connectorStop();
            } catch (Throwable t) {
                if (first == null) first = t; else first.addSuppressed(t);
            } finally {
                try {
                    PDKIntegration.releaseAssociateId(assocId);
                } catch (Throwable t) {
                    if (first == null) first = t; else first.addSuppressed(t);
                }
            }
            if (first instanceof Exception ex) throw ex;
            if (first instanceof Error err) throw err;
            if (first != null) throw new RuntimeException(first);
        }
    }

    private static RealMongoTargetBundle openRealMongoTarget(
            String taskId,
            String assocId,
            TaskFixture.ConnSpec mongoSpec,
            String tgtNodeId,
            List<String> tableNames,
            List<TapTable> bizTables,
            String cacheColl,
            String spillName) throws Exception {
        Node<?> tgtNode;
        if (tableNames.size() > 1) {
            DatabaseNode dbNode = Stage6DEoSupport.databaseNode(tgtNodeId, mongoSpec.id, tableNames);
            dbNode.setDatabaseType("mongodb");
            dbNode.setIncrementExactlyOnceEnable(true);
            dbNode.setIncrementExactlyOnceEnableTimeWindowDay(3);
            dbNode.setWriteStrategy(MergeTableProperties.MergeType.appendWrite.name());
            com.tapdata.tm.commons.dag.vo.SyncObjects so = new com.tapdata.tm.commons.dag.vo.SyncObjects();
            so.setType(com.tapdata.entity.dataflow.SyncObjects.TABLE_TYPE);
            so.setObjectNames(new ArrayList<>(tableNames));
            dbNode.setSyncObjects(List.of(so));
            tgtNode = dbNode;
        } else {
            TableNode tblNode = Stage6DEoSupport.tableNode(tgtNodeId, mongoSpec.id, tableNames.get(0));
            tblNode.setDatabaseType("mongodb");
            tblNode.setIncrementExactlyOnceEnable(true);
            tblNode.setIncrementExactlyOnceEnableTimeWindowDay(3);
            tblNode.setWriteStrategy(MergeTableProperties.MergeType.appendWrite.name());
            tgtNode = tblNode;
        }

        TaskDto task = Stage6DEoSupport.stampTaskForMetrics(new TaskDto());
        task.setId(new ObjectId(taskId));
        task.setName("it-eo-mongo-" + taskId.substring(16));
        task.setSyncType(tableNames.size() > 1 ? TaskDto.SYNC_TYPE_MIGRATE : TaskDto.SYNC_TYPE_SYNC);
        task.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);

        TapTableMap<String, TapTable> tableMap = TapTableMap.create(tgtNodeId);
        for (TapTable t : bizTables) {
            tableMap.putNew(t.getId(), t, t.getId());
        }
        ConnectorNode realConnector = Stage6DEoSupport.buildRealMongoConnectorNode(
                harness, taskId, assocId, mongoSpec, tgtNode, tableMap);
        TapTable cacheTable = ExactlyOnceUtil.generateExactlyOnceTable(realConnector);
        tableMap.putNew(cacheColl, cacheTable, cacheColl);

        Connections targetConn = new Connections();
        targetConn.setId(mongoSpec.id);
        targetConn.setDatabase_type("mongodb");
        targetConn.setPdkHash(mongoSpec.pdkHash);
        DataProcessorContext ctx = DataProcessorContext.newBuilder()
                .withTaskDto(task)
                .withNode(tgtNode)
                .withTargetConn(targetConn)
                .withTaskConfig(TaskConfig.create()
                        .taskRetryConfig(TaskRetryConfig.create().retryIntervalSecond(1L).maxRetryTimeSecond(0L)))
                .withTapTableMap(tableMap)
                .build();

        HazelcastTargetPdkDataNode node = spy(new HazelcastTargetPdkDataNode(ctx));
        OverflowToRocksDBSet eoSet = new OverflowToRocksDBSet(1000L, spillName);
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(node, "running", new AtomicBoolean(true));
        ReflectionTestUtils.setField(node, "associateId", assocId);
        ReflectionTestUtils.setField(node, "writePolicyService",
                new io.tapdata.flow.engine.V2.policy.PDkNodeInsertRecordPolicyService(task, tgtNode, assocId));
        ReflectionTestUtils.setField(node, "syncMetricCollector",
                mock(io.tapdata.metric.collector.ISyncMetricCollector.class));
        ReflectionTestUtils.setField(node, "writeStrategy", MergeTableProperties.MergeType.appendWrite.name());
        ReflectionTestUtils.setField(node, "everHandleTapTablePrimaryKeysMap", new ConcurrentHashMap<String, Boolean>());
        ReflectionTestUtils.setField(node, "exactlyOncePdkMethodInvokerMap", new ConcurrentHashMap<String, PDKMethodInvoker>());
        ReflectionTestUtils.setField(node, "exactlyOnceCache", eoSet);
        ReflectionTestUtils.setField(node, "checkExactlyOnceWriteEnableResult",
                CheckExactlyOnceWriteEnableResult.createEnable().mode(CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.SQL_MODE));
        @SuppressWarnings("unchecked")
        List<String> eoTables = (List<String>) ReflectionTestUtils.getField(node, "exactlyOnceWriteTables");
        eoTables.addAll(tableNames);
        doReturn(realConnector).when(node).getConnectorNode();
        doReturn(PDKMethodInvoker.create().retryTimes(1).retryPeriodSeconds(1)).when(node).createPdkMethodInvoker();
        return new RealMongoTargetBundle(node, realConnector, eoSet, assocId);
    }

    private static TapdataEvent cdcInsertEvent(String table, String eoId, long ts, Map<String, Object> after) {
        TapInsertRecordEvent rec = TapInsertRecordEvent.create().table(table).after(new LinkedHashMap<>(after));
        rec.setExactlyOnceId(eoId);
        rec.setReferenceTime(ts);
        TapdataEvent td = new TapdataEvent();
        td.setSyncStage(SyncStage.CDC);
        td.setSourceTime(ts);
        td.setTapEvent(rec);
        return td;
    }

    private static void invokeSkipAndProcess(HazelcastTargetPdkDataNode node, List<TapdataEvent> events) {
        List<TapEvent> toWrite = new ArrayList<>();
        AtomicBoolean hasCache = new AtomicBoolean(false);
        List<TapRecordEvent> cacheList = new ArrayList<>();
        for (TapdataEvent td : events) {
            Boolean skip = ReflectionTestUtils.invokeMethod(
                    node, "skipExactlyOnceEvent", td, (TapRecordEvent) td.getTapEvent(), hasCache, cacheList);
            if (!Boolean.TRUE.equals(skip)) {
                toWrite.add(td.getTapEvent());
            }
        }
        if (!toWrite.isEmpty()) {
            assertTrue(hasCache.get(), "存在待写白名单事件时 hasExactlyOnceWriteCache 必须为 true");
            ReflectionTestUtils.invokeMethod(node, "processExactlyOnceWriteCache", events, toWrite, true);
        }
    }

    private static String fullErrorChain(Throwable t) {
        StringBuilder sb = new StringBuilder();
        Throwable cur = t;
        for (int i = 0; cur != null && i < 12; i++, cur = cur.getCause()) {
            sb.append(cur.getClass().getName()).append(": ").append(cur.getMessage()).append(" | ");
        }
        return sb.toString();
    }
}
