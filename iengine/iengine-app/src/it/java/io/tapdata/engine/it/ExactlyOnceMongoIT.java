package io.tapdata.engine.it;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.constant.StringCompression;
import com.tapdata.entity.SyncStage;
import com.tapdata.entity.TapdataAdjustMemoryEvent;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.exactlyonce.ExactlyOnceUtil;
import io.tapdata.flow.engine.V2.exactlyonce.write.CheckExactlyOnceWriteEnableResult;
import io.tapdata.flow.engine.V2.exactlyonce.write.OverflowToRocksDBSet;
import io.tapdata.flow.engine.V2.exception.TapExactlyOnceWriteExCode_22;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.target.TransactionBeginFunction;
import io.tapdata.pdk.apis.functions.connector.target.TransactionCommitFunction;
import io.tapdata.pdk.apis.functions.connector.target.TransactionRollbackFunction;
import io.tapdata.pdk.apis.functions.connector.target.WriteRecordFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.schema.PdkTableMap;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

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
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try (MongoTestGate.IsolatedMongoDatabase db = MongoTestGate.openReplicaSetDatabase("eo_replay");
             MongoClient client = MongoClients.create(MongoTestGate.withDatabase(db.uri(), db.databaseName()))) {
            MongoDatabase mongoDb = client.getDatabase(db.databaseName());
            String cacheColl = EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE;

            OverflowToRocksDBSet eoSet = new OverflowToRocksDBSet(1000L, "eo_replay_" + taskId.substring(16));
            cleanup.register(eoSet::close);
            HazelcastTargetPdkDataNode node = buildRealMongoEoNode(taskId, tgtNodeId, table, client, mongoDb, cacheColl, true, eoSet);

            long t0 = System.currentTimeMillis() - 30_000L;
            TapdataEvent ev1 = cdcInsertEvent(table, "eo-r-1", t0, Map.of("_id", 1, "name", "alice"));
            TapdataEvent ev2 = cdcInsertEvent(table, "eo-r-2", t0 + 1000L, Map.of("_id", 2, "name", "bob"));
            invokeHandleBatchAndProcess(node, List.of(ev1, ev2), true);

            assertEquals(2L, mongoDb.getCollection(table).countDocuments());
            assertEquals(1L, mongoDb.getCollection(cacheColl).countDocuments());

            // 模拟重启加载缓存后回放相同 exactlyOnceId 窗口 + 1 条新事件
            OverflowToRocksDBSet reloadedSet = new OverflowToRocksDBSet(1000L, "eo_replay2_" + taskId.substring(16));
            cleanup.register(reloadedSet::close);
            HazelcastTargetPdkDataNode restarted = buildRealMongoEoNode(taskId, tgtNodeId, table, client, mongoDb, cacheColl, true, reloadedSet);
            loadCacheFromMongo(mongoDb, cacheColl, tgtNodeId, table, t0 - 300_000L, reloadedSet);

            TapdataEvent dup1 = cdcInsertEvent(table, "eo-r-1", t0, Map.of("_id", 1, "name", "alice_dup"));
            TapdataEvent dup2 = cdcInsertEvent(table, "eo-r-2", t0 + 1000L, Map.of("_id", 2, "name", "bob_dup"));
            TapdataEvent fresh3 = cdcInsertEvent(table, "eo-r-3", t0 + 2000L, Map.of("_id", 3, "name", "carol"));
            invokeHandleBatchAndProcess(restarted, List.of(dup1, dup2, fresh3), true);

            assertEquals(3L, mongoDb.getCollection(table).countDocuments(), "回放重复事件后目标文档数必须精确为 3");
            assertEquals("alice", mongoDb.getCollection(table).find(new Document("_id", 1)).first().getString("name"),
                    "重复回放不得覆盖已提交行");
            assertEquals("carol", mongoDb.getCollection(table).find(new Document("_id", 3)).first().getString("name"));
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
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try (MongoTestGate.IsolatedMongoDatabase db = MongoTestGate.openReplicaSetDatabase("eo_partial");
             MongoClient client = MongoClients.create(MongoTestGate.withDatabase(db.uri(), db.databaseName()))) {
            MongoDatabase mongoDb = client.getDatabase(db.databaseName());
            String cacheColl = EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE;

            MongoCollection<Document> bizColl = mongoDb.getCollection(table);
            bizColl.createIndex(Indexes.ascending("uk"), new IndexOptions().unique(true));
            bizColl.insertOne(new Document("_id", 900).append("uk", "dup-key").append("name", "seed"));

            OverflowToRocksDBSet eoSet = new OverflowToRocksDBSet(1000L, "eo_partial_" + taskId.substring(16));
            cleanup.register(eoSet::close);
            AtomicInteger txRollbacks = new AtomicInteger();
            HazelcastTargetPdkDataNode node = buildRealMongoEoNodeWithFaults(
                    taskId, tgtNodeId, table, client, mongoDb, cacheColl, true, eoSet, new AtomicInteger(), new AtomicInteger(), txRollbacks, false);

            long t0 = System.currentTimeMillis() - 10_000L;
            TapdataEvent ok1 = cdcInsertEvent(table, "eo-p-1", t0, Map.of("_id", 1, "uk", "k1", "name", "ok1"));
            TapdataEvent badDup = cdcInsertEvent(table, "eo-p-bad", t0 + 100L, Map.of("_id", 2, "uk", "dup-key", "name", "bad"));
            TapdataEvent ok2 = cdcInsertEvent(table, "eo-p-2", t0 + 200L, Map.of("_id", 3, "uk", "k3", "name", "ok2"));

            TapCodeException ex = assertThrows(TapCodeException.class,
                    () -> invokeHandleBatchAndProcess(node, List.of(ok1, badDup, ok2), true));
            assertEquals(TapExactlyOnceWriteExCode_22.WRITE_CACHE_FAILED, ex.getCode());
            assertTrue(String.valueOf(ex.getCause()).contains("dup-key") || String.valueOf(ex.getMessage()).contains("dup-key")
                    || String.valueOf(ex.getCause()).contains("E11000"),
                    "部分批失败必须携带精确冲突定位信息，实际=" + ex + " cause=" + ex.getCause());
            assertTrue(txRollbacks.get() >= 1, "部分批失败必须回滚当前事务");
            assertEquals(1L, bizColl.countDocuments(), "回滚后仅保留预置 seed 文档");
            assertEquals(0L, mongoDb.getCollection(cacheColl).countDocuments(), "回滚后缓存集合必须为 0 条");

            // 修复冲突后重放原批并再次重放，确认精确一次
            TapdataEvent fixedDup = cdcInsertEvent(table, "eo-p-bad", t0 + 100L, Map.of("_id", 2, "uk", "k2-fixed", "name", "fixed"));
            invokeHandleBatchAndProcess(node, List.of(ok1, fixedDup, ok2), true);
            assertEquals(4L, bizColl.countDocuments());
            assertEquals(1L, mongoDb.getCollection(cacheColl).countDocuments());

            // 再重放整批，验证零重零漏
            OverflowToRocksDBSet reloaded = new OverflowToRocksDBSet(1000L, "eo_partial2_" + taskId.substring(16));
            cleanup.register(reloaded::close);
            HazelcastTargetPdkDataNode restarted = buildRealMongoEoNode(taskId, tgtNodeId, table, client, mongoDb, cacheColl, true, reloaded);
            loadCacheFromMongo(mongoDb, cacheColl, tgtNodeId, table, t0 - 300_000L, reloaded);
            invokeHandleBatchAndProcess(restarted, List.of(ok1, fixedDup, ok2), true);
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
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try (MongoTestGate.IsolatedMongoDatabase db = MongoTestGate.openReplicaSetDatabase("eo_grp");
             MongoClient client = MongoClients.create(MongoTestGate.withDatabase(db.uri(), db.databaseName()))) {
            MongoDatabase mongoDb = client.getDatabase(db.databaseName());
            String cacheColl = EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE;

            OverflowToRocksDBSet eoSet = new OverflowToRocksDBSet(1000L, "eo_grp_" + taskId.substring(16));
            cleanup.register(eoSet::close);
            HazelcastTargetPdkDataNode node = buildMultiTableMongoEoNode(taskId, tgtNodeId, List.of(t1, t2), client, mongoDb, cacheColl, true, eoSet);

            long base = System.currentTimeMillis() - 20_000L;
            List<TapdataEvent> batch = List.of(
                    cdcInsertEvent(t1, "id-a-1", base + 100L, Map.of("_id", 1, "v", "a1")),
                    cdcInsertEvent(t2, "id-b-1", base + 200L, Map.of("_id", 1, "v", "b1")),
                    cdcInsertEvent(t1, "id-a-2", base + 900L, Map.of("_id", 2, "v", "a2")),
                    cdcInsertEvent(t1, "id-a-3", base + 500L, Map.of("_id", 3, "v", "a3")),
                    cdcInsertEvent(t2, "id-b-2", base + 800L, Map.of("_id", 2, "v", "b2"))
            );
            invokeHandleBatchAndProcess(node, batch, true);

            assertEquals(3L, mongoDb.getCollection(t1).countDocuments());
            assertEquals(2L, mongoDb.getCollection(t2).countDocuments());
            assertEquals(2L, mongoDb.getCollection(cacheColl).countDocuments(), "同批两张表必须按表合并为 2 条 cache 文档");

            Document docT1 = mongoDb.getCollection(cacheColl).find(new Document(ExactlyOnceUtil.TABLE_NAME_COL_NAME, t1)).first();
            Document docT2 = mongoDb.getCollection(cacheColl).find(new Document(ExactlyOnceUtil.TABLE_NAME_COL_NAME, t2)).first();
            assertNotNull(docT1);
            assertNotNull(docT2);
            assertEquals(base + 900L, docT1.getLong(ExactlyOnceUtil.TIMESTAMP_COL_NAME), "TIMESTAMP 必须取组内最大值");
            assertEquals(base + 800L, docT2.getLong(ExactlyOnceUtil.TIMESTAMP_COL_NAME), "TIMESTAMP 必须取组内最大值");

            List<String> idsT1 = Stage6DEoSupport.uncompressIds(docT1.getString(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME));
            List<String> idsT2 = Stage6DEoSupport.uncompressIds(docT2.getString(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME));
            assertEquals(List.of("id-a-1", "id-a-2", "id-a-3"), idsT1);
            assertEquals(List.of("id-b-1", "id-b-2"), idsT2);

            // 验证解压恢复后重复事件 100% 被去重
            OverflowToRocksDBSet reloaded = new OverflowToRocksDBSet(1000L, "eo_grp2_" + taskId.substring(16));
            cleanup.register(reloaded::close);
            HazelcastTargetPdkDataNode restarted = buildMultiTableMongoEoNode(taskId, tgtNodeId, List.of(t1, t2), client, mongoDb, cacheColl, true, reloaded);
            loadCacheFromMongo(mongoDb, cacheColl, tgtNodeId, t1, base - 300_000L, reloaded);
            loadCacheFromMongo(mongoDb, cacheColl, tgtNodeId, t2, base - 300_000L, reloaded);
            invokeHandleBatchAndProcess(restarted, batch, true);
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
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try (MongoTestGate.IsolatedMongoDatabase db = MongoTestGate.openReplicaSetDatabase("eo_miss");
             MongoClient client = MongoClients.create(MongoTestGate.withDatabase(db.uri(), db.databaseName()))) {
            MongoDatabase mongoDb = client.getDatabase(db.databaseName());
            String cacheColl = EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE;

            OverflowToRocksDBSet eoSet = new OverflowToRocksDBSet(100L, "eo_miss_" + taskId.substring(16));
            cleanup.register(eoSet::close);
            HazelcastTargetPdkDataNode node = buildRealMongoEoNode(taskId, tgtNodeId, table, client, mongoDb, cacheColl, true, eoSet);

            // 空白 exactlyOnceId -> 22008
            for (String blankId : Arrays.asList(null, "", "   ")) {
                TapdataEvent blankEv = cdcInsertEvent(table, blankId, System.currentTimeMillis(), Map.of("_id", 1));
                TapCodeException ex = assertThrows(TapCodeException.class,
                        () -> ReflectionTestUtils.invokeMethod(node, "handleExactlyOnceWriteCacheIfNeed", blankEv, new ArrayList<TapRecordEvent>()));
                assertEquals(TapExactlyOnceWriteExCode_22.EXACTLY_ONCE_ID_IS_BLANK, ex.getCode());
                assertEquals("22008", ex.getCode());
            }

            // referenceTime 为 null -> 22006
            TapInsertRecordEvent noTsRecord = TapInsertRecordEvent.create().table(table).after(new LinkedHashMap<>(Map.of("_id", 2)));
            noTsRecord.setExactlyOnceId("eo-no-ts");
            noTsRecord.setReferenceTime(null);
            TapdataEvent noTsEv = new TapdataEvent();
            noTsEv.setSyncStage(SyncStage.CDC);
            noTsEv.setTapEvent(noTsRecord);
            TapCodeException tsEx = assertThrows(TapCodeException.class,
                    () -> ReflectionTestUtils.invokeMethod(node, "handleExactlyOnceWriteCacheIfNeed", noTsEv, new ArrayList<TapRecordEvent>()));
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
             Stage6DEoSupport.EoEndpoint mqEp = Stage6DEoSupport.EoEndpoint.create("mq_load")) {
            MongoDatabase mongoDb = client.getDatabase(db.databaseName());
            cleanup.register(() -> PDKIntegration.releaseAssociateId(assocId));
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, srcConnId));
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, mqConnId));

            Stage6DEoSupport.registerEoConnection(harness.tm(), srcConnId, "mq-src",
                    Stage6DEoSupport.EO_PDK_ID, Stage6DEoSupport.EO_PDK_HASH, "unused");
            Stage6DEoSupport.registerEoConnection(harness.tm(), mqConnId, "mq-tgt",
                    Stage6DEoSupport.EO_MQ_PDK_ID, Stage6DEoSupport.EO_MQ_PDK_HASH, mqEp.hubKey());

            long base = System.currentTimeMillis() - 600_000L;
            String compressedInRange = Stage6DEoSupport.compressIds("mq-old-1", "mq-old-2");
            String compressedTooNew = Stage6DEoSupport.compressIds("mq-future-1");
            // 同步落真实 Mongo 分表并喂给 MQ batchRead 模拟持久化读取
            mongoDb.getCollection(expectedCacheTable).insertMany(List.of(
                    new Document(ExactlyOnceUtil.TABLE_NAME_COL_NAME, table)
                            .append(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME, compressedInRange)
                            .append(ExactlyOnceUtil.TIMESTAMP_COL_NAME, base + 1000L),
                    new Document(ExactlyOnceUtil.TABLE_NAME_COL_NAME, table)
                            .append(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME, compressedTooNew)
                            .append(ExactlyOnceUtil.TIMESTAMP_COL_NAME, Long.MAX_VALUE)
            ));
            mqEp.addBatchReadRow(Map.of(
                    ExactlyOnceUtil.TABLE_NAME_COL_NAME, table,
                    ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME, compressedInRange,
                    ExactlyOnceUtil.TIMESTAMP_COL_NAME, base + 1000L));
            mqEp.addBatchReadRow(Map.of(
                    ExactlyOnceUtil.TABLE_NAME_COL_NAME, table,
                    ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME, compressedTooNew,
                    ExactlyOnceUtil.TIMESTAMP_COL_NAME, base + 999_999L));

            TableNode srcNode = Stage6DEoSupport.tableNode("src-mq", srcConnId, table);
            TableNode tgtNode = Stage6DEoSupport.tableNode(rawNodeId, mqConnId, table);
            tgtNode.setIncrementExactlyOnceEnable(true);
            tgtNode.setIncrementExactlyOnceEnableTimeWindowDay(5);
            TaskDto task = new TaskDto();
            task.setId(new ObjectId(taskId));
            task.setName("it-eo-mq-05");
            task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
            task.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
            task.setDag(DAG.build(new Dag(List.of(new Edge(srcNode.getId(), tgtNode.getId())), List.of(srcNode, tgtNode))));

            ConnectorNode mqConnector = Stage6DEoSupport.buildEoConnector(
                    operator, taskId, assocId, Stage6DEoSupport.EO_MQ_PDK_ID, Stage6DEoSupport.EO_MQ_PDK_HASH,
                    Stage6DEoSupport.EO_MQ_JAR_NAME, mqEp.hubKey(), tgtNode);

            TapTableMap<String, TapTable> tableMap = TapTableMap.create(rawNodeId);
            com.tapdata.entity.Connections targetConn = new com.tapdata.entity.Connections();
            targetConn.setId(mqConnId);
            DataProcessorContext ctx = DataProcessorContext.newBuilder()
                    .withTaskDto(task)
                    .withNode(tgtNode)
                    .withTargetConn(targetConn)
                    .withTaskConfig(com.tapdata.entity.task.config.TaskConfig.create()
                            .taskRetryConfig(com.tapdata.entity.task.config.TaskRetryConfig.create().retryIntervalSecond(1L).maxRetryTimeSecond(0L)))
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
            assertEquals(2L, mongoDb.getCollection(expectedCacheTable).countDocuments());

            // 预置 earliestTimestamp 为 base + 50000，使 compressedTooNew (base + 999999) 被区间上限 StopBatchReadException 截断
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
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try (MongoTestGate.IsolatedMongoDatabase db = MongoTestGate.openReplicaSetDatabase("eo_mem");
             MongoClient client = MongoClients.create(MongoTestGate.withDatabase(db.uri(), db.databaseName()))) {
            MongoDatabase mongoDb = client.getDatabase(db.databaseName());
            String cacheColl = EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE;

            OverflowToRocksDBSet eoSet = new OverflowToRocksDBSet(1000L, "eo_mem_" + taskId.substring(16));
            cleanup.register(eoSet::close);
            HazelcastTargetPdkDataNode node = buildRealMongoEoNode(taskId, tgtNodeId, table, client, mongoDb, cacheColl, true, eoSet);

            // 初始化队列与 CDC 并发写处理器（真线程启动与停启）
            ReflectionTestUtils.setField(node, "cdcConcurrent", true);
            ReflectionTestUtils.setField(node, "cdcConcurrentWriteNum", 2);
            ReflectionTestUtils.setField(node, "originalWriteQueueCapacity", 100);
            ReflectionTestUtils.setField(node, "writeQueueCapacity", 100);
            ReflectionTestUtils.setField(node, "tapEventQueue", new LinkedBlockingQueue<TapdataEvent>(100));
            ReflectionTestUtils.setField(node, "tapEventProcessQueue", new LinkedBlockingQueue<TapdataEvent>(100));
            io.tapdata.pdk.core.async.ThreadPoolExecutorEx initPool = io.tapdata.pdk.core.async.AsyncUtils.createThreadPoolExecutor(
                    "it-eo-mem-init-" + taskId.substring(16), 2, Thread.currentThread().getThreadGroup(), "EO-MEM");
            ReflectionTestUtils.setField(node, "queueConsumerThreadPool", initPool);
            cleanup.register(() -> shutdownNodePools(node));

            // 通过 INCREASING 初始化启动真实 cdcPartitionConcurrentProcessor
            ReflectionTestUtils.invokeMethod(node, "handleTapdataAdjustMemoryEvent",
                    new TapdataAdjustMemoryEvent(TapdataAdjustMemoryEvent.INCREASE, 2.0));
            Object procBefore = ReflectionTestUtils.getField(node, "cdcPartitionConcurrentProcessor");
            assertNotNull(procBefore, "INCREASE 后应启动 cdcPartitionConcurrentProcessor");

            long base = System.currentTimeMillis() - 15_000L;
            List<TapdataEvent> firstBatch = List.of(
                    cdcInsertEvent(table, "eo-m-1", base + 100L, Map.of("_id", 1, "v", "m1")),
                    cdcInsertEvent(table, "eo-m-2", base + 200L, Map.of("_id", 2, "v", "m2"))
            );
            invokeHandleBatchAndProcess(node, firstBatch, true);

            // 注入 DECREASE 停止并发写处理器并缩容写队列
            ReflectionTestUtils.invokeMethod(node, "handleTapdataAdjustMemoryEvent",
                    new TapdataAdjustMemoryEvent(TapdataAdjustMemoryEvent.DECREASE, 2.0));
            assertNull(ReflectionTestUtils.getField(node, "cdcPartitionConcurrentProcessor"),
                    "DECREASE 后必须停止并置空 cdcPartitionConcurrentProcessor");
            int shrunkCap = (int) ReflectionTestUtils.getField(node, "writeQueueCapacity");
            assertTrue(shrunkCap < 100, "DECREASE 后 writeQueueCapacity 必须缩小，实际=" + shrunkCap);

            // 降级串行态模拟恢复重载缓存并回放首批 + 新写 1 条
            loadCacheFromMongo(mongoDb, cacheColl, tgtNodeId, table, base - 300_000L, eoSet);
            @SuppressWarnings("unchecked")
            Map<String, List<String>> needLookup1 = (Map<String, List<String>>) ReflectionTestUtils.getField(node, "exactlyOnceWriteNeedLookupTables");
            needLookup1.clear();
            @SuppressWarnings("unchecked")
            Map<String, Long> lastMap1 = (Map<String, Long>) ReflectionTestUtils.getField(node, "lastCDCTimestampMap");
            lastMap1.put(table, base + 200L);
            invokeHandleBatchAndProcess(node, List.of(
                    cdcInsertEvent(table, "eo-m-1", base + 100L, Map.of("_id", 1, "v", "m1_dup")),
                    cdcInsertEvent(table, "eo-m-3", base + 300L, Map.of("_id", 3, "v", "m3"))
            ), true);

            // 注入 INCREASE 恢复并发写处理器与原队列容量
            ReflectionTestUtils.invokeMethod(node, "handleTapdataAdjustMemoryEvent",
                    new TapdataAdjustMemoryEvent(TapdataAdjustMemoryEvent.INCREASE, 2.0));
            assertNotNull(ReflectionTestUtils.getField(node, "cdcPartitionConcurrentProcessor"),
                    "INCREASE 后必须恢复 cdcPartitionConcurrentProcessor");
            assertEquals(100, (int) ReflectionTestUtils.getField(node, "writeQueueCapacity"));

            // 恢复并发态再次重载缓存并回放重复窗口 + 新写 1 条
            loadCacheFromMongo(mongoDb, cacheColl, tgtNodeId, table, base - 300_000L, eoSet);
            needLookup1.clear();
            lastMap1.put(table, base + 300L);
            invokeHandleBatchAndProcess(node, List.of(
                    cdcInsertEvent(table, "eo-m-2", base + 200L, Map.of("_id", 2, "v", "m2_dup")),
                    cdcInsertEvent(table, "eo-m-4", base + 400L, Map.of("_id", 4, "v", "m4"))
            ), true);

            assertEquals(4L, mongoDb.getCollection(table).countDocuments(), "降级/恢复切换及回放重复后必须精确 4 行零丢零重");
            assertEquals("m1", mongoDb.getCollection(table).find(new Document("_id", 1)).first().getString("v"));
            assertEquals("m2", mongoDb.getCollection(table).find(new Document("_id", 2)).first().getString("v"));
            assertEquals("m3", mongoDb.getCollection(table).find(new Document("_id", 3)).first().getString("v"));
            assertEquals("m4", mongoDb.getCollection(table).find(new Document("_id", 4)).first().getString("v"));
            assertEquals(3L, mongoDb.getCollection(cacheColl).countDocuments());
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    private static void shutdownNodePools(HazelcastTargetPdkDataNode node) throws Exception {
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
    }

    private static HazelcastTargetPdkDataNode buildRealMongoEoNode(
            String taskId, String tgtNodeId, String table, MongoClient client, MongoDatabase mongoDb, String cacheColl,
            boolean sqlMode, OverflowToRocksDBSet eoSet) {
        return buildRealMongoEoNodeWithFaults(
                taskId, tgtNodeId, table, client, mongoDb, cacheColl, sqlMode, eoSet,
                new AtomicInteger(), new AtomicInteger(), new AtomicInteger(), false);
    }

    private static HazelcastTargetPdkDataNode buildMultiTableMongoEoNode(
            String taskId, String tgtNodeId, List<String> tables, MongoClient client, MongoDatabase mongoDb, String cacheColl,
            boolean sqlMode, OverflowToRocksDBSet eoSet) {
        DatabaseNode tgtNode = Stage6DEoSupport.databaseNode(tgtNodeId, harness.newObjectIdHex(), tables);
        tgtNode.setDatabaseType("mongodb");
        tgtNode.setIncrementExactlyOnceEnable(true);
        tgtNode.setIncrementExactlyOnceEnableTimeWindowDay(3);
        com.tapdata.tm.commons.dag.vo.SyncObjects so = new com.tapdata.tm.commons.dag.vo.SyncObjects();
        so.setType(com.tapdata.entity.dataflow.SyncObjects.TABLE_TYPE);
        so.setObjectNames(new ArrayList<>(tables));
        tgtNode.setSyncObjects(List.of(so));
        return wireMongoTargetNode(taskId, tgtNode, tables, client, mongoDb, cacheColl, sqlMode, eoSet,
                new AtomicInteger(), new AtomicInteger(), new AtomicInteger());
    }

    private static HazelcastTargetPdkDataNode buildRealMongoEoNodeWithFaults(
            String taskId, String tgtNodeId, String table, MongoClient client, MongoDatabase mongoDb, String cacheColl,
            boolean sqlMode, OverflowToRocksDBSet eoSet,
            AtomicInteger begins, AtomicInteger commits, AtomicInteger rollbacks, boolean unused) {
        TableNode tgtNode = Stage6DEoSupport.tableNode(tgtNodeId, harness.newObjectIdHex(), table);
        tgtNode.setDatabaseType("mongodb");
        tgtNode.setIncrementExactlyOnceEnable(true);
        tgtNode.setIncrementExactlyOnceEnableTimeWindowDay(3);
        return wireMongoTargetNode(taskId, tgtNode, List.of(table), client, mongoDb, cacheColl, sqlMode, eoSet, begins, commits, rollbacks);
    }

    private static HazelcastTargetPdkDataNode wireMongoTargetNode(
            String taskId, com.tapdata.tm.commons.dag.Node<?> tgtNode, List<String> tables,
            MongoClient client, MongoDatabase mongoDb, String cacheColl, boolean sqlMode, OverflowToRocksDBSet eoSet,
            AtomicInteger begins, AtomicInteger commits, AtomicInteger rollbacks) {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId(taskId));
        task.setName("it-eo-mongo-" + taskId.substring(16));
        task.setSyncType(tables.size() > 1 ? TaskDto.SYNC_TYPE_MIGRATE : TaskDto.SYNC_TYPE_SYNC);
        task.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);

        TapTableMap<String, TapTable> tableMap = TapTableMap.create(tgtNode.getId());
        tableMap.putNew(cacheColl, new TapTable(cacheColl), cacheColl);
        for (String t : tables) {
            tableMap.putNew(t, new TapTable(t), t);
        }

        DataProcessorContext ctx = DataProcessorContext.newBuilder()
                .withTaskDto(task)
                .withNode(tgtNode)
                .withTapTableMap(tableMap)
                .build();

        ThreadLocal<com.mongodb.client.ClientSession> currentSession = new ThreadLocal<>();
        List<Document> pendingCacheWrites = new ArrayList<>();

        HazelcastTargetPdkDataNode node = spy(new HazelcastTargetPdkDataNode(ctx) {
            @Override
            protected void processEvents(List<TapEvent> tapEvents, Boolean async) {
                com.mongodb.client.ClientSession session = currentSession.get();
                for (TapEvent e : tapEvents) {
                    if (e instanceof TapInsertRecordEvent ins && ins.getAfter() != null) {
                        Document doc = new Document(ins.getAfter());
                        if (session != null) {
                            mongoDb.getCollection(ins.getTableId()).insertOne(session, doc);
                        } else {
                            mongoDb.getCollection(ins.getTableId()).insertOne(doc);
                        }
                    }
                }
            }
        });
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(node, "running", new AtomicBoolean(true));
        ReflectionTestUtils.setField(node, "exactlyOncePdkMethodInvokerMap", new ConcurrentHashMap<String, PDKMethodInvoker>());
        ReflectionTestUtils.setField(node, "exactlyOnceCache", eoSet);
        ReflectionTestUtils.setField(node, "checkExactlyOnceWriteEnableResult",
                CheckExactlyOnceWriteEnableResult.createEnable().mode(
                        sqlMode ? CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.SQL_MODE
                                : CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.MQ_MODE));
        @SuppressWarnings("unchecked")
        List<String> eoTables = (List<String>) ReflectionTestUtils.getField(node, "exactlyOnceWriteTables");
        eoTables.addAll(tables);

        ConnectorFunctions funcs = new ConnectorFunctions();
        funcs.supportTransactionBeginFunction((TransactionBeginFunction) c -> {
            begins.incrementAndGet();
            com.mongodb.client.ClientSession s = client.startSession();
            s.startTransaction();
            currentSession.set(s);
        });
        funcs.supportTransactionCommitFunction((TransactionCommitFunction) c -> {
            commits.incrementAndGet();
            com.mongodb.client.ClientSession s = currentSession.get();
            if (s != null) {
                try {
                    s.commitTransaction();
                } finally {
                    s.close();
                    currentSession.remove();
                }
            }
        });
        funcs.supportTransactionRollbackFunction((TransactionRollbackFunction) c -> {
            rollbacks.incrementAndGet();
            com.mongodb.client.ClientSession s = currentSession.get();
            if (s != null) {
                try {
                    if (s.hasActiveTransaction()) {
                        s.abortTransaction();
                    }
                } finally {
                    s.close();
                    currentSession.remove();
                }
            }
        });
        funcs.supportQueryByAdvanceFilter((c, filter, t, consumer) -> {
            io.tapdata.pdk.apis.entity.FilterResults fr = new io.tapdata.pdk.apis.entity.FilterResults();
            fr.setResults(java.util.Collections.emptyList());
            consumer.accept(fr);
        });
        funcs.supportWriteRecord((WriteRecordFunction) (c, recs, t, consumer) -> {
            com.mongodb.client.ClientSession s = currentSession.get();
            for (TapRecordEvent r : recs) {
                if (r instanceof TapInsertRecordEvent ins && ins.getAfter() != null) {
                    Document doc = new Document(ins.getAfter());
                    if (s != null) {
                        mongoDb.getCollection(cacheColl).insertOne(s, doc);
                    } else {
                        mongoDb.getCollection(cacheColl).insertOne(doc);
                    }
                    pendingCacheWrites.add(doc);
                }
            }
            WriteListResult<TapRecordEvent> res = new WriteListResult<>();
            res.setInsertedCount(recs.size());
            consumer.accept(res);
        });
        ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getConnectorFunctions()).thenReturn(funcs);
        doReturn(connector).when(node).getConnectorNode();
        doReturn(PDKMethodInvoker.create().retryTimes(0).retryPeriodSeconds(0)).when(node).createPdkMethodInvoker();
        return node;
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

    private static void invokeHandleBatchAndProcess(HazelcastTargetPdkDataNode node, List<TapdataEvent> events, boolean sqlMode) throws Exception {
        Stage6DEoSupport.runWithDirectPdkInvoke(() -> {
            List<TapEvent> toWrite = new ArrayList<>();
            AtomicBoolean hasCache = new AtomicBoolean(false);
            List<TapRecordEvent> cacheList = new ArrayList<>();
            for (TapdataEvent td : events) {
                Boolean skip = ReflectionTestUtils.invokeMethod(node, "skipExactlyOnceEvent", td, (TapRecordEvent) td.getTapEvent(), hasCache, cacheList);
                if (!Boolean.TRUE.equals(skip)) {
                    toWrite.add(td.getTapEvent());
                }
            }
            if (!toWrite.isEmpty()) {
                assertTrue(hasCache.get(), "存在待写白名单事件时 hasExactlyOnceWriteCache 必须为 true");
                ReflectionTestUtils.invokeMethod(node, "processExactlyOnceWriteCache", events, toWrite, sqlMode);
            }
        });
    }

    private static void loadCacheFromMongo(MongoDatabase mongoDb, String cacheColl, String nodeId, String table, long fromTs, OverflowToRocksDBSet target) throws Exception {
        Document filter = new Document(ExactlyOnceUtil.NODE_ID_COL_NAME, nodeId)
                .append(ExactlyOnceUtil.TABLE_NAME_COL_NAME, table)
                .append(ExactlyOnceUtil.TIMESTAMP_COL_NAME, new Document("$gte", fromTs));
        for (Document doc : mongoDb.getCollection(cacheColl).find(filter)) {
            List<String> ids = Stage6DEoSupport.uncompressIds(doc.getString(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME));
            target.addAll(ids);
        }
    }
}
