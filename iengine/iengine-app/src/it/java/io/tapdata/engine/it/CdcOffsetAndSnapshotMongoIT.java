package io.tapdata.engine.it;

import com.tapdata.constant.JSONUtil;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.error.TaskProcessorExCode_11;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.flow.engine.V2.sharecdc.ShareCDCOffset;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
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

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * ENG-03.2 停机窗续跑、长空闲重启、v3.3 P0 {@code saveToSnapshot} 位点一致性回归、{@code isStreamOffset} 解析与共享挖掘切普通位点（MongoDB 副本集真库端到端）。
 *
 * <p>覆盖 {@code ENG-03-03}、{@code ENG-03-04}、{@code ENG-03.2-01}、{@code ENG-03.2-02}、
 * {@code ENG-03.2-03}、{@code ENG-03.2-04}、{@code ENG-03.2-05}、{@code ENG-03.2-06}、{@code ENG-03.2-07} 共 9 条用例。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-03.2 停机续跑、长空闲重启、v3.3 P0 saveToSnapshot 回归与共享挖掘位点转换（MongoDB 真库端到端）")
class CdcOffsetAndSnapshotMongoIT {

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
    @DisplayName("ENG-03-03 真实停机窗口断点续跑（停机期源端直写→重启零丢失不重跑全量）")
    void eng03_03_downtimeWindowDirectWritesReplayNoLossNoResnapshot() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("off03_downtime");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertMany(List.of(
                new Document("_id", "init-1").append("name", "seed_1"),
                new Document("_id", "init-2").append("name", "seed_2")
        ));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng032-03-downtime",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        String taskId = harness.prepareAndStartCdc(pair, task, mongoSimpleFields());
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 2L, Duration.ofSeconds(45));
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", "live-3").append("name", "before_stop"));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 3L, Duration.ofSeconds(45));

            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> EngineFeatureHarness.extractLatestStreamOffset(harness.tm(), taskId) != null,
                    "停机前 TM 应已持久化非空 streamOffset");

            // 在目标写入哨兵文档，证明续跑重启不会重新执行全量清表
            pair.targetMongo().collection(coll).insertOne(new Document("_id", "sentinel-keep").append("name", "intact"));
            harness.stopCleanly(taskId);

            // 停机窗口期间直写源端 I/U/D
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", "down-4").append("name", "downtime_ins_4"));
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", "down-5").append("name", "downtime_ins_5"));
            pair.sourceMongo().collection(coll).updateOne(
                    new Document("_id", "init-1"), new Document("$set", new Document("name", "downtime_upd_1")));
            pair.sourceMongo().collection(coll).deleteOne(new Document("_id", "init-2"));

            // 无重置重启续跑
            harness.runtime().resubmitExistingTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(200), () -> {
                Document d1 = pair.targetMongo().findFirstByField(coll, "_id", "init-1");
                return pair.targetMongo().findFirstByField(coll, "_id", "down-4") != null
                        && pair.targetMongo().findFirstByField(coll, "_id", "down-5") != null
                        && d1 != null && "downtime_upd_1".equals(d1.getString("name"))
                        && pair.targetMongo().findFirstByField(coll, "_id", "init-2") == null;
            }, "重启续跑后停机窗口期间的全部 I/U/D 应 100% 补齐至目标");

            assertNotNull(pair.targetMongo().findFirstByField(coll, "_id", "sentinel-keep"),
                    "续跑重启不得触发清表/重跑全量，目标哨兵文档必须完好存活");
            assertEquals(5L, pair.targetMongo().count(coll));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03-04 空闲 CDC 多周期无事件停机重启位点延续")
    void eng03_04_idleCdcMultiplePeriodsRestartContinuesCleanly() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("off04_idle");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", "idle-init").append("name", "seed"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng032-04-idle",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        String taskId = harness.prepareAndStartCdc(pair, task, mongoSimpleFields());
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));
            // 先写入 1 条基线增量事件以获取解码后的 Change Stream resumeToken 基线位置
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", "idle-base").append("name", "before_idle"));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 2L, Duration.ofSeconds(45));
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200),
                    () -> EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId) != null,
                    "空闲窗口前应采集到可解码的 MongoDB Change Stream resumeToken 位点");
            EngineFeatureHarness.MongoStreamPosition posBeforeIdle =
                    EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId);

            // 经历覆过真实 10 秒定期 saveToSnapshot 快照周期的零写入空闲窗口（>= 12s）
            long idleUntilNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(12L);
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(250),
                    () -> System.nanoTime() >= idleUntilNanos, "等待跨越完整 10 秒快照周期的 CDC 空闲窗口结束");
            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());

            harness.stopCleanly(taskId);
            harness.runtime().resubmitExistingTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

            pair.sourceMongo().collection(coll).insertOne(new Document("_id", "post-idle-1").append("name", "after_idle_restart"));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(coll, "_id", "post-idle-1") != null,
                    "长空闲停机重启后新写入应即时送达目标且不报无效 offset");

            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200), () -> {
                EngineFeatureHarness.MongoStreamPosition posAfter =
                        EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId);
                return posAfter != null && posAfter.compareTo(posBeforeIdle) > 0;
            }, "重启消费新变更后解码的 MongoDB resumeToken 位点应严格单调前移，before=" + posBeforeIdle);
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.2-01 [v3.3 P0] saveToSnapshot 单源 flushOffset 失败跳过 TM 持久化仍返 true 回归（锁 ENG-DEF-63）")
    void eng03_2_01_singleSourceFlushOffsetFailureSkipsTmPersistYetReturnsTrue() {
        // 1. 端到端真 MongoDB 目标链路：正常对照组推进位点 -> 注入 flushOffset 异常 -> 实证 TM 停留在旧值 -> 重启重放首条收敛
        EngineFeatureHarness.FakePdkToMongoPair pair = harness.fakePdkToMongoWithGate("off01_p0_single");
        String table = pair.table();

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng032-01-p0-single",
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            // 正常对照组：seq 1..2 正常落库，源 flushOffset 确认 seq=2 且 TM 持久化 seq=2
            pair.source().emitInsert(table, intRow(1, "ok_1"));
            pair.source().emitInsert(table, intRow(2, "ok_2"));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), table, 2L, Duration.ofSeconds(45));
            awaitTmDecodedSeq(taskId, 2L, Duration.ofSeconds(30));
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> hasFlushedSeq(pair.source().flushedOffsets(), 2L),
                    "正常对照组源 flushOffset 应确认 seq=2");

            // 注入单源 flushOffset 持久化故障，投递 seq=3，并等待真实进入至少 1 次失败的 flushOffset 保存周期（覆盖生产 10s 定时保存）
            int attemptsBeforeFault = pair.source().flushOffsetAttempts();
            pair.source().setFlushOffsetError(new RuntimeException("it-single-flush-offset-failure"));
            pair.source().emitInsert(table, intRow(3, "under_flush_err"));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), table, 3L, Duration.ofSeconds(45));

            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(250),
                    () -> pair.source().flushOffsetAttempts() > attemptsBeforeFault,
                    "单源故障期内必须真实触发至少 1 次失败的 flushOffset 周期（attemptsBefore=" + attemptsBeforeFault + "）");
            assertEquals(2L, currentTmDecodedSeq(taskId), "单源 flushOffset 失败应跳过 TM 持久化，TM 位点须停留在旧值 seq=2");
            assertFalse(hasFlushedSeq(pair.source().flushedOffsets(), 3L), "源端不应确认失败的 seq=3");

            // 带故障停机使 doClose() 同样跳过持久化；重启前从目标清除 id=3 以严格区分“重启后真重放”与“重启前已落库”
            harness.stopCleanly(taskId);
            assertEquals(2L, currentTmDecodedSeq(taskId), "停机后 TM 快照仍应停留在旧值 seq=2");
            pair.targetMongo().collection(table).deleteOne(new Document("id", 3));
            assertNull(pair.targetMongo().findFirstByField(table, "id", 3), "重启前已清理目标 id=3，准备验证真重放");

            pair.source().setFlushOffsetError(null);
            harness.runtime().resubmitExistingTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

            awaitTmDecodedSeq(taskId, 3L, Duration.ofSeconds(45));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(table, "id", 3) != null
                            && hasFlushedSeq(pair.source().flushedOffsets(), 3L),
                    "恢复后重启必须从旧位点 seq=2 真正重放 seq=3 写回目标并完成源确认与 TM 持久化");
            assertEquals(3L, pair.targetMongo().count(table), "真重放 seq=3 后目标终态应恢复为 3 文档一致");
            assertEquals("under_flush_err", pair.targetMongo().findFirstByField(table, "id", 3).getString("name"));
        } finally {
            pair.source().setFlushOffsetError(null);
            harness.stopCleanly(taskId);
        }

        // 2. 直接验证 saveToSnapshot() 返回值契约：单源 flushOffset 抛异常时不得返回 true（不耦合内部持久化次数，锁 ENG-DEF-63）
        ClientMongoOperator mockOperator = mock(ClientMongoOperator.class);
        ObsLogger mockLogger = mock(ObsLogger.class);
        HazelcastTargetPdkDataNode targetNode = buildTargetNodeForSnapshotTest(mockOperator, mockLogger);

        AtomicInteger singleFlushAttempts = new AtomicInteger(0);
        ConnectorNode failingSrc = mockSourceConnectorNode(offset -> {
            singleFlushAttempts.incrementAndGet();
            throw new RuntimeException("it-single-flush-boom");
        });
        Map<String, ConnectorNode> srcMap = new ConcurrentHashMap<>();
        srcMap.put("src-1", failingSrc);
        ReflectionTestUtils.setField(targetNode, "sourceConnectorNodeMap", srcMap);
        putProgress(targetNode, "src-1,tgt-1", 3L);

        boolean saved = targetNode.saveToSnapshot();
        assertEquals(1, singleFlushAttempts.get(), "必须真实调用到失败的 flushOffset");

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#123/ENG-DEF-63",
                "HazelcastTargetPdkBaseNode#saveToSnapshot:2294-2321,2363 单源 flushOffset 抛异常置 needSave=false 跳过 TM 持久化且无 warn 日志，却仍返回 true",
                "应返回 false",
                () -> assertFalse(saved, "单源 flushOffset 失败跳过 TM 持久化时 saveToSnapshot() 应返回 false"));
    }

    @Test
    @DisplayName("ENG-03.2-02 [v3.3 P0] saveToSnapshot 多源部分成功（A 确认/B 失败）跳过 TM 持久化仍返 true 回归（锁 ENG-DEF-63）")
    void eng03_2_02_multiSourcePartialFlushFailureSkipsAllTmPersistYetReturnsTrue() {
        // 1. 端到端双源（src-a + src-b）合流至同一真 MongoDB 目标
        EngineFeatureHarness.FakePdkToMongoPair pairA = harness.fakePdkToMongoWithGate("off02_p0_srca");
        String tableA = pairA.table();
        String tableB = harness.uniqueTable("off02_p0_srcb");
        FakePdkHub.Endpoint srcB = FakePdkHub.createEndpoint("src_off02_b").withDefaultTable(tableB);
        harness.onClose(srcB::close);
        TaskFixture.ConnSpec srcBSpec = TaskFixture.ConnSpec.fakePdk(harness.newObjectIdHex(), srcB.hubKey())
                .name("fake-src-" + tableB);
        harness.onClose(() -> pairA.targetMongo().dropCollection(tableB));

        String srcANodeId = "src-node-a";
        String srcBNodeId = "src-node-b";
        String tgtNodeId = TaskDtoBuilder.TARGET_NODE_ID;
        TaskDto dualTask = buildDualSourceToMongoTask(
                harness.newObjectIdHex(), "it-eng032-02-p0-dual",
                srcANodeId, pairA.sourceSpec().id, tableA,
                srcBNodeId, srcBSpec.id, tableB,
                tgtNodeId, pairA.targetSpec().id);

        TaskFixture.prepareCustom(
                harness.runtime(),
                dualTask,
                List.of(pairA.sourceSpec(), srcBSpec, pairA.targetSpec()),
                Map.of(
                        srcANodeId, List.of(TaskFixture.TableModelSpec.table(tableA, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))),
                        srcBNodeId, List.of(TaskFixture.TableModelSpec.table(tableB, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))
                ));
        String taskId = harness.runtime().submitTask(dualTask);
        try {
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            // 正常对照组：依次写源 A seq=1、源 B seq=1（错峰避免合并进同一批次 lastTapdataEvent），双方源确认且 TM 均推进到 seq=1
            pairA.source().emitInsert(tableA, intRow(1, "a1"));
            EngineFeatureHarness.awaitMongoCount(pairA.targetMongo(), tableA, 1L, Duration.ofSeconds(45));
            awaitPairTmDecodedSeq(taskId, srcANodeId, tgtNodeId, 1L, Duration.ofSeconds(30));

            srcB.emitInsert(tableB, intRow(1, "b1"));
            EngineFeatureHarness.awaitMongoCount(pairA.targetMongo(), tableB, 1L, Duration.ofSeconds(45));
            awaitPairTmDecodedSeq(taskId, srcBNodeId, tgtNodeId, 1L, Duration.ofSeconds(30));

            // 故障注入：仅源 B flushOffset 失败，源 A 保持健康；投递 a2、b2 并等待真实触达源 B 失败的 flushOffset 周期
            int srcBAttemptsBefore = srcB.flushOffsetAttempts();
            srcB.setFlushOffsetError(new RuntimeException("it-src-b-flush-boom"));
            pairA.source().emitInsert(tableA, intRow(2, "a2"));
            srcB.emitInsert(tableB, intRow(2, "b2"));
            EngineFeatureHarness.awaitMongoCount(pairA.targetMongo(), tableA, 2L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitMongoCount(pairA.targetMongo(), tableB, 2L, Duration.ofSeconds(45));
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(250),
                    () -> hasFlushedSeq(pairA.source().flushedOffsets(), 2L)
                            && srcB.flushOffsetAttempts() > srcBAttemptsBefore,
                    "故障批次应同时观测到源 A flushOffset 成功确认 seq=2 且源 B 真实触发失败的 flushOffset 尝试");
            assertFalse(hasFlushedSeq(srcB.flushedOffsets(), 2L), "源 B flushOffset 失败不应确认 seq=2");
            assertEquals(1L, currentPairTmDecodedSeq(taskId, srcBNodeId, tgtNodeId),
                    "源 B flushOffset 失败时 TM 中源 B 位点不得超前于旧值 seq=1");
            // 同批次中因整体跳过 TM 持久化，校验源 A 的 TM 位点亦被连带停留在旧值 seq=1（形成源 A 已确认 seq=2 vs TM 仍为 seq=1 的分叉实证）
            assertEquals(1L, currentPairTmDecodedSeq(taskId, srcANodeId, tgtNodeId),
                    "双源同批次中源 B flushOffset 失败连带跳过 TM 持久化，源 A 的 TM 位点应停留在旧值 seq=1");

            // 停机后、清除源 B 故障重启前删除目标 a2/b2，严格证实重启后两源均从各自 TM 旧位点(seq=1)真实重放而非残留旧数据
            harness.stopCleanly(taskId);
            pairA.targetMongo().collection(tableA).deleteOne(new Document("id", 2));
            pairA.targetMongo().collection(tableB).deleteOne(new Document("id", 2));
            assertNull(pairA.targetMongo().findFirstByField(tableA, "id", 2), "重启前已清理目标 tableA id=2");
            assertNull(pairA.targetMongo().findFirstByField(tableB, "id", 2), "重启前已清理目标 tableB id=2");

            srcB.setFlushOffsetError(null);
            harness.runtime().resubmitExistingTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

            // 验证重启后两源先真重放补齐 a2/b2，再发 seq=3 验证两源位点均恢复持续推进至 seq=3
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pairA.targetMongo().findFirstByField(tableA, "id", 2) != null
                            && pairA.targetMongo().findFirstByField(tableB, "id", 2) != null,
                    "重启后两源必须从旧 TM 位点真重放写回已删除的 a2 与 b2");
            pairA.source().emitInsert(tableA, intRow(3, "a3"));
            EngineFeatureHarness.awaitMongoCount(pairA.targetMongo(), tableA, 3L, Duration.ofSeconds(45));
            awaitPairTmDecodedSeq(taskId, srcANodeId, tgtNodeId, 3L, Duration.ofSeconds(45));

            srcB.emitInsert(tableB, intRow(3, "b3"));
            EngineFeatureHarness.awaitMongoCount(pairA.targetMongo(), tableB, 3L, Duration.ofSeconds(45));
            awaitPairTmDecodedSeq(taskId, srcBNodeId, tgtNodeId, 3L, Duration.ofSeconds(45));
            assertEquals("a2", pairA.targetMongo().findFirstByField(tableA, "id", 2).getString("name"));
            assertEquals("b2", pairA.targetMongo().findFirstByField(tableB, "id", 2).getString("name"));
        } finally {
            srcB.setFlushOffsetError(null);
            harness.stopCleanly(taskId);
        }

        // 2. 直接验证双源部分成功时 saveToSnapshot() 不得静默跳过持久化并仍返回 true（锁 ENG-DEF-63，不强绑内部持久化策略以便修复后干净 XPASS）
        ClientMongoOperator mockOperator = mock(ClientMongoOperator.class);
        ObsLogger mockLogger = mock(ObsLogger.class);
        HazelcastTargetPdkDataNode targetNode = buildTargetNodeForSnapshotTest(mockOperator, mockLogger);

        AtomicInteger srcAConfirmed = new AtomicInteger(0);
        AtomicInteger srcBAttempts = new AtomicInteger(0);
        Map<String, ConnectorNode> srcMap = new LinkedHashMap<>();
        srcMap.put("src-a", mockSourceConnectorNode(offset -> srcAConfirmed.incrementAndGet()));
        srcMap.put("src-b", mockSourceConnectorNode(offset -> {
            srcBAttempts.incrementAndGet();
            throw new RuntimeException("it-dual-src-b-fail");
        }));
        ReflectionTestUtils.setField(targetNode, "sourceConnectorNodeMap", srcMap);
        putProgress(targetNode, "src-a,tgt-1", 2L);
        putProgress(targetNode, "src-b,tgt-1", 2L);

        boolean saved = targetNode.saveToSnapshot();
        assertEquals(1, srcAConfirmed.get(), "源 A flushOffset 已确认");
        assertEquals(1, srcBAttempts.get(), "源 B flushOffset 被遍历调用并抛异常");

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#123/ENG-DEF-63",
                "HazelcastTargetPdkBaseNode#saveToSnapshot:2294-2321,2363 双源部分成功（A 确认/B 失败）整体跳过 TM 持久化仍返 true 导致位点分叉",
                "应返回 false",
                () -> assertFalse(saved, "双源部分 flushOffset 失败时 saveToSnapshot() 应返回 false"));
    }

    @Test
    @DisplayName("ENG-03.2-03 [v3.3 P0] saveToSnapshot 源 flushOffset 成功后 TM 持久化失败返 false 与位点超前重启恢复")
    void eng03_2_03_flushOffsetSucceedsThenTmPersistFailsReturnsFalseAndReplays() {
        // 1. 直接验证源码契约：源 flushOffset 成功 + TM insertOne 抛异常 -> 记 warn 并返回 false（L2320）
        ClientMongoOperator mockOperator = mock(ClientMongoOperator.class);
        doThrow(new RuntimeException("it-tm-insert-500")).when(mockOperator).insertOne(any(), anyString());
        ObsLogger mockLogger = mock(ObsLogger.class);
        HazelcastTargetPdkDataNode targetNode = buildTargetNodeForSnapshotTest(mockOperator, mockLogger);

        AtomicInteger srcFlushed = new AtomicInteger(0);
        Map<String, ConnectorNode> srcMap = new ConcurrentHashMap<>();
        srcMap.put("src-1", mockSourceConnectorNode(offset -> srcFlushed.incrementAndGet()));
        ReflectionTestUtils.setField(targetNode, "sourceConnectorNodeMap", srcMap);
        putProgress(targetNode, "src-1,tgt-1", 5L);

        boolean saved = targetNode.saveToSnapshot();
        assertEquals(1, srcFlushed.get(), "源 flushOffset 应先成功确认");
        assertFalse(saved, "TM 持久化失败时 saveToSnapshot() 必须返回 false");
        verify(mockLogger, times(1)).warn(anyString(), any(), any(), any());

        // 2. 端到端真 MongoDB 链路：正常推进 seq=1 -> 注入 TM syncProgress 500 -> 源确认 seq=2 超前 TM(seq=1) -> 恢复后重启重放去重
        EngineFeatureHarness.FakePdkToMongoPair pair = harness.fakePdkToMongoWithGate("off03_p0_tmfail");
        String table = pair.table();
        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng032-03-p0-tmfail",
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            pair.source().emitInsert(table, intRow(1, "row_1"));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), table, 1L, Duration.ofSeconds(45));
            awaitTmDecodedSeq(taskId, 1L, Duration.ofSeconds(30));

            // 注入持久 TM syncProgress HTTP 500 故障（高命中次数防重试耗尽），写入 seq=2
            harness.tm().injectHttpFault("Task/syncProgress/", 500, 100_000);
            pair.source().emitInsert(table, intRow(2, "row_2_ahead"));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), table, 2L, Duration.ofSeconds(45));

            // 源端 flushOffset 已确认 seq=2（超前），而 TM 快照仍停在旧值 seq=1
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> hasFlushedSeq(pair.source().flushedOffsets(), 2L),
                    "源 flushOffset 应已成功确认 seq=2（超前于 TM）");
            assertEquals(1L, currentTmDecodedSeq(taskId), "TM 写入失败后持久位点应停留在旧值 seq=1");

            // 保持 TM 故障状态下停机以保留旧位点，随后恢复 TM 重启，验证从旧 TM 位点重放 seq=2 且去重终态一致
            harness.stopCleanly(taskId);
            harness.tm().clearHttpFaults();
            assertEquals(1L, currentTmDecodedSeq(taskId), "重启前 TM 位点应仍为 seq=1");

            harness.runtime().resubmitExistingTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

            awaitTmDecodedSeq(taskId, 2L, Duration.ofSeconds(45));
            assertEquals(2L, pair.targetMongo().count(table), "从旧 TM 位点重放 seq=2 去重后目标终态应保持 2 文档一致");
            assertEquals("row_2_ahead", pair.targetMongo().findFirstByField(table, "id", 2).getString("name"));
        } finally {
            harness.tm().clearHttpFaults();
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.2-04 isStreamOffset=true 与非空 streamOffsetString 精确解析位点启动纯增量（不重复历史文档）")
    void eng03_2_04_isStreamOffsetTrueParsesOffsetStringAndSkipsHistory() {
        // 源码纠偏：mongodb-connector-2.12.0 未注册 GetStreamOffsetFunction，主链采用 Fake-PDK(GetStreamOffset) -> 真 MongoDB 目标实跑，
        // 同时对照验证真 MongoDB 源缺 GetStreamOffsetFunction 时的 warn+快败守卫
        EngineFeatureHarness.FakePdkToMongoPair pair = harness.fakePdkToMongoWithGate("off04_str");
        String table = pair.table();
        for (int i = 1; i <= 5; i++) {
            pair.source().emitInsert(table, intRow(i, "seq_" + i));
        }

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng032-04-stream-offset-str",
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_CDC);
        TaskDto.SyncPoint sp = new TaskDto.SyncPoint();
        sp.setNodeId(TaskDtoBuilder.SOURCE_NODE_ID);
        sp.setNodeName("source-table");
        sp.setConnectionId(pair.sourceSpec().id);
        sp.setIsStreamOffset(true);
        sp.setStreamOffsetString("seq:3");
        task.setSyncPoints(List.of(sp));

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), table, 2L, Duration.ofSeconds(45));
            assertTrue(pair.source().capturedGetStreamOffsetArgs().contains("seq:3"),
                    "引擎应调用 GetStreamOffsetFunction#getStreamOffset 并传入 seq:3");
            assertNull(pair.targetMongo().findFirstByField(table, "id", 1), "位点之前的历史文档 id=1 不应重复同步");
            assertNull(pair.targetMongo().findFirstByField(table, "id", 2), "位点之前的历史文档 id=2 不应重复同步");
            assertNull(pair.targetMongo().findFirstByField(table, "id", 3), "位点之前的历史文档 id=3 不应重复同步");
            assertEquals("seq_4", pair.targetMongo().findFirstByField(table, "id", 4).getString("name"));
            assertEquals("seq_5", pair.targetMongo().findFirstByField(table, "id", 5).getString("name"));
        } finally {
            harness.stopCleanly(taskId);
        }

        // 对照：真 MongoDB 源配置 isStreamOffset=true 因 mongodb-connector-2.12.0 缺 GetStreamOffsetFunction 而快败
        EngineFeatureHarness.DbPair mongoPair = harness.mongoToMongoWithGate("off04_mongo_noget");
        String coll = mongoPair.table();
        mongoPair.sourceMongo().database().createCollection(coll);
        TaskDto mongoTask = TaskDtoBuilder.buildPureCdcTask(
                harness.newObjectIdHex(), "it-eng032-04-mongo-noget",
                mongoPair.sourceSpec().id, mongoPair.targetSpec().id, List.of(coll));
        mongoTask.getSyncPoints().get(0).setIsStreamOffset(true);
        mongoTask.getSyncPoints().get(0).setStreamOffsetString("{\"_data\":\"8260000000000000\"}");
        TaskFixture.prepareCustom(
                harness.runtime(), mongoTask,
                List.of(mongoPair.sourceSpec(), mongoPair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(coll, mongoSimpleFields()))));
        String mongoTaskId = harness.runtime().submitTask(mongoTask);
        try {
            harness.awaitTaskError(mongoTaskId, 60);
            String mongoErr = String.valueOf(harness.awaitErrorEvents(mongoTaskId, Duration.ofSeconds(15)));
            assertTrue(mongoErr.contains("start point offset is null"),
                    "Mongo 源缺 GetStreamOffsetFunction 时进入 CDC 应报 start point offset is null，实际=" + mongoErr);
        } finally {
            harness.stopIfRunning(mongoTaskId);
        }
    }

    @Test
    @DisplayName("ENG-03.2-05 GetStreamOffsetFunction 解析抛异常或返回 null 快速报 11031")
    void eng03_2_05_getStreamOffsetExceptionOrNullFailsFastWith11031() {
        // 1. getStreamOffset 抛异常 -> 11031
        EngineFeatureHarness.FakePdkToMongoPair errPair = harness.fakePdkToMongoWithGate("off05_err");
        errPair.source().stubGetStreamOffsetError("bad-resume-token", new IllegalArgumentException("invalid token format"));
        assertStreamOffsetStringFailsWith11031(errPair, "bad-resume-token");

        // 2. getStreamOffset 返回 null -> 11031
        EngineFeatureHarness.FakePdkToMongoPair nullPair = harness.fakePdkToMongoWithGate("off05_null");
        nullPair.source().stubGetStreamOffsetNull("null-resume-token");
        assertStreamOffsetStringFailsWith11031(nullPair, "null-resume-token");
    }

    @Test
    @DisplayName("ENG-03.2-06 共享挖掘切普通 CDC 正确提取 ShareCDCOffset.getStreamOffset() 及空位点按时间回落")
    void eng03_2_06_shareCdcSwitchToNormalExtractsInnerOffsetAndFallsBackToTime() throws Exception {
        // 1. 存在 ShareCDCOffset 时提取内部 streamOffset（seq=2）无缝续跑 seq=3..4，不丢不重
        EngineFeatureHarness.FakePdkToMongoPair innerPair = harness.fakePdkToMongoWithGate("off06_inner");
        String innerTable = innerPair.table();
        for (int i = 1; i <= 4; i++) {
            innerPair.source().emitInsert(innerTable, intRow(i, "share_row_" + i));
        }

        ShareCDCOffset shareOffset = new ShareCDCOffset(
                new LinkedHashMap<>(Map.of(innerTable, 99L)),
                new LinkedHashMap<>(Map.of("seq", 2L)));
        String encodedShareOffset = PdkUtil.encodeOffset(shareOffset);

        TaskDto innerTask = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng032-06-share-inner",
                innerPair.sourceSpec().id, innerTable,
                innerPair.targetSpec().id, innerTable,
                ParentTaskDto.TYPE_CDC);
        innerTask.setShareCdcEnable(false);
        attachPreExistingSyncProgress(innerTask, SyncProgress.Type.SHARE_CDC, encodedShareOffset, null, null);

        String innerTaskId = harness.prepareAndStartCdc(
                innerPair.sourceSpec(), innerPair.targetSpec(), innerTask,
                List.of(TaskFixture.TableModelSpec.table(innerTable, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitMongoCount(innerPair.targetMongo(), innerTable, 2L, Duration.ofSeconds(45));
            assertNull(innerPair.targetMongo().findFirstByField(innerTable, "id", 1));
            assertNull(innerPair.targetMongo().findFirstByField(innerTable, "id", 2));
            assertEquals("share_row_3", innerPair.targetMongo().findFirstByField(innerTable, "id", 3).getString("name"));
            assertEquals("share_row_4", innerPair.targetMongo().findFirstByField(innerTable, "id", 4).getString("name"));
        } finally {
            harness.stopCleanly(innerTaskId);
        }

        // 2. streamOffset 为空但存在 sourceTime（eventTime == null）时回落 initStreamOffsetFromTime(sourceTime)
        EngineFeatureHarness.FakePdkToMongoPair srcTimePair = harness.fakePdkToMongoWithGate("off06_srctime");
        String srcTimeTable = srcTimePair.table();
        long fallbackSourceTime = 1700000123000L;
        TaskDto srcTimeTask = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng032-06-share-srctime",
                srcTimePair.sourceSpec().id, srcTimeTable,
                srcTimePair.targetSpec().id, srcTimeTable,
                ParentTaskDto.TYPE_CDC);
        srcTimeTask.setShareCdcEnable(false);
        attachPreExistingSyncProgress(srcTimeTask, SyncProgress.Type.SHARE_CDC, "", null, fallbackSourceTime);

        TaskFixture.prepareCustom(
                harness.runtime(), srcTimeTask,
                List.of(srcTimePair.sourceSpec(), srcTimePair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID,
                        List.of(TaskFixture.TableModelSpec.table(srcTimeTable, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));
        String srcTimeTaskId = harness.runtime().submitTask(srcTimeTask);
        try {
            harness.runtime().awaitTaskStatus(srcTimeTaskId, 90, TaskDto.STATUS_RUNNING);
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> srcTimePair.source().capturedTimestampToStreamOffsetArgs().contains(String.valueOf(fallbackSourceTime)),
                    "空 streamOffset 且 eventTime==null 应以 sourceTime 调 initStreamOffsetFromTime，实际="
                            + srcTimePair.source().capturedTimestampToStreamOffsetArgs());
            srcTimePair.source().emitInsert(srcTimeTable, intRow(10, "after_srctime_fallback"));
            EngineFeatureHarness.awaitMongoCount(srcTimePair.targetMongo(), srcTimeTable, 1L, Duration.ofSeconds(45));
        } finally {
            harness.stopCleanly(srcTimeTaskId);
        }

        // 3. streamOffset 为空且 eventTime 与 sourceTime 同时存在时优先使用 eventTime
        EngineFeatureHarness.FakePdkToMongoPair evtTimePair = harness.fakePdkToMongoWithGate("off06_evttime");
        String evtTimeTable = evtTimePair.table();
        long preferredEventTime = 1700000999000L;
        TaskDto evtTimeTask = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng032-06-share-evttime",
                evtTimePair.sourceSpec().id, evtTimeTable,
                evtTimePair.targetSpec().id, evtTimeTable,
                ParentTaskDto.TYPE_CDC);
        evtTimeTask.setShareCdcEnable(false);
        attachPreExistingSyncProgress(evtTimeTask, SyncProgress.Type.SHARE_CDC, "", preferredEventTime, fallbackSourceTime);

        TaskFixture.prepareCustom(
                harness.runtime(), evtTimeTask,
                List.of(evtTimePair.sourceSpec(), evtTimePair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID,
                        List.of(TaskFixture.TableModelSpec.table(evtTimeTable, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));
        String evtTimeTaskId = harness.runtime().submitTask(evtTimeTask);
        try {
            harness.runtime().awaitTaskStatus(evtTimeTaskId, 90, TaskDto.STATUS_RUNNING);
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> evtTimePair.source().capturedTimestampToStreamOffsetArgs().contains(String.valueOf(preferredEventTime)),
                    "空 streamOffset 且 eventTime 非空时应优先以 eventTime 调 initStreamOffsetFromTime，实际="
                            + evtTimePair.source().capturedTimestampToStreamOffsetArgs());
            evtTimePair.source().emitInsert(evtTimeTable, intRow(11, "after_evttime_fallback"));
            EngineFeatureHarness.awaitMongoCount(evtTimePair.targetMongo(), evtTimeTable, 1L, Duration.ofSeconds(45));
        } finally {
            harness.stopCleanly(evtTimeTaskId);
        }
    }

    @Test
    @DisplayName("ENG-03.2-07 共享挖掘切普通 CDC 位点与时间戳全空快速报 SHARE_CDC_SWITCH_TO_NORMAL_TASK_FAILED (11026)")
    void eng03_2_07_shareCdcSwitchToNormalAllNullFailsWith11026() throws Exception {
        EngineFeatureHarness.FakePdkToMongoPair pair = harness.fakePdkToMongoWithGate("off07_11026");
        String table = pair.table();

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng032-07-11026",
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_CDC);
        task.setShareCdcEnable(false);
        attachPreExistingSyncProgress(task, SyncProgress.Type.SHARE_CDC, "", null, null);

        TaskFixture.prepareCustom(
                harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID,
                        List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));
        String taskId = harness.runtime().submitTask(task);
        try {
            harness.awaitTaskError(taskId, 60);
            String errors = String.valueOf(harness.awaitErrorEvents(taskId, Duration.ofSeconds(15)));
            assertTrue(errors.contains("switched from shared incremental to normal mode")
                            || errors.contains(TaskProcessorExCode_11.SHARE_CDC_SWITCH_TO_NORMAL_TASK_FAILED),
                    "共享挖掘切普通位点与时间戳全空应触发 11026 失败，实际=" + errors);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> harness.tm().getMonitoringLogs(taskId).stream().anyMatch(log -> {
                        String s = String.valueOf(log);
                        return s.contains(TaskProcessorExCode_11.SHARE_CDC_SWITCH_TO_NORMAL_TASK_FAILED)
                                || s.contains("readShareCDCStreamOffsetSwitchNormalTask");
                    }),
                    "MonitoringLogs 应记录 11026 / readShareCDCStreamOffsetSwitchNormalTask 异常日志");
        } finally {
            harness.stopIfRunning(taskId);
        }
    }

    private void assertStreamOffsetStringFailsWith11031(
            EngineFeatureHarness.FakePdkToMongoPair pair, String offsetString) {
        String table = pair.table();
        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng032-05-" + table,
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_CDC);
        TaskDto.SyncPoint sp = new TaskDto.SyncPoint();
        sp.setNodeId(TaskDtoBuilder.SOURCE_NODE_ID);
        sp.setNodeName("source-table");
        sp.setConnectionId(pair.sourceSpec().id);
        sp.setIsStreamOffset(true);
        sp.setStreamOffsetString(offsetString);
        task.setSyncPoints(List.of(sp));

        TaskFixture.prepareCustom(
                harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID,
                        List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));
        String taskId = harness.runtime().submitTask(task);
        try {
            harness.awaitTaskError(taskId, 60);
            String errors = String.valueOf(harness.awaitErrorEvents(taskId, Duration.ofSeconds(15)));
            assertTrue(errors.contains("Failed to parse stream offset string")
                            || errors.contains(TaskProcessorExCode_11.INIT_STREAM_OFFSET_FAILED),
                    "offsetString=" + offsetString + " 应触发 11031 解析失败，实际=" + errors);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> harness.tm().getMonitoringLogs(taskId).stream().anyMatch(log -> {
                        String s = String.valueOf(log);
                        return s.contains(TaskProcessorExCode_11.INIT_STREAM_OFFSET_FAILED)
                                || s.contains("initStreamOffsetFromString");
                    }),
                    "MonitoringLogs 应记录 11031 / initStreamOffsetFromString 异常日志");
        } finally {
            harness.stopIfRunning(taskId);
        }
    }

    private static void attachPreExistingSyncProgress(
            TaskDto task, SyncProgress.Type type, String streamOffset, Long eventTime, Long sourceTime) throws Exception {
        SyncProgress sp = new SyncProgress();
        sp.setType(type);
        sp.setSyncStage("CDC");
        sp.setStreamOffset(streamOffset);
        sp.setEventTime(eventTime);
        sp.setSourceTime(sourceTime);
        String pairKey = JSONUtil.obj2Json(List.of(TaskDtoBuilder.SOURCE_NODE_ID, TaskDtoBuilder.TARGET_NODE_ID));
        task.setAttrs(new LinkedHashMap<>(Map.of("syncProgress", new LinkedHashMap<>(Map.of(pairKey, JSONUtil.obj2Json(sp))))));
    }

    private static TaskDto buildDualSourceToMongoTask(
            String taskIdHex, String name,
            String srcAId, String srcAConnId, String tableA,
            String srcBId, String srcBConnId, String tableB,
            String tgtId, String tgtConnId) {
        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId(taskIdHex));
        taskDto.setName(name);
        taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        taskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        taskDto.setStatus(TaskDto.STATUS_WAIT_RUN);
        taskDto.setSourceId(srcAConnId);
        taskDto.setTargetId(tgtConnId);
        taskDto.setShareCdcEnable(false);
        taskDto.setEnforceShareCdc(false);
        taskDto.setIsAutoInspect(false);
        taskDto.setIsSchedule(false);
        taskDto.setIsStopOnError(true);
        taskDto.setDoubleActive(false);

        DatabaseNode srcA = new DatabaseNode();
        srcA.setId(srcAId);
        srcA.setName(srcAId);
        srcA.setConnectionId(srcAConnId);
        srcA.setTableNames(new ArrayList<>(List.of(tableA)));
        srcA.setMigrateTableSelectType("custom");

        DatabaseNode srcB = new DatabaseNode();
        srcB.setId(srcBId);
        srcB.setName(srcBId);
        srcB.setConnectionId(srcBConnId);
        srcB.setTableNames(new ArrayList<>(List.of(tableB)));
        srcB.setMigrateTableSelectType("custom");

        DatabaseNode tgt = new DatabaseNode();
        tgt.setId(tgtId);
        tgt.setName("target-mongo");
        tgt.setConnectionId(tgtConnId);

        List<Node> nodes = List.of(srcA, srcB, tgt);
        List<Edge> edges = List.of(new Edge(srcAId, tgtId), new Edge(srcBId, tgtId));
        com.tapdata.tm.commons.task.dto.Dag rawDag = new com.tapdata.tm.commons.task.dto.Dag();
        rawDag.setNodes(nodes);
        rawDag.setEdges(edges);
        taskDto.setDag(DAG.build(rawDag));
        return taskDto;
    }

    private static HazelcastTargetPdkDataNode buildTargetNodeForSnapshotTest(
            ClientMongoOperator mockOperator, ObsLogger mockLogger) {
        HazelcastTargetPdkDataNode targetNode = mock(HazelcastTargetPdkDataNode.class);
        doCallRealMethod().when(targetNode).saveToSnapshot();
        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId());
        taskDto.setName("it-snapshot-unit-verify");
        taskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        when(ctx.getTaskDto()).thenReturn(taskDto);
        ReflectionTestUtils.setField(targetNode, "dataProcessorContext", ctx);
        ReflectionTestUtils.setField(targetNode, "obsLogger", mockLogger);
        ReflectionTestUtils.setField(targetNode, "clientMongoOperator", mockOperator);
        ReflectionTestUtils.setField(targetNode, "saveSnapshotLock", new Object());
        ReflectionTestUtils.setField(targetNode, "flushOffset", new AtomicBoolean(true));
        ReflectionTestUtils.setField(targetNode, "uploadDagService", new AtomicBoolean(false));
        ReflectionTestUtils.setField(targetNode, "syncProgressMap", new ConcurrentHashMap<String, SyncProgress>());
        return targetNode;
    }

    @SuppressWarnings("unchecked")
    private static void putProgress(HazelcastTargetPdkDataNode targetNode, String key, long seq) {
        Map<String, SyncProgress> map = (Map<String, SyncProgress>) ReflectionTestUtils.getField(targetNode, "syncProgressMap");
        SyncProgress sp = new SyncProgress();
        sp.setSyncStage("CDC");
        sp.setStreamOffsetObj(new LinkedHashMap<>(Map.of("seq", seq)));
        map.put(key, sp);
    }

    private static ConnectorNode mockSourceConnectorNode(java.util.function.Consumer<Object> flushHandler) {
        ConnectorNode node = mock(ConnectorNode.class);
        ConnectorFunctions funcs = new ConnectorFunctions();
        funcs.supportFlushOffsetFunction((TapConnectorContext ctx, Object offset) -> flushHandler.accept(offset));
        when(node.getConnectorFunctions()).thenReturn(funcs);
        when(node.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));
        return node;
    }

    private static void awaitTmDecodedSeq(String taskId, long expectedSeq, Duration timeout) {
        ItAwait.awaitUntil(timeout, Duration.ofMillis(200),
                () -> Long.valueOf(expectedSeq).equals(currentTmDecodedSeq(taskId)),
                "等待 MockTM syncProgress streamOffset seq 推进至 " + expectedSeq
                        + "，当前=" + currentTmDecodedSeq(taskId));
    }

    private static Long currentTmDecodedSeq(String taskId) {
        return EngineFeatureHarness.extractFakePdkStreamSeq(harness.tm(), taskId);
    }

    private static void awaitPairTmDecodedSeq(
            String taskId, String srcNodeId, String tgtNodeId, long expectedSeq, Duration timeout) {
        ItAwait.awaitUntil(timeout, Duration.ofMillis(200),
                () -> Long.valueOf(expectedSeq).equals(currentPairTmDecodedSeq(taskId, srcNodeId, tgtNodeId)),
                "等待节点对 [" + srcNodeId + "," + tgtNodeId + "] TM streamOffset seq 推进至 " + expectedSeq
                        + "，当前=" + currentPairTmDecodedSeq(taskId, srcNodeId, tgtNodeId));
    }

    private static Long currentPairTmDecodedSeq(String taskId, String srcNodeId, String tgtNodeId) {
        return EngineFeatureHarness.extractFakePdkStreamSeq(harness.tm(), taskId, srcNodeId, tgtNodeId);
    }

    private static boolean hasFlushedSeq(List<Object> flushedOffsets, long expectedSeq) {
        for (Object o : flushedOffsets) {
            if (o instanceof Map<?, ?> m && m.get("seq") instanceof Number n && n.longValue() == expectedSeq) {
                return true;
            }
        }
        return false;
    }

    private static List<Field> mongoSimpleFields() {
        Field id = TaskFixture.field("_id", "STRING", "{\"type\":10}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10}", false, 2);
        return List.of(id, name);
    }

    private static Map<String, Object> intRow(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }
}
