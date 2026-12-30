package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.vo.ReadPartitionOptions;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.SourceStateAspect;
import io.tapdata.aspect.StreamReadFuncAspect;
import io.tapdata.engine.it.fakepdk.FakePdkConnector;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.apis.partition.ReadPartition;
import io.tapdata.pdk.apis.partition.TapPartitionFilter;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-02.3 分片读缺 GetReadPartitionsFunction 回落与缺 CountByPartitionFilterFunction 退化 MINMAX（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code ENG-02.3-01}、{@code ENG-02.3-02} 共 2 条零外库用例。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-02.3 分片读缺 GetReadPartitionsFunction 回落与缺 CountByPartitionFilterFunction 退化 MINMAX（Fake-PDK 零外库）")
class SnapshotPartitionReadFakePdkIT {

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
    @DisplayName("ENG-02.3-01 缺 GetReadPartitionsFunction 时分片节点回落普通 doSnapshot 全量读并收尾快照事件")
    void eng02_3_01_missingGetReadPartitionsFallsBackToDoSnapshotAndCompletes() throws Exception {
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("part01_fallback");
        String table = pair.table();
        for (int i = 1; i <= 12; i++) {
            pair.source().seedBatchRow(table, Stage6BSnapshotSupport.row(i, "row_" + i));
        }

        // 1. 纯全量（initial_sync）：节点实例仍为 HazelcastSourcePartitionReadDataNode，缺 GetReadPartitionsFunction 回落 doSnapshot 并发出完成事件自然完结
        String taskIdHex = harness.newObjectIdHex();
        TaskDto fullTask = TaskDtoBuilder.buildFullSyncTask(
                taskIdHex, "it-eng023-01-fallback-full",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        Stage6BSnapshotSupport.configureReadPartition(
                fullTask, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 5, 3, 2, 100, true);

        AtomicBoolean initialSyncCompletedSeen = new AtomicBoolean(false);
        AtomicReference<String> observedNodeClass = new AtomicReference<>();
        AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
        AspectObserver<SourceStateAspect> stateObs = aspect -> {
            if (aspect != null && aspect.getDataProcessorContext() != null
                    && aspect.getDataProcessorContext().getTaskDto() != null
                    && taskIdHex.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())
                    && SourceStateAspect.STATE_INITIAL_SYNC_COMPLETED == aspect.getState()) {
                initialSyncCompletedSeen.set(true);
            }
        };
        aspectManager.registerAspectObserver(SourceStateAspect.class, 1, stateObs);

        try (AutoCloseable initHook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                taskIdHex, TaskDtoBuilder.SOURCE_NODE_ID, cn -> {
                    String assoc = cn.getAssociateId();
                    if (assoc != null && assoc.contains("_" + TaskDtoBuilder.SOURCE_NODE_ID + "_")) {
                        observedNodeClass.set(assoc.substring(0, assoc.indexOf("_" + TaskDtoBuilder.SOURCE_NODE_ID + "_")));
                    }
                })) {
            List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
            String fullTaskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair.sourceSpec(), pair.targetSpec(), fullTask,
                    List.of(TaskFixture.TableModelSpec.table(table, fields)),
                    TaskDtoBuilder.SOURCE_NODE_ID, 60);

            assertEquals("HazelcastSourcePartitionReadDataNode", observedNodeClass.get(),
                    "缺 GetReadPartitionsFunction 时运行时节点实例仍应为 HazelcastSourcePartitionReadDataNode");
            pair.target().awaitTargetRowCount(table, 12, Duration.ofSeconds(30));
            for (int i = 1; i <= 12; i++) {
                assertEquals("row_" + i, pair.target().targetRow(table, i).get("name"));
            }
            assertTrue(initialSyncCompletedSeen.get(), "回落 doSnapshot 后必须完成全量并触发 STATE_INITIAL_SYNC_COMPLETED");
            assertTrue(harness.tm().getErrorEvents(fullTaskId).isEmpty());
        } finally {
            aspectManager.unregisterAspectObserver(SourceStateAspect.class, stateObs);
        }

        // 2. 全量+增量（initial_sync+cdc）：实证 HazelcastSourcePartitionReadDataNode:227-233 回落 doSnapshot 后漏调 enterCDCStageFinally()，
        // 叠加 L260 空覆写 enterCDCStage() 导致 syncStage 永久停留在 INITIAL_SYNC、后续增量事件在 handleStreamEventsReceivedDuringPartition:540 被静默丢弃
        EngineFeatureHarness.FakePdkPair cdcPair = harness.fakePdkToFakePdk("part01_fb_cdc");
        String cdcTable = cdcPair.table();
        cdcPair.source().seedBatchRow(cdcTable, Stage6BSnapshotSupport.row(1, "snap_1"));
        String cdcTaskHex = harness.newObjectIdHex();
        TaskDto cdcTask = TaskDtoBuilder.buildMigrateTask(
                cdcTaskHex, "it-eng023-01-fallback-cdc",
                cdcPair.sourceSpec().id, cdcPair.targetSpec().id, List.of(cdcTable));
        Stage6BSnapshotSupport.configureReadPartition(
                cdcTask, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 5, 2, 2, 100, true);

        AtomicBoolean cdcStreamStarted = new AtomicBoolean(false);
        AtomicBoolean sourceConsumedId2 = new AtomicBoolean(false);
        AspectObserver<StreamReadFuncAspect> streamObs = aspect -> {
            if (aspect != null && aspect.getDataProcessorContext() != null
                    && aspect.getDataProcessorContext().getTaskDto() != null
                    && cdcTaskHex.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())
                    && aspect.getState() == StreamReadFuncAspect.STATE_STREAM_STARTED) {
                cdcStreamStarted.set(true);
            }
        };
        aspectManager.registerAspectObserver(StreamReadFuncAspect.class, 1, streamObs);
        try (AutoCloseable streamHook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                cdcTaskHex, TaskDtoBuilder.SOURCE_NODE_ID, cn -> {
                    var origStream = cn.getConnectorFunctions().getStreamReadFunction();
                    cn.getConnectorFunctions().supportStreamRead((ctx, tables, offset, bs, consumer) -> {
                        var wrappedConsumer = io.tapdata.pdk.apis.consumer.StreamReadConsumer.create((events, off) -> {
                            consumer.accept(events, off);
                            if (events != null) {
                                for (var ev : events) {
                                    if (ev instanceof TapInsertRecordEvent ins && ins.getAfter() != null
                                            && Integer.valueOf(2).equals(ins.getAfter().get("id"))) {
                                        sourceConsumedId2.set(true);
                                    }
                                }
                            }
                        }).stateListener((from, to) -> {
                            if (to == io.tapdata.pdk.apis.consumer.StreamReadConsumer.STATE_STREAM_READ_STARTED) {
                                consumer.streamReadStarted();
                            } else if (to == io.tapdata.pdk.apis.consumer.StreamReadConsumer.STATE_STREAM_READ_ENDED) {
                                consumer.streamReadEnded();
                            }
                        });
                        origStream.streamRead(ctx, tables, offset, bs, wrappedConsumer);
                    });
                })) {
            String cdcTaskId = Stage6BSnapshotSupport.prepareAndSubmit(
                    harness, cdcPair.sourceSpec(), cdcPair.targetSpec(), cdcTask,
                    List.of(TaskFixture.TableModelSpec.table(cdcTable, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))),
                    TaskDtoBuilder.SOURCE_NODE_ID);
            try {
                cdcPair.target().awaitTargetRowCount(cdcTable, 1, Duration.ofSeconds(30));
                EngineRedLineAssertions.assertNodeRuntimeClass(
                        cdcTaskId, TaskDtoBuilder.SOURCE_NODE_ID, "HazelcastSourcePartitionReadDataNode");
                ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(100),
                        cdcStreamStarted::get, "源端 streamRead 必须已启动进入监听态");

                cdcPair.source().emitInsert(cdcTable, Stage6BSnapshotSupport.row(2, "cdc_after_fallback"));
                // 先在 XFAIL 包装外证明源端 streamRead 确实已消费 id=2 且任务仍在 running、无任何 errorEvents（排除未消费或慢消费干扰）
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                        sourceConsumedId2::get, "源端 streamRead 必须消费到已注入的增量事件 id=2");
                assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(cdcTaskId),
                        "消费增量事件后任务必须保持 running");
                assertTrue(harness.tm().getErrorEvents(cdcTaskId).isEmpty(),
                        "消费增量事件期间任务不得存在任何其他错误");

                ItAssertions.expectKnownDefectAssertion(
                        "tapdata/tapdata-baseit#118/ENG-DEF-TBD-6B-08",
                        "HazelcastSourcePartitionReadDataNode#handleBatchReadForTables:227-233 缺 GetReadPartitionsFunction 回落 doSnapshot 后漏调 enterCDCStageFinally() 且 L260 空覆写 enterCDCStage()，导致永不切入 CDC 且增量事件被静默丢弃",
                        "回落 doSnapshot 后应切入 CDC 并将增量 id=2 同步落库",
                        () -> ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(200),
                                () -> cdcPair.target().targetRow(cdcTable, 2) != null
                                        && "cdc_after_fallback".equals(cdcPair.target().targetRow(cdcTable, 2).get("name")),
                                "回落 doSnapshot 后应切入 CDC 并将增量 id=2 同步落库"));
            } finally {
                harness.stopCleanly(cdcTaskId);
            }
        } finally {
            aspectManager.unregisterAspectObserver(StreamReadFuncAspect.class, streamObs);
        }
    }

    @Test
    @DisplayName("ENG-02.3-02 缺 CountByPartitionFilterFunction 时 SPLIT_TYPE_BY_COUNT 静默改为 SPLIT_TYPE_BY_MINMAX")
    void eng02_3_02_missingCountByPartitionFilterSilentlyRewritesSplitTypeToMinMax() throws Exception {
        String prevDisabled = System.getProperty(FakePdkConnector.DISABLED_CAPS_PROP);
        System.setProperty(FakePdkConnector.DISABLED_CAPS_PROP, "countByPartitionFilter");
        try {
            EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("part02_rewrite");
            String table = pair.table();
            for (int i = 1; i <= 20; i++) {
                pair.source().seedBatchRow(table, Stage6BSnapshotSupport.row(i, "v_" + i));
            }

            String taskIdHex = harness.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    taskIdHex, "it-eng023-02-count-to-minmax",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6BSnapshotSupport.configureReadPartition(
                    task, true, ReadPartitionOptions.SPLIT_TYPE_BY_COUNT, 5, 2, 2, 100, false);

            AtomicInteger observedSplitType = new AtomicInteger(-1);
            AtomicInteger partitionCallbackCount = new AtomicInteger(0);
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                    taskIdHex, TaskDtoBuilder.SOURCE_NODE_ID, cn ->
                            cn.getConnectorFunctions().supportGetReadPartitionsFunction((ctx, tapTable, opts) -> {
                                observedSplitType.set(opts.getSplitType());
                                partitionCallbackCount.incrementAndGet();
                                opts.getConsumer().accept(ReadPartition.create()
                                        .id(tapTable.getId() + "_p0")
                                        .partitionFilter(TapPartitionFilter.create().rightBoundary(QueryOperator.lt("id", 11))));
                                opts.getConsumer().accept(ReadPartition.create()
                                        .id(tapTable.getId() + "_p1")
                                        .partitionFilter(TapPartitionFilter.create().leftBoundary(QueryOperator.gte("id", 11))));
                                if (opts.getCompletedRunnable() != null) {
                                    opts.getCompletedRunnable().run();
                                }
                            }))) {
                List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
                String taskId = harness.prepareAndStartCdc(pair, task, fields);
                try {
                    EngineRedLineAssertions.assertNodeRuntimeClass(
                            taskId, TaskDtoBuilder.SOURCE_NODE_ID, "HazelcastSourcePartitionReadDataNode");
                    pair.target().awaitTargetRowCount(table, 20, Duration.ofSeconds(30));

                    assertEquals(1, partitionCallbackCount.get(), "必须进入 GetReadPartitionsFunction 执行真实分片读");
                    assertEquals(ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, observedSplitType.get(),
                            "缺 CountByPartitionFilterFunction 时 splitType 必须被改写为 SPLIT_TYPE_BY_MINMAX(10)");
                    assertTrue(pair.source().capturedInspectCalls("batchCount").isEmpty(),
                            "改写为 MINMAX 后不应执行 doCount/batchCount");
                    for (int i = 1; i <= 20; i++) {
                        assertEquals("v_" + i, pair.target().targetRow(table, i).get("name"));
                    }
                    assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
                } finally {
                    harness.stopCleanly(taskId);
                }
            }
        } finally {
            if (prevDisabled == null) {
                System.clearProperty(FakePdkConnector.DISABLED_CAPS_PROP);
            } else {
                System.setProperty(FakePdkConnector.DISABLED_CAPS_PROP, prevDisabled);
            }
        }
    }
}
