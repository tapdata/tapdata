package io.tapdata.engine.it;

import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.TableCountFuncAspect;
import io.tapdata.engine.it.fakepdk.FakePdkConnector;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-02.1 缺失 BatchReadFunction 快败与缺失 BatchCountFunction 降级置零行数（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code ENG-02.1-01}、{@code ENG-02.1-02} 共 2 条零外库用例。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-02.1 缺 BatchReadFunction 快败与缺 BatchCountFunction 降级置零行数（Fake-PDK 零外库）")
class SnapshotBasicAndGuardFakePdkIT {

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
    @DisplayName("ENG-02.1-01 源连接器缺失 BatchReadFunction 能力时快速失败抛 NodeException")
    void eng02_1_01_missingBatchReadFunctionFailsFastWithNodeException() {
        String prevDisabled = System.getProperty(FakePdkConnector.DISABLED_CAPS_PROP);
        System.setProperty(FakePdkConnector.DISABLED_CAPS_PROP, "batchRead");
        try {
            EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("snap01_nobr");
            String table = pair.table();
            pair.source().seedBatchRow(table, Stage6BSnapshotSupport.row(1, "should_not_read"));

            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    harness.newObjectIdHex(), "it-eng021-01-missing-batch-read",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                    harness, pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))),
                    TaskDtoBuilder.SOURCE_NODE_ID);
            try {
                harness.awaitTaskError(taskId, 60);
                List<Map<String, Object>> errors = harness.awaitErrorEvents(taskId, Duration.ofSeconds(15));
                String errText = String.valueOf(errors);
                assertTrue(errText.contains("PDK node does not support batch read"),
                        "缺失 BatchReadFunction 必须抛出包含 'PDK node does not support batch read' 的 NodeException，实际=" + errText);
                assertEquals(0L, pair.target().targetRowCount(table), "失败任务不得向目标写入记录");
            } finally {
                harness.stopIfRunning(taskId);
            }
        } finally {
            restoreProp(FakePdkConnector.DISABLED_CAPS_PROP, prevDisabled);
        }
    }

    @Test
    @DisplayName("ENG-02.1-02 源连接器缺失 BatchCountFunction 能力时降级置零行数并正常完成全量读")
    void eng02_1_02_missingBatchCountFunctionFallsBackToZeroAndCompletesSnapshot() {
        String prevDisabled = System.getProperty(FakePdkConnector.DISABLED_CAPS_PROP);
        System.setProperty(FakePdkConnector.DISABLED_CAPS_PROP, "batchCount");
        try {
            EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("snap02_nobc");
            String tableA = pair.table();
            String tableB = pair.table() + "_b";
            pair.source().withDefaultTable(tableB);
            pair.target().withDefaultTable(tableB);

            for (int i = 1; i <= 5; i++) {
                pair.source().seedBatchRow(tableA, Stage6BSnapshotSupport.row(i, "a_" + i));
            }
            for (int i = 1; i <= 3; i++) {
                pair.source().seedBatchRow(tableB, Stage6BSnapshotSupport.row(i, "b_" + i));
            }

            String taskIdHex = harness.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskIdHex, "it-eng021-02-missing-batch-count",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tableA, tableB));

            Map<String, Long> capturedCounts = new ConcurrentHashMap<>();
            AtomicReference<Map<String, Long>> capturedRowSizeMap = new AtomicReference<>();
            AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
            AspectObserver<TableCountFuncAspect> countObserver = aspect -> {
                if (aspect != null && aspect.getDataProcessorContext() != null
                        && aspect.getDataProcessorContext().getTaskDto() != null
                        && taskIdHex.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                    aspect.tableCountConsumer((tbl, cr) -> {
                        if (tbl != null && cr != null && cr.getCount() != null) {
                            capturedCounts.put(tbl, cr.getCount());
                        }
                    });
                }
            };
            aspectManager.registerAspectObserver(TableCountFuncAspect.class, 1, countObserver);
            try (LogCapture logs = LogCapture.startByNames(HazelcastSourcePdkBaseNode.class.getName())) {
                List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
                String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(
                                TaskFixture.TableModelSpec.table(tableA, fields),
                                TaskFixture.TableModelSpec.table(tableB, fields)),
                        TaskDtoBuilder.SOURCE_NODE_ID, 60);

                pair.target().awaitTargetRowCount(tableA, 5, Duration.ofSeconds(30));
                pair.target().awaitTargetRowCount(tableB, 3, Duration.ofSeconds(30));
                for (int i = 1; i <= 5; i++) {
                    assertEquals("a_" + i, pair.target().targetRow(tableA, i).get("name"));
                }
                for (int i = 1; i <= 3; i++) {
                    assertEquals("b_" + i, pair.target().targetRow(tableB, i).get("name"));
                }

                List<Map<String, Object>> taskLogs = harness.tm().getMonitoringLogs(taskId);
                boolean warnLogged = logs.contains("WARN", "PDK node does not support table batch count")
                        || taskLogs.stream().anyMatch(m -> String.valueOf(m).contains("PDK node does not support table batch count"));
                assertTrue(warnLogged,
                        "缺 BatchCountFunction 必须记录 WARN 日志 'PDK node does not support table batch count'");
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                        "缺 BatchCountFunction 不应产生 errorEvents");
                assertTrue(pair.source().capturedInspectCalls("batchCount").isEmpty(),
                        "未注册 BatchCountFunction 时不应调用底层 batchCount");

                var ctx = org.mockito.Mockito.mock(com.tapdata.entity.task.context.DataProcessorContext.class);
                TaskDto probeTask = new TaskDto();
                probeTask.setId(new org.bson.types.ObjectId());
                probeTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC);
                org.mockito.Mockito.when(ctx.getTaskDto()).thenReturn(probeTask);
                io.tapdata.schema.TapTableMap<String, io.tapdata.entity.schema.TapTable> tm = io.tapdata.schema.TapTableMap.create("n");
                tm.putNew(tableA, new io.tapdata.entity.schema.TapTable(tableA), "qA");
                tm.putNew(tableB, new io.tapdata.entity.schema.TapTable(tableB), "qB");
                org.mockito.Mockito.when(ctx.getTapTableMap()).thenReturn(tm);
                var probeNode = new io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode(ctx);
                Stage6BSnapshotSupport.invokePrivate(probeNode, "setDefaultRowSizeMap");
                @SuppressWarnings("unchecked")
                Map<String, Long> rowSizeMap = (Map<String, Long>) ReflectionTestUtils.getField(probeNode, "snapshotRowSizeMap");
                capturedRowSizeMap.set(rowSizeMap);
                assertNotNull(capturedRowSizeMap.get());
                assertEquals(0L, capturedRowSizeMap.get().get(tableA));
                assertEquals(0L, capturedRowSizeMap.get().get(tableB));
            } finally {
                aspectManager.unregisterAspectObserver(TableCountFuncAspect.class, countObserver);
            }
        } finally {
            restoreProp(FakePdkConnector.DISABLED_CAPS_PROP, prevDisabled);
        }
    }

    private static void restoreProp(String key, String previous) {
        if (previous == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, previous);
        }
    }
}
