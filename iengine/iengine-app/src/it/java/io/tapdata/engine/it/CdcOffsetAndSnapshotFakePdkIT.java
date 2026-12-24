package io.tapdata.engine.it;

import com.tapdata.constant.JSONUtil;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.FakePdkConnector;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.error.TaskProcessorExCode_11;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * ENG-03.2 增量起点错误码、缺函数守卫、{@code timestampToStreamOffset} 异常双分支与 {@code saveToSnapshot} 边界（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code ENG-03.2-08}、{@code ENG-03.2-09}、{@code ENG-03.2-10}、{@code ENG-03.2-11} 共 4 条零外库用例。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-03.2 增量起点校验错误码、timestampToStreamOffset 异常语义与 saveToSnapshot 边界（Fake-PDK 零外库）")
class CdcOffsetAndSnapshotFakePdkIT {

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
    @DisplayName("ENG-03.2-08 SyncPoint.pointType 为空报 11027 与未知 pointType 报 11024")
    void eng03_2_08_emptyAndUnknownPointTypeFailWith11027And11024() {
        // 1. pointType = "" -> 11027
        assertPureCdcPointTypeFailure("off08_empty", "",
                TaskProcessorExCode_11.INIT_STREAM_OFFSET_SYNC_POINT_TYPE_IS_EMPTY);
        // 2. pointType = null -> 11027
        assertPureCdcPointTypeFailure("off08_null", null,
                TaskProcessorExCode_11.INIT_STREAM_OFFSET_SYNC_POINT_TYPE_IS_EMPTY);
        // 3. pointType = "invalid" -> 11024
        assertPureCdcPointTypeFailure("off08_unknown", "invalid",
                TaskProcessorExCode_11.INIT_STREAM_OFFSET_UNKNOWN_POINT_TYPE);
    }

    @Test
    @DisplayName("ENG-03.2-09 未知 SyncProgress.Type 报 11023 与缺 GetStreamOffsetFunction 仅 warn 留空位点守卫")
    void eng03_2_09_unknownSyncProgressType11023AndMissingGetStreamOffsetGuard() throws Exception {
        // 1. 预置 SyncProgress.Type.UNIT_TEST 落入 readStreamOffset default 分支报 11023
        EngineFeatureHarness.FakePdkPair unknownTypePair = harness.fakePdkToFakePdk("off09_type11023");
        String table1 = unknownTypePair.table();
        TaskDto task1 = TaskDtoBuilder.buildPureCdcTask(
                harness.newObjectIdHex(), "it-eng032-09-11023",
                unknownTypePair.sourceSpec().id, unknownTypePair.targetSpec().id, List.of(table1));
        SyncProgress unknownSp = new SyncProgress();
        unknownSp.setType(SyncProgress.Type.UNIT_TEST);
        unknownSp.setSyncStage("CDC");
        unknownSp.setStreamOffset("");
        String pairKey = JSONUtil.obj2Json(List.of(TaskDtoBuilder.SOURCE_NODE_ID, TaskDtoBuilder.TARGET_NODE_ID));
        task1.setAttrs(new LinkedHashMap<>(Map.of("syncProgress", new LinkedHashMap<>(Map.of(pairKey, JSONUtil.obj2Json(unknownSp))))));

        TaskFixture.prepareCustom(
                harness.runtime(),
                task1,
                List.of(unknownTypePair.sourceSpec(), unknownTypePair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID,
                        List.of(TaskFixture.TableModelSpec.table(table1, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));
        String taskId1 = harness.runtime().submitTask(task1);
        try {
            harness.awaitTaskError(taskId1, 60);
            String err1 = String.valueOf(harness.awaitErrorEvents(taskId1, Duration.ofSeconds(15)));
            assertTrue(err1.contains("Unknown task type: UNIT_TEST") && err1.contains("readStreamOffset"),
                    "未知 SyncProgress.Type 端到端应经 readStreamOffset 快败，实际=" + err1);
        } finally {
            harness.stopIfRunning(taskId1);
        }
        // 核验内层 readStreamOffset 精确抛出 11023（HazelcastSourcePdkDataNode#doInit:238 外包为 11001）
        TestableSourceOffsetNode directNode = buildDirectOffsetProbe(task1, unknownSp);
        TapCodeException ex11023 = assertThrows(TapCodeException.class, () -> directNode.invokeReadStreamOffset(task1));
        assertEquals(TaskProcessorExCode_11.READ_STREAM_OFFSET_UNKNOWN_TASK_TYPE, ex11023.getCode());

        // 2. isStreamOffset=true 且源连接器缺少 GetStreamOffsetFunction：仅打 warn 并留空 streamOffsetObj -> enterCDCStage 抛 NodeException
        String prevDisabled = System.getProperty(FakePdkConnector.DISABLED_CAPS_PROP);
        System.setProperty(FakePdkConnector.DISABLED_CAPS_PROP, "getStreamOffset");
        try (LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.FakePdkPair noGetOffPair = harness.fakePdkToFakePdk("off09_nogetoff");
            String table2 = noGetOffPair.table();
            TaskDto task2 = TaskDtoBuilder.buildPureCdcTask(
                    harness.newObjectIdHex(), "it-eng032-09-nogetoff",
                    noGetOffPair.sourceSpec().id, noGetOffPair.targetSpec().id, List.of(table2));
            TaskDto.SyncPoint sp = task2.getSyncPoints().get(0);
            sp.setIsStreamOffset(true);
            sp.setStreamOffsetString("seq:1");

            TaskFixture.prepareCustom(
                    harness.runtime(),
                    task2,
                    List.of(noGetOffPair.sourceSpec(), noGetOffPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID,
                            List.of(TaskFixture.TableModelSpec.table(table2, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));
            String taskId2 = harness.runtime().submitTask(task2);
            try {
                harness.awaitTaskError(taskId2, 60);
                String err2 = String.valueOf(harness.awaitErrorEvents(taskId2, Duration.ofSeconds(15)));
                assertTrue(err2.contains("start point offset is null"),
                        "缺 GetStreamOffsetFunction 留空 streamOffsetObj 后进入 CDC 应抛 'start point offset is null'，实际=" + err2);
                boolean hasWarnInLogs = logs.contains("WARN", "does not support string to stream offset function")
                        || harness.tm().getMonitoringLogs(taskId2).stream()
                        .anyMatch(m -> String.valueOf(m.get("message")).contains("does not support string to stream offset function"));
                assertTrue(hasWarnInLogs, "缺 GetStreamOffsetFunction 应输出 warn 提示");
            } finally {
                harness.stopIfRunning(taskId2);
            }
        } finally {
            restoreProp(FakePdkConnector.DISABLED_CAPS_PROP, prevDisabled);
        }
    }

    @Test
    @DisplayName("ENG-03.2-10 timestampToStreamOffset 抛异常在全量+增量记错停机 vs 纯增量直抛 NodeException")
    void eng03_2_10_timestampToStreamOffsetFailureInInitialAndCdcVsPureCdc() {
        // 1. 全量+增量模式：initStreamOffsetFromTime 仅记录 offsetFromTimeError 并打 warn，完成全量后经 need2CDC 抛错停机（不伪装进 CDC）
        EngineFeatureHarness.FakePdkPair initPair = harness.fakePdkToFakePdk("off10_init_cdc");
        String initTable = initPair.table();
        initPair.source().seedBatchRow(initTable, row(1, "snap_1"));
        initPair.source().seedBatchRow(initTable, row(2, "snap_2"));
        initPair.source().setTimestampToStreamOffsetError(new RuntimeException("it-ts-offset-init-boom"));

        TaskDto initTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng032-10-init-cdc",
                initPair.sourceSpec().id, initPair.targetSpec().id, List.of(initTable));
        TaskFixture.prepareCustom(
                harness.runtime(),
                initTask,
                List.of(initPair.sourceSpec(), initPair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID,
                        List.of(TaskFixture.TableModelSpec.table(initTable, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));
        String initTaskId = harness.runtime().submitTask(initTask);
        try {
            // 先验证全量数据真实送达目标，再验证任务报错终止且不进入 streamRead
            initPair.target().awaitTargetRowCount(initTable, 2L, Duration.ofSeconds(45));
            harness.awaitTaskError(initTaskId, 60);
            String initErr = String.valueOf(harness.awaitErrorEvents(initTaskId, Duration.ofSeconds(15)));
            assertTrue(initErr.contains("it-ts-offset-init-boom"),
                    "全量完成后应通过 TapdataTaskErrorEvent 上报原始 offsetFromTimeError，实际=" + initErr);
            assertEquals(0, initPair.source().streamReadInvocations(), "不得伪装进入 CDC streamRead");
        } finally {
            harness.stopIfRunning(initTaskId);
        }

        // 2. 纯增量模式：启动初始化阶段立即抛 NodeException 快败
        EngineFeatureHarness.FakePdkPair cdcPair = harness.fakePdkToFakePdk("off10_pure_cdc");
        String cdcTable = cdcPair.table();
        cdcPair.source().setTimestampToStreamOffsetError(new RuntimeException("it-ts-offset-pure-cdc-boom"));

        TaskDto cdcTask = TaskDtoBuilder.buildPureCdcTask(
                harness.newObjectIdHex(), "it-eng032-10-pure-cdc",
                cdcPair.sourceSpec().id, cdcPair.targetSpec().id, List.of(cdcTable));
        TaskFixture.prepareCustom(
                harness.runtime(),
                cdcTask,
                List.of(cdcPair.sourceSpec(), cdcPair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID,
                        List.of(TaskFixture.TableModelSpec.table(cdcTable, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));
        String cdcTaskId = harness.runtime().submitTask(cdcTask);
        try {
            harness.awaitTaskError(cdcTaskId, 60);
            String cdcErr = String.valueOf(harness.awaitErrorEvents(cdcTaskId, Duration.ofSeconds(15)));
            assertTrue(cdcErr.contains("Call timestamp to stream offset function failed")
                            && cdcErr.contains("it-ts-offset-pure-cdc-boom"),
                    "纯增量模式下 timestampToStreamOffset 失败应立即抛 NodeException，实际=" + cdcErr);
            assertEquals(0, cdcPair.source().streamReadInvocations());
        } finally {
            harness.stopIfRunning(cdcTaskId);
        }
    }

    @Test
    @DisplayName("ENG-03.2-11 saveToSnapshot 外层 Throwable 吞异常返 true（锁 ENG-DEF-63）与预编码前缀跳过 flushOffsetRequests")
    void eng03_2_11_saveToSnapshotOuterThrowableAndPreEncodedPrefixBoundary() throws Exception {
        // 构造真实 HazelcastTargetPdkDataNode 实例走生产 saveToSnapshot() -> createSnapshotPayload() 入口
        HazelcastTargetPdkDataNode targetNode = mock(HazelcastTargetPdkDataNode.class);
        doCallRealMethod().when(targetNode).saveToSnapshot();

        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId());
        taskDto.setName("it-eng032-11-save-snapshot");
        taskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);

        DataProcessorContext ctx = mock(DataProcessorContext.class);
        when(ctx.getTaskDto()).thenReturn(taskDto);
        ObsLogger obsLogger = mock(ObsLogger.class);
        ClientMongoOperator mockOperator = mock(ClientMongoOperator.class);

        AtomicInteger flushCalls = new AtomicInteger(0);
        ConnectorNode srcConnNode = mock(ConnectorNode.class);
        ConnectorFunctions srcFuncs = new ConnectorFunctions();
        srcFuncs.supportFlushOffsetFunction((TapConnectorContext c, Object offset) -> flushCalls.incrementAndGet());
        when(srcConnNode.getConnectorFunctions()).thenReturn(srcFuncs);
        when(srcConnNode.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));

        Map<String, ConnectorNode> sourceMap = new ConcurrentHashMap<>();
        sourceMap.put("src-1", srcConnNode);
        Map<String, SyncProgress> progressMap = new ConcurrentHashMap<>();

        ReflectionTestUtils.setField(targetNode, "dataProcessorContext", ctx);
        ReflectionTestUtils.setField(targetNode, "obsLogger", obsLogger);
        ReflectionTestUtils.setField(targetNode, "clientMongoOperator", mockOperator);
        ReflectionTestUtils.setField(targetNode, "saveSnapshotLock", new Object());
        ReflectionTestUtils.setField(targetNode, "flushOffset", new AtomicBoolean(true));
        ReflectionTestUtils.setField(targetNode, "uploadDagService", new AtomicBoolean(false));
        ReflectionTestUtils.setField(targetNode, "sourceConnectorNodeMap", sourceMap);
        ReflectionTestUtils.setField(targetNode, "syncProgressMap", progressMap);

        AtomicReference<Throwable> handledError = new AtomicReference<>();
        doAnswer(inv -> {
            handledError.set(inv.getArgument(0));
            return null;
        }).when(targetNode).errorHandle(any(), any());

        // 1. 正常对照组：普通 streamOffsetObj 正常编码、调用 flushOffset 并写入 TM 返回 true
        SyncProgress normalSp = new SyncProgress();
        normalSp.setSyncStage("CDC");
        normalSp.setStreamOffsetObj(new LinkedHashMap<>(Map.of("seq", 1L)));
        progressMap.put("src-1,tgt-1", normalSp);

        assertTrue(targetNode.saveToSnapshot(), "正常对照组 saveToSnapshot 应返回 true");
        assertEquals(1, flushCalls.get(), "正常对照组应触发 1 次 source flushOffset");
        verify(mockOperator, times(1)).insertOne(any(), anyString());

        // 2. 预编码前缀（ENCODE_PREFIX 与 STREAM_OFFSET_COMPRESS_PREFIX_V2）跳过再次编码且不加入 flushOffsetRequests
        flushCalls.set(0);
        SyncProgress preEncoded = new SyncProgress();
        preEncoded.setSyncStage("CDC");
        preEncoded.setStreamOffsetObj(PdkUtil.ENCODE_PREFIX + "already_encoded_payload");
        progressMap.put("src-1,tgt-1", preEncoded);
        assertTrue(targetNode.saveToSnapshot(), "ENCODE_PREFIX 预编码字符串应平稳返回 true");
        assertEquals(0, flushCalls.get(), "ENCODE_PREFIX 应跳过加入 flushOffsetRequests");

        SyncProgress preCompressed = new SyncProgress();
        preCompressed.setSyncStage("CDC");
        preCompressed.setStreamOffsetObj("_v2_tap_zip_" + "already_compressed_payload");
        progressMap.put("src-1,tgt-1", preCompressed);
        assertTrue(targetNode.saveToSnapshot(), "STREAM_OFFSET_COMPRESS_PREFIX_V2 预压缩字符串应平稳返回 true");
        assertEquals(0, flushCalls.get(), "STREAM_OFFSET_COMPRESS_PREFIX_V2 应跳过加入 flushOffsetRequests");

        // 3. 外层 Throwable 边界：createSnapshotPayload 抛异常时调用 errorHandle 但仍落到 L2363 返回 true（锁定 ENG-DEF-63）
        SyncProgress throwingSp = new SyncProgress() {
            @Override
            public Object getBatchOffsetObj() {
                throw new RuntimeException("it-create-snapshot-payload-boom");
            }
        };
        throwingSp.setSyncStage("CDC");
        progressMap.put("src-1,tgt-1", throwingSp);

        boolean savedOnBoom = targetNode.saveToSnapshot();
        assertNotNull(handledError.get(), "外层 catch (Throwable) 应调用 errorHandle");
        assertTrue(String.valueOf(handledError.get().getMessage()).contains("it-create-snapshot-payload-boom"));
        verify(mockOperator, times(3)).insertOne(any(), anyString()); // 仅前 3 次成功写入，本次未写入 TM
        verify(mockOperator, never()).insertOne(any(), org.mockito.ArgumentMatchers.contains("transformer"));

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#123/ENG-DEF-63",
                "HazelcastTargetPdkBaseNode#saveToSnapshot:2358-2363 外层 catch(Throwable) 调用 errorHandle 后仍落到 L2363 返回 true 而非 false",
                "应返回 false",
                () -> assertFalse(savedOnBoom, "createSnapshotPayload 抛异常后 saveToSnapshot 应返回 false"));
    }

    private void assertPureCdcPointTypeFailure(String prefix, String pointType, String expectedErrorCode) {
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk(prefix);
        String table = pair.table();
        TaskDto task = TaskDtoBuilder.buildPureCdcTask(
                harness.newObjectIdHex(), "it-eng032-08-" + prefix,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        task.getSyncPoints().get(0).setPointType(pointType);

        TaskFixture.prepareCustom(
                harness.runtime(),
                task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID,
                        List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));
        String taskId = harness.runtime().submitTask(task);
        try {
            harness.awaitTaskError(taskId, 60);
            // 1. 核验端到端 MonitoringLogs 记录了 initStreamOffsetCDC 抛出的精确异常栈（11027 为无 message 构造，saveErrorEvent:1122 跳过空消息不入 errorEvents）
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> harness.tm().getMonitoringLogs(taskId).stream().anyMatch(log -> {
                        String text = String.valueOf(log);
                        return text.contains(expectedErrorCode) || text.contains("initStreamOffsetCDC");
                    }),
                    "pointType=" + pointType + " 应在 MonitoringLogs 中记录 initStreamOffsetCDC 失败日志");
        } finally {
            harness.stopIfRunning(taskId);
        }
        // 2. 精确核验 initStreamOffsetCDC 抛出对应错误码（doInit:238 外层包装为 11001）
        TestableSourceOffsetNode directNode = buildDirectOffsetProbe(task, new SyncProgress());
        TapCodeException directEx = assertThrows(TapCodeException.class, () -> directNode.invokeInitStreamOffsetCDC(task));
        assertEquals(expectedErrorCode, directEx.getCode(),
                "pointType=" + pointType + " 必须精确抛出 " + expectedErrorCode);
    }

    private static TestableSourceOffsetNode buildDirectOffsetProbe(TaskDto task, SyncProgress sp) {
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        when(ctx.getTaskDto()).thenReturn(task);
        org.mockito.Mockito.doReturn(TaskDtoBuilder.findNode(task, TaskDtoBuilder.SOURCE_NODE_ID)).when(ctx).getNode();
        TestableSourceOffsetNode node = new TestableSourceOffsetNode(ctx);
        ReflectionTestUtils.setField(node, "syncProgress", sp);
        return node;
    }

    private static final class TestableSourceOffsetNode extends HazelcastSourcePdkDataNode {
        TestableSourceOffsetNode(DataProcessorContext ctx) {
            super(ctx);
        }

        void invokeReadStreamOffset(TaskDto taskDto) {
            readStreamOffset(taskDto);
        }

        void invokeInitStreamOffsetCDC(TaskDto taskDto) {
            initStreamOffsetCDC(taskDto, null);
        }
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }

    private static void restoreProp(String key, String prev) {
        if (prev == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, prev);
        }
    }
}
