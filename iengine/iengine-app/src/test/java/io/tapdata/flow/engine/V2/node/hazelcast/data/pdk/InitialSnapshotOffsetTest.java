package io.tapdata.flow.engine.V2.node.hazelcast.data.pdk;

import com.tapdata.entity.SyncStage;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.TapdataHeartbeatEvent;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.dataflow.batch.BatchOffset;
import com.tapdata.entity.dataflow.batch.BatchOffsetUtil;
import com.tapdata.entity.task.context.ProcessorBaseContext;
import com.tapdata.tm.commons.dag.Node;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.PartitionTableOffset;
import io.tapdata.flow.engine.V2.util.SyncTypeEnum;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.source.TimestampToStreamOffsetFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class InitialSnapshotOffsetTest {
    private HazelcastTargetPdkBaseNode target() {
        var target = mock(HazelcastTargetPdkBaseNode.class, CALLS_REAL_METHODS);
        var context = mock(ProcessorBaseContext.class);
        var node = mock(Node.class);
        doReturn("target").when(node).getId();
        doReturn(node).when(context).getNode();
        ReflectionTestUtils.setField(target, "processorBaseContext", context);
        ReflectionTestUtils.setField(target, "saveSnapshotLock", new Object());
        ReflectionTestUtils.setField(target, "flushOffset", new AtomicBoolean());
        ReflectionTestUtils.setField(target, "fromConcurrentProcessor", ThreadLocal.withInitial(() -> false));
        var connector = mock(ConnectorNode.class);
        doReturn(mock(ConnectorFunctions.class)).when(connector).getConnectorFunctions();
        doReturn(connector).when(target).getConnectorNode();
        target.syncProgressMap = new HashMap<>();
        target.offsetCallbackEnable = true;
        doNothing().when(target).handleAspectWithSyncStage(any());
        doReturn(true).when(target).saveToSnapshot();
        return target;
    }

    private TapdataHeartbeatEvent startup(long offset) {
        var event = TapdataHeartbeatEvent.create(1L, offset, List.of("source"));
        event.setSyncStage(SyncStage.INITIAL_SYNC);
        return event;
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void savesStartupBeforeAnyRowsAndIgnoresDuplicateWatermark(boolean callback) {
        var target = target();
        target.offsetCallbackEnable = callback;
        target.handleTapdataEvent(List.of(), List.of(), new AtomicReference<>(),
                new AtomicBoolean(), List.of(), startup(1000L));
        verify(target).saveToSnapshot();
        target.flushSyncProgressMap(startup(4000L));
        var saved = target.syncProgressMap.get("source,target");
        assertEquals(1000L, saved.getStreamOffsetObj());
        assertEquals("INITIAL_SYNC", saved.getSyncStage());
        assertEquals(1L, saved.getEventTime());
        assertEquals(1L, saved.getSourceTime());
        assertEquals(2L, saved.getEventSerialNo());
        assertEquals(SyncProgress.Type.NORMAL, saved.getType());
        assertTrue(BatchOffsetUtil.getAllTableBatchOffsetInfo(saved).isEmpty());
        verify(target).saveToSnapshot();
        verify(target, never()).getConnectorNode();
    }

    @Test
    void startupOnlyAdvancesMetadataOnce() {
        var target = target();
        var progress = new SyncProgress();
        progress.setEventSerialNo(12L);
        target.syncProgressMap.put("source,target", progress);
        var event = startup(1000L);
        event.setType(SyncProgress.Type.LOG_COLLECTOR);
        event.setSourceTime(12L);
        target.flushSyncProgressMap(event);
        target.flushSyncProgressMap(startup(4000L));
        assertEquals(13L, progress.getEventSerialNo());
        assertEquals(12L, progress.getEventTime());
        assertEquals(12L, progress.getSourceTime());
        assertEquals(SyncProgress.Type.LOG_COLLECTOR, progress.getType());
    }

    @Test
    void keepsExistingMetadataWhenStartupHasNoTimestampOrType() {
        var target = target();
        var progress = new SyncProgress();
        progress.setEventSerialNo(null);
        progress.setType(SyncProgress.Type.SHARE_CDC);
        progress.setSourceTime(2L);
        progress.setEventTime(3L);
        target.syncProgressMap.put("source,target", progress);
        var event = startup(1000L);
        event.setSourceTime(null);
        event.setType(null);
        target.flushSyncProgressMap(event);
        assertEquals(1L, progress.getEventSerialNo());
        assertEquals(2L, progress.getSourceTime());
        assertEquals(3L, progress.getEventTime());
        assertEquals(SyncProgress.Type.SHARE_CDC, progress.getType());
    }

    @Test
    void preservesEncodedOffsetAndCompletedTables() {
        var target = target();
        var saved = new SyncProgress();
        saved.setStreamOffset("existing");
        BatchOffsetUtil.updateBatchOffset(saved, "A", null, "OVER");
        target.syncProgressMap.put("source,target", saved);
        target.flushSyncProgressMap(startup(4000L));
        assertNull(saved.getStreamOffsetObj());
        assertEquals("existing", saved.getStreamOffset());
        assertTrue(BatchOffsetUtil.batchIsOverOfTable(saved, "A"));
        verify(target, never()).saveToSnapshot();
    }

    @Test
    void cdcStillRequiresTargetConfirmation() {
        var target = target();
        target.flushSyncProgressMap(startup(1000L));
        var saved = target.syncProgressMap.get("source,target");
        assertNotNull(saved);
        var cdc = new TapdataEvent();
        cdc.setNodeIds(List.of("source"));
        cdc.setSyncStage(SyncStage.CDC);
        cdc.setSourceTime(2L);
        cdc.setStreamOffset(2000L);
        target.flushSyncProgressMap(cdc);
        assertEquals(1000L, saved.getStreamOffsetObj());
        target.flushOffsetCallback(cdc, saved);
        target.flushSyncProgressMap(startup(4000L));
        assertEquals(2000L, saved.getStreamOffsetObj());
        assertEquals("CDC", saved.getSyncStage());
    }

    private HazelcastSourcePdkBaseNode source(SyncTypeEnum type, String status) {
        var source = mock(HazelcastSourcePdkBaseNode.class, CALLS_REAL_METHODS);
        var connector = mock(ConnectorNode.class);
        var functions = mock(ConnectorFunctions.class);
        doReturn(connector).when(source).getConnectorNode();
        doReturn(functions).when(connector).getConnectorFunctions();
        doReturn(mock(TimestampToStreamOffsetFunction.class)).when(functions).getTimestampToStreamOffsetFunction();
        ReflectionTestUtils.setField(source, "syncType", type);
        source.syncProgress = new SyncProgress();
        BatchOffsetUtil.updateBatchOffset(source.syncProgress, "A", null, status);
        doNothing().when(source).initStreamOffsetFromTime(null);
        return source;
    }

    @Test
    void diagnosesMissingConnectorCapabilityWithoutResumingFromNow() {
        var source = source(SyncTypeEnum.INITIAL_SYNC_CDC, "OVER");
        var functions = source.getConnectorNode().getConnectorFunctions();
        doReturn(null).when(functions).getTimestampToStreamOffsetFunction();
        var error = assertThrows(TapCodeException.class, () -> source.readNormalAndLogCollectorTaskStreamOffset(null));
        assertTrue(error.getMessage().contains("does not support"));
        verify(source, never()).initStreamOffsetFromTime(any());
    }

    static Stream<Object> resumableCheckpoints() {
        var partial = new PartitionTableOffset().tableCompleted(false);
        partial.partitionCompleted("p1", 7L);
        var running = new SyncProgress();
        BatchOffsetUtil.updateBatchOffset(running, "A", 42L, "RUNNING");
        return Stream.of(
                Map.of("A", new PartitionTableOffset().tableCompleted(true)),
                Map.of("A", partial),
                running.getBatchOffsetObj(),
                Map.of("A", new BatchOffset(42L, "RUNNING")),
                Map.of("A", Map.of("id", 42L)),
                Map.of(BatchOffsetUtil.BATCH_READ_CONNECTOR_STATUS, "OVER"),
                new BatchOffset(null, "OVER"),
                42L);
    }

    @ParameterizedTest
    @MethodSource("resumableCheckpoints")
    void neverRebasesCompletedOrPartialSnapshots(Object batchOffset) {
        var source = source(SyncTypeEnum.INITIAL_SYNC_CDC, "RUNNING");
        source.syncProgress.setBatchOffsetObj(batchOffset);
        assertThrows(TapCodeException.class, () -> source.readNormalAndLogCollectorTaskStreamOffset(null));
        assertThrows(TapCodeException.class, () -> source.readShareCDCStreamOffsetContinueShareCDC(" "));
        verify(source, never()).initStreamOffsetFromTime(any());
        verify(source, never()).enqueue(any(TapdataEvent.class));
    }

    @Test
    void partitionPlanAndRunningMarkerWithoutProgressAllowFreshStart() {
        var source = source(SyncTypeEnum.INITIAL_SYNC_CDC, "RUNNING");
        source.syncProgress.setBatchOffsetObj(Map.of("A", new PartitionTableOffset().tableCompleted(false),
                "B", Map.of(BatchOffsetUtil.BATCH_READ_CONNECTOR_STATUS, "RUNNING")));
        source.readNormalAndLogCollectorTaskStreamOffset(null);
        verify(source).initStreamOffsetFromTime(null);
    }

    @Test
    void refusesToSkipCompletedTablesWhenStartOffsetIsMissing() {
        var source = source(SyncTypeEnum.INITIAL_SYNC_CDC, "OVER");
        BatchOffsetUtil.updateBatchOffset(source.syncProgress, "B", null, "RUNNING");
        assertThrows(TapCodeException.class, () -> source.readNormalAndLogCollectorTaskStreamOffset(null));
        verify(source, never()).initStreamOffsetFromTime(null);
    }

    @Test
    void protectsCompletedTablesWhenContinuingSharedCdc() {
        var source = source(SyncTypeEnum.INITIAL_SYNC_CDC, "OVER");
        assertThrows(TapCodeException.class, () -> source.readShareCDCStreamOffsetContinueShareCDC(" "));
        verify(source, never()).initStreamOffsetFromTime(null);
    }

    @Test
    void sendsRecoveredOffsetBeforeTheNextTableCompletes() {
        var source = source(SyncTypeEnum.INITIAL_SYNC_CDC, "RUNNING");
        source.syncProgress.setEventTime(1L);
        long before = System.currentTimeMillis();
        doAnswer(invocation -> {
            source.syncProgress.setStreamOffsetObj(1000L);
            return null;
        }).when(source).initStreamOffsetFromTime(null);
        doNothing().when(source).enqueue(any(TapdataEvent.class));
        source.readNormalAndLogCollectorTaskStreamOffset(null);
        long after = System.currentTimeMillis();
        verify(source).enqueue(argThat((TapdataEvent event) -> event instanceof TapdataHeartbeatEvent
                && event.getSyncStage() == SyncStage.INITIAL_SYNC
                && event.getSourceTime() >= before && event.getSourceTime() <= after
                && Long.valueOf(1000L).equals(event.getStreamOffset()) && event.getBatchOffset() == null));
    }

    @Test
    void doesNotPublishAnUnavailableOffset() {
        var source = source(SyncTypeEnum.INITIAL_SYNC_CDC, "RUNNING");
        source.readNormalAndLogCollectorTaskStreamOffset(null);
        verify(source).initStreamOffsetFromTime(null);
        verify(source, never()).enqueue(any(TapdataEvent.class));
    }

    @Test
    void preservesSnapshotOnlyAndCdcOnlyBehavior() {
        var snapshot = source(SyncTypeEnum.INITIAL_SYNC, "OVER");
        snapshot.readNormalAndLogCollectorTaskStreamOffset(null);
        verify(snapshot, never()).initStreamOffsetFromTime(null);
        var cdc = source(SyncTypeEnum.CDC, "OVER");
        cdc.readNormalAndLogCollectorTaskStreamOffset(null);
        verify(cdc).initStreamOffsetFromTime(null);
    }
}
