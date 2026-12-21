package io.tapdata.flow.engine.V2.node.hazelcast.data.pdk;

import com.tapdata.entity.SyncStage;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.TapdataHeartbeatEvent;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.dataflow.batch.BatchOffsetUtil;
import com.tapdata.entity.task.context.ProcessorBaseContext;
import com.tapdata.tm.commons.dag.Node;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.util.SyncTypeEnum;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.core.api.ConnectorNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.HashMap;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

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
        assertTrue(BatchOffsetUtil.getAllTableBatchOffsetInfo(saved).isEmpty());
        verify(target).saveToSnapshot();
        verify(target, never()).getConnectorNode();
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
        ReflectionTestUtils.setField(source, "syncType", type);
        source.syncProgress = new SyncProgress();
        BatchOffsetUtil.updateBatchOffset(source.syncProgress, "A", null, status);
        doNothing().when(source).initStreamOffsetFromTime(null);
        return source;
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
        doAnswer(invocation -> {
            source.syncProgress.setStreamOffsetObj(1000L);
            return null;
        }).when(source).initStreamOffsetFromTime(null);
        doNothing().when(source).enqueue(any(TapdataEvent.class));
        source.readNormalAndLogCollectorTaskStreamOffset(null);
        verify(source).enqueue(argThat((TapdataEvent event) -> event instanceof TapdataHeartbeatEvent
                && event.getSyncStage() == SyncStage.INITIAL_SYNC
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
