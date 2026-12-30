package io.tapdata.flow.engine.V2.node.hazelcast.data.pdk;

import base.hazelcast.BaseHazelcastNodeTest;
import com.tapdata.entity.SyncStage;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.TapdataHeartbeatEvent;
import com.tapdata.tm.commons.cdcdelay.CdcDelay;
import io.tapdata.aspect.StreamReadFuncAspect;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import java.util.ArrayList;
import java.util.List;

import static org.mockito.Mockito.*;

public class HazelcastSourcePartitionReadDataNodeTest extends BaseHazelcastNodeTest {
    private HazelcastSourcePartitionReadDataNode hazelcastSourcePartitionReadDataNode;
    private CdcDelay cdcDelay;
    StreamReadFuncAspect streamReadFuncAspect;


    @BeforeEach
    void setUp() {
        super.allSetup();
        Logger logger = mock(Logger.class);
        cdcDelay = mock(CdcDelay.class);
        hazelcastSourcePartitionReadDataNode = mock(HazelcastSourcePartitionReadDataNode.class);

        ReflectionTestUtils.setField(hazelcastSourcePartitionReadDataNode, "logger", logger);
        ReflectionTestUtils.setField(hazelcastSourcePartitionReadDataNode, "cdcDelayCalculation", cdcDelay);
        ReflectionTestUtils.setField(hazelcastSourcePartitionReadDataNode, "dataProcessorContext", dataProcessorContext);

    }

    @DisplayName("test filterAndCalcDelay table is heartBeat")
    @Test
    void test1() {
        streamReadFuncAspect=new StreamReadFuncAspect();
        ReflectionTestUtils.setField(hazelcastSourcePartitionReadDataNode, "streamReadFuncAspect", streamReadFuncAspect);
        List<TapEvent> tapEvents = new ArrayList<>();
        TapUpdateRecordEvent tapUpdateRecordEvent = new TapUpdateRecordEvent();
        tapUpdateRecordEvent.setTableId("testTableId");
        tapUpdateRecordEvent.setTime(System.currentTimeMillis());
        tapEvents.add(tapUpdateRecordEvent);
        doCallRealMethod().when(hazelcastSourcePartitionReadDataNode).handleStreamEventsReceived(tapEvents, null);

        List<TapdataEvent> tapdataEvents = new ArrayList<>();
        TapdataHeartbeatEvent heartbeatEvent = new TapdataHeartbeatEvent();
        tapdataEvents.add(heartbeatEvent);

        when(hazelcastSourcePartitionReadDataNode.wrapTapdataEvent(any(), any(), any())).thenReturn(tapdataEvents);
        HeartbeatEvent heartbeatEvent2 = new HeartbeatEvent();
        TapEvent tapEvent = tapUpdateRecordEvent;
        tapEvent.clone(heartbeatEvent2);
        when(cdcDelay.filterAndCalcDelay(tapEvent, null)).thenReturn(heartbeatEvent2);
        hazelcastSourcePartitionReadDataNode.handleStreamEventsReceived(tapEvents, null);
        verify(cdcDelay, times(1)).filterAndCalcDelay(any(), any());
    }
    @DisplayName("test streamReadFuncAspect is null ")
    @Test
    void test2(){
        List<TapEvent> tapEvents = new ArrayList<>();
        TapUpdateRecordEvent tapUpdateRecordEvent = new TapUpdateRecordEvent();
        tapUpdateRecordEvent.setTableId("testId");
        tapUpdateRecordEvent.setTime(System.currentTimeMillis());
        tapEvents.add(tapUpdateRecordEvent);
        doCallRealMethod().when(hazelcastSourcePartitionReadDataNode).handleStreamEventsReceived(tapEvents, null);

        List<TapdataEvent> tapdataEvents = new ArrayList<>();
        TapdataHeartbeatEvent heartbeatEvent = new TapdataHeartbeatEvent();
        tapdataEvents.add(heartbeatEvent);

        when(hazelcastSourcePartitionReadDataNode.wrapTapdataEvent(any(), any(), any())).thenReturn(tapdataEvents);
        HeartbeatEvent hbEvent = new HeartbeatEvent();
        TapEvent tapEvent = tapUpdateRecordEvent;
        tapEvent.clone(hbEvent);
        when(cdcDelay.filterAndCalcDelay(tapEvent, null)).thenReturn(hbEvent);
        hazelcastSourcePartitionReadDataNode.handleStreamEventsReceived(tapEvents, null);
        verify(cdcDelay, times(1)).filterAndCalcDelay(any(), any());
    }

    static class TestablePartitionReadDataNode extends HazelcastSourcePartitionReadDataNode {
        TestablePartitionReadDataNode(com.tapdata.entity.task.context.DataProcessorContext dataProcessorContext) {
            super(dataProcessorContext);
        }

        @Override
        public boolean isRunning() {
            return super.isRunning();
        }
    }

    @DisplayName("fallback doSnapshot emits TapdataCompleteSnapshotEvent and notifies throttle only while running")
    @Test
    void testFallbackDoSnapshotCompletionNotification() {
        List<String> tables = List.of("v4_part");
        TestablePartitionReadDataNode fallbackNode = mock(TestablePartitionReadDataNode.class);
        com.tapdata.entity.dataflow.SyncProgress syncProgress = new com.tapdata.entity.dataflow.SyncProgress();
        ReflectionTestUtils.setField(fallbackNode, "dataProcessorContext", dataProcessorContext);
        ReflectionTestUtils.setField(fallbackNode, "syncProgress", syncProgress);
        ReflectionTestUtils.setField(fallbackNode, "obsLogger", mock(io.tapdata.observable.logging.ObsLogger.class));
        ReflectionTestUtils.setField(fallbackNode, "sourceStateAspect", new io.tapdata.aspect.SourceStateAspect().dataProcessorContext(dataProcessorContext));
        doCallRealMethod().when(fallbackNode).enterCDCStageFinally();

        io.tapdata.pdk.core.api.ConnectorNode connectorNode = mock(io.tapdata.pdk.core.api.ConnectorNode.class);
        io.tapdata.pdk.apis.functions.ConnectorFunctions connectorFunctions = mock(io.tapdata.pdk.apis.functions.ConnectorFunctions.class);
        when(connectorNode.getConnectorFunctions()).thenReturn(connectorFunctions);
        when(connectorFunctions.getCountByPartitionFilterFunction()).thenReturn(null);
        when(connectorFunctions.getGetReadPartitionsFunction()).thenReturn(null);
        when(fallbackNode.getConnectorNode()).thenReturn(connectorNode);

        PDKSourceContext sourceContext = mock(PDKSourceContext.class);
        when(sourceContext.getPendingInitialSyncTables()).thenReturn(tables);
        io.tapdata.async.master.JobContext jobContext = io.tapdata.async.master.JobContext.create(null).context(sourceContext);

        when(fallbackNode.isRunning()).thenReturn(true);
        ReflectionTestUtils.invokeMethod(fallbackNode, "handleBatchReadForTables", jobContext);
        verify(fallbackNode, times(1)).doSnapshot(tables);
        verify(fallbackNode, times(1)).enqueue(any(com.tapdata.entity.TapdataCompleteSnapshotEvent.class));
        verify(fallbackNode, times(1)).notifyThrottleSourceInitialSyncCompleted();

        clearInvocations(fallbackNode);
        when(fallbackNode.getConnectorNode()).thenReturn(connectorNode);
        when(fallbackNode.isRunning()).thenReturn(false);
        ReflectionTestUtils.invokeMethod(fallbackNode, "handleBatchReadForTables", jobContext);
        verify(fallbackNode, times(1)).doSnapshot(tables);
        verify(fallbackNode, never()).enqueue(any(com.tapdata.entity.TapdataCompleteSnapshotEvent.class));
        verify(fallbackNode, never()).notifyThrottleSourceInitialSyncCompleted();
    }

}
