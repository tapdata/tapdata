package io.tapdata.flow.engine.V2.node.hazelcast.data.pdk;

import com.tapdata.entity.SyncStage;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.task.context.ProcessorBaseContext;
import io.tapdata.error.TaskProcessorExCode_11;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.monitor.MonitorManager;
import io.tapdata.flow.engine.V2.monitor.impl.TableMonitor;
import io.tapdata.flow.engine.V2.monitor.impl.PartitionTableMonitor;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryService;
import io.tapdata.observable.logging.ObsLogger;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.springframework.test.util.ReflectionTestUtils;
import java.net.SocketException;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

class MetadataFailureRetryTest {
    @Test
    void partitionFailureStartsTaskRetryAndReportsError() {
        verifyRetry(true);
    }

    @Test
    void tableListingFailureStartsTaskRetryAndReportsError() {
        verifyRetry(false);
    }

    @Test
    void snapshotStageFailureReportsError() {
        Fixture f = new Fixture(SyncStage.INITIAL_SYNC);
        doAnswer(call -> {
                    call.getArgument(2, Runnable.class).run();
                    return new TapCodeException(TaskProcessorExCode_11.UNKNOWN_ERROR, f.failure);
                })
                .when(f.source).errorHandle(any(Throwable.class), anyString(), any(Runnable.class));
        try (MockedStatic<TaskRetryFactory> factories = f.mockFactory()) {
            f.source.handleTableMonitorResult();
            verify(f.retry).start();
            verify(f.source).errorHandle(same(f.failure), eq(f.failure.getMessage()), any(Runnable.class));
        }
    }

    @Test
    void skippedErrorDoesNotStartOrResetRetryWindow() {
        Fixture f = new Fixture(SyncStage.CDC);
        doReturn(null).when(f.source).errorHandle(any(Throwable.class), anyString(), any(Runnable.class));
        when(f.retry.getStartRetryTimeMs()).thenReturn(null);
        try (MockedStatic<TaskRetryFactory> factories = f.mockFactory()) {
            f.source.handleTableMonitorResult();
            verify(f.retry, never()).start();
            verify(f.retry, never()).reset();
        }
    }

    @Test
    void skippedErrorKeepsRetryWindowStartedElsewhere() {
        Fixture f = new Fixture(SyncStage.CDC);
        doReturn(null).when(f.source).errorHandle(any(Throwable.class), anyString(), any(Runnable.class));
        when(f.retry.getStartRetryTimeMs()).thenReturn(System.currentTimeMillis());
        try (MockedStatic<TaskRetryFactory> factories = f.mockFactory()) {
            f.source.handleTableMonitorResult();
            verify(f.retry, never()).start();
            verify(f.retry, never()).reset();
        }
    }

    private void verifyRetry(boolean partitionOnly) {
        Fixture f = new Fixture(SyncStage.CDC, partitionOnly);
        doAnswer(call -> {
                    call.getArgument(2, Runnable.class).run();
                    return new TapCodeException(TaskProcessorExCode_11.UNKNOWN_ERROR, f.failure);
                })
                .when(f.source).errorHandle(any(Throwable.class), anyString(), any(Runnable.class));
        try (MockedStatic<TaskRetryFactory> factories = f.mockFactory()) {
            f.source.handleTableMonitorResult();
            verify(f.retry).start();
            verify(f.source).errorHandle(same(f.failure), eq(f.failure.getMessage()), any(Runnable.class));
            verify(f.retry, never()).reset();
        }
    }

    private static class Fixture {
        final HazelcastSourcePdkBaseNode source = mock(HazelcastSourcePdkBaseNode.class, CALLS_REAL_METHODS);
        final ObsLogger obsLogger = mock(ObsLogger.class);
        final ProcessorBaseContext context = mock(ProcessorBaseContext.class);
        final TaskRetryFactory factory = mock(TaskRetryFactory.class);
        final TaskRetryService retry = mock(TaskRetryService.class);
        final TableMonitor.MetadataQueryException failure = new TableMonitor.MetadataQueryException(
                new SocketException("Connection reset"));

        Fixture(SyncStage stage) {
            this(stage, false);
        }

        Fixture(SyncStage stage, boolean partitionOnly) {
            MonitorManager manager = mock(MonitorManager.class);
            ReflectionTestUtils.setField(source, "monitorManager", manager);
            ReflectionTestUtils.setField(source, "obsLogger", obsLogger);
            SyncProgress syncProgress = new SyncProgress();
            syncProgress.setSyncStage(stage.name());
            ReflectionTestUtils.setField(source, "syncProgress", syncProgress);
            doReturn(context).when(source).getProcessorBaseContext();
            TableMonitor monitor = partitionOnly ? mock(PartitionTableMonitor.class) : mock(TableMonitor.class);
            doReturn(monitor).when(manager).getMonitorByType(partitionOnly ? MonitorManager.MonitorType.PARTITION_TABLE_MONITOR
                    : MonitorManager.MonitorType.TABLE_MONITOR);
            doThrow(failure).when(monitor).consume(any());
            when(factory.getTaskRetryService(context)).thenReturn(retry);
        }

        MockedStatic<TaskRetryFactory> mockFactory() {
            MockedStatic<TaskRetryFactory> factories = mockStatic(TaskRetryFactory.class);
            factories.when(TaskRetryFactory::getInstance).thenReturn(factory);
            return factories;
        }
    }
}
