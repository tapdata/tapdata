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
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.springframework.test.util.ReflectionTestUtils;
import java.net.SocketException;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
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

    @Test
    void errorHandlerFailureIsLoggedAndLaterTicksStillRun() {
        Fixture f = new Fixture(SyncStage.CDC);
        // Exercise real consume/acknowledge state, rather than a mock that throws forever.
        TableMonitor monitor = mock(TableMonitor.class, CALLS_REAL_METHODS);
        ReflectionTestUtils.setField(monitor, "lock", new java.util.concurrent.locks.ReentrantLock());
        ReflectionTestUtils.setField(monitor, "associateId", "source");
        ReflectionTestUtils.setField(monitor, "metadataFailureAssociateId", "source");
        ReflectionTestUtils.setField(monitor, "metadataFailure", f.failure);
        ReflectionTestUtils.setField(monitor, "tableResult", TableMonitor.TableResult.create());
        MonitorManager manager = (MonitorManager) ReflectionTestUtils.getField(f.source, "monitorManager");
        doReturn(monitor).when(manager).getMonitorByType(MonitorManager.MonitorType.TABLE_MONITOR);
        RuntimeException reportingFailure = new io.tapdata.flow.engine.V2.exception.ErrorHandleException(
                new IllegalStateException("report failed"), f.failure);
        doThrow(reportingFailure).doReturn(null).when(f.source)
                .errorHandle(any(Throwable.class), anyString(), any(Runnable.class));
        try (MockedStatic<TaskRetryFactory> factories = f.mockFactory()) {
            assertDoesNotThrow(f.source::handleTableMonitorResult);
            org.junit.jupiter.api.Assertions.assertSame(f.failure, ReflectionTestUtils.getField(monitor, "metadataFailure"));
            assertDoesNotThrow(f.source::handleTableMonitorResult);
            org.junit.jupiter.api.Assertions.assertNull(ReflectionTestUtils.getField(monitor, "metadataFailure"));
            verify(f.source, times(2)).errorHandle(same(f.failure), anyString(), any(Runnable.class));
            verify(f.logger).warn("Failed to report table monitor error", reportingFailure);
            verify(f.logger).warn("Original table monitor error", f.failure);
        }
    }

    @Test
    void retryServiceLookupFailureStillReportsTheErrorWithoutRetryWindow() {
        Fixture f = new Fixture(SyncStage.CDC);
        NullPointerException unavailable = new NullPointerException("retry config unavailable");
        when(f.factory.getTaskRetryService(f.context)).thenThrow(unavailable);
        doReturn(null).when(f.source).errorHandle(any(Throwable.class), anyString(), any(Runnable.class));
        try (MockedStatic<TaskRetryFactory> factories = f.mockFactory()) {
            assertDoesNotThrow(f.source::handleTableMonitorResult);
            verify(f.logger).warn("Unable to resolve the task retry window, reporting the metadata error without retry", unavailable);
            ArgumentCaptor<Runnable> beforeStop = ArgumentCaptor.forClass(Runnable.class);
            verify(f.source).errorHandle(same(f.failure), eq(f.failure.getMessage()), beforeStop.capture());
            // Without a retry window the task is still stopped; the scheduler then reports RUN_ERROR.
            assertDoesNotThrow(beforeStop.getValue()::run);
            verify(f.retry, never()).start();
        }
    }

    @Test
    void restartMarkerIsVisibleAndClearedAfterNormalReturn() {
        verifyRestartMarker(false);
    }

    @Test
    void restartMarkerIsClearedWhenRestartThrows() {
        verifyRestartMarker(true);
    }

    private void verifyRestartMarker(boolean fail) {
        Fixture f = new Fixture(SyncStage.CDC);
        doReturn(null).when(f.source).errorHandle(any(Throwable.class), anyString());
        doAnswer(call -> {
            org.junit.jupiter.api.Assertions.assertEquals(true,
                    ReflectionTestUtils.getField(f.source, "sourceRunnerRestarting"));
            if (fail) throw new IllegalStateException("restart failed");
            return null;
        }).when(f.source).getConnectorNode();
        if (fail) {
            org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, f.source::restartPdkConnector);
        } else {
            assertDoesNotThrow(f.source::restartPdkConnector);
        }
        org.junit.jupiter.api.Assertions.assertEquals(false,
                ReflectionTestUtils.getField(f.source, "sourceRunnerRestarting"));
    }

    @Test
    void shutdownDuringConsumptionDoesNotReportTaskError() {
        Fixture f = new Fixture(SyncStage.CDC);
        java.util.concurrent.ScheduledExecutorService executor = mock(java.util.concurrent.ScheduledExecutorService.class);
        ReflectionTestUtils.setField(f.source, "tableMonitorResultHandler", executor);
        // close() shuts down the handler before the connector is removed.
        when(executor.isShutdown()).thenReturn(false, true);
        assertDoesNotThrow(f.source::handleTableMonitorResult);
        verify(f.source, never()).errorHandle(any(Throwable.class), anyString(), any(Runnable.class));
        verify(f.source, never()).errorHandle(any(Throwable.class), anyString());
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
        final org.apache.logging.log4j.Logger logger = mock(org.apache.logging.log4j.Logger.class);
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
            ReflectionTestUtils.setField(source, "logger", logger);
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
