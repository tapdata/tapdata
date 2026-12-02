package io.tapdata.flow.engine.V2.monitor.impl;

import io.tapdata.entity.schema.TapTable;
import io.tapdata.node.pdk.ConnectorNodeService;
import org.mockito.ArgumentCaptor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.common.vo.TapPartitionResult;
import io.tapdata.pdk.apis.functions.connector.source.QueryPartitionTablesByParentName;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.error.TapPdkRunnerUnknownException;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.springframework.test.util.ReflectionTestUtils;

import java.sql.SQLException;
import java.util.*;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** Exercises the scheduled scan and consumer handoff with connector I/O failures. */
class PartitionMetadataFailureTest {
    @Test
    void partialFailureIsReportedBeforeResultConsumption() throws Exception {
        reproduce(true, true);
    }

    @Test
    void earlyFailureReachesConsumerWithoutPublishingChanges() throws Exception {
        reproduce(false, true);
    }

    @Test
    void successfulScanPublishesNewPartition() throws Exception {
        reproduce(true, false);
    }

    @Test
    void tableNamesFailureReportsBeforeConsumingPendingChanges() throws Exception {
        TableMonitor monitor = mock(TableMonitor.class, CALLS_REAL_METHODS);
        ReflectionTestUtils.setField(monitor, "logger", mock(ObsLogger.class));
        monitor.tableResult = TableMonitor.TableResult.create();
        monitor.removeTables = new HashSet<>();
        monitor.lock = new ReentrantLock();
        monitor.threadPool = mock(ScheduledExecutorService.class);
        monitor.associateId = "source";
        doReturn(TimeUnit.MINUTES.toNanos(5)).when(monitor).scanTimeoutNanos();
        monitor.connections = new com.tapdata.entity.Connections();
        monitor.tapTableMap = mock(io.tapdata.schema.TapTableMap.class);
        when(monitor.tapTableMap.keySet()).thenReturn(Collections.emptySet());
        monitor.dynamicTableFilter = name -> true;
        doReturn(Collections.emptyList()).when(monitor).partitionTableInfoSet(anySet(), anySet(), anyMap());
        ConnectorNode node = mock(ConnectorNode.class);
        doAnswer(call -> {
            call.getArgument(0, Runnable.class).run();
            return null;
        }).when(node).applyClassLoaderContext(any(Runnable.class));
        ConnectorFunctions functions = mock(ConnectorFunctions.class);
        when(node.getConnectorFunctions()).thenReturn(functions);
        io.tapdata.pdk.apis.functions.connection.GetTableNamesFunction query = (context, batch, callback) -> {
            callback.accept(Collections.singletonList("new_table"));
            throw new java.net.SocketException("Connection reset");
        };
        when(functions.getGetTableNamesFunction()).thenReturn(query);
        ConnectorNodeService service = mock(ConnectorNodeService.class);
        when(service.getConnectorNode("source")).thenReturn(node);
        try (MockedStatic<ConnectorNodeService> nodes = mockStatic(ConnectorNodeService.class)) {
            nodes.when(ConnectorNodeService::getInstance).thenReturn(service);
            monitor.start();
            ArgumentCaptor<Runnable> scan = ArgumentCaptor.forClass(Runnable.class);
            verify(monitor.threadPool).scheduleAtFixedRate(scan.capture(), eq(0L),
                    eq(TableMonitor.PERIOD_SECOND), eq(TimeUnit.SECONDS));
            scan.getValue().run();
            Consumer<TableMonitor.TableResult> consumer = mock(Consumer.class);
            TableMonitor.MetadataQueryException failure = assertThrows(TableMonitor.MetadataQueryException.class,
                    () -> monitor.consume(consumer));
            assertTrue(failure.getCause() instanceof TapPdkRunnerUnknownException);
            assertEquals("Connection reset", findCause(failure, java.net.SocketException.class).getMessage());
            assertEquals(Collections.singletonList("new_table"), monitor.tableResult.getAddList());
            verifyNoInteractions(consumer);
            assertFalse(monitor.lock.isLocked());
            // Existing skip-error policy may keep the task running; do not lose an observed add.
            monitor.setAssociateId("replacement");
            monitor.consume(result -> assertEquals(Collections.singletonList("new_table"), result.getAddList()));
        }
    }

    @Test
    void missingConnectorOutsideRestartIsReported() {
        TableMonitor monitor = newMonitor();
        ConnectorNodeService service = mock(ConnectorNodeService.class);
        try (MockedStatic<ConnectorNodeService> nodes = mockStatic(ConnectorNodeService.class)) {
            nodes.when(ConnectorNodeService::getInstance).thenReturn(service);
            captureScan(monitor).run();
            TableMonitor.MetadataQueryException failure = assertThrows(TableMonitor.MetadataQueryException.class,
                    () -> monitor.consume(result -> fail("Must report failure first")));
            assertInstanceOf(IllegalStateException.class, failure.getCause());
        }
    }

    @Test
    void normalRestartSkipsScanAndPreservesPendingEvents() throws Exception {
        TableMonitor monitor = newMonitor();
        monitor.tableResult.add("recreated").remove("deleted");
        monitor.removeTables.add("deleted");
        java.util.concurrent.atomic.AtomicBoolean restarting = new java.util.concurrent.atomic.AtomicBoolean(true);
        monitor.setConnectorRestarting(restarting::get);
        Runnable scan = captureScan(monitor);
        scan.run();
        verify(monitor, never()).monitor(any());
        monitor.consume(result -> fail("Must skip consumption during restart"));
        monitor.setAssociateId("new-source");
        restarting.set(false);
        monitor.consume(result -> {
            assertEquals(Collections.singletonList("recreated"), result.getAddList());
            assertEquals(Collections.singletonList("deleted"), result.getRemoveList());
        });
        assertTrue(monitor.removeTables.contains("deleted"));
    }

    @Test
    void oldConnectorFailureAfterRestartDoesNotFailNewConnector() throws Exception {
        TableMonitor monitor = newMonitor();
        ConnectorNode node = mock(ConnectorNode.class);
        ConnectorNodeService service = mock(ConnectorNodeService.class);
        when(service.getConnectorNode("source")).thenReturn(node);
        doAnswer(call -> {
            monitor.setAssociateId("new-source");
            throw new java.net.SocketException("old connection closed");
        }).when(monitor).monitor(node);
        try (MockedStatic<ConnectorNodeService> nodes = mockStatic(ConnectorNodeService.class)) {
            nodes.when(ConnectorNodeService::getInstance).thenReturn(service);
            captureScan(monitor).run();
            assertDoesNotThrow(() -> monitor.consume(result -> {}));
        }
    }

    @Test
    void failureLatchedBeforeRestartIsDiscardedWithoutLosingEvents() throws Exception {
        TableMonitor monitor = newMonitor();
        monitor.tableResult.add("recreated");
        ConnectorNode node = mock(ConnectorNode.class);
        ConnectorNodeService service = mock(ConnectorNodeService.class);
        when(service.getConnectorNode(anyString())).thenReturn(node);
        doThrow(new java.net.SocketException("old failure")).doNothing().when(monitor).monitor(node);
        try (MockedStatic<ConnectorNodeService> nodes = mockStatic(ConnectorNodeService.class)) {
            nodes.when(ConnectorNodeService::getInstance).thenReturn(service);
            Runnable scan = captureScan(monitor);
            scan.run();
            monitor.setAssociateId("new-source");
            monitor.consume(result -> assertEquals(Collections.singletonList("recreated"), result.getAddList()));
            scan.run();
            verify(monitor, times(2)).monitor(node);
            assertDoesNotThrow(() -> monitor.consume(result -> {}));
        }
    }

    @Test
    void failureIsLoggedEvenWhenConsumerIsDetached() {
        TableMonitor monitor = newMonitor();
        ObsLogger logger = (ObsLogger) ReflectionTestUtils.getField(monitor, "logger");
        ConnectorNodeService service = mock(ConnectorNodeService.class);
        try (MockedStatic<ConnectorNodeService> nodes = mockStatic(ConnectorNodeService.class)) {
            nodes.when(ConnectorNodeService::getInstance).thenReturn(service);
            Runnable scan = captureScan(monitor);
            scan.run();
            scan.run();
            verify(logger).warn(eq("Source table metadata query failed; awaiting task error handling"), any(Exception.class));
        }
    }

    @Test
    void blockedScanReportsTimeoutWithoutConsumingPartialEvents() throws Exception {
        verifyBlockedScan(true, false, false);
    }

    @Test
    void shortScanDoesNotReportTimeout() throws Exception {
        verifyBlockedScan(false, false, false);
    }

    @Test
    void normalRestartSuppressesScanTimeout() throws Exception {
        verifyBlockedScan(true, true, false);
    }

    @Test
    void oldScanStillBlockingAfterReplacementReportsTimeout() throws Exception {
        verifyBlockedScan(true, false, true);
    }

    @Test
    void stalledScanTimeoutIsReportedOnlyOnce() throws Exception {
        TableMonitor monitor = newMonitor();
        ObsLogger logger = (ObsLogger) ReflectionTestUtils.getField(monitor, "logger");
        ConnectorNode node = mock(ConnectorNode.class);
        ConnectorNodeService service = mock(ConnectorNodeService.class);
        when(service.getConnectorNode("source")).thenReturn(node);
        java.util.concurrent.ExecutorService executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        doAnswer(call -> {
            ReflectionTestUtils.setField(monitor, "scanStartedNanos", System.nanoTime() - TimeUnit.MINUTES.toNanos(6));
            executor.submit(() -> assertThrows(TableMonitor.MetadataQueryException.class,
                    () -> monitor.consume(result -> fail("Cannot consume an unfinished scan")))).get(5, TimeUnit.SECONDS);
            // A skip-error policy may leave the task running; the stalled scan must not re-save an error every tick.
            executor.submit(() -> monitor.consume(result -> fail("Cannot consume an unfinished scan")))
                    .get(5, TimeUnit.SECONDS);
            return null;
        }).when(monitor).monitor(node);
        try (MockedStatic<ConnectorNodeService> nodes = mockStatic(ConnectorNodeService.class)) {
            nodes.when(ConnectorNodeService::getInstance).thenReturn(service);
            captureScan(monitor).run();
            assertNull(ReflectionTestUtils.getField(monitor, "metadataFailure"), "Scan must not swallow a failed assertion");
            verify(logger).warn("Source table metadata scan exceeded configured timeout of 300 seconds, associate id: source");
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void scanErrorIsReportedInsteadOfKillingTheMonitor() throws Exception {
        TableMonitor monitor = newMonitor();
        ConnectorNode node = mock(ConnectorNode.class);
        ConnectorNodeService service = mock(ConnectorNodeService.class);
        when(service.getConnectorNode("source")).thenReturn(node);
        doThrow(new NoClassDefFoundError("io/tapdata/connector/PartitionTables"))
                .when(monitor).monitor(node);
        try (MockedStatic<ConnectorNodeService> nodes = mockStatic(ConnectorNodeService.class)) {
            nodes.when(ConnectorNodeService::getInstance).thenReturn(service);
            captureScan(monitor).run();
            TableMonitor.MetadataQueryException failure = assertThrows(TableMonitor.MetadataQueryException.class,
                    () -> monitor.consume(result -> fail("Must report the error first")));
            assertInstanceOf(NoClassDefFoundError.class, failure.getCause());
        }
    }

    @Test
    void consumerLockContentionDoesNotReportScanTimeout() throws Exception {
        TableMonitor monitor = newMonitor();
        java.util.concurrent.ExecutorService executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        monitor.lock.lock();
        try {
            executor.submit(() -> monitor.consume(result -> fail("Lock held by another consumer")))
                    .get(5, TimeUnit.SECONDS);
        } finally {
            monitor.lock.unlock();
            executor.shutdownNow();
        }
    }

    private void verifyBlockedScan(boolean expired, boolean restarting, boolean replaced) throws Exception {
        TableMonitor monitor = newMonitor();
        monitor.tableResult.add("pending");
        ConnectorNode node = mock(ConnectorNode.class);
        ConnectorNodeService service = mock(ConnectorNodeService.class);
        when(service.getConnectorNode("source")).thenReturn(node);
        java.util.concurrent.ExecutorService executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        doAnswer(call -> {
            assertNotEquals(0L, ReflectionTestUtils.getField(monitor, "scanStartedNanos"));
            if (expired) {
                ReflectionTestUtils.setField(monitor, "scanStartedNanos", System.nanoTime() - TimeUnit.MINUTES.toNanos(6));
            }
            monitor.setConnectorRestarting(() -> restarting);
            if (replaced) {
                monitor.setAssociateId("replacement");
            }
            executor.submit(() -> {
                if (expired && !restarting) {
                    TableMonitor.MetadataQueryException failure = assertThrows(TableMonitor.MetadataQueryException.class,
                            () -> monitor.consume(result -> fail("Cannot consume an unfinished scan")));
                    assertInstanceOf(java.util.concurrent.TimeoutException.class, failure.getCause());
                } else {
                    monitor.consume(result -> fail("Cannot consume an unfinished scan"));
                }
            }).get(5, TimeUnit.SECONDS);
            return null;
        }).when(monitor).monitor(node);
        try (MockedStatic<ConnectorNodeService> nodes = mockStatic(ConnectorNodeService.class)) {
            nodes.when(ConnectorNodeService::getInstance).thenReturn(service);
            captureScan(monitor).run();
            verify(monitor).monitor(node);
            assertEquals(0L, ReflectionTestUtils.getField(monitor, "scanStartedNanos"));
            monitor.setConnectorRestarting(() -> false);
            monitor.consume(result -> assertEquals(Collections.singletonList("pending"), result.getAddList()));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void scanTimeoutIsOptInAndConfigurable() {
        TableMonitor monitor = newMonitor();
        doCallRealMethod().when(monitor).scanTimeoutNanos();
        String key = TableMonitor.SCAN_TIMEOUT_SECONDS_PROPERTY;
        String previous = System.getProperty(key);
        try {
            System.clearProperty(key);
            assertEquals(0L, monitor.scanTimeoutNanos());
            System.setProperty(key, "1800");
            assertEquals(TimeUnit.MINUTES.toNanos(30), monitor.scanTimeoutNanos());
            System.setProperty(key, "0");
            assertEquals(0L, monitor.scanTimeoutNanos());
            System.setProperty(key, "-1");
            assertEquals(0L, monitor.scanTimeoutNanos());
            System.setProperty(key, "invalid");
            assertEquals(0L, monitor.scanTimeoutNanos());
        } finally {
            if (previous == null) System.clearProperty(key);
            else System.setProperty(key, previous);
        }
    }

    @Test
    void healthyLongScanDoesNotFailWhenTimeoutDisabledOrIncreased() throws Exception {
        TableMonitor monitor = newMonitor();
        java.util.concurrent.ExecutorService executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        monitor.lock.lock();
        try {
            ReflectionTestUtils.setField(monitor, "scanStartedNanos", System.nanoTime() - TimeUnit.MINUTES.toNanos(6));
            for (long timeout : new long[] {0L, TimeUnit.MINUTES.toNanos(30)}) {
                doReturn(timeout).when(monitor).scanTimeoutNanos();
                executor.submit(() -> monitor.consume(result -> fail("Scan still holds lock")))
                        .get(5, TimeUnit.SECONDS);
            }
        } finally {
            monitor.lock.unlock();
            executor.shutdownNow();
        }
    }

    private TableMonitor newMonitor() {
        TableMonitor monitor = mock(TableMonitor.class, CALLS_REAL_METHODS);
        ReflectionTestUtils.setField(monitor, "logger", mock(ObsLogger.class));
        monitor.tableResult = TableMonitor.TableResult.create();
        monitor.removeTables = new HashSet<>();
        monitor.lock = new ReentrantLock();
        monitor.threadPool = mock(ScheduledExecutorService.class);
        monitor.associateId = "source";
        doReturn(TimeUnit.MINUTES.toNanos(5)).when(monitor).scanTimeoutNanos();
        return monitor;
    }

    private Runnable captureScan(TableMonitor monitor) {
        monitor.start();
        ArgumentCaptor<Runnable> scan = ArgumentCaptor.forClass(Runnable.class);
        verify(monitor.threadPool).scheduleAtFixedRate(scan.capture(), eq(0L),
                eq(TableMonitor.PERIOD_SECOND), eq(TimeUnit.SECONDS));
        return scan.getValue();
    }

    private static <T extends Throwable> T findCause(Throwable failure, Class<T> type) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (type.isInstance(cause)) {
                return type.cast(cause);
            }
        }
        throw new AssertionError("Missing cause: " + type.getName(), failure);
    }

    private void reproduce(boolean publishPartialResult, boolean fail) throws Exception {
        PartitionTableMonitor monitor = mock(PartitionTableMonitor.class, CALLS_REAL_METHODS);
        ObsLogger logger = mock(ObsLogger.class);
        ReflectionTestUtils.setField(monitor, "logger", logger);
        monitor.tableResult = TableMonitor.TableResult.create();
        monitor.removeTables = new HashSet<>();
        monitor.lock = new ReentrantLock();
        monitor.syncSourcePartitionTableEnable = true;
        TapTable parent = new TapTable("orders");
        doAnswer(call -> {
            call.getArgument(0, Set.class).add("orders");
            call.getArgument(1, Set.class).add("orders_old");
            call.getArgument(2, Map.class).put("orders",
                    new HashSet<>(Collections.singletonList("orders_old")));
            return Collections.singletonList(parent);
        }).when(monitor).partitionTableInfoSet(anySet(), anySet(), anyMap());

        ConnectorNode node = mock(ConnectorNode.class);
        doAnswer(call -> {
            call.getArgument(0, Runnable.class).run();
            return null;
        }).when(node).applyClassLoaderContext(any(Runnable.class));
        ConnectorFunctions functions = mock(ConnectorFunctions.class);
        QueryPartitionTablesByParentName query = mock(QueryPartitionTablesByParentName.class);
        when(node.getConnectorFunctions()).thenReturn(functions);
        when(functions.getQueryPartitionTablesByParentName()).thenReturn(query);
        doAnswer(call -> {
            if (publishPartialResult) {
                TapPartitionResult result = TapPartitionResult.create("orders");
                result.addSubTable("orders_new");
                Consumer<Collection<TapPartitionResult>> callback = call.getArgument(2);
                callback.accept(Collections.singletonList(result));
            }
            if (fail) {
                throw new SQLException("injected partition query failure", "08006",
                        new java.net.SocketException("Connection reset"));
            }
            return null;
        }).when(query).query(any(), anyList(), any());

        ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
        monitor.threadPool = executor;
        monitor.associateId = "source";
        doReturn(TimeUnit.MINUTES.toNanos(5)).when(monitor).scanTimeoutNanos();
        ConnectorNodeService service = mock(ConnectorNodeService.class);
        when(service.getConnectorNode("source")).thenReturn(node);
        try (MockedStatic<ConnectorNodeService> nodes = mockStatic(ConnectorNodeService.class)) {
            nodes.when(ConnectorNodeService::getInstance).thenReturn(service);
            monitor.start();
            ArgumentCaptor<Runnable> scan = ArgumentCaptor.forClass(Runnable.class);
            verify(executor).scheduleAtFixedRate(scan.capture(), eq(0L), eq(TableMonitor.PERIOD_SECOND), eq(TimeUnit.SECONDS));
            scan.getValue().run();
            if (!fail) {
                List<String> added = new ArrayList<>();
                monitor.consume(result -> added.addAll(result.getAddList()));
                assertEquals(new HashSet<>(Arrays.asList("orders", "orders_new")), new HashSet<>(added));
                assertTrue(monitor.tableResult.getAddList().isEmpty());
                assertFalse(monitor.lock.isLocked());
                return;
            }
            Consumer<TableMonitor.TableResult> consumer = mock(Consumer.class);
            TableMonitor.MetadataQueryException failure = assertThrows(TableMonitor.MetadataQueryException.class,
                    () -> monitor.consume(consumer));
            assertTrue(failure.getCause() instanceof TapPdkRunnerUnknownException);
            assertEquals("08006", findCause(failure, SQLException.class).getSQLState());
            assertEquals("Connection reset", findCause(failure, java.net.SocketException.class).getMessage());
            verifyNoInteractions(consumer);
            assertEquals(publishPartialResult ? new HashSet<>(Arrays.asList("orders", "orders_new")) : Collections.emptySet(),
                    new HashSet<>(monitor.tableResult.getAddList()));
            assertTrue(monitor.tableResult.getRemoveList().isEmpty());
            assertFalse(monitor.lock.isLocked());
            // Once reported, a subsequent tick may retry, but must report a fresh failure.
            scan.getValue().run();
            assertNotSame(failure, assertThrows(TableMonitor.MetadataQueryException.class,
                    () -> monitor.consume(consumer)));
            verify(query, times(2)).query(any(), anyList(), any());
        }
    }
}
