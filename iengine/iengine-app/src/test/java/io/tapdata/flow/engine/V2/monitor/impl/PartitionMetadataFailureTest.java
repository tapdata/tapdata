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
    void partialFailureReachesConsumerWithoutPublishingChanges() throws Exception {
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
    void tableNamesFailureDiscardsPartialChanges() throws Exception {
        TableMonitor monitor = mock(TableMonitor.class, CALLS_REAL_METHODS);
        ReflectionTestUtils.setField(monitor, "logger", mock(ObsLogger.class));
        monitor.tableResult = TableMonitor.TableResult.create();
        monitor.removeTables = new HashSet<>();
        monitor.lock = new ReentrantLock();
        monitor.threadPool = mock(ScheduledExecutorService.class);
        monitor.associateId = "source";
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
            assertTrue(monitor.tableResult.getAddList().isEmpty());
            verifyNoInteractions(consumer);
            assertFalse(monitor.lock.isLocked());
        }
    }

    @Test
    void missingConnectorDuringRestartSkipsScanAndRecovers() throws Exception {
        TableMonitor monitor = mock(TableMonitor.class, CALLS_REAL_METHODS);
        ReflectionTestUtils.setField(monitor, "logger", mock(ObsLogger.class));
        monitor.tableResult = TableMonitor.TableResult.create();
        monitor.lock = new ReentrantLock();
        monitor.threadPool = mock(ScheduledExecutorService.class);
        monitor.associateId = "old-source";
        ConnectorNode node = mock(ConnectorNode.class);
        doAnswer(call -> {
            monitor.tableResult.add("new_table");
            return null;
        }).when(monitor).monitor(node);
        ConnectorNodeService service = mock(ConnectorNodeService.class);
        when(service.getConnectorNode("new-source")).thenReturn(node);
        try (MockedStatic<ConnectorNodeService> nodes = mockStatic(ConnectorNodeService.class)) {
            nodes.when(ConnectorNodeService::getInstance).thenReturn(service);
            monitor.start();
            ArgumentCaptor<Runnable> scan = ArgumentCaptor.forClass(Runnable.class);
            verify(monitor.threadPool).scheduleAtFixedRate(scan.capture(), eq(0L),
                    eq(TableMonitor.PERIOD_SECOND), eq(TimeUnit.SECONDS));
            for (int i = 0; i < 2; i++) {
                scan.getValue().run();
                assertDoesNotThrow(() -> monitor.consume(result -> {
                    assertTrue(result.getAddList().isEmpty());
                    assertTrue(result.getRemoveList().isEmpty());
                }));
                assertFalse(monitor.lock.isLocked());
            }
            verify(monitor, never()).monitor(any());
            monitor.associateId = "new-source";
            scan.getValue().run();
            List<String> added = new ArrayList<>();
            monitor.consume(result -> added.addAll(result.getAddList()));
            assertEquals(Collections.singletonList("new_table"), added);
            verify(monitor).monitor(node);
            assertFalse(monitor.lock.isLocked());
        }
    }

    @Test
    void restartSkipsStoppedConnectorAndDiscardsInFlightFailure() throws Exception {
        verifyRestartRecovery(true);
    }

    @Test
    void successfulReconnectClearsLatchedFailureAndPendingResults() throws Exception {
        verifyRestartRecovery(false);
    }

    private void verifyRestartRecovery(boolean restartDuringScan) throws Exception {
        for (Class<? extends TableMonitor> type : Arrays.asList(TableMonitor.class, PartitionTableMonitor.class)) {
            TableMonitor monitor = mock(type, CALLS_REAL_METHODS);
            ReflectionTestUtils.setField(monitor, "logger", mock(ObsLogger.class));
            monitor.tableResult = TableMonitor.TableResult.create();
            monitor.lock = new ReentrantLock();
            monitor.threadPool = mock(ScheduledExecutorService.class);
            monitor.associateId = "old-source";
            java.util.concurrent.atomic.AtomicBoolean restarting = new java.util.concurrent.atomic.AtomicBoolean(true);
            monitor.setConnectorRestarting(restarting::get);
            ConnectorNode oldNode = mock(ConnectorNode.class);
            ConnectorNode newNode = mock(ConnectorNode.class);
            ConnectorNodeService service = mock(ConnectorNodeService.class);
            when(service.getConnectorNode("old-source")).thenReturn(oldNode);
            when(service.getConnectorNode("new-source")).thenReturn(newNode);
            doAnswer(call -> {
                monitor.tableResult.add("partial");
                restarting.set(restartDuringScan);
                throw new java.io.IOException("pool closed");
            }).when(monitor).monitor(oldNode);
            doAnswer(call -> {
                monitor.tableResult.add("healthy");
                return null;
            }).when(monitor).monitor(newNode);
            try (MockedStatic<ConnectorNodeService> nodes = mockStatic(ConnectorNodeService.class)) {
                nodes.when(ConnectorNodeService::getInstance).thenReturn(service);
                monitor.start();
                ArgumentCaptor<Runnable> scan = ArgumentCaptor.forClass(Runnable.class);
                verify(monitor.threadPool).scheduleAtFixedRate(scan.capture(), eq(0L),
                        eq(TableMonitor.PERIOD_SECOND), eq(TimeUnit.SECONDS));
                scan.getValue().run();
                verify(monitor, never()).monitor(any());
                restarting.set(false);
                scan.getValue().run();
                assertTrue(monitor.tableResult.getAddList().isEmpty());
                if (!restartDuringScan) {
                    assertThrows(TableMonitor.MetadataQueryException.class, () -> monitor.consume(result -> fail()));
                }
                restarting.set(true);
                Consumer<TableMonitor.TableResult> consumer = mock(Consumer.class);
                assertDoesNotThrow(() -> monitor.consume(consumer));
                verifyNoInteractions(consumer);
                scan.getValue().run();
                verify(monitor, times(1)).monitor(oldNode);
                monitor.tableResult.add("stale");
                monitor.setAssociateId("new-source");
                assertTrue(monitor.tableResult.getAddList().isEmpty());
                restarting.set(false);
                scan.getValue().run();
                List<String> added = new ArrayList<>();
                monitor.consume(result -> added.addAll(result.getAddList()));
                assertEquals(Collections.singletonList("healthy"), added);
                assertFalse(monitor.lock.isLocked());
            }
        }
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
            assertTrue(monitor.tableResult.getAddList().isEmpty());
            assertTrue(monitor.tableResult.getRemoveList().isEmpty());
            assertFalse(monitor.lock.isLocked());
            // A subsequent scheduled tick must not hide the error or publish partial results.
            scan.getValue().run();
            assertSame(failure, assertThrows(TableMonitor.MetadataQueryException.class,
                    () -> monitor.consume(consumer)));
            verify(query, times(1)).query(any(), anyList(), any());
        }
    }
}
