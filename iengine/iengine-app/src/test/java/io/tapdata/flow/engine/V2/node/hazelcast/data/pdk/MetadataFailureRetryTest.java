package io.tapdata.flow.engine.V2.node.hazelcast.data.pdk;

import com.tapdata.entity.task.context.ProcessorBaseContext;
import io.tapdata.flow.engine.V2.monitor.MonitorManager;
import io.tapdata.flow.engine.V2.monitor.impl.TableMonitor;
import io.tapdata.flow.engine.V2.monitor.impl.PartitionTableMonitor;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryService;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.InOrder;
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

    private void verifyRetry(boolean partitionOnly) {
        HazelcastSourcePdkBaseNode source = mock(HazelcastSourcePdkBaseNode.class, CALLS_REAL_METHODS);
        MonitorManager manager = mock(MonitorManager.class);
        ReflectionTestUtils.setField(source, "monitorManager", manager);
        ProcessorBaseContext context = mock(ProcessorBaseContext.class);
        doReturn(context).when(source).getProcessorBaseContext();
        TableMonitor monitor = partitionOnly ? mock(PartitionTableMonitor.class) : mock(TableMonitor.class);
        doReturn(monitor).when(manager).getMonitorByType(partitionOnly ? MonitorManager.MonitorType.PARTITION_TABLE_MONITOR
                : MonitorManager.MonitorType.TABLE_MONITOR);
        TableMonitor.MetadataQueryException failure = new TableMonitor.MetadataQueryException(
                new SocketException("Connection reset"));
        doThrow(failure).when(monitor).consume(any());
        doReturn(null).when(source).errorHandle(any(Throwable.class), anyString());
        TaskRetryFactory factory = mock(TaskRetryFactory.class);
        TaskRetryService retry = mock(TaskRetryService.class);
        when(factory.getTaskRetryService(context)).thenReturn(retry);
        try (MockedStatic<TaskRetryFactory> factories = mockStatic(TaskRetryFactory.class)) {
            factories.when(TaskRetryFactory::getInstance).thenReturn(factory);
            source.handleTableMonitorResult();
            InOrder order = inOrder(retry, source);
            order.verify(retry).start();
            order.verify(source).errorHandle(same(failure), eq(failure.getMessage()));
        }
    }
}
