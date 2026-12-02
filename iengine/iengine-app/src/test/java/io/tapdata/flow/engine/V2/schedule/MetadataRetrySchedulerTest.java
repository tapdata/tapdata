package io.tapdata.flow.engine.V2.schedule;

import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.sdk.available.TmStatusService;
import io.tapdata.flow.engine.V2.monitor.impl.TableMonitor;
import io.tapdata.flow.engine.V2.task.TaskClient;
import io.tapdata.flow.engine.V2.task.TerminalMode;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryService;
import org.apache.logging.log4j.Logger;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.SocketException;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import static org.mockito.Mockito.*;

class MetadataRetrySchedulerTest {
    @Test
    void currentFailureReachesRetryDecisionBeforeStoppingTask() {
        TapdataTaskScheduler scheduler = new TapdataTaskScheduler();
        ClientMongoOperator mongo = mock(ClientMongoOperator.class);
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        String taskId = task.getId().toHexString();
        TaskClient<TaskDto> client = mock(TaskClient.class);
        Throwable failure = new RuntimeException(new TableMonitor.MetadataQueryException(new SocketException("Connection reset")));
        when(client.getTask()).thenReturn(task);
        when(client.getTerminalMode()).thenReturn(TerminalMode.ERROR);
        when(client.getError()).thenReturn(failure);
        // Stop is in progress, so this tick must not initiate another task run yet.
        when(client.stop()).thenReturn(false);
        Map<String, TaskClient<TaskDto>> clients = new ConcurrentHashMap<>();
        clients.put(taskId, client);
        ReflectionTestUtils.setField(scheduler, "taskClientMap", clients);
        ReflectionTestUtils.setField(scheduler, "clientMongoOperator", mongo);
        ReflectionTestUtils.setField(scheduler, "logger", mock(Logger.class));
        ReflectionTestUtils.setField(scheduler, "instanceNo", "test");
        TaskRetryFactory factory = mock(TaskRetryFactory.class);
        TaskRetryService retry = mock(TaskRetryService.class);
        when(factory.getTaskRetryService(taskId)).thenReturn(Optional.of(retry));
        when(retry.canTaskRetry(failure)).thenReturn(new TaskRetryService.TaskRetryResult(true));
        try (MockedStatic<TmStatusService> tm = mockStatic(TmStatusService.class);
             MockedStatic<TaskRetryFactory> factories = mockStatic(TaskRetryFactory.class)) {
            factories.when(TaskRetryFactory::getInstance).thenReturn(factory);
            scheduler.errorOrStopTask();
            verify(retry).canTaskRetry(same(failure));
            verify(client).stop();
            verifyNoInteractions(mongo);
        }
    }
}
