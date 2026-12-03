package io.tapdata.flow.engine.V2.task.retry.task;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.flow.engine.V2.monitor.impl.TableMonitor;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.SocketException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class MetadataTaskRetryTest {
    private final ClientMongoOperator previous = ConnectorConstant.clientMongoOperator;
    private final ClientMongoOperator mongo = mock(ClientMongoOperator.class);
    private final TaskDto task = new TaskDto();
    private final Throwable failure = new RuntimeException(new TableMonitor.MetadataQueryException(
            new SocketException("Connection reset")));

    @BeforeEach
    void setup() {
        ConnectorConstant.clientMongoOperator = mongo;
        task.setId(new ObjectId());
        task.setType(TaskDto.TYPE_INITIAL_SYNC);
        when(mongo.findOne(any(Query.class), eq(ConnectorConstant.TASK_COLLECTION), eq(TaskDto.class))).thenReturn(task);
    }

    @AfterEach
    void restore() {
        ConnectorConstant.clientMongoOperator = previous;
    }

    @Test
    void metadataFailureRetriesInitialSyncWithoutPersistedCdcOffset() {
        TaskRetryService retry = service(60000L);
        retry.start();
        assertTrue(retry.canTaskRetry(failure).isCanRetry());
        // A later unrelated failure must not inherit the metadata exception's phase exemption.
        assertFalse(retry.canTaskRetry(new SocketException()).isCanRetry());
        assertFalse(retry.canTaskRetry().isCanRetry());
    }

    @Test
    void metadataFailureRetriesCdc() {
        task.setType(TaskDto.TYPE_CDC);
        TaskRetryService retry = service(60000L);
        retry.start();
        assertTrue(retry.canTaskRetry(failure).isCanRetry());
    }

    @Test
    void metadataFailureStillRespectsDisabledAndExpiredRetryWindows() {
        TaskRetryService disabled = service(0L);
        disabled.start();
        assertFalse(disabled.canTaskRetry(failure).isCanRetry());
        TaskRetryService expired = service(60000L);
        expired.start();
        ReflectionTestUtils.setField(expired, "endRetryTimeMs", System.currentTimeMillis() - 1L);
        assertFalse(expired.canTaskRetry(failure).isCanRetry());
    }

    @Test
    void metadataFailureRequiresStartedWindowAndExistingTask() {
        TaskRetryService retry = service(60000L);
        assertFalse(retry.canTaskRetry(failure).isCanRetry());
        retry.start();
        when(mongo.findOne(any(Query.class), eq(ConnectorConstant.TASK_COLLECTION), eq(TaskDto.class))).thenReturn(null);
        assertFalse(retry.canTaskRetry(failure).isCanRetry());
    }

    private TaskRetryService service(long duration) {
        return TaskRetryService.create(TaskRetryContext.create(task, duration));
    }
}
