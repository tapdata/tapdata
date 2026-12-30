package io.tapdata.Schedule;

import org.mockito.MockedStatic;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;

/**
 * 同包辅助：拦截 {@link ConnectorManager#exit(Object)}（{@code protected static}）避免 {@code System.exit(1)} 终止测试 JVM，
 * 同时精确校验调用次数与参数。
 */
public final class Stage6AWorkerExitHook {

    private Stage6AWorkerExitHook() {
    }

    @FunctionalInterface
    public interface ThrowingRunnable {
        void run() throws Exception;
    }

    public static void runAndVerifyExitCalled(String expectedProcessId, ThrowingRunnable action) throws Exception {
        try (MockedStatic<ConnectorManager> mocked = mockStatic(ConnectorManager.class)) {
            action.run();
            mocked.verify(() -> ConnectorManager.exit(expectedProcessId), times(1));
        }
    }

    public static void runAndVerifyExitNotCalled(ThrowingRunnable action) throws Exception {
        try (MockedStatic<ConnectorManager> mocked = mockStatic(ConnectorManager.class)) {
            action.run();
            mocked.verify(() -> ConnectorManager.exit(any()), never());
        }
    }
}
