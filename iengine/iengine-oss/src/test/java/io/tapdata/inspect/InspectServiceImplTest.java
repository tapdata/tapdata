package io.tapdata.inspect;

import com.tapdata.entity.inspect.Inspect;
import com.tapdata.entity.inspect.InspectResult;
import com.tapdata.entity.inspect.InspectStatus;
import io.tapdata.exception.TapOssNonsupportFunctionException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertThrows;

@DisplayName("DI-13-12 社区版 Engine InspectService 全量 16 方法拦截校验")
class InspectServiceImplTest {

    private final InspectServiceImpl inspectService = new InspectServiceImpl();

    @Test
    @DisplayName("所有 16 个 InspectService 方法必须明确抛出 TapOssNonsupportFunctionException")
    void allInspectServiceMethodsMustThrowUnsupportedExceptionInOss() {
        assertThrows(TapOssNonsupportFunctionException.class, () -> inspectService.startInspect(new Inspect()));
        assertThrows(TapOssNonsupportFunctionException.class, () -> inspectService.init(null, null));
        assertThrows(TapOssNonsupportFunctionException.class, () -> inspectService.updateStatus("id", InspectStatus.RUNNING, "msg"));
        assertThrows(TapOssNonsupportFunctionException.class, () -> inspectService.upsertInspectResult(new InspectResult(), true));
        assertThrows(TapOssNonsupportFunctionException.class, () -> inspectService.upsertInspectResult(new InspectResult()));
        assertThrows(TapOssNonsupportFunctionException.class, () -> inspectService.getLastDifferenceInspectResult("id", "first"));
        assertThrows(TapOssNonsupportFunctionException.class, () -> inspectService.getLastInspectResult("id"));
        assertThrows(TapOssNonsupportFunctionException.class, () -> inspectService.getInspectResultById("resId"));
        assertThrows(TapOssNonsupportFunctionException.class, () -> inspectService.getInspectConnectionsById(new Inspect()));
        assertThrows(TapOssNonsupportFunctionException.class, () -> inspectService.insertInspectDetails(Collections.emptyList()));
        assertThrows(TapOssNonsupportFunctionException.class, () -> inspectService.onInspectStopped(new Inspect()));
        assertThrows(TapOssNonsupportFunctionException.class, () -> inspectService.doInspectStop("id"));
        assertThrows(TapOssNonsupportFunctionException.class, () -> inspectService.inspectHeartBeat("id"));
        assertThrows(TapOssNonsupportFunctionException.class, () -> inspectService.getInspectById("id"));
        assertThrows(TapOssNonsupportFunctionException.class, () -> inspectService.handleDiffInspect(new Inspect(), 10L, new InspectResult()));
        assertThrows(TapOssNonsupportFunctionException.class, () -> inspectService.getConnectionDatabaseType("connId"));
    }
}
