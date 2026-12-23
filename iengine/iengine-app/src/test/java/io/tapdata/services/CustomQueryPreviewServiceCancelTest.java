package io.tapdata.services;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CustomQueryPreviewServiceCancelTest {
    @Test
    void cancelInvokesRegisteredPreviewAndRejectsUnknownOrBlankIds() {
        CustomQueryPreviewService service = new CustomQueryPreviewService();
        assertFalse(service.cancel(null));
        assertFalse(service.cancel("  "));
        assertFalse(service.cancel("missing-request-id"));

        AtomicInteger cancelledCount = new AtomicInteger();
        CustomQueryPreviewService.PreviewCancellation state = CustomQueryPreviewService.registerActiveForTest("req-1");
        try {
            state.register(cancelledCount::incrementAndGet);
            assertTrue(service.cancel("req-1"));
            assertTrue(state.isCancelled());
            assertEquals(1, cancelledCount.get());
        } finally {
            CustomQueryPreviewService.unregisterActiveForTest("req-1", state);
        }
        assertFalse(service.cancel("req-1"));
    }
}
