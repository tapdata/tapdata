package io.tapdata.services;

import com.tapdata.tm.commons.inspect.CustomQueryRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CustomQueryPreviewServiceCancelTest {
    @AfterEach
    void tearDown() {
        CustomQueryPreviewService.ACTIVE_PREVIEWS.clear();
        synchronized (CustomQueryPreviewService.CANCELLED_TOMBSTONES) {
            CustomQueryPreviewService.CANCELLED_TOMBSTONES.clear();
        }
    }

    @Test
    void cancelInvokesRegisteredPreviewOnceAndRejectsUnknownOrBlankIds() {
        CustomQueryPreviewService service = new CustomQueryPreviewService();
        assertFalse(service.cancel(null));
        assertFalse(service.cancel("  "));
        assertFalse(service.cancel("missing-request-id"));

        AtomicInteger cancelledCount = new AtomicInteger();
        CustomQueryPreviewService.PreviewCancellation state = new CustomQueryPreviewService.PreviewCancellation();
        CustomQueryPreviewService.ACTIVE_PREVIEWS.put("req-1", state);
        state.register(cancelledCount::incrementAndGet);
        assertTrue(service.cancel("req-1"));
        assertTrue(service.cancel("req-1"));
        assertTrue(state.isCancelled());
        assertEquals(1, cancelledCount.get());
        CustomQueryPreviewService.ACTIVE_PREVIEWS.remove("req-1", state);
        assertFalse(service.cancel("req-1"));
    }

    @Test
    void earlyCancelTombstonePreventsLateTestFromStartingAndExpiresBoundedly() {
        CustomQueryPreviewService service = new CustomQueryPreviewService();
        assertFalse(service.cancel("early-req"));

        CustomQueryRequest request = new CustomQueryRequest();
        request.setConnectionId("conn-1");
        request.setQuery("SELECT 1");
        request.setRequestId("early-req");
        assertThrows(CancellationException.class, () -> service.test(request));
        synchronized (CustomQueryPreviewService.CANCELLED_TOMBSTONES) {
            assertFalse(CustomQueryPreviewService.CANCELLED_TOMBSTONES.containsKey("early-req"));
            long now = System.currentTimeMillis();
            CustomQueryPreviewService.recordCancelledTombstone("old-req", now - CustomQueryPreviewService.CANCEL_TOMBSTONE_TTL_MILLIS - 10L);
            assertFalse(CustomQueryPreviewService.consumeCancelledTombstone("old-req", now));
            for (int i = 0; i < CustomQueryPreviewService.MAX_CANCEL_TOMBSTONES + 20; i++) {
                CustomQueryPreviewService.recordCancelledTombstone("req-" + i, now);
            }
            assertEquals(CustomQueryPreviewService.MAX_CANCEL_TOMBSTONES, CustomQueryPreviewService.CANCELLED_TOMBSTONES.size());
        }
    }
}
