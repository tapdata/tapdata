package io.tapdata.flow.engine.V2.sharecdc;

/**
 * Listener notified by enterprise share-CDC readers when ringbuffer retention windows
 * or sequence expiration boundaries are observed for a throttled consumer task.
 */
public interface ShareCdcRetentionListener {

    /**
     * Reports an observed share-CDC ringbuffer retention window.
     *
     * @param logWriteTimestampMs ringbuffer write/ingest timestamp in epoch milliseconds
     *                            (e.g. {@code _ts * 1000L}), NOT the source event's referenceTime;
     *                            pass {@code <= 0} when the storage does not expose write time.
     */
    void onWindowObserved(String tableName, long currentSequence, long headSequence, long tailSequence, long logWriteTimestampMs, int ttlDays);

    void onPositionExpired(String tableName, long failedSequence, String reason);

    void onTransientReadFailure(String tableName, long currentSequence, String reason);
}
