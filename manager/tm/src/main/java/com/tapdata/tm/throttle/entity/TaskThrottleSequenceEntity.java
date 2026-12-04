package com.tapdata.tm.throttle.entity;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

/**
 * MongoDB atomic sequence counter document (updated via {@code $inc}) used across multiple TM
 * instances to generate strictly monotonic throttle delta sequence numbers independent of local clocks.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Document("TaskThrottleSequence")
public class TaskThrottleSequenceEntity {

    public static final String KEY_DELTA_SEQ = "deltaSeq";

    @Id
    private String id;

    private long seq;
}
