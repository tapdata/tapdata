package com.tapdata.tm.commons.dag.process;

import io.tapdata.entity.schema.type.TapDate;
import io.tapdata.entity.schema.type.TapTime;
import io.tapdata.entity.schema.type.TapType;

import java.util.Arrays;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

public enum TemporalConversionType {
    DATE_ONLY("DateOnly", "Date", TapDate::new),
    TIME_ONLY("TimeOnly", "Time", () -> new TapTime().withTimeZone(false));

    private static final Map<String, TemporalConversionType> TYPES_BY_KEY = Arrays.stream(values())
            .collect(Collectors.toUnmodifiableMap(type -> type.key, Function.identity()));

    private final String key;
    private final String displayName;
    private final Supplier<TapType> tapTypeFactory;

    TemporalConversionType(String key, String displayName, Supplier<TapType> tapTypeFactory) {
        this.key = key;
        this.displayName = displayName;
        this.tapTypeFactory = tapTypeFactory;
    }

    public static TemporalConversionType fromKey(String key) {
        return key == null ? null : TYPES_BY_KEY.get(key);
    }

    public String getDisplayName() {
        return displayName;
    }

    public TapType newTapType() {
        return tapTypeFactory.get();
    }
}
