package com.tapdata.tm.commons.inspect;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import java.math.BigDecimal;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class CustomQueryToleranceContractTest {
    private CustomQueryConfig.Snapshot snapshot() {
        var snapshot = new CustomQueryConfig.Snapshot();
        var column = new CustomQueryConfig.Column(); column.setName("v");
        snapshot.setColumns(List.of(column));
        return snapshot;
    }
    private CustomQueryConfig config(String json) throws Exception {
        return new ObjectMapper().readValue("{\"mappings\":[{\"source\":\"v\",\"target\":\"v\"," + json + "}]}", CustomQueryConfig.class);
    }
    @Test void existingConfigAndStringThresholdsValidateAndRoundTrip() throws Exception {
        var legacy = config("\"role\":\"compare\"");
        legacy.validate(snapshot(), snapshot());
        assertNull(legacy.getMappings().get(0).getRelativeTolerance());
        var configured = config("\"role\":\"compare\",\"absoluteTolerance\":\"0.000000000000000001234567890123456789\",\"relativeTolerance\":\"1e-8\"");
        configured.validate(snapshot(), snapshot());
        var mapper = new ObjectMapper();
        String json = mapper.writeValueAsString(configured);
        assertTrue(mapper.readTree(json).get("mappings").get(0).get("absoluteTolerance").isTextual());
        assertEquals(configured, mapper.readValue(json, CustomQueryConfig.class));
        assertEquals(new BigDecimal("1e-8"), configured.getMappings().get(0).getRelativeTolerance());
    }
    @Test void invalidToleranceFailsSaveValidationAndCannotBeAssignedToKeyOrIgnore() throws Exception {
        for (String value : List.of("-1", "1e101", "1e-101", "1".repeat(101))) {
            var c = config("\"role\":\"compare\",\"relativeTolerance\":\"" + value + "\"");
            assertThrows(IllegalArgumentException.class, () -> c.validate(snapshot(), snapshot()));
        }
        for (String role : List.of("key", "ignore")) {
            var c = config("\"role\":\"" + role + "\",\"absoluteTolerance\":\"0\"");
            assertThrows(IllegalArgumentException.class, () -> c.validate(snapshot(), snapshot()));
        }
        for (String value : List.of("NaN", "Infinity", "abc")) {
            assertThrows(com.fasterxml.jackson.core.JsonProcessingException.class,
                    () -> config("\"role\":\"compare\",\"absoluteTolerance\":\"" + value + "\""));
        }
    }
    @Test void matchedSamplesPreserveNestedValuesThroughJavaAndJsonSerialization() throws Exception {
        var field = new CustomQueryConfig.MatchedField();
        field.setSourceField("amount");
        field.setTargetField("total");
        // AbstractList itself is not Serializable; the contract must copy containers.
        var nested = new java.util.AbstractList<Object>() {
            @Override
            public Object get(int index) { return index == 0 ? null : "12345678901234567890.123450"; }
            @Override
            public int size() { return 2; }
        };
        field.setSourceValue(java.util.Map.of("items", nested));
        field.setTargetValue(null);
        field.setWithinTolerance(true);
        var row = new CustomQueryConfig.MatchedRow();
        row.setResultKey(java.util.Map.of("id", 7, "nested", nested));
        row.setFields(List.of(field));
        var bytes = new java.io.ByteArrayOutputStream();
        try (var output = new java.io.ObjectOutputStream(bytes)) {
            output.writeObject(row);
        }
        try (var input = new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(bytes.toByteArray()))) {
            assertEquals(row, input.readObject());
        }
        var mapper = new ObjectMapper();
        var json = mapper.writeValueAsString(row);
        assertEquals(row, mapper.readValue(json, CustomQueryConfig.MatchedRow.class));
        assertTrue(mapper.readTree(json).get("fields").get(0).get("sourceValue").get("items").isArray());
        assertNull(field.getTargetValue());
    }
    @Test void opaqueSampleValuesDegradeOnlyDuringJavaSerialization() throws Exception {
        var opaque = new Object() {
            @Override
            public String toString() { return "connector-value"; }
        };
        var field = new CustomQueryConfig.MatchedField();
        field.setSourceValue(opaque);
        field.setTargetValue(java.util.Map.of("nested", java.util.Set.of(opaque)));
        var row = new CustomQueryConfig.MatchedRow();
        row.setResultKey(java.util.Map.of("array", new Object[]{opaque, null, new int[]{1, 2}},
                "collection", new java.util.ArrayDeque<>(List.of(opaque))));
        row.setFields(List.of(field));
        var bytes = new java.io.ByteArrayOutputStream();
        try (var output = new java.io.ObjectOutputStream(bytes)) {
            output.writeObject(row);
        }
        try (var input = new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(bytes.toByteArray()))) {
            var restored = (CustomQueryConfig.MatchedRow) input.readObject();
            assertEquals("connector-value", restored.getFields().get(0).getSourceValue());
            assertEquals(java.util.Map.of("nested", List.of("connector-value")),
                    restored.getFields().get(0).getTargetValue());
            var array = (Object[]) restored.getResultKey().get("array");
            assertEquals("connector-value", array[0]);
            assertNull(array[1]);
            assertArrayEquals(new int[]{1, 2}, (int[]) array[2]);
            assertEquals(List.of("connector-value"), restored.getResultKey().get("collection"));
        }
        // Sample collection and serialization must leave the original query values intact.
        assertSame(opaque, field.getSourceValue());
        assertSame(opaque, ((Object[]) row.getResultKey().get("array"))[0]);
    }
}
