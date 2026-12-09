package com.tapdata.tm.commons.inspect;

import lombok.Data;
import java.math.BigDecimal;
import com.fasterxml.jackson.annotation.JsonFormat;
import java.io.Serializable;
import java.util.*;

/** Versioned result contract. Legacy sortFields never imply a unique result key. */
@Data
public class CustomQueryConfig implements Serializable {
    public static final int DEFAULT_MAX_ROWS = 1000;
    /** Sample budget is one percent of the default row limit, rounded up. */
    public static final int MATCHED_SAMPLE_LIMIT = (DEFAULT_MAX_ROWS + 99) / 100;
    private int version = 2;
    private int maxRows = DEFAULT_MAX_ROWS;
    private int timeoutSeconds = 600;
    private int detailLimit = 100;
    private boolean ignoreCase = true;
    private List<Mapping> mappings = new ArrayList<>();

    @Data
    public static class Mapping implements Serializable {
        private String source;
        private String target;
        /** key, compare, or ignore; ignore can describe a column on either side independently. */
        private String role = "compare";
        /** Optional nonnegative tolerances for comparison fields only; absent means exact. */
        @JsonFormat(shape = JsonFormat.Shape.STRING)
        private BigDecimal absoluteTolerance;
        @JsonFormat(shape = JsonFormat.Shape.STRING)
        private BigDecimal relativeTolerance;

        public void validateTolerances() {
            if ((absoluteTolerance != null || relativeTolerance != null) && !"compare".equals(role)) {
                throw new IllegalArgumentException("Numeric tolerances are only allowed on comparison fields");
            }
            for (BigDecimal tolerance : Arrays.asList(absoluteTolerance, relativeTolerance)) {
                if (tolerance != null && (tolerance.signum() < 0 || tolerance.precision() > 100
                        || tolerance.scale() < -100 || tolerance.scale() > 100)) {
                    throw new IllegalArgumentException("Tolerance must be nonnegative with at most 100 significant digits and scale between -100 and 100");
                }
            }
        }
    }

    /** Bounded samples from the completed comparison, never from preview queries. */
    @Data
    public static class MatchedRow implements Serializable {
        private Map<String, Object> resultKey;
        private List<MatchedField> fields = new ArrayList<>();

        private void writeObject(java.io.ObjectOutputStream out) throws java.io.IOException {
            out.writeObject(serializableSampleValue(resultKey));
            out.writeObject(fields == null ? null : new ArrayList<>(fields));
        }

        @SuppressWarnings("unchecked")
        private void readObject(java.io.ObjectInputStream in) throws java.io.IOException, ClassNotFoundException {
            resultKey = (Map<String, Object>) in.readObject();
            fields = (List<MatchedField>) in.readObject();
        }
    }

    @Data
    public static class MatchedField implements Serializable {
        private String sourceField;
        private String targetField;
        private Object sourceValue;
        private Object targetValue;
        private boolean withinTolerance;

        private void writeObject(java.io.ObjectOutputStream out) throws java.io.IOException {
            out.writeObject(sourceField);
            out.writeObject(targetField);
            out.writeObject(serializableSampleValue(sourceValue));
            out.writeObject(serializableSampleValue(targetValue));
            out.writeBoolean(withinTolerance);
        }

        private void readObject(java.io.ObjectInputStream in) throws java.io.IOException, ClassNotFoundException {
            sourceField = (String) in.readObject();
            targetField = (String) in.readObject();
            sourceValue = in.readObject();
            targetValue = in.readObject();
            withinTolerance = in.readBoolean();
        }
    }

    /** Normalize dynamic containers only for Java serialization; JSON/query values stay unchanged. */
    private static Serializable serializableSampleValue(Object value) {
        if (value instanceof Map<?, ?> map) {
            LinkedHashMap<Serializable, Serializable> copy = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                copy.put(serializableSampleValue(entry.getKey()), serializableSampleValue(entry.getValue()));
            }
            return copy;
        }
        if (value instanceof Collection<?> collection) {
            ArrayList<Serializable> copy = new ArrayList<>();
            for (Object item : collection) copy.add(serializableSampleValue(item));
            return copy;
        }
        if (value instanceof Object[] array) {
            Serializable[] copy = new Serializable[array.length];
            for (int i = 0; i < array.length; i++) copy[i] = serializableSampleValue(array[i]);
            return copy;
        }
        if (value == null || value instanceof Serializable) return (Serializable) value;
        return String.valueOf(value);
    }

    @Data
    public static class Column implements Serializable {
        private String name;
        private String type;
    }

    @Data
    public static class Snapshot implements Serializable {
        private String fingerprint;
        private String timezone;
        private List<Column> columns = new ArrayList<>();
        private List<Map<String, Object>> rows = new ArrayList<>();
        private boolean hasMore;
        private boolean declaredSchema;
        private long rowCount;
    }

    @Data
    public static class SideSummary implements Serializable {
        private String status = "pending";
        private long startedAt;
        private long endedAt;
        private long durationMillis;
        private long rows;
    }

    public void validate(Snapshot source, Snapshot target) {
        if (version != 2 || maxRows < 1 || maxRows > 10000 || timeoutSeconds < 1 || timeoutSeconds > 3600
                || (detailLimit < 1 || detailLimit > 10000)) {
            throw new IllegalArgumentException("Invalid custom query limits or version");
        }
        if (source == null || target == null || source.getColumns() == null || target.getColumns() == null) {
            throw new IllegalArgumentException("Test both queries and confirm field mappings before saving or running");
        }
        Set<String> sources = columnNames(source), targets = columnNames(target);
        Set<String> usedSource = new HashSet<>(), usedTarget = new HashSet<>();
        boolean compare = false;
        if (mappings == null) throw new IllegalArgumentException("Field mappings are required");
        for (Mapping m : mappings) {
            if (m == null || !Arrays.asList("key", "compare", "ignore").contains(m.role)) {
                throw new IllegalArgumentException("Invalid field role");
            }
            m.validateTolerances();
            boolean hasSource = m.source != null && !m.source.isEmpty();
            boolean hasTarget = m.target != null && !m.target.isEmpty();
            if (((!hasSource || !hasTarget) && !"ignore".equals(m.role)) || (!hasSource && !hasTarget)) {
                throw new IllegalArgumentException("Map both sides or explicitly ignore a column");
            }
            if (hasSource && (!sources.contains(name(m.source)) || !usedSource.add(name(m.source)))) {
                throw new IllegalArgumentException("Missing or duplicate source mapping: " + m.source);
            }
            if (hasTarget && (!targets.contains(name(m.target)) || !usedTarget.add(name(m.target)))) {
                throw new IllegalArgumentException("Missing or duplicate target mapping: " + m.target);
            }
            compare |= "compare".equals(m.role);
        }
        validateCardinality(source.getRowCount(), target.getRowCount());
        if (!compare || !sources.equals(usedSource) || !targets.equals(usedTarget)) {
            throw new IllegalArgumentException("Map or explicitly ignore every output column and choose at least one comparison field");
        }
    }

    /** Without a result key the contract is at most one row on each side, including at runtime. */
    public void validateCardinality(long sourceRows, long targetRows) {
        if (mappings == null) throw new IllegalArgumentException("Field mappings are required");
        if ((sourceRows > 1 || targetRows > 1) && mappings.stream().noneMatch(m -> "key".equals(m.getRole())))
            throw new IllegalArgumentException("Query returned multiple rows without a result key (source=" + sourceRows
                    + ", target=" + targetRows + "); test both queries again and configure a unique result key");
    }

    public String name(String value) { return ignoreCase ? value.toLowerCase(Locale.ROOT) : value; }

    public Set<String> columnNames(Snapshot snapshot) {
        Set<String> names = new HashSet<>();
        for (Column c : snapshot.getColumns()) {
            if (c == null || c.name == null || c.name.isEmpty() || !names.add(name(c.name))) {
                throw new IllegalArgumentException("Output aliases must be nonempty and unique");
            }
        }
        if (names.isEmpty()) throw new IllegalArgumentException("Query returned no column metadata; test a query with discoverable output columns");
        return names;
    }
}
