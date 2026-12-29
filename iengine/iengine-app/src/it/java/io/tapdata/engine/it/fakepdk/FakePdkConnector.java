package io.tapdata.engine.it.fakepdk;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.control.ControlEvent;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapClearTableEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapDropTableEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.TapConnector;
import io.tapdata.pdk.apis.annotations.TapConnectorClass;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.consumer.StreamReadOneByOneConsumer;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.Collate;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.ExecuteResult;
import io.tapdata.pdk.apis.entity.FilterResults;
import io.tapdata.pdk.apis.entity.Projection;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.apis.entity.SortOn;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.entity.TapExecuteCommand;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.common.vo.TapHashResult;
import io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * 零外部数据库的内存虚拟 PDK 连接器（供 Engine 346 条 Zero-DB 秒跑用例复用）。
 *
 * <p>本类会被 {@code TestJarBuilder} 打包为 {@code fake-pdk-connector-1.0-SNAPSHOT.jar}，
 * 经由真实 {@code MockTM /api/pdk/jar/v2} 与 {@code TapConnectorManager} 加载执行。
 * 为避免 PDK 子类加载器隔离导致的 {@link ClassCastException}，与测试代码之间仅通过
 * {@link System#getProperties()} 上挂载的纯 JDK / {@code tapdata-pdk-api} 类型 {@link Map} 通信。
 */
@TapConnectorClass("spec_fake_pdk.json")
public class FakePdkConnector implements TapConnector {

    public static final String SYSTEM_HUB_PROP = "tapdata.it.fakePdk.hub";
    public static final String DISABLED_CAPS_PROP = "tapdata.it.fakePdk.disabledCapabilities";

    private volatile String hubKey;
    private final AtomicBoolean stopped = new AtomicBoolean(false);

    @Override
    public void init(TapConnectionContext connectionContext) {
        stopped.set(false);
        DataMap cfg = connectionContext != null ? connectionContext.getConnectionConfig() : null;
        this.hubKey = cfg != null ? cfg.getString("hubKey") : null;
    }

    @Override
    public void stop(TapConnectionContext connectionContext) {
        stopped.set(true);
    }

    @Override
    public void discoverSchema(
            TapConnectionContext connectionContext,
            List<String> tables,
            int tableSize,
            Consumer<List<TapTable>> consumer) {
        Map<String, Object> state = stateOf(connectionContext);
        @SuppressWarnings("unchecked")
        Map<String, TapTable> tableMap = (Map<String, TapTable>) state.get("tables");
        if (tableMap == null || tableMap.isEmpty()) {
            return;
        }
        List<TapTable> batch = new ArrayList<>();
        for (Map.Entry<String, TapTable> entry : tableMap.entrySet()) {
            if (tables != null && !tables.isEmpty() && !tables.contains(entry.getKey())) {
                continue;
            }
            batch.add(entry.getValue());
            if (tableSize > 0 && batch.size() >= tableSize) {
                consumer.accept(new ArrayList<>(batch));
                batch.clear();
            }
        }
        if (!batch.isEmpty()) {
            consumer.accept(batch);
        }
    }

    @Override
    public ConnectionOptions connectionTest(TapConnectionContext connectionContext, Consumer<TestItem> consumer) {
        Map<String, Object> state = stateOf(connectionContext);
        @SuppressWarnings("unchecked")
        List<TestItem> items = (List<TestItem>) state.get("testItems");
        if (items != null && !items.isEmpty()) {
            for (TestItem item : items) {
                consumer.accept(item);
            }
        } else {
            consumer.accept(new TestItem("FakePDK Connection", TestItem.RESULT_SUCCESSFULLY, "OK"));
        }
        return ConnectionOptions.create();
    }

    @Override
    public int tableCount(TapConnectionContext connectionContext) {
        Map<String, Object> state = stateOf(connectionContext);
        @SuppressWarnings("unchecked")
        Map<String, TapTable> tableMap = (Map<String, TapTable>) state.get("tables");
        return tableMap == null ? 0 : tableMap.size();
    }

    @Override
    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecRegistry) {
        Set<String> disabled = parseDisabledCaps();
        if (!disabled.contains("batchCount")) {
            functions.supportBatchCount(this::batchCount);
        }
        if (!disabled.contains("batchRead")) {
            functions.supportBatchRead(this::batchRead);
        }
        if (!disabled.contains("streamRead")) {
            functions.supportStreamRead(this::streamRead);
        }
        if (!disabled.contains("streamReadOneByOne")) {
            functions.supportOneByOneStreamRead(this::streamReadOneByOne);
        }
        if (!disabled.contains("processControl")) {
            functions.supportProcessControlFunction(this::processControl);
        }
        if (!disabled.contains("timestampToStreamOffset")) {
            functions.supportTimestampToStreamOffset(this::timestampToStreamOffset);
        }
        if (!disabled.contains("flushOffset")) {
            functions.supportFlushOffsetFunction(this::flushOffset);
        }
        if (!disabled.contains("getStreamOffset")) {
            functions.supportGetStreamOffsetFunction(this::getStreamOffset);
        }
        if (!disabled.contains("writeRecord")) {
            functions.supportWriteRecord(this::writeRecord);
        }
        if (!disabled.contains("createTableV2")) {
            functions.supportCreateTableV2(this::createTable);
        }
        if (!disabled.contains("dropTable")) {
            functions.supportDropTable(this::dropTable);
        }
        if (!disabled.contains("clearTable")) {
            functions.supportClearTable(this::clearTable);
        }
        if (!disabled.contains("newField")) {
            functions.supportNewFieldFunction(this::newField);
        }
        if (!disabled.contains("dropField")) {
            functions.supportDropFieldFunction(this::dropField);
        }
        if (!disabled.contains("alterFieldName")) {
            functions.supportAlterFieldNameFunction(this::alterFieldName);
        }
        if (!disabled.contains("alterFieldAttributes")) {
            functions.supportAlterFieldAttributesFunction(this::alterFieldAttributes);
        }
        if (!disabled.contains("queryByAdvanceFilter")) {
            functions.supportQueryByAdvanceFilter(this::queryByAdvanceFilter);
        }
        if (!disabled.contains("countByPartitionFilter")) {
            functions.supportCountByPartitionFilterFunction(this::countByPartitionFilter);
        }
        if (!disabled.contains("queryHashByAdvanceFilter")) {
            functions.supportQueryHashByAdvanceFilterFunction(this::queryHashByAdvanceFilter);
        }
        if (!disabled.contains("executeCommand")) {
            functions.supportExecuteCommandFunction(this::executeCommand);
        }
    }

    private long batchCount(TapConnectorContext ctx, TapTable table) {
        Map<String, Object> state = stateOf(ctx);
        captureInspectCall(state, "batchCount", table != null ? table.getId() : null, null, null);
        @SuppressWarnings("unchecked")
        Map<String, List<Map<String, Object>>> rowsByTable =
                (Map<String, List<Map<String, Object>>>) state.get("batchRows");
        if (rowsByTable == null || table == null) {
            return 0L;
        }
        List<Map<String, Object>> rows = rowsByTable.get(table.getId());
        return rows == null ? 0L : rows.size();
    }

    // ==================== 校验 4 大 PDK 函数实现（含异构排序/类型画像与深拷贝） ====================

    private void queryByAdvanceFilter(
            TapConnectorContext ctx,
            TapAdvanceFilter filter,
            TapTable table,
            Consumer<FilterResults> consumer) throws Throwable {
        Map<String, Object> state = stateOf(ctx);
        String tableId = table != null ? table.getId() : null;
        captureInspectCall(state, "queryByAdvanceFilter", tableId, filter, null);

        Map<String, Object> profile = inspectProfile(state);
        int errorAtBatch = profile.get("queryErrorAtBatch") instanceof Number n ? n.intValue() : 0;
        if (errorAtBatch <= 0) {
            maybeThrowOnce(profile, "queryErrorOnce");
        }

        List<Map<String, Object>> matched = filterAndSortRows(state, profile, tableId, filter);
        Projection projection = filter != null ? filter.getProjection() : null;
        int chunkSize = profile.get("queryBatchChunkSize") instanceof Number n && n.intValue() > 0
                ? n.intValue()
                : Math.max(1, matched.size());

        if (matched.isEmpty()) {
            FilterResults empty = new FilterResults();
            empty.setFilter(filter);
            consumer.accept(empty);
            return;
        }

        int batchIdx = 0;
        for (int i = 0; i < matched.size(); i += chunkSize) {
            if (stopped.get() || Thread.currentThread().isInterrupted()) {
                return;
            }
            if (errorAtBatch > 0 && batchIdx == errorAtBatch) {
                maybeThrowOnce(profile, "queryErrorOnce");
            }
            int end = Math.min(matched.size(), i + chunkSize);
            FilterResults fr = new FilterResults();
            fr.setFilter(filter);
            for (int j = i; j < end; j++) {
                fr.add(applyProjectionAndProfile(matched.get(j), projection, profile));
            }
            consumer.accept(fr);
            batchIdx++;
        }
    }

    private long countByPartitionFilter(
            TapConnectorContext ctx,
            TapTable table,
            TapAdvanceFilter filter) {
        Map<String, Object> state = stateOf(ctx);
        String tableId = table != null ? table.getId() : null;
        captureInspectCall(state, "countByPartitionFilter", tableId, filter, null);
        Map<String, Object> profile = inspectProfile(state);
        return filterAndSortRows(state, profile, tableId, filter).size();
    }

    private void queryHashByAdvanceFilter(
            TapConnectorContext ctx,
            TapAdvanceFilter filter,
            TapTable table,
            Consumer<TapHashResult<String>> consumer) throws Throwable {
        Map<String, Object> state = stateOf(ctx);
        String tableId = table != null ? table.getId() : null;
        captureInspectCall(state, "queryHashByAdvanceFilter", tableId, filter, null);
        Map<String, Object> profile = inspectProfile(state);
        maybeThrowOnce(profile, "hashErrorOnce");

        String hashMode = String.valueOf(profile.getOrDefault("hashMode", "COMPUTE"));
        if ("NO_CALLBACK".equalsIgnoreCase(hashMode)) {
            return;
        }
        if ("FIXED".equalsIgnoreCase(hashMode)) {
            Object fixed = profile.get("hashFixedValue");
            consumer.accept(TapHashResult.create().withHash(fixed == null ? null : String.valueOf(fixed)));
            return;
        }

        List<Map<String, Object>> rows = filterAndSortRows(state, profile, tableId, filter);
        if (rows.isEmpty()) {
            consumer.accept(TapHashResult.create().withHash(null));
            return;
        }
        // 计算与物理行序无关的确定性 SHA-256 摘要（仅取表模型有效字段）
        List<String> canonicalRows = new ArrayList<>(rows.size());
        Set<String> allowedFields = (table != null && table.getNameFieldMap() != null && !table.getNameFieldMap().isEmpty())
                ? table.getNameFieldMap().keySet()
                : null;
        for (Map<String, Object> r : rows) {
            TreeMap<String, String> sorted = new TreeMap<>();
            for (Map.Entry<String, Object> e : r.entrySet()) {
                if (allowedFields != null && !allowedFields.contains(e.getKey())) {
                    continue;
                }
                sorted.put(e.getKey(), canonicalValue(e.getValue()));
            }
            canonicalRows.add(sorted.toString());
        }
        Collections.sort(canonicalRows);
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        for (String line : canonicalRows) {
            md.update(line.getBytes(StandardCharsets.UTF_8));
            md.update((byte) '\n');
        }
        byte[] digest = md.digest();
        StringBuilder hex = new StringBuilder(digest.length * 2);
        for (byte b : digest) {
            hex.append(Character.forDigit((b >> 4) & 0xF, 16));
            hex.append(Character.forDigit(b & 0xF, 16));
        }
        consumer.accept(TapHashResult.create().withHash(hex.toString()));
    }

    @SuppressWarnings("unchecked")
    private void executeCommand(
            TapConnectorContext ctx,
            TapExecuteCommand command,
            Consumer<ExecuteResult> consumer) throws Throwable {
        Map<String, Object> state = stateOf(ctx);
        captureInspectCall(state, "executeCommand", null, null, command);

        Map<String, Object> params = command != null && command.getParams() != null
                ? command.getParams()
                : Collections.emptyMap();
        String sql = params.get("sql") != null ? String.valueOf(params.get("sql")).trim() : "";

        Map<String, Map<String, Object>> stubs = (Map<String, Map<String, Object>>) state.get("customQueryStubs");
        Map<String, Object> stub = null;
        if (stubs != null) {
            stub = stubs.get(sql);
            if (stub == null) {
                stub = stubs.get("*");
            }
        }
        if (stub == null) {
            consumer.accept(new ExecuteResult<>().error(new IllegalStateException("FakePdk 未配置自定义查询桩: " + sql)));
            return;
        }

        AtomicBoolean cancelInvoked = (AtomicBoolean) stub.get("cancelInvoked");
        AtomicBoolean cancelled = new AtomicBoolean(false);
        Object regCancel = params.get("inspectRegisterCancel");
        if (regCancel instanceof Consumer<?> c) {
            ((Consumer<Runnable>) c).accept(() -> {
                cancelled.set(true);
                if (cancelInvoked != null) {
                    cancelInvoked.set(true);
                }
            });
        }

        long delayMs = stub.get("delayMs") instanceof Number n ? n.longValue() : 0L;
        if (delayMs > 0L) {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(delayMs);
            while (System.nanoTime() < deadline && !cancelled.get() && !stopped.get()) {
                Thread.sleep(20L);
            }
            if (cancelled.get()) {
                return;
            }
        }

        Object colObj = stub.get("columns");
        Object colConsumerObj = params.get("inspectColumns");
        if (colObj instanceof List<?> cols && colConsumerObj instanceof Consumer<?> cc) {
            List<Map<String, String>> copyCols = new ArrayList<>();
            for (Object item : cols) {
                if (item instanceof Map<?, ?> m) {
                    Map<String, String> cm = new LinkedHashMap<>();
                    m.forEach((k, v) -> cm.put(String.valueOf(k), v == null ? null : String.valueOf(v)));
                    copyCols.add(cm);
                }
            }
            ((Consumer<List<Map<String, String>>>) cc).accept(copyCols);
        }

        Object errObj = stub.get("error");
        if (errObj instanceof Throwable t) {
            consumer.accept(new ExecuteResult<>().error(t));
            return;
        }

        Object batchesObj = stub.get("batches");
        if (batchesObj instanceof List<?> batches) {
            for (Object batchObj : batches) {
                if (cancelled.get() || stopped.get() || Thread.currentThread().isInterrupted()) {
                    return;
                }
                if (batchObj instanceof List<?> rows) {
                    List<Map<String, Object>> copied = new ArrayList<>(rows.size());
                    for (Object r : rows) {
                        if (r instanceof Map<?, ?> rm) {
                            copied.add((Map<String, Object>) deepCopyValue(rm));
                        }
                    }
                    consumer.accept(new ExecuteResult<>().result(copied));
                }
            }
        } else {
            consumer.accept(new ExecuteResult<>().result(Collections.emptyList()));
        }
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> filterAndSortRows(
            Map<String, Object> state,
            Map<String, Object> profile,
            String tableId,
            TapAdvanceFilter filter) {
        Map<String, List<Map<String, Object>>> rowsByTable =
                (Map<String, List<Map<String, Object>>>) state.get("batchRows");
        if (rowsByTable == null || tableId == null) {
            return Collections.emptyList();
        }
        List<Map<String, Object>> raw = rowsByTable.get(tableId);
        if (raw == null || raw.isEmpty()) {
            return Collections.emptyList();
        }

        List<Map<String, Object>> filtered = new ArrayList<>(raw.size());
        for (Map<String, Object> row : raw) {
            if (matchesFilter(row, filter)) {
                filtered.add(row);
            }
        }

        List<SortOn> sortOnList = filter != null ? filter.getSortOnList() : null;
        if (sortOnList != null && !sortOnList.isEmpty()) {
            Map<String, String> collateByField = new HashMap<>();
            if (filter.getCollateList() != null) {
                for (Collate c : filter.getCollateList()) {
                    if (c != null && c.getFieldName() != null && c.getCollateName() != null) {
                        collateByField.put(c.getFieldName(), c.getCollateName());
                    }
                }
            }
            String defaultSortMode = String.valueOf(profile.getOrDefault("defaultSortMode", "BINARY"));
            String defaultNullSort = String.valueOf(profile.getOrDefault("defaultNullSort", "NULLS_FIRST"));
            boolean honorCollate = !Boolean.FALSE.equals(profile.get("honorCollate"));
            boolean honorNullSort = !Boolean.FALSE.equals(profile.get("honorNullSort"));

            filtered.sort((r1, r2) -> {
                for (SortOn s : sortOnList) {
                    String key = s.getKey();
                    Object v1 = r1.get(key);
                    Object v2 = r2.get(key);
                    boolean nullsFirst = resolveNullsFirst(s.getNullSort(), defaultNullSort, honorNullSort);
                    if (v1 == null && v2 == null) {
                        continue;
                    }
                    if (v1 == null) {
                        return nullsFirst ? -1 : 1;
                    }
                    if (v2 == null) {
                        return nullsFirst ? 1 : -1;
                    }
                    String colMode = resolveColumnSortMode(collateByField.get(key), defaultSortMode, honorCollate);
                    int cmp = compareValuesByMode(v1, v2, colMode);
                    if (cmp != 0) {
                        return s.getSort() == SortOn.DESCENDING ? -cmp : cmp;
                    }
                }
                return 0;
            });
        }

        int skip = (filter != null && filter.getSkip() != null && filter.getSkip() > 0) ? filter.getSkip() : 0;
        int limit = (filter != null && filter.getLimit() != null && filter.getLimit() > 0)
                ? filter.getLimit()
                : filtered.size();
        if (skip >= filtered.size()) {
            return Collections.emptyList();
        }
        return new ArrayList<>(filtered.subList(skip, Math.min(filtered.size(), skip + limit)));
    }

    private static boolean resolveNullsFirst(int requestedNullSort, String defaultNullSort, boolean honorNullSort) {
        if (honorNullSort) {
            if (requestedNullSort == SortOn.NULLS_FIRST) {
                return true;
            }
            if (requestedNullSort == SortOn.NULLS_LAST) {
                return false;
            }
        }
        return !"NULLS_LAST".equalsIgnoreCase(defaultNullSort);
    }

    private static String resolveColumnSortMode(String requestedCollate, String defaultSortMode, boolean honorCollate) {
        if (honorCollate && requestedCollate != null && !requestedCollate.isBlank()) {
            String lower = requestedCollate.toLowerCase(Locale.ROOT);
            if ("c".equals(lower) || lower.contains("bin") || lower.contains("utf8_bin") || lower.contains("posix")) {
                return "BINARY";
            }
            if (lower.contains("_ci") || lower.contains("case_insensitive")) {
                return "CASE_INSENSITIVE";
            }
        }
        return defaultSortMode;
    }

    private static int compareValuesByMode(Object v1, Object v2, String sortMode) {
        if (v1 instanceof Number && v2 instanceof Number) {
            return new BigDecimal(v1.toString()).compareTo(new BigDecimal(v2.toString()));
        }
        if (v1 instanceof Instant i1 && v2 instanceof Instant i2) {
            return i1.compareTo(i2);
        }
        if (v1 instanceof java.util.Date d1 && v2 instanceof java.util.Date d2) {
            return d1.compareTo(d2);
        }
        if (v1 instanceof byte[] b1 && v2 instanceof byte[] b2) {
            return Arrays.compareUnsigned(b1, b2);
        }
        String s1 = String.valueOf(v1);
        String s2 = String.valueOf(v2);
        if ("CASE_INSENSITIVE".equalsIgnoreCase(sortMode)) {
            int ci = s1.compareToIgnoreCase(s2);
            if (ci != 0) {
                return ci;
            }
            // 同字母小写排大写前（a, A, b, B），与 BINARY（A, B, a, b）形成确定性对照
            return -s1.compareTo(s2);
        }
        if ("PG_LOCALE".equalsIgnoreCase(sortMode)) {
            // 模拟 en_US.UTF-8 弱标点与大小写折叠权重
            String n1 = s1.replaceAll("[-_\\s]", "").toLowerCase(Locale.ROOT);
            String n2 = s2.replaceAll("[-_\\s]", "").toLowerCase(Locale.ROOT);
            int p = n1.compareTo(n2);
            return p != 0 ? p : -s1.compareTo(s2);
        }
        return s1.compareTo(s2);
    }

    private static boolean matchesFilter(Map<String, Object> row, TapAdvanceFilter filter) {
        if (filter == null) {
            return true;
        }
        if (filter.getMatch() != null && !filter.getMatch().isEmpty()) {
            for (Map.Entry<String, Object> e : filter.getMatch().entrySet()) {
                if ("customCommand".equals(e.getKey())) {
                    continue;
                }
                Object actual = row.get(e.getKey());
                Object expected = e.getValue();
                if (!valuesEqualForFilter(actual, expected)) {
                    return false;
                }
            }
        }
        if (filter.getOperators() != null && !filter.getOperators().isEmpty()) {
            for (QueryOperator op : filter.getOperators()) {
                if (op == null || op.getKey() == null) {
                    continue;
                }
                Object actual = row.get(op.getKey());
                Object expected = op.getValue();
                int code = op.getOperator();
                if (code == 5) { // EQ
                    if (!valuesEqualForFilter(actual, expected)) {
                        return false;
                    }
                    continue;
                }
                if (actual == null || expected == null) {
                    return false;
                }
                int cmp = compareValuesByMode(actual, expected, "BINARY");
                if (code == QueryOperator.GT && !(cmp > 0)) {
                    return false;
                }
                if (code == QueryOperator.GTE && !(cmp >= 0)) {
                    return false;
                }
                if (code == QueryOperator.LT && !(cmp < 0)) {
                    return false;
                }
                if (code == QueryOperator.LTE && !(cmp <= 0)) {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean valuesEqualForFilter(Object actual, Object expected) {
        if (actual == null && expected == null) {
            return true;
        }
        if (actual == null || expected == null) {
            return false;
        }
        if (actual instanceof Number && expected instanceof Number) {
            return new BigDecimal(actual.toString()).compareTo(new BigDecimal(expected.toString())) == 0;
        }
        return Objects.equals(String.valueOf(actual), String.valueOf(expected));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> applyProjectionAndProfile(
            Map<String, Object> row, Projection projection, Map<String, Object> profile) {
        boolean emptyAsNull = Boolean.TRUE.equals(profile.get("emptyStringAsNull"));
        Map<String, Object> out = new LinkedHashMap<>();
        Set<String> include = projection != null && projection.getIncludeFields() != null && !projection.getIncludeFields().isEmpty()
                ? new HashSet<>(projection.getIncludeFields()) : null;
        Set<String> exclude = projection != null && projection.getExcludeFields() != null && !projection.getExcludeFields().isEmpty()
                ? new HashSet<>(projection.getExcludeFields()) : null;
        for (Map.Entry<String, Object> e : row.entrySet()) {
            String k = e.getKey();
            if (include != null && !include.contains(k)) {
                continue;
            }
            if (exclude != null && exclude.contains(k)) {
                continue;
            }
            Object v = deepCopyValue(e.getValue());
            if (emptyAsNull && v instanceof String s && s.isEmpty()) {
                v = null;
            }
            out.put(k, v);
        }
        return out;
    }

    private static Object deepCopyValue(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Map<?, ?> m) {
            Map<Object, Object> copy = new LinkedHashMap<>();
            m.forEach((k, v) -> copy.put(k, deepCopyValue(v)));
            return copy;
        }
        if (value instanceof List<?> l) {
            List<Object> copy = new ArrayList<>(l.size());
            for (Object item : l) {
                copy.add(deepCopyValue(item));
            }
            return copy;
        }
        if (value instanceof byte[] bytes) {
            return Arrays.copyOf(bytes, bytes.length);
        }
        return value;
    }

    private static String canonicalValue(Object v) {
        if (v == null) {
            return "NULL";
        }
        if (v instanceof byte[] b) {
            return "BYTES:" + Arrays.toString(b);
        }
        if (v instanceof Number) {
            return "NUM:" + new BigDecimal(v.toString()).stripTrailingZeros().toPlainString();
        }
        return v.getClass().getSimpleName() + ":" + v;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> inspectProfile(Map<String, Object> state) {
        Object p = state.get("inspectProfile");
        return p instanceof Map<?, ?> m ? (Map<String, Object>) m : Collections.emptyMap();
    }

    @SuppressWarnings("unchecked")
    private static void captureInspectCall(
            Map<String, Object> state,
            String method,
            String tableId,
            TapAdvanceFilter filter,
            TapExecuteCommand cmd) {
        List<Map<String, Object>> calls = (List<Map<String, Object>>) state.get("capturedInspectCalls");
        if (calls == null) {
            return;
        }
        Map<String, Object> snap = new LinkedHashMap<>();
        snap.put("method", method);
        snap.put("table", tableId);
        if (filter != null) {
            List<Map<String, Object>> sortList = new ArrayList<>();
            if (filter.getSortOnList() != null) {
                for (SortOn s : filter.getSortOnList()) {
                    Map<String, Object> sm = new LinkedHashMap<>();
                    sm.put("key", s.getKey());
                    sm.put("sort", s.getSort());
                    sm.put("nullSort", s.getNullSort());
                    sortList.add(Collections.unmodifiableMap(sm));
                }
            }
            snap.put("sortOn", Collections.unmodifiableList(sortList));

            List<Map<String, String>> collateList = new ArrayList<>();
            if (filter.getCollateList() != null) {
                for (Collate c : filter.getCollateList()) {
                    Map<String, String> cm = new LinkedHashMap<>();
                    cm.put("fieldName", c.getFieldName());
                    cm.put("collateName", c.getCollateName());
                    collateList.add(Collections.unmodifiableMap(cm));
                }
            }
            snap.put("collates", Collections.unmodifiableList(collateList));

            Map<String, Object> matchCopy = new LinkedHashMap<>();
            if (filter.getMatch() != null) {
                filter.getMatch().forEach((k, v) -> matchCopy.put(k, deepCopyValue(v)));
            }
            snap.put("match", Collections.unmodifiableMap(matchCopy));

            List<Map<String, Object>> opList = new ArrayList<>();
            if (filter.getOperators() != null) {
                for (QueryOperator op : filter.getOperators()) {
                    Map<String, Object> om = new LinkedHashMap<>();
                    om.put("key", op.getKey());
                    om.put("operator", op.getOperator());
                    om.put("value", deepCopyValue(op.getValue()));
                    opList.add(Collections.unmodifiableMap(om));
                }
            }
            snap.put("operators", Collections.unmodifiableList(opList));
        }
        if (cmd != null) {
            snap.put("command", cmd.getCommand());
            if (cmd.getParams() != null && cmd.getParams().get("sql") != null) {
                snap.put("sql", String.valueOf(cmd.getParams().get("sql")));
            }
        }
        calls.add(Collections.unmodifiableMap(snap));
    }

    private void batchRead(
            TapConnectorContext ctx,
            TapTable table,
            Object offsetState,
            int eventBatchSize,
            BiConsumer<List<TapEvent>, Object> eventsOffsetConsumer) throws Throwable {
        Map<String, Object> state = stateOf(ctx);
        maybeThrowOnce(state, "batchReadError");
        @SuppressWarnings("unchecked")
        Map<String, List<Map<String, Object>>> rowsByTable =
                (Map<String, List<Map<String, Object>>>) state.get("batchRows");
        if (rowsByTable == null || table == null) {
            return;
        }
        List<Map<String, Object>> rows = rowsByTable.getOrDefault(table.getId(), Collections.emptyList());
        int batchSize = Math.max(1, eventBatchSize);
        int startIndex = offsetState instanceof Number n ? n.intValue() : 0;
        List<TapEvent> batch = new ArrayList<>(Math.min(batchSize, rows.size()));
        for (int i = startIndex; i < rows.size(); i++) {
            if (stopped.get() || Thread.currentThread().isInterrupted()) {
                return;
            }
            TapInsertRecordEvent ev = TapInsertRecordEvent.create()
                    .table(table.getId())
                    .after(new LinkedHashMap<>(rows.get(i)))
                    .referenceTime(System.currentTimeMillis());
            batch.add(ev);
            if (batch.size() >= batchSize) {
                eventsOffsetConsumer.accept(new ArrayList<>(batch), i + 1);
                batch.clear();
            }
        }
        if (!batch.isEmpty()) {
            eventsOffsetConsumer.accept(batch, rows.size());
        }
    }

    private void streamRead(
            TapConnectorContext ctx,
            List<String> tableList,
            Object offsetState,
            int recordSize,
            StreamReadConsumer consumer) throws Throwable {
        Map<String, Object> state = stateOf(ctx);
        recordStreamStart(state, "streamReadInvocations", tableList);
        @SuppressWarnings("unchecked")
        List<TapEvent> streamLog = (List<TapEvent>) state.get("streamLog");
        Object streamSignal = state.get("streamSignal");
        int cursor = resolveStartSeq(offsetState);
        int batchLimit = Math.max(1, recordSize);
        consumer.streamReadStarted();
        try {
            while (!stopped.get() && !Thread.currentThread().isInterrupted()) {
                maybeThrowOnce(state, "streamReadError");
                int available = streamLog == null ? 0 : streamLog.size();
                if (available <= cursor) {
                    if (streamSignal != null) {
                        synchronized (streamSignal) {
                            if (streamLog.size() <= cursor && !stopped.get()) {
                                streamSignal.wait(100L);
                            }
                        }
                    }
                    continue;
                }
                int end = Math.min(available, cursor + batchLimit);
                List<TapEvent> batch = new ArrayList<>(end - cursor);
                for (int i = cursor; i < end; i++) {
                    batch.add(streamLog.get(i));
                }
                cursor = end;
                Object batchesObj = state.get("streamReadConsumerBatches");
                if (batchesObj instanceof AtomicInteger ai) {
                    ai.incrementAndGet();
                }
                consumer.accept(batch, buildStreamOffset(state, cursor));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            consumer.streamReadEnded();
        }
    }

    private void streamReadOneByOne(
            TapConnectorContext ctx,
            List<String> tableList,
            Object offsetState,
            StreamReadOneByOneConsumer consumer) throws Throwable {
        Map<String, Object> state = stateOf(ctx);
        recordStreamStart(state, "streamReadOneByOneInvocations", tableList);
        @SuppressWarnings("unchecked")
        List<TapEvent> streamLog = (List<TapEvent>) state.get("streamLog");
        Object streamSignal = state.get("streamSignal");
        int cursor = resolveStartSeq(offsetState);
        consumer.streamReadStarted();
        try {
            while (!stopped.get() && !Thread.currentThread().isInterrupted()) {
                maybeThrowOnce(state, "streamReadError");
                int available = streamLog == null ? 0 : streamLog.size();
                if (available <= cursor) {
                    if (streamSignal != null) {
                        synchronized (streamSignal) {
                            if (streamLog.size() <= cursor && !stopped.get()) {
                                streamSignal.wait(100L);
                            }
                        }
                    }
                    continue;
                }
                while (cursor < available && !stopped.get() && !Thread.currentThread().isInterrupted()) {
                    TapEvent ev = streamLog.get(cursor);
                    cursor++;
                    consumer.accept(ev, buildStreamOffset(state, cursor));
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            consumer.streamReadEnded();
        }
    }

    private static Map<String, Object> buildStreamOffset(Map<String, Object> state, int seq) {
        Map<String, Object> offset = new LinkedHashMap<>();
        offset.put("seq", (long) seq);
        Object padObj = state.get("streamOffsetPadding");
        if (padObj instanceof AtomicReference<?> ref && ref.get() instanceof String pad && !pad.isEmpty()) {
            offset.put("pad", pad);
        }
        return offset;
    }

    @SuppressWarnings("unchecked")
    private void processControl(TapConnectorContext ctx, ControlEvent controlEvent) throws Throwable {
        Map<String, Object> state = stateOf(ctx);
        maybeThrowOnce(state, "processControlError");
        List<Map<String, Object>> captured = (List<Map<String, Object>>) state.get("processControlEvents");
        if (captured != null && controlEvent != null) {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("type", controlEvent.getClass().getSimpleName());
            if (controlEvent instanceof HeartbeatEvent hb) {
                entry.put("referenceTime", hb.getReferenceTime());
            }
            if (controlEvent.getInfo() != null) {
                Map<String, Object> infoCopy = new LinkedHashMap<>();
                controlEvent.getInfo().forEach((k, v) -> infoCopy.put(String.valueOf(k), deepCopyValue(v)));
                entry.put("info", infoCopy);
            }
            captured.add(Collections.unmodifiableMap(entry));
        }
    }

    @SuppressWarnings("unchecked")
    private static void recordStreamStart(Map<String, Object> state, String counterKey, List<String> tableList) {
        Object counterObj = state.get(counterKey);
        if (counterObj instanceof AtomicInteger ai) {
            ai.incrementAndGet();
        }
        Object tablesObj = state.get("lastStreamReadTables");
        if (tablesObj instanceof List<?> list) {
            List<String> target = (List<String>) list;
            target.clear();
            if (tableList != null) {
                target.addAll(tableList);
            }
        }
    }

    private static int resolveStartSeq(Object offsetState) {
        if (offsetState instanceof Map<?, ?> map) {
            Object seq = map.get("seq");
            if (seq instanceof Number n && n.intValue() > 0) {
                return n.intValue();
            }
        } else if (offsetState instanceof Number n && n.intValue() > 0) {
            return n.intValue();
        }
        return 0;
    }

    @SuppressWarnings("unchecked")
    private Object timestampToStreamOffset(TapConnectorContext ctx, Long offsetStartTime) throws Throwable {
        Map<String, Object> state = stateOf(ctx);
        List<String> args = (List<String>) state.get("capturedTimestampToStreamOffsetArgs");
        if (args != null) {
            args.add(offsetStartTime == null ? "<NULL>" : String.valueOf(offsetStartTime));
        }
        maybeThrowOnce(state, "timestampToStreamOffsetErrorOnce");
        maybeThrowPersistent(state, "timestampToStreamOffsetPersistentError");
        long ts = offsetStartTime != null ? offsetStartTime : System.currentTimeMillis();
        return new LinkedHashMap<>(Map.of("ts", ts, "seq", 0L));
    }

    @SuppressWarnings("unchecked")
    private void flushOffset(TapConnectorContext ctx, Object offset) {
        Map<String, Object> state = stateOf(ctx);
        Object attemptsObj = state.get("flushOffsetAttempts");
        if (attemptsObj instanceof AtomicInteger ai) {
            ai.incrementAndGet();
        }
        maybeThrowOnceRuntime(state, "flushOffsetErrorOnce");
        maybeThrowPersistentRuntime(state, "flushOffsetPersistentError");
        List<Object> flushed = (List<Object>) state.get("flushedOffsets");
        if (flushed != null) {
            flushed.add(deepCopyValue(offset));
        }
    }

    @SuppressWarnings("unchecked")
    private Object getStreamOffset(TapConnectorContext ctx, String offsetString) {
        Map<String, Object> state = stateOf(ctx);
        List<String> args = (List<String>) state.get("capturedGetStreamOffsetArgs");
        if (args != null) {
            args.add(offsetString == null ? "<NULL>" : offsetString);
        }
        Map<String, Throwable> errors = (Map<String, Throwable>) state.get("getStreamOffsetErrors");
        if (errors != null) {
            Throwable err = offsetString != null ? errors.get(offsetString) : null;
            if (err == null) {
                err = errors.get("*");
            }
            if (err != null) {
                rethrowUnchecked(err);
            }
        }
        Map<String, Object> responses = (Map<String, Object>) state.get("getStreamOffsetResponses");
        if (responses != null) {
            Object resp = offsetString != null ? responses.get(offsetString) : null;
            if (resp == null) {
                resp = responses.get("*");
            }
            if ("__NULL__".equals(resp)) {
                return null;
            }
            if (resp != null) {
                return deepCopyValue(resp);
            }
        }
        if (offsetString != null && offsetString.startsWith("seq:")) {
            long seq = Long.parseLong(offsetString.substring(4).trim());
            return new LinkedHashMap<>(Map.of("seq", seq));
        }
        throw new IllegalArgumentException("Unsupported stream offset string: " + offsetString);
    }

    private static void maybeThrowOnceRuntime(Map<String, Object> state, String errorKey) {
        @SuppressWarnings("unchecked")
        AtomicReference<Throwable> ref = (AtomicReference<Throwable>) state.get(errorKey);
        if (ref != null) {
            Throwable err = ref.getAndSet(null);
            if (err != null) {
                rethrowUnchecked(err);
            }
        }
    }

    private static void maybeThrowPersistentRuntime(Map<String, Object> state, String errorKey) {
        @SuppressWarnings("unchecked")
        AtomicReference<Throwable> ref = (AtomicReference<Throwable>) state.get(errorKey);
        if (ref != null) {
            Throwable err = ref.get();
            if (err != null) {
                rethrowUnchecked(err);
            }
        }
    }

    private static void rethrowUnchecked(Throwable err) {
        if (err instanceof RuntimeException re) {
            throw re;
        }
        if (err instanceof Error error) {
            throw error;
        }
        throw new RuntimeException(err);
    }

    private static void maybeThrowPersistent(Map<String, Object> state, String errorKey) throws Throwable {
        @SuppressWarnings("unchecked")
        AtomicReference<Throwable> ref = (AtomicReference<Throwable>) state.get(errorKey);
        if (ref != null) {
            Throwable err = ref.get();
            if (err != null) {
                throw err;
            }
        }
    }

    private void writeRecord(
            TapConnectorContext ctx,
            List<TapRecordEvent> tapRecordEvents,
            TapTable table,
            Consumer<WriteListResult<TapRecordEvent>> writeListResultConsumer) throws Throwable {
        Map<String, Object> state = stateOf(ctx);
        Object attemptsObj = state.get("writeAttempts");
        if (attemptsObj instanceof AtomicInteger ai) {
            ai.incrementAndGet();
        }
        AtomicLong delayMs = (AtomicLong) state.get("writeDelayMs");
        if (delayMs != null && delayMs.get() > 0) {
            Thread.sleep(delayMs.get());
        }
        @SuppressWarnings("unchecked")
        AtomicReference<List<Object>> fatalOnce = (AtomicReference<List<Object>>) state.get("writeLogFatalOnce");
        if (fatalOnce != null) {
            List<Object> payload = fatalOnce.getAndSet(null);
            if (payload != null && !payload.isEmpty() && ctx != null && ctx.getLog() != null) {
                String msg = String.valueOf(payload.get(0));
                Object[] args = payload.size() > 1 ? payload.subList(1, payload.size()).toArray() : new Object[0];
                ctx.getLog().fatal(msg, args);
            }
        }
        @SuppressWarnings("unchecked")
        AtomicReference<List<Object>> errLogOnce = (AtomicReference<List<Object>>) state.get("writeLogErrorOnce");
        if (errLogOnce != null) {
            List<Object> payload = errLogOnce.getAndSet(null);
            if (payload != null && !payload.isEmpty() && ctx != null && ctx.getLog() != null) {
                String msg = String.valueOf(payload.get(0));
                Object[] args = payload.size() > 1 ? payload.subList(1, payload.size()).toArray() : new Object[0];
                ctx.getLog().error(msg, args);
            }
        }
        maybeThrowOnce(state, "writeError");
        maybeThrowPersistent(state, "writeErrorPersistent");
        @SuppressWarnings("unchecked")
        Map<String, Throwable> rowErrors = (Map<String, Throwable>) state.get("writeRowErrors");
        if (rowErrors != null && !rowErrors.isEmpty() && tapRecordEvents != null) {
            for (TapRecordEvent ev : tapRecordEvents) {
                Map<String, Object> payload = null;
                if (ev instanceof TapInsertRecordEvent ins) {
                    payload = ins.getAfter();
                } else if (ev instanceof TapUpdateRecordEvent upd) {
                    payload = upd.getAfter();
                } else if (ev instanceof TapDeleteRecordEvent del) {
                    payload = del.getBefore();
                }
                if (payload != null) {
                    for (Map.Entry<String, Object> fieldEntry : payload.entrySet()) {
                        Throwable rowErr = rowErrors.get(fieldEntry.getKey() + "=" + fieldEntry.getValue());
                        if (rowErr != null) {
                            throw rowErr;
                        }
                    }
                }
            }
        }

        @SuppressWarnings("unchecked")
        List<TapRecordEvent> written = (List<TapRecordEvent>) state.get("writtenRecords");
        @SuppressWarnings("unchecked")
        Map<String, Map<String, Map<String, Object>>> targetTables =
                (Map<String, Map<String, Map<String, Object>>>) state.get("targetState");

        String tableId = table != null ? table.getId() : "unknown";
        List<String> pkFields = resolvePrimaryKeyFields(table);
        Map<String, Map<String, Object>> tableStore = targetTables != null
                ? targetTables.computeIfAbsent(tableId, k -> new ConcurrentHashMap<>())
                : null;

        WriteListResult<TapRecordEvent> result = new WriteListResult<>();
        long inserted = 0;
        long modified = 0;
        long removed = 0;
        for (TapRecordEvent ev : tapRecordEvents) {
            if (written != null) {
                written.add(ev);
            }
            if (ev instanceof TapInsertRecordEvent ins) {
                inserted++;
                if (tableStore != null && ins.getAfter() != null) {
                    String key = extractCompositeKey(ins.getAfter(), pkFields, tableStore.size());
                    tableStore.put(key, new LinkedHashMap<>(ins.getAfter()));
                }
            } else if (ev instanceof TapUpdateRecordEvent upd) {
                modified++;
                boolean alertMissingBefore = state.get("alertOnMissingBefore") instanceof AtomicBoolean ab && ab.get();
                if (alertMissingBefore && (upd.getBefore() == null || upd.getBefore().isEmpty()) && ctx != null && ctx.getLog() != null) {
                    ctx.getLog().alert("Missing before-image in CDC update for table " + tableId);
                }
                if (tableStore != null && upd.getAfter() != null) {
                    if (upd.getBefore() != null) {
                        String oldKey = extractCompositeKey(upd.getBefore(), pkFields, -1);
                        if (oldKey != null) {
                            tableStore.remove(oldKey);
                        }
                    }
                    String newKey = extractCompositeKey(upd.getAfter(), pkFields, tableStore.size());
                    tableStore.put(newKey, new LinkedHashMap<>(upd.getAfter()));
                }
            } else if (ev instanceof TapDeleteRecordEvent del) {
                removed++;
                if (tableStore != null && del.getBefore() != null) {
                    String key = extractCompositeKey(del.getBefore(), pkFields, -1);
                    if (key != null) {
                        tableStore.remove(key);
                    }
                }
            }
        }
        result.insertedCount(inserted).modifiedCount(modified).removedCount(removed);
        writeListResultConsumer.accept(result);
    }

    private CreateTableOptions createTable(TapConnectorContext ctx, TapCreateTableEvent event) {
        Map<String, Object> state = stateOf(ctx);
        recordDdl(state, event);
        @SuppressWarnings("unchecked")
        Set<String> created = (Set<String>) state.get("createdTables");
        if (created != null && event != null && event.getTableId() != null) {
            created.add(event.getTableId());
        }
        CreateTableOptions opts = new CreateTableOptions();
        opts.setTableExists(false);
        return opts;
    }

    private void dropTable(TapConnectorContext ctx, TapDropTableEvent event) {
        Map<String, Object> state = stateOf(ctx);
        recordDdl(state, event);
        if (event != null && event.getTableId() != null) {
            @SuppressWarnings("unchecked")
            Set<String> dropped = (Set<String>) state.get("droppedTables");
            if (dropped != null) {
                dropped.add(event.getTableId());
            }
            @SuppressWarnings("unchecked")
            Map<String, Map<String, Map<String, Object>>> targetTables =
                    (Map<String, Map<String, Map<String, Object>>>) state.get("targetState");
            if (targetTables != null) {
                targetTables.remove(event.getTableId());
            }
        }
    }

    private void clearTable(TapConnectorContext ctx, TapClearTableEvent event) {
        Map<String, Object> state = stateOf(ctx);
        recordDdl(state, event);
        if (event != null && event.getTableId() != null) {
            @SuppressWarnings("unchecked")
            Set<String> cleared = (Set<String>) state.get("clearedTables");
            if (cleared != null) {
                cleared.add(event.getTableId());
            }
            @SuppressWarnings("unchecked")
            Map<String, Map<String, Map<String, Object>>> targetTables =
                    (Map<String, Map<String, Map<String, Object>>>) state.get("targetState");
            if (targetTables != null && targetTables.containsKey(event.getTableId())) {
                targetTables.get(event.getTableId()).clear();
            }
        }
    }

    private void newField(TapConnectorContext ctx, TapNewFieldEvent event) {
        recordDdl(stateOf(ctx), event);
    }

    private void dropField(TapConnectorContext ctx, TapDropFieldEvent event) {
        recordDdl(stateOf(ctx), event);
    }

    private void alterFieldName(TapConnectorContext ctx, TapAlterFieldNameEvent event) {
        recordDdl(stateOf(ctx), event);
    }

    private void alterFieldAttributes(TapConnectorContext ctx, TapAlterFieldAttributesEvent event) {
        recordDdl(stateOf(ctx), event);
    }

    private static void recordDdl(Map<String, Object> state, TapEvent event) {
        if (event == null) {
            return;
        }
        @SuppressWarnings("unchecked")
        List<TapEvent> ddlEvents = (List<TapEvent>) state.get("ddlEvents");
        if (ddlEvents != null) {
            ddlEvents.add(event);
        }
    }

    private static void maybeThrowOnce(Map<String, Object> state, String errorKey) throws Throwable {
        @SuppressWarnings("unchecked")
        AtomicReference<Throwable> ref = (AtomicReference<Throwable>) state.get(errorKey);
        if (ref != null) {
            Throwable err = ref.getAndSet(null);
            if (err != null) {
                throw err;
            }
        }
    }

    private static List<String> resolvePrimaryKeyFields(TapTable table) {
        if (table != null && table.primaryKeys() != null && !table.primaryKeys().isEmpty()) {
            return new ArrayList<>(table.primaryKeys());
        }
        return Collections.singletonList("id");
    }

    private static String extractCompositeKey(Map<String, Object> row, List<String> pkFields, int fallbackIndex) {
        if (pkFields.size() == 1) {
            String pkField = pkFields.get(0);
            Object val = row.get(pkField);
            if (val == null && !"id".equals(pkField)) {
                val = row.get("id");
            }
            if (val == null) {
                val = row.get("_id");
            }
            if (val != null) {
                return String.valueOf(val);
            }
            return fallbackIndex >= 0 ? "_row_" + fallbackIndex : null;
        }
        StringBuilder sb = new StringBuilder();
        boolean anyPresent = false;
        for (int i = 0; i < pkFields.size(); i++) {
            if (i > 0) {
                sb.append('|');
            }
            Object v = row.get(pkFields.get(i));
            if (v != null) {
                anyPresent = true;
                sb.append(v);
            }
        }
        if (anyPresent) {
            return sb.toString();
        }
        return fallbackIndex >= 0 ? "_row_" + fallbackIndex : null;
    }

    private static Set<String> parseDisabledCaps() {
        String raw = System.getProperty(DISABLED_CAPS_PROP, "");
        if (raw == null || raw.isBlank()) {
            return Collections.emptySet();
        }
        Set<String> set = new HashSet<>();
        Arrays.stream(raw.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .forEach(set::add);
        return set;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> stateOf(TapConnectionContext ctx) {
        String key = this.hubKey;
        if ((key == null || key.isBlank()) && ctx != null && ctx.getConnectionConfig() != null) {
            key = ctx.getConnectionConfig().getString("hubKey");
        }
        Object hubObj = System.getProperties().get(SYSTEM_HUB_PROP);
        if (hubObj instanceof Map<?, ?> hubMap && key != null) {
            Object entry = hubMap.get(key);
            if (entry instanceof Map<?, ?> stateMap) {
                return (Map<String, Object>) stateMap;
            }
        }
        throw new IllegalStateException("FakePdkHub 未在当前 JVM 注册 hubKey=" + key
                + "（跨独立子进程任务请使用真实 MongoDB/PostgreSQL，避免静默空读空写假绿）");
    }
}
