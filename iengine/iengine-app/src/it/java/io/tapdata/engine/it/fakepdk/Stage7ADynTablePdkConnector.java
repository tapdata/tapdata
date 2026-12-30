package io.tapdata.engine.it.fakepdk;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.TapConnector;
import io.tapdata.pdk.apis.annotations.TapConnectorClass;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * Wave 1 Stage 7A（动态加减表）专用内存 Fake-PDK 连接器（支持 {@code GetTableNamesFunction} 分页、
 * 自定义模型发现、故障注入与流读记录）。缺 {@code hubKey}/Hub/State 时显式抛 {@link IllegalStateException}。
 */
@TapConnectorClass("spec_stage7a_dyn.json")
public class Stage7ADynTablePdkConnector implements TapConnector {

    public static final String HUB_PROP = "tapdata.it.stage7a.hub";

    private volatile String hubKey;

    @Override
    public void init(TapConnectionContext connectionContext) {
        DataMap cfg = connectionContext != null ? connectionContext.getConnectionConfig() : null;
        this.hubKey = cfg != null ? cfg.getString("hubKey") : null;
    }

    @Override
    public void stop(TapConnectionContext connectionContext) {
    }

    @Override
    public void discoverSchema(
            TapConnectionContext connectionContext,
            List<String> tables,
            int tableSize,
            Consumer<List<TapTable>> consumer) {
        Map<String, Object> state = requireState(connectionContext);
        @SuppressWarnings("unchecked")
        List<List<String>> discoverBatches = (List<List<String>>) state.get("discoverBatches");
        if (discoverBatches != null) {
            discoverBatches.add(tables == null ? Collections.emptyList() : new ArrayList<>(tables));
        }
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
        requireState(connectionContext);
        consumer.accept(new TestItem("Stage7ADynPDK Connection", TestItem.RESULT_SUCCESSFULLY, "OK"));
        return ConnectionOptions.create();
    }

    @Override
    public int tableCount(TapConnectionContext connectionContext) {
        Map<String, Object> state = requireState(connectionContext);
        @SuppressWarnings("unchecked")
        Map<String, TapTable> tableMap = (Map<String, TapTable>) state.get("tables");
        return tableMap == null ? 0 : tableMap.size();
    }

    @Override
    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecRegistry) {
        functions.supportGetTableNamesFunction(this::getTableNames);
        functions.supportBatchCount(this::batchCount);
        functions.supportBatchRead(this::batchRead);
        functions.supportStreamRead(this::streamRead);
        functions.supportTimestampToStreamOffset(this::timestampToStreamOffset);
        functions.supportWriteRecord(this::writeRecord);
        functions.supportCreateTableV2(this::createTable);
        functions.supportDropTable(this::dropTable);
        functions.supportClearTable(this::clearTable);
    }

    private void getTableNames(TapConnectionContext ctx, int batchSize, Consumer<List<String>> consumer) throws Throwable {
        Map<String, Object> state = requireState(ctx);
        AtomicInteger calls = (AtomicInteger) state.get("getTableNamesCalls");
        if (calls != null) {
            calls.incrementAndGet();
        }
        @SuppressWarnings("unchecked")
        AtomicReference<Runnable> hookRef = (AtomicReference<Runnable>) state.get("getTableNamesHookOnce");
        if (hookRef != null) {
            Runnable hook = hookRef.getAndSet(null);
            if (hook != null) {
                hook.run();
            }
        }
        @SuppressWarnings("unchecked")
        AtomicReference<Throwable> errorOnce = (AtomicReference<Throwable>) state.get("getTableNamesErrorOnce");
        if (errorOnce != null) {
            Throwable err = errorOnce.getAndSet(null);
            if (err != null) {
                throw err;
            }
        }
        @SuppressWarnings("unchecked")
        AtomicReference<Throwable> errorPersistent = (AtomicReference<Throwable>) state.get("getTableNamesErrorPersistent");
        if (errorPersistent != null) {
            Throwable err = errorPersistent.get();
            if (err != null) {
                throw err;
            }
        }
        @SuppressWarnings("unchecked")
        List<String> names = (List<String>) state.get("tableNames");
        if (names == null || names.isEmpty()) {
            return;
        }
        List<String> snapshot = new ArrayList<>(names);
        int step = batchSize > 0 ? batchSize : snapshot.size();
        for (int i = 0; i < snapshot.size(); i += step) {
            consumer.accept(new ArrayList<>(snapshot.subList(i, Math.min(snapshot.size(), i + step))));
        }
    }

    private long batchCount(TapConnectorContext ctx, TapTable table) {
        Map<String, Object> state = requireState(ctx);
        @SuppressWarnings("unchecked")
        Map<String, List<Map<String, Object>>> rowsByTable = (Map<String, List<Map<String, Object>>>) state.get("batchRows");
        if (rowsByTable == null || table == null) {
            return 0L;
        }
        List<Map<String, Object>> rows = rowsByTable.get(table.getId());
        return rows == null ? 0L : rows.size();
    }

    private void batchRead(
            TapConnectorContext ctx,
            TapTable table,
            Object offsetState,
            int eventBatchSize,
            BiConsumer<List<TapEvent>, Object> consumer) {
        Map<String, Object> state = requireState(ctx);
        @SuppressWarnings("unchecked")
        Map<String, List<Map<String, Object>>> rowsByTable = (Map<String, List<Map<String, Object>>>) state.get("batchRows");
        if (rowsByTable == null || table == null) {
            return;
        }
        List<Map<String, Object>> rows = rowsByTable.get(table.getId());
        if (rows == null || rows.isEmpty()) {
            return;
        }
        List<TapEvent> batch = new ArrayList<>();
        int step = Math.max(1, eventBatchSize);
        long now = System.currentTimeMillis();
        for (int i = 0; i < rows.size(); i++) {
            TapInsertRecordEvent ev = TapInsertRecordEvent.create()
                    .table(table.getId())
                    .after(new LinkedHashMap<>(rows.get(i)))
                    .referenceTime(now);
            ev.setTime(now);
            batch.add(ev);
            if (batch.size() >= step) {
                consumer.accept(new ArrayList<>(batch), i + 1);
                batch.clear();
            }
        }
        if (!batch.isEmpty()) {
            consumer.accept(batch, rows.size());
        }
    }

    private void streamRead(
            TapConnectorContext ctx,
            List<String> tableList,
            Object offsetState,
            int recordSize,
            StreamReadConsumer consumer) throws InterruptedException {
        Map<String, Object> state = requireState(ctx);
        AtomicInteger calls = (AtomicInteger) state.get("streamReadCalls");
        if (calls != null) {
            calls.incrementAndGet();
        }
        @SuppressWarnings("unchecked")
        List<String> lastTables = (List<String>) state.get("lastStreamReadTables");
        if (lastTables != null) {
            lastTables.clear();
            if (tableList != null) {
                lastTables.addAll(tableList);
            }
        }
        consumer.streamReadStarted();
        Object signal = state.get("streamSignal");
        while (!Thread.currentThread().isInterrupted()) {
            synchronized (signal) {
                signal.wait(500L);
            }
        }
    }

    private Object timestampToStreamOffset(TapConnectorContext ctx, Long offsetStartTime) {
        requireState(ctx);
        Map<String, Object> offset = new LinkedHashMap<>();
        offset.put("seq", 0L);
        return offset;
    }

    private void writeRecord(
            TapConnectorContext ctx,
            List<TapRecordEvent> records,
            TapTable table,
            Consumer<WriteListResult<TapRecordEvent>> consumer) {
        Map<String, Object> state = requireState(ctx);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> written = (List<Map<String, Object>>) state.get("written");
        if (written != null && records != null) {
            for (TapRecordEvent rec : records) {
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("table", table != null ? table.getId() : rec.getTableId());
                entry.put("type", rec.getClass().getSimpleName());
                written.add(entry);
            }
        }
        consumer.accept(new WriteListResult<TapRecordEvent>().insertedCount(records == null ? 0 : records.size()));
    }

    private CreateTableOptions createTable(TapConnectorContext ctx, io.tapdata.entity.event.ddl.table.TapCreateTableEvent event) {
        Map<String, Object> state = requireState(ctx);
        @SuppressWarnings("unchecked")
        List<String> created = (List<String>) state.get("createdTables");
        if (created != null && event != null && event.getTableId() != null) {
            created.add(event.getTableId());
        }
        return new CreateTableOptions().tableExists(false);
    }

    private void dropTable(TapConnectorContext ctx, io.tapdata.entity.event.ddl.table.TapDropTableEvent event) {
        requireState(ctx);
    }

    private void clearTable(TapConnectorContext ctx, io.tapdata.entity.event.ddl.table.TapClearTableEvent event) {
        requireState(ctx);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> requireState(TapConnectionContext ctx) {
        String key = this.hubKey;
        if (key == null && ctx != null && ctx.getConnectionConfig() != null) {
            key = ctx.getConnectionConfig().getString("hubKey");
        }
        if (key == null || key.isBlank()) {
            throw new IllegalStateException("Stage7ADynTablePdkConnector missing hubKey in connection config");
        }
        Object rawHub = System.getProperties().get(HUB_PROP);
        if (!(rawHub instanceof ConcurrentHashMap<?, ?> hub)) {
            throw new IllegalStateException("Stage7ADynTablePdkConnector missing hub registry at " + HUB_PROP);
        }
        Object state = hub.get(key);
        if (!(state instanceof Map<?, ?> map)) {
            throw new IllegalStateException("Stage7ADynTablePdkConnector missing state for hubKey=" + key);
        }
        return (Map<String, Object>) map;
    }
}
