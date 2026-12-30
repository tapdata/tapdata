package io.tapdata.engine.it.fakepdk;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.TapConnector;
import io.tapdata.pdk.apis.annotations.TapConnectorClass;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.FilterResults;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

@TapConnectorClass("spec_stage6d_eo.json")
public class Stage6DEoPdkConnector implements TapConnector {

    public static final String EO_HUB_PROP = "tapdata.it.stage6d.eo.hub";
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
    public void discoverSchema(TapConnectionContext ctx, List<String> tables, int tableSize, Consumer<List<TapTable>> consumer) {
    }

    @Override
    public ConnectionOptions connectionTest(TapConnectionContext ctx, Consumer<TestItem> consumer) {
        consumer.accept(new TestItem("Stage6D EO", TestItem.RESULT_SUCCESSFULLY, "OK"));
        return ConnectionOptions.create();
    }

    @Override
    public int tableCount(TapConnectionContext ctx) {
        return 0;
    }

    @Override
    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecRegistry) {
        functions.supportCreateTableV2(this::createTable);
        functions.supportCreateIndex(this::createIndex);
        functions.supportTransactionBeginFunction(this::begin);
        functions.supportTransactionCommitFunction(this::commit);
        functions.supportTransactionRollbackFunction(this::rollback);
        functions.supportQueryByAdvanceFilter(this::queryByAdvanceFilter);
        functions.supportWriteRecord(this::writeRecord);
        functions.supportBatchRead(this::batchRead);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> state(TapConnectionContext ctx) {
        String key = this.hubKey;
        if (key == null && ctx != null && ctx.getConnectionConfig() != null) {
            key = ctx.getConnectionConfig().getString("hubKey");
        }
        Object hub = System.getProperties().get(EO_HUB_PROP);
        if (hub instanceof Map<?, ?> map && key != null) {
            Object st = map.get(key);
            if (st instanceof Map<?, ?> stateMap) {
                return (Map<String, Object>) stateMap;
            }
        }
        throw new IllegalStateException("Stage6D EoEndpoint hub not found for key=" + key);
    }

    private CreateTableOptions createTable(TapConnectorContext ctx, TapCreateTableEvent event) {
        List<String> created = list(state(ctx), "createdTables");
        if (created != null && event != null && event.getTable() != null) {
            created.add(event.getTable().getId());
        }
        return new CreateTableOptions().tableExists(false);
    }

    private void createIndex(TapConnectorContext ctx, TapTable table, TapCreateIndexEvent event) {
        List<String> indexed = list(state(ctx), "createdIndexes");
        if (indexed != null && table != null) {
            indexed.add(table.getId());
        }
    }

    private void begin(TapConnectorContext ctx) {
        inc(state(ctx), "txBegins");
    }

    private void commit(TapConnectorContext ctx) {
        inc(state(ctx), "txCommits");
    }

    private void rollback(TapConnectorContext ctx) {
        inc(state(ctx), "txRollbacks");
    }

    @SuppressWarnings("unchecked")
    private void queryByAdvanceFilter(TapConnectorContext ctx, TapAdvanceFilter filter, TapTable table, Consumer<FilterResults> consumer) {
        Map<String, Object> st = state(ctx);
        List<Map<String, Object>> queries = list(st, "queries");
        if (queries != null) {
            Map<String, Object> q = new LinkedHashMap<>();
            q.put("table", table != null ? table.getId() : null);
            q.put("batchSize", filter != null ? filter.getBatchSize() : null);
            q.put("match", filter != null && filter.getMatch() != null ? new LinkedHashMap<>(filter.getMatch()) : null);
            List<Map<String, Object>> ops = new ArrayList<>();
            if (filter != null && filter.getOperators() != null) {
                filter.getOperators().forEach(op -> {
                    Map<String, Object> item = new LinkedHashMap<>();
                    item.put("key", op.getKey());
                    item.put("op", op.getOperator());
                    item.put("value", op.getValue());
                    ops.add(item);
                });
            }
            q.put("ops", ops);
            queries.add(q);
        }
        List<Map<String, Object>> rows = list(st, "cacheRows");
        FilterResults results = new FilterResults();
        results.setResults(rows == null ? Collections.emptyList() : new ArrayList<>(rows));
        consumer.accept(results);
    }

    private void writeRecord(TapConnectorContext ctx, List<TapRecordEvent> events, TapTable table, Consumer<WriteListResult<TapRecordEvent>> consumer) {
        Map<String, Object> st = state(ctx);
        List<Map<String, Object>> writes = list(st, "writes");
        if (writes != null && events != null) {
            for (TapRecordEvent e : events) {
                Map<String, Object> rec = new LinkedHashMap<>();
                rec.put("table", table != null ? table.getId() : null);
                if (e instanceof TapInsertRecordEvent ins && ins.getAfter() != null) {
                    rec.putAll(ins.getAfter());
                }
                writes.add(rec);
            }
        }
        WriteListResult<TapRecordEvent> res = new WriteListResult<>();
        res.insertedCount(events == null ? 0 : events.size());
        consumer.accept(res);
    }

    private void batchRead(TapConnectorContext ctx, TapTable table, Object offset, int batchSize, BiConsumer<List<TapEvent>, Object> consumer) {
        Map<String, Object> st = state(ctx);
        List<Map<String, Object>> calls = list(st, "batchReadCalls");
        if (calls != null) {
            Map<String, Object> call = new LinkedHashMap<>();
            call.put("table", table != null ? table.getId() : null);
            call.put("offset", offset);
            call.put("batchSize", batchSize);
            calls.add(call);
        }
        List<Map<String, Object>> rows = list(st, "batchReadRows");
        if (rows != null && !rows.isEmpty()) {
            List<TapEvent> batch = new ArrayList<>();
            for (Map<String, Object> row : rows) {
                batch.add(TapInsertRecordEvent.create().table(table.getId()).after(new LinkedHashMap<>(row)));
            }
            consumer.accept(batch, offset);
        }
    }

    private static void inc(Map<String, Object> st, String key) {
        Object val = st.get(key);
        if (val instanceof AtomicInteger ai) {
            ai.incrementAndGet();
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> List<T> list(Map<String, Object> st, String key) {
        Object val = st.get(key);
        return val instanceof List<?> l ? (List<T>) l : null;
    }
}
