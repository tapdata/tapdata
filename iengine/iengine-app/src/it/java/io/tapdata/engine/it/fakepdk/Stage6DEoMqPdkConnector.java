package io.tapdata.engine.it.fakepdk;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.table.TapAlterTableTTLEvent;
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

@TapConnectorClass("spec_stage6d_eo_mq.json")
public class Stage6DEoMqPdkConnector implements TapConnector {

    public static final String EO_HUB_PROP = Stage6DEoPdkConnector.EO_HUB_PROP;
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
        consumer.accept(new TestItem("Stage6D EO MQ", TestItem.RESULT_SUCCESSFULLY, "OK"));
        return ConnectionOptions.create();
    }

    @Override
    public int tableCount(TapConnectionContext ctx) {
        return 0;
    }

    @Override
    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecRegistry) {
        functions.supportCreateTableV2(this::createTable);
        functions.supportTransactionBeginFunction(this::begin);
        functions.supportTransactionCommitFunction(this::commit);
        functions.supportTransactionRollbackFunction(this::rollback);
        functions.supportAlterTableTTLFunction(this::alterTableTTL);
        functions.supportBatchRead(this::batchRead);
        functions.supportWriteRecord(this::writeRecord);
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
        throw new IllegalStateException("Stage6D EoEndpoint MQ hub not found for key=" + key);
    }

    private CreateTableOptions createTable(TapConnectorContext ctx, TapCreateTableEvent event) {
        List<String> created = list(state(ctx), "createdTables");
        if (created != null && event != null && event.getTable() != null) {
            created.add(event.getTable().getId());
        }
        return new CreateTableOptions().tableExists(false);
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

    private void alterTableTTL(TapConnectorContext ctx, TapAlterTableTTLEvent event) {
        List<Map<String, Object>> ttlEvents = list(state(ctx), "ttlEvents");
        if (ttlEvents != null && event != null) {
            Map<String, Object> rec = new LinkedHashMap<>();
            rec.put("tableId", event.getTableId());
            rec.put("duration", event.getDuration());
            ttlEvents.add(rec);
        }
    }

    @SuppressWarnings("unchecked")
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
        Object supplierObj = st.get("batchReadSupplier");
        List<Map<String, Object>> rows;
        if (supplierObj instanceof java.util.function.Function<?, ?> fn && table != null) {
            rows = ((java.util.function.Function<String, List<Map<String, Object>>>) fn).apply(table.getId());
        } else {
            rows = list(st, "batchReadRows");
        }
        if (rows != null && !rows.isEmpty()) {
            List<TapEvent> batch = new ArrayList<>();
            for (Map<String, Object> row : rows) {
                batch.add(TapInsertRecordEvent.create().table(table.getId()).after(new LinkedHashMap<>(row)));
            }
            consumer.accept(batch, offset);
        }
    }

    @SuppressWarnings("unchecked")
    private void writeRecord(TapConnectorContext ctx, List<TapRecordEvent> events, TapTable table, Consumer<WriteListResult<TapRecordEvent>> consumer) {
        Map<String, Object> st = state(ctx);
        List<Map<String, Object>> writes = list(st, "writes");
        Object writeCallbackObj = st.get("writeConsumer");
        BiConsumer<String, Map<String, Object>> writeCallback = writeCallbackObj instanceof BiConsumer<?, ?> bc
                ? (BiConsumer<String, Map<String, Object>>) bc
                : null;
        if (events != null) {
            for (TapRecordEvent e : events) {
                Map<String, Object> payload = new LinkedHashMap<>();
                if (e instanceof TapInsertRecordEvent ins && ins.getAfter() != null) {
                    payload.putAll(ins.getAfter());
                }
                if (writeCallback != null && table != null) {
                    writeCallback.accept(table.getId(), payload);
                }
                if (writes != null) {
                    Map<String, Object> rec = new LinkedHashMap<>();
                    rec.put("table", table != null ? table.getId() : null);
                    rec.putAll(payload);
                    writes.add(rec);
                }
            }
        }
        WriteListResult<TapRecordEvent> res = new WriteListResult<>();
        res.insertedCount(events == null ? 0 : events.size());
        consumer.accept(res);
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
