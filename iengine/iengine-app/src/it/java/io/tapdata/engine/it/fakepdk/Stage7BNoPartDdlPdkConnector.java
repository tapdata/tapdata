package io.tapdata.engine.it.fakepdk;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.ddl.table.TapClearTableEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropTableEvent;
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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

@TapConnectorClass("spec_stage7b_nopartddl.json")
public class Stage7BNoPartDdlPdkConnector implements TapConnector {

    public static final String PART_HUB_PROP = Stage7BPartitionPdkConnector.PART_HUB_PROP;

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
    @SuppressWarnings("unchecked")
    public void discoverSchema(
            TapConnectionContext ctx,
            List<String> tables,
            int tableSize,
            Consumer<List<TapTable>> consumer) {
        Map<String, TapTable> tableMap = (Map<String, TapTable>) resolveState(ctx).get("tables");
        if (tableMap == null || tableMap.isEmpty()) {
            return;
        }
        List<TapTable> batch = new ArrayList<>();
        for (Map.Entry<String, TapTable> e : tableMap.entrySet()) {
            if (tables != null && !tables.isEmpty() && !tables.contains(e.getKey())) {
                continue;
            }
            batch.add(e.getValue());
        }
        if (!batch.isEmpty()) {
            consumer.accept(batch);
        }
    }

    @Override
    public ConnectionOptions connectionTest(TapConnectionContext ctx, Consumer<TestItem> consumer) {
        consumer.accept(new TestItem("Stage7B NoPartDdlPDK", TestItem.RESULT_SUCCESSFULLY, "OK"));
        return ConnectionOptions.create();
    }

    @Override
    @SuppressWarnings("unchecked")
    public int tableCount(TapConnectionContext ctx) {
        Map<String, TapTable> tableMap = (Map<String, TapTable>) resolveState(ctx).get("tables");
        return tableMap == null ? 0 : tableMap.size();
    }

    @Override
    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecRegistry) {
        functions.supportGetTableNamesFunction(this::getTableNames);
        functions.supportWriteRecord(this::writeRecord);
        functions.supportCreateTableV2(this::createTableV2);
        functions.supportDropTable(this::dropTable);
        functions.supportClearTable(this::clearTable);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> resolveState(TapConnectionContext ctx) {
        String key = this.hubKey;
        if ((key == null || key.isBlank()) && ctx != null && ctx.getConnectionConfig() != null) {
            key = ctx.getConnectionConfig().getString("hubKey");
        }
        if (key == null || key.isBlank()) {
            throw new IllegalStateException("Stage7BNoPartDdlPdkConnector missing hubKey in connection config");
        }
        Object hubObj = System.getProperties().get(PART_HUB_PROP);
        if (!(hubObj instanceof Map<?, ?> hub)) {
            throw new IllegalStateException("Stage7BNoPartDdlPdkConnector hub registry not initialized for key=" + key);
        }
        Object stateObj = hub.get(key);
        if (!(stateObj instanceof Map<?, ?> state)) {
            throw new IllegalStateException("Stage7BNoPartDdlPdkConnector missing hub state for key=" + key);
        }
        return (Map<String, Object>) state;
    }

    @SuppressWarnings("unchecked")
    private void getTableNames(TapConnectionContext ctx, int batchSize, Consumer<List<String>> consumer) {
        Map<String, TapTable> tables = (Map<String, TapTable>) resolveState(ctx).get("tables");
        if (tables != null && !tables.isEmpty()) {
            consumer.accept(new ArrayList<>(tables.keySet()));
        }
    }

    @SuppressWarnings("unchecked")
    private CreateTableOptions createTableV2(TapConnectorContext ctx, TapCreateTableEvent event) {
        Map<String, Object> st = resolveState(ctx);
        List<String> calls = (List<String>) st.get("createNormalCalls");
        if (calls != null) {
            calls.add(event.getTableId());
        }
        List<String> methodLog = (List<String>) st.get("methodLog");
        if (methodLog != null) {
            methodLog.add("CREATE_NORMAL:" + event.getTableId());
        }
        Set<String> created = (Set<String>) st.get("createdTables");
        if (created != null) {
            created.add(event.getTableId());
        }
        return new CreateTableOptions().tableExists(false);
    }

    @SuppressWarnings("unchecked")
    private void dropTable(TapConnectorContext ctx, TapDropTableEvent event) {
        Map<String, Object> st = resolveState(ctx);
        List<String> calls = (List<String>) st.get("dropNormalCalls");
        if (calls != null) {
            calls.add(event.getTableId());
        }
        List<String> methodLog = (List<String>) st.get("methodLog");
        if (methodLog != null) {
            methodLog.add("DROP_NORMAL:" + event.getTableId());
        }
        Set<String> dropped = (Set<String>) st.get("droppedTables");
        if (dropped != null) {
            dropped.add(event.getTableId());
        }
    }

    @SuppressWarnings("unchecked")
    private void clearTable(TapConnectorContext ctx, TapClearTableEvent event) {
        List<String> methodLog = (List<String>) resolveState(ctx).get("methodLog");
        if (methodLog != null) {
            methodLog.add("CLEAR:" + event.getTableId());
        }
    }

    private void writeRecord(
            TapConnectorContext ctx,
            List<TapRecordEvent> events,
            TapTable table,
            Consumer<WriteListResult<TapRecordEvent>> resultConsumer) {
        resolveState(ctx);
        resultConsumer.accept(new WriteListResult<TapRecordEvent>().insertedCount(events.size()));
    }
}
