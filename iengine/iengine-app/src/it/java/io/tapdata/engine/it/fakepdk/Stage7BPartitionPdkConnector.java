package io.tapdata.engine.it.fakepdk;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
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
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.common.vo.TapPartitionResult;
import io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

@TapConnectorClass("spec_stage7b_part.json")
public class Stage7BPartitionPdkConnector implements TapConnector {

    public static final String PART_HUB_PROP = "tapdata.it.stage7b.part.hub";

    private volatile String hubKey;
    private final AtomicBoolean streamStopped = new AtomicBoolean(false);

    @Override
    public void init(TapConnectionContext connectionContext) {
        DataMap cfg = connectionContext != null ? connectionContext.getConnectionConfig() : null;
        this.hubKey = cfg != null ? cfg.getString("hubKey") : null;
        this.streamStopped.set(false);
    }

    @Override
    public void stop(TapConnectionContext connectionContext) {
        this.streamStopped.set(true);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void discoverSchema(
            TapConnectionContext ctx,
            List<String> tables,
            int tableSize,
            Consumer<List<TapTable>> consumer) {
        Map<String, Object> st = resolveState(ctx);
        Map<String, TapTable> tableMap = (Map<String, TapTable>) st.get("tables");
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
        consumer.accept(new TestItem("Stage7B PartitionPDK", TestItem.RESULT_SUCCESSFULLY, "OK"));
        return ConnectionOptions.create();
    }

    @Override
    @SuppressWarnings("unchecked")
    public int tableCount(TapConnectionContext ctx) {
        Map<String, Object> st = resolveState(ctx);
        Map<String, TapTable> tableMap = (Map<String, TapTable>) st.get("tables");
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
        functions.supportCreateTableV2(this::createTableV2);
        functions.supportDropTable(this::dropTable);
        functions.supportClearTable(this::clearTable);
        functions.supportCreatePartitionTableFunction(this::createPartitionTable);
        functions.supportCreateSubPartitionTableFunction(this::createSubPartitionTable);
        functions.supportDropPartitionTableFunction(this::dropPartitionTable);
        functions.supportQueryPartitionTablesByParentName(this::queryPartitionTablesByParentName);
        functions.supportNewFieldFunction(this::newField);
        functions.supportAlterFieldNameFunction(this::alterFieldName);
        functions.supportAlterFieldAttributesFunction(this::alterFieldAttributes);
        functions.supportDropFieldFunction(this::dropField);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> resolveState(TapConnectionContext ctx) {
        String key = this.hubKey;
        if ((key == null || key.isBlank()) && ctx != null && ctx.getConnectionConfig() != null) {
            key = ctx.getConnectionConfig().getString("hubKey");
        }
        if (key == null || key.isBlank()) {
            throw new IllegalStateException("Stage7BPartitionPdkConnector missing hubKey in connection config");
        }
        Object hubObj = System.getProperties().get(PART_HUB_PROP);
        if (!(hubObj instanceof Map<?, ?> hub)) {
            throw new IllegalStateException("Stage7BPartitionPdkConnector hub registry not initialized for key=" + key);
        }
        Object stateObj = hub.get(key);
        if (!(stateObj instanceof Map<?, ?> state)) {
            throw new IllegalStateException("Stage7BPartitionPdkConnector missing hub state for key=" + key);
        }
        return (Map<String, Object>) state;
    }

    @SuppressWarnings("unchecked")
    private void getTableNames(TapConnectionContext ctx, int batchSize, Consumer<List<String>> consumer) {
        Map<String, Object> st = resolveState(ctx);
        Map<String, TapTable> tables = (Map<String, TapTable>) st.get("tables");
        if (tables != null && !tables.isEmpty()) {
            consumer.accept(new ArrayList<>(tables.keySet()));
        }
    }

    @SuppressWarnings("unchecked")
    private long batchCount(TapConnectorContext ctx, TapTable table) {
        Map<String, Object> st = resolveState(ctx);
        Map<String, List<Map<String, Object>>> data = (Map<String, List<Map<String, Object>>>) st.get("batchRows");
        if (data == null || table == null) {
            return 0L;
        }
        List<Map<String, Object>> rows = data.get(table.getId());
        return rows == null ? 0L : rows.size();
    }

    @SuppressWarnings("unchecked")
    private void batchRead(
            TapConnectorContext ctx,
            TapTable table,
            Object offsetState,
            int eventBatchSize,
            BiConsumer<List<TapEvent>, Object> eventsOffsetConsumer) {
        Map<String, Object> st = resolveState(ctx);
        Map<String, List<Map<String, Object>>> data = (Map<String, List<Map<String, Object>>>) st.get("batchRows");
        List<Map<String, Object>> rows = data == null ? null : data.get(table.getId());
        if (rows == null || rows.isEmpty()) {
            return;
        }
        List<TapEvent> events = new ArrayList<>(rows.size());
        long now = System.currentTimeMillis();
        for (Map<String, Object> row : rows) {
            events.add(TapInsertRecordEvent.create()
                    .init()
                    .table(table.getId())
                    .after(new LinkedHashMap<>(row))
                    .referenceTime(now));
        }
        eventsOffsetConsumer.accept(events, Collections.singletonMap("done", true));
    }

    private Object timestampToStreamOffset(TapConnectorContext ctx, Long offsetStartTime) {
        return Collections.singletonMap("seq", 0L);
    }

    @SuppressWarnings("unchecked")
    private void streamRead(
            TapConnectorContext ctx,
            List<String> tableList,
            Object offsetState,
            int recordSize,
            StreamReadConsumer consumer) throws Throwable {
        Map<String, Object> st = resolveState(ctx);
        List<List<TapEvent>> streamQueue = (List<List<TapEvent>>) st.get("streamBatches");
        AtomicLong seq = (AtomicLong) st.get("streamSeq");
        consumer.streamReadStarted();
        while (!streamStopped.get() && !Thread.currentThread().isInterrupted()) {
            List<TapEvent> batch = null;
            if (streamQueue != null) {
                synchronized (streamQueue) {
                    if (!streamQueue.isEmpty()) {
                        batch = streamQueue.remove(0);
                    }
                }
            }
            if (batch != null && !batch.isEmpty()) {
                long nextSeq = seq != null ? seq.incrementAndGet() : 1L;
                consumer.accept(batch, Collections.singletonMap("seq", nextSeq));
                continue;
            }
            try {
                if (streamQueue != null) {
                    synchronized (streamQueue) {
                        if (streamQueue.isEmpty() && !streamStopped.get()) {
                            streamQueue.wait(50L);
                        }
                    }
                } else {
                    break;
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void queryPartitionTablesByParentName(
            TapConnectorContext ctx,
            List<TapTable> tables,
            Consumer<Collection<TapPartitionResult>> consumer) {
        Map<String, Object> st = resolveState(ctx);
        Map<String, List<String>> mapping = (Map<String, List<String>>) st.get("partitionChildren");
        if (mapping == null || tables == null) {
            return;
        }
        List<TapPartitionResult> results = new ArrayList<>();
        for (TapTable t : tables) {
            if (t == null) {
                continue;
            }
            List<String> subs = mapping.get(t.getId());
            if (subs != null) {
                results.add(TapPartitionResult.create(t.getId()).addAllSubTable(subs));
            }
        }
        if (!results.isEmpty()) {
            consumer.accept(results);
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
    private CreateTableOptions createPartitionTable(TapConnectorContext ctx, TapCreateTableEvent event) {
        Map<String, Object> st = resolveState(ctx);
        List<String> calls = (List<String>) st.get("createMasterCalls");
        if (calls != null) {
            calls.add(event.getTableId());
        }
        List<String> methodLog = (List<String>) st.get("methodLog");
        if (methodLog != null) {
            methodLog.add("CREATE_MASTER:" + event.getTableId());
        }
        Map<String, TapTable> masterEvents = (Map<String, TapTable>) st.get("createdMasterTables");
        if (masterEvents != null && event.getTable() != null) {
            masterEvents.put(event.getTableId(), event.getTable());
        }
        Set<String> created = (Set<String>) st.get("createdTables");
        if (created != null) {
            created.add(event.getTableId());
        }
        return new CreateTableOptions().tableExists(false);
    }

    @SuppressWarnings("unchecked")
    private CreateTableOptions createSubPartitionTable(
            TapConnectorContext ctx,
            TapCreateTableEvent masterTableEvent,
            String subTableId) {
        Map<String, Object> st = resolveState(ctx);
        List<String> calls = (List<String>) st.get("createSubCalls");
        if (calls != null) {
            calls.add(masterTableEvent.getTableId() + "->" + subTableId);
        }
        List<String> methodLog = (List<String>) st.get("methodLog");
        if (methodLog != null) {
            methodLog.add("CREATE_SUB:" + masterTableEvent.getTableId() + "->" + subTableId);
        }
        Set<String> created = (Set<String>) st.get("createdTables");
        if (created != null) {
            created.add(subTableId);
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
    private void dropPartitionTable(TapConnectorContext ctx, TapDropTableEvent event) throws Exception {
        Map<String, Object> st = resolveState(ctx);
        AtomicReference<Exception> errRef = (AtomicReference<Exception>) st.get("dropPartitionError");
        if (errRef != null) {
            Exception ex = errRef.get();
            if (ex != null) {
                throw ex;
            }
        }
        List<String> calls = (List<String>) st.get("dropPartitionCalls");
        if (calls != null) {
            calls.add(event.getTableId());
        }
        List<String> methodLog = (List<String>) st.get("methodLog");
        if (methodLog != null) {
            methodLog.add("DROP_PARTITION:" + event.getTableId());
        }
        Set<String> dropped = (Set<String>) st.get("droppedTables");
        if (dropped != null) {
            dropped.add(event.getTableId());
        }
    }

    @SuppressWarnings("unchecked")
    private void clearTable(TapConnectorContext ctx, TapClearTableEvent event) {
        Map<String, Object> st = resolveState(ctx);
        List<String> methodLog = (List<String>) st.get("methodLog");
        if (methodLog != null) {
            methodLog.add("CLEAR:" + event.getTableId());
        }
    }

    @SuppressWarnings("unchecked")
    private void writeRecord(
            TapConnectorContext ctx,
            List<TapRecordEvent> events,
            TapTable table,
            Consumer<WriteListResult<TapRecordEvent>> resultConsumer) {
        Map<String, Object> st = resolveState(ctx);
        List<Map<String, Object>> writeCalls = (List<Map<String, Object>>) st.get("writeCalls");
        long inserted = 0L;
        long modified = 0L;
        long removed = 0L;
        List<Map<String, Object>> captured = new ArrayList<>();
        for (TapRecordEvent e : events) {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("tableId", e.getTableId());
            entry.put("partitionMasterTableId", e.getPartitionMasterTableId());
            entry.put("namespaces", e.getNamespaces() == null ? null : new ArrayList<>(e.getNamespaces()));
            entry.put("targetTable", table == null ? null : table.getId());
            if (e instanceof TapInsertRecordEvent ins) {
                entry.put("op", "I");
                entry.put("after", ins.getAfter() == null ? null : new LinkedHashMap<>(ins.getAfter()));
                inserted++;
            } else if (e instanceof TapUpdateRecordEvent upd) {
                entry.put("op", "U");
                entry.put("before", upd.getBefore() == null ? null : new LinkedHashMap<>(upd.getBefore()));
                entry.put("after", upd.getAfter() == null ? null : new LinkedHashMap<>(upd.getAfter()));
                modified++;
            } else if (e instanceof TapDeleteRecordEvent del) {
                entry.put("op", "D");
                entry.put("before", del.getBefore() == null ? null : new LinkedHashMap<>(del.getBefore()));
                removed++;
            }
            captured.add(entry);
        }
        if (writeCalls != null) {
            writeCalls.addAll(captured);
        }
        resultConsumer.accept(new WriteListResult<TapRecordEvent>()
                .insertedCount(inserted)
                .modifiedCount(modified)
                .removedCount(removed));
    }

    @SuppressWarnings("unchecked")
    private void newField(TapConnectorContext ctx, TapNewFieldEvent event) {
        List<String> methodLog = (List<String>) resolveState(ctx).get("methodLog");
        if (methodLog != null) {
            methodLog.add("NEW_FIELD:" + event.getTableId());
        }
    }

    @SuppressWarnings("unchecked")
    private void alterFieldName(TapConnectorContext ctx, TapAlterFieldNameEvent event) {
        List<String> methodLog = (List<String>) resolveState(ctx).get("methodLog");
        if (methodLog != null) {
            methodLog.add("ALTER_FIELD_NAME:" + event.getTableId());
        }
    }

    @SuppressWarnings("unchecked")
    private void alterFieldAttributes(TapConnectorContext ctx, TapAlterFieldAttributesEvent event) {
        List<String> methodLog = (List<String>) resolveState(ctx).get("methodLog");
        if (methodLog != null) {
            methodLog.add("ALTER_FIELD_ATTR:" + event.getTableId());
        }
    }

    @SuppressWarnings("unchecked")
    private void dropField(TapConnectorContext ctx, TapDropFieldEvent event) {
        List<String> methodLog = (List<String>) resolveState(ctx).get("methodLog");
        if (methodLog != null) {
            methodLog.add("DROP_FIELD:" + event.getTableId());
        }
    }
}
