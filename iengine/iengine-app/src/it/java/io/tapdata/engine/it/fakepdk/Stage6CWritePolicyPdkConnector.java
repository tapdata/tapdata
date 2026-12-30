package io.tapdata.engine.it.fakepdk;

import io.tapdata.entity.codec.TapCodecsRegistry;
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
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.exception.TapPdkViolateUniqueEx;
import io.tapdata.pdk.apis.TapConnector;
import io.tapdata.pdk.apis.annotations.TapConnectorClass;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connection.TableInfo;
import io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Wave 1 Stage 6C 专用内存虚拟 PDK 连接器：记录写入策略 capability、批切分、事务、索引与异常注入。
 */
@TapConnectorClass("spec_stage6c_write.json")
public class Stage6CWritePolicyPdkConnector implements TapConnector {

    public static final String WRITE_HUB_PROP = "tapdata.it.stage6c.write.hub";
    public static final long SENTINEL_TABLE_INFO_NULL = -1L;
    public static final long SENTINEL_NUM_ROWS_NULL = -2L;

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
            TapConnectionContext ctx,
            List<String> tables,
            int tableSize,
            Consumer<List<TapTable>> consumer) {
        Map<String, Object> st = resolveState(ctx);
        List<String> discovered = (List<String>) st.get("discoveredTableRequests");
        if (discovered != null && tables != null) {
            discovered.addAll(tables);
        }
        Object errRef = st.get("discoverSchemaError");
        if (errRef instanceof AtomicReference<?> ref && ref.get() instanceof RuntimeException re) {
            throw re;
        }
        @SuppressWarnings("unchecked")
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
        consumer.accept(new TestItem("Stage6C WritePDK", TestItem.RESULT_SUCCESSFULLY, "OK"));
        return ConnectionOptions.create();
    }

    @Override
    public int tableCount(TapConnectionContext ctx) {
        Map<String, Object> st = resolveState(ctx);
        @SuppressWarnings("unchecked")
        Map<String, TapTable> tableMap = (Map<String, TapTable>) st.get("tables");
        return tableMap == null ? 0 : tableMap.size();
    }

    @Override
    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecRegistry) {
        functions.supportWriteRecord(this::writeRecord);
        functions.supportCreateTableV2(this::createTable);
        functions.supportDropTable(this::dropTable);
        functions.supportClearTable(this::clearTable);
        functions.supportCreateIndex(this::createIndex);
        functions.supportQueryIndexes(this::queryIndexes);
        functions.supportGetTableInfoFunction(this::getTableInfo);
        functions.supportTransactionBeginFunction(this::transactionBegin);
        functions.supportTransactionCommitFunction(this::transactionCommit);
        functions.supportTransactionRollbackFunction(this::transactionRollback);
        functions.supportNewFieldFunction(this::newField);
        functions.supportDropFieldFunction(this::dropField);
        functions.supportAlterFieldNameFunction(this::alterFieldName);
        functions.supportAlterFieldAttributesFunction(this::alterFieldAttributes);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> resolveState(TapConnectionContext ctx) {
        String key = this.hubKey;
        if (key == null && ctx != null && ctx.getConnectionConfig() != null) {
            key = ctx.getConnectionConfig().getString("hubKey");
        }
        if (key == null || key.isBlank()) {
            throw new IllegalStateException("Stage6CWritePolicyPdkConnector missing hubKey in connection config");
        }
        Object hubObj = System.getProperties().get(WRITE_HUB_PROP);
        if (!(hubObj instanceof Map<?, ?> hub)) {
            throw new IllegalStateException("Stage6CWritePolicyPdkConnector hub registry not initialized for key=" + key);
        }
        Object st = hub.get(key);
        if (!(st instanceof Map<?, ?> m)) {
            throw new IllegalStateException("Stage6CWritePolicyPdkConnector endpoint state not found for hubKey=" + key);
        }
        return (Map<String, Object>) m;
    }

    @SuppressWarnings("unchecked")
    private void writeRecord(
            TapConnectorContext ctx,
            List<TapRecordEvent> events,
            TapTable table,
            Consumer<WriteListResult<TapRecordEvent>> consumer) throws Throwable {
        Map<String, Object> st = resolveState(ctx);
        String insertPolicy = ctx.getConnectorCapabilities() != null
                ? ctx.getConnectorCapabilities().getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY)
                : null;
        String updatePolicy = ctx.getConnectorCapabilities() != null
                ? ctx.getConnectorCapabilities().getCapabilityAlternative(ConnectionOptions.DML_UPDATE_POLICY)
                : null;
        String deletePolicy = ctx.getConnectorCapabilities() != null
                ? ctx.getConnectorCapabilities().getCapabilityAlternative(ConnectionOptions.DML_DELETE_POLICY)
                : null;
        String tableId = table != null ? table.getId() : null;

        List<Map<String, Object>> starts = (List<Map<String, Object>>) st.get("writeCallStarts");
        List<Map<String, Object>> calls = (List<Map<String, Object>>) st.get("writeCalls");
        List<Map<String, Object>> failures = (List<Map<String, Object>>) st.get("writeFailures");
        List<String> timeline = (List<String>) st.get("timeline");
        List<Map<String, Object>> eventSnapshots = new ArrayList<>();
        if (events != null) {
            for (TapRecordEvent ev : events) {
                Map<String, Object> snap = new LinkedHashMap<>();
                snap.put("type", ev.getClass().getSimpleName());
                snap.put("tableId", ev.getTableId());
                if (ev instanceof TapInsertRecordEvent ins) {
                    snap.put("after", ins.getAfter() == null ? null : new LinkedHashMap<>(ins.getAfter()));
                } else if (ev instanceof TapUpdateRecordEvent upd) {
                    snap.put("before", upd.getBefore() == null ? null : new LinkedHashMap<>(upd.getBefore()));
                    snap.put("after", upd.getAfter() == null ? null : new LinkedHashMap<>(upd.getAfter()));
                } else if (ev instanceof TapDeleteRecordEvent del) {
                    snap.put("before", del.getBefore() == null ? null : new LinkedHashMap<>(del.getBefore()));
                }
                eventSnapshots.add(snap);
            }
        }
        Map<String, Object> call = new LinkedHashMap<>();
        call.put("tableId", tableId);
        call.put("size", events == null ? 0 : events.size());
        call.put("insertPolicy", insertPolicy);
        call.put("updatePolicy", updatePolicy);
        call.put("deletePolicy", deletePolicy);
        call.put("events", eventSnapshots);
        if (starts != null) {
            starts.add(call);
        }

        Object errQueueObj = st.get("writeErrorQueue");
        if (errQueueObj instanceof Queue<?> q) {
            Object next = q.poll();
            if (next instanceof Throwable t) {
                if (failures != null) {
                    failures.add(Map.of("tableId", String.valueOf(tableId), "error", String.valueOf(t)));
                }
                if (timeline != null) {
                    timeline.add("DML_ERR:" + tableId + ":" + (events == null ? 0 : events.size()));
                }
                throw t;
            }
        }
        Object persistentRef = st.get("writeErrorPersistent");
        if (persistentRef instanceof AtomicReference<?> ref && ref.get() instanceof Throwable t) {
            if (failures != null) {
                failures.add(Map.of("tableId", String.valueOf(tableId), "error", String.valueOf(t)));
            }
            if (timeline != null) {
                timeline.add("DML_ERR:" + tableId + ":" + (events == null ? 0 : events.size()));
            }
            throw t;
        }
        Object dupCounterObj = st.get("duplicateKeyFailRemaining");
        if (dupCounterObj instanceof AtomicInteger dupRem) {
            int remaining = dupRem.get();
            boolean onlyOnJustInsert = !Boolean.FALSE.equals(st.get("duplicateKeyOnlyOnJustInsert"));
            if (remaining > 0 && (!onlyOnJustInsert || ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT.equals(insertPolicy))) {
                if (dupRem.compareAndSet(remaining, remaining - 1)) {
                    if (failures != null) {
                        failures.add(Map.of("tableId", String.valueOf(tableId), "error", "TapPdkViolateUniqueEx"));
                    }
                    if (timeline != null) {
                        timeline.add("DML_ERR:" + tableId + ":" + (events == null ? 0 : events.size()));
                    }
                    throw new TapPdkViolateUniqueEx("stage6cwrite", "id", null, "id",
                            new IllegalStateException("Injected duplicate key for policy=" + insertPolicy));
                }
            }
        }
        if (calls != null) {
            calls.add(call);
        }
        if (timeline != null) {
            timeline.add("DML:" + tableId + ":" + (events == null ? 0 : events.size()));
        }

        WriteListResult<TapRecordEvent> result = new WriteListResult<>();
        long ins = 0;
        long upd = 0;
        long del = 0;
        if (events != null) {
            for (TapRecordEvent ev : events) {
                if (ev instanceof TapInsertRecordEvent) {
                    ins++;
                } else if (ev instanceof TapUpdateRecordEvent) {
                    upd++;
                } else if (ev instanceof TapDeleteRecordEvent) {
                    del++;
                }
            }
        }
        result.insertedCount(ins).modifiedCount(upd).removedCount(del);

        Object emitErrMapObj = st.get("emitErrorMapOnWrite");
        if (emitErrMapObj instanceof AtomicBoolean flag && flag.compareAndSet(true, false) && events != null && !events.isEmpty()) {
            Map<TapRecordEvent, Throwable> errMap = new LinkedHashMap<>();
            errMap.put(events.get(0), new IllegalStateException("Injected row write failure in errorMap"));
            result.setErrorMap(errMap);
        }
        consumer.accept(result);
    }

    @SuppressWarnings("unchecked")
    private CreateTableOptions createTable(TapConnectorContext ctx, TapCreateTableEvent event) {
        Map<String, Object> st = resolveState(ctx);
        Set<String> created = (Set<String>) st.get("createdTables");
        if (created != null && event != null && event.getTableId() != null) {
            created.add(event.getTableId());
        }
        List<String> createCalls = (List<String>) st.get("createTableCalls");
        if (createCalls != null && event != null && event.getTableId() != null) {
            createCalls.add(event.getTableId());
        }
        List<String> ddlLog = (List<String>) st.get("ddlLog");
        if (ddlLog != null && event != null) {
            ddlLog.add("CREATE:" + event.getTableId());
        }
        CreateTableOptions opts = new CreateTableOptions();
        opts.setTableExists(Boolean.TRUE.equals(st.get("createTableAlreadyExists")));
        return opts;
    }

    @SuppressWarnings("unchecked")
    private void dropTable(TapConnectorContext ctx, TapDropTableEvent event) {
        Map<String, Object> st = resolveState(ctx);
        Set<String> dropped = (Set<String>) st.get("droppedTables");
        if (dropped != null && event != null && event.getTableId() != null) {
            dropped.add(event.getTableId());
        }
    }

    @SuppressWarnings("unchecked")
    private void clearTable(TapConnectorContext ctx, TapClearTableEvent event) {
        Map<String, Object> st = resolveState(ctx);
        Set<String> cleared = (Set<String>) st.get("clearedTables");
        if (cleared != null && event != null && event.getTableId() != null) {
            cleared.add(event.getTableId());
        }
    }

    @SuppressWarnings("unchecked")
    private void createIndex(
            TapConnectorContext ctx,
            TapTable table,
            io.tapdata.entity.event.ddl.index.TapCreateIndexEvent event) {
        Map<String, Object> st = resolveState(ctx);
        List<Map<String, Object>> created = (List<Map<String, Object>>) st.get("createdIndexes");
        if (created != null && event != null && event.getIndexList() != null) {
            for (TapIndex idx : event.getIndexList()) {
                Map<String, Object> snap = new LinkedHashMap<>();
                snap.put("tableId", table != null ? table.getId() : event.getTableId());
                snap.put("name", idx.getName());
                snap.put("unique", idx.getUnique());
                List<String> fields = new ArrayList<>();
                if (idx.getIndexFields() != null) {
                    idx.getIndexFields().forEach(f -> fields.add(f.getName() + ":" + (Boolean.TRUE.equals(f.getFieldAsc()) ? "ASC" : "DESC")));
                }
                snap.put("fields", fields);
                created.add(snap);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void queryIndexes(TapConnectorContext ctx, TapTable table, Consumer<List<TapIndex>> consumer) {
        Map<String, Object> st = resolveState(ctx);
        Map<String, List<TapIndex>> existing = (Map<String, List<TapIndex>>) st.get("existingIndexes");
        if (existing != null && table != null && existing.containsKey(table.getId())) {
            consumer.accept(new ArrayList<>(existing.get(table.getId())));
            return;
        }
        consumer.accept(Collections.emptyList());
    }

    @SuppressWarnings("unchecked")
    private TableInfo getTableInfo(TapConnectionContext ctx, String tableName) {
        Map<String, Object> st = resolveState(ctx);
        Map<String, Long> rowsMap = (Map<String, Long>) st.get("tableInfoRows");
        if (rowsMap != null && tableName != null && rowsMap.containsKey(tableName)) {
            long val = rowsMap.get(tableName);
            if (val == SENTINEL_TABLE_INFO_NULL) {
                return null;
            }
            if (val == SENTINEL_NUM_ROWS_NULL) {
                return new TableInfo();
            }
            return TableInfo.create().numOfRows(val);
        }
        return TableInfo.create().numOfRows(0L);
    }

    private void transactionBegin(TapConnectorContext ctx) {
        increment(ctx, "txBeginCount");
    }

    private void transactionCommit(TapConnectorContext ctx) {
        increment(ctx, "txCommitCount");
    }

    private void transactionRollback(TapConnectorContext ctx) {
        increment(ctx, "txRollbackCount");
    }

    private void increment(TapConnectionContext ctx, String key) {
        Object obj = resolveState(ctx).get(key);
        if (obj instanceof AtomicInteger ai) {
            ai.incrementAndGet();
        }
    }

    @SuppressWarnings("unchecked")
    private void newField(TapConnectorContext ctx, TapNewFieldEvent event) {
        Map<String, Object> st = resolveState(ctx);
        List<String> ddlLog = (List<String>) st.get("ddlLog");
        if (ddlLog != null && event != null) {
            ddlLog.add("NEW_FIELD:" + event.getTableId());
        }
        List<String> timeline = (List<String>) st.get("timeline");
        if (timeline != null && event != null) {
            timeline.add("NEW_FIELD:" + event.getTableId());
        }
    }

    @SuppressWarnings("unchecked")
    private void dropField(TapConnectorContext ctx, TapDropFieldEvent event) {
        Map<String, Object> st = resolveState(ctx);
        List<String> ddlLog = (List<String>) st.get("ddlLog");
        if (ddlLog != null && event != null) {
            ddlLog.add("DROP_FIELD:" + event.getTableId() + ":" + event.getFieldName());
        }
        List<String> timeline = (List<String>) st.get("timeline");
        if (timeline != null && event != null) {
            timeline.add("DROP_FIELD:" + event.getTableId() + ":" + event.getFieldName());
        }
    }

    @SuppressWarnings("unchecked")
    private void alterFieldName(TapConnectorContext ctx, TapAlterFieldNameEvent event) {
        Map<String, Object> st = resolveState(ctx);
        List<String> ddlLog = (List<String>) st.get("ddlLog");
        if (ddlLog != null && event != null && event.getNameChange() != null) {
            ddlLog.add("RENAME_FIELD:" + event.getTableId() + ":" + event.getNameChange().getBefore() + "->" + event.getNameChange().getAfter());
        }
        List<String> timeline = (List<String>) st.get("timeline");
        if (timeline != null && event != null && event.getNameChange() != null) {
            timeline.add("RENAME_FIELD:" + event.getTableId() + ":" + event.getNameChange().getBefore() + "->" + event.getNameChange().getAfter());
        }
    }

    @SuppressWarnings("unchecked")
    private void alterFieldAttributes(TapConnectorContext ctx, TapAlterFieldAttributesEvent event) {
        Map<String, Object> st = resolveState(ctx);
        List<String> ddlLog = (List<String>) st.get("ddlLog");
        if (ddlLog != null && event != null) {
            ddlLog.add("ALTER_ATTR:" + event.getTableId() + ":" + event.getFieldName());
        }
        List<String> timeline = (List<String>) st.get("timeline");
        if (timeline != null && event != null) {
            timeline.add("ALTER_ATTR:" + event.getTableId() + ":" + event.getFieldName());
        }
    }
}
