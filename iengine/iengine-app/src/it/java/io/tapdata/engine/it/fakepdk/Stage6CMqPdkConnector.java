package io.tapdata.engine.it.fakepdk;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.table.TapAlterTableTTLEvent;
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

import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * 声明 {@code MessageQueue} 标签且满足 {@code MQ_MODE} Exactly-Once 前置能力的合成连接器，
 * 用于在真实生产初始化路径上验证 {@code _TAP_EXACTLY_ONCE_CACHE_<nodeId>} 建表与探测漏滤缺陷。
 */
@TapConnectorClass("spec_stage6c_mq.json")
public class Stage6CMqPdkConnector implements TapConnector {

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
        Map<String, Object> st = resolveState(ctx);
        List<String> discovered = (List<String>) st.get("discoveredTableRequests");
        if (discovered != null && tables != null) {
            discovered.addAll(tables);
        }
    }

    @Override
    public ConnectionOptions connectionTest(TapConnectionContext ctx, Consumer<TestItem> consumer) {
        consumer.accept(new TestItem("Stage6C MqPDK", TestItem.RESULT_SUCCESSFULLY, "OK"));
        return ConnectionOptions.create();
    }

    @Override
    public int tableCount(TapConnectionContext ctx) {
        return 0;
    }

    @Override
    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecRegistry) {
        functions.supportWriteRecord(this::writeRecord);
        functions.supportCreateTableV2(this::createTable);
        functions.supportDropTable(this::dropTable);
        functions.supportTransactionBeginFunction(ctx -> {
        });
        functions.supportTransactionCommitFunction(ctx -> {
        });
        functions.supportTransactionRollbackFunction(ctx -> {
        });
        functions.supportAlterTableTTLFunction(this::alterTableTtl);
        functions.supportBatchRead(this::batchRead);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> resolveState(TapConnectionContext ctx) {
        String key = this.hubKey;
        if (key == null && ctx != null && ctx.getConnectionConfig() != null) {
            key = ctx.getConnectionConfig().getString("hubKey");
        }
        if (key == null || key.isBlank()) {
            throw new IllegalStateException("Stage6CMqPdkConnector missing hubKey");
        }
        Object hubObj = System.getProperties().get(Stage6CWritePolicyPdkConnector.WRITE_HUB_PROP);
        if (!(hubObj instanceof Map<?, ?> hub)) {
            throw new IllegalStateException("Stage6CMqPdkConnector hub registry missing");
        }
        Object st = hub.get(key);
        if (!(st instanceof Map<?, ?> m)) {
            throw new IllegalStateException("Stage6CMqPdkConnector state missing for key=" + key);
        }
        return (Map<String, Object>) m;
    }

    private void writeRecord(
            TapConnectorContext ctx,
            List<TapRecordEvent> events,
            TapTable table,
            Consumer<WriteListResult<TapRecordEvent>> consumer) {
        resolveState(ctx);
        WriteListResult<TapRecordEvent> res = new WriteListResult<>();
        res.insertedCount(events == null ? 0 : events.size());
        consumer.accept(res);
    }

    @SuppressWarnings("unchecked")
    private CreateTableOptions createTable(TapConnectorContext ctx, TapCreateTableEvent event) {
        Map<String, Object> st = resolveState(ctx);
        List<String> createCalls = (List<String>) st.get("createTableCalls");
        if (createCalls != null && event != null && event.getTableId() != null) {
            createCalls.add(event.getTableId());
        }
        CreateTableOptions opts = new CreateTableOptions();
        opts.setTableExists(false);
        return opts;
    }

    private void dropTable(TapConnectorContext ctx, TapDropTableEvent event) {
        resolveState(ctx);
    }

    private void alterTableTtl(TapConnectorContext ctx, TapAlterTableTTLEvent event) {
        resolveState(ctx);
    }

    private void batchRead(
            TapConnectorContext ctx,
            TapTable table,
            Object offsetState,
            int eventBatchSize,
            BiConsumer<List<TapEvent>, Object> eventsOffsetConsumer) {
        resolveState(ctx);
    }
}
