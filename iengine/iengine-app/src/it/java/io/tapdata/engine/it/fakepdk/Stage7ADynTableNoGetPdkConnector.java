package io.tapdata.engine.it.fakepdk;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.TapConnector;
import io.tapdata.pdk.apis.annotations.TapConnectorClass;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * 故意不注册 {@code GetTableNamesFunction} 的 Stage 7A 专用 Fake-PDK 连接器（验证门控 4 反例与 {@code TableMonitor#verify} 守卫）。
 * 缺 {@code hubKey}/Hub/State 时显式抛 {@link IllegalStateException}。
 */
@TapConnectorClass("spec_stage7a_noget.json")
public class Stage7ADynTableNoGetPdkConnector implements TapConnector {

    public static final String HUB_PROP = Stage7ADynTablePdkConnector.HUB_PROP;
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
        Map<String, TapTable> tableMap = (Map<String, TapTable>) state.get("tables");
        if (tableMap == null || tableMap.isEmpty()) {
            return;
        }
        List<TapTable> batch = new ArrayList<>();
        for (Map.Entry<String, TapTable> e : tableMap.entrySet()) {
            if (tables == null || tables.isEmpty() || tables.contains(e.getKey())) {
                batch.add(e.getValue());
            }
        }
        if (!batch.isEmpty()) {
            consumer.accept(batch);
        }
    }

    @Override
    public ConnectionOptions connectionTest(TapConnectionContext connectionContext, Consumer<TestItem> consumer) {
        requireState(connectionContext);
        consumer.accept(new TestItem("Stage7ADynNoGetPDK Connection", TestItem.RESULT_SUCCESSFULLY, "OK"));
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
        // 故意不注册 GetTableNamesFunction，仅注册 batchRead/batchCount/writeRecord 满足 TapConnectorAnnotationHandler 加载要求。
        functions.supportBatchCount((ctx, table) -> 0L);
        functions.supportBatchRead((ctx, table, offset, batchSize, consumer) -> {
        });
        functions.supportWriteRecord((ctx, records, table, consumer) ->
                consumer.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>()));
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> requireState(TapConnectionContext ctx) {
        String key = this.hubKey;
        if (key == null && ctx != null && ctx.getConnectionConfig() != null) {
            key = ctx.getConnectionConfig().getString("hubKey");
        }
        if (key == null || key.isBlank()) {
            throw new IllegalStateException("Stage7ADynTableNoGetPdkConnector missing hubKey in connection config");
        }
        Object rawHub = System.getProperties().get(HUB_PROP);
        if (!(rawHub instanceof ConcurrentHashMap<?, ?> hub)) {
            throw new IllegalStateException("Stage7ADynTableNoGetPdkConnector missing hub registry at " + HUB_PROP);
        }
        Object state = hub.get(key);
        if (!(state instanceof Map<?, ?> map)) {
            throw new IllegalStateException("Stage7ADynTableNoGetPdkConnector missing state for hubKey=" + key);
        }
        return (Map<String, Object>) map;
    }
}
