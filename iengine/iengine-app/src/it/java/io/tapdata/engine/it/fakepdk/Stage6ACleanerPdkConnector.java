package io.tapdata.engine.it.fakepdk;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.TapConnector;
import io.tapdata.pdk.apis.annotations.TapConnectorClass;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.FilterResults;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * 独立顶层合成 PDK 连接器（零修改共享 {@link FakePdkConnector}，无外部测试类依赖），
 * 支持 {@code ReleaseExternalFunction}、{@code QueryByAdvanceFilterFunction} 与 {@code WriteRecordFunction}。
 */
@TapConnectorClass("spec_stage6a_cleaner.json")
public class Stage6ACleanerPdkConnector implements TapConnector {

    public static final String CLEANER_HUB_PROP = "tapdata.it.stage6a.cleaner.hub";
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
        consumer.accept(new TestItem("Stage6A Cleaner", TestItem.RESULT_SUCCESSFULLY, "OK"));
        return ConnectionOptions.create();
    }

    @Override
    public int tableCount(TapConnectionContext ctx) {
        return 0;
    }

    @Override
    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecRegistry) {
        functions.supportReleaseExternalFunction(this::releaseExternal);
        functions.supportQueryByAdvanceFilter(this::queryByAdvanceFilter);
        functions.supportWriteRecord(this::writeRecord);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> resolveState(TapConnectionContext ctx) {
        String key = this.hubKey;
        if (key == null && ctx != null && ctx.getConnectionConfig() != null) {
            key = ctx.getConnectionConfig().getString("hubKey");
        }
        Object hubObj = System.getProperties().get(CLEANER_HUB_PROP);
        if (hubObj instanceof Map<?, ?> hub && key != null) {
            Object st = hub.get(key);
            if (st instanceof Map<?, ?> m) {
                return (Map<String, Object>) m;
            }
        }
        return Collections.emptyMap();
    }

    private void releaseExternal(TapConnectorContext ctx) throws Throwable {
        Map<String, Object> st = resolveState(ctx);
        Object calls = st.get("releaseCalls");
        if (calls instanceof AtomicInteger ai) {
            ai.incrementAndGet();
        }
        Object errRef = st.get("releaseError");
        if (errRef instanceof AtomicReference<?> ref) {
            Object err = ref.get();
            if (err instanceof Throwable t) {
                throw t;
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void queryByAdvanceFilter(
            TapConnectorContext ctx,
            TapAdvanceFilter filter,
            TapTable table,
            Consumer<FilterResults> consumer) {
        Map<String, Object> st = resolveState(ctx);
        List<Integer> batchSizes = (List<Integer>) st.get("queryBatchSizes");
        if (batchSizes != null && filter != null) {
            batchSizes.add(filter.getBatchSize());
        }
        List<Map<String, Object>> queryOps = (List<Map<String, Object>>) st.get("queryOps");
        Long ltThreshold = null;
        String ltKey = null;
        if (filter != null && filter.getOperators() != null) {
            for (QueryOperator op : filter.getOperators()) {
                if (queryOps != null) {
                    Map<String, Object> rec = new LinkedHashMap<>();
                    rec.put("key", op.getKey());
                    rec.put("op", op.getOperator());
                    rec.put("value", op.getValue());
                    queryOps.add(rec);
                }
                if (op.getOperator() == QueryOperator.LT && op.getValue() instanceof Number n) {
                    ltKey = op.getKey();
                    ltThreshold = n.longValue();
                }
            }
        }
        List<Map<String, Object>> rows = (List<Map<String, Object>>) st.get("cacheRows");
        List<Map<String, Object>> matched = new ArrayList<>();
        if (rows != null) {
            for (Map<String, Object> row : rows) {
                if (ltKey != null && ltThreshold != null) {
                    Object v = row.get(ltKey);
                    if (v instanceof Number n && n.longValue() < ltThreshold) {
                        matched.add(new LinkedHashMap<>(row));
                    }
                } else {
                    matched.add(new LinkedHashMap<>(row));
                }
            }
        }
        FilterResults results = new FilterResults();
        results.setFilter(filter);
        results.setResults(matched);
        consumer.accept(results);
    }

    @SuppressWarnings("unchecked")
    private void writeRecord(
            TapConnectorContext ctx,
            List<TapRecordEvent> events,
            TapTable table,
            Consumer<WriteListResult<TapRecordEvent>> consumer) {
        Map<String, Object> st = resolveState(ctx);
        List<Map<String, Object>> rows = (List<Map<String, Object>>) st.get("cacheRows");
        List<Map<String, Object>> deleted = (List<Map<String, Object>>) st.get("deletedRows");
        long removeCount = 0L;
        if (events != null) {
            for (TapRecordEvent ev : events) {
                if (ev instanceof TapDeleteRecordEvent del && del.getBefore() != null) {
                    Map<String, Object> before = new LinkedHashMap<>(del.getBefore());
                    if (deleted != null) {
                        deleted.add(before);
                    }
                    if (rows != null) {
                        Object id = before.get("id");
                        rows.removeIf(r -> id != null ? id.equals(r.get("id")) : r.equals(before));
                    }
                    removeCount++;
                }
            }
        }
        WriteListResult<TapRecordEvent> wr = new WriteListResult<>();
        wr.setRemovedCount(removeCount);
        consumer.accept(wr);
    }
}
