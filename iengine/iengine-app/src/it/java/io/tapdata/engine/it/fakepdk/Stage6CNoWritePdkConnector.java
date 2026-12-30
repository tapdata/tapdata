package io.tapdata.engine.it.fakepdk;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.TapConnector;
import io.tapdata.pdk.apis.annotations.TapConnectorClass;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;

import java.util.List;
import java.util.function.Consumer;

/**
 * 不注册 {@code WriteRecordFunction} 的 Stage 6C 专用最小合成 PDK 连接器（用于验证 15008 错误码）。
 */
@TapConnectorClass("spec_stage6c_nowrite.json")
public class Stage6CNoWritePdkConnector implements TapConnector {

    @Override
    public void init(TapConnectionContext connectionContext) {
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
    }

    @Override
    public ConnectionOptions connectionTest(TapConnectionContext ctx, Consumer<TestItem> consumer) {
        consumer.accept(new TestItem("Stage6C NoWritePDK", TestItem.RESULT_SUCCESSFULLY, "OK"));
        return ConnectionOptions.create();
    }

    @Override
    public int tableCount(TapConnectionContext ctx) {
        return 0;
    }

    @Override
    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecRegistry) {
        // 注册非写源能力以避免 TapConnectorAnnotationHandler 忽略空连接器，保持缺失 WriteRecordFunction 以触发 15008
        functions.supportBatchCount((ctx, table) -> 0L);
        functions.supportBatchRead((ctx, table, offset, size, consumer) -> {
        });
    }
}
