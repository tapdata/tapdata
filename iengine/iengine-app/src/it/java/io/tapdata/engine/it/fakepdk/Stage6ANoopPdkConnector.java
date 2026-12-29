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
 * 独立顶层空能力合成 PDK 连接器（缺少 {@code QueryByAdvanceFilterFunction} 与 {@code WriteRecordFunction}），
 * 用于验证 {@code ExactlyOnceWriteCleaner} 打 warn 跳过不崩线程。
 */
@TapConnectorClass("spec_stage6a_noop.json")
public class Stage6ANoopPdkConnector implements TapConnector {

    @Override
    public void init(TapConnectionContext connectionContext) {
    }

    @Override
    public void stop(TapConnectionContext connectionContext) {
    }

    @Override
    public void discoverSchema(TapConnectionContext ctx, List<String> tables, int tableSize, Consumer<List<TapTable>> consumer) {
    }

    @Override
    public ConnectionOptions connectionTest(TapConnectionContext ctx, Consumer<TestItem> consumer) {
        consumer.accept(new TestItem("Stage6A Noop", TestItem.RESULT_SUCCESSFULLY, "OK"));
        return ConnectionOptions.create();
    }

    @Override
    public int tableCount(TapConnectionContext ctx) {
        return 0;
    }

    @Override
    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecRegistry) {
        // 注册 batchCount + batchRead 使 PDK 识别为合法源连接器，故意不注册 QueryByAdvanceFilterFunction 与 WriteRecordFunction
        functions.supportBatchCount((ctx, table) -> 0L);
        functions.supportBatchRead((ctx, table, offset, batchSize, consumer) -> {
        });
    }
}
