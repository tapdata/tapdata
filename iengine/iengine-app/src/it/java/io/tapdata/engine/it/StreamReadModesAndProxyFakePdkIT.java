package io.tapdata.engine.it;

import com.tapdata.entity.Connections;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.cdcdelay.CdcDelay;
import com.tapdata.tm.commons.cdcdelay.CdcDelayDisable;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.ConnHeartbeatUtils;
import com.tapdata.tm.commons.util.MetaType;
import io.tapdata.aspect.StreamReadFuncAspect;
import io.tapdata.aspect.taskmilestones.CDCReadStartedAspect;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.common.concurrent.SimpleConcurrentProcessorImpl;
import io.tapdata.common.concurrent.exception.ConcurrentProcessorApplyException;
import io.tapdata.engine.it.fakepdk.FakePdkConnector;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.entity.utils.cache.KVReadOnlyMap;
import io.tapdata.flow.engine.V2.node.hazelcast.data.batch.BatchAcceptor;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.dynamic.FunctionProxy;
import io.tapdata.flow.engine.V2.node.hazelcast.dynamic.proxy.StreamReadBaseProxy;
import io.tapdata.flow.engine.V2.node.hazelcast.dynamic.proxy.StreamReadFunctionProxy;
import io.tapdata.flow.engine.V2.node.hazelcast.dynamic.proxy.StreamReadMultiConnectionFunctionProxy;
import io.tapdata.flow.engine.V2.node.hazelcast.dynamic.proxy.StreamReadMultiConnectionOneByOneFunctionProxy;
import io.tapdata.flow.engine.V2.node.hazelcast.dynamic.proxy.StreamReadOneByOneFunctionProxy;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.consumer.StreamReadOneByOneConsumer;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.source.ConnectionConfigWithTables;
import io.tapdata.pdk.apis.functions.connector.source.StreamReadFunction;
import io.tapdata.pdk.apis.functions.connector.source.StreamReadMultiConnectionFunction;
import io.tapdata.pdk.apis.functions.connector.source.StreamReadMultiConnectionOneByOneFunction;
import io.tapdata.pdk.apis.functions.connector.source.StreamReadOneByOneFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@EngineFakePdk
@Tag("engine-l1-lite")
@DisplayName("ENG-03.3 4 种流读模式、7 个动态代理、并发类型转换与 CdcDelay（Fake-PDK 零外库）")
class StreamReadModesAndProxyFakePdkIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithoutDbForge();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    static final class CustomStreamReadImpl implements StreamReadFunction {
        @Override
        public void streamRead(TapConnectorContext ctx, List<String> tables, Object offset, int size, StreamReadConsumer consumer) {
        }
    }

    static final class CustomOneByOneImpl implements StreamReadOneByOneFunction {
        @Override
        public void streamRead(TapConnectorContext ctx, List<String> tables, Object offset, StreamReadOneByOneConsumer consumer) {
        }
    }

    static final class CustomMultiImpl implements StreamReadMultiConnectionFunction {
        @Override
        public void streamRead(TapConnectorContext ctx, List<ConnectionConfigWithTables> tables, Object offset, int size, StreamReadConsumer consumer) {
        }
    }

    static final class CustomMultiOneByOneImpl implements StreamReadMultiConnectionOneByOneFunction {
        @Override
        public void streamRead(TapConnectorContext ctx, List<ConnectionConfigWithTables> tables, Object offset, StreamReadOneByOneConsumer consumer) {
        }
    }

    @Test
    @DisplayName("ENG-03.3-01 4 种流读动态代理自动封装、null 严禁误包装与 FunctionProxy#functionName 原类还原")
    void eng03_3_01_shouldWrapFourStreamReadProxiesAndRestoreOriginalFunctionName() throws Exception {
        assertNull(StreamReadFunctionProxy.instance(null));
        assertNull(StreamReadOneByOneFunctionProxy.instance(null));
        assertNull(StreamReadMultiConnectionFunctionProxy.instance(null));
        assertNull(StreamReadMultiConnectionOneByOneFunctionProxy.instance(null));

        ConnectorFunctions functions = new ConnectorFunctions();
        CustomStreamReadImpl f1 = new CustomStreamReadImpl();
        CustomOneByOneImpl f2 = new CustomOneByOneImpl();
        CustomMultiImpl f3 = new CustomMultiImpl();
        CustomMultiOneByOneImpl f4 = new CustomMultiOneByOneImpl();
        functions.supportStreamRead(f1);
        functions.supportOneByOneStreamRead(f2);
        functions.supportStreamReadMultiConnectionFunction(f3);
        functions.supportStreamReadMultiConnectionOneByOneFunction(f4);

        ConnectorNode connectorNode = mock(ConnectorNode.class);
        when(connectorNode.getConnectorFunctions()).thenReturn(functions);

        DataProcessorContext ctx = mockContextWithTaskDto();
        HazelcastSourcePdkBaseNode node = new HazelcastSourcePdkDataNode(ctx) {
            @Override
            public ConnectorNode getConnectorNode() {
                return connectorNode;
            }
        };

        Method initProxy = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("initFunctionProxy");
        initProxy.setAccessible(true);
        initProxy.invoke(node);

        assertInstanceOf(StreamReadFunctionProxy.class, functions.getStreamReadFunction());
        assertInstanceOf(StreamReadOneByOneFunctionProxy.class, functions.getStreamReadOneByOneFunction());
        assertInstanceOf(StreamReadMultiConnectionFunctionProxy.class, functions.getStreamReadMultiConnectionFunction());
        assertInstanceOf(StreamReadMultiConnectionOneByOneFunctionProxy.class, functions.getStreamReadMultiConnectionOneByOneFunction());

        assertEquals("CustomStreamReadImpl", FunctionProxy.functionName(functions.getStreamReadFunction()));
        assertEquals("CustomOneByOneImpl", FunctionProxy.functionName(functions.getStreamReadOneByOneFunction()));
        assertEquals("CustomMultiImpl", FunctionProxy.functionName(functions.getStreamReadMultiConnectionFunction()));
        assertEquals("CustomMultiOneByOneImpl", FunctionProxy.functionName(functions.getStreamReadMultiConnectionOneByOneFunction()));
        assertEquals("CustomStreamReadImpl", FunctionProxy.functionName(f1));

        // 未实现的槽位传 null 时严禁被误包装为非空代理
        ConnectorFunctions partial = new ConnectorFunctions();
        partial.supportStreamRead(f1);
        when(connectorNode.getConnectorFunctions()).thenReturn(partial);
        initProxy.invoke(node);
        assertInstanceOf(StreamReadFunctionProxy.class, partial.getStreamReadFunction());
        assertNull(partial.getStreamReadOneByOneFunction());
        assertNull(partial.getStreamReadMultiConnectionFunction());
        assertNull(partial.getStreamReadMultiConnectionOneByOneFunction());
    }

    @Test
    @DisplayName("ENG-03.3-02 StreamRead 与 StreamReadOneByOne 双模式路由、needAdjustBatchSize 门控与缺失流读函数抛 NodeException")
    void eng03_3_02_shouldRouteBatchVsOneByOneAndFailFastWhenNoStreamReadFunction() {
        // 1. autoIncrementalBatchSize=false -> 走批量 StreamReadFunction
        EngineFeatureHarness.FakePdkPair batchPair = harness.fakePdkToFakePdk("sr02_batch");
        String batchTable = batchPair.table();
        TaskDto batchTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng033-02-batch",
                batchPair.sourceSpec().id, batchPair.targetSpec().id, List.of(batchTable));
        batchTask.setAutoIncrementalBatchSize(false);
        String batchTaskId = harness.prepareAndStartCdc(batchPair, batchTask, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        try {
            batchPair.source().emitInsert(batchTable, row(1, "batch_mode"));
            batchPair.target().awaitTargetRowValue(batchTable, 1, "name", "batch_mode", Duration.ofSeconds(30));
            assertTrue(batchPair.source().streamReadInvocations() >= 1, "默认模式应调用 StreamReadFunction");
            assertEquals(0, batchPair.source().streamReadOneByOneInvocations(), "默认模式不应调用 StreamReadOneByOneFunction");
        } finally {
            harness.stopCleanly(batchTaskId);
        }

        // 2. autoIncrementalBatchSize=true + 源声明 stream_read_one_by_one_function -> 走 StreamReadOneByOneFunction + BatchAcceptor
        EngineFeatureHarness.FakePdkPair oneByOnePair = harness.fakePdkToFakePdk("sr02_obo");
        String oboTable = oneByOnePair.table();
        oneByOnePair.sourceSpec().capabilityIds(List.of("stream_read_one_by_one_function"));
        TaskDto oboTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng033-02-obo",
                oneByOnePair.sourceSpec().id, oneByOnePair.targetSpec().id, List.of(oboTable));
        oboTask.setAutoIncrementalBatchSize(true);
        String oboTaskId = harness.prepareAndStartCdc(oneByOnePair, oboTask, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        try {
            oneByOnePair.source()
                    .emitInsert(oboTable, row(1, "obo_1"))
                    .emitInsert(oboTable, row(2, "obo_2"));
            oneByOnePair.target().awaitTargetRowCount(oboTable, 2, Duration.ofSeconds(30));
            assertTrue(oneByOnePair.source().streamReadOneByOneInvocations() >= 1, "开启自动调批应调用 StreamReadOneByOneFunction");
            assertEquals(0, oneByOnePair.source().streamReadInvocations(), "开启自动调批不应调用批量 StreamReadFunction");
        } finally {
            harness.stopCleanly(oboTaskId);
        }

        // 2.5 验证 setIncreaseReadSizeCompareDefault 下界保底（低于 DEFAULT_ADJUST_INCREASE_BATCH_SIZE 时抬升）
        HazelcastSourcePdkDataNode sizeNode = new HazelcastSourcePdkDataNode(mockContextWithTaskDto());
        sizeNode.setIncreaseReadSize(1);
        Method floorMethod;
        try {
            floorMethod = HazelcastSourcePdkDataNode.class.getDeclaredMethod("setIncreaseReadSizeCompareDefault");
            floorMethod.setAccessible(true);
            floorMethod.invoke(sizeNode);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        assertEquals(HazelcastSourcePdkBaseNode.DEFAULT_ADJUST_INCREASE_BATCH_SIZE, sizeNode.getIncreaseReadSize(),
                "setIncreaseReadSizeCompareDefault 应将过小 increaseReadSize 抬升至默认下界");

        // 3. BatchAcceptor 超时刷批契约核查：低频小包（1 条 < batchSize=100）超时刷出后应仅推送 1 次，不能漏清 events 无限重放
        AtomicInteger flushCalls = new AtomicInteger(0);
        long deadlineNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1000);
        ObsLogger mockObs = mock(ObsLogger.class);
        BatchAcceptor acceptor = new BatchAcceptor(
                () -> 100,
                () -> 5L,
                b -> flushCalls.get() < 3 && System.nanoTime() < deadlineNs,
                StreamReadConsumer.create((evList, off) -> flushCalls.incrementAndGet()),
                mockObs);
        ReflectionTestUtils.setField(acceptor, "active", true);
        TapInsertRecordEvent single = TapInsertRecordEvent.create().table("t").after(row(1, "x")).referenceTime(System.currentTimeMillis());
        single.setTime(System.currentTimeMillis());
        acceptor.accept(single, Map.of("seq", 1L));
        Method consumerMethod;
        try {
            consumerMethod = BatchAcceptor.class.getDeclaredMethod("consumer");
            consumerMethod.setAccessible(true);
            consumerMethod.invoke(acceptor);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        int observedFlushes = flushCalls.get();
        assertTrue(observedFlushes >= 1, "低频小包在 5ms 超时窗口内必须至少刷批 1 次，实际=" + observedFlushes);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#124/ENG-DEF-61",
                "BatchAcceptor:96-100 超时刷批后未清空 events 列表，导致低频小包被无限次重复刷出",
                "重复刷批",
                () -> assertFalse(observedFlushes > 1, "超时刷批漏清 events 导致同一小包被重复刷批，observedFlushes=" + observedFlushes));

        // 4. 缺失任何流读函数时明确抛出 NodeException，禁止静默空转
        String prevDisabled = System.getProperty(FakePdkConnector.DISABLED_CAPS_PROP);
        System.setProperty(FakePdkConnector.DISABLED_CAPS_PROP, "streamRead,streamReadOneByOne");
        try {
            EngineFeatureHarness.FakePdkPair noStreamPair = harness.fakePdkToFakePdk("sr02_nostream");
            String noStreamTable = noStreamPair.table();
            TaskDto noStreamTask = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng033-02-nostream",
                    noStreamPair.sourceSpec().id, noStreamPair.targetSpec().id, List.of(noStreamTable));
            TaskFixture.prepareCustom(harness.runtime(), noStreamTask,
                    List.of(noStreamPair.sourceSpec(), noStreamPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                            TaskFixture.TableModelSpec.table(noStreamTable, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));
            String noStreamTaskId = harness.runtime().submitTask(noStreamTask);
            harness.awaitTaskError(noStreamTaskId, 60);
            List<Map<String, Object>> noStreamErrors = harness.awaitErrorEvents(noStreamTaskId, Duration.ofSeconds(15));
            String errorsText = String.valueOf(noStreamErrors);
            assertTrue(errorsText.contains("does not support stream read"),
                    "缺少流读函数应明确上报 does not support stream read，实际 errorEvents=" + errorsText);
        } finally {
            if (prevDisabled == null) {
                System.clearProperty(FakePdkConnector.DISABLED_CAPS_PROP);
            } else {
                System.setProperty(FakePdkConnector.DISABLED_CAPS_PROP, prevDisabled);
            }
        }
    }

    @Test
    @DisplayName("ENG-03.3-03 MultiConnection 与 MultiConnectionOneByOne 路由、命名空间表去重与首连接心跳注入")
    void eng03_3_03_shouldRouteMultiConnectionModesAndDeduplicateNamespaces() throws Throwable {
        DataProcessorContext ctx = mockContextWithTaskDto();

        HazelcastSourcePdkDataNode node = new HazelcastSourcePdkDataNode(ctx);
        CdcDelay cdcDelay = new CdcDelay();
        ReflectionTestUtils.setField(node, "cdcDelayCalculation", cdcDelay);
        ReflectionTestUtils.setField(node, "removeTables", new CopyOnWriteArrayList<>(List.of("s2.drop_me")));
        SyncProgress sp = new SyncProgress();
        sp.setStreamOffsetObj(Map.of("lsn", 100));
        ReflectionTestUtils.setField(node, "syncProgress", sp);
        ReflectionTestUtils.setField(node, "increaseReadSize", 200);

        AtomicBoolean batchMultiCalled = new AtomicBoolean(false);
        AtomicBoolean oboMultiCalled = new AtomicBoolean(false);
        StreamReadMultiConnectionFunction multiBatch = new StreamReadMultiConnectionFunction() {
            @Override
            public void streamRead(TapConnectorContext c, List<ConnectionConfigWithTables> list, Object offset, int size, StreamReadConsumer consumer) {
                batchMultiCalled.set(true);
            }
        };
        StreamReadMultiConnectionOneByOneFunction multiObo = new StreamReadMultiConnectionOneByOneFunction() {
            @Override
            public void streamRead(TapConnectorContext c, List<ConnectionConfigWithTables> list, Object offset, StreamReadOneByOneConsumer consumer) {
                oboMultiCalled.set(true);
            }
        };

        ConnectorFunctions fns = new ConnectorFunctions();
        fns.supportStreamReadMultiConnectionFunction(StreamReadMultiConnectionFunctionProxy.instance(multiBatch));
        fns.supportStreamReadMultiConnectionOneByOneFunction(StreamReadMultiConnectionOneByOneFunctionProxy.instance(multiObo));
        ConnectorNode connectorNode = mock(ConnectorNode.class);
        TapConnectorContext connectorContext = mock(TapConnectorContext.class);
        when(connectorNode.getConnectorFunctions()).thenReturn(fns);
        when(connectorNode.getConnectorContext()).thenReturn(connectorContext);
        TapTableMap<String, TapTable> emptyMap = TapTableMap.create("n1");
        when(connectorContext.getTableMap()).thenReturn(kvReadOnlyMap(Collections.emptyMap()));
        when(connectorContext.getLog()).thenReturn(mock(Log.class));

        ConnectionConfigWithTables c1 = ConnectionConfigWithTables.create()
                .connectionConfig(DataMap.create().kv("schema", "s1"))
                .tables(new ArrayList<>(List.of("orders", "orders")));
        ConnectionConfigWithTables c2 = ConnectionConfigWithTables.create()
                .connectionConfig(DataMap.create().kv("schema", "s2"))
                .tables(new ArrayList<>(List.of("items", "drop_me")));
        List<ConnectionConfigWithTables> multiList = List.of(c1, c2);

        List<String> tablesOut = new ArrayList<>();
        AtomicReference<String> fnName = new AtomicReference<>("");
        Method doBatchCdc = HazelcastSourcePdkDataNode.class.getDeclaredMethod(
                "doBatchCDC", ConnectorNode.class, List.class, TapTableMap.class, List.class, StreamReadConsumer.class, AtomicReference.class);
        doBatchCdc.setAccessible(true);
        io.tapdata.pdk.core.utils.CommonUtils.AnyError batchRunner = (io.tapdata.pdk.core.utils.CommonUtils.AnyError)
                doBatchCdc.invoke(node, connectorNode, multiList, emptyMap, tablesOut, StreamReadConsumer.create((e, o) -> {}), fnName);
        assertNotNull(batchRunner);
        batchRunner.run();

        assertTrue(batchMultiCalled.get(), "合并连接批量模式应优先调用 StreamReadMultiConnectionFunction");
        assertTrue(c1.getTables().contains(ConnHeartbeatUtils.TABLE_NAME), "仅首个连接应注入心跳表");
        assertFalse(c2.getTables().contains(ConnHeartbeatUtils.TABLE_NAME), "非首连接不应注入心跳表");
        assertTrue(tablesOut.contains("s1.orders"));
        assertTrue(tablesOut.contains("s2.items"));
        assertFalse(tablesOut.contains("s2.drop_me"), "removeTables 中表应被剔除");
        assertEquals(tablesOut.size(), new java.util.HashSet<>(tablesOut).size(), "命名空间表清单应去重");

        List<String> oboTablesOut = new ArrayList<>();
        AtomicReference<String> oboFnName = new AtomicReference<>("");
        Method doOneByOneCdc = HazelcastSourcePdkDataNode.class.getDeclaredMethod(
                "doOneByOneCDC", ConnectorNode.class, List.class, TapTableMap.class, List.class, StreamReadOneByOneConsumer.class, AtomicReference.class);
        doOneByOneCdc.setAccessible(true);
        io.tapdata.pdk.core.utils.CommonUtils.AnyError oboRunner = (io.tapdata.pdk.core.utils.CommonUtils.AnyError)
                doOneByOneCdc.invoke(node, connectorNode, multiList, emptyMap, oboTablesOut, StreamReadOneByOneConsumer.create((e, o) -> {}), oboFnName);
        assertNotNull(oboRunner);
        oboRunner.run();
        assertTrue(oboMultiCalled.get(), "合并连接逐条模式应优先调用 StreamReadMultiConnectionOneByOneFunction");
    }

    @Test
    @DisplayName("ENG-03.3-04 StreamReadNormalBaseProxy 单连接视图过滤与全视图短路跳过底层 streamRead")
    void eng03_3_04_shouldFilterViewsAndShortCircuitWhenAllViews() throws Throwable {
        // 1. 代理契约验证：混合表+视图移除视图并输出排序 warn 日志；全视图短路底层调用次数=0
        TapTable normalTbl = new TapTable("t_orders");
        normalTbl.setType(MetaType.table.name());
        TapTable viewB = new TapTable("v_beta");
        viewB.setType(MetaType.view.name());
        TapTable viewA = new TapTable("v_alpha");
        viewA.setType(MetaType.view.name());

        Map<String, TapTable> rawMap = new LinkedHashMap<>();
        rawMap.put("t_orders", normalTbl);
        rawMap.put("v_beta", viewB);
        rawMap.put("v_alpha", viewA);

        TapConnectorContext ctx = mock(TapConnectorContext.class);
        Log mockLog = mock(Log.class);
        when(ctx.getTableMap()).thenReturn(kvReadOnlyMap(rawMap));
        when(ctx.getLog()).thenReturn(mockLog);

        List<String> receivedTables = new ArrayList<>();
        AtomicInteger batchCalls = new AtomicInteger(0);
        StreamReadFunctionProxy batchProxy = StreamReadFunctionProxy.instance((c, list, o, bs, cons) -> {
            batchCalls.incrementAndGet();
            receivedTables.addAll(list);
        });
        List<String> mixed = new ArrayList<>(List.of("t_orders", "v_beta", "v_alpha"));
        batchProxy.streamRead(ctx, mixed, null, 100, StreamReadConsumer.create((e, o) -> {}));
        assertEquals(1, batchCalls.get());
        assertEquals(List.of("t_orders"), receivedTables, "底层仅应收到普通表");
        verify(mockLog).warn("The view does not support CDC mode. The following views will skip the CDC phase: {}", "v_alpha, v_beta");

        AtomicInteger allViewBatchCalls = new AtomicInteger(0);
        StreamReadFunctionProxy allViewProxy = StreamReadFunctionProxy.instance((c, list, o, bs, cons) -> allViewBatchCalls.incrementAndGet());
        allViewProxy.streamRead(ctx, new ArrayList<>(List.of("v_alpha", "v_beta")), null, 100, StreamReadConsumer.create((e, o) -> {}));
        assertEquals(0, allViewBatchCalls.get(), "全视图列表应短路跳过底层 StreamReadFunction");

        AtomicInteger allViewOboCalls = new AtomicInteger(0);
        StreamReadOneByOneFunctionProxy allViewOboProxy = StreamReadOneByOneFunctionProxy.instance((c, list, o, cons) -> allViewOboCalls.incrementAndGet());
        allViewOboProxy.streamRead(ctx, new ArrayList<>(List.of("v_alpha")), null, StreamReadOneByOneConsumer.create((e, o) -> {}));
        assertEquals(0, allViewOboCalls.get(), "全视图列表应短路跳过底层 StreamReadOneByOneFunction");

        // 2. 真引擎端到端：库级任务含 1 张普通表 + 1 张视图，验证传给源连接器的 tableList 自动剔除了视图
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("sr04_view");
        String table = pair.table();
        String view = table + "_v";
        TapTable viewTapTable = new TapTable(view);
        viewTapTable.setType(MetaType.view.name());
        pair.source().withTable(viewTapTable);

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng033-04-view",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table, view));
        List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
        String taskId = harness.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                TaskFixture.TableModelSpec.table(table, fields),
                TaskFixture.TableModelSpec.view(view, fields)));
        try {
            pair.source().emitInsert(table, row(1, "real_table_ok"));
            pair.target().awaitTargetRowValue(table, 1, "name", "real_table_ok", Duration.ofSeconds(30));
            List<String> actualTables = pair.source().lastStreamReadTables();
            assertTrue(actualTables.contains(table), "源流读表列表应保留普通表: " + actualTables);
            assertFalse(actualTables.contains(view), "源流读表列表不应包含视图: " + actualTables);
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.3-05 StreamReadMultiBaseProxy 多连接视图剔除与 StreamReadBaseProxy#judgeTable 清理")
    void eng03_3_05_shouldRemoveViewsInMultiBaseProxyAndJudgeTable() throws Throwable {
        TapTableMap<String, TapTable> tableMap = TapTableMap.create("n_multi");
        TapTable t1 = new TapTable("t1");
        t1.setType(MetaType.table.name());
        TapTable t2 = new TapTable("t2");
        t2.setType(MetaType.table.name());
        TapTable v1 = new TapTable("v1");
        v1.setType(MetaType.view.name());
        TapTable v2 = new TapTable("v2");
        v2.setType(MetaType.view.name());
        tableMap.putNew("t1", t1, "q1");
        tableMap.putNew("t2", t2, "q2");
        tableMap.putNew("v1", v1, "q3");
        tableMap.putNew("v2", v2, "q4");

        Map<String, TapTable> rawMulti = new LinkedHashMap<>();
        rawMulti.put("t1", t1);
        rawMulti.put("t2", t2);
        rawMulti.put("v1", v1);
        rawMulti.put("v2", v2);

        TapConnectorContext ctx = mock(TapConnectorContext.class);
        Log mockLog = mock(Log.class);
        when(ctx.getTableMap()).thenReturn(kvReadOnlyMap(rawMulti));
        when(ctx.getLog()).thenReturn(mockLog);

        ConnectionConfigWithTables conn1 = ConnectionConfigWithTables.create().tables(new ArrayList<>(List.of("t1", "v1")));
        ConnectionConfigWithTables conn2 = ConnectionConfigWithTables.create().tables(new ArrayList<>(List.of("t2", "v2")));
        AtomicInteger calls1 = new AtomicInteger(0);
        StreamReadMultiConnectionFunctionProxy proxy1 = StreamReadMultiConnectionFunctionProxy.instance((c, l, o, bs, cons) -> calls1.incrementAndGet());
        proxy1.streamRead(ctx, new ArrayList<>(List.of(conn1, conn2)), null, 100, StreamReadConsumer.create((e, o) -> {}));
        assertEquals(1, calls1.get());
        assertEquals(List.of("t1"), conn1.getTables());
        assertEquals(List.of("t2"), conn2.getTables());

        ConnectionConfigWithTables conn3 = ConnectionConfigWithTables.create().tables(new ArrayList<>(List.of("t1", "v2")));
        AtomicInteger calls2 = new AtomicInteger(0);
        StreamReadMultiConnectionOneByOneFunctionProxy proxy2 = StreamReadMultiConnectionOneByOneFunctionProxy.instance((c, l, o, cons) -> calls2.incrementAndGet());
        proxy2.streamRead(ctx, new ArrayList<>(List.of(conn3)), null, StreamReadOneByOneConsumer.create((e, o) -> {}));
        assertEquals(1, calls2.get());
        assertEquals(List.of("t1"), conn3.getTables());

        ObsLogger obsLogger = mock(ObsLogger.class);
        StreamReadBaseProxy.judgeTable(tableMap, obsLogger);
        assertTrue(tableMap.containsKey("t1"));
        assertTrue(tableMap.containsKey("t2"));
        assertFalse(tableMap.containsKey("v1"));
        assertFalse(tableMap.containsKey("v2"));
        verify(obsLogger).warn("The view does not support CDC mode. The following views will skip the CDC phase: {}", "v1, v2");
    }

    @Test
    @DisplayName("ENG-03.3-06 toTapValueConcurrent 并发类型转换保序、停机关闭与 ConcurrentProcessorApplyException 脱敏传递")
    void eng03_3_06_shouldTransformConcurrentlyInOrderAndSanitizeApplyException() throws Exception {
        // 1. 真引擎开启 SOURCE_TO_TAP_VALUE_CONCURRENT=true 端到端顺序版本写入验证
        String prevEnable = System.getProperty(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_PROP_KEY);
        String prevNum = System.getProperty(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_NUM_PROP_KEY);
        System.setProperty(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_PROP_KEY, "true");
        System.setProperty(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_NUM_PROP_KEY, "4");
        try {
            EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("sr06_conc");
            String table = pair.table();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng033-06-conc",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            String taskId = harness.prepareAndStartCdc(pair, task, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
            try {
                // 并发转换处理器运行哨兵：HazelcastSourcePdkBaseNode#initToTapValueConcurrent:429 仅在开启并发转换时创建 ToTapValue-Runner-* 线程
                String expectedRunnerPrefix = "ToTapValue-Runner-";
                String expectedNodeMarker = "[" + TaskDtoBuilder.SOURCE_NODE_ID + "]";
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                        () -> Thread.getAllStackTraces().keySet().stream()
                                .anyMatch(t -> t.isAlive()
                                        && t.getName().contains(expectedRunnerPrefix)
                                        && t.getName().contains(expectedNodeMarker)),
                        "开启 SOURCE_TO_TAP_VALUE_CONCURRENT=true 后必须真实创建并运行 ToTapValue-Runner 并发转换线程");

                for (int i = 1; i <= 25; i++) {
                    pair.source().emitInsert(table, row(i, "init_" + i));
                }
                for (int ver = 1; ver <= 10; ver++) {
                    pair.source().emitUpdate(table, row(1, "v" + (ver - 1)), row(1, "ver_" + ver));
                }
                pair.target().awaitTargetRowCount(table, 25, Duration.ofSeconds(30));
                pair.target().awaitTargetRowValue(table, 1, "name", "ver_10", Duration.ofSeconds(30));
                assertEquals("ver_10", pair.target().targetRow(table, 1).get("name"), "并发类型转换必须严格保序");
            } finally {
                harness.stopCleanly(taskId);
            }
        } finally {
            restoreProp(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_PROP_KEY, prevEnable);
            restoreProp(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_NUM_PROP_KEY, prevNum);
        }

        // 2. ConcurrentProcessorApplyException 脱敏异常传递：严禁向 errorHandle 泄露 originValue 明文且保留原始 cause
        DataProcessorContext ctx = mockContextWithTaskDto();
        com.tapdata.tm.commons.dag.nodes.TableNode tableNode = new com.tapdata.tm.commons.dag.nodes.TableNode();
        tableNode.setId("src-n");
        tableNode.setName("src-n");
        tableNode.setDisabled(false);
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) tableNode);

        AtomicReference<Throwable> capturedError = new AtomicReference<>();
        HazelcastSourcePdkBaseNode node = new HazelcastSourcePdkDataNode(ctx) {
            @Override
            public io.tapdata.exception.TapCodeException errorHandle(Throwable t, String message) {
                capturedError.set(t);
                return null;
            }
        };
        ReflectionTestUtils.setField(node, "running", new AtomicBoolean(true));
        ReflectionTestUtils.setField(node, "toTapValueConcurrent", Boolean.TRUE);
        ReflectionTestUtils.setField(node, "firstComplete", false);
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));

        RuntimeException rootCause = new RuntimeException("codec boom");
        String sensitiveSecret = "TOP_SECRET_CREDIT_CARD_9988776655";
        @SuppressWarnings("unchecked")
        SimpleConcurrentProcessorImpl<List<TapdataEvent>, List<TapdataEvent>> mockProc = mock(SimpleConcurrentProcessorImpl.class);
        when(mockProc.get(anyLong(), any(TimeUnit.class)))
                .thenThrow(new ConcurrentProcessorApplyException(rootCause, Map.of("secret", sensitiveSecret)));
        ReflectionTestUtils.setField(node, "toTapValueConcurrentProcessor", mockProc);

        node.complete();

        Throwable reported = capturedError.get();
        assertNotNull(reported, "ConcurrentProcessorApplyException 必须传递至 errorHandle，禁止吞错");
        assertEquals("Concurrent transform to tap value failed", reported.getMessage());
        assertSame(rootCause, reported.getCause(), "必须保留原始 cause");
        ItAssertions.assertNoSecretLeaked(reported.getMessage(), sensitiveSecret);

        node.doClose();
        verify(mockProc).close();
    }

    @Test
    @DisplayName("ENG-03.3-07 TapEvent.time 为空严格阻断与 StreamReadFuncAspect 全阶段切面顺序校验")
    void eng03_3_07_shouldRejectNullTimeAndEmitStreamReadAspectsInOrder() {
        List<String> phases = new CopyOnWriteArrayList<>();
        AtomicBoolean cdcStartedSeen = new AtomicBoolean(false);
        AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
        AspectObserver<StreamReadFuncAspect> streamObserver = aspect -> {
            if (aspect == null) {
                return;
            }
            int state = aspect.getState();
            if (StreamReadFuncAspect.STATE_START == state) {
                aspect.streamingReadCompleteConsumers(evs -> phases.add("STREAM_" + StreamReadFuncAspect.STATE_STREAMING_READ_COMPLETED));
                aspect.streamingProcessCompleteConsumers(evs -> phases.add("STREAM_" + StreamReadFuncAspect.STATE_STREAMING_PROCESS_COMPLETED));
                aspect.streamingEnqueuedConsumers(evs -> phases.add("STREAM_" + StreamReadFuncAspect.STATE_STREAMING_ENQUEUED));
            } else if (StreamReadFuncAspect.STATE_STREAM_STARTED == state) {
                phases.add("STREAM_" + StreamReadFuncAspect.STATE_STREAM_STARTED);
            }
        };
        AspectObserver<CDCReadStartedAspect> cdcStartedObserver = aspect -> cdcStartedSeen.set(true);

        aspectManager.registerAspectObserver(StreamReadFuncAspect.class, 1, streamObserver);
        aspectManager.registerAspectObserver(CDCReadStartedAspect.class, 1, cdcStartedObserver);
        try {
            EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("sr07_order");
            String table = pair.table();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng033-07-order",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            String taskId = harness.prepareAndStartCdc(pair, task, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
            try {
                long beforeSeq = extractFakePdkSeq(taskId);
                pair.source().emitInsert(table, row(1, "aspect_ok"));
                pair.target().awaitTargetRowValue(table, 1, "name", "aspect_ok", Duration.ofSeconds(30));

                assertTrue(cdcStartedSeen.get(), "进入增量应触发 CDCReadStartedAspect");
                int idxStarted = phases.indexOf("STREAM_" + StreamReadFuncAspect.STATE_STREAM_STARTED);
                int idxRead = phases.indexOf("STREAM_" + StreamReadFuncAspect.STATE_STREAMING_READ_COMPLETED);
                int idxProc = phases.indexOf("STREAM_" + StreamReadFuncAspect.STATE_STREAMING_PROCESS_COMPLETED);
                int idxEnq = phases.indexOf("STREAM_" + StreamReadFuncAspect.STATE_STREAMING_ENQUEUED);
                assertTrue(idxStarted >= 0 && idxRead > idxStarted && idxProc > idxRead && idxEnq > idxProc,
                        "StreamReadFuncAspect 阶段顺序异常: " + phases);
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                        () -> extractFakePdkSeq(taskId) > beforeSeq && extractFakePdkSeq(taskId) >= 1L,
                        "写入后 syncProgress.streamOffset.seq 应真实前移（beforeSeq=" + beforeSeq + "）");
            } finally {
                harness.stopCleanly(taskId);
            }
        } finally {
            aspectManager.unregisterAspectObserver(StreamReadFuncAspect.class, streamObserver);
            aspectManager.unregisterAspectObserver(CDCReadStartedAspect.class, cdcStartedObserver);
        }

        // 负例：注入 TapEvent.getTime() == null 必须立即阻断进入 error，禁止静默放行
        EngineFeatureHarness.FakePdkPair nullTimePair = harness.fakePdkToFakePdk("sr07_nulltime");
        String nullTimeTable = nullTimePair.table();
        TaskDto nullTimeTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng033-07-nulltime",
                nullTimePair.sourceSpec().id, nullTimePair.targetSpec().id, List.of(nullTimeTable));
        String nullTimeTaskId = harness.prepareAndStartCdc(nullTimePair, nullTimeTask, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        TapInsertRecordEvent badEvent = TapInsertRecordEvent.create().table(nullTimeTable).after(row(1, "no_time")).referenceTime(System.currentTimeMillis());
        badEvent.setTime(null);
        nullTimePair.source().emitRawEvent(badEvent);
        harness.awaitTaskError(nullTimeTaskId, 30);
        String nullTimeErrorText = String.valueOf(harness.awaitErrorEvents(nullTimeTaskId, Duration.ofSeconds(15)));
        assertTrue(nullTimeErrorText.contains("TapEvent.time") && nullTimeErrorText.contains("NonNUll"),
                "TapEvent.time==null 必须上报精确 NonNUll 校验错误，实际 errorEvents=" + nullTimeErrorText);
        assertEquals(0L, nullTimePair.target().targetRowCount(nullTimeTable), "time=null 的事件严禁落库");
    }

    @Test
    @DisplayName("ENG-03.3-08 CdcDelay 启用门控、6 类 ts 解析、心跳表转 HeartbeatEvent 与 5 秒节流延迟切面")
    void eng03_3_08_shouldGateCdcDelayParseSixTsTypesConvertHeartbeatAndThrottle() throws Exception {
        // 1. needCdcDelay 启用门控矩阵
        assertFalse(invokeNeedCdcDelay(false, validHeartbeatMap()));
        assertFalse(invokeNeedCdcDelay(null, validHeartbeatMap()));
        assertFalse(invokeNeedCdcDelay(true, TapTableMap.create("n1")));
        TapTable emptyFieldsHb = new TapTable(ConnHeartbeatUtils.TABLE_NAME);
        TapTableMap<String, TapTable> emptyFieldsMap = TapTableMap.create("n2");
        emptyFieldsMap.putNew(ConnHeartbeatUtils.TABLE_NAME, emptyFieldsHb, "q_empty");
        assertFalse(invokeNeedCdcDelay(true, emptyFieldsMap));
        assertTrue(invokeNeedCdcDelay(true, validHeartbeatMap()));

        // CdcDelayDisable 不注表也不报延迟
        CdcDelayDisable disabled = new CdcDelayDisable();
        List<String> disabledTables = new ArrayList<>(List.of("orders"));
        assertFalse(disabled.addHeartbeatTable(disabledTables));
        assertEquals(List.of("orders"), disabledTables);
        AtomicInteger disabledCalls = new AtomicInteger(0);
        TapInsertRecordEvent sampleEv = TapInsertRecordEvent.create().table("orders").after(row(1, "a")).referenceTime(1000L);
        assertSame(sampleEv, disabled.filterAndCalcDelay(sampleEv, d -> disabledCalls.incrementAndGet()));
        assertEquals(0, disabledCalls.get());

        // 2. addHeartbeatTable 注入与 6 类 ts 解析 + 非法格式回落 referenceTime
        CdcDelay cdcDelay = new CdcDelay();
        List<String> tables = new ArrayList<>(List.of("orders"));
        assertTrue(cdcDelay.addHeartbeatTable(tables));
        assertTrue(tables.contains(ConnHeartbeatUtils.TABLE_NAME));

        CdcDelay existingHbDelay = new CdcDelay();
        List<String> tablesWithHb = new ArrayList<>(List.of("orders", ConnHeartbeatUtils.TABLE_NAME));
        assertFalse(existingHbDelay.addHeartbeatTable(tablesWithHb));

        Method parseTs = CdcDelay.class.getDeclaredMethod("parseTs", io.tapdata.entity.event.dml.TapRecordEvent.class);
        parseTs.setAccessible(true);
        long expectedMillis = 1_717_243_200_123L;
        long fallbackRef = 1_700_000_000_000L;

        assertEquals(expectedMillis, parseTs.invoke(null, heartbeatEvent(new Date(expectedMillis), fallbackRef)));
        assertEquals(expectedMillis, parseTs.invoke(null, heartbeatEvent(Instant.ofEpochMilli(expectedMillis), fallbackRef)));
        assertEquals(expectedMillis, parseTs.invoke(null, heartbeatEvent(expectedMillis, fallbackRef)));
        assertEquals(expectedMillis, parseTs.invoke(null, heartbeatEvent(
                LocalDateTime.ofInstant(Instant.ofEpochMilli(expectedMillis), ZoneOffset.UTC), fallbackRef)));
        assertEquals(expectedMillis, parseTs.invoke(null, heartbeatEvent(
                ZonedDateTime.ofInstant(Instant.ofEpochMilli(expectedMillis), ZoneOffset.UTC), fallbackRef)));
        assertEquals(expectedMillis, parseTs.invoke(null, heartbeatEvent("2024-06-01T12:00:00.123Z", fallbackRef)));
        assertEquals(fallbackRef, parseTs.invoke(null, heartbeatEvent("bad-ts-format", fallbackRef)));
        assertEquals(fallbackRef, parseTs.invoke(null, heartbeatEvent(null, fallbackRef)));

        // 3. 心跳表转 HeartbeatEvent + 5 秒节流 + 允许负延迟真实上报
        List<Long> delays = new ArrayList<>();
        TapEvent withinWindow = cdcDelay.filterAndCalcDelay(heartbeatEvent(System.currentTimeMillis() - 1000L, fallbackRef), delays::add);
        assertInstanceOf(HeartbeatEvent.class, withinWindow, "原列表不含心跳表时应将心跳 DML 转为 HeartbeatEvent");
        assertTrue(delays.isEmpty(), "5 秒节流窗口内不应重复上报延迟");

        ReflectionTestUtils.setField(cdcDelay, "lastUpdated", System.currentTimeMillis() - 6000L);
        long futureTs = System.currentTimeMillis() + 30_000L;
        TapEvent afterWindow = cdcDelay.filterAndCalcDelay(heartbeatEvent(futureTs, fallbackRef), delays::add);
        assertInstanceOf(HeartbeatEvent.class, afterWindow);
        assertEquals(1, delays.size());
        assertTrue(delays.get(0) < 0, "时钟超前场景应允许真实上报负延迟，实际=" + delays.get(0));
    }

    private static boolean invokeNeedCdcDelay(Boolean heartbeatEnable, TapTableMap<String, TapTable> tableMap) throws Exception {
        DataProcessorContext ctx = mockContextWithTaskDto();
        Connections conn = new Connections();
        conn.setHeartbeatEnable(heartbeatEnable);
        when(ctx.getConnections()).thenReturn(conn);
        when(ctx.getTapTableMap()).thenReturn(tableMap);
        HazelcastSourcePdkBaseNode node = new HazelcastSourcePdkDataNode(ctx);
        Method m = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("needCdcDelay");
        m.setAccessible(true);
        return (boolean) m.invoke(node);
    }

    private static long extractFakePdkSeq(String taskId) {
        String encoded = EngineFeatureHarness.extractLatestStreamOffset(harness.tm(), taskId);
        Object decoded = EngineFeatureHarness.decodeJdkStreamOffset(encoded);
        if (decoded instanceof Map<?, ?> m && m.get("seq") instanceof Number n) {
            return n.longValue();
        }
        return -1L;
    }

    private static DataProcessorContext mockContextWithTaskDto() {
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto taskDto = new TaskDto();
        taskDto.setId(new org.bson.types.ObjectId());
        taskDto.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        when(ctx.getTaskDto()).thenReturn(taskDto);
        return ctx;
    }

    private static KVReadOnlyMap<TapTable> kvReadOnlyMap(Map<String, TapTable> backing) {
        return new KVReadOnlyMap<>() {
            @Override
            public TapTable get(String key) {
                return backing.get(key);
            }

            @Override
            public io.tapdata.entity.utils.cache.Iterator<io.tapdata.entity.utils.cache.Entry<TapTable>> iterator() {
                java.util.Iterator<Map.Entry<String, TapTable>> it = backing.entrySet().iterator();
                return new io.tapdata.entity.utils.cache.Iterator<>() {
                    @Override
                    public boolean hasNext() {
                        return it.hasNext();
                    }

                    @Override
                    public io.tapdata.entity.utils.cache.Entry<TapTable> next() {
                        Map.Entry<String, TapTable> e = it.next();
                        return new io.tapdata.entity.utils.cache.Entry<>() {
                            @Override
                            public String getKey() {
                                return e.getKey();
                            }

                            @Override
                            public TapTable getValue() {
                                return e.getValue();
                            }
                        };
                    }
                };
            }
        };
    }

    private static TapTableMap<String, TapTable> validHeartbeatMap() {
        TapTable hb = new TapTable(ConnHeartbeatUtils.TABLE_NAME);
        hb.add(new TapField("id", "STRING").tapType(new TapString().bytes(64L)));
        hb.add(new TapField("ts", "BIGINT").tapType(new TapNumber()));
        TapTableMap<String, TapTable> map = TapTableMap.create("hb");
        map.putNew(ConnHeartbeatUtils.TABLE_NAME, hb, "q_hb");
        return map;
    }

    private static TapUpdateRecordEvent heartbeatEvent(Object tsValue, long refTime) {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("id", "hb-1");
        after.put("ts", tsValue);
        TapUpdateRecordEvent ev = TapUpdateRecordEvent.create()
                .table(ConnHeartbeatUtils.TABLE_NAME)
                .after(after)
                .referenceTime(refTime);
        ev.setTime(refTime);
        return ev;
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }

    private static void restoreProp(String key, String prev) {
        if (prev == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, prev);
        }
    }
}
