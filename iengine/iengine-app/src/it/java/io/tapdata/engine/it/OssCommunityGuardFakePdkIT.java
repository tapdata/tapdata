package io.tapdata.engine.it;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.entity.inspect.Inspect;
import com.tapdata.entity.inspect.InspectResult;
import com.tapdata.entity.inspect.InspectStatus;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.common.SettingService;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.error.EngineExCode_33;
import io.tapdata.exception.TapCodeException;
import io.tapdata.exception.TapOssNonsupportFunctionException;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkShareCDCNode;
import io.tapdata.flow.engine.V2.sharecdc.ReaderType;
import io.tapdata.flow.engine.V2.sharecdc.ShareCdcContext;
import io.tapdata.flow.engine.V2.sharecdc.impl.ShareCdcFactory;
import io.tapdata.inspect.InspectService;
import io.tapdata.inspect.InspectServiceImpl;
import io.tapdata.node.pdk.processor.TapTargetShareCDCNode;
import io.tapdata.sharecdc.impl.ShareCdcBaseReader;
import io.tapdata.sharecdc.impl.ShareCdcHZReader;
import io.tapdata.sharecdc.impl.ShareCdcPDKTaskReader;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.websocket.WebSocketEventResult;
import io.tapdata.websocket.handler.DataInspectEventHandler;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import sun.misc.Unsafe;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-12.6 社区版引擎边界守卫（{@code iengine-oss} 装配下共享挖掘写入/读取与企业数据校验全量 33001 拦截）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#201} 全部 8 条原子用例（{@code ENG-12.6-01} ~ {@code ENG-12.6-08}），
 * 零外部数据库，PR 必跑（仅 {@code oss} 装配）。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.PR_REQUIRED)
@DisplayName("ENG-12.6 社区版引擎边界守卫（iengine-oss 共享挖掘与企业校验 33001 强制拦截）")
class OssCommunityGuardFakePdkIT {

    private static final ObjectMapper JSON = new ObjectMapper();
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

    @Test
    @DisplayName("ENG-12.6-01 iengine-oss 装配基线与 TapOssNonsupportFunctionException 错误码 33001 契约")
    void eng12_6_01_ossAssemblyBaselineAndExceptionCode33001Contract() {
        List<Class<?>> ossGuardClasses = List.of(
                InspectServiceImpl.class,
                TapTargetShareCDCNode.class,
                ShareCdcBaseReader.class,
                ShareCdcHZReader.class,
                ShareCdcPDKTaskReader.class
        );
        for (Class<?> clazz : ossGuardClasses) {
            URL location = clazz.getProtectionDomain().getCodeSource() != null
                    ? clazz.getProtectionDomain().getCodeSource().getLocation()
                    : null;
            assertNotNull(location, clazz.getName() + " 必须存在可追溯的 CodeSource 位置");
            String loc = location.toString();
            assertTrue(loc.contains("iengine-oss"),
                    clazz.getName() + " 必须由 iengine-oss 装配加载，实际来源=" + loc);
        }

        TapOssNonsupportFunctionException ex = new TapOssNonsupportFunctionException();
        assertInstanceOf(TapCodeException.class, ex, "TapOssNonsupportFunctionException 必须继承 TapCodeException");
        assertEquals("33001", EngineExCode_33.UNABLE_SUPPORT_FUNCTION_EXCEPTION);
        assertEquals(EngineExCode_33.UNABLE_SUPPORT_FUNCTION_EXCEPTION, ex.getCode(),
                "错误码必须精确为 33001");
        assertEquals("The current version does not support this feature", ex.getMessage(),
                "默认错误消息必须与社区版守卫契约一致");
    }

    @Test
    @DisplayName("ENG-12.6-02 共享挖掘写入桩 TapTargetShareCDCNode 构造及全部 4 个处理方法强制拦截")
    void eng12_6_02_shareCdcWriteStubConstructorAndAllFourMethodsMustThrow33001() throws Exception {
        DataProcessorContext ctx = minimalDataProcessorContext();

        assertOssNonsupport(() -> new TapTargetShareCDCNode(ctx), "TapTargetShareCDCNode 构造器");
        assertOssNonsupport(() -> new HazelcastTargetPdkShareCDCNode(ctx), "HazelcastTargetPdkShareCDCNode 构造器");

        TapTargetShareCDCNode uninitialized = allocateWithoutConstructor(TapTargetShareCDCNode.class);
        assertAll(
                () -> assertOssNonsupport(() -> uninitialized.doInit(null, null), "TapTargetShareCDCNode#doInit"),
                () -> assertOssNonsupport(() -> uninitialized.processEvents(Collections.emptyList()), "TapTargetShareCDCNode#processEvents"),
                () -> assertOssNonsupport(uninitialized::doClose, "TapTargetShareCDCNode#doClose"),
                () -> assertOssNonsupport(() -> uninitialized.processShareLog(Collections.emptyList()), "TapTargetShareCDCNode#processShareLog")
        );
    }

    @Test
    @DisplayName("ENG-12.6-03 共享挖掘读取基类 ShareCdcBaseReader 与 ShareCdcHZReader 构造/init/close 拦截与 isRunning 守卫")
    void eng12_6_03_shareCdcBaseAndHzReaderGuards() throws Exception {
        Constructor<ShareCdcBaseReader> baseCtor = ShareCdcBaseReader.class.getDeclaredConstructor();
        baseCtor.setAccessible(true);
        InvocationTargetException baseEx = assertThrows(InvocationTargetException.class, baseCtor::newInstance);
        assertOssNonsupportException(baseEx.getCause(), "ShareCdcBaseReader 构造器");

        assertOssNonsupport(ShareCdcHZReader::new, "ShareCdcHZReader 默认构造器");

        ShareCdcBaseReader uninitBase = allocateWithoutConstructor(ShareCdcBaseReader.class);
        ShareCdcHZReader uninitHz = allocateWithoutConstructor(ShareCdcHZReader.class);
        assertAll(
                () -> assertOssNonsupport(() -> uninitBase.init(null), "ShareCdcBaseReader#init"),
                () -> assertOssNonsupport(uninitBase::close, "ShareCdcBaseReader#close"),
                () -> assertFalse(uninitBase.isRunning(), "ShareCdcBaseReader#isRunning 必须恒返回 false"),
                () -> assertOssNonsupport(() -> uninitHz.init(null), "ShareCdcHZReader#init"),
                () -> assertOssNonsupport(uninitHz::close, "ShareCdcHZReader#close"),
                () -> assertFalse(uninitHz.isRunning(), "ShareCdcHZReader#isRunning 必须恒返回 false")
        );
    }

    @Test
    @DisplayName("ENG-12.6-04 ShareCdcPDKTaskReader 与 ShareCdcFactory#shareCdcReader 反射加载强制拦截")
    void eng12_6_04_shareCdcPdkTaskReaderAndFactoryReflectionGuard() throws Exception {
        IllegalArgumentException nullCtxEx = assertThrows(
                IllegalArgumentException.class,
                () -> ShareCdcFactory.shareCdcReader(ReaderType.PDK_TASK_HAZELCAST, null, new Object()));
        assertTrue(nullCtxEx.getMessage().contains("Share cdc context is null"),
                "context 为 null 时必须先抛 IllegalArgumentException，实际=" + nullCtxEx.getMessage());

        ShareCdcContext ctx = mock(ShareCdcContext.class);
        InvocationTargetException factoryEx = assertThrows(
                InvocationTargetException.class,
                () -> ShareCdcFactory.shareCdcReader(ReaderType.PDK_TASK_HAZELCAST, ctx, Map.of("offset", 1L)));
        assertOssNonsupportException(factoryEx.getCause(), "ShareCdcFactory#shareCdcReader cause");

        // readerType 为 null 时默认路由至 PDK_TASK_HAZELCAST，同样触发 33001
        InvocationTargetException defaultTypeEx = assertThrows(
                InvocationTargetException.class,
                () -> ShareCdcFactory.shareCdcReader(null, ctx, Map.of("offset", 1L)));
        assertOssNonsupportException(defaultTypeEx.getCause(), "ShareCdcFactory#shareCdcReader(null) cause");

        ShareCdcPDKTaskReader uninitReader = allocateWithoutConstructor(ShareCdcPDKTaskReader.class);
        assertNull(uninitReader.memory(".*", "detail"), "ShareCdcPDKTaskReader#memory 必须安全返回 null");
        assertFalse(uninitReader.isRunning(), "ShareCdcPDKTaskReader#isRunning 必须返回 false");
    }

    @Test
    @DisplayName("ENG-12.6-05 HazelcastSourcePdkDataNode 共享挖掘读取路径在 OSS 装配下拒绝静默降级普通 CDC")
    void eng12_6_05_sourcePdkNodeShareCdcMustNotFallbackToNormalCdcInOss() {
        AtomicInteger ensureTablesHits = new AtomicInteger(0);
        harness.tm().registerCustomEndpoint("POST", "logcollector/ensureTables", (method, resource, query, body) -> {
            JsonNode payload = JSON.readTree(new String(body, StandardCharsets.UTF_8));
            if (!payload.hasNonNull("syncTaskId")
                    || !payload.hasNonNull("connectionId")
                    || !payload.hasNonNull("nodeId")
                    || !payload.has("tableNames") || !payload.get("tableNames").isArray()) {
                throw new IllegalArgumentException("Invalid ensureTables payload: " + payload);
            }
            ensureTablesHits.incrementAndGet();
            return "{\"code\":\"ok\",\"data\":{\"ready\":true}}".getBytes(StandardCharsets.UTF_8);
        });

        String taskId = null;
        try {
            EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("oss_sharecdc");
            String table = pair.table();
            pair.source().seedBatchRow(table, Map.of("id", 1, "name", "seed"));

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(),
                    "it-eng126-05-oss-sharecdc",
                    pair.sourceSpec().id,
                    pair.targetSpec().id,
                    List.of(table));
            // 显式关闭 enforceShareCdc：验证即使允许回退，遇到 33001（非 ShareCdcUnsupportedException）也绝不静默降级普通 CDC
            TaskDtoBuilder.configureShareCdc(task, true, false);

            TaskFixture.prepareCustom(
                    harness.runtime(),
                    task,
                    List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                            TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));
            taskId = harness.runtime().submitTask(task);
            harness.trackTask(taskId);

            harness.awaitTaskError(taskId, 90);
            List<Map<String, Object>> errorEvents = harness.awaitErrorEvents(taskId, Duration.ofSeconds(15));

            assertTrue(ensureTablesHits.get() >= 1,
                    "任务必须真正进入 HazelcastSourcePdkDataNode#doShareCdc 并调用 logcollector/ensureTables");
            assertTrue(errorEvents.stream()
                            .anyMatch(ev -> EngineExCode_33.UNABLE_SUPPORT_FUNCTION_EXCEPTION.equals(String.valueOf(ev.get("code")))),
                    "上报的 errorEvents 必须包含错误码精确为 33001 的记录，实际=" + errorEvents);
            assertEquals(0L, pair.source().streamReadInvocations(),
                    "OSS 装配触发 33001 后严禁被 tryNormalCdcIfNeed 静默降级调用普通 StreamReadFunction");
        } finally {
            harness.tm().clearCustomEndpoints();
            harness.stopIfRunning(taskId);
        }
    }

    @Test
    @DisplayName("ENG-12.6-06 InspectServiceImpl 全量 16 个方法（含 InspectService#startInspect 默认方法）拦截矩阵")
    void eng12_6_06_inspectServiceImplAll16MethodsThrow33001() {
        long nonSyntheticMethods = java.util.Arrays.stream(InspectService.class.getDeclaredMethods())
                .filter(m -> !m.isSynthetic())
                .count();
        assertEquals(16L, nonSyntheticMethods,
                "InspectService 接口非合成方法总数应为 16（如有新增方法必须同步补齐 OSS 拦截校验）");

        InspectService service = new InspectServiceImpl();
        Inspect dummyInspect = new Inspect();
        InspectResult dummyResult = new InspectResult();

        assertAll(
                () -> assertOssNonsupport(() -> service.startInspect(dummyInspect), "startInspect"),
                () -> assertOssNonsupport(() -> service.init(null, null), "init"),
                () -> assertOssNonsupport(() -> service.updateStatus("id", InspectStatus.SCHEDULING, "msg"), "updateStatus"),
                () -> assertOssNonsupport(() -> service.upsertInspectResult(dummyResult, true), "upsertInspectResult(2)"),
                () -> assertOssNonsupport(() -> service.upsertInspectResult(dummyResult), "upsertInspectResult(1)"),
                () -> assertOssNonsupport(() -> service.getLastDifferenceInspectResult("i", "f"), "getLastDifferenceInspectResult"),
                () -> assertOssNonsupport(() -> service.getLastInspectResult("i"), "getLastInspectResult"),
                () -> assertOssNonsupport(() -> service.getInspectResultById("r"), "getInspectResultById"),
                () -> assertOssNonsupport(() -> service.getInspectConnectionsById(dummyInspect), "getInspectConnectionsById"),
                () -> assertOssNonsupport(() -> service.insertInspectDetails(Collections.emptyList()), "insertInspectDetails"),
                () -> assertOssNonsupport(() -> service.onInspectStopped(dummyInspect), "onInspectStopped"),
                () -> assertOssNonsupport(() -> service.doInspectStop("i"), "doInspectStop"),
                () -> assertOssNonsupport(() -> service.inspectHeartBeat("i"), "inspectHeartBeat"),
                () -> assertOssNonsupport(() -> service.getInspectById("i"), "getInspectById"),
                () -> assertOssNonsupport(() -> service.handleDiffInspect(dummyInspect, 0L, dummyResult), "handleDiffInspect"),
                () -> assertOssNonsupport(() -> service.getConnectionDatabaseType("c"), "getConnectionDatabaseType")
        );
    }

    @Test
    @DisplayName("ENG-12.6-07 双 InspectFactory#getInstance 反射装配拦截与二次调用守卫回归")
    void eng12_6_07_bothInspectFactoriesReflectionGuardAndSecondCallBehavior() throws Exception {
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        SettingService settingService = harness.runtime().getBean(SettingService.class);

        resetInspectFactorySingletons();
        try {
            // (1) io.tapdata.inspect.InspectFactory：init 失败前不赋静态单例，二次调用仍抛 33001
            assertOssNonsupport(() -> io.tapdata.inspect.InspectFactory.getInstance(operator, settingService),
                    "io.tapdata.inspect.InspectFactory 首次 getInstance");
            assertNull(ReflectionTestUtils.getField(io.tapdata.inspect.InspectFactory.class, "inspectService"),
                    "io.tapdata.inspect.InspectFactory 初始化失败后静态单例必须保持 null");
            assertOssNonsupport(() -> io.tapdata.inspect.InspectFactory.getInstance(operator, settingService),
                    "io.tapdata.inspect.InspectFactory 二次 getInstance");

            // (2) io.tapdata.factory.InspectFactory：首次 init 抛 33001；二次即使拿到桩实例，继续调用 startInspect/doInspectStop 仍必抛 33001
            assertOssNonsupport(() -> io.tapdata.factory.InspectFactory.getInstance(operator, settingService),
                    "io.tapdata.factory.InspectFactory 首次 getInstance");
            InspectService secondResult;
            try {
                secondResult = io.tapdata.factory.InspectFactory.getInstance(operator, settingService);
            } catch (TapOssNonsupportFunctionException alreadyBlocked) {
                assertEquals(EngineExCode_33.UNABLE_SUPPORT_FUNCTION_EXCEPTION, alreadyBlocked.getCode());
                return;
            }
            assertInstanceOf(InspectServiceImpl.class, secondResult,
                    "二次调用返回的实例必须为 OSS InspectServiceImpl 桩");
            Inspect dummy = new Inspect();
            assertOssNonsupport(() -> secondResult.startInspect(dummy), "二次获取桩实例后 startInspect");
            assertOssNonsupport(() -> secondResult.doInspectStop("inspect-1"), "二次获取桩实例后 doInspectStop");
        } finally {
            resetInspectFactorySingletons();
        }
    }

    @Test
    @DisplayName("ENG-12.6-08 DataInspectEventHandler WebSocket 入口在 OSS 下收到启停校验指令返回明确失败结果")
    void eng12_6_08_dataInspectEventHandlerReturnsExplicitErrorOnOss() {
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        SettingService settingService = harness.runtime().getBean(SettingService.class);

        resetInspectFactorySingletons();
        try {
            DataInspectEventHandler handler = new DataInspectEventHandler();
            handler.initialize(operator, settingService);

            // 1. 空 event Map 返回明确失败消息
            WebSocketEventResult emptyRes = assertInstanceOf(
                    WebSocketEventResult.class, handler.handle(Collections.emptyMap()));
            assertEquals(WebSocketEventResult.EVENT_HANDLE_RESULT_ERRPR, emptyRes.getStatus());
            assertEquals(WebSocketEventResult.Type.EXECUTE_DATA_INSPECT_RESULT.getType(), emptyRes.getType());
            assertEquals("Inspect message can not be empty.", emptyRes.getError());

            // 2. status=scheduling 触发 InspectFactory/startInspect 抛 33001 -> 返回失败结果
            Map<String, Object> startEvent = new LinkedHashMap<>();
            startEvent.put("id", harness.newObjectIdHex());
            startEvent.put("status", InspectStatus.SCHEDULING.getCode());
            WebSocketEventResult startRes = assertInstanceOf(
                    WebSocketEventResult.class, handler.handle(startEvent));
            assertEquals(WebSocketEventResult.EVENT_HANDLE_RESULT_ERRPR, startRes.getStatus(),
                    "scheduling 在 OSS 下严禁返回 handleSuccess");
            assertEquals(WebSocketEventResult.Type.EXECUTE_DATA_INSPECT_RESULT.getType(), startRes.getType());
            assertEquals("Data inspect occurs an error.", startRes.getError());
            assertNotNull(startRes.getStack(), "失败结果必须附带异常栈");
            // WebSocketEventResult.handleFailed 经 Log4jUtil.getStackString(e) 仅输出 message + 调用栈行（不含异常类名）
            String expectedOssMsg = new TapOssNonsupportFunctionException().getMessage();
            assertTrue(startRes.getStack().startsWith(expectedOssMsg)
                            && startRes.getStack().contains("io.tapdata.inspect.InspectServiceImpl.init(")
                            && startRes.getStack().contains("io.tapdata.factory.InspectFactory.getInstance(")
                            && startRes.getStack().contains("io.tapdata.websocket.handler.DataInspectEventHandler.handle("),
                    "异常栈必须以 33001 默认消息开头并包含 InspectServiceImpl.init -> InspectFactory -> DataInspectEventHandler 完整调用链，实际="
                            + startRes.getStack());

            // 3. status=stopping 触发 InspectFactory/doInspectStop 抛 33001 -> 返回失败结果（同时覆盖二次调用路径）
            Map<String, Object> stopEvent = new LinkedHashMap<>();
            stopEvent.put("id", harness.newObjectIdHex());
            stopEvent.put("status", InspectStatus.STOPPING.getCode());
            WebSocketEventResult stopRes = assertInstanceOf(
                    WebSocketEventResult.class, handler.handle(stopEvent));
            assertEquals(WebSocketEventResult.EVENT_HANDLE_RESULT_ERRPR, stopRes.getStatus(),
                    "stopping 在 OSS 下严禁返回 handleSuccess");
            assertEquals(WebSocketEventResult.Type.EXECUTE_DATA_INSPECT_RESULT.getType(), stopRes.getType());
            assertEquals("Data inspect occurs an error.", stopRes.getError());
            assertNotNull(stopRes.getStack(), "stopping 失败结果必须附带异常栈");
            assertTrue(stopRes.getStack().startsWith(expectedOssMsg)
                            && (stopRes.getStack().contains("io.tapdata.inspect.InspectServiceImpl.doInspectStop(")
                            || stopRes.getStack().contains("io.tapdata.inspect.InspectServiceImpl.init("))
                            && stopRes.getStack().contains("io.tapdata.websocket.handler.DataInspectEventHandler.handle("),
                    "stopping 异常栈必须以 33001 默认消息开头并包含 InspectServiceImpl -> DataInspectEventHandler 调用栈，实际="
                            + stopRes.getStack());
        } finally {
            resetInspectFactorySingletons();
        }
    }

    private static void resetInspectFactorySingletons() {
        ReflectionTestUtils.setField(io.tapdata.inspect.InspectFactory.class, "inspectService", null);
        ReflectionTestUtils.setField(io.tapdata.factory.InspectFactory.class, "inspectService", null);
    }

    private static DataProcessorContext minimalDataProcessorContext() {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setName("oss-sharecdc-guard-task");
        task.setSyncType(TaskDto.SYNC_TYPE_LOG_COLLECTOR);
        task.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_CDC);
        TableNode node = new TableNode();
        node.setId("sharecdc-target-node");
        node.setName("sharecdc-target");
        com.tapdata.entity.Connections targetConn = new com.tapdata.entity.Connections();
        targetConn.setId(new ObjectId().toHexString());
        targetConn.setName("sharecdc-target-conn");
        targetConn.setDatabase_type("mongodb");
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        when(ctx.getTaskDto()).thenReturn(task);
        when(ctx.getTargetConn()).thenReturn(targetConn);
        when(ctx.getSourceConn()).thenReturn(targetConn);
        org.mockito.Mockito.doReturn(node).when(ctx).getNode();
        return ctx;
    }

    @FunctionalInterface
    private interface ThrowingCall {
        void run() throws Throwable;
    }

    private static void assertOssNonsupport(ThrowingCall call, String label) {
        Throwable caught = assertThrows(Throwable.class, call::run, label + " 必须抛出异常");
        assertOssNonsupportException(caught, label);
    }

    private static void assertOssNonsupportException(Throwable caught, String label) {
        TapOssNonsupportFunctionException ex = assertInstanceOf(
                TapOssNonsupportFunctionException.class, caught,
                label + " 必须抛出 TapOssNonsupportFunctionException，实际=" + caught);
        assertEquals(EngineExCode_33.UNABLE_SUPPORT_FUNCTION_EXCEPTION, ex.getCode(),
                label + " 错误码必须为 33001");
    }

    @SuppressWarnings("unchecked")
    private static <T> T allocateWithoutConstructor(Class<T> clazz) throws Exception {
        Field unsafeField = Unsafe.class.getDeclaredField("theUnsafe");
        unsafeField.setAccessible(true);
        Unsafe unsafe = (Unsafe) unsafeField.get(null);
        return (T) unsafe.allocateInstance(clazz);
    }
}
