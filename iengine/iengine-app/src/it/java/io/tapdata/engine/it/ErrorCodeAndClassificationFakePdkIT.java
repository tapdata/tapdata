package io.tapdata.engine.it;

import com.hazelcast.spi.exception.RetryableHazelcastException;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.ErrorCodeConfig;
import io.tapdata.ErrorCodeEntity;
import io.tapdata.PDKExCode_10;
import io.tapdata.common.JetExceptionFilter;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.error.TaskProcessorExCode_11;
import io.tapdata.error.TaskTargetProcessorExCode_15;
import io.tapdata.exception.TapCodeException;
import io.tapdata.exception.TapExClass;
import io.tapdata.exception.TapPdkUserPwdInvalidEx;
import io.tapdata.flow.engine.V2.exception.ErrorHandleException;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.apis.functions.connection.ErrorHandleFunction;
import io.tapdata.pdk.apis.functions.connection.RetryOptions;
import io.tapdata.pdk.core.error.TapPdkRunnerExCode_18;
import io.tapdata.pdk.core.utils.RetryUtils;
import io.tapdata.services.errorcode.ErrorCodeService;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.util.ItAssertions;
import io.tapdata.utils.AppType;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.Filter;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.impl.Log4jLogEvent;
import org.apache.logging.log4j.message.SimpleMessage;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-08.2 不可恢复异常快败、多语言错误码渲染、AppType 默认解决方案、异常解包分流与 Jet 日志过滤（Fake-PDK 零外库，PR 必跑）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#149} 8 条 Fake-PDK 用例：
 * {@code ENG-05-06}、{@code ENG-08.2-01} ~ {@code ENG-08.2-07}。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.PR_REQUIRED)
@DisplayName("ENG-08.2 可恢复 vs 不可恢复异常分流与多语言错误码体系（Fake-PDK）")
class ErrorCodeAndClassificationFakePdkIT {

    private static EngineFeatureHarness harness;

    @TapExClass(code = 99801, module = "NoPrefixMod", describe = "module without explicit prefix")
    interface NoPrefixExCode {
        String CODE = "99801001";
    }

    @TapExClass(code = 99802, module = "WithPrefixMod", prefix = "custom", describe = "module with explicit prefix")
    interface WithPrefixExCode {
        String CODE = "99802001";
    }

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
    @DisplayName("ENG-05-06 不可重试异常（鉴权错/约束违背）立即快败 0 次无意义重试秒级收敛 error")
    void eng05_06_nonRecoverableExceptionFailsFastWithoutRetry() {
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("non_recov_fastfail");
        String table = pair.table();
        pair.source().seedBatchRow(table, row(1, "row1"));

        // 注入不可恢复鉴权异常 TapPdkUserPwdInvalidEx（PDKExCode_10.USERNAME_PASSWORD_INVALID, recoverable=false）
        ErrorCodeEntity authEntity = ErrorCodeConfig.getInstance().getErrorCode(PDKExCode_10.USERNAME_PASSWORD_INVALID);
        assertNotNull(authEntity, "PDKExCode_10.USERNAME_PASSWORD_INVALID 必须已注册");
        assertFalse(authEntity.isRecoverable(), "USERNAME_PASSWORD_INVALID 必须为不可恢复错误码");

        pair.target().setWriteErrorPersistent(
                new TapPdkUserPwdInvalidEx("fake-pdk", "bad_user", new RuntimeException("access denied for bad_user")));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng05-06-fast-fail",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        // 配置较长重试周期（15s）与总窗口（5 分钟）：若误入重试等待必会耗时 >15s 且写入次数 >1
        task.setRetryIntervalSecond(15L);
        task.setMaxRetryTimeMinute(5L);

        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));

        long startMs = System.currentTimeMillis();
        String taskId = harness.runtime().submitTask(task);
        harness.trackTask(taskId);
        try {
            harness.awaitTaskError(taskId, 30);
            long elapsedMs = System.currentTimeMillis() - startMs;
            assertTrue(elapsedMs < 15_000L,
                    "不可恢复鉴权错必须秒级快败，不得进入 15s 重试周期，实际耗时=" + elapsedMs + "ms");
            assertEquals(1, pair.target().writeAttempts(),
                    "不可恢复异常必须 0 次重试（仅首次尝试 1 次即失败），实际尝试=" + pair.target().writeAttempts());

            List<Map<String, Object>> errorEvents = harness.awaitErrorEvents(taskId, Duration.ofSeconds(10));
            assertTrue(errorEvents.stream().anyMatch(e -> PDKExCode_10.USERNAME_PASSWORD_INVALID.equals(String.valueOf(e.get("code")))),
                    "errorEvents 必须保留不可恢复错误码 " + PDKExCode_10.USERNAME_PASSWORD_INVALID + "，实际=" + errorEvents);
        } finally {
            harness.stopIfRunning(taskId);
        }
    }

    @Test
    @DisplayName("ENG-08.2-01 ErrorCodeService#getErrorCodeWithDynamic 多语言切换、未知语言回退 EN 与 {} 动态参数渲染")
    void eng08_2_01_errorCodeServiceI18nFallbackAndDynamicParameters() {
        ErrorCodeService service = new ErrorCodeService();
        String code = TaskTargetProcessorExCode_15.CREATE_INDEX_TABLE_NOT_FOUND;
        String[] params = new String[]{"orders_tbl"};

        Map<String, Object> cn = service.getErrorCodeWithDynamic(code, "cn", params);
        assertEquals(code, cn.get("errorCode"));
        assertTrue(String.valueOf(cn.get("describe")).contains("无法获取目标表模型"), "cn 应返回中文 describe=" + cn.get("describe"));
        assertEquals("创建目标表索引时，无法获取表 orders_tbl 的模型", cn.get("dynamicDescribe"));

        Map<String, Object> en = service.getErrorCodeWithDynamic(code, "en", params);
        assertTrue(String.valueOf(en.get("describe")).contains("target table schema does not exist"), "en 应返回英文 describe");
        assertEquals("The model of table orders_tbl cannot be obtained when creating the target table index", en.get("dynamicDescribe"));

        Map<String, Object> blankLang = service.getErrorCodeWithDynamic(code, "   ", params);
        assertEquals(en.get("describe"), blankLang.get("describe"), "空白语言必须回退 Language.EN");
        assertEquals(en.get("dynamicDescribe"), blankLang.get("dynamicDescribe"));

        Map<String, Object> unknownLang = service.getErrorCodeWithDynamic(code, "jp", params);
        assertEquals(en.get("describe"), unknownLang.get("describe"), "未知语言 jp 必须回退 Language.EN");
        assertEquals(en.get("dynamicDescribe"), unknownLang.get("dynamicDescribe"));

        // 无动态参数时返回空串，未注册错误码返回空 Map
        Map<String, Object> noParams = service.getErrorCodeWithDynamic(code, "cn", null);
        assertEquals("", noParams.get("dynamicDescribe"));
        assertTrue(service.getErrorCodeWithDynamic("UNREGISTERED_CODE_999999", "cn", params).isEmpty());
    }

    @Test
    @DisplayName("ENG-08.2-02 ErrorCodeService#defaultSolution 空解决方案按 AppType（DAAS vs DRS/DFS 与 null）差异回退")
    void eng08_2_02_defaultSolutionFallbackByAppTypeAndLanguage() throws Exception {
        ErrorCodeService service = new ErrorCodeService();
        Class<?> langEnum = Class.forName("io.tapdata.services.errorcode.ErrorCodeService$Language");
        @SuppressWarnings("unchecked")
        Object cnLang = Enum.valueOf((Class<Enum>) langEnum, "CN");
        @SuppressWarnings("unchecked")
        Object enLang = Enum.valueOf((Class<Enum>) langEnum, "EN");
        Method defaultSolution = ErrorCodeService.class.getDeclaredMethod("defaultSolution", AppType.class, langEnum);
        defaultSolution.setAccessible(true);

        String daasCn = (String) defaultSolution.invoke(service, AppType.DAAS, cnLang);
        String daasEn = (String) defaultSolution.invoke(service, AppType.DAAS, enLang);
        String drsCn = (String) defaultSolution.invoke(service, AppType.DRS, cnLang);
        String drsEn = (String) defaultSolution.invoke(service, AppType.DRS, enLang);
        String dfsCn = (String) defaultSolution.invoke(service, AppType.DFS, cnLang);
        String dfsEn = (String) defaultSolution.invoke(service, AppType.DFS, enLang);
        String nullAppCn = (String) defaultSolution.invoke(service, null, cnLang);
        String nullAppEn = (String) defaultSolution.invoke(service, null, enLang);

        assertTrue(daasCn.contains("复制"), "DAAS 中文默认方案必须含“复制”引导");
        assertTrue(daasEn.contains("Copy"), "DAAS 英文默认方案必须含 \"Copy\" 引导");
        assertTrue(drsCn.contains("创建工单"), "DRS 中文默认方案必须含“创建工单”引导");
        assertTrue(drsEn.contains("Create Ticket"), "DRS 英文默认方案必须含 \"Create Ticket\" 引导");
        assertEquals(drsCn, dfsCn, "DFS 中文应与 DRS 一致含“创建工单”");
        assertEquals(drsEn, dfsEn, "DFS 英文应与 DRS 一致含 \"Create Ticket\"");
        assertEquals(daasCn, nullAppCn, "appType==null 中文必须回退 DAAS");
        assertEquals(daasEn, nullAppEn, "appType==null 英文必须回退 DAAS");

        // 端到端 getErrorCodeWithDynamic：针对无 solution 配置的错误码（15018 HANDLE_EVENTS_FAILED），在 DAAS 环境自动回退默认方案
        Map<String, Object> res = service.getErrorCodeWithDynamic(TaskTargetProcessorExCode_15.HANDLE_EVENTS_FAILED, "cn", null);
        assertEquals(daasCn, res.get("solution"), "未配置 solutionCN 的错误码应自动回退当前 AppType(DAAS) 默认解决方案");
    }

    @Test
    @DisplayName("ENG-08.2-03 ErrorCodeEntity#fullErrorCode 与 ErrorCodeService 前缀拼装差异及 toString 缺陷核验")
    void eng08_2_03_fullErrorCodePrefixDivergenceAndToStringDynamicDescriptionCnDefect() {
        ErrorCodeEntity noPrefixEntity = ErrorCodeEntity.create()
                .code(NoPrefixExCode.CODE)
                .name("NO_PREFIX_ERR")
                .describe("en desc")
                .describeCN("中文描述")
                .dynamicDescription("en-dynamic-{}")
                .dynamicDescriptionCN("cn-dynamic-{}")
                .sourceExClass(NoPrefixExCode.class);

        ErrorCodeEntity withPrefixEntity = ErrorCodeEntity.create()
                .code(WithPrefixExCode.CODE)
                .name("WITH_PREFIX_ERR")
                .sourceExClass(WithPrefixExCode.class);

        // 1. 无 TapExClass.prefix()：ErrorCodeEntity#fullErrorCode 使用默认大写 "TAP"+code；有 prefix 时转大写
        assertEquals("TAP" + NoPrefixExCode.CODE, noPrefixEntity.fullErrorCode());
        assertEquals("CUSTOM" + WithPrefixExCode.CODE, withPrefixEntity.fullErrorCode());

        // 2. ErrorCodeService 拼装逻辑：无 prefix 时拼 tapExClass.module()+code（不转大写），与 fullErrorCode 存在差异
        Map<String, ErrorCodeEntity> registry = ErrorCodeConfig.getInstance().getErrorCodeEntityMap();
        registry.put(NoPrefixExCode.CODE, noPrefixEntity);
        registry.put(WithPrefixExCode.CODE, withPrefixEntity);
        try {
            ErrorCodeService service = new ErrorCodeService();
            Map<String, Object> noPrefixMap = service.getErrorCode(NoPrefixExCode.CODE, "en");
            assertEquals("NoPrefixMod" + NoPrefixExCode.CODE, noPrefixMap.get("fullErrorCode"),
                    "ErrorCodeService 在 TapExClass.prefix 为空时拼装 module()+code 且不转大写");
            Map<String, Object> withPrefixMap = service.getErrorCode(WithPrefixExCode.CODE, "en");
            assertEquals("custom" + WithPrefixExCode.CODE, withPrefixMap.get("fullErrorCode"),
                    "ErrorCodeService 在 TapExClass.prefix 非空时保留原大小写 prefix+code");
        } finally {
            registry.remove(NoPrefixExCode.CODE);
            registry.remove(WithPrefixExCode.CODE);
        }

        // 3. ErrorCodeEntity#toString 缺陷：dynamicDescriptionCN 字段误输出 dynamicDescription 的值
        String rendered = noPrefixEntity.toString();
        assertTrue(rendered.contains("dynamicDescription='en-dynamic-{}'"), "toString 必须包含英文 dynamicDescription");
        assertTrue(rendered.contains("dynamicDescriptionCN='en-dynamic-{}'"),
                "实测现状 ErrorCodeEntity#toString 把 dynamicDescriptionCN 误输出成了 dynamicDescription");
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#149/ENG-DEF-TBD-5D-7",
                "error-code-core ErrorCodeEntity#toString 将 dynamicDescriptionCN 误读取为 this.dynamicDescription 字段",
                "ENG-DEF-TBD-5D-7 dynamicDescriptionCN 应输出中文值",
                () -> assertTrue(rendered.contains("dynamicDescriptionCN='cn-dynamic-{}'"),
                        "ENG-DEF-TBD-5D-7 dynamicDescriptionCN 应输出中文值，实际 toString=" + rendered));
    }

    @Test
    @DisplayName("ENG-08.2-04 RetryUtils#callErrorHandleFunctionIfNeed 两重载异常解包与 UNKNOWN_ERROR 行为差异")
    void eng08_2_04_callErrorHandleFunctionTwoOverloadsUnwrapAndUnknownErrorDiff() throws Exception {
        Method fiveArg = RetryUtils.class.getDeclaredMethod(
                "callErrorHandleFunctionIfNeed",
                PDKMethod.class, String.class, Throwable.class, ErrorHandleFunction.class,
                io.tapdata.pdk.apis.context.TapConnectionContext.class);
        fiveArg.setAccessible(true);

        ErrorHandleFunction alwaysRetry = (ctx, method, ex) -> RetryOptions.create().needRetry(true);
        TapCodeException nonRecoverable = new TapCodeException(PDKExCode_10.USERNAME_PASSWORD_INVALID, "bad pwd");
        TapCodeException recoverable = new TapCodeException(TaskTargetProcessorExCode_15.WRITE_RECORD_COMMON_FAILED, "transient");
        TapCodeException unknown = new TapCodeException(TapPdkRunnerExCode_18.UNKNOWN_ERROR, "unknown runner error");
        RuntimeException wrappedNonRecoverable = new RuntimeException("outer", nonRecoverable);

        // 1. 5 参重载：顶层不可恢复 TapCodeException 覆盖 ErrorHandleFunction 的 needRetry(true) -> false
        RetryOptions r1 = (RetryOptions) fiveArg.invoke(null, PDKMethod.TARGET_WRITE_RECORD, "m", nonRecoverable, alwaysRetry, null);
        assertFalse(r1.isNeedRetry(), "5参重载顶层不可恢复 TapCodeException 必须覆盖 needRetry 为 false");

        // 2. 5 参重载：顶层 TapPdkRunnerExCode_18.UNKNOWN_ERROR 豁免覆盖，保留 ErrorHandleFunction 的 needRetry(true)
        RetryOptions rUnknown = (RetryOptions) fiveArg.invoke(null, PDKMethod.TARGET_WRITE_RECORD, "m", unknown, alwaysRetry, null);
        assertTrue(rUnknown.isNeedRetry(), "5参重载顶层 UNKNOWN_ERROR 必须豁免覆写，保留连接器 needRetry=true");

        // 3. 5 参重载：嵌套 cause 中的不可恢复 TapCodeException 不解包 -> 保留 ErrorHandleFunction 的 needRetry(true)
        RetryOptions rWrapped = (RetryOptions) fiveArg.invoke(null, PDKMethod.TARGET_WRITE_RECORD, "m", wrappedNonRecoverable, alwaysRetry, null);
        assertTrue(rWrapped.isNeedRetry(), "5参重载仅判断顶层 instanceof TapCodeException，不解包嵌套 cause");

        // 4. 5 参重载：顶层可恢复 TapCodeException 覆盖连接器 needRetry(false) -> true
        ErrorHandleFunction neverRetry = (ctx, method, ex) -> RetryOptions.create().needRetry(false);
        RetryOptions rRecov = (RetryOptions) fiveArg.invoke(null, PDKMethod.TARGET_WRITE_RECORD, "m", recoverable, neverRetry, null);
        assertTrue(rRecov.isNeedRetry(), "5参重载顶层可恢复 TapCodeException 必须置 needRetry=true");

        // 5. 1 参重载：使用 matchThrowable 解包 cause，可恢复置 true；不可恢复因缺 else 分支保持默认 false（RetryOptions.create() 默认 needRetry=false）
        RetryOptions singleWrappedRecov = RetryUtils.callErrorHandleFunctionIfNeed(new RuntimeException("outer", recoverable));
        assertTrue(singleWrappedRecov.isNeedRetry(), "1参重载通过 matchThrowable 解包嵌套可恢复 TapCodeException 应返回 needRetry=true");
        RetryOptions singleNonRecov = RetryUtils.callErrorHandleFunctionIfNeed(wrappedNonRecoverable);
        assertFalse(singleNonRecov.isNeedRetry(), "1参重载对不可恢复异常无 else 显式分支，保持默认 needRetry=false");
    }

    @Test
    @DisplayName("ENG-08.2-05 连接器 ErrorHandleFunction#needRetry 自身抛异常包装为 CALL_ERROR_HANDLE_API_ERROR")
    void eng08_2_05_errorHandleFunctionThrowsWrappedAsCallErrorHandleApiError() throws Exception {
        Method fiveArg = RetryUtils.class.getDeclaredMethod(
                "callErrorHandleFunctionIfNeed",
                PDKMethod.class, String.class, Throwable.class, ErrorHandleFunction.class,
                io.tapdata.pdk.apis.context.TapConnectionContext.class);
        fiveArg.setAccessible(true);

        RuntimeException originalErr = new RuntimeException("db socket failure");
        IllegalStateException handlerBoom = new IllegalStateException("errorHandle crashed");
        ErrorHandleFunction brokenHandler = (ctx, method, ex) -> {
            throw handlerBoom;
        };

        java.lang.reflect.InvocationTargetException ite = assertThrows(
                java.lang.reflect.InvocationTargetException.class,
                () -> fiveArg.invoke(null, PDKMethod.SOURCE_STREAM_READ, "stream", originalErr, brokenHandler, null));
        Throwable target = ite.getTargetException();
        assertTrue(target instanceof TapCodeException, "必须包装为 TapCodeException，实际=" + target);
        TapCodeException codeEx = (TapCodeException) target;
        assertEquals(TapPdkRunnerExCode_18.CALL_ERROR_HANDLE_API_ERROR, codeEx.getCode());
        assertSame(handlerBoom, codeEx.getCause(), "cause 必须保留 ErrorHandleFunction 抛出的异常");
        String[] dynamicParams = codeEx.getDynamicDescriptionParameters();
        assertNotNull(dynamicParams);
        assertEquals(2, dynamicParams.length);
        assertEquals(PDKMethod.SOURCE_STREAM_READ.name(), dynamicParams[0]);
        assertEquals(String.valueOf(originalErr), dynamicParams[1]);
    }

    @Test
    @DisplayName("ENG-08.2-06 ErrorHandleException 固定错误码 11005 与保留原始异常堆栈防重入")
    void eng08_2_06_errorHandleExceptionFixedCodeAndOriginalStackPreserved() {
        IllegalArgumentException original = new IllegalArgumentException("root cause in connector");
        IllegalStateException handleFailure = new IllegalStateException("tm client failed during errorHandle");

        ErrorHandleException ex = new ErrorHandleException(handleFailure, original);
        assertEquals(TaskProcessorExCode_11.ERROR_HANDLE_FAILED, ex.getCode(),
                "ErrorHandleException 必须固定使用 TaskProcessorExCode_11.ERROR_HANDLE_FAILED");
        assertSame(handleFailure, ex.getCause());
        assertSame(original, ex.getOriginalException());

        String msg = ex.getMessage();
        assertTrue(msg.contains("Handle some exception failed, unable to stop the task in error status."));
        assertTrue(msg.contains("Original exception: java.lang.IllegalArgumentException: root cause in connector"),
                "getMessage 必须包含原始异常类型与信息，实际=" + msg);
        assertTrue(msg.contains("Stack: ") && msg.contains(ErrorCodeAndClassificationFakePdkIT.class.getSimpleName()),
                "getMessage 必须附带 Log4jUtil.getStackString 堆栈防根因丢失");

        ErrorHandleException withoutOriginal = new ErrorHandleException(handleFailure, null);
        assertEquals("Handle some exception failed, unable to stop the task in error status.", withoutOriginal.getMessage());
    }

    @Test
    @DisplayName("ENG-08.2-07 JetExceptionFilter 仅过滤顶层 CancellationException 与 RetryableHazelcastException")
    void eng08_2_07_jetExceptionFilterTopLevelOnly() {
        JetExceptionFilter filter = new JetExceptionFilter.TapLogBuilder().build();

        LogEvent cancelEvent = logEventWithThrown(new CancellationException("jet job cancelled"));
        LogEvent retryableHzEvent = logEventWithThrown(new RetryableHazelcastException("hz member restarting"));
        LogEvent wrappedCancelEvent = logEventWithThrown(new RuntimeException("outer", new CancellationException("nested")));
        LogEvent normalEvent = logEventWithThrown(new IllegalStateException("normal runtime error"));
        LogEvent noThrownEvent = logEventWithThrown(null);

        assertEquals(filter.getOnMismatch(), filter.filter(cancelEvent),
                "顶层 CancellationException 必须返回 onMismatch（默认 DENY）");
        assertEquals(filter.getOnMismatch(), filter.filter(retryableHzEvent),
                "顶层 RetryableHazelcastException 必须返回 onMismatch（默认 DENY）");
        assertEquals(Filter.Result.NEUTRAL, filter.filter(wrappedCancelEvent),
                "外层包装的 CancellationException 不解包 cause，必须返回 NEUTRAL");
        assertEquals(Filter.Result.NEUTRAL, filter.filter(normalEvent),
                "普通 RuntimeException 必须返回 NEUTRAL");
        assertEquals(Filter.Result.NEUTRAL, filter.filter(noThrownEvent),
                "无异常日志事件必须返回 NEUTRAL");
    }

    private static LogEvent logEventWithThrown(Throwable thrown) {
        return Log4jLogEvent.newBuilder()
                .setLoggerName("io.tapdata.jet.test")
                .setLevel(Level.ERROR)
                .setMessage(new SimpleMessage("jet log"))
                .setThrown(thrown)
                .build();
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }
}
