package io.tapdata.engine.it;

import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.ErrorCodeConfig;
import io.tapdata.ErrorCodeEntity;
import io.tapdata.PDKExCode_10;
import io.tapdata.entity.memory.MemoryFetcher;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.error.TaskTargetProcessorExCode_15;
import io.tapdata.exception.TapCodeException;
import io.tapdata.exception.TapExClass;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.pdk.core.error.TapPdkRunnerUnknownException;
import io.tapdata.pdk.core.utils.RetryUtils;
import io.tapdata.services.errorcode.ErrorCodeService;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-08.2 错误码 MemoryFetcher 运行期查询统计与嵌套 TapCodeException / 未注册码 NPE 边界（MongoDB 副本集，PR 必跑）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#149} 2 条 MongoDB 用例：
 * {@code ENG-08.2-08}、{@code ENG-08.2-09}。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_REQUIRED)
@DisplayName("ENG-08.2 ErrorCodeService#memory 统计契约与嵌套 TapCodeException/未注册码边界（MongoDB）")
class ErrorCodeRuntimeAndUnregisteredMongoIT {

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
    @DisplayName("ENG-08.2-08 ErrorCodeService#memory 精确查询、SUMMARY 升序汇总统计与 IN_DETAIL 明细契约")
    void eng08_2_08_errorCodeServiceMemoryFetcherExactSummaryAndDetailContract() {
        // 先跑通真实 MongoDB 同步任务确保引擎与 ErrorCodeConfig / PDKIntegration MemoryFetcher 全量初始化
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("errcode_mem");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "ok"));
        TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                harness.newObjectIdHex(), "it-eng082-08-mem",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(coll, mongoFields()))));
        String taskId = harness.runtime().submitTask(task);
        harness.trackTask(taskId);
        harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_COMPLETE);
        assertEquals(1L, pair.targetMongo().count(coll));

        ErrorCodeService service = new ErrorCodeService();
        DataMap registeredMemory = PDKIntegration.outputMemoryFetchersInDataMap(
                List.of("ErrorCode"), null, MemoryFetcher.MEMORY_LEVEL_SUMMARY);
        assertTrue(registeredMemory != null && registeredMemory.containsKey("ErrorCode"),
                "ErrorCodeService 构造后必须向 PDKIntegration 注册 ErrorCode MemoryFetcher，实际=" + registeredMemory);

        // 1. keyRegex 非空 -> 精确返回单个 ErrorCodeEntity；不存在码返回空 DataMap
        DataMap exact = service.memory(TaskTargetProcessorExCode_15.HAS_SKIP_ERROR_TABLE, MemoryFetcher.MEMORY_LEVEL_SUMMARY);
        assertEquals(1, exact.size());
        Object entityObj = exact.get(TaskTargetProcessorExCode_15.HAS_SKIP_ERROR_TABLE);
        assertTrue(entityObj instanceof ErrorCodeEntity);
        assertEquals(TaskTargetProcessorExCode_15.HAS_SKIP_ERROR_TABLE, ((ErrorCodeEntity) entityObj).getCode());
        assertTrue(service.memory("NO_SUCH_ERR_CODE_999999", MemoryFetcher.MEMORY_LEVEL_SUMMARY).isEmpty());

        // 2. 空正则 + MEMORY_LEVEL_SUMMARY -> 按 TapExClass.code() 升序排列全部模块并附精确四项统计
        Map<Class<?>, List<ErrorCodeEntity>> classMap = ErrorCodeConfig.getInstance().getErrorClassMap();
        assertFalse(classMap.isEmpty(), "ErrorCodeConfig.errorClassMap 不得为空");
        DataMap summary = service.memory("", MemoryFetcher.MEMORY_LEVEL_SUMMARY);
        DataMap stats = (DataMap) summary.get("stats");
        assertNotNull(stats, "SUMMARY 必须包含 stats 汇总块");

        List<Class<?>> expectedOrdered = classMap.keySet().stream()
                .sorted((c1, c2) -> Integer.compare(
                        c1.getAnnotation(TapExClass.class).code(),
                        c2.getAnnotation(TapExClass.class).code()))
                .toList();
        List<String> actualKeys = new ArrayList<>();
        for (String k : summary.keySet()) {
            if (!"stats".equals(k)) {
                actualKeys.add(k);
            }
        }
        assertEquals(expectedOrdered.stream().map(Class::getSimpleName).toList(), actualKeys,
                "SUMMARY 模块键必须严格按 TapExClass.code() 升序排列");

        long expectedTotal = classMap.values().stream().mapToLong(List::size).sum();
        long expectedDesc = classMap.values().stream().flatMap(List::stream)
                .filter(e -> e.getDescribe() != null && !e.getDescribe().isBlank()).count();
        long expectedSol = classMap.values().stream().flatMap(List::stream)
                .filter(e -> e.getSolution() != null && !e.getSolution().isBlank()).count();
        long expectedBoth = classMap.values().stream().flatMap(List::stream)
                .filter(e -> e.getDescribe() != null && !e.getDescribe().isBlank()
                        && e.getSolution() != null && !e.getSolution().isBlank()).count();
        assertEquals(expectedTotal, ((Number) stats.get("total")).longValue());
        assertEquals(expectedDesc, ((Number) stats.get("describeTotal")).longValue());
        assertEquals(expectedSol, ((Number) stats.get("solutionTotal")).longValue());
        assertEquals(expectedBoth, ((Number) stats.get("descAndSolutionTotal")).longValue());

        // 3. MEMORY_LEVEL_IN_DETAIL -> 返回每个模块类的完整 ErrorCodeEntity 列表
        DataMap detail = service.memory(null, MemoryFetcher.MEMORY_LEVEL_IN_DETAIL);
        assertEquals(classMap.size(), detail.size());
        Object list15 = detail.get(TaskTargetProcessorExCode_15.class.getSimpleName());
        assertTrue(list15 instanceof List<?> l && l.stream().anyMatch(
                item -> item instanceof ErrorCodeEntity e && TaskTargetProcessorExCode_15.HAS_SKIP_ERROR_TABLE.equals(e.getCode())),
                "IN_DETAIL 必须输出 TaskTargetProcessorExCode_15 的完整 ErrorCodeEntity 明细");
    }

    @Test
    @DisplayName("ENG-08.2-09 嵌套 TapCodeException 保留原码与未注册错误码在 RetryUtils 触发 NPE 缺陷边界回归")
    void eng08_2_09_nestedTapCodeExceptionPreservedAndUnregisteredCodeNpeBoundary() {
        // 1. 嵌套 TapCodeException 经 RetryUtils.autoRetry -> wrapAndThrowError 原样透出内层 TapCodeException
        TapCodeException innerCodeEx = new TapCodeException(PDKExCode_10.WRITE_VIOLATE_UNIQUE_CONSTRAINT, "dup key on mongo");
        RuntimeException wrapped = new RuntimeException("outer wrapper", innerCodeEx);
        PDKMethodInvoker zeroRetryInvoker = PDKMethodInvoker.create()
                .retryTimes(0)
                .retryPeriodSeconds(1)
                .runnable(() -> {
                    throw wrapped;
                });

        TapCodeException thrown = assertThrows(TapCodeException.class,
                () -> RetryUtils.autoRetry(PDKMethod.TARGET_WRITE_RECORD, zeroRetryInvoker));
        assertSame(innerCodeEx, thrown,
                "外层 RuntimeException 包裹 TapCodeException 时 wrapAndThrowError 必须原样透出内层实例，不得转为 TapPdkRunnerUnknownException");
        assertFalse(thrown instanceof TapPdkRunnerUnknownException);
        assertEquals(PDKExCode_10.WRITE_VIOLATE_UNIQUE_CONSTRAINT, thrown.getCode());

        // 对照组：普通无 TapCodeException 的异常经 wrapAndThrowError 包装为 TapPdkRunnerUnknownException
        IllegalStateException plain = new IllegalStateException("plain runtime error");
        PDKMethodInvoker plainInvoker = PDKMethodInvoker.create()
                .retryTimes(0)
                .retryPeriodSeconds(1)
                .runnable(() -> {
                    throw plain;
                });
        TapCodeException wrappedUnknown = assertThrows(TapCodeException.class,
                () -> RetryUtils.autoRetry(PDKMethod.TARGET_WRITE_RECORD, plainInvoker));
        assertTrue(wrappedUnknown instanceof TapPdkRunnerUnknownException,
                "不含 TapCodeException 的普通异常应包装为 TapPdkRunnerUnknownException");

        // 2. 端到端真 MongoDB 源 + Fake-PDK 目标链路验证：目标抛出嵌套 TapCodeException 时，Task.errorEvents 保留内层原始错误码
        EngineFeatureHarness.MongoToFakePdkPair pair = harness.mongoToFakePdkWithGate("nested_code");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "row1"));
        pair.target().setWriteErrorPersistent(
                new RuntimeException("driver wrapper",
                        new TapCodeException(PDKExCode_10.WRITE_VIOLATE_UNIQUE_CONSTRAINT, "unique constraint breached")));
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng082-09-nested",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        task.setRetryIntervalSecond(1L);
        task.setMaxRetryTimeMinute(0L);
        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(coll, mongoFields()))));
        String taskId = harness.runtime().submitTask(task);
        harness.trackTask(taskId);
        try {
            harness.awaitTaskError(taskId, 45);
            List<Map<String, Object>> errors = harness.awaitErrorEvents(taskId, Duration.ofSeconds(10));
            assertTrue(errors.stream().anyMatch(
                            e -> PDKExCode_10.WRITE_VIOLATE_UNIQUE_CONSTRAINT.equals(String.valueOf(e.get("code")))),
                    "端到端嵌套 TapCodeException 必须在 Task.errorEvents 保留内层错误码 "
                            + PDKExCode_10.WRITE_VIOLATE_UNIQUE_CONSTRAINT + "，实际=" + errors);
        } finally {
            harness.stopIfRunning(taskId);
        }

        // 3. 未注册错误码（ErrorCodeConfig#getErrorCode 返回 null）在 tapdata-common-lib (plugin-kit/tapdata-pdk-runner) RetryUtils#callErrorHandleFunctionIfNeed(L293-294,L312-313) 触发 NPE 缺陷边界（Strict XFAIL 锁位）
        TapCodeException unregistered = new TapCodeException("UNREGISTERED_CUSTOM_CODE_999888", "unregistered code");
        assertTrue(ErrorCodeConfig.getInstance().getErrorCode("UNREGISTERED_CUSTOM_CODE_999888") == null);
        ItAssertions.expectKnownDefectException(
                "tapdata/tapdata-baseit#149/ENG-DEF-TBD-5D-1",
                "tapdata-common-lib (plugin-kit/tapdata-pdk-runner) RetryUtils#callErrorHandleFunctionIfNeed(L293-294,L312-313) 未判空 ErrorCodeConfig#getErrorCode 返回值，顶层携带未注册码时抛出 NullPointerException",
                NullPointerException.class,
                "isRecoverable",
                () -> RetryUtils.callErrorHandleFunctionIfNeed(unregistered));
    }

    private static List<Field> mongoFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8,\"minValue\":-2147483648,\"maxValue\":2147483647}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 2);
        return Arrays.asList(id, name);
    }
}
