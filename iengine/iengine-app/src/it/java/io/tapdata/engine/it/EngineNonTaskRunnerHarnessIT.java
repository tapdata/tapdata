package io.tapdata.engine.it;

import com.tapdata.validator.ConnectionValidateResult;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.index.TwoDbRedlineViolationException;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 零外库验收 {@link EngineNonTaskRunnerHarness}：连接测试 3 态、PDK 模型发现、抓包服务获取与两库红线断言。
 */
@EngineFakePdk
class EngineNonTaskRunnerHarnessIT {

    @Test
    @DisplayName("非任务 Runner 零外库闭环：ConnectionValidator 3 态 + discoverSchema 过滤 + TwoDbRedline 两库红线")
    void shouldVerifyNonTaskRunnersOnFakePdk() throws Throwable {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineNonTaskRunnerHarness runners = EngineNonTaskRunnerHarness.on(h);
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("nontask");
            pair.source()
                    .withDefaultTable("t_alpha")
                    .withDefaultTable("t_beta")
                    .withConnectionTestItems(List.of(
                            new TestItem("Check Connectivity", TestItem.RESULT_SUCCESSFULLY, "OK"),
                            new TestItem("Check Optional Feature", TestItem.RESULT_SUCCESSFULLY_WITH_WARN, "Warn")));

            // 1. ConnectionValidator 真实 PDK 测试连接（PASS + WARN）
            ConnectionValidateResult passResult = runners.testConnection(pair.sourceSpec());
            assertNotNull(passResult);
            assertEquals("ready", passResult.getStatus(), "仅含 PASS+WARN 应判为 ready");

            // 2. 注入 FAIL 检查项 → 验证失败态
            pair.source().withConnectionTestItems(List.of(
                    new TestItem("Check Auth", TestItem.RESULT_FAILED, "bad password")));
            ConnectionValidateResult failResult = runners.testConnection(pair.sourceSpec());
            assertNotNull(failResult);
            assertEquals("invalid", failResult.getStatus(), "含 FAIL 项应判为 invalid");

            // 3. discoverSchema 全量与过滤
            List<TapTable> allTables = runners.discoverSchema(pair.sourceSpec(), null, 10);
            Set<String> allNames = allTables.stream().map(TapTable::getId).collect(Collectors.toSet());
            assertTrue(allNames.contains("t_alpha") && allNames.contains("t_beta"));

            List<TapTable> onlyAlpha = runners.discoverSchema(pair.sourceSpec(), List.of("t_alpha"), 10);
            assertEquals(1, onlyAlpha.size());
            assertEquals("t_alpha", onlyAlpha.get(0).getId());

            // 4. TwoDbRedline 两库红线正反对照
            assertThrows(TwoDbRedlineViolationException.class, () ->
                    runners.assertTwoDbRedline(
                            "mongodb://user:pass@127.0.0.1:27017/tapdata_platform?authSource=admin",
                            "mongodb://127.0.0.1:27017/tapdata_platform"));
            assertDoesNotThrow(() ->
                    runners.assertTwoDbRedline(
                            "mongodb://127.0.0.1:27017/user_serving_db",
                            "mongodb://127.0.0.1:27017/tapdata_platform"));
        }
    }
}
