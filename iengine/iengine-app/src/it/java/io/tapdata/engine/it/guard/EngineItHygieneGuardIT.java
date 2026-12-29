package io.tapdata.engine.it.guard;

import io.tapdata.testsupport.ItHygieneGuards;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Set;

/**
 * 开源 Engine（{@code iengine/iengine-app}）集成测试规范守护（零外部库，毫秒级执行）：
 * <ol>
 *   <li>禁止新增引擎 IT 绕过 {@code DbForgeTestGate} / {@code RealConnectorGate} 直读自定义环境开关；</li>
 *   <li>禁止新增引擎 IT 裸写固定 {@code Thread.sleep}（统一使用 {@code ItAwait}）；</li>
 *   <li>强制校验 {@code iengine/iengine-app/src/it/java} 下全部具体 {@code *IT.java} 与
 *       {@code .github/it-classification.json} 100% 对齐。</li>
 * </ol>
 */
@Tag("engine-l1-lite")
class EngineItHygieneGuardIT {

    private static final String MODULE_KEY = "iengine/iengine-app";

    /** 既有存量 allowlist（只减不增）；新增文件严禁加入。 */
    private static final Set<String> LEGACY_ENV_ALLOWLIST = Set.of(
            "io/tapdata/engine/it/EngineIT.java"
    );
    private static final Set<String> LEGACY_SLEEP_ALLOWLIST = Set.of(
            "io/tapdata/engine/it/EngineIT.java",
            "io/tapdata/engine/it/PureCdcRetryMilestoneIT.java"
    );

    @Test
    @DisplayName("禁止新增 Engine IT 绕过公共门禁直读 DBForge/Connector 环境变量")
    void shouldUseUnifiedTestGates() throws IOException {
        Path itRoot = ItHygieneGuards.locateItSourceRoot(MODULE_KEY);
        ItHygieneGuards.assertNoDirectEnvSwitches(itRoot, LEGACY_ENV_ALLOWLIST);
    }

    @Test
    @DisplayName("禁止新增 Engine IT 裸写固定 Thread.sleep（应使用 ItAwait）")
    void shouldNotIntroduceFixedThreadSleep() throws IOException {
        Path itRoot = ItHygieneGuards.locateItSourceRoot(MODULE_KEY);
        ItHygieneGuards.assertNoFixedThreadSleep(itRoot, LEGACY_SLEEP_ALLOWLIST, Set.of());
    }

    @Test
    @DisplayName("强制校验 iengine-app 全部具体 *IT.java 已完整登记到 .github/it-classification.json")
    void shouldKeepClassificationRegistryAlignedWithSourceTree() throws IOException {
        Path itRoot = ItHygieneGuards.locateItSourceRoot(MODULE_KEY);
        Path classification = ItHygieneGuards.locateClassificationFile(itRoot);
        ItHygieneGuards.assertClassificationAligned(itRoot, classification, MODULE_KEY);
    }
}
