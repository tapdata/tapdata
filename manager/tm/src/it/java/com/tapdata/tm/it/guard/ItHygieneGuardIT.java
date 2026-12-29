package com.tapdata.tm.it.guard;

import io.tapdata.testsupport.ItHygieneGuards;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Set;

/**
 * 开源 TM 集成测试规范守护（统一复用 {@link ItHygieneGuards}）：
 * <ol>
 *   <li>禁止绕过 {@code MongoTestGate} 直接读取自定义 MongoDB 开关；</li>
 *   <li>禁止新增 TM IT 裸写固定 {@code Thread.sleep}（统一使用 {@code ItAwait}）；</li>
 *   <li>强制校验 {@code manager/tm/src/it/java} 下全部具体 {@code *IT.java} 与 {@code .github/it-classification.json} 100% 对齐。</li>
 * </ol>
 */
@Tag("tm-l1-lite")
class ItHygieneGuardIT {

    private static final String MODULE_KEY = "manager/tm";

    /** 既有轮询索引构建的存量 allowlist（只减不增）；新增文件严禁加入此表。 */
    private static final Set<String> LEGACY_SLEEP_ALLOWLIST = Set.of(
            "com/tapdata/tm/init/PatchesRunnerIT.java",
            "com/tapdata/tm/init/patches/daas/DashboardMetricsIndexesIT.java"
    );

    @Test
    @DisplayName("禁止 TM IT 绕过 MongoTestGate 自造或直读环境开关")
    void shouldUseUnifiedMongoTestGateInsteadOfDirectEnvOrProperty() throws IOException {
        Path itRoot = ItHygieneGuards.locateItSourceRoot(MODULE_KEY);
        ItHygieneGuards.assertNoDirectEnvSwitches(itRoot, Set.of());
    }

    @Test
    @DisplayName("禁止新增 TM IT 裸写固定 Thread.sleep（应使用 ItAwait 条件轮询）")
    void shouldNotIntroduceFixedThreadSleepInNewItFiles() throws IOException {
        Path itRoot = ItHygieneGuards.locateItSourceRoot(MODULE_KEY);
        ItHygieneGuards.assertNoFixedThreadSleep(itRoot, LEGACY_SLEEP_ALLOWLIST, Set.of("com/tapdata/tm/it/harness/"));
    }

    @Test
    @DisplayName("强制校验 manager/tm 全部具体 *IT.java 已完整登记到 .github/it-classification.json")
    void shouldKeepClassificationRegistryAlignedWithSourceTree() throws IOException {
        Path itRoot = ItHygieneGuards.locateItSourceRoot(MODULE_KEY);
        Path classification = ItHygieneGuards.locateClassificationFile(itRoot);
        ItHygieneGuards.assertClassificationAligned(itRoot, classification, MODULE_KEY);
    }
}
