package com.tapdata.tm.utils;

import io.tapdata.entity.logger.TapLogger;
import lombok.SneakyThrows;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.times;

public class OEMReplaceUtilTest {
    @BeforeEach
    void clearBefore() {
        OEMReplaceUtil.clearCacheForTest();
    }

    @AfterEach
    void clearAfter() {
        OEMReplaceUtil.clearCacheForTest();
    }

    @Nested
    class getOEMConfigInputStreamTest {
        @Test
        @SneakyThrows
        @DisplayName("test getOEMConfigInputStream method when configPath is null")
        void test1(){
            String fileName = "test";
            try (MockedStatic<OEMReplaceUtil> mb = Mockito
                    .mockStatic(OEMReplaceUtil.class)) {
                mb.when(()->OEMReplaceUtil.getOEMConfigPath(fileName)).thenReturn(null);
                InputStream actual = OEMReplaceUtil.getOEMConfigInputStream(fileName);
                assertNull(actual);
            }
        }

        @Test
        @SneakyThrows
        @DisplayName("缺失 OEM 配置文件只告警一次并缓存负结果，避免高频重复扫描 classpath 与日志风暴")
        void shouldWarnOnceAndCacheMissingConfigPath() {
            try (MockedStatic<OEMReplaceUtil> utilMock = Mockito.mockStatic(OEMReplaceUtil.class, CALLS_REAL_METHODS);
                 MockedStatic<TapLogger> loggerMock = Mockito.mockStatic(TapLogger.class)) {
                utilMock.when(OEMReplaceUtil::oemType).thenReturn("missing-oem-test");

                assertNull(OEMReplaceUtil.getOEMConfigInputStream("email/replace.json"));
                assertNull(OEMReplaceUtil.getOEMConfigInputStream("email/replace.json"));
                assertNull(OEMReplaceUtil.getOEMConfigMap("email/replace.json"));
                assertNull(OEMReplaceUtil.getOEMConfigMap("email/replace.json"));

                loggerMock.verify(() -> TapLogger.warn(
                        eq("APPLICATION-REPLACE"),
                        anyString(),
                        eq("missing-oem-test"),
                        eq("oem/missing-oem-test/email/replace.json")), times(1));
            }
        }
    }

    @Nested
    class getOEMConfigMapTest {
        @Test
        @DisplayName("只读 OEM 配置仅解析一次并缓存不可变 Map，且文本替换结果一致")
        void shouldCacheParsedConfigMapAndReturnUnmodifiableMap() {
            AtomicInteger openCount = new AtomicInteger(0);
            try (MockedStatic<OEMReplaceUtil> utilMock = Mockito.mockStatic(OEMReplaceUtil.class, CALLS_REAL_METHODS)) {
                utilMock.when(() -> OEMReplaceUtil.getOEMConfigPath("email/replace.json"))
                        .thenReturn("oem/custom-test/email/replace.json");
                utilMock.when(() -> OEMReplaceUtil.getOEMConfigFileAsInputStream("email/replace.json"))
                        .thenAnswer(invocation -> {
                            openCount.incrementAndGet();
                            return new ByteArrayInputStream("{\"Tapdata\":\"CustomBrand\"}".getBytes(StandardCharsets.UTF_8));
                        });

                Map<String, Object> first = OEMReplaceUtil.getOEMConfigMap("email/replace.json");
                Map<String, Object> second = OEMReplaceUtil.getOEMConfigMap("email/replace.json");

                assertNotNull(first);
                assertSame(first, second);
                assertEquals(1, openCount.get());
                assertEquals("CustomBrand", first.get("Tapdata"));
                assertThrows(UnsupportedOperationException.class, () -> first.put("k", "v"));
                assertEquals("Welcome to CustomBrand", OEMReplaceUtil.replace("Welcome to Tapdata", "email/replace.json"));
            }
        }

        @Test
        @DisplayName("首次读取遇到瞬时 IOException 时不写入永久负缓存，后续重试可恢复成功")
        void shouldNotPoisonNegativeCacheOnTransientIoException() {
            AtomicInteger attempts = new AtomicInteger(0);
            try (MockedStatic<OEMReplaceUtil> utilMock = Mockito.mockStatic(OEMReplaceUtil.class, CALLS_REAL_METHODS);
                 MockedStatic<TapLogger> loggerMock = Mockito.mockStatic(TapLogger.class)) {
                utilMock.when(() -> OEMReplaceUtil.getOEMConfigPath("email/replace.json"))
                        .thenReturn("oem/transient-test/email/replace.json");
                utilMock.when(() -> OEMReplaceUtil.getOEMConfigFileAsInputStream("email/replace.json"))
                        .thenAnswer(invocation -> {
                            if (attempts.incrementAndGet() == 1) {
                                throw new IOException("transient read failure");
                            }
                            return new ByteArrayInputStream("{\"Tapdata\":\"RecoveredBrand\"}".getBytes(StandardCharsets.UTF_8));
                        });

                assertNull(OEMReplaceUtil.getOEMConfigMap("email/replace.json"));
                Map<String, Object> recovered = OEMReplaceUtil.getOEMConfigMap("email/replace.json");
                Map<String, Object> cached = OEMReplaceUtil.getOEMConfigMap("email/replace.json");

                assertNotNull(recovered);
                assertSame(recovered, cached);
                assertEquals("RecoveredBrand", recovered.get("Tapdata"));
                assertEquals(2, attempts.get());
            }
        }
    }

    @Nested
    class getOEMConfigPathTest{
        @Test
        @DisplayName("test getOEMConfigPath method when oemType is null")
        void test1(){
            String fileName = "test";
            String actual = OEMReplaceUtil.getOEMConfigPath(fileName);
            assertNull(actual);
        }
    }
}
