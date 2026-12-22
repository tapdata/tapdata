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

import java.io.InputStream;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.times;

public class OEMReplaceUtilTest {
    @BeforeEach
    void setUp() {
        OEMReplaceUtil.clearCache();
    }

    @AfterEach
    void tearDown() {
        OEMReplaceUtil.clearCache();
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

    @Nested
    class getOEMConfigMapCacheTest {
        @Test
        @DisplayName("caches existing OEM config as unmodifiable read-only map")
        void cachesExistingConfigAsReadOnlyMap() {
            try (MockedStatic<OEMReplaceUtil> mocked = Mockito.mockStatic(OEMReplaceUtil.class, Mockito.CALLS_REAL_METHODS)) {
                mocked.when(() -> OEMReplaceUtil.getOEMConfigPath("sample.json"))
                        .thenReturn("oem/unit-test/sample.json");

                Map<String, Object> first = OEMReplaceUtil.getOEMConfigMap("sample.json");
                Map<String, Object> second = OEMReplaceUtil.getOEMConfigMap("sample.json");

                assertNotNull(first);
                assertSame(first, second);
                assertEquals("CustomBrand", first.get("Tapdata"));
                assertEquals("Manager", first.get("TM"));
                assertThrows(UnsupportedOperationException.class, () -> first.put("k", "v"));
            }
        }

        @Test
        @DisplayName("caches missing OEM config sentinel and logs warning only once")
        void cachesMissingConfigAndWarnsOnce() {
            try (MockedStatic<OEMReplaceUtil> mocked = Mockito.mockStatic(OEMReplaceUtil.class, Mockito.CALLS_REAL_METHODS);
                 MockedStatic<TapLogger> loggerMock = Mockito.mockStatic(TapLogger.class)) {
                mocked.when(OEMReplaceUtil::oemType).thenReturn("unit-test");
                mocked.when(() -> OEMReplaceUtil.getOEMConfigPath("missing.json"))
                        .thenReturn("oem/unit-test/missing.json");

                assertNull(OEMReplaceUtil.getOEMConfigMap("missing.json"));
                assertNull(OEMReplaceUtil.getOEMConfigMap("missing.json"));
                assertNull(OEMReplaceUtil.getOEMConfigMap("missing.json"));

                loggerMock.verify(() -> TapLogger.warn(anyString(), anyString(), any(), any()), times(1));
            }
        }

        @Test
        @DisplayName("returns null without caching when configPath is null")
        void returnsNullWhenConfigPathNull() {
            try (MockedStatic<OEMReplaceUtil> mocked = Mockito.mockStatic(OEMReplaceUtil.class, Mockito.CALLS_REAL_METHODS)) {
                mocked.when(() -> OEMReplaceUtil.getOEMConfigPath("none.json")).thenReturn(null);
                assertNull(OEMReplaceUtil.getOEMConfigMap("none.json"));
            }
        }
    }
}
