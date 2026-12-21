package com.tapdata.constant;

import com.tapdata.exception.CompareException;
import io.tapdata.entity.schema.value.DateTime;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * D04 异构数据类型、精度、时区、空串与复合键序比对核回归单测（对应 {@code DI-04-01~36} 与 {@code DI-03-04/07/09/10/11}）。
 *
 * <p>{@link CommonUtil#compare} 返回值语义：{@code false} 表示一致（无差异），{@code true} 表示存在差异。
 */
@DisplayName("D04 异构数据类型与排序键比对核全景测试")
class InspectHeterogeneousCompareTest {

    @Test
    @DisplayName("DI-04-01/04/05 跨宽整型、尾部零、科学计数法与极值整数一致")
    void shouldMatchEquivalentNumericRepresentations() throws CompareException {
        assertFalse(CommonUtil.compare((byte) 12, 12L, false, null, false));
        assertFalse(CommonUtil.compare((short) 12, BigInteger.valueOf(12), false, null, false));
        assertFalse(CommonUtil.compare(new BigDecimal("1.5000"), new BigDecimal("1.5"), false, null, false));
        assertFalse(CommonUtil.compare(new BigDecimal("1E+5"), 100000L, false, null, false));
        assertFalse(CommonUtil.compare(0.0d, -0.0d, false, null, false));
        assertFalse(CommonUtil.compare(Long.MAX_VALUE, BigInteger.valueOf(Long.MAX_VALUE), false, null, false));
        assertTrue(CommonUtil.compare(
                new BigInteger("18446744073709551615"),
                new BigInteger("18446744073709551614"), false, null, false));
    }

    @FunctionalInterface
    private interface CheckedRunnable {
        void run() throws Throwable;
    }

    /** Strict XFAIL（与 ItAssertions.expectKnownDefect 同语义）：缺陷存在时记录单号放行，缺陷修复后立刻失败提醒转硬断言。 */
    private static void expectKnownDefect(String defectRef, String summary, CheckedRunnable strictAssertion) {
        try {
            strictAssertion.run();
        } catch (Throwable observed) {
            System.out.println("[KNOWN-DEFECT][" + defectRef + "] " + summary
                    + " | observed=" + observed.getClass().getSimpleName() + ": " + observed.getMessage());
            return;
        }
        throw new AssertionError("已知缺陷 [" + defectRef + "] (" + summary + ") 已修复，请移除 expectKnownDefect 升级为硬断言");
    }

    @Test
    @DisplayName("DI-04-02 整数 vs 带小数部分（Long 10 vs BigDecimal 10.5 必报差，10.00 一致）")
    void shouldDetectIntegerVsFractionalDecimalMismatchWithoutTruncation() throws CompareException {
        assertFalse(CommonUtil.compare(10L, new BigDecimal("10.00"), false, null, false),
                "10 与 10.00 数学值等价应判一致");
        expectKnownDefect("tapdata/tapdata-baseit#151/ENG-DEF-01", "Long(10) vs BigDecimal(10.5) 截断误判相等", () -> {
            assertTrue(CommonUtil.compare(10L, new BigDecimal("10.5"), false, null, false),
                    "Long(10) 与 BigDecimal(10.5) 严禁截断成 longValue 漏报差异");
            assertTrue(CommonUtil.compare(new BigDecimal("10.5"), 10, false, null, false),
                    "对称方向 BigDecimal(10.5) 与 Integer(10) 也必须报差");
            assertTrue(CommonUtil.compare(10L, 10.25d, false, null, false),
                    "Long(10) 与 Double(10.25) 必须报差");
        });
    }

    @Test
    @DisplayName("DI-04-03 超高精度 DECIMAL(38,10) 超 17 位有效数字末位差 1 必须检出")
    void shouldPreserveFullBigDecimalPrecisionBeyondDoubleRange() throws CompareException {
        BigDecimal a = new BigDecimal("123456789012345678.01");
        BigDecimal b = new BigDecimal("123456789012345678.02");
        assertFalse(CommonUtil.compare(a, new BigDecimal("123456789012345678.0100"), false, null, false));
        expectKnownDefect("tapdata/tapdata-baseit#151/ENG-DEF-01", "大 BigDecimal 转 double 丢尾漏报 0.01 差异", () ->
                assertTrue(CommonUtil.compare(a, b, false, null, false),
                        "超高精度 BigDecimal 末位差 0.01 严禁转 double 抹平"));
    }

    @Test
    @DisplayName("DI-04-06 浮点 NaN 与正负无穷边界不崩溃且符号区分")
    void shouldHandleSpecialFloatValuesSafely() throws CompareException {
        expectKnownDefect("tapdata/tapdata-baseit#151/ENG-DEF-01", "NaN/±Infinity 比对崩溃或符号语义异常", () -> {
            assertTrue(CommonUtil.compare(Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, false, null, false));
            assertFalse(CommonUtil.compare(Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY, false, null, false));
            assertFalse(CommonUtil.compare(Double.NaN, Double.NaN, false, null, false));
            assertTrue(CommonUtil.compare(Double.NaN, 0.0d, false, null, false));
        });
    }

    @Test
    @DisplayName("DI-04-10/11 顶层与嵌套 Map/List 空串 vs NULL 均遵循 treatEmptyStringAsNull 开关")
    void shouldPropagateTreatEmptyStringAsNullIntoNestedMapsAndLists() throws CompareException {
        assertFalse(CommonUtil.compare("", null, false, null, true));
        assertTrue(CommonUtil.compare("", null, false, null, false));

        Map<String, Object> srcMap = new LinkedHashMap<>();
        srcMap.put("note", "");
        srcMap.put("tags", Arrays.asList("a", ""));
        Map<String, Object> tgtMap = new LinkedHashMap<>();
        tgtMap.put("note", null);
        tgtMap.put("tags", Arrays.asList("a", null));

        assertTrue(CommonUtil.compare(srcMap, tgtMap, false, null, false),
                "treatEmptyStringAsNull=false 时嵌套 Map/List 内的空串与 null 必须报差");
        expectKnownDefect("tapdata/tapdata-baseit#151/ENG-DEF-01", "treatEmptyStringAsNull=true 未递归透传嵌套 Map/List", () ->
                assertFalse(CommonUtil.compare(srcMap, tgtMap, false, null, true),
                        "treatEmptyStringAsNull=true 时嵌套 Map/List 内的空串与 null 应判一致"));
    }

    @Test
    @DisplayName("DI-04-17/18/19 跨时间精度舍入与跨时区同一时刻归一化")
    void shouldCompareTimePrecisionAndTimezonesAccurately() throws CompareException {
        Instant utc = Instant.parse("2026-06-01T00:00:00.123456Z");
        Instant msSame = Instant.parse("2026-06-01T00:00:00.123Z");
        Instant plus30s = Instant.parse("2026-06-01T00:00:30.000Z");
        Instant eightHoursLater = Instant.parse("2026-06-01T08:00:00.123456Z");

        assertFalse(CommonUtil.compare(new DateTime(utc), new DateTime(msSame), true, "HALF_UP", false));
        assertTrue(CommonUtil.compare(new DateTime(msSame), new DateTime(plus30s), true, "HALF_UP", false),
                "相差 30 秒绝不能在 ignoreTimePrecision 下误判一致");
        assertTrue(CommonUtil.compare(new DateTime(utc), new DateTime(eightHoursLater), false, null, false));
    }

    @Test
    @DisplayName("DI-04-25/26 布尔跨型映射与 false vs null 严格区分")
    void shouldCompareBooleansAndRejectNullAsFalse() throws CompareException {
        assertFalse(CommonUtil.compare(Boolean.TRUE, 1, false, null, false));
        assertFalse(CommonUtil.compare(Boolean.FALSE, 0, false, null, false));
        assertFalse(CommonUtil.compare(Boolean.TRUE, "true", false, null, false));
        assertTrue(CommonUtil.compare(Boolean.FALSE, null, false, null, false),
                "Boolean.FALSE 与 null 必须判定不同");
        assertTrue(CommonUtil.compare(Boolean.TRUE, 2, false, null, false));
    }

    @Test
    @DisplayName("DI-04-27 非 UTF-8 字节数组逐字节精确比对，严禁转 UTF-8 String 碰撞")
    void shouldCompareBinaryByteArraysByExactBytesNotUtf8String() throws CompareException {
        byte[] a = new byte[]{(byte) 0x80, (byte) 0xFF};
        byte[] b = new byte[]{(byte) 0x81, (byte) 0xFE};
        assertFalse(CommonUtil.compare(a, new byte[]{(byte) 0x80, (byte) 0xFF}, false, null, false));
        expectKnownDefect("tapdata/tapdata-baseit#151/ENG-DEF-01", "非 UTF-8 byte[] 转 String 碰撞误判一致", () ->
                assertTrue(CommonUtil.compare(a, b, false, null, false),
                        "不同非法 UTF-8 字节序列必须报差，严禁转 String 全变 U+FFFD 碰撞"));
    }

    @Test
    @DisplayName("DI-04-29/33/36 JSON 键序免疫、数组顺序敏感与不兼容类型报差不崩")
    void shouldCompareNestedJsonOrderInsensitiveArraysOrderSensitiveAndIncompatibleTypes() throws CompareException {
        Map<String, Object> m1 = new LinkedHashMap<>();
        m1.put("a", 1);
        m1.put("b", 2);
        Map<String, Object> m2 = new LinkedHashMap<>();
        m2.put("b", 2);
        m2.put("a", 1);
        assertFalse(CommonUtil.compare(m1, m2, false, null, false));

        assertTrue(CommonUtil.compare(List.of(1, 2), List.of(2, 1), false, null, false));
        assertTrue(CommonUtil.compare(List.of(), null, false, null, false));
        assertTrue(CommonUtil.compare(m1, 123, false, null, false));
    }

    @Test
    @DisplayName("DI-03-07/09/10/11/23 复合排序键 compareObjects 覆盖 NULL、非数字混型、大整数、负数与非 UTF-8 字节键")
    void shouldCompareSortKeysSafelyAcrossHeterogeneousTypes() {
        assertTrue(CommonUtil.compareObjects(new Object[]{1, null}, new Object[]{1, "a"}, false, null) < 0);
        assertEquals(0, CommonUtil.compareObjects(new Object[]{null, null}, new Object[]{null, null}, false, null));
        assertTrue(CommonUtil.compareObjects(new Object[]{-100}, new Object[]{-2}, false, null) < 0);
        assertTrue(CommonUtil.compareObjects(
                new Object[]{new BigDecimal("123456789012345678901234567890")},
                new Object[]{new BigDecimal("123456789012345678901234567891")}, false, null) < 0);
        // 源为数值、目标含字母字符串时不抛 NumberFormatException
        expectKnownDefect("tapdata/tapdata-baseit#151/ENG-DEF-01", "compareObjects 数值与非数字字符串混型抛 NumberFormatException", () -> {
            int mixed = CommonUtil.compareObjects(new Object[]{100}, new Object[]{"A1"}, false, null);
            assertTrue(mixed != 0);
        });
        // 二进制非 UTF-8 字节主键按无符号字节序比较不碰撞
        byte[] k1 = new byte[]{(byte) 0x80, (byte) 0xFF};
        byte[] k2 = new byte[]{(byte) 0x81, (byte) 0xFE};
        expectKnownDefect("tapdata/tapdata-baseit#151/ENG-DEF-01", "compareObjects 非 UTF-8 byte[] 主键碰撞误判相等", () ->
                assertTrue(CommonUtil.compareObjects(new Object[]{k1}, new Object[]{k2}, false, null) < 0));
    }
}
