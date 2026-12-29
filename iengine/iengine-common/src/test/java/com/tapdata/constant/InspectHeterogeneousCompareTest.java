package com.tapdata.constant;

import com.tapdata.entity.MysqlJson;
import com.tapdata.exception.CompareException;
import io.tapdata.entity.schema.value.DateTime;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Date;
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

    @Test
    @DisplayName("DI-04-02 整数 vs 带小数部分（Long 10 vs BigDecimal 10.5 必报差，10.00 一致）")
    void shouldDetectIntegerVsFractionalDecimalMismatchWithoutTruncation() throws CompareException {
        assertFalse(CommonUtil.compare(10L, new BigDecimal("10.00"), false, null, false),
                "10 与 10.00 数学值等价应判一致");
        assertTrue(CommonUtil.compare(10L, new BigDecimal("10.5"), false, null, false),
                "Long(10) 与 BigDecimal(10.5) 严禁截断成 longValue 漏报差异");
        assertTrue(CommonUtil.compare(new BigDecimal("10.5"), 10, false, null, false),
                "对称方向 BigDecimal(10.5) 与 Integer(10) 也必须报差");
        assertTrue(CommonUtil.compare(10L, 10.25d, false, null, false),
                "Long(10) 与 Double(10.25) 必须报差");
    }

    @Test
    @DisplayName("DI-04-03 超高精度 DECIMAL(38,10) 与 Decimal128 末位差 1 必须检出")
    void shouldPreserveFullBigDecimalPrecisionBeyondDoubleRange() throws CompareException {
        BigDecimal a = new BigDecimal("123456789012345678.01");
        BigDecimal b = new BigDecimal("123456789012345678.02");
        assertFalse(CommonUtil.compare(a, new BigDecimal("123456789012345678.0100"), false, null, false));
        assertTrue(CommonUtil.compare(a, b, false, null, false),
                "超高精度 BigDecimal 末位差 0.01 严禁转 double 抹平");
        Decimal128 d1 = new Decimal128(new BigDecimal("12345678901234567890.12345678"));
        Decimal128 d2 = new Decimal128(new BigDecimal("12345678901234567890.12345679"));
        assertTrue(CommonUtil.compare(new BigDecimal("12345678901234567890.12345678"), d2, false, null, false));
        assertFalse(CommonUtil.compare(new BigDecimal("12345678901234567890.12345678"), d1, false, null, false));

        Decimal128 negZeroScaled = Decimal128.parse("-0.0000");
        assertFalse(CommonUtil.compare(Decimal128.NEGATIVE_ZERO, Decimal128.NEGATIVE_ZERO, false, null, false));
        assertFalse(CommonUtil.compare(Decimal128.NEGATIVE_ZERO, 0, false, null, false));
        assertFalse(CommonUtil.compare(Decimal128.NEGATIVE_ZERO, "0", false, null, false));
        assertFalse(CommonUtil.compare(negZeroScaled, negZeroScaled, false, null, false));
        assertFalse(CommonUtil.compare(negZeroScaled, 0, false, null, false));
        assertFalse(CommonUtil.compare(negZeroScaled, "0", false, null, false));
        assertTrue(CommonUtil.compare(Decimal128.parse("-1E-6176"), 0, false, null, false));
    }

    @Test
    @DisplayName("DI-04-06 浮点/Decimal128 NaN 与正负无穷边界不崩溃且符号区分")
    void shouldHandleSpecialFloatValuesSafely() throws CompareException {
        assertTrue(CommonUtil.compare(Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, false, null, false));
        assertFalse(CommonUtil.compare(Double.POSITIVE_INFINITY, Float.POSITIVE_INFINITY, false, null, false));
        assertFalse(CommonUtil.compare(Double.NEGATIVE_INFINITY, Float.NEGATIVE_INFINITY, false, null, false));
        assertTrue(CommonUtil.compare(Double.NaN, 0.0d, false, null, false));
        assertFalse(CommonUtil.compare(Double.NaN, Float.NaN, false, null, false));
        assertFalse(CommonUtil.compare(Double.NaN, Decimal128.NaN, false, null, false));
        assertFalse(CommonUtil.compare(Double.POSITIVE_INFINITY, Decimal128.POSITIVE_INFINITY, false, null, false));
        assertFalse(CommonUtil.compare(Double.NEGATIVE_INFINITY, Decimal128.NEGATIVE_INFINITY, false, null, false));
        assertTrue(CommonUtil.compare(Decimal128.POSITIVE_INFINITY, Decimal128.NEGATIVE_INFINITY, false, null, false));
        assertTrue(CommonUtil.compare(Float.POSITIVE_INFINITY, 1.0f, false, null, false));
    }

    @Test
    @DisplayName("DI-04-10/11 顶层与嵌套 Map/List/数组/MysqlJson 空串 vs NULL 均遵循 treatEmptyStringAsNull 开关")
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
        assertFalse(CommonUtil.compare(srcMap, tgtMap, false, null, true),
                "treatEmptyStringAsNull=true 时嵌套 Map/List 内的空串与 null 应判一致");
        assertFalse(CommonUtil.compare(new Object[]{"a", ""}, new Object[]{"a", null}, false, null, true));
        assertTrue(CommonUtil.compare(new Object[]{"a", ""}, new Object[]{"a", null}, false, null, false));
        assertFalse(CommonUtil.compare(new Object[]{"a", ""}, Arrays.asList("a", null), false, null, true));
        assertFalse(CommonUtil.compare(Arrays.asList("a", ""), new Object[]{"a", null}, false, null, true));

        MysqlJson jsonWithEmpty = new MysqlJson("{\"note\":\"\"}");
        Map<String, Object> mapWithNull = new LinkedHashMap<>();
        mapWithNull.put("note", null);
        assertFalse(CommonUtil.compare(jsonWithEmpty, mapWithNull, false, null, true));
        assertTrue(CommonUtil.compare(jsonWithEmpty, mapWithNull, false, null, false));
        assertFalse(CommonUtil.compare(mapWithNull, jsonWithEmpty, false, null, true));
        assertFalse(CommonUtil.compare(new MysqlJson("[\"a\",\"\"]"), Arrays.asList("a", null), false, null, true));
        assertFalse(CommonUtil.compare(new MysqlJson("[\"a\",\"\"]"), new Object[]{"a", null}, false, null, true));
        assertFalse(CommonUtil.compare(new MysqlJson("{\"a\":\"\"}"), new MysqlJson("{\"a\":null}"), false, null, true));
        assertTrue(CommonUtil.compare(new MysqlJson("{\"a\":\"\"}"), new MysqlJson("{\"a\":null}"), false, null, false));
        assertFalse(CommonUtil.compare(Map.of("a", ""), "{\"a\":null}", false, null, true));
        assertTrue(CommonUtil.compare(Map.of("a", ""), "{\"a\":null}", false, null, false));
        assertFalse(CommonUtil.compare(List.of("a", ""), "[\"a\",null]", false, null, true));
        assertFalse(CommonUtil.compare(new Object[]{"a", ""}, "[\"a\",null]", false, null, true));
        assertTrue(CommonUtil.compare(new MysqlJson("[1.00000000000000001]"), new int[]{1}, false, null, false));
        assertTrue(CommonUtil.compare(new MysqlJson("1"), new int[]{1}, false, null, false));
        assertTrue(CommonUtil.compare(new MysqlJson("{\"a\":1}"), new MysqlJson("{\"a\":2}"), false, null, false));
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
        assertTrue(CommonUtil.compare(a, b, false, null, false),
                "不同非法 UTF-8 字节序列必须报差，严禁转 String 全变 U+FFFD 碰撞");
        assertTrue(CommonUtil.compare(a, new byte[]{(byte) 0x80}, false, null, false));
        assertTrue(CommonUtil.compare(new byte[]{(byte) 0x80}, "\uFFFD", false, null, false));
        assertTrue(CommonUtil.compare("\uFFFD", new byte[]{(byte) 0x81}, false, null, false));
    }

    @Test
    @DisplayName("DI-04-29/33/36/37/38 JSON 键序免疫、等长 null 键名区分、原生数组与跨偏移时间")
    void shouldCompareNestedJsonOrderInsensitiveArraysOrderSensitiveAndIncompatibleTypes() throws CompareException {
        Map<String, Object> m1 = new LinkedHashMap<>();
        m1.put("a", 1);
        m1.put("b", 2);
        Map<String, Object> m2 = new LinkedHashMap<>();
        m2.put("b", 2);
        m2.put("a", 1);
        assertFalse(CommonUtil.compare(m1, m2, false, null, false));

        Map<String, Object> nullA = new LinkedHashMap<>();
        nullA.put("a", null);
        Map<String, Object> nullB = new LinkedHashMap<>();
        nullB.put("b", null);
        assertTrue(CommonUtil.compare(nullA, nullB, false, null, false));

        assertFalse(CommonUtil.compare(new int[]{1, 2, 3}, new int[]{1, 2, 3}, false, null, false));
        assertTrue(CommonUtil.compare(new int[]{1, 2, 3}, new int[]{1, 2, 4}, false, null, false));
        assertTrue(CommonUtil.compare(new int[]{1, 2}, new int[]{1, 2, 3}, false, null, false));
        assertTrue(CommonUtil.compare(List.of(1, 2), new int[]{1, 2, 3}, false, null, false));
        assertTrue(CommonUtil.compare(new int[]{1, 2}, 123, false, null, false));
        assertTrue(CommonUtil.compare(List.of(1, 2), List.of(2, 1), false, null, false));
        assertTrue(CommonUtil.compare(List.of(), null, false, null, false));
        assertTrue(CommonUtil.compare(m1, 123, false, null, false));
        assertTrue(CommonUtil.compare("ABC", "ABC ", false, null, false));

        OffsetDateTime odtBj = OffsetDateTime.of(LocalDateTime.of(2026, 6, 15, 8, 30, 0, 123_456_000), ZoneOffset.ofHours(8));
        OffsetDateTime odtUtc = OffsetDateTime.of(LocalDateTime.of(2026, 6, 15, 0, 30, 0, 123_456_000), ZoneOffset.UTC);
        ZonedDateTime zdtUtc = odtUtc.atZoneSameInstant(ZoneOffset.UTC);
        assertFalse(CommonUtil.compare(odtBj, odtUtc, false, null, false));
        assertFalse(CommonUtil.compare(odtBj, zdtUtc, false, null, false));
        assertFalse(CommonUtil.compare(odtBj, odtUtc.withNano(123_000_000), true, "HALF_UP", false));
        assertFalse(CommonUtil.compare(odtBj, zdtUtc.withNano(123_000_000), true, "HALF_UP", false));
        assertFalse(CommonUtil.compare(new DateTime(odtUtc.toInstant()), zdtUtc, true, "HALF_UP", false));
        Date sameMsDate = Date.from(Instant.parse("2026-06-01T00:00:00.123Z"));
        assertFalse(CommonUtil.compare(sameMsDate, OffsetDateTime.parse("2026-06-01T00:00:00.123Z"), true, "HALF_UP", false));
        assertFalse(CommonUtil.compare(OffsetDateTime.parse("2026-06-01T00:00:00.123Z"), sameMsDate, true, "HALF_UP", false));
        assertTrue(CommonUtil.compare(
                OffsetDateTime.parse("2026-06-01T00:00:00Z"),
                OffsetDateTime.parse("2026-06-01T00:00:30Z"), true, "HALF_UP", false));
        assertTrue(CommonUtil.compare(
                Instant.parse("2026-06-01T00:00:00Z"),
                Instant.parse("2026-06-01T00:00:30Z"), true, "HALF_UP", false));

        Object[] cyclicA = new Object[2];
        Object[] cyclicB = new Object[2];
        cyclicA[0] = cyclicA;
        cyclicA[1] = 1;
        cyclicB[0] = cyclicB;
        cyclicB[1] = 1;
        assertFalse(CommonUtil.compare(cyclicA, cyclicB, false, null, false));
        cyclicB[1] = 2;
        assertTrue(CommonUtil.compare(cyclicA, cyclicB, false, null, false));
    }

    @Test
    @DisplayName("DI-03-04/07/09/10/11/23 复合排序键 compareObjects 全矩阵安全比较")
    void shouldCompareSortKeysSafelyAcrossHeterogeneousTypes() {
        assertTrue(CommonUtil.compareObjects(new Object[]{1, null}, new Object[]{1, "a"}, false, null) < 0);
        assertEquals(0, CommonUtil.compareObjects(new Object[]{null, null}, new Object[]{null, null}, false, null));
        assertTrue(CommonUtil.compareObjects(new Object[]{-100}, new Object[]{-2}, false, null) < 0);
        assertTrue(CommonUtil.compareObjects(new Object[]{10L}, new Object[]{new BigDecimal("10.5")}, false, null) < 0);
        assertEquals(0, CommonUtil.compareObjects(new Object[]{10L}, new Object[]{new BigDecimal("10.00")}, false, null));
        assertTrue(CommonUtil.compareObjects(
                new Object[]{new BigDecimal("123456789012345678901234567890")},
                new Object[]{new BigDecimal("123456789012345678901234567891")}, false, null) < 0);
        assertEquals(0, CommonUtil.compareObjects(new Object[]{Decimal128.NEGATIVE_ZERO}, new Object[]{0}, false, null));
        assertEquals(0, CommonUtil.compareObjects(new Object[]{Decimal128.parse("-0.0000")}, new Object[]{0}, false, null));
        assertEquals(0, CommonUtil.compareObjects(new Object[]{Decimal128.NEGATIVE_ZERO}, new Object[]{Decimal128.parse("-0.0000")}, false, null));
        assertTrue(CommonUtil.compareObjects(new Object[]{100}, new Object[]{"A1"}, false, null) < 0);
        assertTrue(CommonUtil.compareObjects(new Object[]{"A1"}, new Object[]{100}, false, null) > 0);
        assertTrue(CommonUtil.compareObjects(new Object[]{100}, new Object[]{"100"}, false, null) < 0);
        assertTrue(CommonUtil.compareObjects(new Object[]{"100"}, new Object[]{100}, false, null) > 0);
        assertTrue(CommonUtil.compareObjects(new Object[]{Double.NEGATIVE_INFINITY}, new Object[]{0}, false, null) < 0);
        assertTrue(CommonUtil.compareObjects(new Object[]{0}, new Object[]{Double.POSITIVE_INFINITY}, false, null) < 0);
        assertTrue(CommonUtil.compareObjects(new Object[]{Double.POSITIVE_INFINITY}, new Object[]{Double.NaN}, false, null) < 0);
        assertEquals(0, CommonUtil.compareObjects(new Object[]{Decimal128.NaN}, new Object[]{Double.NaN}, false, null));
        assertTrue(CommonUtil.compareObjects(new Object[]{"a"}, new Object[]{"a "}, false, null) < 0);
        assertTrue(CommonUtil.compareObjects(new Object[]{"a "}, new Object[]{"a"}, false, null) > 0);
        byte[] k1 = new byte[]{(byte) 0x80, (byte) 0xFF};
        byte[] k2 = new byte[]{(byte) 0x81, (byte) 0xFE};
        assertTrue(CommonUtil.compareObjects(new Object[]{k1}, new Object[]{k2}, false, null) < 0);
        assertEquals(0, CommonUtil.compareObjects(new Object[]{k1}, new Object[]{(byte[]) k1.clone()}, false, null));
        assertTrue(CommonUtil.compareObjects(new Object[]{new byte[]{0x7F}}, new Object[]{new byte[]{(byte) 0x80}}, false, null) < 0);
        assertTrue(CommonUtil.compareObjects(new Object[]{new byte[]{(byte) 0x80}}, new Object[]{"\uFFFD"}, false, null) < 0);
        assertTrue(CommonUtil.compareObjects(new Object[]{"\uFFFD"}, new Object[]{new byte[]{(byte) 0x81}}, false, null) > 0);

        Date epochDate = new Date(0L);
        Timestamp epochPlus1ns = new Timestamp(0L);
        epochPlus1ns.setNanos(1);
        assertTrue(CommonUtil.compareObjects(new Object[]{epochDate}, new Object[]{epochPlus1ns}, false, null) < 0);
        assertTrue(CommonUtil.compareObjects(new Object[]{epochPlus1ns}, new Object[]{epochDate}, false, null) > 0);
        assertTrue(CommonUtil.compareObjects(new Object[]{epochDate}, new Object[]{epochDate.toString()}, false, null) != 0);
        ObjectId oid = new ObjectId("66337fb973828322f83f7075");
        assertTrue(CommonUtil.compareObjects(new Object[]{oid}, new Object[]{oid.toHexString()}, false, null) != 0);
        assertEquals(0, CommonUtil.compareObjects(new Object[]{oid}, new Object[]{new ObjectId(oid.toHexString())}, false, null));
        assertTrue(CommonUtil.compareObjects(
                new Object[]{OffsetDateTime.parse("2026-06-01T00:00:00Z")},
                new Object[]{OffsetDateTime.parse("2026-06-01T00:00:30Z")}, true, "HALF_UP") < 0);

        OffsetDateTime odtBj = OffsetDateTime.of(LocalDateTime.of(2026, 6, 15, 8, 30, 0, 123_456_000), ZoneOffset.ofHours(8));
        OffsetDateTime odtUtcRounded = odtBj.withOffsetSameInstant(ZoneOffset.UTC).withNano(123_000_000);
        assertEquals(0, CommonUtil.compareObjects(new Object[]{odtBj}, new Object[]{odtUtcRounded.atZoneSameInstant(ZoneOffset.UTC)}, true, "HALF_UP"));
        assertEquals(0, CommonUtil.compareObjects(new Object[]{odtUtcRounded.atZoneSameInstant(ZoneOffset.UTC)}, new Object[]{odtBj}, true, "HALF_UP"));

        // TimSort 传递性与反对称回归：Codex 实测反例 {5, "2", "1x", 5, 5}
        Object[] timSortSample = new Object[32];
        Object[] cycleSeed = new Object[]{5, "2", "1x", 5, 5};
        for (int i = 0; i < timSortSample.length; i++) {
            timSortSample[i] = cycleSeed[i % cycleSeed.length];
        }
        Arrays.sort(timSortSample, (x, y) -> CommonUtil.compareObjects(new Object[]{x}, new Object[]{y}, false, null));
        assertTrue(CommonUtil.compareObjects(new Object[]{false}, new Object[]{true}, false, null) < 0);
        Object[] domain = new Object[]{null, 5, 10L, new BigDecimal("10.5"), Decimal128.NEGATIVE_ZERO,
                Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, Double.NaN,
                new byte[]{(byte) 0x80}, new byte[]{(byte) 0x81}, epochDate, epochPlus1ns,
                "1x", "2", "5", "\uFFFD", oid, oid.toHexString()};
        for (Object x : domain) {
            assertEquals(0, CommonUtil.compareObjects(new Object[]{x}, new Object[]{x}, false, null));
            for (Object y : domain) {
                int xy = Integer.signum(CommonUtil.compareObjects(new Object[]{x}, new Object[]{y}, false, null));
                int yx = Integer.signum(CommonUtil.compareObjects(new Object[]{y}, new Object[]{x}, false, null));
                assertEquals(-xy, yx, "反对称 violated: " + x + " vs " + y);
                for (Object z : domain) {
                    int yz = Integer.signum(CommonUtil.compareObjects(new Object[]{y}, new Object[]{z}, false, null));
                    int xz = Integer.signum(CommonUtil.compareObjects(new Object[]{x}, new Object[]{z}, false, null));
                    if (xy <= 0 && yz <= 0) {
                        assertTrue(xz <= 0, "传递性 violated: " + x + " <= " + y + " <= " + z);
                    }
                    if (xy == 0 && yz == 0) {
                        assertEquals(0, xz, "等价传递 violated: " + x + " == " + y + " == " + z);
                    }
                }
            }
        }
    }
}
