package com.tapdata.processor;

import com.tapdata.entity.FieldProcess;
import com.tapdata.processor.error.FieldProcessException;
import com.tapdata.processor.error.FieldProcessRuntimeException;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.type.TapTime;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateValue;
import io.tapdata.entity.schema.value.TapTimeValue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.internal.verification.Times;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.function.Function;

import static com.tapdata.processor.FieldProcessUtil.fieldProcess;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

public class FieldProcessUtilTest {
    @Test
    @DisplayName("旧 Date 的完整日期时间字符串保留墙上时间")
    void legacyDateKeepsWallClockTime() {
        Object result = FieldProcessUtil.convert2Date("2026-12-08 12:00:00.000000");
        DateTime value = assertInstanceOf(DateTime.class, result);
        assertEquals(LocalDateTime.of(2026, 12, 8, 12, 0), value.toLocalDateTime());
        assertEquals(TimeZone.getTimeZone("UTC"), value.getTimeZone());
        assertEquals(0, value.getNano());
    }

    @Test
    @DisplayName("旧 Date 的完整日期时间字符串保留小数秒")
    void legacyDateKeepsFraction() {
        Object result = FieldProcessUtil.convert2Date("2026-12-08 12:00:00.123456");
        DateTime value = assertInstanceOf(DateTime.class, result);
        assertEquals(LocalDateTime.of(2026, 12, 8, 12, 0, 0, 123_456_000), value.toLocalDateTime());
    }

    @Test
    void legacyDateKeepsIsoWallClockTime() {
        DateTime value = assertInstanceOf(DateTime.class,
                FieldProcessUtil.convert2Date("2024-02-29T12:00:00.123456789"));
        assertEquals(LocalDateTime.of(2024, 2, 29, 12, 0, 0, 123_456_789), value.toLocalDateTime());
        assertEquals(TimeZone.getTimeZone("UTC"), value.getTimeZone());
    }

    @Test
    void legacyDateKeepsIsoOffsetAndInstant() {
        DateTime value = assertInstanceOf(DateTime.class,
                FieldProcessUtil.convert2Date("2024-02-29T01:00:00.123456789+08:00"));
        assertEquals(Instant.parse("2024-02-28T17:00:00.123456789Z"), value.toInstant());
        assertEquals(TimeZone.getTimeZone("GMT+08:00"), value.getTimeZone());
    }

    @ParameterizedTest
    @CsvSource({
            "2024-02-29 10:00, 2024-02-29T10:00:00, Z",
            "2024-02-29 9:05:01, 2024-02-29T09:05:01, Z",
            "2024-02-29 10:00:00+0800, 2024-02-29T10:00:00, +08:00",
            "2024-02-29T9:05:01.123456789-0530, 2024-02-29T09:05:01.123456789, -05:30"
    })
    void legacyDateKeepsTimeFromCompatibleFormats(String text, LocalDateTime localTime, ZoneOffset offset) {
        DateTime value = assertInstanceOf(DateTime.class, FieldProcessUtil.convert2Date(text));
        assertEquals(localTime, value.toLocalDateTime());
        assertEquals(localTime.toInstant(offset), value.toInstant());
        assertEquals(offset, value.zoneOffset());
    }

    @Test
    void legacyDateStillAcceptsDateWithoutTime() {
        Date value = assertInstanceOf(Date.class, FieldProcessUtil.convert2Date("2024-02-29"));
        assertEquals(LocalDate.of(2024, 2, 29).atStartOfDay(java.time.ZoneId.systemDefault()).toInstant(),
                value.toInstant());
    }

    @Test
    void legacyDateRejectsMalformedDateTimeInsteadOfTruncatingIt() {
        assertThrows(FieldProcessRuntimeException.class,
                () -> FieldProcessUtil.convert2Date("2024-02-29T12:00:00garbage"));
    }

    @Nested
    class DateAndTimeOnly {
        @Test
        @DisplayName("纯日期和纯时间转换保留日期、钟表值及纳秒精度")
        void convertsOnlyTheSelectedParts() throws Exception {
            Map<String, Object> record = new HashMap<>();
            record.put("date", " 2024-02-29\u00a0");
            record.put("time", "\t23:59:59.123456789 ");
            record.put("tenths", "00:00:00.1");

            fieldProcess(record, List.of(conversion("date", "DateOnly"),
                    conversion("time", "TimeOnly"), conversion("tenths", "TimeOnly")));

            DateTime date = assertInstanceOf(DateTime.class, record.get("date"));
            DateTime time = assertInstanceOf(DateTime.class, record.get("time"));
            DateTime tenths = assertInstanceOf(DateTime.class, record.get("tenths"));
            assertEquals(LocalDate.of(2024, 2, 29), date.toLocalDateTime().toLocalDate());
            assertEquals("23:59:59.123456789", time.toTimeStr());
            assertEquals(100_000_000, tenths.getNano());
        }

        @Test
        @DisplayName("完整日期时间文本和单数字小时可以严格提取日期或时间")
        void convertsFullDateTimeTextAndSingleDigitHour() throws Exception {
            Map<String, Object> record = new HashMap<>();
            record.put("date", "2024-02-29 10:00:00");
            record.put("time", "2024-02-29T09:05:01.123456789+05:30");
            record.put("singleDigitHour", "9:05:01");

            fieldProcess(record, List.of(conversion("date", "DateOnly"),
                    conversion("time", "TimeOnly"), conversion("singleDigitHour", "TimeOnly")));

            DateTime date = assertInstanceOf(DateTime.class, record.get("date"));
            DateTime time = assertInstanceOf(DateTime.class, record.get("time"));
            DateTime singleDigitHour = assertInstanceOf(DateTime.class, record.get("singleDigitHour"));
            assertEquals(LocalDate.of(2024, 2, 29), date.toLocalDateTime().toLocalDate());
            assertEquals(LocalTime.of(9, 5, 1, 123_456_789), time.toLocalDateTime().toLocalTime());
            assertEquals(LocalTime.of(9, 5, 1), singleDigitHour.toLocalDateTime().toLocalTime());
        }

        @Test
        @DisplayName("目标 time with time zone 保留完整日期时间文本的来源偏移")
        void retainsOffsetFromFullDateTimeTextForZonedTimeTarget() throws Exception {
            Map<String, Object> record = new HashMap<>(Map.of("time", "2024-02-29T09:05:01.123456789+05:30"));
            FieldProcess conversion = conversion("time", "TimeOnly");
            TapField outputField = new TapField("time", "time with time zone").tapType(new TapTime().withTimeZone(true));

            FieldProcessUtil.fieldProcess(record, List.of(conversion), new HashSet<>(), false, Map.of("time", outputField));

            DateTime time = assertInstanceOf(DateTime.class, record.get("time"));
            assertEquals(LocalTime.of(9, 5, 1, 123_456_789), time.toLocalDateTime().toLocalTime());
            assertEquals(ZoneOffset.ofHoursMinutes(5, 30), time.zoneOffset());
        }

        @ParameterizedTest
        @CsvSource({"09:05:01.123456789+05:30, 09:05:01.123456789, +05:30", "09:05:01Z, 09:05:01, Z"})
        void convertsOffsetTimeTextAccordingToTargetSchema(String text, LocalTime localTime, ZoneOffset offset) throws Exception {
            Map<String, Object> record = new HashMap<>(Map.of("zoned", text, "local", text));
            TapField zonedField = new TapField("zoned", "time with time zone").tapType(new TapTime().withTimeZone(true));
            fieldProcess(record, List.of(conversion("zoned", "TimeOnly"), conversion("local", "TimeOnly")),
                    Set.of(), false, Map.of("zoned", zonedField));

            DateTime zoned = assertInstanceOf(DateTime.class, record.get("zoned"));
            assertEquals(localTime, zoned.toLocalDateTime().toLocalTime());
            assertEquals(offset, zoned.zoneOffset());
            assertEquals(localTime.atDate(LocalDate.ofEpochDay(0)).toInstant(offset), zoned.toInstant());
            assertNotNull(zoned.getTimeZone());

            DateTime local = assertInstanceOf(DateTime.class, record.get("local"));
            assertEquals(localTime, local.toLocalDateTime().toLocalTime());
            assertNull(local.getTimeZone());
        }

        @Test
        @DisplayName("原生 Java 日期时间和明确源类型的 Long 按框架单位转换")
        void convertsNativeTemporalValuesAndTypedLongValues() throws Exception {
            LocalDate sourceDate = LocalDate.of(2024, 2, 29);
            LocalTime sourceTime = LocalTime.of(9, 5, 1);
            long timestampMillis = java.time.Instant.parse("2024-02-29T23:59:58Z").toEpochMilli();
            long timeMicros = 9L * 3_600_000_000L + 5L * 60_000_000L + 1_123_456L;
            Map<String, Object> record = new HashMap<>();
            record.put("localDate", sourceDate);
            record.put("sqlDate", java.sql.Date.valueOf(sourceDate));
            record.put("javaDate", new java.util.Date(timestampMillis));
            record.put("dateMillis", timestampMillis);
            record.put("localTime", sourceTime);
            record.put("sqlTime", java.sql.Time.valueOf(sourceTime));
            record.put("timeMicros", timeMicros);

            FieldProcess localDate = conversion("localDate", "DateOnly");
            localDate.setOriginalDataType("date");
            FieldProcess sqlDate = conversion("sqlDate", "DateOnly");
            sqlDate.setOriginalDataType("date");
            FieldProcess javaDate = conversion("javaDate", "DateOnly");
            javaDate.setOriginalDataType(null);
            FieldProcess dateMillis = conversion("dateMillis", "DateOnly");
            dateMillis.setOriginalDataType("datetime");
            FieldProcess localTime = conversion("localTime", "TimeOnly");
            localTime.setOriginalDataType("time");
            FieldProcess sqlTime = conversion("sqlTime", "TimeOnly");
            sqlTime.setOriginalDataType("time");
            FieldProcess timeMicrosConversion = conversion("timeMicros", "TimeOnly");
            timeMicrosConversion.setOriginalDataType("time(6)");

            fieldProcess(record, List.of(localDate, sqlDate, javaDate, dateMillis, localTime, sqlTime, timeMicrosConversion));

            assertEquals(sourceDate, assertInstanceOf(DateTime.class, record.get("localDate")).toLocalDateTime().toLocalDate());
            assertEquals(sourceDate, assertInstanceOf(DateTime.class, record.get("sqlDate")).toLocalDateTime().toLocalDate());
            assertEquals(sourceDate, assertInstanceOf(DateTime.class, record.get("javaDate")).toLocalDateTime().toLocalDate());
            assertEquals(sourceDate, assertInstanceOf(DateTime.class, record.get("dateMillis")).toLocalDateTime().toLocalDate());
            assertEquals(sourceTime, assertInstanceOf(DateTime.class, record.get("localTime")).toLocalDateTime().toLocalTime());
            assertEquals(sourceTime, assertInstanceOf(DateTime.class, record.get("sqlTime")).toLocalDateTime().toLocalTime());
            assertEquals(LocalTime.of(9, 5, 1, 123_456_000), assertInstanceOf(DateTime.class, record.get("timeMicros")).toLocalDateTime().toLocalTime());
        }

        @Test
        @DisplayName("源类型不能确定单位时拒绝把 Long 猜成日期")
        void rejectsAmbiguousLongTemporalInput() {
            Map<String, Object> record = new HashMap<>(Map.of("date", 1_709_251_200_000L));
            FieldProcess conversion = conversion("date", "DateOnly");
            conversion.setOriginalDataType("bigint");

            assertThrows(FieldProcessException.class, () -> fieldProcess(record, List.of(conversion)));
        }

        @Test
        @DisplayName("原生 date 和 time(7) 字段通过节点解码后可以转换")
        void convertsTypedSourceValues() throws Exception {
            LocalDate sourceDate = LocalDate.of(2022, 1, 5);
            LocalTime sourceTime = LocalTime.of(23, 59, 59, 123_456_700);
            Map<String, Object> record = new HashMap<>();
            record.put("a2", new TapDateValue(new DateTime(sourceDate.atStartOfDay())));
            record.put("a3", new TapTimeValue(new DateTime(sourceTime.atDate(LocalDate.ofEpochDay(0)))));
            TapCodecsFilterManager.create(TapCodecsRegistry.create()).transformFromTapValueMap(record);
            assertInstanceOf(DateTime.class, record.get("a2"));
            assertInstanceOf(DateTime.class, record.get("a3"));

            FieldProcess dateConversion = conversion("a2", "DateOnly");
            dateConversion.setOriginalDataType("date");
            FieldProcess timeConversion = conversion("a3", "TimeOnly");
            timeConversion.setOriginalDataType("time(7)");
            fieldProcess(record, List.of(dateConversion, timeConversion));

            DateTime date = assertInstanceOf(DateTime.class, record.get("a2"));
            DateTime time = assertInstanceOf(DateTime.class, record.get("a3"));
            assertEquals(sourceDate.atStartOfDay(), date.toLocalDateTime());
            assertEquals(sourceTime, time.toLocalDateTime().toLocalTime());
            assertNull(time.getTimeZone());
        }

        @Test
        @DisplayName("从带偏移的日期时间取原值的日期和钟表时间")
        void extractsLocalPartsFromZonedDateTime() throws Exception {
            LocalDateTime source = LocalDateTime.of(2024, 2, 29, 23, 59, 58, 987_654_321);
            DateTime value = new DateTime(source.atZone(ZoneOffset.ofHours(-8)));
            Map<String, Object> record = new HashMap<>(Map.of("date", value, "time", value));

            fieldProcess(record, List.of(conversion("date", "DateOnly"), conversion("time", "TimeOnly")));

            DateTime date = assertInstanceOf(DateTime.class, record.get("date"));
            DateTime time = assertInstanceOf(DateTime.class, record.get("time"));
            assertEquals(source.toLocalDate().atStartOfDay(), date.toLocalDateTime());
            assertEquals(source.toLocalTime(), time.toLocalDateTime().toLocalTime());
        }

        @Test
        @DisplayName("空字符串和纯空白转为空值，保留字段")
        void convertsBlankTextToNull() throws Exception {
            for (String blank : List.of("  ", "", "\t\n", "\u00a0\u3000")) {
                Map<String, Object> record = new HashMap<>(Map.of("date", blank, "time", blank));

                fieldProcess(record, List.of(conversion("date", "DateOnly"), conversion("time", "TimeOnly")));

                assertTrue(record.containsKey("date"));
                assertTrue(record.containsKey("time"));
                assertNull(record.get("date"));
                assertNull(record.get("time"));
            }
        }

        @Test
        @DisplayName("数组元素中的空白日期转为空值")
        void convertsBlankDateInArrayToNull() throws Exception {
            Map<String, Object> first = new HashMap<>(Map.of("date", "  "));
            Map<String, Object> second = new HashMap<>(Map.of("date", "2024-02-29"));
            Map<String, Object> record = new HashMap<>(Map.of("rows", List.of(first, second)));

            fieldProcess(record, List.of(conversion("rows.date", "DateOnly")));

            assertTrue(first.containsKey("date"));
            assertNull(first.get("date"));
            DateTime date = assertInstanceOf(DateTime.class, second.get("date"));
            assertEquals(LocalDate.of(2024, 2, 29), date.toLocalDateTime().toLocalDate());
        }

        @Test
        @DisplayName("按目标类型标记日期和钟表时间越界的文本并保留内容")
        void preservesInvalidTemporalText() throws Exception {
            Map<String, Object> record = new HashMap<>(Map.of("date", "2023-02-29", "time", "24:00:00.1234567"));

            fieldProcess(record, List.of(conversion("date", "DateOnly"), conversion("time", "TimeOnly")));

            DateTime date = assertInstanceOf(DateTime.class, record.get("date"));
            DateTime time = assertInstanceOf(DateTime.class, record.get("time"));
            assertTrue(date.isContainsIllegal());
            assertTrue(time.isContainsIllegal());
            assertEquals("2023-02-29", date.getIllegalDate());
            assertEquals("24:00:00.1234567", time.getIllegalDate());
        }

        @Test
        @DisplayName("完整日期时间中的非法日历日期遵循框架 illegal DateTime 处理")
        void preservesInvalidCalendarDateFromFullDateTimeText() throws Exception {
            String invalidDateTime = "2023-02-29 10:00:00";
            Map<String, Object> record = new HashMap<>(Map.of("date", invalidDateTime));

            boolean containsIllegalTemporal = FieldProcessUtil.fieldProcessAndContainsIllegalTemporal(
                    record, List.of(conversion("date", "DateOnly")), new HashSet<>(), false, null);

            DateTime date = assertInstanceOf(DateTime.class, record.get("date"));
            assertTrue(date.isContainsIllegal());
            assertEquals("2023-02-29", date.getIllegalDate());
            assertTrue(containsIllegalTemporal);
        }

        @Test
        @DisplayName("TimeOnly 不丢弃完整日期时间文本中的非法日期")
        void preservesInvalidCalendarDateWhenConvertingTimeOnly() throws Exception {
            Map<String, Object> record = new HashMap<>(Map.of("time", "2023-02-29 10:00:00"));

            boolean containsIllegalTemporal = FieldProcessUtil.fieldProcessAndContainsIllegalTemporal(
                    record, List.of(conversion("time", "TimeOnly")), new HashSet<>(), false, null);

            DateTime time = assertInstanceOf(DateTime.class, record.get("time"));
            assertTrue(time.isContainsIllegal());
            assertEquals("2023-02-29", time.getIllegalDate());
            assertTrue(containsIllegalTemporal);
        }

        @Test
        @DisplayName("保留上游已标记的非法日期和时间")
        void retainsSourceIllegalTemporalValues() throws Exception {
            DateTime illegalDate = new DateTime("0000-00-00", DateTime.DATE_TYPE);
            DateTime illegalTime = new DateTime("24-00-00", DateTime.TIME_TYPE);
            Map<String, Object> record = new HashMap<>(Map.of("date", illegalDate, "time", illegalTime));

            fieldProcess(record, List.of(conversion("date", "DateOnly"), conversion("time", "TimeOnly")));

            assertSame(illegalDate, assertInstanceOf(DateTime.class, record.get("date")));
            assertSame(illegalTime, assertInstanceOf(DateTime.class, record.get("time")));
        }

        @Test
        @DisplayName("转换失败显示选项名称并保留解析原因")
        void rejectsUnsupportedInputWithDisplayName() {
            Map<String, Object> record = new HashMap<>(Map.of("date", "not-a-date", "time", "12:34"));

            FieldProcessException dateFailure = assertThrows(FieldProcessException.class,
                    () -> fieldProcess(record, List.of(conversion("date", "DateOnly"))));
            assertDisplayName(dateFailure, "date", "DateOnly", "Date");
            assertInstanceOf(DateTimeParseException.class, dateFailure.getCause().getCause());

            FieldProcessException timeFailure = assertThrows(FieldProcessException.class,
                    () -> fieldProcess(record, List.of(conversion("time", "TimeOnly"))));
            assertDisplayName(timeFailure, "time", "TimeOnly", "Time");
        }

        @Test
        @DisplayName("数组元素类型不符时，异常链仍显示选项名称")
        void rejectsUnsupportedArrayValueWithDisplayName() {
            Map<String, Object> item = new HashMap<>(Map.of("time", 123));
            Map<String, Object> record = new HashMap<>(Map.of("rows", List.of(item)));

            FieldProcessException failure = assertThrows(FieldProcessException.class,
                    () -> fieldProcess(record, List.of(conversion("rows.time", "TimeOnly"))));

            assertDisplayName(failure, "rows.time", "TimeOnly", "Time");
        }

        @Test
        @DisplayName("纯日期和纯时间转换保留 null 和缺失字段")
        void preservesNullAndMissingFields() throws Exception {
            Map<String, Object> record = new HashMap<>();
            record.put("date", null);
            fieldProcess(record, List.of(conversion("date", "DateOnly"), conversion("time", "TimeOnly")));
            assertEquals(Collections.singletonMap("date", null), record);
        }

        private void assertDisplayName(FieldProcessException failure, String field, String key, String displayName) {
            assertEquals("Cannot convert field '" + field + "' to " + displayName, failure.getMessage());
            for (Throwable cause = failure.getCause(); cause != null; cause = cause.getCause()) {
                String message = String.valueOf(cause.getMessage());
                assertFalse(message.contains(key), message);
            }
        }

        private FieldProcess conversion(String field, String type) {
            FieldProcess operation = new FieldProcess();
            operation.setField(field);
            operation.setOp("CONVERT");
            operation.setOperand(type);
            operation.setOriginalDataType("String");
            return operation;
        }
    }

    @Nested
    class convertNumber{
        private Object value;
        private Function fn;
        @BeforeEach
        void beforeEach(){
            fn = mock(Function.class);
        }
        @Test
        @DisplayName("test convertNumber method for blank str")
        void test1(){
            value = "";
            FieldProcessUtil.convertNumber(value, fn);
            verify(fn, new Times(0)).apply(anyString());
        }
        @Test
        @DisplayName("test convertNumber method for int")
        void test2(){
            value = 1;
            FieldProcessUtil.convertNumber(value, fn);
            verify(fn, new Times(1)).apply(anyString());
        }
    }
    @Nested
    class handleDateTime{
        @Test
        void testForDateTime(){
            Long expect = 1718953878000L;
            Object value = new DateTime(expect);
            Object actual = FieldProcessUtil.handleDateTime(value);
            assertEquals(expect, actual);
        }
        @Test
        void testForLong(){
            Object value = 1L;
            Object actual = FieldProcessUtil.handleDateTime(value);
            assertEquals(value, actual);
        }
    }

    @Nested
    @DisplayName("Method fieldProcess test")
    class fieldProcessTest {

        private Map<String, Object> record;

        @BeforeEach
        void setUp() {
            record = new HashMap<>();
            record.put("id", 1);
            record.put("name", "Alice");
            record.put("age", 30);
            Map<String, Object> nestedMap = new HashMap<>();
            nestedMap.put("city", "New York");
            nestedMap.put("country", "USA");
            record.put("address", nestedMap);
        }

        @Test
        @DisplayName("test delete all fields")
        void test1() {
            Set<String> rollbackRemoveFields = new HashSet<>();
            rollbackRemoveFields.add("id");
            rollbackRemoveFields.add("name");
            assertDoesNotThrow(() -> fieldProcess(record, new ArrayList<>(), rollbackRemoveFields, true));
            assertEquals(2, record.size());
            assertEquals(1, record.get("id"));
            assertEquals("Alice", record.get("name"));
        }

        @Test
        @DisplayName("test remove fields")
        void test2() {
            List<FieldProcess> fieldProcesses = new ArrayList<>();
            FieldProcess fieldProcess = new FieldProcess();
            fieldProcess.setField("age");
            fieldProcess.setOp(FieldProcess.FieldOp.OP_REMOVE.getOperation());
            fieldProcesses.add(fieldProcess);
            FieldProcess fieldProcess1 = new FieldProcess();
            fieldProcess1.setField("address");
            fieldProcess1.setOp(FieldProcess.FieldOp.OP_REMOVE.getOperation());
            fieldProcesses.add(fieldProcess1);

            Set<String> rollbackRemoveFields = new HashSet<>();
            rollbackRemoveFields.add("age");

            assertDoesNotThrow(() -> fieldProcess(record, fieldProcesses, rollbackRemoveFields, false));
            assertEquals(3, record.size());
            assertEquals(1, record.get("id"));
            assertEquals("Alice", record.get("name"));
            assertEquals(30, record.get("age"));
        }
    }

    @Nested
    class convertTest{
        @Test
        @DisplayName("test when origin value is Long")
        void test1() {
            DateTime value = new DateTime(1730281800000L);
            String newDataType = "String";
            Object actual = FieldProcessUtil.convert(value, newDataType);
            assertEquals("2024-10-30T09:50:00Z", actual);
        }
    }
}
