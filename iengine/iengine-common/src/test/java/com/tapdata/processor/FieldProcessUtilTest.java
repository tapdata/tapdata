package com.tapdata.processor;

import com.tapdata.entity.FieldProcess;
import com.tapdata.processor.error.FieldProcessException;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateValue;
import io.tapdata.entity.schema.value.TapTimeValue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.internal.verification.Times;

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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

public class FieldProcessUtilTest {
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

            TapDateValue date = assertInstanceOf(TapDateValue.class, record.get("date"));
            TapTimeValue time = assertInstanceOf(TapTimeValue.class, record.get("time"));
            TapTimeValue tenths = assertInstanceOf(TapTimeValue.class, record.get("tenths"));
            assertEquals(LocalDate.of(2024, 2, 29), date.getValue().toLocalDateTime().toLocalDate());
            assertEquals("23:59:59.123456789", time.getValue().toTimeStr());
            assertEquals(100_000_000, tenths.getValue().getNano());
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

            TapDateValue date = assertInstanceOf(TapDateValue.class, record.get("a2"));
            TapTimeValue time = assertInstanceOf(TapTimeValue.class, record.get("a3"));
            assertEquals(sourceDate.atStartOfDay(), date.getValue().toLocalDateTime());
            assertEquals(sourceTime, time.getValue().toLocalDateTime().toLocalTime());
            assertNull(time.getValue().getTimeZone());
        }

        @Test
        @DisplayName("从带偏移的日期时间取原值的日期和钟表时间")
        void extractsLocalPartsFromZonedDateTime() throws Exception {
            LocalDateTime source = LocalDateTime.of(2024, 2, 29, 23, 59, 58, 987_654_321);
            DateTime value = new DateTime(source.atZone(ZoneOffset.ofHours(-8)));
            Map<String, Object> record = new HashMap<>(Map.of("date", value, "time", value));

            fieldProcess(record, List.of(conversion("date", "DateOnly"), conversion("time", "TimeOnly")));

            TapDateValue date = assertInstanceOf(TapDateValue.class, record.get("date"));
            TapTimeValue time = assertInstanceOf(TapTimeValue.class, record.get("time"));
            assertEquals(source.toLocalDate().atStartOfDay(), date.getValue().toLocalDateTime());
            assertEquals(source.toLocalTime(), time.getValue().toLocalDateTime().toLocalTime());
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
            TapDateValue date = assertInstanceOf(TapDateValue.class, second.get("date"));
            assertEquals(LocalDate.of(2024, 2, 29), date.getValue().toLocalDateTime().toLocalDate());
        }

        @Test
        @DisplayName("按目标类型标记日期和钟表时间越界的文本并保留内容")
        void preservesInvalidTemporalText() throws Exception {
            Map<String, Object> record = new HashMap<>(Map.of("date", "2023-02-29", "time", "24:00:00.1234567"));

            fieldProcess(record, List.of(conversion("date", "DateOnly"), conversion("time", "TimeOnly")));

            TapDateValue date = assertInstanceOf(TapDateValue.class, record.get("date"));
            TapTimeValue time = assertInstanceOf(TapTimeValue.class, record.get("time"));
            assertTrue(date.getValue().isContainsIllegal());
            assertTrue(time.getValue().isContainsIllegal());
            assertEquals("2023-02-29", date.getValue().getIllegalDate());
            assertEquals("24:00:00.1234567", time.getValue().getIllegalDate());
        }

        @Test
        @DisplayName("保留上游已标记的非法日期和时间")
        void retainsSourceIllegalTemporalValues() throws Exception {
            DateTime illegalDate = new DateTime("0000-00-00", DateTime.DATE_TYPE);
            DateTime illegalTime = new DateTime("24-00-00", DateTime.TIME_TYPE);
            Map<String, Object> record = new HashMap<>(Map.of("date", illegalDate, "time", illegalTime));

            fieldProcess(record, List.of(conversion("date", "DateOnly"), conversion("time", "TimeOnly")));

            assertSame(illegalDate, assertInstanceOf(TapDateValue.class, record.get("date")).getValue());
            assertSame(illegalTime, assertInstanceOf(TapTimeValue.class, record.get("time")).getValue());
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
