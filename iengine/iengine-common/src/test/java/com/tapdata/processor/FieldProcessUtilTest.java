package com.tapdata.processor;

import com.tapdata.entity.FieldProcess;
import com.tapdata.processor.error.FieldProcessException;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateValue;
import io.tapdata.entity.schema.value.TapTimeValue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.internal.verification.Times;

import java.time.LocalDate;
import java.util.*;
import java.util.function.Function;

import static com.tapdata.processor.FieldProcessUtil.fieldProcess;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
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
            record.put("date", "2024-02-29");
            record.put("time", "23:59:59.123456789");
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
        @DisplayName("纯日期及纯时间拒绝非法值，并指明转换字段")
        void rejectsInvalidDateOrTimeWithFieldName() {
            assertInvalid("DateOnly", "2023-02-29");
            assertInvalid("TimeOnly", "24:00:00");
            assertInvalid("TimeOnly", "12:34");
            assertInvalid("TimeOnly", "");
        }

        @Test
        @DisplayName("纯日期和纯时间转换保留 null 和缺失字段")
        void preservesNullAndMissingFields() throws Exception {
            Map<String, Object> record = new HashMap<>();
            record.put("date", null);
            fieldProcess(record, List.of(conversion("date", "DateOnly"), conversion("time", "TimeOnly")));
            assertEquals(Collections.singletonMap("date", null), record);
        }

        private void assertInvalid(String type, String value) {
            Map<String, Object> record = new HashMap<>();
            record.put("csv_value", value);
            FieldProcessException failure = assertThrows(FieldProcessException.class,
                    () -> fieldProcess(record, List.of(conversion("csv_value", type))));
            assertTrue(failure.getMessage().contains("csv_value"));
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
