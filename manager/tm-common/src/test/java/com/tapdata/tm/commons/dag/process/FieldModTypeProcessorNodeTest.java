package com.tapdata.tm.commons.dag.process;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.util.JsonUtil;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.schema.type.TapTime;
import io.tapdata.entity.schema.type.TapType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

class FieldModTypeProcessorNodeTest {
    @Test
    void keepsTimeZoneOnlyForExistingTimeFields() {
        Schema input = new Schema();
        input.setName("input");
        input.setFields(List.of(field("zoned", new TapTime().withTimeZone(true).fraction(6)),
                field("text", new TapString())));
        Field previousText = field("text", new TapTime().withTimeZone(true));
        previousText.setSource(Field.SOURCE_MANUAL);
        Schema previousOutput = new Schema();
        previousOutput.setFields(List.of(previousText));
        FieldModTypeProcessorNode node = new FieldModTypeProcessorNode();
        node.setOperations(List.of(timeConversion("zoned"), timeConversion("text")));

        Schema output = node.mergeSchema(List.of(input), previousOutput, new DAG.Options());

        Map<String, Field> fields = output.getFields().stream()
                .collect(Collectors.toMap(Field::getFieldName, Function.identity()));
        assertEquals(Boolean.TRUE, timeType(fields.get("zoned")).getWithTimeZone());
        assertEquals(6, timeType(fields.get("zoned")).getFraction());
        assertEquals(Boolean.FALSE, timeType(fields.get("text")).getWithTimeZone());
    }

    private static Field field(String name, TapType tapType) {
        Field field = new Field();
        field.setFieldName(name);
        field.setTapType(JsonUtil.toJsonUseJackson(tapType));
        return field;
    }

    private static FieldProcessorNode.Operation timeConversion(String field) {
        FieldProcessorNode.Operation operation = new FieldProcessorNode.Operation();
        operation.setId(field);
        operation.setField(field);
        operation.setOp("CONVERT");
        operation.setOperand("TimeOnly");
        return operation;
    }

    private static TapTime timeType(Field field) {
        return assertInstanceOf(TapTime.class, JsonUtil.parseJsonUseJackson(field.getTapType(), TapType.class));
    }
}
