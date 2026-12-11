package com.tapdata.tm.task.service;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.process.FieldModTypeProcessorNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.util.JsonUtil;
import io.tapdata.entity.schema.type.TapDate;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.type.TapTime;
import io.tapdata.entity.schema.type.TapType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

class FieldModTypeSchemaIT {
    @Test
    @DisplayName("已保存的类型修改节点按三个配置值推演日期、时间和原有日期时间")
    void infersThreeDistinctTypesFromSavedOperations() {
        Map<String, Object> configuration = Map.of(
                "id", "conversion", "type", "field_mod_type_processor",
                "operations", List.of(operation("date", "DateOnly"), operation("time", "TimeOnly"),
                        operation("legacy", "Date")));
        String json = JsonUtil.toJsonUseJackson(Map.of("nodes", List.of(configuration), "edges", List.of()));
        DAG dag = DAG.build(JsonUtil.parseJsonUseJackson(json, Dag.class));
        FieldModTypeProcessorNode node = assertInstanceOf(FieldModTypeProcessorNode.class, dag.getNode("conversion"));
        Schema input = new Schema();
        input.setName("input");
        input.setFields(List.of(field("date"), field("time"), field("legacy")));

        Schema output = node.mergeSchema(List.of(input), null, new DAG.Options());

        Map<String, Field> fields = output.getFields().stream()
                .collect(Collectors.toMap(Field::getFieldName, Function.identity()));
        assertInstanceOf(TapDate.class, tapType(fields.get("date")));
        TapTime timeType = assertInstanceOf(TapTime.class, tapType(fields.get("time")));
        assertEquals(Boolean.FALSE, timeType.getWithTimeZone());
        TapDateTime legacyType = assertInstanceOf(TapDateTime.class, tapType(fields.get("legacy")));
        assertEquals(3, legacyType.getFraction());
    }

    private static Map<String, String> operation(String field, String operand) {
        return Map.of("id", field, "field", field, "op", "CONVERT", "operand", operand);
    }

    private static Field field(String name) {
        Field field = new Field();
        field.setFieldName(name);
        field.setDataType("varchar");
        return field;
    }

    private static TapType tapType(Field field) {
        return JsonUtil.parseJsonUseJackson(field.getTapType(), TapType.class);
    }
}
