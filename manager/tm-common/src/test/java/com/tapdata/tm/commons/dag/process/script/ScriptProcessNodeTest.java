package com.tapdata.tm.commons.dag.process.script;

import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.Schema;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

class ScriptProcessNodeTest {

    @Test
    void analyseFieldsTerminatesWhenParsedMappingCyclesThroughMissingOutputFields() throws InterruptedException {
        ScriptProcessNode node = new ScriptProcessNode("processor");
        node.setScript("""
                var ret = {};
                ret.a = record.b;
                ret.b = record.c;
                ret.c = record.b;
                return ret;
                """);
        Field field = field("a", "String");
        Schema schema = schema(field);
        TapTable sourceTable = sourceTable("a");

        Throwable thrown = runAnalyseFields(node, schema, sourceTable);

        assertNull(thrown);
        assertEquals("b", field.getOriginalFieldName());
        assertEquals("b", field.getPreviousFieldName());
    }

    private Throwable runAnalyseFields(ScriptProcessNode node, Schema schema, TapTable sourceTable) throws InterruptedException {
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread thread = new Thread(() -> {
            try {
                node.analyseFields(schema, sourceTable);
            } catch (Throwable t) {
                thrown.set(t);
            }
        });
        thread.setDaemon(true);
        thread.start();
        thread.join(500L);

        assertFalse(thread.isAlive(), "analyseFields should terminate when fieldNameMapping contains a cycle");
        return thrown.get();
    }

    private Schema schema(Field field) {
        Schema schema = new Schema();
        schema.setFields(new ArrayList<>(List.of(field)));
        return schema;
    }

    private Field field(String fieldName, String dataType) {
        Field field = new Field();
        field.setFieldName(fieldName);
        field.setDataType(dataType);
        return field;
    }

    private TapTable sourceTable(String fieldName) {
        TapTable table = new TapTable("source");
        table.add(new TapField(fieldName, "String"));
        return table;
    }

    @Test
    void singleTableJsDdlMergeReordersConfiguredNewFieldsToTail() throws Exception {
        com.tapdata.tm.commons.dag.process.JsProcessorNode node = new com.tapdata.tm.commons.dag.process.JsProcessorNode();
        node.setId("js-sync");
        node.setName("JS");
        node.setNewFieldOrder(java.util.Arrays.asList("cdc_create_time", "cdc_update_time", "is_delete"));
        org.springframework.test.util.ReflectionTestUtils.setField(node, "trialRunUnavailable", true);

        Schema prev = new Schema();
        prev.setName("orders");
        prev.setOriginalName("orders");
        prev.setFields(new ArrayList<>(java.util.Arrays.asList(
                fieldWithPos("id", "INT", 1),
                fieldWithPos("amount", "DECIMAL", 2),
                fieldWithPos("cdc_update_time", "DATETIME", 3),
                fieldWithPos("is_delete", "INT", 4),
                fieldWithPos("cdc_create_time", "DATETIME", 5))));
        node.setOutputSchema(prev);

        io.tapdata.entity.event.ddl.table.TapNewFieldEvent ddl =
                new io.tapdata.entity.event.ddl.table.TapNewFieldEvent().field(new TapField("memo", "VARCHAR(64)"));
        ddl.setTableId("orders");
        node.fieldDdlEvent(ddl);

        Schema input = new Schema();
        input.setName("orders");
        input.setOriginalName("orders");
        input.setFields(new ArrayList<>(java.util.Arrays.asList(
                fieldWithPos("id", "INT", 1),
                fieldWithPos("amount", "DECIMAL", 2),
                fieldWithPos("memo", "VARCHAR(64)", 3))));

        Schema merged = node.mergeSchema(java.util.Collections.singletonList(input), null, null);
        assertEquals(
                java.util.Arrays.asList("id", "amount", "memo", "cdc_create_time", "cdc_update_time", "is_delete"),
                merged.getFields().stream().map(Field::getFieldName).collect(java.util.stream.Collectors.toList()));
        assertEquals(
                java.util.Arrays.asList(1, 2, 3, 4, 5, 6),
                merged.getFields().stream().map(Field::getColumnPosition).collect(java.util.stream.Collectors.toList()));
    }

    private Field fieldWithPos(String name, String dataType, int pos) {
        Field f = field(name, dataType);
        f.setOriginalFieldName(name);
        f.setColumnPosition(pos);
        return f;
    }
}
