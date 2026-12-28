package com.tapdata.tm.commons.dag.process;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.util.JsonUtil;
import io.tapdata.entity.schema.type.TapString;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class UnionProcessorNodeTest {

    @Test
    void mergeSchemaHandlesMissingTapTypeOnEitherOrBothSidesWithoutNpe() {
        String validTapType = JsonUtil.toJson(new TapString().bytes(64L));

        Schema left = new Schema();
        left.setFields(new ArrayList<>(List.of(
                field("left_missing", null, "VARCHAR(32)", "VARCHAR(32)", false, true, 1),
                field("right_missing", validTapType, "VARCHAR(64)", "VARCHAR(64)", false, true, 1),
                field("both_missing", "  ", "TEXT", "TEXT", false, true, 1),
                field("null_bytes_str", JsonUtil.toJson(new TapString()), "TEXT", "TEXT", false, false, null)
        )));

        Schema right = new Schema();
        right.setFields(new ArrayList<>(List.of(
                field("LEFT_MISSING", validTapType, "VARCHAR(64)", "VARCHAR(64)", true, false, null),
                field("RIGHT_MISSING", null, "OLD_TYPE", "OLD_TYPE", true, true, 1),
                field("BOTH_MISSING", null, "OLD_TEXT", "OLD_TEXT", true, false, null),
                field("NULL_BYTES_STR", validTapType, "VARCHAR(64)", "VARCHAR(64)", false, false, null)
        )));

        UnionProcessorNode node = new UnionProcessorNode();
        Schema merged = assertDoesNotThrow(() -> node.mergeSchema(List.of(left, right), null, new DAG.Options()));
        Map<String, Field> byName = merged.getFields().stream()
                .collect(Collectors.toMap(Field::getFieldName, Function.identity()));

        Field leftMissing = byName.get("left_missing");
        assertEquals(validTapType, leftMissing.getTapType());
        assertEquals("VARCHAR(64)", leftMissing.getDataType());
        assertEquals("VARCHAR(64)", leftMissing.getDataTypeTemp());
        assertEquals(Boolean.TRUE, leftMissing.getIsNullable());
        assertEquals(Boolean.FALSE, leftMissing.getPrimaryKey());
        assertNull(leftMissing.getPrimaryKeyPosition());

        Field rightMissing = byName.get("right_missing");
        assertEquals(validTapType, rightMissing.getTapType());
        assertEquals("VARCHAR(64)", rightMissing.getDataType());
        assertEquals(Boolean.TRUE, rightMissing.getIsNullable());
        assertEquals(Boolean.TRUE, rightMissing.getPrimaryKey());

        Field bothMissing = byName.get("both_missing");
        assertEquals("TEXT", bothMissing.getDataType());
        assertEquals(Boolean.TRUE, bothMissing.getIsNullable());
        assertEquals(Boolean.FALSE, bothMissing.getPrimaryKey());
        assertNull(bothMissing.getPrimaryKeyPosition());

        Field nullBytes = byName.get("null_bytes_str");
        assertEquals(validTapType, nullBytes.getTapType());
        assertEquals("VARCHAR(64)", nullBytes.getDataType());
    }

    private static Field field(String name, String tapType, String dataType, String dataTypeTemp,
                               Boolean nullable, Boolean pk, Integer pkPos) {
        Field f = new Field();
        f.setFieldName(name);
        f.setTapType(tapType);
        f.setDataType(dataType);
        f.setDataTypeTemp(dataTypeTemp);
        f.setIsNullable(nullable);
        f.setPrimaryKey(pk);
        f.setPrimaryKeyPosition(pkPos);
        return f;
    }
}
