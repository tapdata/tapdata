package com.tapdata.processor;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.FieldProcess;
import com.tapdata.entity.MessageEntity;
import com.tapdata.entity.dataflow.Stage;
import com.tapdata.processor.dataflow.FieldDataFlowProcessor;
import com.tapdata.processor.dataflow.ProcessorContext;
import io.tapdata.entity.codec.filter.FloatingPointTransformMode;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.type.TapDate;
import io.tapdata.entity.schema.type.TapTime;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateValue;
import io.tapdata.entity.schema.value.TapTimeValue;
import io.tapdata.entity.schema.value.TapValue;
import io.tapdata.flow.engine.V2.util.TapCodecUtil;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class FieldProcessTapMetadataTest {

    @Test
    void convertsDateAndTimeThroughSchemaCodecToKeepTapValueMetadata() throws Exception {
        TapTimeValue sourceTime = new TapTimeValue(new DateTime(
                LocalDateTime.of(2024, 2, 29, 3, 4, 5, 123_456_000).atZone(ZoneOffset.ofHoursMinutes(5, 30))));
        sourceTime.setOriginValue("source-time-value");
        sourceTime.setOriginType("source-time-type");
        sourceTime.setTapType(new TapTime().withTimeZone(true).fraction(6));
        Map<String, Object> record = new LinkedHashMap<>();
        record.put("date", "2024-02-29");
        record.put("time", sourceTime.getValue());

        var codecs = TapCodecUtil.createEngineCodecsFilterManger();
        Map<String, TapValue<?, ?>> originalValues = Map.of("time", sourceTime);
        Map<String, TapField> outputFields = new LinkedHashMap<>();
        outputFields.put("date", new TapField("date", "date").tapType(new TapDate()));
        outputFields.put("time", new TapField("time", "time with time zone")
                .tapType(new TapTime().withTimeZone(true).fraction(9)));

        Stage stage = new Stage();
        stage.setOperations(new ArrayList<>(List.of(temporalConversion("date", "DateOnly"),
                temporalConversion("time", "TimeOnly"))));
        FieldDataFlowProcessor processor = new FieldDataFlowProcessor(false, table -> outputFields);
        processor.initialize(new ProcessorContext(null, null, null, null, null, null, null), stage);
        MessageEntity message = new MessageEntity();
        message.setOp(ConnectorConstant.MESSAGE_OPERATION_INSERT);
        message.setAfter(record);

        processor.process(message);
        codecs.transformToTapValueMap(FloatingPointTransformMode.RAW, message.getAfter(), outputFields, originalValues);

        TapDateValue date = assertInstanceOf(TapDateValue.class, message.getAfter().get("date"));
        assertNotNull(date.getValue());
        assertInstanceOf(TapDate.class, date.getTapType());
        assertEquals("date", date.getOriginType());

        TapTimeValue time = assertInstanceOf(TapTimeValue.class, message.getAfter().get("time"));
        TapTime tapTime = assertInstanceOf(TapTime.class, time.getTapType());
        assertEquals(Boolean.TRUE, tapTime.getWithTimeZone());
        assertEquals("source-time-value", time.getOriginValue());
        assertEquals("source-time-type", time.getOriginType());
        assertNotNull(time.getValue().getTimeZone());
        assertEquals(ZoneOffset.ofHoursMinutes(5, 30), time.getValue().zoneOffset());
    }

    private static FieldProcess temporalConversion(String field, String targetType) {
        FieldProcess process = new FieldProcess();
        process.setField(field);
        process.setOp("CONVERT");
        process.setOperand(targetType);
        return process;
    }
}
