package com.tapdata.processor.dataflow;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.FieldProcess;
import com.tapdata.entity.FieldScript;
import com.tapdata.entity.MessageEntity;
import com.tapdata.entity.dataflow.Stage;
import com.tapdata.processor.ScriptUtil;
import com.tapdata.processor.constant.JSEngineEnum;
import io.tapdata.entity.schema.value.DateTime;
import lombok.SneakyThrows;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.internal.verification.Times;
import org.springframework.test.util.ReflectionTestUtils;

import javax.script.Invocable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.*;

public class FieldDataFlowProcessorTest {
    private FieldDataFlowProcessor fieldDataFlowProcessor;
    @BeforeEach
    void beforeEach(){
        fieldDataFlowProcessor = mock(FieldDataFlowProcessor.class);
    }

    @ParameterizedTest
    @CsvSource({
            "2023-02-29, 23:59:59, false, true",
            "2024-02-29, 24:00:00, false, true",
            "2024-02-29, 23:59:59, false, false",
            "2024-02-29, 23:59:59, true, true"
    })
    void propagatesIllegalDatesFromFieldConversions(String date, String time, boolean inputFlag, boolean outputFlag) throws Exception {
        FieldProcess dateConversion = new FieldProcess();
        dateConversion.setField("date");
        dateConversion.setOp("CONVERT");
        dateConversion.setOperand("DateOnly");
        FieldProcess timeConversion = new FieldProcess();
        timeConversion.setField("time");
        timeConversion.setOp("CONVERT");
        timeConversion.setOperand("TimeOnly");
        Stage stage = new Stage();
        stage.setOperations(new ArrayList<>(List.of(dateConversion, timeConversion)));
        FieldDataFlowProcessor processor = new FieldDataFlowProcessor();
        processor.initialize(mock(ProcessorContext.class), stage);
        MessageEntity message = new MessageEntity();
        message.setOp(ConnectorConstant.MESSAGE_OPERATION_UPDATE);
        message.setBefore(new HashMap<>(Map.of("date", date)));
        message.setAfter(new HashMap<>(Map.of("time", time)));
        message.setContainsIllegalDate(inputFlag);

        assertEquals(outputFlag, processor.process(message).isContainsIllegalDate());
    }

    @Test
    void marksIllegalLegacyDateTimeAndKeepsItsTime() throws Exception {
        FieldProcess conversion = new FieldProcess();
        conversion.setField("date");
        conversion.setOp("CONVERT");
        conversion.setOperand("Date");
        Stage stage = new Stage();
        stage.setOperations(new ArrayList<>(List.of(conversion)));
        FieldDataFlowProcessor processor = new FieldDataFlowProcessor();
        processor.initialize(mock(ProcessorContext.class), stage);
        MessageEntity message = new MessageEntity();
        message.setOp(ConnectorConstant.MESSAGE_OPERATION_INSERT);
        message.setAfter(new HashMap<>(Map.of("date", "2023-02-29T12:01:02.123456")));

        MessageEntity result = processor.process(message);

        DateTime date = assertInstanceOf(DateTime.class, result.getAfter().get("date"));
        assertTrue(date.isContainsIllegal());
        assertEquals("2023-02-29 12:01:02.123456", date.getIllegalDate());
        assertTrue(result.isContainsIllegalDate());
    }

    @Nested
    class processTest{
        private MessageEntity message;
        private List<FieldProcess> fieldProcesses;
        @BeforeEach
        void beforeEach() {
            message = mock(MessageEntity.class);
            fieldProcesses = new ArrayList<>();
            ReflectionTestUtils.setField(fieldDataFlowProcessor, "fieldProcesses", fieldProcesses);
        }
        @Test
        @SneakyThrows
        void testSimple(){
            when(message.getOp()).thenReturn("u");
            Map<String, Object> before = mock(HashMap.class);
            Map<String, Object> after = mock(HashMap.class);
            when(message.getBefore()).thenReturn(before);
            when(message.getAfter()).thenReturn(after);
            doNothing().when(fieldDataFlowProcessor).fieldScript(any(MessageEntity.class),any(Map.class),anyString());
            doCallRealMethod().when(fieldDataFlowProcessor).process(message);
            fieldDataFlowProcessor.process(message);
            verify(fieldDataFlowProcessor, new Times(1)).fieldScript(message,before,"before");
            verify(fieldDataFlowProcessor, new Times(1)).fieldScript(message,after,"after");
        }
        @Test
        @SneakyThrows
        void testSimpleWithoutBefore(){
            when(message.getOp()).thenReturn("u");
            Map<String, Object> before = mock(HashMap.class);
            Map<String, Object> after = mock(HashMap.class);
            when(message.getBefore()).thenReturn(null);
            when(message.getAfter()).thenReturn(after);
            doNothing().when(fieldDataFlowProcessor).fieldScript(any(MessageEntity.class),any(Map.class),anyString());
            doCallRealMethod().when(fieldDataFlowProcessor).process(message);
            fieldDataFlowProcessor.process(message);
            verify(fieldDataFlowProcessor, new Times(0)).fieldScript(message,before,"before");
            verify(fieldDataFlowProcessor, new Times(1)).fieldScript(message,after,"after");
        }
        @Test
        @SneakyThrows
        void testSimpleWithoutAfter(){
            when(message.getOp()).thenReturn("u");
            Map<String, Object> before = mock(HashMap.class);
            Map<String, Object> after = mock(HashMap.class);
            when(message.getBefore()).thenReturn(before);
            when(message.getAfter()).thenReturn(null);
            doNothing().when(fieldDataFlowProcessor).fieldScript(any(MessageEntity.class),any(Map.class),anyString());
            doCallRealMethod().when(fieldDataFlowProcessor).process(message);
            fieldDataFlowProcessor.process(message);
            verify(fieldDataFlowProcessor, new Times(1)).fieldScript(message,before,"before");
            verify(fieldDataFlowProcessor, new Times(0)).fieldScript(message,after,"after");
        }
    }
    @Nested
    class fieldScriptTest{
        private MessageEntity message;
        private Map<String, Object> record;
        private String tag;
        private ProcessorContext context;
        private Map<String, Object> processContext;
        private Invocable engine;
        private Logger logger;
        @BeforeEach
        @SneakyThrows
        void beforeEach(){
            message = mock(MessageEntity.class);
            record = mock(HashMap.class);
            tag = null;
            engine = spy(ScriptUtil.getScriptEngine(
                    JSEngineEnum.GRAALVM_JS.getEngineName(),
                    "",
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    true));
            context = mock(ProcessorContext.class);
            ReflectionTestUtils.setField(fieldDataFlowProcessor,"context",context);
            processContext = mock(HashMap.class);
            ReflectionTestUtils.setField(fieldDataFlowProcessor,"processContext",processContext);
            logger = mock(Logger.class);
            ReflectionTestUtils.setField(fieldDataFlowProcessor,"logger",logger);
        }
        @Test
        void testSimple(){
            try (MockedStatic<ScriptUtil> mb = Mockito
                    .mockStatic(ScriptUtil.class)) {
                mb.when(()->ScriptUtil.invokeScript(engine,ScriptUtil.FUNCTION_NAME, message, context.getSourceConn(),
                        context.getTargetConn(), context.getJob(), processContext, logger, tag)).thenReturn(null);
                List<FieldScript> fieldScripts = new ArrayList<>();
                FieldScript fieldScript = new FieldScript();
                fieldScript.setField("doc_id");
                fieldScript.setScript("function process(record) {return record;}");
                fieldScripts.add(fieldScript);
                ReflectionTestUtils.setField(fieldDataFlowProcessor, "fieldScripts", fieldScripts);

                when(fieldDataFlowProcessor.getOrInitEngine(eq("doc_id"), anyString())).thenReturn(engine);
                doCallRealMethod().when(fieldDataFlowProcessor).fieldScript(message,record,tag);
                fieldDataFlowProcessor.fieldScript(message,record,tag);
                mb.verify(() -> ScriptUtil.invokeScript(engine,ScriptUtil.FUNCTION_NAME, message, context.getSourceConn(),
                        context.getTargetConn(), context.getJob(), processContext, logger, tag),new Times(1));
            }
        }
    }
}
