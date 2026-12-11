package io.tapdata.flow.engine.V2.node.hazelcast.processor;

import base.BaseTaskTest;
import com.fasterxml.jackson.core.type.TypeReference;
import com.hazelcast.jet.core.Processor;
import com.tapdata.constant.HazelcastUtil;
import com.tapdata.entity.FieldProcess;
import com.tapdata.entity.MessageEntity;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.TransformToTapValueResult;
import com.tapdata.entity.dataflow.Capitalized;
import com.tapdata.entity.dataflow.Stage;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.entity.task.context.ProcessorBaseContext;
import com.tapdata.processor.FieldProcessor;
import com.tapdata.processor.dataflow.DataFlowProcessor;
import com.tapdata.processor.dataflow.FieldDataFlowProcessor;
import com.tapdata.processor.dataflow.ProcessorContext;
import com.tapdata.processor.dataflow.RowFilterProcessor;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.process.FieldModTypeProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.ProcessorNode;
import com.tapdata.tm.commons.dag.process.RowFilterProcessorNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.MockTaskUtil;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.codec.filter.TapCodecsFilterManagerSchemaEnforced;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.TapLogger;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapDate;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.type.TapTime;
import io.tapdata.entity.schema.type.TapType;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateTimeValue;
import io.tapdata.entity.schema.value.TapDateValue;
import io.tapdata.entity.schema.value.TapTimeValue;
import io.tapdata.entity.schema.value.TapValue;
import io.tapdata.error.TaskProcessorExCode_11;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.node.hazelcast.HazelcastBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.util.TapCodecUtil;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.schema.TapTableMap;
import lombok.SneakyThrows;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.internal.verification.Times;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.File;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * @author samuel
 * @Description
 * @create 2024-07-24 11:27
 **/
@DisplayName("Class HazelcastProcessorNode Test")
class HazelcastProcessorNodeTest extends BaseTaskTest {
	private static final String TAG = HazelcastProcessorNodeTest.class.getSimpleName();
	private HazelcastProcessorNode hazelcastProcessorNode;

	@BeforeEach
	@SneakyThrows
	void setUp() {
		hazelcastProcessorNode = spy(new HazelcastProcessorNode(dataProcessorContext));
	}

	@Test
	void preservesNativeTimeZoneAccordingToOutputSchema() throws Exception {
		FieldModTypeProcessorNode node = new FieldModTypeProcessorNode();
		node.setId("conversion");
		node.setOperations(List.of(timeConversion("zoned"), timeConversion("plain")));
		DataProcessorContext context = mock(DataProcessorContext.class);
		doReturn(node).when(context).getNode();
		when(context.getTaskDto()).thenReturn(new TaskDto());
		TapTableMap<String, TapTable> tables = mock(TapTableMap.class);
		TapTable table = new TapTable("conversion");
		table.add(new TapField("zoned", "time with time zone").tapType(new TapTime().withTimeZone(true)));
		table.add(new TapField("plain", "time").tapType(new TapTime().withTimeZone(false)));
		when(tables.get("conversion")).thenReturn(table);
		when(context.getTapTableMap()).thenReturn(tables);
		Stage stage = new Stage();
		FieldDataFlowProcessor processor = assertInstanceOf(FieldDataFlowProcessor.class,
				new HazelcastProcessorNode(context).createDataFlowProcessor(node, stage));
		processor.initialize(mock(ProcessorContext.class), stage);
		DateTime sourceTime = new DateTime(LocalDateTime.of(2024, 2, 29, 3, 4, 5, 123_456_000)
				.atZone(ZoneOffset.ofHoursMinutes(5, 30)));
		MessageEntity input = new MessageEntity();
		input.setOp("u");
		input.setTableName("source");
		input.setBefore(new HashMap<>(Map.of("zoned", sourceTime)));
		input.setAfter(new HashMap<>(Map.of("zoned", sourceTime, "plain", sourceTime)));

		MessageEntity output = processor.process(input);

		DateTime before = assertInstanceOf(DateTime.class, output.getBefore().get("zoned"));
		DateTime after = assertInstanceOf(DateTime.class, output.getAfter().get("zoned"));
		assertSame(sourceTime, before);
		assertSame(sourceTime, after);
		assertEquals(ZoneOffset.ofHoursMinutes(5, 30), after.zoneOffset());
		assertEquals(123_456_000, after.getNano());
		DateTime plain = assertInstanceOf(DateTime.class, output.getAfter().get("plain"));
		assertNull(plain.getTimeZone());
		assertEquals(sourceTime.toLocalDateTime().toLocalTime(), plain.toLocalDateTime().toLocalTime());

	}

	private static FieldProcessorNode.Operation timeConversion(String field) {
		FieldProcessorNode.Operation operation = new FieldProcessorNode.Operation();
		operation.setField(field);
		operation.setOp("CONVERT");
		operation.setOperand("TimeOnly");
		return operation;
	}

	@Test
	void usesOutputSchemaCodecForTemporalValues() throws Exception {
		FieldModTypeProcessorNode node = new FieldModTypeProcessorNode();
		node.setId("conversion");
		node.setOperations(List.of(conversion("date", "DateOnly"), conversion("time", "TimeOnly"), conversion("legacy", "Date")));
		DataProcessorContext context = mock(DataProcessorContext.class);
		doReturn(node).when(context).getNode();
		when(context.getTaskDto()).thenReturn(new TaskDto());
		TapTableMap<String, TapTable> tables = mock(TapTableMap.class);
		TapTable table = new TapTable("conversion");
		TapDate dateTapType = new TapDate();
		TapTime timeTapType = new TapTime();
		TapDateTime legacyTapType = new TapDateTime();
		table.add(new TapField("date", "date").tapType(dateTapType));
		table.add(new TapField("time", "time").tapType(timeTapType));
		table.add(new TapField("legacy", "datetime").tapType(legacyTapType));
		when(tables.get("conversion")).thenReturn(table);
		when(context.getTapTableMap()).thenReturn(tables);
		HazelcastProcessorNode processorNode = new HazelcastProcessorNode(context);
		ReflectionTestUtils.setField(processorNode, "codecsFilterManager", TapCodecUtil.createEngineCodecsFilterManger());

		DateTime date = new DateTime("2026-12-08", DateTime.DATE_TYPE);
		DateTime time = new DateTime("12:34:56.123456", DateTime.TIME_TYPE);
		DateTime legacy = new DateTime("2026-12-08 12:34:56", DateTime.DATETIME_TYPE);
		TapUpdateRecordEvent record = TapUpdateRecordEvent.create();
		record.setBefore(new LinkedHashMap<>(Map.of("date", date, "time", time, "legacy", legacy)));
		record.setAfter(new LinkedHashMap<>(Map.of("date", date, "time", time, "legacy", legacy)));
		TapdataEvent event = new TapdataEvent();
		event.setTapEvent(record);
		TapDateTimeValue originalDate = new TapDateTimeValue(date);
		originalDate.setOriginValue("source-date");
		originalDate.setOriginType("DATE");
		TapDateTimeValue originalTime = new TapDateTimeValue(time);
		originalTime.setOriginValue("source-time");
		originalTime.setOriginType("TIME");
		TapDateTimeValue originalLegacy = new TapDateTimeValue(legacy);
		originalLegacy.setOriginValue("source-datetime");
		originalLegacy.setOriginType("DATETIME");
		Map<String, io.tapdata.entity.schema.value.TapValue<?, ?>> originals = Map.of(
				"date", originalDate, "time", originalTime, "legacy", originalLegacy);
		HazelcastBaseNode.TapValueTransform transform = HazelcastBaseNode.TapValueTransform.create()
				.before(originals).after(originals);

		ReflectionTestUtils.invokeMethod(processorNode, "transformToTapValue", event, tables, "conversion", transform);

		assertTemporalTapValue(record.getBefore().get("date"), TapDateValue.class, date,
				dateTapType, "source-date", "DATE");
		assertTemporalTapValue(record.getAfter().get("date"), TapDateValue.class, date,
				dateTapType, "source-date", "DATE");
		assertTemporalTapValue(record.getBefore().get("time"), TapTimeValue.class, time,
				timeTapType, "source-time", "TIME");
		assertTemporalTapValue(record.getAfter().get("time"), TapTimeValue.class, time,
				timeTapType, "source-time", "TIME");
		assertTemporalTapValue(record.getBefore().get("legacy"), TapDateTimeValue.class, legacy,
				legacyTapType, "source-datetime", "DATETIME");
		assertTemporalTapValue(record.getAfter().get("legacy"), TapDateTimeValue.class, legacy,
				legacyTapType, "source-datetime", "DATETIME");
	}

	private static <T extends TapValue<DateTime, ?>> void assertTemporalTapValue(
			Object actual, Class<T> valueClass, DateTime expectedValue, TapType expectedType,
			Object expectedOriginValue, String expectedOriginType) {
		T value = assertInstanceOf(valueClass, actual);
		assertSame(expectedValue, value.getValue());
		assertSame(expectedType, value.getTapType());
		assertEquals(expectedOriginValue, value.getOriginValue());
		assertEquals(expectedOriginType, value.getOriginType());
	}

	private static FieldProcessorNode.Operation conversion(String field, String type) {
		FieldProcessorNode.Operation operation = new FieldProcessorNode.Operation();
		operation.setField(field);
		operation.setOp("CONVERT");
		operation.setOperand(type);
		return operation;
	}

	@Test
	void copiesProcessedIllegalDateFlagForTargetPolicy() {
		doReturn(new FieldRenameProcessorNode()).when(hazelcastProcessorNode).getNode();
		doReturn(null).when(hazelcastProcessorNode).getProcessResult("source");
		DataFlowProcessor processor = mock(DataFlowProcessor.class);
		ReflectionTestUtils.setField(hazelcastProcessorNode, "dataFlowProcessor", processor);
		DateTime illegalDate = new DateTime("2023-02-29", DateTime.DATE_TYPE);
		DateTime illegalTime = new DateTime("24-00-00", DateTime.TIME_TYPE);
		MessageEntity processed = new MessageEntity();
		processed.setTableName("source");
		processed.setBefore(new HashMap<>(Map.of("date", new TapDateValue(illegalDate))));
		processed.setAfter(new HashMap<>(Map.of("time", new TapTimeValue(illegalTime))));
		processed.setContainsIllegalDate(true);
		when(processor.process(anyList())).thenReturn(List.of(processed));
		TapUpdateRecordEvent input = TapUpdateRecordEvent.create();
		input.setBefore(new HashMap<>(Map.of("date", "2023-02-29")));
		input.setAfter(new HashMap<>(Map.of("time", "24:00:00")));
		TapdataEvent event = new TapdataEvent();
		event.setTapEvent(input);

		hazelcastProcessorNode.tryProcess(event, (result, schema) -> {});

		TapUpdateRecordEvent output = assertInstanceOf(TapUpdateRecordEvent.class, event.getTapEvent());
		assertTrue(output.getContainsIllegalDate());
		assertFalse(input.getContainsIllegalDate());
		HazelcastTargetPdkBaseNode target = mock(HazelcastTargetPdkBaseNode.class, CALLS_REAL_METHODS);
		ReflectionTestUtils.setField(target, "illegalDateAcceptable", true);
		ReflectionTestUtils.invokeMethod(target, "replaceIllegalDateWithNullIfNeed", output);
		assertSame(illegalDate, assertInstanceOf(TapDateValue.class, output.getBefore().get("date")).getValue());
		assertSame(illegalTime, assertInstanceOf(TapTimeValue.class, output.getAfter().get("time")).getValue());

		ReflectionTestUtils.setField(target, "illegalDateAcceptable", false);
		ReflectionTestUtils.invokeMethod(target, "replaceIllegalDateWithNullIfNeed", output);
		assertNull(output.getBefore().get("date"));
		assertNull(output.getAfter().get("time"));
	}

	@Nested
	@DisplayName("Method tryProcess test")
	class tryProcessTest {
		@BeforeEach
		@SneakyThrows
		void setUp() {
			taskDto = MockTaskUtil.setUpTaskDtoByJsonFile(String.join(File.separator, TAG, "tryProcessTest1.json"));
			FieldProcessorNode fieldProcessorNode = (FieldProcessorNode) taskDto.getDag().getNodes().stream().filter(node -> node instanceof FieldProcessorNode).findFirst().orElse(null);
			setupContext(fieldProcessorNode);
			hazelcastProcessorNode = spy(new HazelcastProcessorNode(dataProcessorContext));
			setBaseProperty(hazelcastProcessorNode);
			Processor.Context context = mock(Processor.Context.class);
			hazelcastProcessorNode.doInit(context);
		}

		@Test
		@DisplayName("test rename all fields")
		void test1() {
			TapdataEvent tapdataEvent = new TapdataEvent();
			TapInsertRecordEvent tapInsertRecordEvent = TapInsertRecordEvent.create().init();
			List<?> data = json2Pojo(String.join(File.separator, "task", "json", TAG, "tryProcessTest1_data.json"), new TypeReference<List<?>>() {
			});
			tapInsertRecordEvent.setAfter((Map<String, Object>) data.get(0));
			tapdataEvent.setTapEvent(tapInsertRecordEvent);

			hazelcastProcessorNode.tryProcess(tapdataEvent, (event, processResult) -> assertEquals(data.get(1), (((TapInsertRecordEvent) event.getTapEvent()).getAfter())));
		}

		@Test
		@DisplayName("test update event contains remove field")
		void test2() {
			TapdataEvent tapdataEvent = new TapdataEvent();
			TapUpdateRecordEvent tapUpdateRecordEvent = TapUpdateRecordEvent.create().init();
			ArrayList<String> removedFields = new ArrayList<>();
			tapUpdateRecordEvent.setRemovedFields(removedFields);
			List<?> data = json2Pojo(String.join(File.separator, "task", "json", TAG, "tryProcessTest1_data.json"), new TypeReference<List<?>>() {
			});
			tapUpdateRecordEvent.setAfter((Map<String, Object>) data.get(0));
			tapdataEvent.setTapEvent(tapUpdateRecordEvent);

			hazelcastProcessorNode.tryProcess(tapdataEvent, (event, processResult) -> assertEquals(data.get(1), (((TapUpdateRecordEvent) event.getTapEvent()).getAfter())));
			assertEquals(removedFields, ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getRemovedFields());
		}

		@Test
		void test3(){
			RowFilterProcessorNode rowFilterProcessor=new RowFilterProcessorNode();
			rowFilterProcessor.setAction("test action");
			rowFilterProcessor.setExpression("test expression");
			ReflectionTestUtils.setField(dataProcessorContext, "node", rowFilterProcessor);
			doCallRealMethod().when(dataProcessorContext).getNode();
			doReturn(rowFilterProcessor).when(hazelcastProcessorNode).getNode();
			try(MockedStatic<HazelcastUtil> hazelcastUtilMockedStatic = mockStatic(HazelcastUtil.class);){
				Stage stage=new Stage();
				hazelcastUtilMockedStatic.when(() -> {
					HazelcastUtil.node2CommonStage(rowFilterProcessor);
				}).thenReturn(stage);
				try{
					hazelcastProcessorNode.initDataFlowProcessor();
				}catch (TapCodeException e){
					assertEquals(TaskProcessorExCode_11.INIT_DATA_FLOW_PROCESSOR_FAILED,e.getCode());
				}
			}
		}
	}

	@Nested
	@DisplayName("Method handleTransformToTapValueResult test")
	class handleTransformToTapValueResultTest {
		@BeforeEach
		void setUp() {
			dataProcessorContext = mock(DataProcessorContext.class);
			hazelcastProcessorNode = assertDoesNotThrow(() -> spy(new HazelcastProcessorNode(dataProcessorContext)));
		}

		@Test
		@DisplayName("test all fields rename, only have before transform result")
		void test1() {
			FieldRenameProcessorNode fieldRenameProcessorNode = new FieldRenameProcessorNode();
			ReflectionTestUtils.setField(hazelcastProcessorNode, "fieldsNameTransformMap", new HashMap<>());
			ReflectionTestUtils.setField(hazelcastProcessorNode, "fieldRenameProcessorNode", fieldRenameProcessorNode);
			ReflectionTestUtils.setField(hazelcastProcessorNode, "capitalized", Capitalized.UPPER);
			when(dataProcessorContext.getNode()).thenReturn((Node) fieldRenameProcessorNode);

			TapdataEvent tapdataEvent = new TapdataEvent();
			TransformToTapValueResult transformToTapValueResult = TransformToTapValueResult.create()
					.beforeTransformedToTapValueFieldNames(new HashSet<String>() {{
						add("created");
					}});
			tapdataEvent.setTransformToTapValueResult(transformToTapValueResult);

			hazelcastProcessorNode.handleTransformToTapValueResult(tapdataEvent);

			Set<String> expect = new HashSet<String>() {{
				add("CREATED");
			}};
			assertEquals(expect, tapdataEvent.getTransformToTapValueResult().getBeforeTransformedToTapValueFieldNames());
		}

		@Test
		@DisplayName("test all fields rename, only have after transform result")
		void test2() {
			FieldRenameProcessorNode fieldRenameProcessorNode = new FieldRenameProcessorNode();
			ReflectionTestUtils.setField(hazelcastProcessorNode, "fieldsNameTransformMap", new HashMap<>());
			ReflectionTestUtils.setField(hazelcastProcessorNode, "fieldRenameProcessorNode", fieldRenameProcessorNode);
			ReflectionTestUtils.setField(hazelcastProcessorNode, "capitalized", Capitalized.UPPER);
			when(dataProcessorContext.getNode()).thenReturn((Node) fieldRenameProcessorNode);

			TapdataEvent tapdataEvent = new TapdataEvent();
			TransformToTapValueResult transformToTapValueResult = TransformToTapValueResult.create()
					.afterTransformedToTapValueFieldNames(new HashSet<String>() {{
						add("created");
					}});
			tapdataEvent.setTransformToTapValueResult(transformToTapValueResult);

			hazelcastProcessorNode.handleTransformToTapValueResult(tapdataEvent);

			Set<String> expect = new HashSet<String>() {{
				add("CREATED");
			}};
			assertEquals(expect, tapdataEvent.getTransformToTapValueResult().getAfterTransformedToTapValueFieldNames());
		}

		@Test
		@DisplayName("test create, rename, remove specify fields")
		void test3() {
			FieldProcessorNode.Operation create = new FieldProcessorNode.Operation();
			create.setOp("CREATE");
			create.setField("field_create");
			FieldProcessorNode.Operation rename = new FieldProcessorNode.Operation();
			rename.setOp("RENAME");
			rename.setField("field_old");
			rename.setOperand("field_new");
			FieldProcessorNode.Operation remove = new FieldProcessorNode.Operation();
			remove.setOp("REMOVE");
			remove.setField("field_remove");
			FieldProcessorNode.Operation revert = new FieldProcessorNode.Operation();
			revert.setOp("REMOVE");
			revert.setOperand("false");
			revert.setField("field_revert");
			List<FieldProcessorNode.Operation> operations = new ArrayList<>();
			operations.add(create);
			operations.add(rename);
			operations.add(remove);
			operations.add(revert);

			FieldProcessorNode fieldProcessorNode = new FieldProcessorNode();
			fieldProcessorNode.setOperations(operations);
			when(dataProcessorContext.getNode()).thenReturn((Node) fieldProcessorNode);

			TapdataEvent tapdataEvent = new TapdataEvent();
			TransformToTapValueResult transformToTapValueResult = TransformToTapValueResult.create()
					.beforeTransformedToTapValueFieldNames(new HashSet<String>() {{
						add("field_old");
						add("field_remove");
						add("field_revert");
					}}).afterTransformedToTapValueFieldNames(new HashSet<String>() {{
						add("field_old");
						add("field_remove");
						add("field_revert");
					}});
			tapdataEvent.setTransformToTapValueResult(transformToTapValueResult);

			hazelcastProcessorNode.handleTransformToTapValueResult(tapdataEvent);

			Set<String> expect = new HashSet<String>() {{
				add("field_create");
				add("field_new");
				add("field_revert");
			}};

			assertEquals(expect, tapdataEvent.getTransformToTapValueResult().getBeforeTransformedToTapValueFieldNames());
			assertEquals(expect, tapdataEvent.getTransformToTapValueResult().getAfterTransformedToTapValueFieldNames());
		}

		@Test
		@DisplayName("test transform result is null or empty")
		void test4() {
			TapdataEvent tapdataEvent = new TapdataEvent();

			hazelcastProcessorNode.handleTransformToTapValueResult(tapdataEvent);
			assertNull(tapdataEvent.getTransformToTapValueResult());

			tapdataEvent.setTransformToTapValueResult(TransformToTapValueResult.create());

			hazelcastProcessorNode.handleTransformToTapValueResult(tapdataEvent);
			assertTrue(tapdataEvent.getTransformToTapValueResult().isEmpty());
		}

		@Test
		@DisplayName("test rename when transform result not contains this field")
		void test5() {
			FieldProcessorNode.Operation rename = new FieldProcessorNode.Operation();
			rename.setOp("RENAME");
			rename.setField("field_old");
			rename.setOperand("field_new");
			List<FieldProcessorNode.Operation> operations = new ArrayList<>();
			operations.add(rename);

			FieldProcessorNode fieldProcessorNode = new FieldProcessorNode();
			fieldProcessorNode.setOperations(operations);
			when(dataProcessorContext.getNode()).thenReturn((Node) fieldProcessorNode);

			TapdataEvent tapdataEvent = new TapdataEvent();
			TransformToTapValueResult transformToTapValueResult = TransformToTapValueResult.create()
					.beforeTransformedToTapValueFieldNames(new HashSet<String>() {{
						add("field_remove");
					}}).afterTransformedToTapValueFieldNames(new HashSet<String>() {{
						add("field_remove");
					}});
			tapdataEvent.setTransformToTapValueResult(transformToTapValueResult);

			hazelcastProcessorNode.handleTransformToTapValueResult(tapdataEvent);

			Set<String> expect = new HashSet<String>() {{
				add("field_remove");
			}};

			assertEquals(expect, tapdataEvent.getTransformToTapValueResult().getBeforeTransformedToTapValueFieldNames());
			assertEquals(expect, tapdataEvent.getTransformToTapValueResult().getAfterTransformedToTapValueFieldNames());
		}

		@Test
		@DisplayName("CDC 更新事件没有源 codec 标记时保持默认全字段解码路径")
		void doesNotCreatePartialCodecMarkersForCdcUpdateWithoutSourceResult() {
			FieldModTypeProcessorNode node = new FieldModTypeProcessorNode();
			node.setOperations(List.of(conversion("date", "DateOnly")));
			when(dataProcessorContext.getNode()).thenReturn((Node) node);
			Map<String, Object> before = new HashMap<>();
			before.put("date", new TapDateValue(new DateTime(LocalDateTime.of(2024, 2, 29, 0, 0))));
			before.put("name", new TapDateTimeValue(new DateTime(LocalDateTime.of(2024, 2, 29, 9, 5, 1))));
			Map<String, Object> after = new HashMap<>();
			after.put("date", new TapDateValue(new DateTime(LocalDateTime.of(2024, 3, 1, 0, 0))));
			after.put("name", new TapDateTimeValue(new DateTime(LocalDateTime.of(2024, 3, 1, 9, 5, 1))));
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(TapUpdateRecordEvent.create().before(before).after(after));

			hazelcastProcessorNode.handleTransformToTapValueResult(tapdataEvent);

			assertNull(tapdataEvent.getTransformToTapValueResult());
		}

		@Test
		@DisplayName("源 codec 结果为空时登记 temporal CONVERT 字段，目标仍解码转换值")
		void registersTemporalConversionInEmptySourceResult() {
			FieldModTypeProcessorNode node = new FieldModTypeProcessorNode();
			node.setOperations(List.of(conversion("date", "DateOnly")));
			when(dataProcessorContext.getNode()).thenReturn((Node) node);
			TapInsertRecordEvent insert = TapInsertRecordEvent.create().after(new LinkedHashMap<>(Map.of(
					"date", new TapDateValue(new DateTime(LocalDateTime.of(2026, 12, 8, 0, 0))),
					"name", "value")));
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(insert);
			TransformToTapValueResult sourceResult = TransformToTapValueResult.create();
			tapdataEvent.setTransformToTapValueResult(sourceResult);

			hazelcastProcessorNode.handleTransformToTapValueResult(tapdataEvent);

			assertSame(sourceResult, tapdataEvent.getTransformToTapValueResult());
			assertEquals(Set.of("date"), sourceResult.getBeforeTransformedToTapValueFieldNames());
			assertEquals(Set.of("date"), sourceResult.getAfterTransformedToTapValueFieldNames());
			TapTable table = new TapTable("table");
			table.add(new TapField("date", "date").tapType(new TapDate()));
			TapCodecsRegistry registry = TapCodecsRegistry.create()
					.registerFromTapValue(TapDateValue.class, value -> value.getValue().toLocalDateTime().toLocalDate());
			TapCodecsFilterManagerSchemaEnforced codecs = new TapCodecsFilterManagerSchemaEnforced(registry);
			Map<String, Object> after = insert.getAfter();
			codecs.transformFromTapValueMap(after, table.getNameFieldMap(), table.getNameFieldMap(),
					sourceResult.getAfterTransformedToTapValueFieldNames());
			assertInstanceOf(java.time.LocalDate.class, after.get("date"));
			assertEquals("value", after.get("name"));
		}

		@Test
		@DisplayName("源 codec 结果为空且没有 temporal CONVERT 时保持原结果")
		void keepsEmptySourceResultWithoutTemporalConversion() {
			FieldModTypeProcessorNode node = new FieldModTypeProcessorNode();
			node.setOperations(List.of(conversion("name", "String")));
			when(dataProcessorContext.getNode()).thenReturn((Node) node);
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(TapUpdateRecordEvent.create());
			TransformToTapValueResult sourceResult = TransformToTapValueResult.create();
			tapdataEvent.setTransformToTapValueResult(sourceResult);

			hazelcastProcessorNode.handleTransformToTapValueResult(tapdataEvent);

			assertSame(sourceResult, tapdataEvent.getTransformToTapValueResult());
			assertTrue(sourceResult.isEmpty());
		}

		@Test
		@DisplayName("保留旧 Date 的源 codec 标记，并让目标 codec 解码 DateOnly/TimeOnly before/after")
		void keepsLegacyMarkersAndEnablesTargetCodecsForTemporalConversions() {
			FieldModTypeProcessorNode node = new FieldModTypeProcessorNode();
			node.setOperations(List.of(conversion("date", "DateOnly"), conversion("time", "TimeOnly"), conversion("legacy", "Date")));
			when(dataProcessorContext.getNode()).thenReturn((Node) node);
			TapDate dateType = new TapDate();
			TapTime timeType = new TapTime();
			TapDateTime legacyType = new TapDateTime();
			TapTable table = new TapTable("table");
			table.add(new TapField("date", "date").tapType(dateType));
			table.add(new TapField("time", "time").tapType(timeType));
			table.add(new TapField("legacy", "datetime").tapType(legacyType));
			DateTime date = new DateTime(LocalDateTime.of(2024, 2, 29, 0, 0));
			DateTime time = new DateTime(LocalDateTime.of(1970, 1, 1, 9, 5, 1));
			DateTime legacy = new DateTime(LocalDateTime.of(2024, 2, 29, 9, 5, 1));
			Map<String, Object> before = new LinkedHashMap<>(Map.of(
					"date", new TapDateValue(date), "time", new TapTimeValue(time), "legacy", new TapDateTimeValue(legacy)));
			Map<String, Object> after = new LinkedHashMap<>(before);
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(TapUpdateRecordEvent.create().before(before).after(after));
			tapdataEvent.setTransformToTapValueResult(TransformToTapValueResult.create()
					.beforeTransformedToTapValueFieldNames(new HashSet<>(Set.of("legacy")))
					.afterTransformedToTapValueFieldNames(new HashSet<>(Set.of("legacy"))));

			hazelcastProcessorNode.handleTransformToTapValueResult(tapdataEvent);

			Set<String> expected = Set.of("date", "time", "legacy");
			assertEquals(expected, tapdataEvent.getTransformToTapValueResult().getBeforeTransformedToTapValueFieldNames());
			assertEquals(expected, tapdataEvent.getTransformToTapValueResult().getAfterTransformedToTapValueFieldNames());
			TapCodecsRegistry registry = TapCodecsRegistry.create()
					.registerFromTapValue(TapDateValue.class, value -> value.getValue().toLocalDateTime().toLocalDate())
					.registerFromTapValue(TapTimeValue.class, value -> value.getValue().toLocalDateTime().toLocalTime())
					.registerFromTapValue(TapDateTimeValue.class, value -> value.getValue().toLocalDateTime());
			TapCodecsFilterManagerSchemaEnforced codecs = new TapCodecsFilterManagerSchemaEnforced(registry);
			codecs.transformFromTapValueMap(before, table.getNameFieldMap(), table.getNameFieldMap(),
					tapdataEvent.getTransformToTapValueResult().getBeforeTransformedToTapValueFieldNames());
			codecs.transformFromTapValueMap(after, table.getNameFieldMap(), table.getNameFieldMap(),
					tapdataEvent.getTransformToTapValueResult().getAfterTransformedToTapValueFieldNames());
			assertInstanceOf(java.time.LocalDate.class, before.get("date"));
			assertInstanceOf(java.time.LocalTime.class, before.get("time"));
			assertInstanceOf(LocalDateTime.class, before.get("legacy"));
			assertInstanceOf(java.time.LocalDate.class, after.get("date"));
			assertInstanceOf(java.time.LocalTime.class, after.get("time"));
			assertInstanceOf(LocalDateTime.class, after.get("legacy"));
		}
	}

	@Nested
	@DisplayName("Method handleRemoveFields test")
	class handleRemoveFieldsTest {

		private FieldRenameProcessorNode fieldRenameProcessorNode;

		@BeforeEach
		void setUp() {
			fieldRenameProcessorNode = new FieldRenameProcessorNode();
		}

		@Test
		@DisplayName("test main process")
		void test1() {
			List<String> removeFields = new ArrayList<String>() {{
				add("field1");
				add("field2");
			}};
			TapInsertRecordEvent tapInsertRecordEvent = TapInsertRecordEvent.create().removedFields(removeFields);
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapInsertRecordEvent);
			List<FieldProcessorNode.Operation> operations = new ArrayList<>();
			operations.add(new FieldProcessorNode.Operation(){{
				setOp("REMOVE");
				setField("FIELD1");
			}});
			operations.add(new FieldProcessorNode.Operation(){{
				setOp("RENAME");
				setField("FIELD2");
				setOperand("FIELD3");
			}});
			operations.add(new FieldProcessorNode.Operation(){{
				setOp("CREATE");
				setField("FIELD4");
			}});
			fieldRenameProcessorNode.setFieldsNameTransform(Capitalized.UPPER.getValue());
			fieldRenameProcessorNode.setOperations(operations);
			ReflectionTestUtils.setField(hazelcastProcessorNode, "fieldRenameProcessorNode", fieldRenameProcessorNode);
			ReflectionTestUtils.setField(hazelcastProcessorNode, "capitalized", Capitalized.UPPER);
			ReflectionTestUtils.setField(hazelcastProcessorNode, "fieldsNameTransformMap", new HashMap<>());
			doReturn(fieldRenameProcessorNode).when(hazelcastProcessorNode).getNode();

			hazelcastProcessorNode.handleRemoveFields(tapdataEvent);

			List<String> result = ((TapInsertRecordEvent) tapdataEvent.getTapEvent()).getRemovedFields();
			assertEquals(1, result.size());
			assertEquals("FIELD3", result.get(0));
		}

		@Test
		@DisplayName("test remove fields is empty")
		void test2() {
			TapInsertRecordEvent tapInsertRecordEvent = TapInsertRecordEvent.create().removedFields(new ArrayList<>());
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapInsertRecordEvent);
			List<FieldProcessorNode.Operation> operations = new ArrayList<>();
			operations.add(new FieldProcessorNode.Operation(){{
				setOp("REMOVE");
				setField("FIELD1");
			}});
			operations.add(new FieldProcessorNode.Operation(){{
				setOp("RENAME");
				setField("FIELD2");
				setOperand("FIELD3");
			}});
			fieldRenameProcessorNode.setFieldsNameTransform(Capitalized.UPPER.getValue());
			fieldRenameProcessorNode.setOperations(operations);
			ReflectionTestUtils.setField(hazelcastProcessorNode, "fieldRenameProcessorNode", fieldRenameProcessorNode);
			ReflectionTestUtils.setField(hazelcastProcessorNode, "capitalized", Capitalized.UPPER);
			ReflectionTestUtils.setField(hazelcastProcessorNode, "fieldsNameTransformMap", new HashMap<>());
			doReturn(fieldRenameProcessorNode).when(hazelcastProcessorNode).getNode();

			hazelcastProcessorNode.handleRemoveFields(tapdataEvent);

			List<String> result = ((TapInsertRecordEvent) tapdataEvent.getTapEvent()).getRemovedFields();
			assertTrue(result.isEmpty());
		}

		@Test
		@DisplayName("test operations is emtpy")
		void test3() {
			List<String> removeFields = new ArrayList<String>() {{
				add("field1");
				add("field2");
			}};
			TapInsertRecordEvent tapInsertRecordEvent = TapInsertRecordEvent.create().removedFields(removeFields);
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapInsertRecordEvent);
			List<FieldProcessorNode.Operation> operations = new ArrayList<>();
			fieldRenameProcessorNode.setFieldsNameTransform(Capitalized.UPPER.getValue());
			fieldRenameProcessorNode.setOperations(operations);
			ReflectionTestUtils.setField(hazelcastProcessorNode, "fieldRenameProcessorNode", fieldRenameProcessorNode);
			ReflectionTestUtils.setField(hazelcastProcessorNode, "capitalized", Capitalized.UPPER);
			ReflectionTestUtils.setField(hazelcastProcessorNode, "fieldsNameTransformMap", new HashMap<>());
			doReturn(fieldRenameProcessorNode).when(hazelcastProcessorNode).getNode();

			hazelcastProcessorNode.handleRemoveFields(tapdataEvent);

			List<String> result = ((TapInsertRecordEvent) tapdataEvent.getTapEvent()).getRemovedFields();
			assertEquals(2, result.size());
			assertTrue(result.contains("FIELD1"));
			assertTrue(result.contains("FIELD2"));
		}
	}
	@Nested
	class initDataFlowProcessorTest{
		@Test
		void testInitDataFlowProcessorSimple() {
			hazelcastProcessorNode = mock(HazelcastProcessorNode.class);
			processorBaseContext = mock(DataProcessorContext.class);
			mockObsLogger = mock(ObsLogger.class);
			ReflectionTestUtils.setField(hazelcastProcessorNode, "processorBaseContext", processorBaseContext);
			ReflectionTestUtils.setField(hazelcastProcessorNode, "clientMongoOperator", mockClientMongoOperator);
			ReflectionTestUtils.setField(hazelcastProcessorNode, "obsLogger", mockObsLogger);
			Node node = mock(RowFilterProcessorNode.class);
			when(processorBaseContext.getNode()).thenReturn(node);
			when(node.getType()).thenReturn("row_filter_processor");
			Stage stage = mock(Stage.class);
			DataFlowProcessor dataFlowProcessor = mock(RowFilterProcessor.class);
			try (MockedStatic<HazelcastUtil> mb = Mockito
					.mockStatic(HazelcastUtil.class)) {
				mb.when(()->HazelcastUtil.node2CommonStage(node)).thenReturn(stage);
				when(hazelcastProcessorNode.createDataFlowProcessor(node, stage)).thenReturn(dataFlowProcessor);
				TaskDto task = mock(TaskDto.class);
				when(processorBaseContext.getTaskDto()).thenReturn(task);
				when(task.getId()).thenReturn(mock(ObjectId.class));
				doCallRealMethod().when(hazelcastProcessorNode).initDataFlowProcessor();
				hazelcastProcessorNode.initDataFlowProcessor();
				verify(dataFlowProcessor, new Times(1)).logListener(any());
			}
		}
	}
	@Nested
	class needTransformValueTest {
		private ProcessorBaseContext processorBaseContext;
		private Node node;
		@BeforeEach
		void beforeEach() {
			processorBaseContext = mock(ProcessorBaseContext.class);
			ReflectionTestUtils.setField(hazelcastProcessorNode, "processorBaseContext", processorBaseContext);
			node = mock(ProcessorNode.class);
			when(processorBaseContext.getNode()).thenReturn(node);
		}
		@Test
		@DisplayName("test for node type is field_mod_type_processor")
		void test1() {
			when(node.getType()).thenReturn("field_mod_type_processor");
			doCallRealMethod().when(hazelcastProcessorNode).needTransformValue();
			boolean actual = hazelcastProcessorNode.needTransformValue();
			assertTrue(actual);
		}
		@Test
		@DisplayName("test for other node type")
		void test2() {
			when(node.getType()).thenReturn("field_rename_processor");
			doCallRealMethod().when(hazelcastProcessorNode).needTransformValue();
			boolean actual = hazelcastProcessorNode.needTransformValue();
			assertFalse(actual);
		}
		@Test
		@DisplayName("test for node type is row_filter_processor")
		void test3() {
			when(node.getType()).thenReturn("row_filter_processor");
			doCallRealMethod().when(hazelcastProcessorNode).needTransformValue();
			boolean actual = hazelcastProcessorNode.needTransformValue();
			assertTrue(actual);
		}
	}

	@Nested
	class createDataFlowProcessorTest {
		private ProcessorBaseContext processorBaseContext;
		private Node node;
		private Stage stage;
		@BeforeEach
		void beforeEach() {
			processorBaseContext = mock(ProcessorBaseContext.class);
			ReflectionTestUtils.setField(hazelcastProcessorNode, "processorBaseContext", processorBaseContext);
			node = mock(ProcessorNode.class);
			stage = spy(Stage.class);
		}
		@Test
		@DisplayName("test for node type is FIELD_RENAME_PROCESSOR")
		void test1() {
			Capitalized capitalized = Capitalized.UPPER;
			ReflectionTestUtils.setField(hazelcastProcessorNode, "capitalized", capitalized);
			node = mock(FieldRenameProcessorNode.class);
			when(node.getType()).thenReturn("field_rename_processor");
			FieldProcessorNode fieldProcessor = (FieldProcessorNode) node;
			List<FieldProcessorNode.Operation> operations = new ArrayList<>();
			FieldProcessorNode.Operation operation = new FieldProcessorNode.Operation();
			operation.setField("test");
			operation.setOp("RENAME");
			operation.setOperand("test1");
			operations.add(operation);
			when(fieldProcessor.getOperations()).thenReturn(operations);
			doCallRealMethod().when(hazelcastProcessorNode).createDataFlowProcessor(node, stage);
			hazelcastProcessorNode.createDataFlowProcessor(node, stage);
			List<FieldProcess> actualOperations = stage.getOperations();
			assertEquals("TEST", actualOperations.get(0).getField());
		}
	}
}
