package io.tapdata.flow.engine.V2.node.hazelcast.processor;

import base.BaseTaskTest;
import com.fasterxml.jackson.core.type.TypeReference;
import com.tapdata.constant.MapUtil;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.tm.commons.dag.process.MigrateFieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.vo.FieldInfo;
import com.tapdata.tm.commons.dag.vo.Operation;
import com.tapdata.tm.commons.dag.vo.TableFieldInfo;
import io.tapdata.MockTaskUtil;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.File;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * @author samuel
 * @Description
 * @create 2024-07-24 16:28
 **/
class HazelcastMigrateFieldRenameProcessorNodeTest extends BaseTaskTest {
	private static final String TAG = HazelcastMigrateFieldRenameProcessorNodeTest.class.getSimpleName();
	private MigrateFieldRenameProcessorNode migrateFieldRenameProcessorNode;
	private HazelcastMigrateFieldRenameProcessorNode hazelcastMigrateFieldRenameProcessorNode;

	@BeforeEach
	void beforeEach() {
		taskDto = MockTaskUtil.setUpTaskDtoByJsonFile(String.join(File.separator, TAG, "tryProcessTest1.json"));
		migrateFieldRenameProcessorNode = (MigrateFieldRenameProcessorNode) taskDto.getDag().getNodes().stream().filter(n -> n instanceof MigrateFieldRenameProcessorNode).findFirst().orElse(null);
		setupContext(migrateFieldRenameProcessorNode);
		hazelcastMigrateFieldRenameProcessorNode = new HazelcastMigrateFieldRenameProcessorNode(processorBaseContext);
	}

	@Nested
	@DisplayName("Method tryProcess test")
	class tryProcessTest {
		@Test
		@DisplayName("test operate all fields")
		void test1() {
			List<Map<String, Object>> data = json2Pojo(String.join(File.separator, "task", "json", TAG, "tryProcessTest1_data.json"), new TypeReference<List<Map<String, Object>>>() {
			});
			TapInsertRecordEvent tapInsertRecordEvent = TapInsertRecordEvent.create().init().table("dummy_test");
			tapInsertRecordEvent.setAfter(data.get(0));
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapInsertRecordEvent);

			hazelcastMigrateFieldRenameProcessorNode.tryProcess(tapdataEvent, (event, processResult) -> assertEquals(data.get(1), ((TapInsertRecordEvent) event.getTapEvent()).getAfter()));
		}

		@Test
		@DisplayName("test operate specified field")
		void test2() {
			taskDto = MockTaskUtil.setUpTaskDtoByJsonFile(String.join(File.separator, TAG, "tryProcessTest2.json"));
			migrateFieldRenameProcessorNode = (MigrateFieldRenameProcessorNode) taskDto.getDag().getNodes().stream().filter(n -> n instanceof MigrateFieldRenameProcessorNode).findFirst().orElse(null);
			setupContext(migrateFieldRenameProcessorNode);
			hazelcastMigrateFieldRenameProcessorNode = new HazelcastMigrateFieldRenameProcessorNode(processorBaseContext);
			List<Map<String, Object>> data = json2Pojo(String.join(File.separator, "task", "json", TAG, "tryProcessTest2_data.json"), new TypeReference<List<Map<String, Object>>>() {
			});
			TapInsertRecordEvent tapInsertRecordEvent = TapInsertRecordEvent.create().init().table("dummy_test");
			tapInsertRecordEvent.setAfter(data.get(0));
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapInsertRecordEvent);

			hazelcastMigrateFieldRenameProcessorNode.tryProcess(tapdataEvent, (event, processResult) -> assertEquals(data.get(1), ((TapInsertRecordEvent) event.getTapEvent()).getAfter()));
		}
	}
	@Nested
	class applyFieldInfo {
		private HazelcastMigrateFieldRenameProcessorNode.DataExecutor applyConfig;

		@BeforeEach
		void beforeEach() {
			applyConfig = mock(HazelcastMigrateFieldRenameProcessorNode.DataExecutor.class);
		}

		@Test
		@DisplayName("test when fieldInfoMaps is empty or not contains tableName")
		void test1() {
			doCallRealMethod().when(applyConfig).applyFieldInfo(anyString(), anyMap(), any());
			boolean actual = applyConfig.applyFieldInfo("test", new HashMap<>(), mock(MigrateFieldRenameProcessorNode.IOperator.class));
			assertFalse(actual);
			Map<String, Map<String, FieldInfo>> fieldInfoMaps = new HashMap<>();
			fieldInfoMaps.put("test1", new HashMap<>());
			ReflectionTestUtils.setField(applyConfig, "fieldInfoMaps", fieldInfoMaps);
			actual = applyConfig.applyFieldInfo("test", new HashMap<>(), mock(MigrateFieldRenameProcessorNode.IOperator.class));
			assertFalse(actual);
		}

		@Test
		@DisplayName("test when operatorParam contains targetFieldName")
		void test2() {
			Map<String, Map<String, FieldInfo>> fieldInfoMaps = new HashMap<>();
			HashMap<String, FieldInfo> fieldInfoMap = new HashMap<>();
			FieldInfo fieldA = new FieldInfo();
			fieldA.setTargetFieldName("B");
			fieldInfoMap.put("A", fieldA);
			FieldInfo fieldB = new FieldInfo();
			fieldB.setTargetFieldName("D");
			fieldInfoMap.put("B", fieldB);
			fieldInfoMaps.put("test", fieldInfoMap);
			ReflectionTestUtils.setField(applyConfig, "fieldInfoMaps", fieldInfoMaps);
			Map<String, List<String>> targetFieldExistMaps = new HashMap<>();
			List<String> targetFieldExists = new ArrayList<>();
			targetFieldExists.add("B");
			targetFieldExistMaps.put("test", targetFieldExists);
			ReflectionTestUtils.setField(applyConfig, "targetFieldExistMaps", targetFieldExistMaps);
			Map<String, Object> operatorParam = new HashMap<>();
			operatorParam.put("A", 1);
			operatorParam.put("B", 2);
			operatorParam.put("C", 3);

			MigrateFieldRenameProcessorNode.IOperator operator = new MigrateFieldRenameProcessorNode.IOperator<Map<String, Object>>() {
				@Override
				public void renameField(Map<String, Object> param, String fromName, String toName) {
					MapUtil.replaceKey(fromName, param, toName);
				}

				@Override
				public void renameField(String oldKey, String newKey, Map<String, Object> originValueMap, Map<String, Object> param) {
					Object originValue = param.get(newKey);
					originValueMap.put(newKey, originValue);
					if (originValueMap.containsKey(oldKey)) {
						param.put(newKey, originValueMap.get(oldKey));
					} else {
						MapUtil.replaceKey(oldKey, param, newKey);
					}
				}

				@Override
				public void deleteField(Map<String, Object> param, String originalName) {
				}

				@Override
				public Object renameFieldWithReturn(Map<String, Object> param, String fromName, String toName) {
					return null;
				}
			};
			doCallRealMethod().when(applyConfig).applyFieldInfo("test", operatorParam, operator);
			applyConfig.applyFieldInfo("test", operatorParam, operator);
			assertEquals(1, operatorParam.get("B"));
			assertEquals(2, operatorParam.get("D"));
			assertEquals(3, operatorParam.get("C"));
		}
	}
	@Nested
	class replaceValueIfNeedTest {
		String oldKey;
		String newKey;
		Map<String, Object> originValueMap;
		Map<String, Object> param;
		@BeforeEach
		void beforeEach() {
			oldKey = "A";
			newKey = "B";
			originValueMap = new HashMap<>();
			param = new HashMap<>();
			param.put("A", 1);
			param.put("B", 2);
		}
		@Test
		@DisplayName("test when originValueMap not contains old key")
		void test1() {
			hazelcastMigrateFieldRenameProcessorNode.replaceValueIfNeed(oldKey, newKey, originValueMap, param);
			assertNull(param.get("A"));
		}
		@Test
		@DisplayName("test when originValueMap contains old key")
		void test2() {
			hazelcastMigrateFieldRenameProcessorNode.replaceValueIfNeed("B", newKey, originValueMap, param);
			assertEquals(1, param.get("A"));
			assertEquals(2, param.get("B"));
		}
	}

	@Nested
	class updateNodeConfigAndAlterFieldNameTest {
		@Test
		@DisplayName("hot-reloads fieldsMapping on rename DDL, preserves explicit targetFieldName, and renames subsequent DML")
		void shouldHotReloadConfigAndPreserveExplicitTargetFieldName() {
			String table = "orders";
			MigrateFieldRenameProcessorNode initialNode = new MigrateFieldRenameProcessorNode();
			initialNode.setId("proc-mfr");
			TableFieldInfo initialTfi = new TableFieldInfo();
			initialTfi.setOriginTableName(table);
			initialTfi.setPreviousTableName(table);
			initialTfi.setFields(new LinkedList<>(Collections.singletonList(
					new FieldInfo("col_src", "col_biz", true, "VARCHAR"))));
			initialNode.setFieldsMapping(new LinkedList<>(Collections.singletonList(initialTfi)));
			setupContext(initialNode);
			HazelcastMigrateFieldRenameProcessorNode runtimeNode = new HazelcastMigrateFieldRenameProcessorNode(processorBaseContext);

			TapAlterFieldNameEvent renameDdl = new TapAlterFieldNameEvent();
			renameDdl.setTableId(table);
			renameDdl.setNameChange(new ValueChange<>("col_src", "col_src_v2"));
			TapdataEvent ddlEvent = new TapdataEvent();
			ddlEvent.setTapEvent(renameDdl);

			// Simulate DAG#filedDdlEvent updating node config before tryProcess runs
			MigrateFieldRenameProcessorNode updatedNode = new MigrateFieldRenameProcessorNode();
			updatedNode.setId("proc-mfr");
			TableFieldInfo updatedTfi = new TableFieldInfo();
			updatedTfi.setOriginTableName(table);
			updatedTfi.setPreviousTableName(table);
			updatedTfi.setFields(new LinkedList<>(Collections.singletonList(
					new FieldInfo("col_src_v2", "col_biz", true, "VARCHAR"))));
			updatedNode.setFieldsMapping(new LinkedList<>(Collections.singletonList(updatedTfi)));
			when(processorBaseContext.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) updatedNode);
			runtimeNode.updateNodeConfig(ddlEvent);

			// Pre-DDL DML still maps old source column name col_src -> col_biz
			TapInsertRecordEvent preDml = TapInsertRecordEvent.create().init().table(table);
			preDml.setAfter(new HashMap<>(Map.of("id", 1, "col_src", "v1")));
			TapdataEvent preEvent = new TapdataEvent();
			preEvent.setTapEvent(preDml);
			runtimeNode.tryProcess(preEvent, (ev, pr) -> {
				Map<String, Object> after = ((TapInsertRecordEvent) ev.getTapEvent()).getAfter();
				assertEquals("v1", after.get("col_biz"));
				assertFalse(after.containsKey("col_src"));
			});

			// DDL resolves before=col_biz, after=col_biz so target preserves physical column col_biz
			runtimeNode.tryProcess(ddlEvent, (ev, pr) -> {
				ValueChange<String> nc = ((TapAlterFieldNameEvent) ev.getTapEvent()).getNameChange();
				assertEquals("col_biz", nc.getBefore());
				assertEquals("col_biz", nc.getAfter());
			});

			// Post-DDL DML uses hot-reloaded config col_src_v2 -> col_biz
			TapInsertRecordEvent postDml = TapInsertRecordEvent.create().init().table(table);
			postDml.setAfter(new HashMap<>(Map.of("id", 2, "col_src_v2", "v2")));
			TapdataEvent postEvent = new TapdataEvent();
			postEvent.setTapEvent(postDml);
			runtimeNode.tryProcess(postEvent, (ev, pr) -> {
				Map<String, Object> after = ((TapInsertRecordEvent) ev.getTapEvent()).getAfter();
				assertEquals("v2", after.get("col_biz"));
				assertFalse(after.containsKey("col_src_v2"));
			});
		}

		@Test
		@DisplayName("preserves global fieldsOperation transformation on rename DDL (TAP-11275)")
		void shouldPreserveGlobalFieldsOperationOnRenameDdl() {
			String table = "orders";
			MigrateFieldRenameProcessorNode node = new MigrateFieldRenameProcessorNode();
			node.setId("proc-mfr-global");
			Operation op = new Operation();
			op.setPrefix("p_");
			op.setCapitalized("toLowerCase");
			op.setSuffix("_t");
			node.setFieldsOperation(op);
			setupContext(node);
			HazelcastMigrateFieldRenameProcessorNode runtimeNode = new HazelcastMigrateFieldRenameProcessorNode(processorBaseContext);

			TapAlterFieldNameEvent renameDdl = new TapAlterFieldNameEvent();
			renameDdl.setTableId(table);
			renameDdl.setNameChange(new ValueChange<>("COLUMN", "TEST_COLUMN"));
			TapdataEvent ddlEvent = new TapdataEvent();
			ddlEvent.setTapEvent(renameDdl);

			runtimeNode.updateNodeConfig(ddlEvent);
			runtimeNode.tryProcess(ddlEvent, (ev, pr) -> {
				ValueChange<String> nc = ((TapAlterFieldNameEvent) ev.getTapEvent()).getNameChange();
				assertEquals("p_column_t", nc.getBefore());
				assertEquals("p_test_column_t", nc.getAfter());
			});
		}

		@Test
		@DisplayName("disables concurrent batch processing so consecutive rename DDLs and interleaved DMLs apply in strict order")
		void shouldDisableConcurrentProcessAndApplyConsecutiveRenameDdlsInOrder() {
			String table = "orders";
			MigrateFieldRenameProcessorNode initialNode = renameNode("proc-mfr-seq", table, "col_v1", "col_biz");
			setupContext(initialNode);
			HazelcastMigrateFieldRenameProcessorNode runtimeNode = new HazelcastMigrateFieldRenameProcessorNode(processorBaseContext);
			assertFalse(runtimeNode.supportConcurrentProcess());

			TapAlterFieldNameEvent ddl1 = new TapAlterFieldNameEvent();
			ddl1.setTableId(table);
			ddl1.setNameChange(new ValueChange<>("col_v1", "col_v2"));
			TapdataEvent ddlEvent1 = new TapdataEvent();
			ddlEvent1.setTapEvent(ddl1);

			TapAlterFieldNameEvent ddl2 = new TapAlterFieldNameEvent();
			ddl2.setTableId(table);
			ddl2.setNameChange(new ValueChange<>("col_v2", "col_v3"));
			TapdataEvent ddlEvent2 = new TapdataEvent();
			ddlEvent2.setTapEvent(ddl2);

			// Both DDLs receive updated node configs before tryProcess drains the ordered queue
			when(processorBaseContext.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) renameNode("proc-mfr-seq", table, "col_v2", "col_biz"));
			runtimeNode.updateNodeConfig(ddlEvent1);
			when(processorBaseContext.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) renameNode("proc-mfr-seq", table, "col_v3", "col_biz"));
			runtimeNode.updateNodeConfig(ddlEvent2);

			assertDmlRenamed(runtimeNode, table, "col_v1", "v1", "col_biz");
			runtimeNode.tryProcess(ddlEvent1, (ev, pr) -> {
				ValueChange<String> nc = ((TapAlterFieldNameEvent) ev.getTapEvent()).getNameChange();
				assertEquals("col_biz", nc.getBefore());
				assertEquals("col_biz", nc.getAfter());
			});
			assertDmlRenamed(runtimeNode, table, "col_v2", "v2", "col_biz");
			runtimeNode.tryProcess(ddlEvent2, (ev, pr) -> {
				ValueChange<String> nc = ((TapAlterFieldNameEvent) ev.getTapEvent()).getNameChange();
				assertEquals("col_biz", nc.getBefore());
				assertEquals("col_biz", nc.getAfter());
			});
			assertDmlRenamed(runtimeNode, table, "col_v3", "v3", "col_biz");
		}

		@Test
		@DisplayName("clears pending DDL configs on doClose")
		@SuppressWarnings("unchecked")
		void shouldClearPendingApplyConfigByDdlOnDoClose() {
			String table = "orders";
			MigrateFieldRenameProcessorNode initialNode = renameNode("proc-mfr-close", table, "col_v1", "col_biz");
			setupContext(initialNode);
			HazelcastMigrateFieldRenameProcessorNode runtimeNode = new HazelcastMigrateFieldRenameProcessorNode(processorBaseContext);

			TapAlterFieldNameEvent ddl = new TapAlterFieldNameEvent();
			ddl.setTableId(table);
			ddl.setNameChange(new ValueChange<>("col_v1", "col_v2"));
			TapdataEvent ddlEvent = new TapdataEvent();
			ddlEvent.setTapEvent(ddl);

			when(processorBaseContext.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) renameNode("proc-mfr-close", table, "col_v2", "col_biz"));
			runtimeNode.updateNodeConfig(ddlEvent);
			Map<?, ?> pending = (Map<?, ?>) ReflectionTestUtils.getField(runtimeNode, "pendingApplyConfigByDdl");
			assertNotNull(pending);
			assertEquals(1, pending.size());

			ReflectionTestUtils.setField(runtimeNode, "obsLogger", mock(io.tapdata.observable.logging.ObsLogger.class));
			runtimeNode.doClose();
			assertTrue(pending.isEmpty());
		}

		private MigrateFieldRenameProcessorNode renameNode(String id, String table, String sourceField, String targetField) {
			MigrateFieldRenameProcessorNode node = new MigrateFieldRenameProcessorNode();
			node.setId(id);
			TableFieldInfo tfi = new TableFieldInfo();
			tfi.setOriginTableName(table);
			tfi.setPreviousTableName(table);
			tfi.setFields(new LinkedList<>(Collections.singletonList(
					new FieldInfo(sourceField, targetField, true, "VARCHAR"))));
			node.setFieldsMapping(new LinkedList<>(Collections.singletonList(tfi)));
			return node;
		}

		private void assertDmlRenamed(
				HazelcastMigrateFieldRenameProcessorNode runtimeNode,
				String table,
				String sourceCol,
				String value,
				String expectedTargetCol) {
			TapInsertRecordEvent dml = TapInsertRecordEvent.create().init().table(table);
			dml.setAfter(new HashMap<>(Map.of("id", 1, sourceCol, value)));
			TapdataEvent event = new TapdataEvent();
			event.setTapEvent(dml);
			runtimeNode.tryProcess(event, (ev, pr) -> {
				Map<String, Object> after = ((TapInsertRecordEvent) ev.getTapEvent()).getAfter();
				assertEquals(value, after.get(expectedTargetCol));
				assertFalse(after.containsKey(sourceCol));
			});
		}
	}
}