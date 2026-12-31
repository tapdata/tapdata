package io.tapdata.flow.engine.V2.task.preview;

import com.tapdata.constant.ConnectionUtil;
import com.tapdata.entity.Connections;
import com.tapdata.entity.DatabaseTypeEnum;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.common.utils.StopWatch;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.task.preview.entity.PreviewConnectionInfo;
import io.tapdata.flow.engine.V2.task.preview.node.HazelcastPreviewSourcePdkDataNode;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.observable.logging.ObsLoggerFactory;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.schema.TapTableMap;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class FilePreviewConnectorTest {
	private final Connections connection = new Connections();
	private final TaskDto task = new TaskDto();
	private final ConnectorNodeService registry = ConnectorNodeService.getInstance();
	private final Map<String, ConnectorNode> created = new LinkedHashMap<>();
	private final Map<String, Map<String, Object>> configs = new HashMap<>();
	private MockedStatic<ConnectionUtil> connections;
	private MockedStatic<PdkUtil> pdk;
	private MockedStatic<PDKIntegration> integration;
	private final List<String> events = new ArrayList<>();
	private final DatabaseTypeEnum.DatabaseType type = new DatabaseTypeEnum.DatabaseType();
	private String globalId;
	private int failInitAt;
	private boolean failStop;

	@BeforeEach
	void setUp() {
		task.setId(new ObjectId());
		task.setName("preview");
		connection.setId(new ObjectId().toHexString());
		connection.setPdkType("pdk");
		connection.setDefinitionTags(List.of("other", "File"));
		connection.setConfig(Map.of("filePathString", "connection.csv"));
		globalId = ConnectorNodeService.globalAssociateId(connection);
		connections = mockStatic(ConnectionUtil.class);
		connection.setPdkHash("first");
		stubMetadata(connection);
		integration = mockStatic(PDKIntegration.class);
		pdk = mockStatic(PdkUtil.class, invocation -> {
			if (!"createNode".equals(invocation.getMethod().getName())) {
				return Mockito.RETURNS_DEFAULTS.answer(invocation);
			}
			String id = invocation.getArgument(3);
			assertSame(type, invocation.getArgument(1));
			assertSame(id.startsWith("FILE_PREVIEW_") ? task : null, invocation.getArgument(13));
			ConnectorNode node = mock(ConnectorNode.class);
			when(node.getAssociateId()).thenReturn(id);
			created.put(id, node);
			configs.put(id, invocation.getArgument(5));
			if (created.size() == failInitAt) {
				doThrow(new IllegalStateException("init failed")).when(node).connectorLightInit();
			}
			if (failStop && created.size() == 1) {
				doThrow(new RuntimeException("stop failed")).when(node).connectorStop();
			}
			return node;
		});
	}

	private void stubMetadata(Connections value) {
		connections.when(() -> ConnectionUtil.getConnection(value.getId(), null)).thenAnswer(call -> {
			events.add("connection:" + value.getPdkHash());
			return value;
		});
		connections.when(() -> ConnectionUtil.getDatabaseType(value.getPdkHash())).thenAnswer(call -> {
			events.add("type:" + value.getPdkHash());
			return type;
		});
	}

	@AfterEach
	void tearDown() {
		created.keySet().forEach(registry::removeConnectorNode);
		pdk.close();
		integration.close();
		connections.close();
	}

	private TableNode source(String id, Map<String, Object> config) {
		TableNode table = new TableNode();
		table.setId(id);
		table.setConnectionId(connection.getId());
		table.setTableName("t");
		table.setNodeConfig(config);
		return table;
	}

	private TaskPreviewResultVO preview(List<Node> sources, Consumer<TaskPreviewInstance> read) {
		DAG dag = mock(DAG.class);
		when(dag.getNodes()).thenReturn(sources);
		when(dag.getSourceNodes()).thenReturn(sources);
		task.setDag(dag);
		TaskPreviewService service = new TaskPreviewService() {
			@Override
			protected DAG handleDAG(TaskDto dto, List<String> ids) {
				return dag;
			}

			@Override
			protected Map<String, TapTableMap<String, TapTable>> transformSchemaWhenPreview(TaskDto dto) {
				events.add("schema");
				return super.transformSchemaWhenPreview(dto);
			}

			@Override
			protected void previewPrivate(TaskDto dto, StopWatch watch) {
				read.accept(taskPreviewInstance(dto));
			}
		};
		try (var logging = mockStatic(ObsLoggerFactory.class)) {
			ObsLoggerFactory factory = mock(ObsLoggerFactory.class);
			logging.when(ObsLoggerFactory::getInstance).thenReturn(factory);
			try {
				return service.previewTask(task, List.of(), 1, StopWatch.create("preview"));
			} finally {
				verify(factory).removeFromFactory(task.getTestTaskId());
			}
		}
	}

	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	void isolateConfiguredSourcesRegardlessOfGlobalInitializationOrder(boolean globalFirst) throws Throwable {
		TableNode a = source("a", Map.of("filePathString", "a.csv", "recursive", false));
		TableNode b = source("b", Map.of("filePathString", "b.csv"));
		TableNode empty = source("empty", Map.of());
		TableNode missing = source("missing", null);
		List<Node> sources = globalFirst ? List.of(empty, a, b, missing) : List.of(a, b, empty, missing);
		var result = preview(sources, instance -> {
			assertFalse(instance.hasDedicatedFileSource(empty.getId()));
			assertFalse(instance.hasDedicatedFileSource(missing.getId()));
			assertEquals(globalId, instance.getNodeConnectionInfoMap().get(connection.getId()).getAssociateId());
			assertTrue(configs.get(globalId).isEmpty());
			for (TableNode table : List.of(a, b)) {
				String id = instance.requireFileAssociateId(table.getId());
				assertNotEquals(globalId, id);
				assertSame(created.get(id), registry.getConnectorNode(id));
				assertEquals(table.getNodeConfig(), configs.get(id));
				assertNotSame(table.getNodeConfig(), configs.get(id));
			}
			assertNotEquals(instance.requireFileAssociateId(a.getId()), instance.requireFileAssociateId(b.getId()));
		});
		assertEquals(200, result.getCode(), result.getErrorStack());
		assertEquals(List.of("schema", "connection:first", "type:first"), events);
		assertEquals(3, created.size());
		assertSame(created.get(globalId), registry.getConnectorNode(globalId));
		verify(created.get(globalId), never()).connectorStop();
		integration.verify(() -> PDKIntegration.releaseAssociateId(globalId), never());
		created.remove(globalId);
		registry.removeConnectorNode(globalId);
		assertReleased();
	}

	@Test
	void keepGlobalForOtherSourcesAndTrialRuns() {
		TableNode a = source("a", Map.of("recursive", false));
		TableNode b = source("b", Map.of("recursive", true));
		Consumer<TaskPreviewInstance> read = instance -> {
			assertFalse(instance.hasFileConnectors());
			PreviewConnectionInfo shared = instance.getNodeConnectionInfoMap().get(connection.getId());
			assertEquals(globalId, shared.getAssociateId());
			assertNull(shared.getDatabaseType());
			assertFalse(instance.hasDedicatedFileSource(a.getId()));
			assertFalse(instance.hasDedicatedFileSource(b.getId()));
		};
		connection.setDefinitionTags(null);
		assertEquals(200, preview(List.of(a, b), read).getCode());
		connection.setDefinitionTags(List.of("file", "FileSystem"));
		assertEquals(200, preview(List.of(a, b), read).getCode());
		connection.setDefinitionTags(List.of("File"));
		connection.setPdkType("other");
		assertEquals(200, preview(List.of(a, b), read).getCode());
		connection.setPdkType("pdk");
		for (String type : List.of(TaskDto.SYNC_TYPE_TEST_RUN, TaskDto.SYNC_TYPE_DEDUCE_SCHEMA)) {
			task.setSyncType(type);
			assertEquals(200, preview(List.of(a, b), read).getCode());
		}
		task.setSyncType(TaskDto.SYNC_TYPE_PREVIEW);
		task.setTestUsingPreview(true);
		assertEquals(200, preview(List.of(a, b), read).getCode());
		assertEquals(List.of(globalId), List.copyOf(created.keySet()));
		connections.verify(() -> ConnectionUtil.getConnection(connection.getId(), null), times(6));
		connections.verify(() -> ConnectionUtil.getDatabaseType("first"), times(6));
		connections.verifyNoMoreInteractions();
	}

	@Test
	void consecutivePreviewsKeepFormatOptionsAndExplicitFalse() throws Throwable {
		task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
		List<Map<String, Object>> options = List.of(
				Map.of("filePathString", "book.xlsx", "sheetLocation", "2"),
				Map.of("filePathString", "data.csv", "separator", "|"),
				Map.of("filePathString", "data.json", "jsonType", "JSONObject"),
				Map.of("filePathString", "data.xml", "XPath", "/items/item"),
				Map.of("recursive", false));
		for (Map<String, Object> config : options) {
			TableNode table = source("same-source", config);
			var result = preview(List.of(table), instance -> {
				String id = instance.requireFileAssociateId(table.getId());
				assertEquals(config, configs.get(id));
				assertNotNull(registry.getConnectorNode(id));
				assertNull(instance.getNodeConnectionInfoMap().get(connection.getId()).getAssociateId());
			});
			assertEquals(200, result.getCode(), result.getErrorStack());
			assertReleased();
		}
		assertEquals(options.size(), created.size());
	}

	@Test
	void missingFileInstanceMustNotSilentlyReadTheGlobalConnector() {
		TableNode table = source("missing", Map.of("recursive", false));
		TableNode empty = source("shared", null);
		var result = preview(List.of(empty, table), instance -> {
			assertEquals(globalId, instance.getNodeConnectionInfoMap().get(connection.getId()).getAssociateId());
			instance.closeFileConnectors();
			assertTrue(instance.hasDedicatedFileSource(table.getId()));
			assertThrows(IllegalStateException.class, () -> instance.requireFileAssociateId(table.getId()));
		});
		assertEquals(200, result.getCode(), result.getErrorStack());
	}

	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	void nonFileColdAndWarmPreserveSchemaOrderAndSingleLookup(boolean configuredFirst) throws Throwable {
		connection.setDefinitionTags(List.of("Database"));
		Connections other = new Connections();
		other.setId(new ObjectId().toHexString());
		other.setPdkHash("second");
		stubMetadata(other);
		TableNode configured = source("configured", Map.of("query", "custom"));
		TableNode plain = source("plain", Map.of());
		TableNode second = source("second", null);
		second.setConnectionId(other.getId());
		var sources = configuredFirst ? List.<Node>of(configured, second, plain) : List.<Node>of(plain, second, configured);
		for (int i = 0; i < 2; i++) {
			events.clear();
			var result = preview(sources, instance -> {
				assertFalse(instance.hasFileConnectors());
				closeSource(instance, configured);
				assertEquals(2, instance.getNodeConnectionInfoMap().size());
				for (Connections value : List.of(connection, other)) {
					var info = instance.getNodeConnectionInfoMap().get(value.getId());
					assertSame(value, info.getConnections());
					assertNull(info.getDatabaseType());
					assertEquals(ConnectorNodeService.globalAssociateId(value), info.getAssociateId());
					assertTrue(configs.get(info.getAssociateId()).isEmpty());
				}
			});
			assertEquals(200, result.getCode(), result.getErrorStack());
			assertEquals(3, result.getStats().getReadStats().size());
			assertEquals(List.of("schema", "connection:first", "type:first", "schema", "connection:second", "type:second"), events);
		}
		for (ConnectorNode node : created.values()) {
			verify(node).connectorLightInit();
			verify(node, never()).connectorStop();
		}
		assertEquals(2, created.size());
		integration.verifyNoInteractions();
	}

	@Test
	void mixedDagReleasesOnlyTheFileConnector() throws Throwable {
		Connections database = new Connections();
		database.setId(new ObjectId().toHexString());
		database.setPdkHash("db");
		database.setPdkType("pdk");
		database.setDefinitionTags(List.of("Database"));
		stubMetadata(database);
		String sharedId = ConnectorNodeService.globalAssociateId(database);
		TableNode file = source("file", Map.of("recursive", false));
		TableNode db = source("db", Map.of("hashSplit", false));
		db.setConnectionId(database.getId());
		var result = preview(List.of(file, db), instance -> {
			assertTrue(instance.hasDedicatedFileSource(file.getId()));
			assertFalse(instance.hasDedicatedFileSource(db.getId()));
			closeSource(instance, db);
			assertNotNull(registry.getConnectorNode(instance.requireFileAssociateId(file.getId())));
			assertEquals(sharedId, instance.getNodeConnectionInfoMap().get(database.getId()).getAssociateId());
		});
		assertEquals(200, result.getCode(), result.getErrorStack());
		assertEquals(List.of("schema", "connection:first", "type:first", "schema", "connection:db", "type:db"), events);
		assertSame(created.get(sharedId), registry.getConnectorNode(sharedId));
		verify(created.remove(sharedId), never()).connectorStop();
		integration.verify(() -> PDKIntegration.releaseAssociateId(sharedId), never());
		registry.removeConnectorNode(sharedId);
		assertReleased();
	}

	@Test
	void sourceCloseReleasesOnlyItsOwnFileWhilePreviewStillWaits() throws Throwable {
		TableNode a = source("a", Map.of("recursive", false));
		TableNode b = source("b", Map.of("recursive", true));
		failStop = true;
		preview(List.of(a, b), instance -> {
			String first = instance.requireFileAssociateId(a.getId());
			String second = instance.requireFileAssociateId(b.getId());
			instance.getTaskPreviewResultVO().failed(new IllegalStateException("read failed"));
			closeSource(instance, a);
			assertSame(instance, TaskPreviewService.taskPreviewInstance(task));
			assertNull(registry.getConnectorNode(first));
			integration.verify(() -> PDKIntegration.releaseAssociateId(first));
			assertTrue(instance.hasDedicatedFileSource(a.getId()));
			assertThrows(IllegalStateException.class, () -> instance.requireFileAssociateId(a.getId()));
			closeSource(instance, a);
			assertSame(created.get(second), registry.getConnectorNode(second));
			assertEquals(500, instance.getTaskPreviewResultVO().getCode());
		});
		assertReleased();
	}

	private void closeSource(TaskPreviewInstance instance, TableNode table) {
		var node = mock(HazelcastPreviewSourcePdkDataNode.class, CALLS_REAL_METHODS);
		ReflectionTestUtils.setField(node, "taskPreviewInstance", instance);
		ReflectionTestUtils.setField(node, "tableNode", table);
		node.doClose();
	}

	@Test
	void partialInitFailureReleasesBothConnectorsWithoutFallback() throws Throwable {
		failInitAt = 2;
		var result = preview(List.of(source("a", Map.of("recursive", false)), source("b", Map.of("recursive", true))),
				instance -> fail("read after init failure"));
		assertEquals(500, result.getCode());
		assertTrue(result.getErrorStack().contains("init failed"));
		assertEquals(2, created.size());
		assertReleased();
	}

	@Test
	void readFailureStillReleasesAllConnectorsEvenWhenStopFails() throws Throwable {
		TableNode a = source("a", Map.of("recursive", false));
		TableNode b = source("b", Map.of("recursive", true));
		IllegalStateException failure = new IllegalStateException("read failed");
		failStop = true;
		assertSame(failure, assertThrows(IllegalStateException.class, () -> preview(List.of(a, b), instance -> {
			throw failure;
		})));
		assertEquals(2, created.size());
		assertReleased();
	}

	private void assertReleased() throws Throwable {
		assertNull(TaskPreviewService.taskPreviewInstance(task));
		assertFalse(created.containsKey(globalId));
		for (var entry : created.entrySet()) {
			assertNull(registry.getConnectorNode(entry.getKey()));
			verify(entry.getValue()).connectorStop();
			integration.verify(() -> PDKIntegration.releaseAssociateId(entry.getKey()));
		}
	}
}
