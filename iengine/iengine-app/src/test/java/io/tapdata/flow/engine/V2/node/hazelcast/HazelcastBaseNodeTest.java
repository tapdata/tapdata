package io.tapdata.flow.engine.V2.node.hazelcast;

import base.hazelcast.BaseHazelcastNodeTest;
import cn.hutool.core.date.StopWatch;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.JetService;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.core.JobStatus;
import com.hazelcast.jet.core.Outbox;
import com.tapdata.constant.BeanUtil;
import com.tapdata.entity.MessageEntity;
import com.tapdata.entity.OperationType;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.task.config.TaskConfig;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.entity.task.context.ProcessorBaseContext;
import io.tapdata.flow.engine.V2.monitor.impl.TableMonitor;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryService;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryContext;
import org.springframework.data.mongodb.core.query.Query;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.mongo.HttpClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.DAGDataServiceImpl;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.process.MigrateJsProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateProcessorNode;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.MonitoringLogsDto;
import com.tapdata.tm.commons.task.dto.ErrorEvent;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.MockTaskUtil;
import io.tapdata.aspect.DataNodeInitAspect;
import io.tapdata.aspect.ProcessorNodeInitAspect;
import io.tapdata.common.SettingService;
import io.tapdata.entity.aspect.AspectInterceptResult;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.event.TapBaseEvent;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.ddl.TapDDLWarningEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.TapLogger;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.partition.TapPartition;
import io.tapdata.entity.schema.type.TapDate;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.type.TapDouble;
import io.tapdata.entity.schema.type.TapFloat;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.schema.type.TapTime;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateTimeValue;
import io.tapdata.entity.schema.value.TapDateValue;
import io.tapdata.entity.schema.value.TapTimeValue;
import io.tapdata.entity.schema.value.TapNumberValue;
import io.tapdata.entity.schema.value.TapStringValue;
import io.tapdata.entity.schema.value.TapValue;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.error.TapProcessorUnknownException;
import io.tapdata.error.TaskProcessorExCode_11;
import io.tapdata.exception.TapCodeException;
import io.tapdata.exception.TapPdkBaseException;
import io.tapdata.exception.TapPdkWriteMissingPrivilegesEx;
import io.tapdata.flow.engine.V2.exception.ErrorHandleException;
import io.tapdata.flow.engine.V2.monitor.Monitor;
import io.tapdata.flow.engine.V2.monitor.MonitorManager;
import io.tapdata.flow.engine.V2.monitor.impl.JetJobStatusMonitor;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.flow.engine.V2.task.TaskClient;
import io.tapdata.flow.engine.V2.task.TerminalMode;
import io.tapdata.flow.engine.V2.util.ExternalStorageUtil;
import io.tapdata.flow.engine.V2.util.SyncTypeEnum;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.observable.logging.ObsLoggerFactory;
import io.tapdata.observable.logging.TaskLogger;
import io.tapdata.pdk.core.error.TapPdkRunnerUnknownException;
import io.tapdata.pdk.core.utils.CommonUtils;
import io.tapdata.schema.TapTableMap;
import io.tapdata.task.skipError.SkipErrorStrategy;
import lombok.SneakyThrows;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.*;
import org.mockito.MockedStatic;
import org.mockito.internal.verification.Times;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.tapdata.flow.engine.V2.node.hazelcast.HazelcastBaseNode.INSERT_METADATA_INFO_KEY;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * @author samuel
 * @Description
 * @create 2023-11-11 15:41
 **/
@DisplayName("HazelcastBaseNode Class Test")
class HazelcastBaseNodeTest extends BaseHazelcastNodeTest {
	private HazelcastBaseNode hazelcastBaseNode;
	private HazelcastBaseNode mockHazelcastBaseNode;

	@BeforeEach
	void beforeEach() {
		super.allSetup();
		mockHazelcastBaseNode = mock(HazelcastBaseNode.class);
		ReflectionTestUtils.setField(mockHazelcastBaseNode, "processorBaseContext", processorBaseContext);
		hazelcastBaseNode = new HazelcastBaseNode(processorBaseContext) {
		};
		ReflectionTestUtils.setField(hazelcastBaseNode, "obsLogger", mockObsLogger);
	}

	@Nested
	@DisplayName("Init method test")
	class HazelcastBaseNodeInitTest {
		ExternalStorageDto externalStorageDto;

		@BeforeEach
		void beforeEach() {
			externalStorageDto = mock(ExternalStorageDto.class);
			when(processorBaseContext.getTaskDto()).thenReturn(taskDto);
			when(processorBaseContext.getNode()).thenReturn((Node) tableNode);
			when(processorBaseContext.getEdges()).thenReturn(taskDto.getDag().getEdges());
			when(processorBaseContext.getNodes()).thenReturn(taskDto.getDag().getNodes());

			when(mockHazelcastBaseNode.initClientMongoOperator()).thenReturn(mockClientMongoOperator);
			when(mockHazelcastBaseNode.initSettingService()).thenReturn(mockSettingService);
			when(mockHazelcastBaseNode.initObsLogger()).thenReturn(mockObsLogger);
			when(mockHazelcastBaseNode.initExternalStorage()).thenReturn(externalStorageDto);

			ReflectionTestUtils.setField(mockHazelcastBaseNode, "running", new AtomicBoolean(false));
			when(processorBaseContext.getConfigurationCenter()).thenReturn(mockConfigurationCenter);
			doNothing().when(mockHazelcastBaseNode).executeAspectOnInit();
			doNothing().when(mockHazelcastBaseNode).startMonitorIfNeed(jetContext);
			when(mockHazelcastBaseNode.initFilterCodec()).thenCallRealMethod();
			when(mockHazelcastBaseNode.getNode()).thenReturn((Node) tableNode);
			when(mockHazelcastBaseNode.initMonitor()).thenCallRealMethod();
			doCallRealMethod().when(mockHazelcastBaseNode).doInit(jetContext);
			doCallRealMethod().when(mockHazelcastBaseNode).doInitWithDisableNode(jetContext);
			doAnswer(invocationOnMock -> {
				throw (Throwable) invocationOnMock.getArgument(0);
			}).when(mockHazelcastBaseNode).errorHandle(any(Throwable.class));
		}

		@Test
		@DisplayName("Default variables test")
		void testHazelcastBaseNodeDefaultVariables() {
			assertNotNull(hazelcastBaseNode.getProcessorBaseContext());
			ProcessorBaseContext actualProcessorBaseContext = hazelcastBaseNode.getProcessorBaseContext();
			assertEquals(processorBaseContext, actualProcessorBaseContext);
			assertNotNull(hazelcastBaseNode.getNode());
		}

		@Test
		@DisplayName("DoInit method test")
		void testDoInit() {
			assertDoesNotThrow(() -> hazelcastBaseNode.doInit(jetContext));
		}

		@Test
		@DisplayName("DoInitWithDisableNode method test")
		void testDoInitWithDisableNode() {
			assertDoesNotThrow(() -> hazelcastBaseNode.doInitWithDisableNode(jetContext));
		}

		@Test
		@SneakyThrows
		@DisplayName("Init method test")
		void testInit() {
			doCallRealMethod().when(mockHazelcastBaseNode).init(jetContext);
			mockHazelcastBaseNode.init(jetContext);

			assertEquals(jetContext, ReflectionTestUtils.getField(mockHazelcastBaseNode, "jetContext"));
			Object runningObj = ReflectionTestUtils.getField(mockHazelcastBaseNode, "running");
			assertNotNull(runningObj);
			assertEquals(AtomicBoolean.class, runningObj.getClass());
			assertTrue(((AtomicBoolean) runningObj).get());
			assertEquals(mockObsLogger, mockHazelcastBaseNode.obsLogger);
			assertEquals(mockClientMongoOperator, mockHazelcastBaseNode.clientMongoOperator);
			assertEquals(mockSettingService, mockHazelcastBaseNode.settingService);
			assertEquals(externalStorageDto, mockHazelcastBaseNode.externalStorageDto);
			assertNotNull(mockHazelcastBaseNode.codecsFilterManager);
			assertNotNull(mockHazelcastBaseNode.monitorManager);
			verify(mockHazelcastBaseNode, new Times(1)).doInit(jetContext);
			verify(mockHazelcastBaseNode, new Times(0)).doInitWithDisableNode(jetContext);
		}

		@Test
		@SneakyThrows
		@DisplayName("Init when node graph is null test")
		void testInitWhenNodeGraphIsNull() {
			tableNode.setGraph(null);
			TaskDto taskDto1 = MockTaskUtil.setUpTaskDtoByJsonFile();
			taskDto1.setDag(null);
			when(processorBaseContext.getTaskDto()).thenReturn(taskDto1);
			doCallRealMethod().when(mockHazelcastBaseNode).init(jetContext);
			mockHazelcastBaseNode.init(jetContext);
			assertNotNull(processorBaseContext.getTaskDto().getDag());
		}

		@Test
		@SneakyThrows
		@DisplayName("Init when disable node test")
		void testInitDisableNode() {
			Map<String, Object> attrs = new HashMap<>();
			attrs.put("disabled", true);
			tableNode.setAttrs(attrs);
			doCallRealMethod().when(mockHazelcastBaseNode).init(jetContext);
			mockHazelcastBaseNode.init(jetContext);
			verify(mockHazelcastBaseNode, new Times(0)).doInit(jetContext);
			verify(mockHazelcastBaseNode, new Times(1)).doInitWithDisableNode(jetContext);
		}

		@Test
		@SneakyThrows
		@DisplayName("Init when disable node test")
		void testInitDisableNodeTestRunTask() {
			Map<String, Object> attrs = new HashMap<>();
			attrs.put("disabled", true);
			tableNode.setAttrs(attrs);
			TaskDto task = mock(TaskDto.class);
			when(processorBaseContext.getTaskDto()).thenReturn(task);
			DAG dag = mock(DAG.class);
			when(task.getDag()).thenReturn(dag);
			when(dag.getSourceNode()).thenReturn(new LinkedList<>());
			when(task.getSyncType()).thenReturn("testRun");
			doCallRealMethod().when(mockHazelcastBaseNode).init(jetContext);
			mockHazelcastBaseNode.init(jetContext);
			verify(mockHazelcastBaseNode, new Times(1)).doInit(jetContext);
			verify(mockHazelcastBaseNode, new Times(0)).doInitWithDisableNode(jetContext);
		}

		@Test
		@SneakyThrows
		@DisplayName("Init when disable node test")
		void testInitDisableNodedDeduceSchemaTask() {
			Map<String, Object> attrs = new HashMap<>();
			attrs.put("disabled", true);
			tableNode.setAttrs(attrs);
			TaskDto task = mock(TaskDto.class);
			when(processorBaseContext.getTaskDto()).thenReturn(task);
			DAG dag = mock(DAG.class);
			when(task.getDag()).thenReturn(dag);
			when(dag.getSourceNode()).thenReturn(new LinkedList<>());
			when(task.getSyncType()).thenReturn("deduceSchema");
			doCallRealMethod().when(mockHazelcastBaseNode).init(jetContext);
			mockHazelcastBaseNode.init(jetContext);
			verify(mockHazelcastBaseNode, new Times(1)).doInit(jetContext);
			verify(mockHazelcastBaseNode, new Times(0)).doInitWithDisableNode(jetContext);
		}

		@Test
		@SneakyThrows
		@DisplayName("Init when disable node test")
		void testInitDisableNodedSyncTask() {
			Map<String, Object> attrs = new HashMap<>();
			attrs.put("disabled", true);
			tableNode.setAttrs(attrs);
			TaskDto task = mock(TaskDto.class);
			when(processorBaseContext.getTaskDto()).thenReturn(task);
			DAG dag = mock(DAG.class);
			when(task.getDag()).thenReturn(dag);
			when(dag.getSourceNode()).thenReturn(new LinkedList<>());
			when(task.getSyncType()).thenReturn("sync");
			doCallRealMethod().when(mockHazelcastBaseNode).init(jetContext);
			mockHazelcastBaseNode.init(jetContext);
			verify(mockHazelcastBaseNode, new Times(0)).doInit(jetContext);
			verify(mockHazelcastBaseNode, new Times(1)).doInitWithDisableNode(jetContext);
		}



		@Test
		@SneakyThrows
		@DisplayName("Init occur error test")
		void testInitHaveError() {
			TapCodeException mockTapEx = new TapCodeException(TaskProcessorExCode_11.UNKNOWN_ERROR);
			when(mockHazelcastBaseNode.initObsLogger()).thenThrow(mockTapEx);
			when(mockHazelcastBaseNode.errorHandle(any(RuntimeException.class))).thenCallRealMethod();
			ReflectionTestUtils.setField(mockHazelcastBaseNode, "error", mockTapEx);
			// Execute init function
			doCallRealMethod().when(mockHazelcastBaseNode).init(jetContext);
			mockHazelcastBaseNode.init(jetContext);
			verify(mockHazelcastBaseNode, new Times(1)).errorHandle(mockTapEx);
		}
		@Test
		@SneakyThrows
		@DisplayName("preload schema test")
		void testInitPreload(){
			TapTableMap tapTableMap = mock(TapTableMap.class);
			when(processorBaseContext.getTapTableMap()).thenReturn(tapTableMap);
			doCallRealMethod().when(mockHazelcastBaseNode).init(jetContext);
			doNothing().when(tapTableMap).preLoadSchema();
			mockHazelcastBaseNode.init(jetContext);
			verify(tapTableMap, new Times(1)).preLoadSchema();
		}
		@Test
		@SneakyThrows
		@DisplayName("preload schema throw exception")
		void testInitPreloadWithEx(){
			TapTableMap tapTableMap = mock(TapTableMap.class);
			when(processorBaseContext.getTapTableMap()).thenReturn(tapTableMap);
			doThrow(new RuntimeException()).when(tapTableMap).preLoadSchema();
			doCallRealMethod().when(mockHazelcastBaseNode).init(jetContext);
			assertThrows(RuntimeException.class, () -> mockHazelcastBaseNode.init(jetContext));
		}
		@Test
		void testInitSettingService(){
			try{
				hazelcastBaseNode.initSettingService();
			}catch (TapCodeException e){
				assertEquals(TaskProcessorExCode_11.INIT_SETTING_SERVICE_FAILED_CLIENT_MONGO_OPERATOR_IS_NULL,e.getCode());
			}
		}
	}

	@Nested
	@DisplayName("Build log listener method test")
	class BuildLogListenerTest{
		@Test
		void testBuildLogListener(){
			ObsLogger obsLogger = mock(ObsLogger.class);
			ReflectionTestUtils.setField(mockHazelcastBaseNode,"obsLogger",obsLogger);
			doCallRealMethod().when(mockHazelcastBaseNode).buildLogListener();
			doCallRealMethod().when(mockHazelcastBaseNode).logListener();
			TapTableMap tapTableMap = TapTableMap.create("111");
			when(processorBaseContext.getTapTableMap()).thenReturn(tapTableMap);
			mockHazelcastBaseNode.buildLogListener();
			TapLogger.LogListener logListener = (TapLogger.LogListener) ReflectionTestUtils.getField(processorBaseContext.getTapTableMap(), "logListener");
			logListener.debug("test debug");
			logListener.info("test info");
			logListener.warn("test warn");
			logListener.error("test error");
			logListener.fatal("test fatal");
			logListener.memory("test memory");
			verify(obsLogger, new Times(1)).debug("test debug");
			verify(obsLogger, new Times(1)).trace("test info");
			verify(obsLogger, new Times(1)).warn("test warn");
			verify(obsLogger, new Times(1)).error("test error");
			verify(obsLogger, new Times(1)).fatal("test fatal");
		}
	}
	@Nested
	@DisplayName("Execute aspect methods test")
	class ExecuteAspectTest {

		private AtomicBoolean consumed;
		private AtomicBoolean observed;
		private AlwaysIntercept alwaysIntercept;
		private NeverIntercept neverIntercept;
		private AspectObserver<MockDataFunctionAspect> aspectObserver;
		private AspectManager aspectManager;

		@BeforeEach
		void beforeEach() {
			consumed = new AtomicBoolean(false);
			observed = new AtomicBoolean(false);
			aspectObserver = aspect -> observed.compareAndSet(false, true);
			alwaysIntercept = new AlwaysIntercept();
			neverIntercept = new NeverIntercept();
			aspectManager = InstanceFactory.instance(AspectManager.class);
		}

		@Test
		@DisplayName("ExecuteDataFuncAspect when not intercept")
		void testExecuteDataFuncAspectNotIntercept() {
			aspectManager.registerAspectObserver(MockDataFunctionAspect.class, 1, aspectObserver);
			aspectManager.registerAspectInterceptor(MockDataFunctionAspect.class, 1, neverIntercept);
			AspectInterceptResult actual = hazelcastBaseNode.executeDataFuncAspect(
					MockDataFunctionAspect.class,
					MockDataFunctionAspect::new,
					mockAspect -> consumed.compareAndSet(false, true)
			);
			assertNotNull(actual);
			assertFalse(actual.isIntercepted());
			assertTrue(consumed.get());
			assertTrue(observed.get());
		}

		@Test
		@DisplayName("ExecuteDataFuncAspect when intercept")
		void testExecuteDataFuncAspectIntercept() {
			aspectManager.registerAspectObserver(MockDataFunctionAspect.class, 1, aspectObserver);
			aspectManager.registerAspectInterceptor(MockDataFunctionAspect.class, 1, alwaysIntercept);
			AspectInterceptResult actual = hazelcastBaseNode.executeDataFuncAspect(
					MockDataFunctionAspect.class,
					MockDataFunctionAspect::new,
					mockAspect -> consumed.compareAndSet(false, true)
			);
			assertNotNull(actual);
			assertTrue(actual.isIntercepted());
			assertFalse(consumed.get());
			assertFalse(observed.get());
		}

		@Test
		@DisplayName("ExecuteDataFuncAspect with out intercept")
		void testExecuteDataFuncAspectWithoutIntercept() {
			aspectManager.registerAspectObserver(MockDataFunctionAspect.class, 1, aspectObserver);
			AspectInterceptResult actual = hazelcastBaseNode.executeDataFuncAspect(
					MockDataFunctionAspect.class,
					MockDataFunctionAspect::new,
					mockAspect -> consumed.compareAndSet(false, true)
			);
			assertNull(actual);
			assertTrue(consumed.get());
			assertTrue(observed.get());
		}

		@Test
		@DisplayName("ExecuteDataFuncAspect with out observe")
		void testExecuteDataFuncAspectWithoutObserve() {
			AspectInterceptResult actual = hazelcastBaseNode.executeDataFuncAspect(
					MockDataFunctionAspect.class,
					MockDataFunctionAspect::new,
					mockAspect -> consumed.compareAndSet(false, true)
			);
			assertNull(actual);
			assertTrue(consumed.get());
			assertFalse(observed.get());
		}

		@Test
		@DisplayName("ExecuteAspect(one parameter) when not intercept")
		void testExecuteAspectOneParamNotIntercept() {
			aspectManager.registerAspectObserver(MockDataFunctionAspect.class, 1, aspectObserver);
			aspectManager.registerAspectInterceptor(MockDataFunctionAspect.class, 1, neverIntercept);
			MockDataFunctionAspect mockDataFunctionAspect = new MockDataFunctionAspect();
			AspectInterceptResult actual = hazelcastBaseNode.executeAspect(mockDataFunctionAspect);
			assertNotNull(actual);
			assertFalse(actual.isIntercepted());
			assertTrue(observed.get());
		}

		@Test
		@DisplayName("ExecuteAspect(one parameter) when intercept")
		void testExecuteAspectOneParamIntercept() {
			aspectManager.registerAspectObserver(MockDataFunctionAspect.class, 1, aspectObserver);
			aspectManager.registerAspectInterceptor(MockDataFunctionAspect.class, 1, alwaysIntercept);
			MockDataFunctionAspect mockDataFunctionAspect = new MockDataFunctionAspect();
			AspectInterceptResult actual = hazelcastBaseNode.executeAspect(mockDataFunctionAspect);
			assertNotNull(actual);
			assertTrue(actual.isIntercepted());
			assertFalse(observed.get());
		}

		@Test
		@DisplayName("ExecuteAspect(two parameters) when not intercept")
		void testExecuteAspectTwoParamNotIntercept() {
			aspectManager.registerAspectObserver(MockDataFunctionAspect.class, 1, aspectObserver);
			aspectManager.registerAspectInterceptor(MockDataFunctionAspect.class, 1, neverIntercept);
			AspectInterceptResult actual = hazelcastBaseNode.executeAspect(MockDataFunctionAspect.class, MockDataFunctionAspect::new);
			assertNull(actual);
			assertTrue(observed.get());
		}

		@Test
		@DisplayName("ExecuteAspect(two parameters) when intercept")
		void testExecuteAspectTwoParamIntercept() {
			aspectManager.registerAspectObserver(MockDataFunctionAspect.class, 1, aspectObserver);
			aspectManager.registerAspectInterceptor(MockDataFunctionAspect.class, 1, alwaysIntercept);
			AspectInterceptResult actual = hazelcastBaseNode.executeAspect(MockDataFunctionAspect.class, MockDataFunctionAspect::new);
			assertNotNull(actual);
			assertTrue(actual.isIntercepted());
			assertFalse(observed.get());
		}

		@AfterEach
		void afterEach() {
			aspectManager.unregisterAspectObserver(MockDataFunctionAspect.class, aspectObserver);
			aspectManager.unregisterAspectInterceptor(MockDataFunctionAspect.class, alwaysIntercept);
			aspectManager.unregisterAspectInterceptor(MockDataFunctionAspect.class, neverIntercept);
		}
	}

	@Nested
	@DisplayName("WrapTapCodeException method test")
	class WrapTapCodeExceptionMethodTest {
		@Test
		@DisplayName("When throw TapCodeException")
		void testWrapTapCodeExceptionInputTapCodeException() {
			TapCodeException tapCodeException = new TapCodeException("test");
			TapCodeException actual = HazelcastBaseNode.wrapTapCodeException(tapCodeException);
			assertNotNull(actual);
			assertEquals(tapCodeException, actual);
		}

		@Test
		@DisplayName("When throw RuntimeException")
		void testWrapTapCodeExceptionInputRuntimeException() {
			RuntimeException runtimeException = new RuntimeException();
			TapCodeException actual = HazelcastBaseNode.wrapTapCodeException(runtimeException);
			assertNotNull(actual);
			assertEquals(TapProcessorUnknownException.class, actual.getClass());
			assertNotNull(actual.getCause());
			assertEquals(runtimeException, actual.getCause());
		}

		@Test
		@DisplayName("When input null")
		void testWrapTapCodeExceptionInputNull() {
			Throwable actual = assertThrows(IllegalArgumentException.class, () -> HazelcastBaseNode.wrapTapCodeException(null));
			assertNotNull(actual.getMessage());
			assertEquals("Input exception cannot be null", actual.getMessage());
		}
	}

	@Nested
	@DisplayName("SetThreadName method test")
	class SetThreadNameTest {
		@BeforeEach
		void beforeEach() {
			when(processorBaseContext.getNode()).thenReturn((Node) tableNode);
			when(processorBaseContext.getTaskDto()).thenReturn(taskDto);
		}

		@Test
		@DisplayName("Call setThreadName method and check thread name is correct")
		void testSetThreadName() {
			hazelcastBaseNode.setThreadName();
			String actual = Thread.currentThread().getName();
			assertEquals(String.format("HazelcastBaseNode-dummy2dummy(6555b257407e2d16ae88c5ad)-dummy_test(%s)",tableNode.getId()), actual);
		}
	}

	@Nested
	@DisplayName("InitFilterCodec method test")
	class InitFilterCodecTest {
		@Test
		@DisplayName("Call initFilterCodec method and check return value is correct")
		void testInitFilterCodec() {
			TapCodecsFilterManager actual = hazelcastBaseNode.initFilterCodec();
			assertNotNull(actual);
			assertEquals(TapCodecsFilterManager.class, actual.getClass());
		}
	}

	@Nested
	@DisplayName("TransformFromTapValue methods test")
	class TransformFromTapValueTest {
		final Long TIME = 1700015312781L;
		final String TABLE_NAME = "test_table";
		final ObjectId objectId = new ObjectId("65546c165006f2da7ba64c73");
		final Map<String, Object> BEFORE_MOCK_DATA = new HashMap<String, Object>() {{
			put("_id", new TapStringValue(objectId.toHexString()).originValue(objectId).tapType(new TapString()).originType("ObjectID"));
			put("id", new TapNumberValue(1D));
			put("name", new TapStringValue("test"));
			put("insert_dte", new TapDateTimeValue(new DateTime(TIME, 3)));
		}};
		final Map<String, Object> AFTER_MOCK_DATA = new HashMap<String, Object>() {{
			put("_id", new TapStringValue(objectId.toHexString()).originValue(objectId).tapType(new TapString()).originType("ObjectID"));
			put("id", new TapNumberValue(1D));
			put("name", new TapStringValue("test1"));
			put("insert_dte", new TapDateTimeValue(new DateTime(TIME, 3)));
		}};
		TapInsertRecordEvent tapInsertRecordEvent;
		TapUpdateRecordEvent tapUpdateRecordEvent;

		@BeforeEach
		void beforeEach() {
			ReflectionTestUtils.setField(hazelcastBaseNode, "codecsFilterManager", ReflectionTestUtils.invokeMethod(hazelcastBaseNode, "initFilterCodec"));
			tapInsertRecordEvent = mock(TapInsertRecordEvent.class);
			when(tapInsertRecordEvent.getAfter()).thenReturn(AFTER_MOCK_DATA);
			when(tapInsertRecordEvent.getTableId()).thenReturn(TABLE_NAME);
			when(tapInsertRecordEvent.getReferenceTime()).thenReturn(TIME);

			tapUpdateRecordEvent = mock(TapUpdateRecordEvent.class);
			when(tapUpdateRecordEvent.getBefore()).thenReturn(BEFORE_MOCK_DATA);
			when(tapUpdateRecordEvent.getAfter()).thenReturn(AFTER_MOCK_DATA);
			when(tapUpdateRecordEvent.getTableId()).thenReturn(TABLE_NAME);
			when(tapUpdateRecordEvent.getReferenceTime()).thenReturn(TIME);
		}

		@Test
		void testTransformFromTapValueNullTapdataEvent() {
			HazelcastBaseNode.TapValueTransform actual = hazelcastBaseNode.transformFromTapValue(null);
			assertNull(actual);
		}

		@Test
		void testTransformFromTapValueNullTapEvent() {
			TapdataEvent tapdataEvent = new TapdataEvent();
			HazelcastBaseNode.TapValueTransform actual = hazelcastBaseNode.transformFromTapValue(tapdataEvent);
			assertNull(actual);
		}

		@Test
		void testTransformFromTapValueTapInsertRecordEvent() {
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapInsertRecordEvent);
			HazelcastBaseNode.TapValueTransform actual = hazelcastBaseNode.transformFromTapValue(tapdataEvent);
			assertNotNull(actual);
			assertNotNull(actual.getAfter());
			assertFalse(actual.getAfter().isEmpty());
			assertEquals(TapStringValue.class, actual.getAfter().get("_id").getClass());
			TapStringValue oid = (TapStringValue) actual.getAfter().get("_id");
			assertEquals(objectId, oid.getOriginValue());
			assertEquals("ObjectID", oid.getOriginType());
			assertNull(actual.getBefore());
			assertEquals(tapInsertRecordEvent, tapdataEvent.getTapEvent());
			assertEquals(Double.class, ((TapInsertRecordEvent) tapdataEvent.getTapEvent()).getAfter().get("id").getClass());
			assertEquals(String.class, ((TapInsertRecordEvent) tapdataEvent.getTapEvent()).getAfter().get("name").getClass());
			assertEquals(Instant.class, ((TapInsertRecordEvent) tapdataEvent.getTapEvent()).getAfter().get("insert_dte").getClass());
		}

		@Test
		void testTransformFromTapValueRetainsDateTimeMetadataWithoutOriginValue() {
			TapDateTimeValue source = new TapDateTimeValue(new DateTime(TIME, 3));
			source.setOriginType("timestamp with time zone");
			source.setTapType(new TapDateTime().withTimeZone(true).fraction(3));
			Map<String, Object> after = new HashMap<>();
			after.put("insert_dte", source);
			when(tapInsertRecordEvent.getAfter()).thenReturn(after);
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapInsertRecordEvent);

			HazelcastBaseNode.TapValueTransform actual = hazelcastBaseNode.transformFromTapValue(tapdataEvent);

			assertSame(source, actual.getAfter().get("insert_dte"));
			assertEquals(Instant.class, after.get("insert_dte").getClass());
		}

		@Test
		void testTransformFromTapValueTapUpdateRecordEvent() {
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapUpdateRecordEvent);
			HazelcastBaseNode.TapValueTransform actual = hazelcastBaseNode.transformFromTapValue(tapdataEvent);
			assertNotNull(actual);
			assertNotNull(actual.getBefore());
			assertFalse(actual.getBefore().isEmpty());
			assertEquals(TapStringValue.class, actual.getBefore().get("_id").getClass());
			TapStringValue beforeOid = (TapStringValue) actual.getBefore().get("_id");
			assertEquals(objectId, beforeOid.getOriginValue());
			assertEquals("ObjectID", beforeOid.getOriginType());
			assertNotNull(actual.getAfter());
			assertFalse(actual.getAfter().isEmpty());
			assertEquals(TapStringValue.class, actual.getAfter().get("_id").getClass());
			TapStringValue afterOid = (TapStringValue) actual.getAfter().get("_id");
			assertEquals(objectId, afterOid.getOriginValue());
			assertEquals("ObjectID", afterOid.getOriginType());
			assertEquals(tapUpdateRecordEvent, tapdataEvent.getTapEvent());
			assertEquals(Double.class, ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("id").getClass());
			assertEquals(String.class, ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("name").getClass());
			assertEquals(Instant.class, ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("insert_dte").getClass());
			assertEquals(Double.class, ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getAfter().get("id").getClass());
			assertEquals(String.class, ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getAfter().get("name").getClass());
			assertEquals(Instant.class, ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getAfter().get("insert_dte").getClass());
		}

		@Test
		void testTransformFromTapValueTapUpdateRecordEventWithoutAfter() {
			TapdataEvent tapdataEvent = new TapdataEvent();
			when(tapUpdateRecordEvent.getAfter()).thenReturn(null);
			tapdataEvent.setTapEvent(tapUpdateRecordEvent);
			HazelcastBaseNode.TapValueTransform actual = hazelcastBaseNode.transformFromTapValue(tapdataEvent);
			assertNotNull(actual);
			assertNull(actual.getAfter());
		}
	}

	@Nested
	@DisplayName("TransformToTapValue methods test")
	class TransformToTapValueTest {
		final Long TIME = 1700015312781L;
		final String TABLE_NAME = "test_table";
		final ObjectId objectId = new ObjectId("65546c165006f2da7ba64c73");
		final Map<String, Object> BEFORE_MOCK_DATA = new HashMap<String, Object>() {{
			put("_id", objectId.toHexString());
			put("id", 1D);
			put("name", "test");
			put("insert_dte", Instant.ofEpochMilli(TIME));
		}};
		final Map<String, Object> AFTER_MOCK_DATA = new HashMap<String, Object>() {{
			put("_id", objectId.toHexString());
			put("id", 1D);
			put("name", "test");
			put("insert_dte", Instant.ofEpochMilli(TIME));
		}};
		TapInsertRecordEvent tapInsertRecordEvent;
		TapUpdateRecordEvent tapUpdateRecordEvent;
		TapDeleteRecordEvent tapDeleteRecordEvent;
		TapTableMap<String, TapTable> tapTableMap;
		TapTable tapTable;

		@BeforeEach
		void beforeEach() {
			ReflectionTestUtils.setField(hazelcastBaseNode, "codecsFilterManager", ReflectionTestUtils.invokeMethod(hazelcastBaseNode, "initFilterCodec"));
			tapInsertRecordEvent = mock(TapInsertRecordEvent.class);
			when(tapInsertRecordEvent.getAfter()).thenReturn(AFTER_MOCK_DATA);
			when(tapInsertRecordEvent.getTableId()).thenReturn(TABLE_NAME);
			when(tapInsertRecordEvent.getReferenceTime()).thenReturn(TIME);

			tapUpdateRecordEvent = mock(TapUpdateRecordEvent.class);
			when(tapUpdateRecordEvent.getAfter()).thenReturn(AFTER_MOCK_DATA);
			when(tapUpdateRecordEvent.getBefore()).thenReturn(BEFORE_MOCK_DATA);
			when(tapUpdateRecordEvent.getTableId()).thenReturn(TABLE_NAME);
			when(tapUpdateRecordEvent.getReferenceTime()).thenReturn(TIME);

			tapDeleteRecordEvent = mock(TapDeleteRecordEvent.class);
			when(tapDeleteRecordEvent.getBefore()).thenReturn(BEFORE_MOCK_DATA);
			when(tapDeleteRecordEvent.getTableId()).thenReturn(TABLE_NAME);
			when(tapDeleteRecordEvent.getReferenceTime()).thenReturn(TIME);

			tapTable = new TapTable(TABLE_NAME);
			tapTable.setNameFieldMap(new LinkedHashMap<String, TapField>() {{
				put("_id", new TapField("_id", "ObjectID").tapType(new TapString()));
				put("id", new TapField("id", "Double").tapType(new TapNumber()));
				put("name", new TapField("name", "String").tapType(new TapString()));
				put("insert_dte", new TapField("insert_dte", "Date").tapType(new TapDateTime()));
			}});

			tapTableMap = mock(TapTableMap.class);
			when(tapTableMap.get(TABLE_NAME)).thenReturn(tapTable);
		}

		@Test
		void testTransformToTapValueNullTapTableMap() {
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapInsertRecordEvent);
			assertThrows(IllegalArgumentException.class, () -> hazelcastBaseNode.transformToTapValue(tapdataEvent, null, TABLE_NAME));
		}

		@Test
		void testTransformToTapValueNullTapTable() {
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapInsertRecordEvent);
			when(tapTableMap.get(TABLE_NAME)).thenReturn(null);
			assertThrows(IllegalArgumentException.class, () -> hazelcastBaseNode.transformToTapValue(tapdataEvent, tapTableMap, TABLE_NAME));
		}

		@Test
		void testTransformToTapValueNullNameFieldMap() {
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapInsertRecordEvent);
			tapTable.setNameFieldMap(null);
			assertThrows(IllegalArgumentException.class, () -> hazelcastBaseNode.transformToTapValue(tapdataEvent, tapTableMap, TABLE_NAME));
		}

		/**
		 * When not a TapRecordEvent then do nothing on TapdataEvent
		 */
		@Test
		void testTransformToTapValueNotTapRecordEvent() {
			TapdataEvent tapdataEvent = new TapdataEvent();
			TapCreateTableEvent tapCreateTableEvent = new TapCreateTableEvent();
			tapdataEvent.setTapEvent(tapCreateTableEvent);
			hazelcastBaseNode.transformToTapValue(tapdataEvent, tapTableMap, TABLE_NAME);
			assertEquals(tapCreateTableEvent, tapdataEvent.getTapEvent());
		}

		@Test
		void testTransformToTapValuePreservesLegacyNumericPrecision() {
			Long largeInteger = 9007199254740993L;
			BigDecimal preciseDecimal = new BigDecimal("123456789.0123456789");
			Map<String, Object> after = new LinkedHashMap<>();
			after.put("integer", largeInteger);
			after.put("decimal", preciseDecimal);
			tapTable.setNameFieldMap(new LinkedHashMap<>());
			tapTable.getNameFieldMap().put("integer", new TapField("integer", "bigint").tapType(new TapNumber()));
			tapTable.getNameFieldMap().put("decimal", new TapField("decimal", "decimal").tapType(new TapNumber()));
			when(tapInsertRecordEvent.getAfter()).thenReturn(after);
			TapdataEvent event = new TapdataEvent();
			event.setTapEvent(tapInsertRecordEvent);

			hazelcastBaseNode.transformToTapValue(event, tapTableMap, TABLE_NAME);

			assertSame(largeInteger, after.get("integer"));
			assertSame(preciseDecimal, after.get("decimal"));
		}

		@Test
		void testTransformToTapValueKeepsRawFloatingPointValues() {
			Double value = 1.234567890123D;
			Map<String, Object> after = new LinkedHashMap<>();
			after.put("single", value);
			after.put("double", value);
			tapTable.setNameFieldMap(new LinkedHashMap<>());
			tapTable.getNameFieldMap().put("single", new TapField("single", "real").tapType(new TapFloat()));
			tapTable.getNameFieldMap().put("double", new TapField("double", "double").tapType(new TapDouble()));
			when(tapInsertRecordEvent.getAfter()).thenReturn(after);
			TapdataEvent event = new TapdataEvent();
			event.setTapEvent(tapInsertRecordEvent);

			hazelcastBaseNode.transformToTapValue(event, tapTableMap, TABLE_NAME);

			assertEquals((double) value.floatValue(), after.get("single"));
			assertEquals(value, after.get("double"));
			assertFalse(after.get("single") instanceof TapValue);
			assertFalse(after.get("double") instanceof TapValue);
		}

		@Test
		void testTransformToTapValuePreservesDateTimeMetadataWhenConvertingToDateAndTime() {
			DateTime date = new DateTime(Instant.parse("2026-12-08T00:00:00Z"));
			DateTime time = new DateTime(Instant.parse("1970-01-01T12:01:23Z"));
			Map<String, Object> after = new LinkedHashMap<>();
			after.put("date", date);
			after.put("time", time);
			when(tapInsertRecordEvent.getAfter()).thenReturn(after);
			tapTable.setNameFieldMap(new LinkedHashMap<>());
			TapDate dateType = new TapDate();
			TapTime timeType = new TapTime().withTimeZone(true).fraction(6);
			tapTable.getNameFieldMap().put("date", new TapField("date", "date").tapType(dateType));
			tapTable.getNameFieldMap().put("time", new TapField("time", "time with time zone").tapType(timeType));

			TapDateTimeValue sourceDate = new TapDateTimeValue(new DateTime(Instant.parse("2026-12-08T00:00:00Z")));
			sourceDate.setOriginValue("source-date-value");
			sourceDate.setOriginType("source-date-type");
			sourceDate.setTapType(new TapDateTime().fraction(3));
			TapDateTimeValue sourceTime = new TapDateTimeValue(new DateTime(Instant.parse("2026-12-08T12:01:23Z")));
			sourceTime.setOriginValue("source-time-value");
			sourceTime.setOriginType("source-time-type");
			sourceTime.setTapType(new TapDateTime().withTimeZone(true).fraction(6));
			HazelcastBaseNode.TapValueTransform tapValueTransform = HazelcastBaseNode.TapValueTransform.create()
					.after(Map.of("date", sourceDate, "time", sourceTime));
			TapdataEvent event = new TapdataEvent();
			event.setTapEvent(tapInsertRecordEvent);

			hazelcastBaseNode.transformToTapValue(event, tapTableMap, TABLE_NAME, tapValueTransform);

			TapDateValue convertedDate = assertInstanceOf(TapDateValue.class, after.get("date"));
			assertEquals("source-date-value", convertedDate.getOriginValue());
			assertEquals("source-date-type", convertedDate.getOriginType());
			assertSame(dateType, convertedDate.getTapType());
			TapTimeValue convertedTime = assertInstanceOf(TapTimeValue.class, after.get("time"));
			assertEquals("source-time-value", convertedTime.getOriginValue());
			assertEquals("source-time-type", convertedTime.getOriginType());
			assertSame(timeType, convertedTime.getTapType());
		}

		@Test
		void testTransformToTapValueCompletesMetadataOnConvertedTemporalTapValues() {
			Map<String, Object> after = new LinkedHashMap<>();
			after.put("date", new TapDateValue(new DateTime(Instant.parse("2026-12-08T00:00:00Z"))));
			after.put("time", new TapTimeValue(new DateTime(Instant.parse("1970-01-01T12:01:23Z"))));
			when(tapInsertRecordEvent.getAfter()).thenReturn(after);
			tapTable.setNameFieldMap(new LinkedHashMap<>());
			TapDate dateType = new TapDate();
			TapTime timeType = new TapTime().withTimeZone(true).fraction(6);
			tapTable.getNameFieldMap().put("date", new TapField("date", "date").tapType(dateType));
			tapTable.getNameFieldMap().put("time", new TapField("time", "time with time zone").tapType(timeType));

			TapDateTimeValue sourceDate = new TapDateTimeValue(new DateTime(Instant.parse("2026-12-08T00:00:00Z")));
			sourceDate.setOriginValue("source-date-value");
			sourceDate.setOriginType("source-date-type");
			TapDateTimeValue sourceTime = new TapDateTimeValue(new DateTime(Instant.parse("2026-12-08T12:01:23Z")));
			sourceTime.setOriginValue("source-time-value");
			sourceTime.setOriginType("source-time-type");
			HazelcastBaseNode.TapValueTransform tapValueTransform = HazelcastBaseNode.TapValueTransform.create()
					.after(Map.of("date", sourceDate, "time", sourceTime));
			TapdataEvent event = new TapdataEvent();
			event.setTapEvent(tapInsertRecordEvent);

			hazelcastBaseNode.transformToTapValue(event, tapTableMap, TABLE_NAME, tapValueTransform);

			TapDateValue convertedDate = assertInstanceOf(TapDateValue.class, after.get("date"));
			assertEquals("source-date-value", convertedDate.getOriginValue());
			assertEquals("source-date-type", convertedDate.getOriginType());
			assertSame(dateType, convertedDate.getTapType());
			TapTimeValue convertedTime = assertInstanceOf(TapTimeValue.class, after.get("time"));
			assertEquals("source-time-value", convertedTime.getOriginValue());
			assertEquals("source-time-type", convertedTime.getOriginType());
			assertSame(timeType, convertedTime.getTapType());
		}

		@Test
		void testTransformToTapValueThreeParamWhenInsert() {
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapInsertRecordEvent);
			hazelcastBaseNode.transformToTapValue(tapdataEvent, tapTableMap, TABLE_NAME);
			assertEquals(tapInsertRecordEvent, tapdataEvent.getTapEvent());
			assertEquals(4, ((TapInsertRecordEvent) tapdataEvent.getTapEvent()).getAfter().size());
			Object actualOid = ((TapInsertRecordEvent) tapdataEvent.getTapEvent()).getAfter().get("_id");
			assertEquals(String.class, actualOid.getClass());
			assertEquals(objectId.toHexString(), actualOid);
			assertEquals(1D, ((TapInsertRecordEvent) tapdataEvent.getTapEvent()).getAfter().get("id"));
			assertEquals("test", ((TapInsertRecordEvent) tapdataEvent.getTapEvent()).getAfter().get("name"));
			Object actualInsertDteObj = ((TapInsertRecordEvent) tapdataEvent.getTapEvent()).getAfter().get("insert_dte");
			assertEquals(TapDateTimeValue.class, actualInsertDteObj.getClass());
			TapDateTimeValue actualInsertDte = (TapDateTimeValue) actualInsertDteObj;
			assertEquals(new DateTime(TIME), actualInsertDte.getValue());
			assertEquals(Instant.ofEpochMilli(TIME), actualInsertDte.getOriginValue());
		}

		@Test
		void testTransformToTapValueThreeParamWhenUpdate() {
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapUpdateRecordEvent);
			hazelcastBaseNode.transformToTapValue(tapdataEvent, tapTableMap, TABLE_NAME);
			assertEquals(tapUpdateRecordEvent, tapdataEvent.getTapEvent());
			assertEquals(4, ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getBefore().size());
			Object actualOid = ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("_id");
			assertEquals(String.class, actualOid.getClass());
			assertEquals(objectId.toHexString(), actualOid);
			assertEquals(1D, ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("id"));
			assertEquals("test", ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("name"));
			Object actualInsertDteObj = ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("insert_dte");
			assertEquals(TapDateTimeValue.class, actualInsertDteObj.getClass());
			TapDateTimeValue actualInsertDte = (TapDateTimeValue) actualInsertDteObj;
			assertEquals(new DateTime(TIME), actualInsertDte.getValue());
			assertEquals(Instant.ofEpochMilli(TIME), actualInsertDte.getOriginValue());
		}

		@Test
		void testTransformToTapValueThreeParamWhenDelete() {
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapDeleteRecordEvent);
			hazelcastBaseNode.transformToTapValue(tapdataEvent, tapTableMap, TABLE_NAME);
			assertEquals(tapDeleteRecordEvent, tapdataEvent.getTapEvent());
			assertEquals(4, ((TapDeleteRecordEvent) tapdataEvent.getTapEvent()).getBefore().size());
			Object actualOid = ((TapDeleteRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("_id");
			assertEquals(String.class, actualOid.getClass());
			assertEquals(objectId.toHexString(), actualOid);
			assertEquals(1D, ((TapDeleteRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("id"));
			assertEquals("test", ((TapDeleteRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("name"));
			Object actualInsertDteObj = ((TapDeleteRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("insert_dte");
			assertEquals(TapDateTimeValue.class, actualInsertDteObj.getClass());
			TapDateTimeValue actualInsertDte = (TapDateTimeValue) actualInsertDteObj;
			assertEquals(new DateTime(TIME), actualInsertDte.getValue());
			assertEquals(Instant.ofEpochMilli(TIME), actualInsertDte.getOriginValue());
		}

		@Test
		void testTransformToTapValueFourParamWhenInsert() {
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapInsertRecordEvent);
			HazelcastBaseNode.TapValueTransform tapValueTransform = new HazelcastBaseNode.TapValueTransform();
			tapValueTransform.after(new HashMap<String, TapValue<?, ?>>() {{
				put("_id", new TapStringValue(objectId.toHexString()).originValue(objectId).tapType(new TapString()).originType("ObjectID"));
			}});
			hazelcastBaseNode.transformToTapValue(tapdataEvent, tapTableMap, TABLE_NAME, tapValueTransform);
			assertEquals(tapInsertRecordEvent, tapdataEvent.getTapEvent());
			assertEquals(4, ((TapInsertRecordEvent) tapdataEvent.getTapEvent()).getAfter().size());
			Object actualOid = ((TapInsertRecordEvent) tapdataEvent.getTapEvent()).getAfter().get("_id");
			assertEquals(TapStringValue.class, actualOid.getClass());
			assertEquals(objectId.toHexString(), ((TapStringValue) actualOid).getValue());
			assertEquals(objectId, ((TapStringValue) actualOid).getOriginValue());
			assertEquals("ObjectID", ((TapStringValue) actualOid).getOriginType());
			assertEquals(TapString.class, ((TapStringValue) actualOid).getTapType().getClass());
			assertEquals(1D, ((TapInsertRecordEvent) tapdataEvent.getTapEvent()).getAfter().get("id"));
			assertEquals("test", ((TapInsertRecordEvent) tapdataEvent.getTapEvent()).getAfter().get("name"));
			Object actualInsertDteObj = ((TapInsertRecordEvent) tapdataEvent.getTapEvent()).getAfter().get("insert_dte");
			assertEquals(TapDateTimeValue.class, actualInsertDteObj.getClass());
			TapDateTimeValue actualInsertDte = (TapDateTimeValue) actualInsertDteObj;
			assertEquals(new DateTime(TIME), actualInsertDte.getValue());
			assertEquals(Instant.ofEpochMilli(TIME), actualInsertDte.getOriginValue());
		}

		@Test
		void testTransformToTapValueFourParamWhenUpdate() {
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapUpdateRecordEvent);
			HazelcastBaseNode.TapValueTransform tapValueTransform = new HazelcastBaseNode.TapValueTransform();
			tapValueTransform.before(new HashMap<String, TapValue<?, ?>>() {{
				put("_id", new TapStringValue(objectId.toHexString()).originValue(objectId).tapType(new TapString()).originType("ObjectID"));
			}});
			hazelcastBaseNode.transformToTapValue(tapdataEvent, tapTableMap, TABLE_NAME, tapValueTransform);
			assertEquals(tapUpdateRecordEvent, tapdataEvent.getTapEvent());
			assertEquals(4, ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getBefore().size());
			Object actualOid = ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("_id");
			assertEquals(TapStringValue.class, actualOid.getClass());
			assertEquals(objectId.toHexString(), ((TapStringValue) actualOid).getValue());
			assertEquals(objectId, ((TapStringValue) actualOid).getOriginValue());
			assertEquals("ObjectID", ((TapStringValue) actualOid).getOriginType());
			assertEquals(TapString.class, ((TapStringValue) actualOid).getTapType().getClass());
			assertEquals(1D, ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("id"));
			assertEquals("test", ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("name"));
			Object actualInsertDteObj = ((TapUpdateRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("insert_dte");
			assertEquals(TapDateTimeValue.class, actualInsertDteObj.getClass());
			TapDateTimeValue actualInsertDte = (TapDateTimeValue) actualInsertDteObj;
			assertEquals(new DateTime(TIME), actualInsertDte.getValue());
			assertEquals(Instant.ofEpochMilli(TIME), actualInsertDte.getOriginValue());
		}

		@Test
		void testTransformToTapValueFourParamWhenDelete() {
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapDeleteRecordEvent);
			HazelcastBaseNode.TapValueTransform tapValueTransform = new HazelcastBaseNode.TapValueTransform();
			tapValueTransform.before(new HashMap<String, TapValue<?, ?>>() {{
				put("_id", new TapStringValue(objectId.toHexString()).originValue(objectId).tapType(new TapString()).originType("ObjectID"));
			}});
			hazelcastBaseNode.transformToTapValue(tapdataEvent, tapTableMap, TABLE_NAME, tapValueTransform);
			assertEquals(tapDeleteRecordEvent, tapdataEvent.getTapEvent());
			assertEquals(4, ((TapDeleteRecordEvent) tapdataEvent.getTapEvent()).getBefore().size());
			Object actualOid = ((TapDeleteRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("_id");
			assertEquals(TapStringValue.class, actualOid.getClass());
			assertEquals(objectId.toHexString(), ((TapStringValue) actualOid).getValue());
			assertEquals(objectId, ((TapStringValue) actualOid).getOriginValue());
			assertEquals("ObjectID", ((TapStringValue) actualOid).getOriginType());
			assertEquals(TapString.class, ((TapStringValue) actualOid).getTapType().getClass());
			assertEquals(1D, ((TapDeleteRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("id"));
			assertEquals("test", ((TapDeleteRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("name"));
			Object actualInsertDteObj = ((TapDeleteRecordEvent) tapdataEvent.getTapEvent()).getBefore().get("insert_dte");
			assertEquals(TapDateTimeValue.class, actualInsertDteObj.getClass());
			TapDateTimeValue actualInsertDte = (TapDateTimeValue) actualInsertDteObj;
			assertEquals(new DateTime(TIME), actualInsertDte.getValue());
			assertEquals(Instant.ofEpochMilli(TIME), actualInsertDte.getOriginValue());
		}
	}

	@Nested
	class TapEvent2MessageAndMessage2TapEventTest {
		final Long TIME = 1700015312781L;
		final String TABLE_NAME = "test_table";
		final ObjectId objectId = new ObjectId("65546c165006f2da7ba64c73");
		final Map<String, Object> MOCK_DATA = new HashMap<String, Object>() {{
			put("_id", objectId.toHexString());
			put("id", 1D);
			put("name", "test");
			put("insert_dte", Instant.ofEpochMilli(TIME));
		}};
		final Map<String, Object> INFO_MAP = new HashMap<String, Object>() {{
			put("test", "test");
		}};
		TapInsertRecordEvent tapInsertRecordEvent;

		@BeforeEach
		void beforeEach() {
			tapInsertRecordEvent = mock(TapInsertRecordEvent.class);
			when(tapInsertRecordEvent.getAfter()).thenReturn(MOCK_DATA);
			when(tapInsertRecordEvent.getTableId()).thenReturn(TABLE_NAME);
			when(tapInsertRecordEvent.getReferenceTime()).thenReturn(TIME);
			when(tapInsertRecordEvent.getInfo()).thenReturn(INFO_MAP);
			when(tapInsertRecordEvent.getTime()).thenReturn(TIME);
		}

		@Test
		void testTapEvent2MessageNullTapRecordEvent() {
			MessageEntity actual = hazelcastBaseNode.tapEvent2Message(null);
			assertNull(actual);
		}

		@Test
		void testTapEvent2Message() {
			MessageEntity actual = hazelcastBaseNode.tapEvent2Message(tapInsertRecordEvent);
			assertNotNull(actual);
			assertEquals(MessageEntity.class, actual.getClass());
			assertEquals(MOCK_DATA, actual.getAfter());
			assertEquals(TABLE_NAME, actual.getTableName());
			assertEquals(TIME, actual.getTimestamp());
			assertEquals("i", actual.getOp());
			assertEquals(INFO_MAP, actual.getInfo());
			assertEquals(TIME, actual.getTime());
		}

		@Test
		void testTapEvent2MessageForUpdateEvent() {
			TapUpdateRecordEvent tapUpdateRecordEvent = mock(TapUpdateRecordEvent.class);
			when(tapUpdateRecordEvent.getAfter()).thenReturn(MOCK_DATA);
			when(tapUpdateRecordEvent.getTableId()).thenReturn(TABLE_NAME);
			when(tapUpdateRecordEvent.getReferenceTime()).thenReturn(TIME);
			when(tapUpdateRecordEvent.getInfo()).thenReturn(INFO_MAP);
			when(tapUpdateRecordEvent.getTime()).thenReturn(TIME);
			MessageEntity actual = hazelcastBaseNode.tapEvent2Message(tapUpdateRecordEvent);
			assertNotNull(actual);
			assertEquals(MessageEntity.class, actual.getClass());
			assertEquals(MOCK_DATA, actual.getAfter());
			assertEquals(TABLE_NAME, actual.getTableName());
			assertEquals(TIME, actual.getTimestamp());
			assertEquals("u", actual.getOp());
			assertEquals(INFO_MAP, actual.getInfo());
			assertEquals(TIME, actual.getTime());
			assertEquals(Collections.emptyList(), actual.getBeforeIllegalDateFieldName());
			assertEquals(Collections.emptyList(), actual.getAfterIllegalDateFieldName());
		}

		@Test
		void testMessage2TapEventNullMessageEntity() {
			TapRecordEvent actual = hazelcastBaseNode.message2TapEvent(null);
			assertNull(actual);
		}

		@Test
		void testMessage2TapEventWhenInsert() {
			MessageEntity messageEntity = new MessageEntity("i", MOCK_DATA, TABLE_NAME);
			messageEntity.setInfo(INFO_MAP);
			messageEntity.setTimestamp(TIME);
			messageEntity.setTime(TIME);
			TapRecordEvent actual = hazelcastBaseNode.message2TapEvent(messageEntity);
			assertNotNull(actual);
			assertEquals(TapInsertRecordEvent.class, actual.getClass());
			TapInsertRecordEvent tapRecordEvent = (TapInsertRecordEvent) actual;
			assertEquals(MOCK_DATA, tapRecordEvent.getAfter());
			assertEquals(TABLE_NAME, tapRecordEvent.getTableId());
			assertEquals(TIME, tapRecordEvent.getReferenceTime());
			assertEquals(TIME, tapRecordEvent.getTime());
			assertEquals(INFO_MAP, tapRecordEvent.getInfo());
		}

		@Test
		void testMessage2TapEventWhenUpdate() {
			MessageEntity messageEntity = new MessageEntity("u", MOCK_DATA, TABLE_NAME);
			messageEntity.setInfo(INFO_MAP);
			messageEntity.setTimestamp(TIME);
			messageEntity.setBefore(MOCK_DATA);
			messageEntity.setTime(TIME);
			messageEntity.setBeforeIllegalDateFieldName(Collections.singletonList("insert_dte"));
			messageEntity.setAfterIllegalDateFieldName(Collections.singletonList("insert_dte"));
			TapRecordEvent actual = hazelcastBaseNode.message2TapEvent(messageEntity);
			assertNotNull(actual);
			assertEquals(TapUpdateRecordEvent.class, actual.getClass());
			TapUpdateRecordEvent tapRecordEvent = (TapUpdateRecordEvent) actual;
			assertEquals(MOCK_DATA, tapRecordEvent.getAfter());
			assertEquals(MOCK_DATA, tapRecordEvent.getBefore());
			assertEquals(TABLE_NAME, tapRecordEvent.getTableId());
			assertEquals(TIME, tapRecordEvent.getReferenceTime());
			assertEquals(TIME, tapRecordEvent.getTime());
			assertEquals(INFO_MAP, tapRecordEvent.getInfo());
		}

		@Test
		void testMessage2TapEventWhenDelete() {
			MessageEntity messageEntity = new MessageEntity("d", null, TABLE_NAME);
			messageEntity.setInfo(INFO_MAP);
			messageEntity.setTimestamp(TIME);
			messageEntity.setBefore(MOCK_DATA);
			messageEntity.setTime(TIME);
			TapRecordEvent actual = hazelcastBaseNode.message2TapEvent(messageEntity);
			assertNotNull(actual);
			assertEquals(TapDeleteRecordEvent.class, actual.getClass());
			TapDeleteRecordEvent tapRecordEvent = (TapDeleteRecordEvent) actual;
			assertEquals(MOCK_DATA, tapRecordEvent.getBefore());
			assertEquals(TABLE_NAME, tapRecordEvent.getTableId());
			assertEquals(TIME, tapRecordEvent.getReferenceTime());
			assertEquals(TIME, tapRecordEvent.getTime());
			assertEquals(INFO_MAP, tapRecordEvent.getInfo());
		}

		@Test
		void testMessage2TapEventWhenInvalidOp() {
			MessageEntity messageEntity = new MessageEntity("invalid_op", MOCK_DATA, TABLE_NAME);
			assertThrows(IllegalArgumentException.class, () -> hazelcastBaseNode.message2TapEvent(messageEntity));
		}

		@Test
		void testMessage2TapEventWhenNotDmlOp() {
			MessageEntity messageEntity = new MessageEntity(OperationType.DDL.getOp(), MOCK_DATA, TABLE_NAME);
			TapRecordEvent tapRecordEvent = hazelcastBaseNode.message2TapEvent(messageEntity);
			assertNull(tapRecordEvent);
		}
	}

	@Nested
	class GetTableNameTest {
		final String TABLE_NAME1 = "test_table1";
		final String TABLE_NAME2 = "test_table2";
		TapInsertRecordEvent tapInsertRecordEvent;
		HeartbeatEvent heartbeatEvent;
		MessageEntity messageEntity;
		TapdataEvent tapdataEvent;

		@BeforeEach
		void beforeEach() {
			messageEntity = mock(MessageEntity.class);
			when(messageEntity.getTableName()).thenReturn(TABLE_NAME1);
			tapInsertRecordEvent = mock(TapInsertRecordEvent.class);
			when(tapInsertRecordEvent.getTableId()).thenReturn(TABLE_NAME2);
			heartbeatEvent = mock(HeartbeatEvent.class);
			tapdataEvent = mock(TapdataEvent.class);
		}

		@Test
		void testGetTableNameOnlyHaveMessageEntity() {
			when(tapdataEvent.getMessageEntity()).thenReturn(messageEntity);
			when(tapdataEvent.getTapEvent()).thenReturn(null);
			String tableName = hazelcastBaseNode.getTableName(tapdataEvent);
			verify(tapdataEvent, new Times(1)).getMessageEntity();
			assertNotNull(tableName);
			assertEquals(TABLE_NAME1, tableName);
		}

		@Test
		void testGetTableNameOnlyHaveTapEvent() {
			when(tapdataEvent.getMessageEntity()).thenReturn(null);
			when(tapdataEvent.getTapEvent()).thenReturn(tapInsertRecordEvent);
			tapdataEvent.setTapEvent(tapInsertRecordEvent);
			String tableName = hazelcastBaseNode.getTableName(tapdataEvent);
			verify(tapdataEvent, new Times(1)).getTapEvent();
			assertNotNull(tableName);
			assertEquals(TABLE_NAME2, tableName);
		}

		@Test
		void testGetTableNameBothHaveMessageEntityAndTapEvent() {
			when(tapdataEvent.getMessageEntity()).thenReturn(messageEntity);
			when(tapdataEvent.getTapEvent()).thenReturn(tapInsertRecordEvent);
			tapdataEvent.setTapEvent(tapInsertRecordEvent);
			String tableName = hazelcastBaseNode.getTableName(tapdataEvent);
			verify(tapdataEvent, new Times(1)).getTapEvent();
			assertNotNull(tableName);
			assertEquals(TABLE_NAME1, tableName);
		}

		@Test
		void testGetTableNameWithNullTapdataEvent() {
			String tableName = hazelcastBaseNode.getTableName(null);
			assertNotNull(tableName);
			assertEquals("", tableName);
		}

		@Test
		void testGetTableNameNotTapBaseEvent() {
			when(tapdataEvent.getMessageEntity()).thenReturn(null);
			when(tapdataEvent.getTapEvent()).thenReturn(heartbeatEvent);
			String tableName = hazelcastBaseNode.getTableName(tapdataEvent);
			assertNotNull(tableName);
			assertEquals("", tableName);
		}
	}

	@Nested
	class OfferTest {
		TapdataEvent tapdataEvent;
		Outbox outbox;

		@BeforeEach
		void beforeEach() {
			CommonUtils.setProperty("test_prop", "false");
			tapdataEvent = new TapdataEvent();
			outbox = mock(Outbox.class);
			when(outbox.bucketCount()).thenReturn(1);
			when(mockHazelcastBaseNode.getOutboxAndCheckNullable()).thenReturn(outbox);
			when(mockHazelcastBaseNode.offer(any())).thenCallRealMethod();
		}

		@Test
		void testOfferWhenTryEmitReturnTrue() {
			when(mockHazelcastBaseNode.tryEmit(tapdataEvent, 1)).thenReturn(true);
			Node node = mock(Node.class);
			when(node.getId()).thenReturn(new ObjectId().toHexString());
			when(mockHazelcastBaseNode.getNode()).thenReturn(node);
			boolean actual = mockHazelcastBaseNode.offer(tapdataEvent);
			assertTrue(actual);
		}

		@Test
		void testOfferWhenTryEmitReturnFalse() {
			Node node = mock(Node.class);
			when(node.getId()).thenReturn(new ObjectId().toHexString());
			when(mockHazelcastBaseNode.getNode()).thenReturn(node);
			when(mockHazelcastBaseNode.tryEmit(tapdataEvent, 1)).thenReturn(false);
			boolean actual = mockHazelcastBaseNode.offer(tapdataEvent);
			assertFalse(actual);
		}

		@Test
		void testOfferWhenTapdataEventIsNull() {
			boolean actual = mockHazelcastBaseNode.offer(null);
			assertTrue(actual);
		}
	}

	@Nested
	class InitMonitorTest {
		@Test
		void testInitMonitor() {
			MonitorManager monitorManager = hazelcastBaseNode.initMonitor();
			assertNotNull(monitorManager);
		}
	}

	@Nested
	class StartMonitorIfNeedTest {
		MonitorManager monitorManager;
		HazelcastInstance hazelcastInstance;
		JetService jetService;
		Job job;
		private Object[] startMonitorArgs;
		Monitor jetJobStatusMonitor;

		@BeforeEach
		@SneakyThrows
		void beforeEach() {
			job = mock(Job.class);
			jetService = mock(JetService.class);
			when(jetService.getJob(anyLong())).thenReturn(job);
			hazelcastInstance = mock(HazelcastInstance.class);
			when(hazelcastInstance.getJet()).thenReturn(jetService);
			when(jetContext.hazelcastInstance()).thenReturn(hazelcastInstance);
			when(jetContext.jobId()).thenReturn(1L);
			monitorManager = mock(MonitorManager.class);
			startMonitorArgs = new Object[]{job, tableNode.getId()};
			doAnswer(invocationOnMock -> null).when(monitorManager)
					.startMonitor(MonitorManager.MonitorType.JET_JOB_STATUS_MONITOR, startMonitorArgs);
			jetJobStatusMonitor = mock(JetJobStatusMonitor.class);
			when(monitorManager.getMonitorByType(MonitorManager.MonitorType.JET_JOB_STATUS_MONITOR)).thenReturn(jetJobStatusMonitor);
			ReflectionTestUtils.setField(hazelcastBaseNode, "monitorManager", monitorManager);
		}

		@Test
		@SneakyThrows
		void testStartMonitorIfNeedWhenNotTestTask() {
			hazelcastBaseNode.startMonitorIfNeed(jetContext);
			verify(monitorManager, new Times(1)).startMonitor(MonitorManager.MonitorType.JET_JOB_STATUS_MONITOR, startMonitorArgs);
			assertEquals(jetJobStatusMonitor, ReflectionTestUtils.getField(hazelcastBaseNode, "jetJobStatusMonitor"));
		}

		@Test
		@SneakyThrows
		void testStartMonitorIfNeedWhenTestTask() {
			taskDto.setSyncType(TaskDto.SYNC_TYPE_TEST_RUN);
			hazelcastBaseNode.startMonitorIfNeed(jetContext);
			verify(monitorManager, new Times(0)).startMonitor(MonitorManager.MonitorType.JET_JOB_STATUS_MONITOR, startMonitorArgs);
			assertNull(ReflectionTestUtils.getField(hazelcastBaseNode, "jetJobStatusMonitor"));
		}

		@Test
		@SneakyThrows
		void testStartMonitorIfNeedWhenDeduceSchemaTask() {
			taskDto.setSyncType(TaskDto.SYNC_TYPE_DEDUCE_SCHEMA);
			hazelcastBaseNode.startMonitorIfNeed(jetContext);
			verify(monitorManager, new Times(0)).startMonitor(MonitorManager.MonitorType.JET_JOB_STATUS_MONITOR, startMonitorArgs);
			assertNull(ReflectionTestUtils.getField(hazelcastBaseNode, "jetJobStatusMonitor"));
		}

		@Test
		@SneakyThrows
		void testStartMonitorIfNeedError() {
			NullPointerException nullPointerException = new NullPointerException();
			doThrow(nullPointerException).when(monitorManager)
					.startMonitor(MonitorManager.MonitorType.JET_JOB_STATUS_MONITOR, startMonitorArgs);
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> hazelcastBaseNode.startMonitorIfNeed(jetContext));
			assertEquals(TaskProcessorExCode_11.START_JET_JOB_STATUS_MONITOR_FAILED, tapCodeException.getCode());
			assertEquals(nullPointerException, tapCodeException.getCause());
		}
	}

	@Nested
	class ExecuteAspectOnInitTest {
		AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
		private AtomicBoolean observe;

		@BeforeEach
		void beforeEach() {
			observe = new AtomicBoolean(false);
		}

		@Test
		void testExecuteAspectOnInit() {
			aspectManager.registerAspectObserver(DataNodeInitAspect.class, 1, aspect -> observe.compareAndSet(false, true));
			DataProcessorContext dataProcessorContext = mock(DataProcessorContext.class);
			when(dataProcessorContext.getNode()).thenReturn((Node) tableNode);
			ReflectionTestUtils.setField(hazelcastBaseNode, "processorBaseContext", dataProcessorContext);
			assertDoesNotThrow(hazelcastBaseNode::executeAspectOnInit);
			assertTrue(observe.get());
		}

		@Test
		void testExecuteAspectOnInitProcessorNode() {
			aspectManager.registerAspectObserver(ProcessorNodeInitAspect.class, 1, aspect -> observe.compareAndSet(false, true));
			MockProcessorNode mockProcessorNode = new MockProcessorNode(processorBaseContext);
			assertDoesNotThrow(mockProcessorNode::executeAspectOnInit);
			assertTrue(observe.get());
		}
	}

	@Nested
	class InitExternalStorageTest {
		@Test
		void testInitExternalStorage() {
			ReflectionTestUtils.setField(hazelcastBaseNode, "clientMongoOperator", mockClientMongoOperator);
			ExternalStorageDto mockExternalStorage = new ExternalStorageDto();
			mockExternalStorage.setId(new ObjectId());
			TaskConfig taskConfig = TaskConfig.create();
			Map<String, ExternalStorageDto> externalStorageDtoMap = new HashMap<>();
			externalStorageDtoMap.put(mockExternalStorage.getId().toHexString(), mockExternalStorage);
			taskConfig.externalStorageDtoMap(externalStorageDtoMap);
			when(processorBaseContext.getTaskConfig()).thenReturn(taskConfig);
			List<Node> nodes = mock(ArrayList.class);
			when(processorBaseContext.getNodes()).thenReturn(nodes);
			try (MockedStatic<ExternalStorageUtil> externalStorageUtilMockedStatic = mockStatic(ExternalStorageUtil.class)) {
				externalStorageUtilMockedStatic.when(() -> ExternalStorageUtil.getExternalStorage(
						externalStorageDtoMap, tableNode, mockClientMongoOperator, nodes, null
				)).thenReturn(mockExternalStorage);
				ExternalStorageDto externalStorageDto = hazelcastBaseNode.initExternalStorage();
				assertEquals(mockExternalStorage, externalStorageDto);
			}
		}
	}

	@Nested
	class InitSettingServiceTest {
		@Test
		void testInitSettingService() {
			ReflectionTestUtils.setField(hazelcastBaseNode, "clientMongoOperator", mockClientMongoOperator);
			SettingService actual = hazelcastBaseNode.initSettingService();
			assertNotNull(actual);
			assertEquals(mockClientMongoOperator, ReflectionTestUtils.getField(actual, "clientMongoOperator"));
		}

		@Test
		void testInitSettingServiceClientMongoOperatorIsNull() {
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> hazelcastBaseNode.initSettingService());
			assertEquals("11018", tapCodeException.getCode());
		}
	}

	@Nested
	class InitClientMongoOperatorTest {
		@Test
		void testInitClientMongoOperator() {
			try (MockedStatic<BeanUtil> beanUtilMockedStatic = mockStatic(BeanUtil.class)) {
				beanUtilMockedStatic.when(() -> BeanUtil.getBean(ClientMongoOperator.class)).thenReturn(mockClientMongoOperator);
				ClientMongoOperator actual = hazelcastBaseNode.initClientMongoOperator();
				assertEquals(mockClientMongoOperator, actual);
			}
		}
	}

	@Nested
	class InitObsLoggerTest {
		@Test
		void testInitObsLogger() {
			ObsLoggerFactory obsLoggerFactory = mock(ObsLoggerFactory.class);
			when(obsLoggerFactory.getObsLogger(processorBaseContext.getTaskDto(),
					processorBaseContext.getNode().getId(),
					processorBaseContext.getNode().getName())).thenReturn(mockObsLogger);
			when(obsLoggerFactory.getObsLogger(processorBaseContext.getTaskDto(),
					processorBaseContext.getNode().getId(),
					processorBaseContext.getNode().getName(), null)).thenReturn(mockObsLogger);
			try (MockedStatic<ObsLoggerFactory> obsLoggerFactoryMockedStatic = mockStatic(ObsLoggerFactory.class)) {
				obsLoggerFactoryMockedStatic.when(ObsLoggerFactory::getInstance).thenReturn(obsLoggerFactory);
				ObsLogger actual = hazelcastBaseNode.initObsLogger();
				assertEquals(mockObsLogger, actual);
			}
		}
	}

	@Nested
	class TryEmitTest {
		TapdataEvent tapdataEvent;
		Outbox mockOutBox;

		@BeforeEach
		void beforeEach() {
			tapdataEvent = new TapdataEvent();
			mockOutBox = mock(Outbox.class);
			ReflectionTestUtils.setField(hazelcastBaseNode, "outbox", mockOutBox);
			ReflectionTestUtils.setField(hazelcastBaseNode, "bucketIndex", 0);
		}

		@Test
		void testTryEmit() {
			when(mockOutBox.offer(any(TapdataEvent.class))).thenReturn(true);
			boolean actual = hazelcastBaseNode.tryEmit(tapdataEvent, 1);
			assertTrue(actual);
		}

		@Test
		void testTryEmitTwoBucketSuccess() {
			when(mockOutBox.offer(anyInt(), any(TapdataEvent.class))).thenReturn(true);
			boolean actual = hazelcastBaseNode.tryEmit(tapdataEvent, 2);
			assertTrue(actual);
		}

		@Test
		void testTryEmitTwoBucketOneFail() {
			TapdataEvent spyTapdataEvent = spy(tapdataEvent);
			when(spyTapdataEvent.clone()).thenReturn(tapdataEvent);
			when(mockOutBox.offer(0, tapdataEvent)).thenReturn(true);
			when(mockOutBox.offer(1, tapdataEvent)).thenReturn(false);
			boolean actual = hazelcastBaseNode.tryEmit(spyTapdataEvent, 2);
			assertFalse(actual);
		}

		@Test
		void testTryEmitEventIsNull() {
			boolean actual = hazelcastBaseNode.tryEmit(null, 1);
			assertTrue(actual);
			verify(mockOutBox, new Times(0)).offer(tapdataEvent);
		}
	}

	@Nested
	class GetOutboxAndCheckNullableTest {
		@Test
		void testGetOutboxAndCheckNullable() {
			Outbox mockOutbox = mock(Outbox.class);
			ReflectionTestUtils.setField(hazelcastBaseNode, "outbox", mockOutbox);
			Outbox actual = hazelcastBaseNode.getOutboxAndCheckNullable();
			assertNotNull(actual);
			assertEquals(mockOutbox, actual);
		}

		@Test
		void testGetOutboxAndCheckNullableWhenOutboxIsNull() {
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> hazelcastBaseNode.getOutboxAndCheckNullable());
			assertEquals(TaskProcessorExCode_11.OUTBOX_IS_NULL_WHEN_OFFER, tapCodeException.getCode());
			assertNotNull(tapCodeException.getMessage());
		}
	}

	@Nested
	class DoCloseTest {

		TapTableMap tapTableMap;
		MonitorManager monitorManager;
		ObsLogger mockObsLogger;

		@BeforeEach
		void beforeEach() {
			mockObsLogger = mock(ObsLogger.class);
			ReflectionTestUtils.setField(hazelcastBaseNode, "obsLogger", mockObsLogger);
			tapTableMap = mock(TapTableMap.class);
			when(processorBaseContext.getTapTableMap()).thenReturn(tapTableMap);
			monitorManager = mock(MonitorManager.class);
			ReflectionTestUtils.setField(hazelcastBaseNode, "monitorManager", monitorManager);
		}

		@Test
		@SneakyThrows
		void testDoClose() {
			hazelcastBaseNode.doClose();
			verify(tapTableMap, new Times(1)).reset();
			verify(monitorManager, new Times(1)).close();
			verify(mockObsLogger, new Times(2)).trace(anyString());
		}

		@Test
		void testDoCloseTapTableMapIsNull() {
			when(processorBaseContext.getTapTableMap()).thenReturn(null);
			assertDoesNotThrow(() -> hazelcastBaseNode.doClose());
			verify(mockObsLogger, new Times(2)).trace(anyString());
		}

		@Test
		void testDoCloseResetTapTableMapError() {
			doThrow(new RuntimeException("test")).when(tapTableMap).reset();
			assertDoesNotThrow(() -> hazelcastBaseNode.doClose());
			verify(mockObsLogger, new Times(1)).warn(anyString());
		}

		@Test
		void testDoCloseResetMonitorManagerIsNull() {
			ReflectionTestUtils.setField(hazelcastBaseNode, "monitorManager", null);
			assertDoesNotThrow(() -> hazelcastBaseNode.doClose());
			verify(mockObsLogger, new Times(2)).trace(anyString());
		}

		@Test
		@SneakyThrows
		void testDoCloseResetCloseMonitorManagerError() {
			doThrow(new RuntimeException("test")).when(monitorManager).close();
			assertDoesNotThrow(() -> hazelcastBaseNode.doClose());
			verify(mockObsLogger, new Times(1)).warn(anyString());
		}
	}

	@Nested
	@DisplayName("Close method test")
	class CloseTest {

		private TapdataTaskScheduler tapdataTaskScheduler;

		@BeforeEach
		void beforeEach() {
			Map taskClientMap = mock(Map.class);
			TaskClient taskClient = mock(TaskClient.class);
			when(taskClient.getTask()).thenReturn(taskDto);
			when(taskClientMap.get(processorBaseContext.getTaskDto().getId().toHexString())).thenReturn(taskClient);
			tapdataTaskScheduler = mock(TapdataTaskScheduler.class);
			when(tapdataTaskScheduler.getTaskClientMap()).thenReturn(taskClientMap);
			hazelcastBaseNode = spy(hazelcastBaseNode);
		}

		@Test
		@SneakyThrows
		@DisplayName("Call close method")
		void testClose() {
			doNothing().when(hazelcastBaseNode).doClose();
			try (
					MockedStatic<BeanUtil> beanUtilMockedStatic = mockStatic(BeanUtil.class)
			) {
				beanUtilMockedStatic.when(() -> BeanUtil.getBean(TapdataTaskScheduler.class)).thenReturn(tapdataTaskScheduler);
				assertDoesNotThrow(() -> hazelcastBaseNode.close());
				assertFalse(hazelcastBaseNode.running.get());
				verify(hazelcastBaseNode, new Times(1)).doClose();
			}
		}

		@Test
		@SneakyThrows
		@DisplayName("When doClose method error")
		void testCloseWhenDoCloseError() {
			RuntimeException ex = new RuntimeException("test");
			doThrow(ex).when(hazelcastBaseNode).doClose();
			try (
					MockedStatic<BeanUtil> beanUtilMockedStatic = mockStatic(BeanUtil.class)
			) {
				beanUtilMockedStatic.when(() -> BeanUtil.getBean(TapdataTaskScheduler.class)).thenReturn(tapdataTaskScheduler);
				assertDoesNotThrow(() -> hazelcastBaseNode.close());
				verify(mockObsLogger, new Times(1)).warn(anyString());
			}
		}
	}

	@Nested
	@DisplayName("ErrorHandle method test")
	class ErrorHandleTest {
		HttpClientMongoOperator clientMongoOperator;
		ObsLogger obsLogger;
		@BeforeEach
		void beforeEach() {
			obsLogger = mock(ObsLogger.class);
			clientMongoOperator = mock(HttpClientMongoOperator.class);
			hazelcastBaseNode = spy(hazelcastBaseNode);
			ReflectionTestUtils.setField(hazelcastBaseNode,"clientMongoOperator", clientMongoOperator);
			ReflectionTestUtils.setField(hazelcastBaseNode,"obsLogger",mock(ObsLogger.class));
			doNothing().when(clientMongoOperator).insertOne(anyList(), anyString());
			doNothing().when(obsLogger).warn(anyString(), anyString());
		}

		@Test
		@DisplayName("Error handle method main process test")
		void testErrorHandle() {
			RuntimeException ex = new RuntimeException("test");
			Job job = mock(Job.class);
			doReturn(job).when(hazelcastBaseNode).getJetJob(taskDto);
			TapCodeException tapCodeException = hazelcastBaseNode.errorHandle(ex);
			assertNotNull(tapCodeException);
			assertNotNull(tapCodeException.getCause());
			assertEquals(ex, tapCodeException.getCause());
			assertFalse(hazelcastBaseNode.running.get());
			assertNotNull(hazelcastBaseNode.error);
			assertEquals(tapCodeException, hazelcastBaseNode.error);
			assertEquals(ex.toString(), hazelcastBaseNode.errorMessage);
		}

		@Test
		@DisplayName("Global error is not null")
		void testErrorHandleWhenGlobalErrorIsNotNull() {
			TapCodeException error = new TapCodeException("1");
			ReflectionTestUtils.setField(hazelcastBaseNode, "error", error);
			RuntimeException ex1 = new RuntimeException("test1");
			TapCodeException tapCodeException = hazelcastBaseNode.errorHandle(ex1);
			assertEquals(error, hazelcastBaseNode.error);
			assertEquals(ex1, tapCodeException.getCause());
		}

		@Test
		@DisplayName("Error handle method send another error message")
		void testErrorHandleWithAnotherErrorMessage() {
			RuntimeException ex = new RuntimeException("test");
			String anotherErrorMessage = "another error message";
			Job job = mock(Job.class);
			doReturn(job).when(hazelcastBaseNode).getJetJob(taskDto);
			hazelcastBaseNode.errorHandle(ex, anotherErrorMessage);
			assertEquals(anotherErrorMessage, hazelcastBaseNode.errorMessage);
		}

		@Test
		@DisplayName("Error handle method when occur an error")
		void testErrorHandleOccurAnError() {
			RuntimeException ex = new RuntimeException("test");
			RuntimeException errorHandleError = new RuntimeException("error handle error");
			doThrow(errorHandleError).when(hazelcastBaseNode).getJetJob(taskDto);
			ErrorHandleException errorHandleException = assertThrows(ErrorHandleException.class, () -> hazelcastBaseNode.errorHandle(ex));
			assertNotNull(errorHandleException);
			assertNotNull(errorHandleException.getOriginalException());
			assertEquals(ex, errorHandleException.getOriginalException());
		}
		@Test
		void metadataMarkerSurvivesRealErrorHandlingAndReportingRetry() {
			TaskDto retryTask = new TaskDto();
			retryTask.setId(taskDto.getId());
			retryTask.setType(TaskDto.TYPE_INITIAL_SYNC);
			TaskRetryContext retryContext = ReflectionTestUtils.invokeMethod(TaskRetryContext.class, "create", retryTask, 60000L);
			TaskRetryService retry = ReflectionTestUtils.invokeMethod(TaskRetryService.class, "create", retryContext);
			ClientMongoOperator previous = ConnectorConstant.clientMongoOperator;
			ConnectorConstant.clientMongoOperator = clientMongoOperator;
			when(clientMongoOperator.findOne(any(Query.class), eq(ConnectorConstant.TASK_COLLECTION), eq(TaskDto.class))).thenReturn(retryTask);
			Throwable socket = new java.net.SocketException("Connection reset");
			TapCodeException pdkFailure = new TapCodeException("pdk-error", socket);
			TableMonitor.MetadataQueryException failure = new TableMonitor.MetadataQueryException(pdkFailure);
			Job job = mock(Job.class);
			when(job.getStatus()).thenReturn(JobStatus.RUNNING);
			// Fail after this.error is assigned: the next attempt must still publish to TaskClient.
			doThrow(new IllegalStateException("temporary reporting failure")).doReturn(job)
					.when(hazelcastBaseNode).getJetJob(taskDto);
			TaskClient client = mock(TaskClient.class);
			TapdataTaskScheduler scheduler = mock(TapdataTaskScheduler.class);
			Map clients = mock(Map.class);
			when(clients.get(taskDto.getId().toHexString())).thenReturn(client);
			when(scheduler.getTaskClientMap()).thenReturn(clients);
			try (MockedStatic<BeanUtil> beans = mockStatic(BeanUtil.class)) {
				beans.when(() -> BeanUtil.getBean(TapdataTaskScheduler.class)).thenReturn(scheduler);
				assertThrows(ErrorHandleException.class, () -> hazelcastBaseNode.errorHandle(failure, failure.getMessage(), retry::start));
				Long started = retry.getStartRetryTimeMs();
				assertSame(failure, hazelcastBaseNode.errorHandle(failure, failure.getMessage(), retry::start));
				org.mockito.ArgumentCaptor<Throwable> reported = org.mockito.ArgumentCaptor.forClass(Throwable.class);
				verify(client).error(reported.capture());
				assertSame(failure, reported.getValue());
				assertEquals(pdkFailure.getCode(), ((TapCodeException) reported.getValue()).getCode());
				assertEquals(pdkFailure.getMessage(), reported.getValue().getMessage());
				assertSame(socket, reported.getValue().getCause().getCause());
				assertTrue(retry.canTaskRetry(reported.getValue()).isCanRetry());
				assertEquals(started, retry.getStartRetryTimeMs());
				verify(client).terminalMode(TerminalMode.ERROR);
			} finally {
				ConnectorConstant.clientMongoOperator = previous;
			}
		}

		@Test
		void retryCallbackRunsBeforeJobStop() {
			Job job = mock(Job.class);
			Runnable beforeStop = mock(Runnable.class);
			doReturn(job).when(hazelcastBaseNode).getJetJob(taskDto);
			hazelcastBaseNode.errorHandle(new RuntimeException("metadata failure"), "metadata failure", beforeStop);
			org.mockito.InOrder order = inOrder(beforeStop, hazelcastBaseNode);
			order.verify(beforeStop).run();
			order.verify(hazelcastBaseNode).getJetJob(taskDto);
		}

		@Test
		void skippedErrorDoesNotRunRetryCallback() {
			Runnable beforeStop = mock(Runnable.class);
			Assertions.assertNull(hazelcastBaseNode.errorHandle(new TapCodeException("1001", "error1"), "error1", beforeStop));
			verifyNoInteractions(beforeStop);
		}

		@Test
		void existingErrorDoesNotRunRetryCallback() {
			ReflectionTestUtils.setField(hazelcastBaseNode, "error", new TapCodeException("1"));
			Runnable beforeStop = mock(Runnable.class);
			hazelcastBaseNode.errorHandle(new RuntimeException("metadata failure"), "metadata failure", beforeStop);
			verifyNoInteractions(beforeStop);
		}

		@Test
		void testErrorHandleSkip() {
			TapCodeException tapCodeException = new TapCodeException("1001","error1");
			Assertions.assertNull(hazelcastBaseNode.errorHandle(tapCodeException,"error1"));
		}
		@Test
		void testUnknownExceptionErrorHandleSkip() {
			Throwable throwable = new Throwable("error2");
			Assertions.assertNull(hazelcastBaseNode.errorHandle(throwable,"error2"));
		}

		@Test
		void testErrorHandleSkipTapMessageIsNull() {
			TapCodeException tapCodeException = new TapCodeException("1001");
			Assertions.assertNull(hazelcastBaseNode.errorHandle(tapCodeException,"error3"));
		}

		@Test
		void testClientMongoOperatorIsNull() {
			ReflectionTestUtils.setField(hazelcastBaseNode,"clientMongoOperator", null);
			when(hazelcastBaseNode.initClientMongoOperator()).thenReturn(clientMongoOperator);
			TapCodeException tapCodeException = new TapCodeException("1001");
			Assertions.assertNull(hazelcastBaseNode.errorHandle(tapCodeException,"error3"));
		}
	}

	@Nested
	@DisplayName("StopJetJobIfStatusIsRunning method test")
	class StopJetJobIfStatusIsRunningTest {
		@Test
		@DisplayName("Main process test")
		void testStopJetJobIfStatusIsRunning() {
			Job job = mock(Job.class);
			doNothing().when(job).suspend();
			TaskClient taskClient = mock(TaskClient.class);
			doNothing().when(taskClient).terminalMode(any(TerminalMode.class));
			doNothing().when(taskClient).error(any(Throwable.class));
			Map taskClientMap = mock(Map.class);
			when(taskClientMap.get(taskDto.getId().toHexString())).thenReturn(taskClient);
			TapdataTaskScheduler tapdataTaskScheduler = mock(TapdataTaskScheduler.class);
			when(tapdataTaskScheduler.getTaskClientMap()).thenReturn(taskClientMap);
			TapCodeException tapCodeException = new TapCodeException("1");
			ReflectionTestUtils.setField(hazelcastBaseNode, "error", tapCodeException);
			try (MockedStatic<BeanUtil> beanUtilMockedStatic = mockStatic(BeanUtil.class)) {
				beanUtilMockedStatic.when(() -> BeanUtil.getBean(TapdataTaskScheduler.class)).thenReturn(tapdataTaskScheduler);
				assertDoesNotThrow(() -> hazelcastBaseNode.stopJetJobIfStatusIsRunning(JobStatus.RUNNING, taskDto, job));
				verify(taskClient, new Times(1)).terminalMode(TerminalMode.ERROR);
				verify(taskClient, new Times(1)).error(tapCodeException);
				verify(job, new Times(1)).suspend();
			}
		}
	}

	@Nested
	@DisplayName("GetJetJob method test")
	class getJetJobTest {

		private HazelcastInstance hazelcastInstance;
		private JetService jetService;
		private Job job;

		@BeforeEach
		void beforeEach() {
			ReflectionTestUtils.setField(hazelcastBaseNode, "jetContext", jetContext);
			hazelcastInstance = mock(HazelcastInstance.class);
			jetService = mock(JetService.class);
			job = mock(Job.class);
			when(hazelcastInstance.getJet()).thenReturn(jetService);
			when(jetService.getJob(anyString())).thenReturn(job);
			when(jetService.getJob(anyLong())).thenReturn(job);
			when(jetContext.hazelcastInstance()).thenReturn(hazelcastInstance);
		}

		@Test
		@DisplayName("Main process test")
		void testGetJetJob() {
			when(jetContext.jobId()).thenReturn(1L);
			Job actual = hazelcastBaseNode.getJetJob(taskDto);
			assertEquals(job, actual);
		}

		@Test
		@DisplayName("Input parameter taskDto is null")
		void testGetJetJobWhenTaskDtoIsNull() {
			assertThrows(IllegalArgumentException.class, () -> hazelcastBaseNode.getJetJob(null));
		}

		@Test
		@DisplayName("When jetService's getJob method return null")
		void testGetJetJobWhenHazelcastReturnNull() {
			when(jetService.getJob(anyLong())).thenReturn(null);
			StopWatch stopWatch = StopWatch.create("testGetJetJobWhenHazelcastReturnNull");
			stopWatch.start();
			Job actual;
			try {
				actual = assertDoesNotThrow(() -> hazelcastBaseNode.getJetJob(taskDto));
			} finally {
				stopWatch.stop();
			}
			assertNull(actual);
			assertTrue(stopWatch.getTotalTimeMillis() >= (500L * 5L));
		}

		@Test
		@DisplayName("When jetContext is null")
		void testGetJetJobWhenJetContextIsNull() {
			ReflectionTestUtils.setField(hazelcastBaseNode, "jetContext", null);
			StopWatch stopWatch = StopWatch.create("testGetJetJobWhenJetContextIsNull");
			stopWatch.start();
			Job actual;
			try {
				actual = assertDoesNotThrow(() -> hazelcastBaseNode.getJetJob(taskDto));
			} finally {
				stopWatch.stop();
			}
			assertNull(actual);
			assertTrue(stopWatch.getTotalTimeMillis() < (500L * 5));
		}
	}

	@Nested
	@DisplayName("TaskHasBeenRun method test")
	class TaskHasBeenRunTest {
		@Test
		@DisplayName("Main process test")
		void testTaskHasBeenRun() {
			Map<String, Object> attrs = new HashMap<>();
			attrs.put("syncProgress", 1);
			taskDto.setAttrs(attrs);
			boolean actual = hazelcastBaseNode.taskHasBeenRun();
			assertTrue(actual);
		}

		@Test
		@DisplayName("When taskDto in processorContext is null")
		void testTaskHasBeenRunWhenTaskDtoIsNull() {
			when(processorBaseContext.getTaskDto()).thenReturn(null);
			boolean actual = hazelcastBaseNode.taskHasBeenRun();
			assertFalse(actual);
		}

		@Test
		@DisplayName("When attr is empty")
		void testTaskHasBeenRunWhenAttrIsEmpty() {
			Map<String, Object> attrs = new HashMap<>();
			taskDto.setAttrs(attrs);
			boolean actual = hazelcastBaseNode.taskHasBeenRun();
			assertFalse(actual);
		}

		@Test
		@DisplayName("When attr is null")
		void testTaskHasBeenRunWhenAttrIsNull() {
			taskDto.setAttrs(null);
			boolean actual = hazelcastBaseNode.taskHasBeenRun();
			assertFalse(actual);
		}

		@Test
		@DisplayName("When attr not contains key syncProgress")
		void testTaskHasBeenRunWhenAttrNotContainsKeySyncProgress() {
			Map<String, Object> attrs = new HashMap<>();
			attrs.put("a", 1);
			taskDto.setAttrs(attrs);
			boolean actual = hazelcastBaseNode.taskHasBeenRun();
			assertFalse(actual);
		}
	}

	@Test
	@DisplayName("IsCooperative method main process test")
	void testIsCooperative() {
		boolean actual = hazelcastBaseNode.isCooperative();
		assertFalse(actual);
	}

	@Nested
	@DisplayName("IsRunning method test")
	class isRunningTest {

		@BeforeEach
		void beforeEach() {
			hazelcastBaseNode = spy(hazelcastBaseNode);
		}

		@Test
		@DisplayName("Main process test")
		void testIsRunning() {
			hazelcastBaseNode.running = new AtomicBoolean(true);
			doReturn(true).when(hazelcastBaseNode).isJetJobRunning();
			boolean actual = hazelcastBaseNode.isRunning();
			assertTrue(actual);
		}

		@Test
		@DisplayName("When running is false")
		void testIsRunningWhenRunningIsFalse() {
			boolean actual = hazelcastBaseNode.isRunning();
			assertTrue(actual);
		}

		@Test
		@DisplayName("When jet job is not running")
		void testIsRunningWhenJetJobIsNotRunning() {
			doReturn(false).when(hazelcastBaseNode).isJetJobRunning();
			boolean actual = hazelcastBaseNode.isRunning();
			assertFalse(actual);
		}
	}

	@Nested
	@DisplayName("GetTgtTableNameFromTapEvent method test")
	class GetTgtTableNameFromTapEventTest {
		private final static String TEST_TABLE_NAME = "test_table";

		@Test
		@DisplayName("Main process test")
		void testGetTgtTableNameFromTapEvent() {
			TapBaseEvent tapEvent = mock(TapBaseEvent.class);
			when(tapEvent.getTableId()).thenReturn(TEST_TABLE_NAME);
			DAGDataServiceImpl dagDataService = mock(DAGDataServiceImpl.class);
			when(dagDataService.getNameByNodeAndTableName(tableNode.getId(), TEST_TABLE_NAME)).thenReturn(TEST_TABLE_NAME);
			when(tapEvent.getInfo(HazelcastBaseNode.DAG_DATA_SERVICE_INFO_KEY)).thenReturn(dagDataService);
			String actual = hazelcastBaseNode.getTgtTableNameFromTapEvent(tapEvent);
			assertEquals(TEST_TABLE_NAME, actual);
			verify(dagDataService, new Times(1)).getNameByNodeAndTableName(tableNode.getId(), TEST_TABLE_NAME);
		}

		@Test
		@DisplayName("DagDataService return another table name")
		void testGetTgtTableNameFromTapEventWhenDagDataServiceReturnAnotherTableName() {
			TapBaseEvent tapEvent = mock(TapBaseEvent.class);
			when(tapEvent.getTableId()).thenReturn(TEST_TABLE_NAME);
			DAGDataServiceImpl dagDataService = mock(DAGDataServiceImpl.class);
			when(dagDataService.getNameByNodeAndTableName(tableNode.getId(), TEST_TABLE_NAME)).thenReturn("another_table");
			when(tapEvent.getInfo(HazelcastBaseNode.DAG_DATA_SERVICE_INFO_KEY)).thenReturn(dagDataService);
			String actual = hazelcastBaseNode.getTgtTableNameFromTapEvent(tapEvent);
			assertEquals("another_table", actual);
		}

		@Test
		@DisplayName("When don't have DAGDataServiceImpl in event and don't have lastTableName")
		void testGetTgtTableNameFromTapEventWhenDontHaveDagDataServiceImplAndDontHaveLastTableName() {
			TapBaseEvent tapEvent = mock(TapBaseEvent.class);
			when(tapEvent.getTableId()).thenReturn(TEST_TABLE_NAME);
			String actual = hazelcastBaseNode.getTgtTableNameFromTapEvent(tapEvent);
			assertEquals(TEST_TABLE_NAME, actual);
		}

		@Test
		@DisplayName("When don't have DAGDataServiceImpl in event and have lastTableName")
		void testGetTgtTableNameFromTapEventWhenDontHaveDagDataServiceImplAndHaveLastTableName() {
			TapBaseEvent tapEvent = mock(TapBaseEvent.class);
			when(tapEvent.getTableId()).thenReturn(TEST_TABLE_NAME);
			hazelcastBaseNode.lastTableName = "lastTableName";
			String actual = hazelcastBaseNode.getTgtTableNameFromTapEvent(tapEvent);
			assertEquals("lastTableName", actual);
		}
	}

	@Nested
	@DisplayName("UpdateMemoryFromDDLInfoMap method test")
	class UpdateMemoryFromDDLInfoMapTest {
		@Test
		@DisplayName("When target table update is disabled, expect DAG and node updated without resolving target table")
		void testSkipTargetTableUpdate() {
			HazelcastBaseNode spyNode = spy(hazelcastBaseNode);
			TapCreateTableEvent createTableEvent = new TapCreateTableEvent();
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(createTableEvent);
			doNothing().when(spyNode).updateDAG(tapdataEvent);
			doNothing().when(spyNode).updateNode(tapdataEvent);

			spyNode.updateMemoryFromDDLInfoMap(tapdataEvent, false);

			verify(spyNode).updateDAG(tapdataEvent);
			verify(spyNode).updateNode(tapdataEvent);
			verify(spyNode, never()).getTgtTableNameFromTapEvent(any(TapEvent.class));
		}

		@Test
		@DisplayName("When tap event is TapDDLWarningEvent, expect skip and not throw NPE")
		void testSkipTapDDLWarningEvent() {
			HazelcastBaseNode spyNode = spy(hazelcastBaseNode);
			TapDDLWarningEvent warningEvent = new TapDDLWarningEvent();
			warningEvent.setOriginDDL("alter table I6_11956_DDL_FILTER add supplemental log data (all) columns");
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(warningEvent);

			assertTrue(tapdataEvent.isDDL());
			assertDoesNotThrow(() -> spyNode.updateMemoryFromDDLInfoMap(tapdataEvent));
			verify(spyNode, never()).getTgtTableNameFromTapEvent(any(TapEvent.class));
		}
	}

	@Nested
	@DisplayName("GetJetJobStatusEnum method test")
	class GetJetJobStatusEnumTest {
		@Test
		@DisplayName("Main process test")
		void testGetJetJobStatus() {
			JetJobStatusMonitor jetJobStatusMonitor = mock(JetJobStatusMonitor.class);
			when(jetJobStatusMonitor.get()).thenReturn(JobStatus.RUNNING);
			ReflectionTestUtils.setField(hazelcastBaseNode, "jetJobStatusMonitor", jetJobStatusMonitor);
			JobStatus actual = hazelcastBaseNode.getJetJobStatus();
			assertEquals(JobStatus.RUNNING, actual);
		}

		@Test
		@DisplayName("When jetJobStatusMonitor return null")
		void testGetJetJobStatusWhenJetJobStatusMonitorReturnNull() {
			JetJobStatusMonitor jetJobStatusMonitor = mock(JetJobStatusMonitor.class);
			when(jetJobStatusMonitor.get()).thenReturn(null);
			ReflectionTestUtils.setField(hazelcastBaseNode, "jetJobStatusMonitor", jetJobStatusMonitor);
			JobStatus actual = hazelcastBaseNode.getJetJobStatus();
			assertNull(actual);
		}

		@Test
		@DisplayName("When jetJobStatusMonitor is null")
		void testGetJetJobStatusWhenJetJobStatusMonitorIsNull() {
			ReflectionTestUtils.setField(hazelcastBaseNode, "jetJobStatusMonitor", null);
			JobStatus actual = hazelcastBaseNode.getJetJobStatus();
			assertNull(actual);
		}
	}

	@Nested
	class IsJetJobRunningTest {
		@BeforeEach
		void beforeEach() {
			hazelcastBaseNode = spy(hazelcastBaseNode);
		}

		@Test
		@DisplayName("Main process test")
		void testIsJetJobRunning() {
			doReturn(JobStatus.RUNNING).when(hazelcastBaseNode).getJetJobStatus();
			boolean actual = hazelcastBaseNode.isJetJobRunning();
			assertTrue(actual);
		}

		@Test
		@DisplayName("When jet job status is suspended")
		void testIsJetJobRunningWhenSuspended() {
			doReturn(JobStatus.SUSPENDED).when(hazelcastBaseNode).getJetJobStatus();
			boolean actual = hazelcastBaseNode.isJetJobRunning();
			assertFalse(actual);
		}

		@Test
		@DisplayName("When jet job status is null")
		void testIsJetJobRunningWhenJetJobStatusIsNull() {
			doReturn(null).when(hazelcastBaseNode).getJetJobStatus();
			boolean actual = hazelcastBaseNode.isJetJobRunning();
			assertTrue(actual);
		}
	}

	@Nested
	class GetIsomorphismTest {
		@Test
		void testGetIsomorphism() {
			when(mockHazelcastBaseNode.getIsomorphism()).thenCallRealMethod();
			boolean isomorphism = mockHazelcastBaseNode.getIsomorphism();
			Assertions.assertFalse(isomorphism);
		}
	}

	@Nested
	class InitWithIsomorphismTest {
		HazelcastBaseNode baseNode;
		ProcessorBaseContext context;
		TaskDto taskDto;
		DAG dag;
		List<Node> nodes;
		@BeforeEach
		void init() {
			baseNode = mock(HazelcastBaseNode.class);
			context = mock(ProcessorBaseContext.class);
			taskDto = mock(TaskDto.class);
			dag = mock(DAG.class);
			nodes = mock(ArrayList.class);

			when(context.getTaskDto()).thenReturn(taskDto);
			when(taskDto.getDag()).thenReturn(dag);
			when(context.getNodes()).thenReturn(nodes);
			when(dag.getTaskDtoIsomorphism(anyList())).thenReturn(true);
			doNothing().when(taskDto).setIsomorphism(anyBoolean());

			doCallRealMethod().when(baseNode).initWithIsomorphism(any(ProcessorBaseContext.class));
			doCallRealMethod().when(baseNode).initWithIsomorphism(null);
		}

		@Test
		void testInitWithIsomorphismNormal() {
			assertVerify(context, 1, 1, 1, 1, 1);
		}

		@Test
		void testInitWithIsomorphismNullContext() {
			assertVerify(null, 0, 0, 0, 0, 0);
		}

		@Test
		void testInitWithIsomorphismNullTaskDto() {
			when(context.getTaskDto()).thenReturn(null);
			assertVerify(context, 1, 0, 0, 0, 0);
		}

		@Test
		void testInitWithIsomorphismNullDag() {
			when(taskDto.getDag()).thenReturn(null);
			assertVerify(context, 1, 1, 0, 0, 1);
		}

		@Test
		void testInitWithIsomorphismNullNodes() {
			when(context.getNodes()).thenReturn(null);
			assertVerify(context, 1, 1, 1, 0, 1);
		}

		void assertVerify(ProcessorBaseContext pbc,
						  int getTaskDtoTimes,
						  int getDagTimes,
						  int getNodesTimes,
						  int getTaskDtoIsomorphismTimes,
						  int setIsomorphismTimes) {
			baseNode.initWithIsomorphism(pbc);
			verify(context, times(getTaskDtoTimes)).getTaskDto();
			verify(taskDto, times(getDagTimes)).getDag();
			verify(context, times(getNodesTimes)).getNodes();
			verify(dag, times(getTaskDtoIsomorphismTimes)).getTaskDtoIsomorphism(anyList());
			verify(taskDto, times(setIsomorphismTimes)).setIsomorphism(anyBoolean());
		}
	}
	@Nested
	class IsInitialSyncTaskTest{
		private HazelcastBaseNode mockHazelcastBaseNode;
		@BeforeEach
		void setUp(){
			mockHazelcastBaseNode=spy(hazelcastBaseNode);
		}
		@Test
		@DisplayName("test INITIAL_SYNC task")
		void test1(){
			processorBaseContext.getTaskDto().setType(SyncTypeEnum.INITIAL_SYNC.getSyncType());
			boolean initialSyncTask = mockHazelcastBaseNode.isInitialSyncTask();
			assertEquals(true,initialSyncTask);
		}
		@Test
		@DisplayName("test cdc task")
		void test2(){
			processorBaseContext.getTaskDto().setType(SyncTypeEnum.INITIAL_SYNC_CDC.getSyncType());
			boolean initialSyncTask = mockHazelcastBaseNode.isInitialSyncTask();
			assertEquals(false,initialSyncTask);
		}

	}
	@Nested
	class WhetherToSkipTest{
		private HazelcastBaseNode mockHazelcastBaseNode;
		@BeforeEach
		void setUp(){
			mockHazelcastBaseNode=spy(hazelcastBaseNode);
		}

		@Test
		@DisplayName("WhetherToSkip errorEvents is Empty")
		void test(){
			Assertions.assertFalse(mockHazelcastBaseNode.whetherToSkip(null,null,null));
		}

		@Test
		@DisplayName("WhetherToSkip skipErrorEvents is Empty")
		void test1(){
			List<ErrorEvent> errorEvents = new ArrayList<>();
			errorEvents.add(new ErrorEvent("test2","110",null));
			Assertions.assertFalse(mockHazelcastBaseNode.whetherToSkip(errorEvents,null,null));
		}

		@Test
		@DisplayName("WhetherToSkip skipErrorEvents is notEmpty")
		void test2(){
			List<ErrorEvent> errorEvents = new ArrayList<>();
			ErrorEvent event =  new ErrorEvent("test2","110",null);
			event.setSkip(true);
			errorEvents.add(event);
			Assertions.assertTrue(mockHazelcastBaseNode.whetherToSkip(errorEvents,new ErrorEvent("test2","110",null), SkipErrorStrategy.ERROR_MESSAGE.getSkipError()));
		}

	}

	@Nested
	class SaveErrorEventTest{
		private HazelcastBaseNode mockHazelcastBaseNode;

		private ObsLogger obsLogger;

		private HttpClientMongoOperator httpClientMongoOperator;

		@BeforeEach
		void setUp() {
			mockHazelcastBaseNode = spy(hazelcastBaseNode);
			obsLogger = mock(ObsLogger.class);
			httpClientMongoOperator = mock(HttpClientMongoOperator.class);
			ReflectionTestUtils.setField(mockHazelcastBaseNode,"obsLogger",obsLogger);
			ReflectionTestUtils.setField(mockHazelcastBaseNode,"clientMongoOperator",httpClientMongoOperator);
		}

		@Test
		@DisplayName("WhetherToSkip errorEvents is Empty")
		void test(){
			doNothing().when(httpClientMongoOperator).insertOne(any(),any());
			mockHazelcastBaseNode.saveErrorEvent(null,new ErrorEvent("test2","110",null),new ObjectId(),SkipErrorStrategy.ERROR_MESSAGE.getSkipError());
			verify(obsLogger,times(0)).warn(any(),any());
		}

		@Test
		@DisplayName("Exceeds limit 10")
		void test2(){
			List<ErrorEvent> errorEvents = new ArrayList<>();
			for(int i = 0; i < 10;i++){
				errorEvents.add(new ErrorEvent("test","1001",null));
			}
			mockHazelcastBaseNode.saveErrorEvent(errorEvents,new ErrorEvent("test2","110",null),new ObjectId(),SkipErrorStrategy.ERROR_MESSAGE.getSkipError());
			verify(httpClientMongoOperator,times(0)).insertOne(any(),any());
		}

		@Test
		@DisplayName("input event is null")
		void test3(){
			List<ErrorEvent> errorEvents = new ArrayList<>();
			mockHazelcastBaseNode.saveErrorEvent(errorEvents,null,new ObjectId(),SkipErrorStrategy.ERROR_MESSAGE.getSkipError());
			verify(httpClientMongoOperator,times(0)).insertOne(any(),any());
		}

		@Test
		@DisplayName("input event message is null")
		void test4(){
			List<ErrorEvent> errorEvents = new ArrayList<>();
			mockHazelcastBaseNode.saveErrorEvent(errorEvents,new ErrorEvent(null,"1001",null),new ObjectId(),SkipErrorStrategy.ERROR_MESSAGE.getSkipError());
			verify(httpClientMongoOperator,times(0)).insertOne(any(),any());
		}

	}
	@Nested
	class BuildErrorConsumerTest{
		private String tableName = "table";
		@Test
		@DisplayName("test buildErrorConsumer method for TapPdkBaseException")
		void test1(){
			TapPdkWriteMissingPrivilegesEx ex = new TapPdkWriteMissingPrivilegesEx("mysql","createTable",null,new RuntimeException("test exception"));
			assertThrows(TapPdkBaseException.class,()->hazelcastBaseNode.buildErrorConsumer(tableName).accept(ex));
			assertEquals(tableName,ex.getTableName());
		}
		@Test
		@DisplayName("test buildErrorConsumer method for TapPdkRunnerUnknownException")
		void test2(){
			TapPdkRunnerUnknownException ex = new TapPdkRunnerUnknownException(new RuntimeException("test exception"));
			assertThrows(TapPdkRunnerUnknownException.class,()->hazelcastBaseNode.buildErrorConsumer(tableName).accept(ex));
			assertEquals(tableName,ex.getTableName());
		}
		@Test
		@DisplayName("test buildErrorConsumer method for RuntimeException")
		void test3(){
			assertThrows(RuntimeException.class,()->hazelcastBaseNode.buildErrorConsumer(tableName).accept(mock(RuntimeException.class)));
		}
	}

	@Nested
	class MasterTableIdTest {
		TapEvent event;
		TapTable table;
		@BeforeEach
		void init() {
			event = mock(TapEvent.class);
			table = mock(TapTable.class);

			doNothing().when(table).setPartitionMasterTableId(anyString());
			when(mockHazelcastBaseNode.getTgtTableNameFromTapEvent(event, "master")).thenReturn("id");
			doCallRealMethod().when(mockHazelcastBaseNode).masterTableId(event, table);
		}

		@Test
		void testNormal() {
			when(table.getPartitionMasterTableId()).thenReturn("master");
			Assertions.assertDoesNotThrow(() -> mockHazelcastBaseNode.masterTableId(event, table));
			verify(mockHazelcastBaseNode).getTgtTableNameFromTapEvent(event, "master");
			verify(table).getPartitionMasterTableId();
		}
		@Test
		void testNullPartitionMasterTableId() {
			when(table.getPartitionMasterTableId()).thenReturn(null);
			Assertions.assertDoesNotThrow(() -> mockHazelcastBaseNode.masterTableId(event, table));
			verify(mockHazelcastBaseNode, times(0)).getTgtTableNameFromTapEvent(event, "master");
			verify(table, times(1)).getPartitionMasterTableId();
		}
	}

	@Nested
	class testUpdateTableWhenCreateTable{
		private ProcessorBaseContext context;
		private HazelcastBaseNode baseNode;

		@BeforeEach
		void before() {
			context = ProcessorBaseContext.newBuilder().build();
			baseNode = new HazelcastBaseNode(context) {};
			ReflectionTestUtils.setField(baseNode, "obsLogger", mock(ObsLogger.class));
		}
		@Test
		void testUpdateTapTableWhenCreateTableEvent() {

			TapTableMap<String, TapTable> tableMap = TapTableMap.create("nodeId");
			TapCreateTableEvent tapEvent = new TapCreateTableEvent();
			Map<String, Object> info = new HashMap<>();
			List<MetadataInstancesDto> metadata = new ArrayList<>();
			info.put("INSERT_METADATA", metadata);
			tapEvent.setInfo(info);
			tapEvent.setTableId("test_1");
			tapEvent.setPartitionMasterTableId("test");
			tapEvent.setTable(new TapTable());
			tapEvent.getTable().setId("test_1");
			tapEvent.getTable().setPartitionMasterTableId("test");
			tapEvent.getTable().setPartitionInfo(new TapPartition());

			HazelcastBaseNode spyBaseNode = spy(baseNode);
			DatabaseNode node = new DatabaseNode();
			node.setSyncTargetPartitionTableEnable(false);

			when(spyBaseNode.getNode()).thenReturn((Node) node);

			DAGDataServiceImpl dagDataService = mock(DAGDataServiceImpl.class);
			MetadataInstancesDto meta = new MetadataInstancesDto();
			meta.setQualifiedName("test_node_id");
			when(dagDataService.getSchemaByNodeAndTableName(any(), any())).thenReturn(meta);
			when(dagDataService.getTaskById(anyString())).thenReturn(taskDto);
			when(dagDataService.getTapTable(any())).thenReturn(new TapTable());

			Assertions.assertDoesNotThrow(() -> {
				ReflectionTestUtils.invokeMethod(spyBaseNode, "updateTapTableWhenCreateTableEvent", "test", tapEvent, dagDataService, tableMap);
			});

			node.setSyncTargetPartitionTableEnable(true);
			Assertions.assertDoesNotThrow(() -> {
				ReflectionTestUtils.invokeMethod(spyBaseNode, "updateTapTableWhenCreateTableEvent", "test", tapEvent, dagDataService, tableMap);
			});

		}

		@Test
		void testMigrateProcessorNode() {
			TapTableMap<String, TapTable> tableMap = TapTableMap.create("nodeId");
			TapCreateTableEvent tapEvent = new TapCreateTableEvent();
			Map<String, Object> info = new HashMap<>();
			List<MetadataInstancesDto> metadata = new ArrayList<>();
			info.put("INSERT_METADATA", metadata);
			tapEvent.setInfo(info);
			tapEvent.setTableId("test_1");
			tapEvent.setPartitionMasterTableId("test");
			tapEvent.setTable(new TapTable());
			tapEvent.getTable().setId("test_1");
			tapEvent.getTable().setPartitionMasterTableId("test");
			tapEvent.getTable().setPartitionInfo(new TapPartition());

			HazelcastBaseNode spyBaseNode = spy(baseNode);
			MigrateProcessorNode node = new MigrateJsProcessorNode();

			when(spyBaseNode.getNode()).thenReturn((Node) node);

			DAGDataServiceImpl dagDataService = mock(DAGDataServiceImpl.class);
			MetadataInstancesDto meta = new MetadataInstancesDto();
			when(dagDataService.getSchemaByNodeAndTableName(anyString(), anyString())).thenReturn(meta);
			when(dagDataService.getTaskById(anyString())).thenReturn(taskDto);

			Assertions.assertDoesNotThrow(() -> {
				ReflectionTestUtils.invokeMethod(spyBaseNode, "updateTapTableWhenCreateTableEvent", "test", tapEvent, dagDataService, tableMap);
			});
		}
	}
	@Nested
	class UpdateTapTableWhenDDLEventTest{
		@DisplayName("test updateTapTableWhenDDLEvent for exception UPDATE_TAP_TABLE_QUALIFIED_NAME_EMPTY")
		@Test
		void test1(){
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> {
				HazelcastBaseNode.updateTapTableWhenDDLEvent("TestTableName", null, null, null, null);
			});
			assertEquals(TaskProcessorExCode_11.UPDATE_TAP_TABLE_QUALIFIED_NAME_EMPTY,tapCodeException.getCode());
		}
		@DisplayName("test updateTapTableWhenCreateTableEvent for exception GET_NODE_METADATA_BY_TABLE_NAME_FAILED")
		@Test
		void test2(){
			TapCreateTableEvent tapCreateTableEvent = new TapCreateTableEvent();
			List<MetadataInstancesDto> metadataInstancesDtos=new ArrayList<>();
			tapCreateTableEvent.addInfo(INSERT_METADATA_INFO_KEY,metadataInstancesDtos);
			TapTable tapTable = mock(TapTable.class);
			when(tapTable.checkIsSubPartitionTable()).thenReturn(false);
			tapCreateTableEvent.setTable(tapTable);
			DAGDataServiceImpl dagDataService = mock(DAGDataServiceImpl.class);
			doCallRealMethod().when(mockHazelcastBaseNode).updateTapTableWhenCreateTableEvent(anyString(),any(),any(),any());
			Node mockNode = mock(Node.class);
			when(mockHazelcastBaseNode.getNode()).thenReturn(mockNode);
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> {
				mockHazelcastBaseNode.updateTapTableWhenCreateTableEvent("testTableName", tapCreateTableEvent, dagDataService, null);
			});
			assertEquals(tapCodeException.getCode(),TaskProcessorExCode_11.GET_NODE_METADATA_BY_TABLE_NAME_FAILED);
		}
	}

	@Test
	void testCatchData() {
		ProcessorBaseContext processorBaseContext = mock(ProcessorBaseContext.class);
		TaskDto taskDto = new TaskDto();
		taskDto.setId(new ObjectId());
		taskDto.setName("taskName");
		when(processorBaseContext.getTaskDto()).thenReturn(taskDto);
		Node databaseNode = new DatabaseNode();
		databaseNode.setId("node_id");
		databaseNode.setName("node_name");
		when(processorBaseContext.getNode()).thenReturn(databaseNode);
		HazelcastBaseNode node = new HazelcastBaseNode(processorBaseContext) {

		};

		TaskLogger obsLogger = mock(TaskLogger.class);
		doAnswer(answer -> {
			Callable<MonitoringLogsDto> callable = answer.getArgument(0);
			Assertions.assertNotNull(callable.call());
			return null;
		}).when(obsLogger).debug(any(Callable.class), anyString());
		ReflectionTestUtils.setField(node, "obsLogger", obsLogger);

		TapdataEvent event = new TapdataEvent();
		ReflectionTestUtils.invokeMethod(node, "catchData", event);
		verify(obsLogger, times(0)).debug(any(Callable.class), anyString());

		event.setTapEvent(new TapCreateTableEvent());
		ReflectionTestUtils.invokeMethod(node, "catchData", event);
		verify(obsLogger, times(0)).debug(any(Callable.class), anyString());

		event.setTapEvent(TapInsertRecordEvent.create().after(new HashMap<>()));
		ReflectionTestUtils.invokeMethod(node, "catchData", event);

		event.setTapEvent(TapUpdateRecordEvent.create().before(new HashMap<>()).after(new HashMap<>()));
		ReflectionTestUtils.invokeMethod(node, "catchData", event);

		event.setTapEvent(TapDeleteRecordEvent.create().before(new HashMap<>()));
		ReflectionTestUtils.invokeMethod(node, "catchData", event);

		verify(obsLogger, times(3)).debug(any(Callable.class), anyString());

	}
}
