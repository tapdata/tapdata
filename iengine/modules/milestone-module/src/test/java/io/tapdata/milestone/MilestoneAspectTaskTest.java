package io.tapdata.milestone;

import com.mongodb.client.result.UpdateResult;
import com.tapdata.constant.BeanUtil;
import com.tapdata.entity.ResponseBody;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.entity.task.context.ProcessorBaseContext;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.*;
import io.tapdata.aspect.task.AspectTask;
import io.tapdata.aspect.taskmilestones.*;
import io.tapdata.entity.aspect.Aspect;
import io.tapdata.entity.aspect.AspectInterceptResult;
import io.tapdata.entity.error.CoreException;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.simplify.pretty.TypeHandlers;
import io.tapdata.exception.TapCodeException;
import io.tapdata.exception.TmUnavailableException;
import io.tapdata.milestone.constants.MilestoneStatus;
import io.tapdata.milestone.entity.MilestoneEntity;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.*;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Field;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

import static io.tapdata.aspect.DataFunctionAspect.STATE_END;
import static io.tapdata.aspect.DataFunctionAspect.STATE_START;
import static io.tapdata.aspect.TableInitFuncAspect.STATE_PROCESS;
import static io.tapdata.aspect.taskmilestones.EngineDeductionAspect.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * @author <a href="mailto:harsen_lin@163.com">Harsen</a>
 * @version v1.0 2024/3/11 20:55 Create
 */
class MilestoneAspectTaskTest {
	MilestoneAspectTask milestoneAspectTask;

	@BeforeEach
	void init() {
		milestoneAspectTask = mock(MilestoneAspectTask.class);
	}

	void setField(MilestoneAspectTask milestoneAspectTask, Class<?> clz, String field, Object value) {
		try {
			Field logField = clz.getDeclaredField(field);
			logField.setAccessible(true);
			logField.set(milestoneAspectTask, value);
		} catch (Exception e) {
			throw new RuntimeException("Can't mock '" + field + "' field in " + MilestoneAspectTask.class.getSimpleName(), e);
		}
	}

	@Test
	void testTmUnavailableException() {
		try (MockedStatic<TmUnavailableException> tmUnavailableExceptionMockedStatic = Mockito.mockStatic(TmUnavailableException.class, Mockito.CALLS_REAL_METHODS)) {
			TmUnavailableException ex = new TmUnavailableException("test-url", "post", null, new ResponseBody());
			tmUnavailableExceptionMockedStatic.when(() -> TmUnavailableException.notInstance(ex)).thenReturn(true, false);

			TaskDto task = new TaskDto() {
				@Override
				public String getType() {
					throw ex;
				}
			};
			task.setId(new ObjectId());
			task.setName("test-task");

			MilestoneAspectTask milestoneAspectTask = mock(MilestoneAspectTask.class, Mockito.CALLS_REAL_METHODS);
			setField(milestoneAspectTask, AspectTask.class, "log", mock(Log.class));
			setField(milestoneAspectTask, MilestoneAspectTask.class, "executorService", mock(ScheduledExecutorService.class));
			milestoneAspectTask.setTask(task);

			milestoneAspectTask.onStop(null); // available
			milestoneAspectTask.onStop(null); // unavailable
		}

	}


	@Test
	void testParams() {
		Assertions.assertEquals("TASK", MilestoneAspectTask.KPI_TASK);
		Assertions.assertEquals("DATA_NODE_INIT", MilestoneAspectTask.KPI_DATA_NODE_INIT);
		Assertions.assertEquals("NODE", MilestoneAspectTask.KPI_NODE);
		Assertions.assertEquals("SNAPSHOT", MilestoneAspectTask.KPI_SNAPSHOT);
		Assertions.assertEquals("CDC", MilestoneAspectTask.KPI_CDC);
		Assertions.assertEquals("SNAPSHOT_READ", MilestoneAspectTask.KPI_SNAPSHOT_READ);
		Assertions.assertEquals("OPEN_CDC_READ", MilestoneAspectTask.KPI_OPEN_CDC_READ);
		Assertions.assertEquals("CDC_READ", MilestoneAspectTask.KPI_CDC_READ);
		Assertions.assertEquals("SNAPSHOT_WRITE", MilestoneAspectTask.KPI_SNAPSHOT_WRITE);
		Assertions.assertEquals("CDC_WRITE", MilestoneAspectTask.KPI_CDC_WRITE);
		Assertions.assertEquals("TABLE_INIT", MilestoneAspectTask.KPI_TABLE_INIT);
	}

	@Nested
	class MilestoneAspectTaskEachTest {


		TypeHandlers<Aspect, Void> observerHandlers;
		TypeHandlers<Aspect, AspectInterceptResult> interceptHandlers;
		TaskDto task;
		Log log;

		Map<String, MilestoneEntity> milestones;
		Map<String, Map<String, MilestoneEntity>> nodeMilestones;
		ScheduledExecutorService executorService;
		ClientMongoOperator clientMongoOperator;
		Set<String> targetNodes;
		Map<String, MilestoneStatus> dataNodeInitMap;
		AtomicLong snapshotTableCounts;
		AtomicLong snapshotTableProgress;


		MilestoneEntity m;
		MilestoneEntity tm;

		@BeforeEach
		void init() {
			m = mock();
			tm = mock();

			observerHandlers = mock(TypeHandlers.class);
			interceptHandlers = mock(TypeHandlers.class);
			task = mock(TaskDto.class);
			log = mock(Log.class);

			milestones = new HashMap<>();
			nodeMilestones = new HashMap<>();
			executorService = mock(ScheduledExecutorService.class);
			clientMongoOperator = mock(ClientMongoOperator.class);
			targetNodes = new HashSet<>();
			dataNodeInitMap = new HashMap<>();
			snapshotTableCounts = new AtomicLong();
			snapshotTableProgress = new AtomicLong();


			ReflectionTestUtils.setField(milestoneAspectTask, "observerHandlers", observerHandlers);
			ReflectionTestUtils.setField(milestoneAspectTask, "interceptHandlers", interceptHandlers);
			ReflectionTestUtils.setField(milestoneAspectTask, "task", task);
			ReflectionTestUtils.setField(milestoneAspectTask, "log", log);
			ReflectionTestUtils.setField(milestoneAspectTask, "milestones", milestones);
			ReflectionTestUtils.setField(milestoneAspectTask, "nodeMilestones", nodeMilestones);
			ReflectionTestUtils.setField(milestoneAspectTask, "executorService", executorService);
			ReflectionTestUtils.setField(milestoneAspectTask, "clientMongoOperator", clientMongoOperator);
			ReflectionTestUtils.setField(milestoneAspectTask, "targetNodes", targetNodes);
			ReflectionTestUtils.setField(milestoneAspectTask, "dataNodeInitMap", dataNodeInitMap);
			ReflectionTestUtils.setField(milestoneAspectTask, "snapshotTableCounts", snapshotTableCounts);
			ReflectionTestUtils.setField(milestoneAspectTask, "snapshotTableProgress", snapshotTableProgress);

			when(observerHandlers.register(any(Class.class), any(Function.class))).thenReturn(observerHandlers);
			doNothing().when(milestoneAspectTask).setRunning(m);
			doNothing().when(milestoneAspectTask).setFinish(m);

			doNothing().when(tm).setProgress(anyLong());
			doAnswer(a -> {
				Consumer argument = a.getArgument(1, Consumer.class);
				argument.accept(tm);
				return null;
			}).when(milestoneAspectTask).taskMilestone(anyString(), any(Consumer.class));

			doNothing().when(milestoneAspectTask).setFinish(any(MilestoneEntity.class));
			doNothing().when(milestoneAspectTask).setError(any(SnapshotReadErrorAspect.class), any(MilestoneEntity.class));
			doNothing().when(milestoneAspectTask).setError(any(CDCReadErrorAspect.class), any(MilestoneEntity.class));
			doNothing().when(milestoneAspectTask).setError(any(WriteErrorAspect.class), any(MilestoneEntity.class));


			doAnswer(w -> {
				Consumer argument = w.getArgument(2, Consumer.class);
				argument.accept(m);
				return null;
			}).when(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
		}

		@Nested
		class InitTest {
			@BeforeEach
			void init() {
				doAnswer(a -> {
					Class classType = a.getArgument(0, Class.class);
					String typeName = a.getArgument(1, String.class);
					BiConsumer consumer = a.getArgument(2, BiConsumer.class);
					mockSnapshotReadBeginAspect(classType, typeName, consumer);
					mockSnapshotReadEndAspect(classType, typeName, consumer);
					mockSnapshotReadErrorAspect(classType, typeName, consumer);
					mockSnapshotReadTableEndAspect(classType, typeName, consumer);
					mockSnapshot2CDCAspect(classType, typeName, consumer);
					mockCDCReadBeginAspect(classType, typeName, consumer);
					mockSnapshotWriteBeginAspect(classType, typeName, consumer);
					mockSnapshotWriteFinishAspect(classType, typeName, consumer);
					return null;
				}).when(milestoneAspectTask).nodeRegister(any(Class.class), anyString(), any(BiConsumer.class));

				doAnswer(a -> {
					Class classType = a.getArgument(0, Class.class);
					BiConsumer consumer = a.getArgument(1, BiConsumer.class);
					mockSnapshotWriteEndAspect(classType, consumer);
					mockCDCReadStartedAspect(classType, consumer);
					mockCDCReadErrorAspect(classType, consumer);
					mockCDCWriteBeginAspect(classType, consumer);
					mockWriteErrorAspect(classType, consumer);
					return null;
				}).when(milestoneAspectTask).nodeRegister(any(Class.class), any(BiConsumer.class));

				doCallRealMethod().when(milestoneAspectTask).init();
			}

			SnapshotReadBeginAspect snapshotReadBeginAspect;
			List<String> tablesForSnapshotReadBeginAspect;

			void mockSnapshotReadBeginAspect(Class classType, String typeName, BiConsumer consumer) {
				snapshotReadBeginAspect = mock(SnapshotReadBeginAspect.class);
				doNothing().when(m).setProgress(0L);
				tablesForSnapshotReadBeginAspect = mock(List.class);
				when(tablesForSnapshotReadBeginAspect.size()).thenReturn(1);
				when(snapshotReadBeginAspect.getTables()).thenReturn(tablesForSnapshotReadBeginAspect);
				if (classType.getName().equals(SnapshotReadBeginAspect.class.getName())
						&& MilestoneAspectTask.KPI_SNAPSHOT_READ.equals(typeName)) {
					consumer.accept(snapshotReadBeginAspect, m);
				}
			}

			SnapshotReadEndAspect snapshotReadEndAspect;

			void mockSnapshotReadEndAspect(Class classType, String typeName, BiConsumer consumer) {
				snapshotReadEndAspect = mock(SnapshotReadEndAspect.class);
				if (classType.getName().equals(SnapshotReadEndAspect.class.getName())
						&& MilestoneAspectTask.KPI_SNAPSHOT_READ.equals(typeName)) {
					consumer.accept(snapshotReadEndAspect, m);
				}
			}

			SnapshotReadErrorAspect snapshotReadErrorAspect;

			void mockSnapshotReadErrorAspect(Class classType, String typeName, BiConsumer consumer) {
				snapshotReadErrorAspect = mock();
				if (classType.getName().equals(SnapshotReadErrorAspect.class.getName())
						&& MilestoneAspectTask.KPI_SNAPSHOT_READ.equals(typeName)) {
					consumer.accept(snapshotReadErrorAspect, m);
				}
			}

			SnapshotReadTableEndAspect snapshotReadTableEndAspect;

			void mockSnapshotReadTableEndAspect(Class classType, String typeName, BiConsumer consumer) {
				snapshotReadTableEndAspect = mock();
				doNothing().when(m).addProgress(1);
				if (classType.getName().equals(SnapshotReadTableEndAspect.class.getName())
						&& MilestoneAspectTask.KPI_SNAPSHOT_READ.equals(typeName)) {
					consumer.accept(snapshotReadTableEndAspect, m);
				}
			}

			Snapshot2CDCAspect snapshot2CDCAspect;

			void mockSnapshot2CDCAspect(Class classType, String typeName, BiConsumer consumer) {
				snapshot2CDCAspect = mock();
				if (classType.getName().equals(Snapshot2CDCAspect.class.getName())
						&& MilestoneAspectTask.KPI_SNAPSHOT_READ.equals(typeName)) {
					consumer.accept(snapshot2CDCAspect, m);
				}
			}

			CDCReadBeginAspect cdcReadBeginAspect;

			void mockCDCReadBeginAspect(Class classType, String typeName, BiConsumer consumer) {
				cdcReadBeginAspect = mock();
				when(milestoneAspectTask.hasSnapshot()).thenReturn(true);
				if (classType.getName().equals(CDCReadBeginAspect.class.getName())
						&& MilestoneAspectTask.KPI_OPEN_CDC_READ.equals(typeName)) {
					consumer.accept(cdcReadBeginAspect, m);
				}
			}

			SnapshotWriteBeginAspect snapshotWriteBeginAspect;

			void mockSnapshotWriteBeginAspect(Class classType, String typeName, BiConsumer consumer) {
				snapshotWriteBeginAspect = mock();
				if (classType.getName().equals(SnapshotWriteBeginAspect.class.getName())
						&& MilestoneAspectTask.KPI_SNAPSHOT_WRITE.equals(typeName)) {
					consumer.accept(snapshotWriteBeginAspect, m);
				}
			}

			SnapshotWriteEndAspect snapshotWriteEndAspect;

			void mockSnapshotWriteEndAspect(Class classType, BiConsumer consumer) {
				snapshotWriteEndAspect = mock();
				if (classType.getName().equals(SnapshotWriteEndAspect.class.getName())) {
					consumer.accept("nodeId", snapshotWriteEndAspect);
				}
			}

			CDCReadStartedAspect cdcReadStartedAspect;

			void mockCDCReadStartedAspect(Class classType, BiConsumer consumer) {
				cdcReadStartedAspect = mock();
				when(milestoneAspectTask.hasSnapshot()).thenReturn(true);
				if (classType.getName().equals(CDCReadStartedAspect.class.getName())) {
					consumer.accept("nodeId", cdcReadStartedAspect);
				}
			}

			CDCReadErrorAspect cdcReadErrorAspect;

			void mockCDCReadErrorAspect(Class classType, BiConsumer consumer) {
				cdcReadStartedAspect = mock();
				when(m.getEnd()).thenReturn(1L);
				when(milestoneAspectTask.hasSnapshot()).thenReturn(true);
				if (classType.getName().equals(CDCReadErrorAspect.class.getName())) {
					consumer.accept("nodeId", cdcReadErrorAspect);
				}
			}

			CDCWriteBeginAspect cdcWriteBeginAspect;

			void mockCDCWriteBeginAspect(Class classType, BiConsumer consumer) {
				cdcWriteBeginAspect = mock();
				when(milestoneAspectTask.hasSnapshot()).thenReturn(true);
				if (classType.getName().equals(CDCWriteBeginAspect.class.getName())) {
					consumer.accept("nodeId", cdcWriteBeginAspect);
				}
			}

			WriteErrorAspect writeErrorAspect;

			void mockWriteErrorAspect(Class classType, BiConsumer consumer) {
				writeErrorAspect = mock();
				when(m.getEnd()).thenReturn(1L);
				if (classType.getName().equals(WriteErrorAspect.class.getName())) {
					consumer.accept("nodeId", writeErrorAspect);
				}
			}

			SnapshotWriteFinishAspect snapshotWriteFinishAspect;

			void mockSnapshotWriteFinishAspect(Class classType, String typeName, BiConsumer consumer) {
				snapshotWriteFinishAspect = mock();
				when(milestoneAspectTask.hasSnapshot()).thenReturn(true);
				if (classType.getName().equals(SnapshotWriteFinishAspect.class.getName())
						&& MilestoneAspectTask.KPI_SNAPSHOT_WRITE.equals(typeName)) {
					consumer.accept(snapshotWriteFinishAspect, m);
				}
			}

			@Test
			void testNormal() {
				Assertions.assertDoesNotThrow(() -> milestoneAspectTask.init());
			}

			@Test
			void testCDCReadBeginAspectNotHasSnapshot() {
				when(milestoneAspectTask.hasSnapshot()).thenReturn(false);
				Assertions.assertDoesNotThrow(() -> milestoneAspectTask.init());
			}

			@Test
			void testCDCReadErrorAspectGetEndIsNull() {
				when(m.getEnd()).thenReturn(null);
				Assertions.assertDoesNotThrow(() -> milestoneAspectTask.init());
			}

			@Test
			void testSnapshotWriteEndAspect() {
				snapshotTableProgress.set(-100);
				Assertions.assertDoesNotThrow(() -> milestoneAspectTask.init());
			}

			@Test
			void testSnapshotWriteEndAspectV2() {
				snapshotTableProgress.set(100);
				Assertions.assertDoesNotThrow(() -> milestoneAspectTask.init());
			}

			@Test
			void testCDCWriteBeginAspect() {
				doAnswer(a -> {
					Class classType = a.getArgument(0, Class.class);
					BiConsumer consumer = a.getArgument(1, BiConsumer.class);
					mockCDCReadStartedAspect(classType, consumer);
					mockCDCReadErrorAspect(classType, consumer);
					cdcWriteBeginAspect = mock();
					when(milestoneAspectTask.hasSnapshot()).thenReturn(false);
					if (classType.getName().equals(CDCWriteBeginAspect.class.getName())) {
						consumer.accept("nodeId", cdcWriteBeginAspect);
					}
					mockWriteErrorAspect(classType, consumer);
					return null;
				}).when(milestoneAspectTask).nodeRegister(any(Class.class), any(BiConsumer.class));
				Assertions.assertDoesNotThrow(() -> milestoneAspectTask.init());
			}

			@Test
			void testWriteErrorAspect() {
				doAnswer(a -> {
					Class classType = a.getArgument(0, Class.class);
					BiConsumer consumer = a.getArgument(1, BiConsumer.class);
					mockCDCReadStartedAspect(classType, consumer);
					mockCDCReadErrorAspect(classType, consumer);
					mockCDCWriteBeginAspect(classType, consumer);
					writeErrorAspect = mock();
					when(m.getEnd()).thenReturn(null);
					if (classType.getName().equals(WriteErrorAspect.class.getName())) {
						consumer.accept("nodeId", writeErrorAspect);
					}
					return null;
				}).when(milestoneAspectTask).nodeRegister(any(Class.class), any(BiConsumer.class));
				Assertions.assertDoesNotThrow(() -> milestoneAspectTask.init());
			}
		}

		@Nested
		class OnStartTest {
			TaskStartAspect startAspect;
			ObjectId id;
			DAG dag;
			List<Node> nodes;
			Node node;

			@BeforeEach
			void init() {
				node = mock(Node.class);
				when(node.isDataNode()).thenReturn(true);
				when(node.getId()).thenReturn("id");
				nodes = new ArrayList<>();
				nodes.add(node);
				startAspect = mock(TaskStartAspect.class);
				id = mock(ObjectId.class);
				dag = mock(DAG.class);
				when(task.getId()).thenReturn(id);
				when(id.toHexString()).thenReturn("id");
				when(task.getName()).thenReturn("name");
				when(task.getSyncType()).thenReturn("syncType");
				doNothing().when(log).info(anyString(), anyString(), anyString());

				when(milestoneAspectTask.hasSnapshot()).thenReturn(true);
				when(milestoneAspectTask.hasCdc()).thenReturn(true);
				when(task.getDag()).thenReturn(dag);
				when(dag.getNodes()).thenReturn(nodes);
				when(executorService.scheduleWithFixedDelay(any(Runnable.class), anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(mock());

				doCallRealMethod().when(milestoneAspectTask).onStart(startAspect);
			}

			void verifyAssert(int KPI_TABLE_INITTimes, int KPI_SNAPSHOT, int KPI_CDC, int getId) {
				try (MockedStatic<BeanUtil> bu = mockStatic(BeanUtil.class)) {
					bu.when(() -> BeanUtil.getBean(ClientMongoOperator.class)).thenReturn(clientMongoOperator);
					milestoneAspectTask.onStart(startAspect);
				}
				verify(task, times(4)).getId();
				verify(id, times(3)).toHexString();
				verify(task, times(1)).getName();
				verify(log).trace(anyString(), anyString(), anyString());
				verify(milestoneAspectTask).taskMilestone(anyString(), any(Consumer.class));
				verify(task).getSyncType();
				verify(milestoneAspectTask, times(KPI_TABLE_INITTimes)).taskMilestone(MilestoneAspectTask.KPI_TABLE_INIT, null);
				verify(milestoneAspectTask).taskMilestone(MilestoneAspectTask.KPI_DATA_NODE_INIT, null);
				verify(milestoneAspectTask, times(2)).hasSnapshot();
				verify(milestoneAspectTask, times(KPI_SNAPSHOT)).taskMilestone(MilestoneAspectTask.KPI_SNAPSHOT, null);
				verify(milestoneAspectTask).hasCdc();
				verify(milestoneAspectTask, times(KPI_CDC)).taskMilestone(MilestoneAspectTask.KPI_CDC, null);
				verify(task).getDag();
				verify(node).isDataNode();
				verify(node, times(getId)).getId();
				verify(executorService).scheduleWithFixedDelay(any(Runnable.class), anyLong(), anyLong(), any(TimeUnit.class));
			}

			@Test
			void testNormal() {
				verifyAssert(1, 1, 1, 1);
			}

			@Test
			void testSYNC_TYPE_LOG_COLLECTOR() {
				when(task.getSyncType()).thenReturn(TaskDto.SYNC_TYPE_LOG_COLLECTOR);
				verifyAssert(0, 1, 1, 1);
			}

			@Test
			void testNotHasSnapshot() {
				when(milestoneAspectTask.hasSnapshot()).thenReturn(false);
				verifyAssert(1, 0, 1, 1);
			}

			@Test
			void testNotHasCdc() {
				when(milestoneAspectTask.hasCdc()).thenReturn(false);
				verifyAssert(1, 1, 0, 1);
			}

			@Test
			void testNotDataNode() {
				when(node.isDataNode()).thenReturn(false);
				verifyAssert(1, 1, 1, 0);
			}
		}

		@Nested
		class OnStopTest {
			TaskStopAspect stopAspect;
			ObjectId id;

			@BeforeEach
			void init() {
				stopAspect = mock(TaskStopAspect.class);
				id = mock(ObjectId.class);
				when(task.getId()).thenReturn(id);
				when(id.toHexString()).thenReturn("id");
				when(task.getName()).thenReturn("name");
				doNothing().when(log).info(anyString(), anyString(), anyString());
				doNothing().when(executorService).shutdown();
				doNothing().when(milestoneAspectTask).storeMilestone();
				doCallRealMethod().when(milestoneAspectTask).onStop(stopAspect);
			}

			@Test
			void testNormal() {
				Assertions.assertDoesNotThrow(() -> milestoneAspectTask.onStop(stopAspect));
				verify(task, times(2)).getId();
				verify(id, times(2)).toHexString();
				verify(task).getName();
				verify(log).trace(anyString(), anyString(), anyString());
				verify(executorService).shutdown();
				verify(milestoneAspectTask).storeMilestone();
			}
		}

		@Nested
		class HandleDataNodeInitTest {
			DataNodeInitAspect aspect;
			DataProcessorContext dataProcessorContext;
			Node node;
			List<? extends Node> predecessors;

			@BeforeEach
			void init() {
				predecessors = mock(List.class);
				node = mock(Node.class);
				aspect = mock(DataNodeInitAspect.class);
				dataProcessorContext = mock(DataProcessorContext.class);
				when(aspect.getDataProcessorContext()).thenReturn(dataProcessorContext);
				when(milestoneAspectTask.nodeId(dataProcessorContext)).thenReturn("nodeId");
				doNothing().when(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
				when(dataProcessorContext.getNode()).thenReturn(node);
				when(node.predecessors()).thenReturn(predecessors);
				when(predecessors.isEmpty()).thenReturn(false);
				doNothing().when(tm).setTotals(anyLong());
				doAnswer(a -> {
					Consumer argument = a.getArgument(1, Consumer.class);
					argument.accept(tm);
					return null;
				}).when(milestoneAspectTask).taskMilestone(anyString(), any(Consumer.class));

				when(milestoneAspectTask.handleDataNodeInit(aspect)).thenCallRealMethod();
			}

			@Test
			void testNormal() {
				Assertions.assertNull(milestoneAspectTask.handleDataNodeInit(aspect));
				verify(aspect).getDataProcessorContext();
				verify(milestoneAspectTask).nodeId(dataProcessorContext);
				verify(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
				verify(dataProcessorContext).getNode();
				verify(node).predecessors();
				verify(predecessors).isEmpty();
				verify(milestoneAspectTask, times(1)).taskMilestone(anyString(), any(Consumer.class));
				verify(tm, times(0)).setTotals(anyLong());
			}

			@Test
			void testPredecessorsIsNull() {
				when(node.predecessors()).thenReturn(null);
				when(milestoneAspectTask.hasSnapshot()).thenReturn(true);
				Assertions.assertNull(milestoneAspectTask.handleDataNodeInit(aspect));
				verify(aspect).getDataProcessorContext();
				verify(milestoneAspectTask).nodeId(dataProcessorContext);
				verify(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
				verify(dataProcessorContext).getNode();
				verify(node).predecessors();
				verify(predecessors, times(0)).isEmpty();
				verify(milestoneAspectTask, times(2)).taskMilestone(anyString(), any(Consumer.class));
				verify(tm, times(1)).setTotals(anyLong());
			}

			@Test
			void testPredecessorsIsEmpty() {
				when(predecessors.isEmpty()).thenReturn(true);
				when(milestoneAspectTask.hasSnapshot()).thenReturn(true);
				Assertions.assertNull(milestoneAspectTask.handleDataNodeInit(aspect));
				verify(aspect).getDataProcessorContext();
				verify(milestoneAspectTask).nodeId(dataProcessorContext);
				verify(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
				verify(dataProcessorContext).getNode();
				verify(node).predecessors();
				verify(predecessors).isEmpty();
				verify(milestoneAspectTask, times(2)).taskMilestone(anyString(), any(Consumer.class));
				verify(tm, times(1)).setTotals(anyLong());
			}

			@Test
			void testPredecessorsIsEmptyWithoutSnapshot() {
				node = mock(TableNode.class);
				when(node.predecessors()).thenReturn(predecessors);
				when(node.disabledNode()).thenReturn(false);
				when(dataProcessorContext.getNode()).thenReturn(node);
				when(predecessors.isEmpty()).thenReturn(true);
				when(milestoneAspectTask.hasSnapshot()).thenReturn(false);
				Assertions.assertNull(milestoneAspectTask.handleDataNodeInit(aspect));
				verify(milestoneAspectTask, times(1)).taskMilestone(anyString(), any(Consumer.class));
				verify(milestoneAspectTask, never()).taskMilestone(eq(MilestoneAspectTask.KPI_SNAPSHOT), any(Consumer.class));
				verify(tm, times(0)).setTotals(anyLong());
				Assertions.assertEquals(0L, snapshotTableCounts.get());
			}

			@Test
			void testTableNode() {
				node = mock(TableNode.class);
				when(node.predecessors()).thenReturn(predecessors);
				when(dataProcessorContext.getNode()).thenReturn(node);
				Assertions.assertNull(milestoneAspectTask.handleDataNodeInit(aspect));
				verify(aspect).getDataProcessorContext();
				verify(milestoneAspectTask).nodeId(dataProcessorContext);
				verify(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
				verify(dataProcessorContext).getNode();
				verify(node).predecessors();
				verify(predecessors).isEmpty();
				verify(milestoneAspectTask, times(1)).taskMilestone(anyString(), any(Consumer.class));
				verify(tm, times(0)).setTotals(anyLong());
			}

			@Test
			void testDatabaseNode() {
				DatabaseNode databaseNode = mock(DatabaseNode.class);
				when(databaseNode.tableSize()).thenReturn(1);
				node = databaseNode;
				when(node.predecessors()).thenReturn(predecessors);
				when(dataProcessorContext.getNode()).thenReturn(node);
				Assertions.assertNull(milestoneAspectTask.handleDataNodeInit(aspect));
				verify(aspect).getDataProcessorContext();
				verify(milestoneAspectTask).nodeId(dataProcessorContext);
				verify(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
				verify(dataProcessorContext).getNode();
				verify(node).predecessors();
				verify(node, times(0)).tableSize();
				verify(predecessors).isEmpty();
				verify(milestoneAspectTask, times(1)).taskMilestone(anyString(), any(Consumer.class));
				verify(tm, times(0)).setTotals(anyLong());
			}
		}

		@Nested
		class HandleDataNodeCloseTest {
			DataNodeCloseAspect aspect;
			DataProcessorContext dataProcessorContext;

			@BeforeEach
			void init() {
				aspect = mock(DataNodeCloseAspect.class);
				dataProcessorContext = mock(DataProcessorContext.class);
				when(aspect.getDataProcessorContext()).thenReturn(dataProcessorContext);
				when(milestoneAspectTask.nodeId(dataProcessorContext)).thenReturn("nodeId");
				doNothing().when(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));

				when(milestoneAspectTask.handleDataNodeClose(aspect)).thenCallRealMethod();
			}

			@Test
			void testNormal() {
				Assertions.assertNull(milestoneAspectTask.handleDataNodeClose(aspect));
				verify(aspect).getDataProcessorContext();
				verify(milestoneAspectTask).nodeId(dataProcessorContext);
				verify(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
			}
		}

		@Nested
		class HandleProcessNodeInitTest {
			ProcessorNodeInitAspect aspect;
			ProcessorBaseContext processorBaseContext;

			@BeforeEach
			void init() {
				aspect = mock(ProcessorNodeInitAspect.class);
				processorBaseContext = mock(ProcessorBaseContext.class);
				when(aspect.getProcessorBaseContext()).thenReturn(processorBaseContext);
				when(milestoneAspectTask.nodeId(processorBaseContext)).thenReturn("nodeId");
				doNothing().when(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
				when(milestoneAspectTask.handleProcessNodeInit(aspect)).thenCallRealMethod();
			}

			@Test
			void testNormal() {
				Assertions.assertNull(milestoneAspectTask.handleProcessNodeInit(aspect));
				verify(aspect).getProcessorBaseContext();
				verify(milestoneAspectTask).nodeId(processorBaseContext);
				verify(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
			}
		}

		@Nested
		class HandleProcessNodeCloseTest {
			ProcessorNodeCloseAspect aspect;
			ProcessorBaseContext processorBaseContext;

			@BeforeEach
			void init() {
				aspect = mock(ProcessorNodeCloseAspect.class);
				processorBaseContext = mock(ProcessorBaseContext.class);
				when(aspect.getProcessorBaseContext()).thenReturn(processorBaseContext);
				when(milestoneAspectTask.nodeId(processorBaseContext)).thenReturn("nodeId");
				doNothing().when(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
				when(milestoneAspectTask.handleProcessNodeClose(aspect)).thenCallRealMethod();
			}

			@Test
			void testNormal() {
				Assertions.assertNull(milestoneAspectTask.handleProcessNodeClose(aspect));
				verify(aspect).getProcessorBaseContext();
				verify(milestoneAspectTask).nodeId(processorBaseContext);
				verify(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
			}
		}

		@Nested
		class HandleTableInitTest {
			PDKNodeInitAspect aspect;
			DataProcessorContext processorBaseContext;

			@BeforeEach
			void init() {
				aspect = mock(PDKNodeInitAspect.class);
				processorBaseContext = mock(DataProcessorContext.class);
				when(aspect.getDataProcessorContext()).thenReturn(processorBaseContext);
				when(milestoneAspectTask.nodeId(processorBaseContext)).thenReturn("nodeId");
				doNothing().when(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
				when(milestoneAspectTask.handlePDKNodeInit(aspect)).thenCallRealMethod();
			}

			@Test
			void testNormal() {
				Assertions.assertNull(milestoneAspectTask.handlePDKNodeInit(aspect));
				verify(aspect).getDataProcessorContext();
				verify(milestoneAspectTask).nodeId(processorBaseContext);
				verify(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
			}
		}

		@Nested
		class HandleTableInit {
			TableInitFuncAspect aspect;
			DataProcessorContext processorBaseContext;

			@BeforeEach
			void init() {
				aspect = mock(TableInitFuncAspect.class);
				processorBaseContext = mock(DataProcessorContext.class);
				when(aspect.getDataProcessorContext()).thenReturn(processorBaseContext);
				when(milestoneAspectTask.nodeId(processorBaseContext)).thenReturn("nodeId");
				when(aspect.getState()).thenReturn(STATE_START);

				when(milestoneAspectTask.handleTableInit(aspect)).thenCallRealMethod();
			}

			@Test
			void testSTATE_START() {
				when(aspect.getTotals()).thenReturn(1L);
				doNothing().when(milestoneAspectTask).setRunning(m);
				doAnswer(a -> {
					Consumer argument = a.getArgument(2, Consumer.class);
					argument.accept(m);
					return null;
				}).when(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
				Assertions.assertNull(milestoneAspectTask.handleTableInit(aspect));
				verify(aspect).getDataProcessorContext();
				verify(milestoneAspectTask).nodeId(processorBaseContext);
				verify(aspect).getState();
				verify(m).setProgress(0L);
				verify(aspect).getTotals();
				verify(m).setTotals(1L);
				verify(milestoneAspectTask).setRunning(m);
			}

			@Test
			void testSTATE_PROCESS() {
				when(aspect.getState()).thenReturn(STATE_PROCESS);
				when(aspect.getTotals()).thenReturn(1L);
				when(aspect.getCompletedCounts()).thenReturn(1L);
				doAnswer(a -> {
					Consumer argument = a.getArgument(2, Consumer.class);
					argument.accept(m);
					return null;
				}).when(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
				Assertions.assertNull(milestoneAspectTask.handleTableInit(aspect));
				verify(aspect).getDataProcessorContext();
				verify(milestoneAspectTask).nodeId(processorBaseContext);
				verify(aspect).getState();
				verify(m).setProgress(1L);
				verify(aspect, times(1)).getCompletedCounts();
				verify(aspect).getTotals();
				verify(m).setTotals(1L);
			}

			@Test
			void testSTATE_ENDWithThrowable() {
				when(aspect.getState()).thenReturn(STATE_END);
				when(aspect.getThrowable()).thenReturn(null);

				when(aspect.getTotals()).thenReturn(1L);
				doNothing().when(milestoneAspectTask).setFinish(m);
				doAnswer(a -> {
					Consumer argument = a.getArgument(2, Consumer.class);
					argument.accept(m);
					return null;
				}).when(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
				Assertions.assertNull(milestoneAspectTask.handleTableInit(aspect));
				verify(aspect).getDataProcessorContext();
				verify(milestoneAspectTask).nodeId(processorBaseContext);
				verify(aspect).getState();
				verify(m, times(1)).setProgress(1L);
				verify(aspect, times(2)).getTotals();
				verify(m, times(1)).setTotals(1L);
				verify(milestoneAspectTask, times(1)).setFinish(m);
			}

			@Test
			void testSTATE_ENDWithoutThrowable() {
				when(aspect.getState()).thenReturn(STATE_END);
				Throwable error = mock(Throwable.class);
				when(error.getMessage()).thenReturn("message");
				when(aspect.getThrowable()).thenReturn(error);

				when(aspect.getTotals()).thenReturn(1L);
				when(milestoneAspectTask.getErrorConsumer("message")).thenReturn(mock());
				doAnswer(a -> {
					Consumer argument = a.getArgument(2, Consumer.class);
					argument.accept(m);
					return null;
				}).when(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
				Assertions.assertNull(milestoneAspectTask.handleTableInit(aspect));
				verify(aspect).getDataProcessorContext();
				verify(aspect, times(1)).getThrowable();
				verify(error, times(1)).getMessage();
				verify(milestoneAspectTask).nodeId(processorBaseContext);
				verify(milestoneAspectTask, times(1)).getErrorConsumer("message");
			}

			@Test
			void testOther() {
				when(aspect.getState()).thenReturn(1010);
				Assertions.assertNull(milestoneAspectTask.handleTableInit(aspect));
				verify(aspect).getDataProcessorContext();
				verify(milestoneAspectTask).nodeId(processorBaseContext);
				verify(aspect).getState();
			}
		}

		@Nested
		class StoreMilestoneWhenTargetNodeTableInitTest {
			MilestoneEntity milestone;
			AtomicLong totals, completed;

			@BeforeEach
			void init() {
				milestone = new MilestoneEntity();
				milestone.setBegin(0L);
				totals = new AtomicLong(0L);
				completed = new AtomicLong(0L);
				when(m.getBegin()).thenReturn(1L);
				when(m.getEnd()).thenReturn(1L);
				when(m.getErrorMessage()).thenReturn("error");
				when(m.getTotals()).thenReturn(1L);
				when(m.getProgress()).thenReturn(1L);
				doAnswer(a -> {
					Consumer<MilestoneEntity> argument = (Consumer<MilestoneEntity>) a.getArgument(2, Consumer.class);
					argument.accept(m);
					return null;
				}).when(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
				doCallRealMethod().when(milestoneAspectTask).storeMilestoneWhenTargetNodeTableInit(milestone, "nodeId", totals, completed);
			}

			@Test
			void testNormal() {
				milestoneAspectTask.storeMilestoneWhenTargetNodeTableInit(milestone, "nodeId", totals, completed);
				Assertions.assertEquals(1L, totals.get());
				Assertions.assertEquals(1L, completed.get());
				Assertions.assertEquals(1L, milestone.getTotals());
				Assertions.assertEquals(1L, milestone.getProgress());
				Assertions.assertEquals(MilestoneStatus.ERROR, milestone.getStatus());
				Assertions.assertEquals("error", milestone.getErrorMessage());
			}

			@Test
			void testMGetEndIsNull() {
				when(m.getEnd()).thenReturn(null);
				milestoneAspectTask.storeMilestoneWhenTargetNodeTableInit(milestone, "nodeId", totals, completed);
				Assertions.assertNull(milestone.getEnd());
				Assertions.assertEquals(1L, totals.get());
				Assertions.assertEquals(1L, completed.get());
				Assertions.assertEquals(1L, milestone.getTotals());
				Assertions.assertEquals(1L, milestone.getProgress());
				Assertions.assertEquals(MilestoneStatus.ERROR, milestone.getStatus());
				Assertions.assertEquals("error", milestone.getErrorMessage());
			}

			@Test
			void testEntityGetEndIsNotNull() {
				milestone.setEnd(0L);
				milestoneAspectTask.storeMilestoneWhenTargetNodeTableInit(milestone, "nodeId", totals, completed);
				Assertions.assertNotNull(milestone.getEnd());
				Assertions.assertEquals(1L, totals.get());
				Assertions.assertEquals(1L, completed.get());
				Assertions.assertEquals(1L, milestone.getTotals());
				Assertions.assertEquals(1L, milestone.getProgress());
				Assertions.assertEquals(MilestoneStatus.ERROR, milestone.getStatus());
				Assertions.assertEquals("error", milestone.getErrorMessage());
			}

			@Test
			void testErrorMessageIsNull() {
				when(m.getErrorMessage()).thenReturn(null);
				milestone.setEnd(0L);
				milestoneAspectTask.storeMilestoneWhenTargetNodeTableInit(milestone, "nodeId", totals, completed);
				Assertions.assertNotNull(milestone.getEnd());
				Assertions.assertEquals(1L, totals.get());
				Assertions.assertEquals(1L, completed.get());
				Assertions.assertEquals(1L, milestone.getTotals());
				Assertions.assertEquals(1L, milestone.getProgress());
				Assertions.assertNotEquals(MilestoneStatus.ERROR, milestone.getStatus());
				Assertions.assertNotEquals("error", milestone.getErrorMessage());
			}
		}

		@Nested
		class StoreMilestoneWhenSyncTypeIsLogCollectorTest {
			@BeforeEach
			void init() {
				doNothing().when(m).setStatus(MilestoneStatus.WAITING);
				targetNodes.add("nodeId");
				doNothing().when(m).setBegin(anyLong());
				doNothing().when(m).setEnd(0L);
				doNothing().when(m).setStatus(MilestoneStatus.RUNNING);
				doNothing().when(milestoneAspectTask).storeMilestoneWhenTargetNodeTableInit(any(MilestoneEntity.class), anyString(), any(AtomicLong.class), any(AtomicLong.class));
				when(m.getStatus()).thenReturn(MilestoneStatus.WAITING);
				doNothing().when(m).setStatus(MilestoneStatus.FINISH);
				doAnswer(a -> {
					Consumer<MilestoneEntity> argument = (Consumer<MilestoneEntity>) a.getArgument(1, Consumer.class);
					argument.accept(m);
					return null;
				}).when(milestoneAspectTask).taskMilestone(anyString(), any(Consumer.class));
				doCallRealMethod().when(milestoneAspectTask).storeMilestoneWhenSyncTypeIsLogCollector();
			}

			@Test
			void testNormal() {
				milestoneAspectTask.storeMilestoneWhenSyncTypeIsLogCollector();
				verify(m).setStatus(MilestoneStatus.WAITING);
				verify(m).setBegin(anyLong());
				verify(m).setEnd(0L);
				verify(m).setStatus(MilestoneStatus.RUNNING);
				verify(milestoneAspectTask).storeMilestoneWhenTargetNodeTableInit(any(MilestoneEntity.class), anyString(), any(AtomicLong.class), any(AtomicLong.class));
				verify(m).getStatus();
				verify(m).setStatus(MilestoneStatus.FINISH);
				verify(milestoneAspectTask).taskMilestone(anyString(), any(Consumer.class));
			}

			@Test
			void testLongValueNotEquals() {
				doAnswer(a -> {
					AtomicLong totals = a.getArgument(2, AtomicLong.class);
					AtomicLong completed = a.getArgument(3, AtomicLong.class);
					totals.set(100L);
					completed.set(200L);
					return null;
				}).when(milestoneAspectTask).storeMilestoneWhenTargetNodeTableInit(any(MilestoneEntity.class), anyString(), any(AtomicLong.class), any(AtomicLong.class));

				milestoneAspectTask.storeMilestoneWhenSyncTypeIsLogCollector();
				verify(m).setStatus(MilestoneStatus.WAITING);
				verify(m).setBegin(anyLong());
				verify(m).setEnd(0L);
				verify(m).setStatus(MilestoneStatus.RUNNING);
				verify(milestoneAspectTask).storeMilestoneWhenTargetNodeTableInit(any(MilestoneEntity.class), anyString(), any(AtomicLong.class), any(AtomicLong.class));
				verify(m).getStatus();
				verify(m, times(0)).setStatus(MilestoneStatus.FINISH);
				verify(milestoneAspectTask).taskMilestone(anyString(), any(Consumer.class));
			}

			@Test
			void testStatusIsERROR() {
				when(m.getStatus()).thenReturn(MilestoneStatus.ERROR);
				milestoneAspectTask.storeMilestoneWhenSyncTypeIsLogCollector();
				verify(m).setStatus(MilestoneStatus.WAITING);
				verify(m).setBegin(anyLong());
				verify(m).setEnd(0L);
				verify(m).setStatus(MilestoneStatus.RUNNING);
				verify(milestoneAspectTask).storeMilestoneWhenTargetNodeTableInit(any(MilestoneEntity.class), anyString(), any(AtomicLong.class), any(AtomicLong.class));
				verify(m).getStatus();
				verify(m, times(0)).setStatus(MilestoneStatus.FINISH);
				verify(milestoneAspectTask).taskMilestone(anyString(), any(Consumer.class));
			}

			@Test
			void testNodeSetIsEmpty() {
				targetNodes.clear();
				milestoneAspectTask.storeMilestoneWhenSyncTypeIsLogCollector();
				verify(m).setStatus(MilestoneStatus.WAITING);
				verify(m, times(0)).setBegin(anyLong());
				verify(m, times(0)).setEnd(0L);
				verify(m, times(0)).setStatus(MilestoneStatus.RUNNING);
				verify(milestoneAspectTask, times(0)).storeMilestoneWhenTargetNodeTableInit(any(MilestoneEntity.class), anyString(), any(AtomicLong.class), any(AtomicLong.class));
				verify(m, times(0)).getStatus();
				verify(m, times(0)).setStatus(MilestoneStatus.FINISH);
				verify(milestoneAspectTask, times(1)).taskMilestone(anyString(), any(Consumer.class));
			}
		}

		@Nested
		class StoreMilestoneDataNodeInitTest {
			MilestoneEntity milestoneEntity;

			@BeforeEach
			void init() {
				milestoneEntity = new MilestoneEntity();
				milestoneEntity.setStatus(MilestoneStatus.WAITING);
				dataNodeInitMap.put("1", MilestoneStatus.WAITING);
				dataNodeInitMap.put("2", MilestoneStatus.FINISH);
				doNothing().when(milestoneAspectTask).setFinish(milestoneEntity);
				doCallRealMethod().when(milestoneAspectTask).storeMilestoneDataNodeInit(milestoneEntity);
			}

			@Test
			void testNormal() {
				milestoneAspectTask.storeMilestoneDataNodeInit(milestoneEntity);
				Assertions.assertEquals(2L, milestoneEntity.getTotals());
				Assertions.assertEquals(1L, milestoneEntity.getProgress());
				Assertions.assertEquals(MilestoneStatus.RUNNING, milestoneEntity.getStatus());
				Assertions.assertNotNull(milestoneEntity.getBegin());
			}

			@Test
			void testFINISH() {
				milestoneEntity.setStatus(MilestoneStatus.FINISH);
				milestoneAspectTask.storeMilestoneDataNodeInit(milestoneEntity);
				Assertions.assertNull(milestoneEntity.getTotals());
				Assertions.assertNull(milestoneEntity.getProgress());
				Assertions.assertNull(milestoneEntity.getBegin());
			}

			@Test
			void testDataNodeInitMapIsEmpty() {
				dataNodeInitMap.clear();
				milestoneAspectTask.storeMilestoneDataNodeInit(milestoneEntity);
				Assertions.assertEquals(0L, milestoneEntity.getTotals());
				Assertions.assertEquals(0L, milestoneEntity.getProgress());
				Assertions.assertNull(milestoneEntity.getBegin());
			}

			@Test
			void testTotalEqualsProgress() {
				milestoneEntity.setBegin(0L);
				dataNodeInitMap.clear();
				dataNodeInitMap.put("1", MilestoneStatus.FINISH);
				milestoneAspectTask.storeMilestoneDataNodeInit(milestoneEntity);
				Assertions.assertEquals(1L, milestoneEntity.getTotals());
				Assertions.assertEquals(1L, milestoneEntity.getProgress());
				Assertions.assertNotNull(milestoneEntity.getBegin());
			}

			@Test
			void testProgressIsZero() {
				milestoneEntity.setBegin(0L);
				dataNodeInitMap.clear();
				dataNodeInitMap.put("1", MilestoneStatus.WAITING);
				milestoneAspectTask.storeMilestoneDataNodeInit(milestoneEntity);
				Assertions.assertEquals(1L, milestoneEntity.getTotals());
				Assertions.assertEquals(0L, milestoneEntity.getProgress());
				Assertions.assertEquals(MilestoneStatus.WAITING, milestoneEntity.getStatus());
				Assertions.assertNotNull(milestoneEntity.getBegin());
			}
		}

		@Nested
		class StoreMilestoneTest {
			@BeforeEach
			void init() {
				when(task.getSyncType()).thenReturn(TaskDto.SYNC_TYPE_LOG_COLLECTOR);
				when(milestoneAspectTask.getTaskSyncStatus()).thenReturn(MilestoneAspectTask.KPI_DATA_NODE_INIT);
				doNothing().when(milestoneAspectTask).storeMilestoneWhenSyncTypeIsLogCollector();
				doNothing().when(milestoneAspectTask).taskMilestone(anyString(), any(Consumer.class));
				when(clientMongoOperator.update(any(Query.class), any(Update.class), anyString())).thenReturn(mock(UpdateResult.class));
				when(task.getId()).thenReturn(new ObjectId());
				doNothing().when(log).warn(anyString(), anyString(), any(Exception.class));
				doCallRealMethod().when(milestoneAspectTask).storeMilestone();
			}

			@Test
			void testNormal() {
				Assertions.assertDoesNotThrow(milestoneAspectTask::storeMilestone);
				verify(task, times(1)).getSyncType();
				verify(milestoneAspectTask, times(1)).getTaskSyncStatus();
				verify(milestoneAspectTask, times(0)).storeMilestoneWhenSyncTypeIsLogCollector();
				verify(milestoneAspectTask, times(1)).taskMilestone(anyString(), any(Consumer.class));
				verify(clientMongoOperator, times(1)).update(any(Query.class), any(Update.class), anyString());
			}

			@Test
			void testNotSYNC_TYPE_LOG_COLLECTOR() {
				when(task.getSyncType()).thenReturn(TaskDto.STATUS_EDIT);
				Assertions.assertDoesNotThrow(milestoneAspectTask::storeMilestone);
				verify(task, times(1)).getSyncType();
				verify(milestoneAspectTask, times(1)).getTaskSyncStatus();
				verify(milestoneAspectTask, times(1)).storeMilestoneWhenSyncTypeIsLogCollector();
				verify(milestoneAspectTask, times(1)).taskMilestone(anyString(), any(Consumer.class));
				verify(clientMongoOperator, times(1)).update(any(Query.class), any(Update.class), anyString());
			}

			@Test
			void testException() {
				when(clientMongoOperator.update(any(Query.class), any(Update.class), anyString())).thenAnswer(a -> {
					throw new Exception("Connection timeout");
				});
				try (MockedStatic<TmUnavailableException> tue = mockStatic(TmUnavailableException.class)) {
					tue.when(() -> TmUnavailableException.notInstance(any(Exception.class))).thenReturn(false);
					Assertions.assertDoesNotThrow(milestoneAspectTask::storeMilestone);
					verify(milestoneAspectTask, times(1)).getTaskSyncStatus();
					tue.verify(() -> TmUnavailableException.notInstance(any(Exception.class)), times(1));
					verify(log, times(0)).warn(anyString(), anyString(), any(Exception.class));
				}
			}

			@Test
			void testExceptionWithLogWarn() {
				when(clientMongoOperator.update(any(Query.class), any(Update.class), anyString())).thenAnswer(a -> {
					throw new Exception("Connection timeout");
				});
				try (MockedStatic<TmUnavailableException> tue = mockStatic(TmUnavailableException.class)) {
					tue.when(() -> TmUnavailableException.notInstance(any(Exception.class))).thenReturn(true);
					Assertions.assertDoesNotThrow(milestoneAspectTask::storeMilestone);
					verify(milestoneAspectTask, times(1)).getTaskSyncStatus();
					tue.verify(() -> TmUnavailableException.notInstance(any(Exception.class)), times(1));
					verify(log, times(1)).warn(anyString(), anyString(), any(Exception.class));
				}
			}
		}

		@Nested
		class GetErrorConsumerTest {
			@Test
			void testNormal() {
				when(milestoneAspectTask.getErrorConsumer("error")).thenCallRealMethod();
				Consumer<MilestoneEntity> error = milestoneAspectTask.getErrorConsumer("error");
				MilestoneEntity me = new MilestoneEntity();
				error.accept(me);
				Assertions.assertNotNull(me.getEnd());
				Assertions.assertEquals(MilestoneStatus.ERROR, me.getStatus());
				Assertions.assertEquals("error", me.getErrorMessage());
			}
		}

		@Nested
		class NodeRegisterTest {
			SnapshotReadBeginAspect aspect;
			DataProcessorContext dataProcessorContext;
			BiConsumer<SnapshotReadBeginAspect, MilestoneEntity> consumer;

			@BeforeEach
			void init() {
				consumer = mock(BiConsumer.class);
				doNothing().when(consumer).accept(aspect, m);
				aspect = mock(SnapshotReadBeginAspect.class);
				dataProcessorContext = mock(DataProcessorContext.class);
				when(milestoneAspectTask.nodeId(dataProcessorContext)).thenReturn("nodeId");
				when(aspect.getDataProcessorContext()).thenReturn(dataProcessorContext);
				doAnswer(a -> {
					Consumer argument = a.getArgument(2, Consumer.class);
					argument.accept(m);
					return null;
				}).when(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
				when(observerHandlers.register(any(Class.class), any(Function.class))).thenAnswer(a -> {
					Function argument = a.getArgument(1, Function.class);
					argument.apply(aspect);
					return observerHandlers;
				});
				doCallRealMethod().when(milestoneAspectTask).nodeRegister(SnapshotReadBeginAspect.class, "code", consumer);
			}

			@Test
			void testNormal() {
				milestoneAspectTask.nodeRegister(SnapshotReadBeginAspect.class, "code", consumer);
				verify(aspect).getDataProcessorContext();
				verify(milestoneAspectTask).nodeId(dataProcessorContext);
				verify(milestoneAspectTask).nodeMilestones(anyString(), anyString(), any(Consumer.class));
			}
		}

		@Nested
		class TaskMilestoneTest {
			MilestoneEntity entity;
			Consumer<MilestoneEntity> consumer;

			@BeforeEach
			void init() {
				entity = new MilestoneEntity("code", MilestoneStatus.FINISH);
				milestones.put("code", entity);
				consumer = mock(Consumer.class);
				doNothing().when(consumer).accept(any(MilestoneEntity.class));
				doCallRealMethod().when(milestoneAspectTask).taskMilestone("code", consumer);
			}

			@Test
			void testNormal() {
				milestoneAspectTask.taskMilestone("code", consumer);
				MilestoneEntity code = milestones.get("code");
				Assertions.assertNotNull(code);
				Assertions.assertEquals("code", code.getCode());
				Assertions.assertEquals(MilestoneStatus.FINISH, code.getStatus());
				verify(consumer).accept(any(MilestoneEntity.class));
			}

			@Test
			void testMilestoneEntityIsNull() {
				milestones.put("code", null);
				ReflectionTestUtils.setField(milestoneAspectTask, "milestoneOrder", new ConcurrentHashMap<>());
				ReflectionTestUtils.setField(milestoneAspectTask, "milestoneOrderSeq", new AtomicInteger(1));
				milestoneAspectTask.taskMilestone("code", consumer);
				MilestoneEntity code = milestones.get("code");
				Assertions.assertNotNull(code);
				Assertions.assertEquals("code", code.getCode());
				Assertions.assertEquals(MilestoneStatus.WAITING, code.getStatus());
				verify(consumer).accept(any(MilestoneEntity.class));
			}
		}

		@AfterEach
		void close() {
			dataNodeInitMap.clear();
			milestones.clear();
			nodeMilestones.clear();
			targetNodes.clear();
			dataNodeInitMap.clear();
		}
	}

	@Nested
	class getTaskSyncStatusTest {
		Map<String, MilestoneEntity> milestonesMap;
		MilestoneEntity task;
		MilestoneEntity node;
		MilestoneEntity table;
		MilestoneEntity snapshot;
		MilestoneEntity cdc;

		@BeforeEach
		void init() {
			milestonesMap = new LinkedHashMap<>();
			task = new MilestoneEntity(MilestoneAspectTask.KPI_TASK, MilestoneStatus.WAITING);
			task.setBegin(1L);
			task.setEnd(2L);
			node = new MilestoneEntity(MilestoneAspectTask.KPI_DATA_NODE_INIT, MilestoneStatus.WAITING);
			node.setBegin(3L);
			node.setEnd(4L);
			table = new MilestoneEntity(MilestoneAspectTask.KPI_TABLE_INIT, MilestoneStatus.WAITING);
			table.setBegin(5L);
			table.setEnd(6L);
			snapshot = new MilestoneEntity(MilestoneAspectTask.KPI_SNAPSHOT, MilestoneStatus.WAITING);
			snapshot.setBegin(7L);
			snapshot.setEnd(8L);
			cdc = new MilestoneEntity(MilestoneAspectTask.KPI_CDC, MilestoneStatus.WAITING);
			cdc.setBegin(9L);
			cdc.setEnd(10L);
			milestonesMap.put(MilestoneAspectTask.KPI_TASK, task);
			milestonesMap.put(MilestoneAspectTask.KPI_DATA_NODE_INIT, node);
			milestonesMap.put(MilestoneAspectTask.KPI_TABLE_INIT, table);
			milestonesMap.put(MilestoneAspectTask.KPI_SNAPSHOT, snapshot);
			milestonesMap.put(MilestoneAspectTask.KPI_CDC, cdc);

			ReflectionTestUtils.setField(milestoneAspectTask, "milestones", milestonesMap);
			when(milestoneAspectTask.getTaskSyncStatus()).thenCallRealMethod();
		}

		@Test
		void testNormal() {
			Assertions.assertEquals(MilestoneAspectTask.KPI_TASK, milestoneAspectTask.getTaskSyncStatus());
		}

		@Test
		void testMilestonesMapHasNullEntity() {
			milestonesMap.put("null", null);
			Assertions.assertEquals(MilestoneAspectTask.KPI_TASK, milestoneAspectTask.getTaskSyncStatus());
		}

		@Test
		void testTaskRunning() {
			task.setStatus(MilestoneStatus.RUNNING);
			Assertions.assertEquals(MilestoneAspectTask.KPI_TASK, milestoneAspectTask.getTaskSyncStatus());
		}

		@Test
		void testNode() {
			task.setStatus(MilestoneStatus.FINISH);
			node.setStatus(MilestoneStatus.RUNNING);
			Assertions.assertEquals(MilestoneAspectTask.KPI_DATA_NODE_INIT, milestoneAspectTask.getTaskSyncStatus());
		}

		@Test
		void testNodeNullEndTime() {
			task.setStatus(MilestoneStatus.FINISH);
			node.setStatus(MilestoneStatus.FINISH);
			node.setEnd(null);
			Assertions.assertEquals(MilestoneAspectTask.KPI_TASK, milestoneAspectTask.getTaskSyncStatus());
		}

		@Test
		void testTaskNullEndTime() {
			task.setStatus(MilestoneStatus.FINISH);
			node.setStatus(MilestoneStatus.FINISH);
			task.setEnd(null);
			String taskSyncStatus = milestoneAspectTask.getTaskSyncStatus();
			Assertions.assertNotNull(taskSyncStatus);
			Assertions.assertEquals(MilestoneAspectTask.KPI_DATA_NODE_INIT, taskSyncStatus);
		}

		@Test
		void testTable() {
			task.setStatus(MilestoneStatus.FINISH);
			node.setStatus(MilestoneStatus.FINISH);
			table.setStatus(MilestoneStatus.RUNNING);
			Assertions.assertEquals(MilestoneAspectTask.KPI_TABLE_INIT, milestoneAspectTask.getTaskSyncStatus());
		}

		@Test
		void testSNAPSHOT() {
			task.setStatus(MilestoneStatus.FINISH);
			node.setStatus(MilestoneStatus.FINISH);
			table.setStatus(MilestoneStatus.FINISH);
			snapshot.setStatus(MilestoneStatus.RUNNING);
			Assertions.assertEquals(MilestoneAspectTask.KPI_SNAPSHOT, milestoneAspectTask.getTaskSyncStatus());
		}

		@Test
		void testCdcNotEndTime() {
			task.setStatus(MilestoneStatus.FINISH);
			node.setStatus(MilestoneStatus.FINISH);
			table.setStatus(MilestoneStatus.FINISH);
			snapshot.setStatus(MilestoneStatus.FINISH);
			cdc.setStatus(MilestoneStatus.FINISH);
			Assertions.assertEquals(MilestoneAspectTask.KPI_CDC, milestoneAspectTask.getTaskSyncStatus());
		}

		@Test
		void testCdcEqualsEndTime() {
			task.setStatus(MilestoneStatus.FINISH);
			node.setStatus(MilestoneStatus.FINISH);
			table.setStatus(MilestoneStatus.FINISH);
			snapshot.setStatus(MilestoneStatus.FINISH);
			cdc.setStatus(MilestoneStatus.FINISH);

			cdc.setEnd(100L);
			snapshot.setEnd(100L);

			Assertions.assertEquals(MilestoneAspectTask.KPI_CDC, milestoneAspectTask.getTaskSyncStatus());
		}

		@Test
		void testCDC() {
			task.setStatus(MilestoneStatus.FINISH);
			node.setStatus(MilestoneStatus.FINISH);
			table.setStatus(MilestoneStatus.FINISH);
			snapshot.setStatus(MilestoneStatus.FINISH);
			cdc.setStatus(MilestoneStatus.RUNNING);
			Assertions.assertEquals(MilestoneAspectTask.KPI_CDC, milestoneAspectTask.getTaskSyncStatus());
		}

		@Test
		void testCDCFINISH() {
			task.setStatus(MilestoneStatus.FINISH);
			node.setStatus(MilestoneStatus.FINISH);
			table.setStatus(MilestoneStatus.FINISH);
			snapshot.setStatus(MilestoneStatus.FINISH);
			cdc.setStatus(MilestoneStatus.FINISH);
			Assertions.assertEquals(MilestoneAspectTask.KPI_CDC, milestoneAspectTask.getTaskSyncStatus());
		}
	}

	@Nested
	class handleEngineDeductionTest {
		EngineDeductionAspect aspect;
		MilestoneAspectTask milestoneAspectTask = new MilestoneAspectTask();

		@BeforeEach
		void init() {
			ReflectionTestUtils.setField(milestoneAspectTask, "log", mock(Log.class));
			aspect = mock(EngineDeductionAspect.class);
			when(aspect.getState()).thenReturn(DEDUCTION_START);
		}


		@Test
		void testDEDUCTION_START() {
			Assertions.assertNull(milestoneAspectTask.handleEngineDeduction(aspect));
		}

		@Test
		void testDEDUCTION_END() {
			when(aspect.getState()).thenReturn(DEDUCTION_END);
			Assertions.assertNull(milestoneAspectTask.handleEngineDeduction(aspect));
		}

		@Test
		void testDEDUCTION_ERROR() {
			when(aspect.getState()).thenReturn(DEDUCTION_ERROR);
			Assertions.assertNull(milestoneAspectTask.handleEngineDeduction(aspect));
		}
	}

	@Nested
	class HandleRetryTest {

		private MilestoneAspectTask milestoneAspectTask;
		private RetryLifeCycleAspect aspect;
		private Map<String, MilestoneEntity> milestones;
		private Map<String, Object> retryMetadata;

		@BeforeEach
		void setUp() {
			milestoneAspectTask = mock(MilestoneAspectTask.class);
			doCallRealMethod().when(milestoneAspectTask).handleRetry(any(RetryLifeCycleAspect.class));
			doNothing().when(milestoneAspectTask).taskRetryAlarm(anyLong());

			aspect = new RetryLifeCycleAspect();
			milestones = new HashMap<>();
			ReflectionTestUtils.setField(milestoneAspectTask, "milestones", milestones);

			retryMetadata = new HashMap<>();
			retryMetadata.put("errorType", "CONNECTION_ERROR");
			retryMetadata.put("tableName", "test_table");
		}

		@Test
		void testHandleRetryWithNoMilestones() {
			aspect.setRetrying(true);
			aspect.setRetryTimes(5L);

			Assertions.assertDoesNotThrow(() -> {
				milestoneAspectTask.handleRetry(aspect);
			});

			verify(milestoneAspectTask, times(1)).taskRetryAlarm(5L);
		}

		@Test
		void testHandleRetryWithRunningMilestone() {
			MilestoneEntity runningEntity = new MilestoneEntity();
			runningEntity.setStatus(MilestoneStatus.RUNNING);
			milestones.put("test_running", runningEntity);

			MilestoneEntity finishedEntity = new MilestoneEntity();
			finishedEntity.setStatus(MilestoneStatus.FINISH);
			milestones.put("test_finished", finishedEntity);

			aspect.setRetrying(true);
			aspect.setRetryTimes(3L);
			aspect.setStartRetryTs(1000L);
			aspect.setEndRetryTs(2000L);
			aspect.setNextRetryTs(3000L);
			aspect.setTotalRetries(10L);
			aspect.setRetryOp("WRITE");
			aspect.setSuccess(false);
			aspect.setRetryMetadata(retryMetadata);

			milestoneAspectTask.handleRetry(aspect);

			MilestoneEntity updatedEntity = milestones.get("test_running");
			Assertions.assertTrue(updatedEntity.getRetrying());
			Assertions.assertEquals(3L, updatedEntity.getRetryTimes());
			Assertions.assertEquals(1000L, updatedEntity.getStartRetryTs());
			Assertions.assertEquals(2000L, updatedEntity.getEndRetryTs());
			Assertions.assertEquals(3000L, updatedEntity.getNextRetryTs());
			Assertions.assertEquals(10L, updatedEntity.getTotalOfRetries());
			Assertions.assertEquals("WRITE", updatedEntity.getRetryOp());
			Assertions.assertFalse(updatedEntity.getRetrySuccess());
			Assertions.assertEquals(retryMetadata, updatedEntity.getRetryMetadata());

			MilestoneEntity finishedMilestone = milestones.get("test_finished");
			Assertions.assertNull(finishedMilestone.getRetrying());

			verify(milestoneAspectTask, times(1)).taskRetryAlarm(3L);
		}


		@Test
		void testHandleRetryWithZeroRetryTimes() {
			MilestoneEntity runningEntity = new MilestoneEntity();
			runningEntity.setStatus(MilestoneStatus.RUNNING);
			milestones.put("test_running", runningEntity);

			aspect.setRetrying(false);
			aspect.setRetryTimes(0L);
			aspect.setRetryOp("WRITE");

			milestoneAspectTask.handleRetry(aspect);

			MilestoneEntity updatedEntity = milestones.get("test_running");
			Assertions.assertFalse(updatedEntity.getRetrying());
			Assertions.assertEquals(0L, updatedEntity.getRetryTimes());
			Assertions.assertEquals("WRITE", updatedEntity.getRetryOp());

			verify(milestoneAspectTask, times(0)).taskRetryAlarm(anyLong());
		}

		@Test
		void testHandleRetryWithMultipleMilestonesPreferRunning() {
			MilestoneEntity runningEntity = new MilestoneEntity();
			runningEntity.setStatus(MilestoneStatus.RUNNING);
			milestones.put("running_milestone", runningEntity);

			MilestoneEntity cdcEntity = new MilestoneEntity();
			cdcEntity.setStatus(MilestoneStatus.FINISH);
			milestones.put(MilestoneAspectTask.KPI_CDC, cdcEntity);

			MilestoneEntity errorEntity = new MilestoneEntity();
			errorEntity.setStatus(MilestoneStatus.ERROR);
			milestones.put("error_milestone", errorEntity);

			aspect.setRetrying(true);
			aspect.setRetryTimes(2L);

			milestoneAspectTask.handleRetry(aspect);

			Assertions.assertTrue(milestones.get("running_milestone").getRetrying());
			Assertions.assertEquals(2L, milestones.get("running_milestone").getRetryTimes());

			Assertions.assertNull(milestones.get(MilestoneAspectTask.KPI_CDC).getRetrying());
			Assertions.assertNull(milestones.get("error_milestone").getRetrying());

			verify(milestoneAspectTask, times(1)).taskRetryAlarm(2L);
		}

		@Test
		void testHandleRetryWithNullValues() {
			MilestoneEntity runningEntity = new MilestoneEntity();
			runningEntity.setStatus(MilestoneStatus.RUNNING);
			milestones.put("test_running", runningEntity);

			aspect.setRetrying(false);
			aspect.setRetryTimes(1L);
			aspect.setStartRetryTs(null);
			aspect.setEndRetryTs(null);
			aspect.setNextRetryTs(null);
			aspect.setTotalRetries(null);
			aspect.setRetryOp(null);
			aspect.setSuccess(null);
			aspect.setRetryMetadata(null);

			Assertions.assertDoesNotThrow(() -> {
				milestoneAspectTask.handleRetry(aspect);
			});

			MilestoneEntity updatedEntity = milestones.get("test_running");
			Assertions.assertTrue(!updatedEntity.getRetrying());
			Assertions.assertEquals(1L, updatedEntity.getRetryTimes());
			Assertions.assertNull(updatedEntity.getStartRetryTs());
			Assertions.assertNull(updatedEntity.getEndRetryTs());
			Assertions.assertNull(updatedEntity.getNextRetryTs());
			Assertions.assertNull(updatedEntity.getTotalOfRetries());
			Assertions.assertNull(updatedEntity.getRetryOp());
			Assertions.assertNull(updatedEntity.getRetrySuccess());
			Assertions.assertNull(updatedEntity.getRetryMetadata());

			verify(milestoneAspectTask, times(1)).taskRetryAlarm(1L);
		}

		@Test
		void testHandleRetryStopClearsAllStaleRetryingMilestones() {
			MilestoneEntity snapshotEntity = new MilestoneEntity();
			snapshotEntity.setCode(MilestoneAspectTask.KPI_SNAPSHOT);
			snapshotEntity.setStatus(MilestoneStatus.RUNNING);
			milestones.put(MilestoneAspectTask.KPI_SNAPSHOT, snapshotEntity);

			MilestoneEntity cdcEntity = new MilestoneEntity();
			cdcEntity.setCode(MilestoneAspectTask.KPI_CDC);
			cdcEntity.setStatus(MilestoneStatus.FINISH);
			cdcEntity.setRetrying(true);
			cdcEntity.setRetryTimes(1L);
			cdcEntity.setNextRetryTs(3000L);
			milestones.put(MilestoneAspectTask.KPI_CDC, cdcEntity);

			aspect.setRetrying(false);
			aspect.setRetryTimes(11L);
			aspect.setSuccess(true);
			aspect.setRetryOp("SOURCE_STREAM_READ");

			milestoneAspectTask.handleRetry(aspect);

			Assertions.assertFalse(Boolean.TRUE.equals(snapshotEntity.getRetrying()));
			Assertions.assertFalse(Boolean.TRUE.equals(cdcEntity.getRetrying()));
			Assertions.assertNull(cdcEntity.getNextRetryTs());
		}

		@Test
		void testHandleRetryStartClearsStaleRetryingOnFinishedMilestones() {
			MilestoneEntity runningEntity = new MilestoneEntity();
			runningEntity.setCode("running_milestone");
			runningEntity.setStatus(MilestoneStatus.RUNNING);
			milestones.put("running_milestone", runningEntity);

			MilestoneEntity cdcEntity = new MilestoneEntity();
			cdcEntity.setCode(MilestoneAspectTask.KPI_CDC);
			cdcEntity.setStatus(MilestoneStatus.FINISH);
			cdcEntity.setRetrying(true);
			cdcEntity.setRetryTimes(1L);
			cdcEntity.setNextRetryTs(3000L);
			milestones.put(MilestoneAspectTask.KPI_CDC, cdcEntity);

			aspect.setRetrying(true);
			aspect.setRetryTimes(2L);
			aspect.setNextRetryTs(6000L);
			aspect.setRetryOp("SOURCE_STREAM_READ");

			milestoneAspectTask.handleRetry(aspect);

			Assertions.assertTrue(Boolean.TRUE.equals(runningEntity.getRetrying()));
			Assertions.assertEquals(2L, runningEntity.getRetryTimes());
			Assertions.assertFalse(Boolean.TRUE.equals(cdcEntity.getRetrying()));
			Assertions.assertNull(cdcEntity.getNextRetryTs());
		}
	}

	@Nested
	class TaskRetryAlarmTest {

		private MilestoneAspectTask milestoneAspectTask;
		private ClientMongoOperator clientMongoOperator;
		private TaskDto task;

		@BeforeEach
		void setUp() {
			milestoneAspectTask = mock(MilestoneAspectTask.class);
			doCallRealMethod().when(milestoneAspectTask).taskRetryAlarm(anyLong());

			clientMongoOperator = mock(ClientMongoOperator.class);
			ReflectionTestUtils.setField(milestoneAspectTask, "clientMongoOperator", clientMongoOperator);

			task = new TaskDto();
			task.setId(new ObjectId("507f1f77bcf86cd799439011"));
			ReflectionTestUtils.setField(milestoneAspectTask, "task", task);
			ReflectionTestUtils.setField(milestoneAspectTask, "log", mock(Log.class));
		}

		@Test
		void testTaskRetryAlarmSuccess() {
			Long retryTimes = 5L;
			UpdateResult updateResult = mock(UpdateResult.class);
			when(clientMongoOperator.update(any(Query.class), any(Update.class), anyString()))
					.thenReturn(updateResult);

			Assertions.assertDoesNotThrow(() -> {
				milestoneAspectTask.taskRetryAlarm(retryTimes);
			});

			verify(clientMongoOperator, times(1)).update(any(Query.class), any(Update.class), anyString());
		}

		@Test
		void testTaskRetryAlarmWithException() {
			Long retryTimes = 3L;
			RuntimeException exception = new RuntimeException("Database connection failed");
			when(clientMongoOperator.update(any(Query.class), any(Update.class), anyString()))
					.thenThrow(exception);

			try (MockedStatic<TmUnavailableException> mockedStatic = mockStatic(TmUnavailableException.class)) {
				mockedStatic.when(() -> TmUnavailableException.notInstance(exception)).thenReturn(true);

				Assertions.assertDoesNotThrow(() -> {
					milestoneAspectTask.taskRetryAlarm(retryTimes);
				});

				verify(clientMongoOperator, times(1)).update(any(Query.class), any(Update.class), anyString());
				mockedStatic.verify(() -> TmUnavailableException.notInstance(exception), times(1));
			}
		}

		@Test
		void testTaskRetryAlarmWithTmUnavailableException() {
			Long retryTimes = 2L;
			TmUnavailableException tmException = new TmUnavailableException("tm-url", "POST", null, new ResponseBody());
			when(clientMongoOperator.update(any(Query.class), any(Update.class), anyString()))
					.thenThrow(tmException);

			try (MockedStatic<TmUnavailableException> mockedStatic = mockStatic(TmUnavailableException.class)) {
				mockedStatic.when(() -> TmUnavailableException.notInstance(tmException)).thenReturn(false);

				Assertions.assertDoesNotThrow(() -> {
					milestoneAspectTask.taskRetryAlarm(retryTimes);
				});

				verify(clientMongoOperator, times(1)).update(any(Query.class), any(Update.class), anyString());
				mockedStatic.verify(() -> TmUnavailableException.notInstance(tmException), times(1));
			}
		}

		@Test
		void testTaskRetryAlarmWithZeroRetryTimes() {
			Long retryTimes = 0L;
			UpdateResult updateResult = mock(UpdateResult.class);
			when(clientMongoOperator.update(any(Query.class), any(Update.class), anyString()))
					.thenReturn(updateResult);

			Assertions.assertDoesNotThrow(() -> {
				milestoneAspectTask.taskRetryAlarm(retryTimes);
			});

			verify(clientMongoOperator, times(1)).update(any(Query.class), any(Update.class), anyString());
		}

	}

	@Test
	void testSetError() {
		MilestoneAspectTask milestoneAspectTask = new MilestoneAspectTask();
		ReflectionTestUtils.setField(milestoneAspectTask, "log", mock(Log.class));

		MilestoneEntity entity = new MilestoneEntity();
		entity.setStatus(MilestoneStatus.RUNNING);

		WriteErrorAspect aspect = new WriteErrorAspect();
		aspect.error(new TapCodeException("test"));
		milestoneAspectTask.setError(aspect, entity);

		Assertions.assertEquals(MilestoneStatus.ERROR, entity.getStatus());
		Assertions.assertEquals("test", entity.getErrorCode());

		aspect = new WriteErrorAspect();
		aspect.error(new TapCodeException("test1"));
		milestoneAspectTask.setError(aspect, entity);
		Assertions.assertEquals("test", entity.getErrorCode());

		entity = new MilestoneEntity();
		aspect = new WriteErrorAspect();
		CoreException coreError = new CoreException("test");
		coreError.setCode(1);
		aspect.error(coreError);
		milestoneAspectTask.setError(aspect, entity);
		Assertions.assertEquals("1", entity.getErrorCode());
	}

	@Test
	void testSetError_1() {
		MilestoneAspectTask milestoneAspectTask = new MilestoneAspectTask();
		ReflectionTestUtils.setField(milestoneAspectTask, "log", mock(Log.class));

		MilestoneEntity entity = new MilestoneEntity();
		entity.setStatus(MilestoneStatus.RUNNING);

		EngineDeductionAspect aspect = new EngineDeductionAspect();
		aspect.error(new TapCodeException("test"));
		milestoneAspectTask.setError(aspect, entity);

		Assertions.assertEquals(MilestoneStatus.ERROR, entity.getStatus());
		Assertions.assertEquals("test", entity.getErrorCode());

		aspect = new EngineDeductionAspect();
		TapCodeException error = new TapCodeException("test1");
		error.dynamicDescriptionParameters("test1", "test2");
		aspect.error(error);
		milestoneAspectTask.setError(aspect, entity);
		Assertions.assertEquals("test", entity.getErrorCode());
		Assertions.assertNotNull(entity.getDynamicDescriptionParameters());
		Assertions.assertEquals(2, entity.getDynamicDescriptionParameters().length);

		entity = new MilestoneEntity();
		aspect = new EngineDeductionAspect();
		CoreException coreError = new CoreException("test1");
		coreError.setCode(1);
		aspect.error(coreError);
		milestoneAspectTask.setError(aspect, entity);
		Assertions.assertEquals("1", entity.getErrorCode());
		Assertions.assertNull(entity.getDynamicDescriptionParameters());
	}


	@Nested
	class OrderOfTest {
		@Test
		void testOrderOf_whenCodeExists() {
			MilestoneAspectTask instance = new MilestoneAspectTask();
			// mock log to avoid NPE in constructor initializations
			ReflectionTestUtils.setField(instance, "log", mock(Log.class));
			Map<String, Integer> orderMap = new ConcurrentHashMap<>();
			orderMap.put("SNAPSHOT", 3);
			orderMap.put("CDC", 7);
			ReflectionTestUtils.setField(instance, "milestoneOrder", orderMap);
			String orderSnapshot = ReflectionTestUtils.invokeMethod(instance, "orderOf", "SNAPSHOT");
			String orderCdc = ReflectionTestUtils.invokeMethod(instance, "orderOf", "CDC");
			Assertions.assertEquals("3", orderSnapshot);
			Assertions.assertEquals("7", orderCdc);
		}

		@Test
		void testOrderOf_whenCodeNotExists() {
			MilestoneAspectTask instance = new MilestoneAspectTask();
			ReflectionTestUtils.setField(instance, "log", mock(Log.class));
			Map<String, Integer> orderMap = new ConcurrentHashMap<>();
			orderMap.put("EXISTING", 1);
			ReflectionTestUtils.setField(instance, "milestoneOrder", orderMap);
			String orderUnknown = ReflectionTestUtils.invokeMethod(instance, "orderOf", "UNKNOWN");
			Assertions.assertEquals("999", orderUnknown);
		}
	}

	@Nested
	class ReportMilestoneStatusTest {
		MilestoneAspectTask instance;
		TaskDto task;
		String key;
		Map<String, List<?>> cache;

		@BeforeEach
		void setUp() {
			instance = new MilestoneAspectTask();
			ReflectionTestUtils.setField(instance, "log", mock(Log.class));
			task = new TaskDto();
			task.setId(new ObjectId("507f1f77bcf86cd799439099"));
			task.setName("t-name");
			task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
			instance.setTask(task);
			cache = (Map<String, List<?>>) ReflectionTestUtils.getField(MilestoneAspectTask.class, "PROMETHEUS_CACHE_MAP");
			key = task.getId().toHexString() + "_status";
			if (cache != null) cache.remove(key);
			ReflectionTestUtils.setField(instance, "milestoneOrder", new ConcurrentHashMap<>());
		}

		@AfterEach
		void tearDown() {
			if (cache != null && key != null) cache.remove(key);
		}

		private Object getFieldValue(Object obj, String name) {
			try {
				Field f = obj.getClass().getDeclaredField(name);
				f.setAccessible(true);
				return f.get(obj);
			} catch (Exception e) {
				throw new RuntimeException(e);
			}
		}

		@Test
		void testDefaultOrderAndNaN() {
			Map<String, Integer> orderMap = new ConcurrentHashMap<>();
			orderMap.put("UNIT_CODE", 5);
			ReflectionTestUtils.setField(instance, "milestoneOrder", orderMap);
			instance.reportMilestoneStatus("UNIT_CODE", MilestoneStatus.RUNNING, Double.NaN, null);
			List<?> list = (List<?>) cache.get(key);
			Assertions.assertNotNull(list);
			Object pc = list.get(list.size() - 1);
			Assertions.assertEquals("UNIT_CODE", getFieldValue(pc, "code"));
			Assertions.assertEquals(MilestoneStatus.RUNNING, getFieldValue(pc, "status"));
			Assertions.assertEquals("5", getFieldValue(pc, "order"));
		}

		@Test
		void testMinusOneNotCached() {
			instance.reportMilestoneStatus("X", MilestoneStatus.FINISH, -1, null);
			Assertions.assertNull(cache.get(key));
		}

		@Test
		void testProvidedOrderUsed() {
			instance.reportMilestoneStatus("CODE2", MilestoneStatus.FINISH, 1, "42");
			List<?> list = (List<?>) cache.get(key);
			Assertions.assertNotNull(list);
			Object pc = list.get(list.size() - 1);
			Assertions.assertEquals("CODE2", getFieldValue(pc, "code"));
			Assertions.assertEquals("42", getFieldValue(pc, "order"));
		}

		@Test
		void testExceptionLogged() {
			MilestoneAspectTask inst2 = new MilestoneAspectTask();
			Log l = mock(Log.class);
			ReflectionTestUtils.setField(inst2, "log", l);
			// task 保持为 null 以触发异常并被捕获
			Assertions.assertDoesNotThrow(() -> inst2.reportMilestoneStatus("ANY", MilestoneStatus.WAITING, 1d, null));
			verify(l, times(1)).error(anyString(), any(Throwable.class));
		}
	}

	@Nested
	class ReportMilestoneTimeTest {
		MilestoneAspectTask instance;
		TaskDto task;
		String key;
		Map<String, List<?>> cache;

		@BeforeEach
		void setUp() {
			instance = new MilestoneAspectTask();
			ReflectionTestUtils.setField(instance, "log", mock(Log.class));
			task = new TaskDto();
			task.setId(new ObjectId("507f1f77bcf86cd7994390aa"));
			task.setName("t-name");
			task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
			instance.setTask(task);
			cache = (Map<String, List<?>>) ReflectionTestUtils.getField(MilestoneAspectTask.class, "PROMETHEUS_CACHE_MAP");
			key = task.getId().toHexString() + "_time";
			if (cache != null) cache.remove(key);
			ReflectionTestUtils.setField(instance, "milestoneOrder", new ConcurrentHashMap<>());
		}

		@AfterEach
		void tearDown() {
			if (cache != null && key != null) cache.remove(key);
		}

		private Object getFieldValue(Object obj, String name) {
			try {
				Field f = obj.getClass().getDeclaredField(name);
				f.setAccessible(true);
				return f.get(obj);
			} catch (Exception e) {
				throw new RuntimeException(e);
			}
		}

		@Test
		void testNotFinishOrError_noCache() {
			instance.reportMilestoneTime("UNIT_CODE", MilestoneStatus.RUNNING, 100L, null);
			Assertions.assertNull(cache.get(key));
		}

		@Test
		void testDefaultOrderAndCache_onFinish() {
			Map<String, Integer> orderMap = new ConcurrentHashMap<>();
			orderMap.put("UNIT_CODE", 6);
			ReflectionTestUtils.setField(instance, "milestoneOrder", orderMap);
			instance.reportMilestoneTime("UNIT_CODE", MilestoneStatus.FINISH, 123L, null);
			List<?> list = (List<?>) cache.get(key);
			Assertions.assertNotNull(list);
			Object pc = list.get(list.size() - 1);
			Assertions.assertEquals("UNIT_CODE", getFieldValue(pc, "code"));
			Assertions.assertEquals(MilestoneStatus.FINISH, getFieldValue(pc, "status"));
			Assertions.assertEquals(123L, getFieldValue(pc, "duration"));
			Assertions.assertEquals("6", getFieldValue(pc, "order"));
		}

		@Test
		void testProvidedOrderUsed_onError() {
			instance.reportMilestoneTime("CODE2", MilestoneStatus.ERROR, 55L, "77");
			List<?> list = (List<?>) cache.get(key);
			Assertions.assertNotNull(list);
			Object pc = list.get(list.size() - 1);
			Assertions.assertEquals("CODE2", getFieldValue(pc, "code"));
			Assertions.assertEquals(MilestoneStatus.ERROR, getFieldValue(pc, "status"));
			Assertions.assertEquals(55L, getFieldValue(pc, "duration"));
			Assertions.assertEquals("77", getFieldValue(pc, "order"));
		}

		@Test
		void testMinusOneNotCached() {
			instance.reportMilestoneTime("X", MilestoneStatus.FINISH, -1L, null);
			Assertions.assertNull(cache.get(key));
		}

		@Test
		void testExceptionLogged() {
			MilestoneAspectTask inst2 = new MilestoneAspectTask();
			Log l = mock(Log.class);
			ReflectionTestUtils.setField(inst2, "log", l);
			// 不设置 task，以触发异常并被捕获
			Assertions.assertDoesNotThrow(() -> inst2.reportMilestoneTime("ANY", MilestoneStatus.FINISH, 1L, null));
			verify(l, times(1)).error(anyString(), any(Throwable.class));
		}
	}

	@Nested
	class SetRunningAndFinishTest {
		private MilestoneAspectTask taskInstance;

		@BeforeEach
		void setUp() {
			taskInstance = new MilestoneAspectTask();
			ReflectionTestUtils.setField(taskInstance, "log", mock(Log.class));
			TaskDto taskDto = new TaskDto();
			taskDto.setId(new ObjectId("507f1f77bcf86cd7994390aa"));
			taskDto.setName("test-task");
			taskInstance.setTask(taskDto);
			ReflectionTestUtils.setField(taskInstance, "milestoneOrder", new ConcurrentHashMap<>());
		}

		@Test
		void testSetRunningWithSkipStatus() {
			MilestoneEntity milestone = new MilestoneEntity();
			milestone.setCode("SNAPSHOT");
			milestone.setStatus(MilestoneStatus.SKIP);
			milestone.setBegin(100L);
			milestone.setEnd(200L);

			taskInstance.setRunning(milestone);

			Assertions.assertEquals(MilestoneStatus.SKIP, milestone.getStatus());
			Assertions.assertEquals(100L, milestone.getBegin());
			Assertions.assertEquals(200L, milestone.getEnd());
		}

		@Test
		void testSetFinishWithSkipStatus() {
			MilestoneEntity milestone = new MilestoneEntity();
			milestone.setCode("SNAPSHOT");
			milestone.setStatus(MilestoneStatus.SKIP);
			milestone.setBegin(100L);
			milestone.setEnd(200L);

			taskInstance.setFinish(milestone);

			Assertions.assertEquals(MilestoneStatus.SKIP, milestone.getStatus());
			Assertions.assertEquals(100L, milestone.getBegin());
			Assertions.assertEquals(200L, milestone.getEnd());
		}

		@Test
		void testSetRunningNormal() {
			MilestoneEntity milestone = new MilestoneEntity();
			milestone.setCode("SNAPSHOT");
			milestone.setStatus(MilestoneStatus.WAITING);

			taskInstance.setRunning(milestone);

			Assertions.assertEquals(MilestoneStatus.RUNNING, milestone.getStatus());
			Assertions.assertNotNull(milestone.getBegin());
			Assertions.assertNull(milestone.getEnd());
		}

		@Test
		void testSetFinishNormal() {
			MilestoneEntity milestone = new MilestoneEntity();
			milestone.setCode("SNAPSHOT");
			milestone.setStatus(MilestoneStatus.RUNNING);
			milestone.setBegin(100L);

			taskInstance.setFinish(milestone);

			Assertions.assertEquals(MilestoneStatus.FINISH, milestone.getStatus());
			Assertions.assertEquals(100L, milestone.getBegin());
			Assertions.assertNotNull(milestone.getEnd());
		}
	}

	@Nested
	class OnStartSkipSnapshotTest {
		private MilestoneAspectTask taskInstance;
		private TaskDto taskDto;
		private ClientMongoOperator mongoOperator;
		private ScheduledExecutorService executorService;

		@BeforeEach
		void setUp() {
			taskInstance = new MilestoneAspectTask();
			ReflectionTestUtils.setField(taskInstance, "log", mock(Log.class));
			
			taskDto = new TaskDto();
			taskDto.setId(new ObjectId("507f1f77bcf86cd7994390aa"));
			taskDto.setName("test-task");
			taskDto.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
			taskDto.setSyncType(TaskDto.SYNC_TYPE_SYNC);
			DAG dag = mock(DAG.class);
			when(dag.getNodes()).thenReturn(new ArrayList<>());
			taskDto.setDag(dag);

			taskInstance.setTask(taskDto);

			Map<String, MilestoneEntity> milestones = new ConcurrentHashMap<>();
			Map<String, Map<String, MilestoneEntity>> nodeMilestones = new ConcurrentHashMap<>();
			Map<String, MilestoneStatus> dataNodeInitMap = new ConcurrentHashMap<>();
			ReflectionTestUtils.setField(taskInstance, "milestones", milestones);
			ReflectionTestUtils.setField(taskInstance, "nodeMilestones", nodeMilestones);
			ReflectionTestUtils.setField(taskInstance, "dataNodeInitMap", dataNodeInitMap);
			ReflectionTestUtils.setField(taskInstance, "milestoneOrder", new ConcurrentHashMap<>());

			mongoOperator = mock(ClientMongoOperator.class);
			ReflectionTestUtils.setField(taskInstance, "clientMongoOperator", mongoOperator);

			executorService = mock(ScheduledExecutorService.class);
			ReflectionTestUtils.setField(taskInstance, "executorService", executorService);
			when(executorService.scheduleWithFixedDelay(any(Runnable.class), anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(mock());
		}

		@Test
		void testOnStartWithSkipSnapshotTrue() {
			try (MockedStatic<BeanUtil> bu = mockStatic(BeanUtil.class)) {
				bu.when(() -> BeanUtil.getBean(ClientMongoOperator.class)).thenReturn(mongoOperator);

				// 1. 设置有同步进度
				Map<String, Object> attrs = new HashMap<>();
				attrs.put("syncProgress", "some-progress");
				
				// 2. 模拟从数据库拉出来的历史 milestone 包含已完成的 SNAPSHOT
				Map<String, Object> milestoneDb = new HashMap<>();
				Map<String, Object> snapshotEntityMap = new HashMap<>();
				snapshotEntityMap.put("status", "FINISH");
				snapshotEntityMap.put("begin", 1000L);
				snapshotEntityMap.put("end", 2000L);
				milestoneDb.put("SNAPSHOT", snapshotEntityMap);
				attrs.put("milestone", milestoneDb);

				// 3. 模拟节点里程碑
				Map<String, Object> nodeMilestonesDb = new HashMap<>();
				Map<String, Object> subMap = new HashMap<>();
				Map<String, Object> readSnapshotEntityMap = new HashMap<>();
				readSnapshotEntityMap.put("status", "FINISH");
				readSnapshotEntityMap.put("begin", 1000L);
				readSnapshotEntityMap.put("end", 1500L);
				subMap.put("SNAPSHOT_READ", readSnapshotEntityMap);
				nodeMilestonesDb.put("node-1", subMap);
				attrs.put("nodeMilestones", nodeMilestonesDb);

				TaskDto dbTaskDto = new TaskDto();
				dbTaskDto.setAttrs(attrs);

				when(mongoOperator.findOne(any(Query.class), anyString(), eq(TaskDto.class))).thenReturn(dbTaskDto);

				taskDto.setAttrs(attrs);

				taskInstance.onStart(mock(TaskStartAspect.class));

				// 验证 isSkipSnapshot 为 true 后的状态变化
				Map<String, MilestoneEntity> milestones = (Map<String, MilestoneEntity>) ReflectionTestUtils.getField(taskInstance, "milestones");
				Map<String, Map<String, MilestoneEntity>> nodeMilestones = (Map<String, Map<String, MilestoneEntity>>) ReflectionTestUtils.getField(taskInstance, "nodeMilestones");

				Assertions.assertNotNull(milestones.get("SNAPSHOT"));
				Assertions.assertEquals("SKIP", milestones.get("SNAPSHOT").getStatus().name());
				
				Assertions.assertNotNull(nodeMilestones.get("node-1"));
				Assertions.assertEquals("SKIP", nodeMilestones.get("node-1").get("SNAPSHOT_READ").getStatus().name());
			}
		}

		@Test
		void testOnStartWithSkipSnapshotFalseDueToNoSnapshotFinished() {
			try (MockedStatic<BeanUtil> bu = mockStatic(BeanUtil.class)) {
				bu.when(() -> BeanUtil.getBean(ClientMongoOperator.class)).thenReturn(mongoOperator);

				// 1. 设置有同步进度
				Map<String, Object> attrs = new HashMap<>();
				attrs.put("syncProgress", "some-progress");
				
				// 2. 模拟从数据库拉出来的历史里程碑未完成 (RUNNING)
				Map<String, Object> milestoneDb = new HashMap<>();
				Map<String, Object> snapshotEntityMap = new HashMap<>();
				snapshotEntityMap.put("status", "RUNNING");
				snapshotEntityMap.put("begin", 1000L);
				milestoneDb.put("SNAPSHOT", snapshotEntityMap);
				attrs.put("milestone", milestoneDb);

				TaskDto dbTaskDto = new TaskDto();
				dbTaskDto.setAttrs(attrs);

				when(mongoOperator.findOne(any(Query.class), anyString(), eq(TaskDto.class))).thenReturn(dbTaskDto);

				taskDto.setAttrs(attrs);

				taskInstance.onStart(mock(TaskStartAspect.class));

				// 验证 isSkipSnapshot 为 false 时的状态变化（KPI_SNAPSHOT 会被清空，重新创建为 WAITING）
				Map<String, MilestoneEntity> milestones = (Map<String, MilestoneEntity>) ReflectionTestUtils.getField(taskInstance, "milestones");
				Assertions.assertNotNull(milestones.get("SNAPSHOT"));
				Assertions.assertNotEquals("SKIP", milestones.get("SNAPSHOT").getStatus().name());
			}
		}
	}

	@Nested
	class PureCdcRetryMilestoneTest {
		private MilestoneAspectTask taskInstance;
		private TaskDto taskDto;
		private ClientMongoOperator mongoOperator;
		private ScheduledExecutorService executorService;
		private TypeHandlers<Aspect, Void> observerHandlers;
		private DataProcessorContext sourceContext;
		private DataProcessorContext targetContext;

		@BeforeEach
		void setUp() {
			taskInstance = new MilestoneAspectTask();
			ReflectionTestUtils.setField(taskInstance, "log", mock(Log.class));

			taskDto = new TaskDto();
			taskDto.setId(new ObjectId("507f1f77bcf86cd7994390bb"));
			taskDto.setName("PGSQLToMSSQL-CMAccount-SIT");
			taskDto.setType(TaskDto.TYPE_CDC);
			taskDto.setSyncType(TaskDto.SYNC_TYPE_SYNC);
			DAG dag = mock(DAG.class);
			when(dag.getNodes()).thenReturn(new ArrayList<>());
			taskDto.setDag(dag);
			taskInstance.setTask(taskDto);

			ReflectionTestUtils.setField(taskInstance, "milestones", new ConcurrentHashMap<>());
			ReflectionTestUtils.setField(taskInstance, "nodeMilestones", new ConcurrentHashMap<>());
			ReflectionTestUtils.setField(taskInstance, "dataNodeInitMap", new ConcurrentHashMap<>());
			ReflectionTestUtils.setField(taskInstance, "milestoneOrder", new ConcurrentHashMap<>());

			mongoOperator = mock(ClientMongoOperator.class);
			ReflectionTestUtils.setField(taskInstance, "clientMongoOperator", mongoOperator);

			executorService = mock(ScheduledExecutorService.class);
			ReflectionTestUtils.setField(taskInstance, "executorService", executorService);
			when(executorService.scheduleWithFixedDelay(any(Runnable.class), anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(mock());

			observerHandlers = (TypeHandlers<Aspect, Void>) ReflectionTestUtils.getField(taskInstance, "observerHandlers");

			sourceContext = mock(DataProcessorContext.class);
			Node sourceNode = mock(Node.class);
			when(sourceNode.getId()).thenReturn("source-node-1");
			when(sourceContext.getNode()).thenReturn(sourceNode);

			targetContext = mock(DataProcessorContext.class);
			Node targetNode = mock(Node.class);
			when(targetNode.getId()).thenReturn("target-node-1");
			when(targetContext.getNode()).thenReturn(targetNode);
		}

		private RetryLifeCycleAspect newRetryAspect(boolean retrying, long retryTimes, long totalRetries, Long nextRetryTs, Boolean success) {
			RetryLifeCycleAspect aspect = new RetryLifeCycleAspect().dataProcessorContext(sourceContext);
			aspect.setRetrying(retrying);
			aspect.setRetryTimes(retryTimes);
			aspect.setTotalRetries(totalRetries);
			aspect.setRetryOp("SOURCE_STREAM_READ");
			aspect.setNextRetryTs(nextRetryTs);
			aspect.setSuccess(success);
			return aspect;
		}

		@Test
		void testPureCdcRetryRecoveryClearsCdcRetryingWithoutGhostSnapshot() {
			try (MockedStatic<BeanUtil> bu = mockStatic(BeanUtil.class)) {
				bu.when(() -> BeanUtil.getBean(ClientMongoOperator.class)).thenReturn(mongoOperator);
				taskInstance.onStart(mock(TaskStartAspect.class));
			}

			observerHandlers.handle(new Snapshot2CDCAspect().dataProcessorContext(sourceContext));
			observerHandlers.handle(new CDCReadBeginAspect().dataProcessorContext(sourceContext));
			observerHandlers.handle(newRetryAspect(true, 1L, 30L, 1794799043000L, null));

			observerHandlers.handle(new CDCWriteBeginAspect().dataProcessorContext(targetContext));
			observerHandlers.handle(newRetryAspect(true, 2L, 30L, 1794799073000L, null));

			Map<String, MilestoneEntity> milestones = (Map<String, MilestoneEntity>) ReflectionTestUtils.getField(taskInstance, "milestones");
			Assertions.assertNull(milestones.get(MilestoneAspectTask.KPI_SNAPSHOT));
			MilestoneEntity cdc = milestones.get(MilestoneAspectTask.KPI_CDC);
			Assertions.assertNotNull(cdc);
			Assertions.assertEquals(MilestoneStatus.FINISH, cdc.getStatus());
			Assertions.assertEquals(2L, cdc.getRetryTimes());
			Assertions.assertTrue(Boolean.TRUE.equals(cdc.getRetrying()));

			observerHandlers.handle(newRetryAspect(false, 11L, 30L, null, true));

			Assertions.assertFalse(Boolean.TRUE.equals(cdc.getRetrying()));
			Assertions.assertEquals(11L, cdc.getRetryTimes());
			Assertions.assertEquals(Boolean.TRUE, cdc.getRetrySuccess());
		}

		@Test
		void testInitialSyncWithSnapshot2CdcKeepsSnapshotRunning() {
			taskDto.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
			try (MockedStatic<BeanUtil> bu = mockStatic(BeanUtil.class)) {
				bu.when(() -> BeanUtil.getBean(ClientMongoOperator.class)).thenReturn(mongoOperator);
				taskInstance.onStart(mock(TaskStartAspect.class));
			}

			observerHandlers.handle(new Snapshot2CDCAspect().dataProcessorContext(sourceContext));

			Map<String, MilestoneEntity> milestones = (Map<String, MilestoneEntity>) ReflectionTestUtils.getField(taskInstance, "milestones");
			MilestoneEntity snapshot = milestones.get(MilestoneAspectTask.KPI_SNAPSHOT);
			Assertions.assertNotNull(snapshot);
			Assertions.assertEquals(MilestoneStatus.RUNNING, snapshot.getStatus());
		}

		@Test
		void testPureCdcSnapshotWriteEndDoesNotCreateOrFinishSnapshotMilestone() {
			try (MockedStatic<BeanUtil> bu = mockStatic(BeanUtil.class)) {
				bu.when(() -> BeanUtil.getBean(ClientMongoOperator.class)).thenReturn(mongoOperator);
				taskInstance.onStart(mock(TaskStartAspect.class));
			}

			observerHandlers.handle(new SnapshotWriteEndAspect().dataProcessorContext(sourceContext));

			Map<String, MilestoneEntity> milestones = (Map<String, MilestoneEntity>) ReflectionTestUtils.getField(taskInstance, "milestones");
			Map<String, Map<String, MilestoneEntity>> nodeMilestones = (Map<String, Map<String, MilestoneEntity>>) ReflectionTestUtils.getField(taskInstance, "nodeMilestones");
			Assertions.assertNull(milestones.get(MilestoneAspectTask.KPI_SNAPSHOT));
			Assertions.assertNull(nodeMilestones.get("source-node-1"));
		}

		@Test
		void testInitialSyncCdcSnapshotWriteEndFinishesSnapshotMilestone() {
			taskDto.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
			try (MockedStatic<BeanUtil> bu = mockStatic(BeanUtil.class)) {
				bu.when(() -> BeanUtil.getBean(ClientMongoOperator.class)).thenReturn(mongoOperator);
				taskInstance.onStart(mock(TaskStartAspect.class));
			}

			observerHandlers.handle(new SnapshotWriteEndAspect().dataProcessorContext(targetContext));

			Map<String, MilestoneEntity> milestones = (Map<String, MilestoneEntity>) ReflectionTestUtils.getField(taskInstance, "milestones");
			Map<String, Map<String, MilestoneEntity>> nodeMilestones = (Map<String, Map<String, MilestoneEntity>>) ReflectionTestUtils.getField(taskInstance, "nodeMilestones");
			Assertions.assertEquals(MilestoneStatus.FINISH, milestones.get(MilestoneAspectTask.KPI_SNAPSHOT).getStatus());
			Assertions.assertEquals(MilestoneStatus.FINISH, nodeMilestones.get("target-node-1").get(MilestoneAspectTask.KPI_SNAPSHOT_WRITE).getStatus());
		}
	}
}
