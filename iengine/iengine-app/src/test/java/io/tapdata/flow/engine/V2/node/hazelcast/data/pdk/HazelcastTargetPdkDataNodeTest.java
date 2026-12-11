package io.tapdata.flow.engine.V2.node.hazelcast.data.pdk;

import base.BaseTaskTest;
import com.tapdata.constant.ConnectorContext;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.task.ExistsDataProcessEnum;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.entity.task.context.ProcessorBaseContext;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.MockTaskUtil;
import io.tapdata.aspect.TableInitFuncAspect;
import io.tapdata.aspect.TruncateTableFuncAspect;
import io.tapdata.aspect.WriteRecordFuncAspect;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.event.ddl.table.*;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.partition.TapPartition;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateTimeValue;
import io.tapdata.entity.simplify.TapSimplify;
import io.tapdata.entity.simplify.pretty.ClassHandlers;
import io.tapdata.error.TapEventException;
import io.tapdata.error.TaskTargetProcessorExCode_15;
import io.tapdata.exception.TapCodeException;
import io.tapdata.exception.TapPdkRetryableEx;
import io.tapdata.flow.engine.V2.exactlyonce.ExactlyOnceUtil;
import io.tapdata.flow.engine.V2.exactlyonce.write.OverflowToRocksDBSet;
import io.tapdata.flow.engine.V2.exception.TapExactlyOnceWriteExCode_22;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.concurrent.PartitionConcurrentProcessor;
import io.tapdata.flow.engine.V2.policy.WritePolicyService;
import io.tapdata.flow.engine.V2.util.SyncTypeEnum;
import io.tapdata.metric.collector.ISyncMetricCollector;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.FilterResults;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connection.GetTableInfoFunction;
import io.tapdata.pdk.apis.functions.connection.TableInfo;
import io.tapdata.pdk.apis.functions.connector.target.*;
import io.tapdata.pdk.apis.spec.TapNodeSpecification;
import io.tapdata.pdk.core.async.ThreadPoolExecutorEx;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.pdk.core.error.TapPdkRunnerUnknownException;
import io.tapdata.pdk.core.monitor.PDKInvocationMonitor;
import io.tapdata.pdk.core.tapnode.TapNodeInfo;
import io.tapdata.pdk.core.utils.CommonUtils;
import io.tapdata.pdk.core.utils.LoggerUtils;
import io.tapdata.schema.TapTableMap;
import io.tapdata.task.skiperrortable.ISkipErrorTable;
import io.tapdata.threadgroup.CpuMemoryCollector;
import lombok.SneakyThrows;
import org.apache.logging.log4j.Logger;
import org.bson.types.ObjectId;
import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.*;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.internal.verification.Times;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.util.ReflectionUtils;

import java.sql.Ref;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static io.tapdata.aspect.utils.AspectUtils.executeDataFuncAspect;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.*;

/**
 * @author samuel
 * @Description
 * @create 2023-12-13 10:38
 **/
class HazelcastTargetPdkDataNodeTest extends BaseTaskTest {
	private HazelcastTargetPdkDataNode hazelcastTargetPdkDataNode = mock(HazelcastTargetPdkDataNode.class);;
    ISkipErrorTable skipErrorTable;

    @BeforeEach
    void beforeEach() {
        skipErrorTable = mock(ISkipErrorTable.class);
        ReflectionTestUtils.setField(hazelcastTargetPdkDataNode, "skipErrorTable", skipErrorTable);
    }

	@Test
	void fromTapValueUsesDiscoveredPhysicalFieldsWithoutChangingLogicalModel() {
		Map<String, Map<String, TapField>> discoveredFields = new ConcurrentHashMap<>();
		ReflectionTestUtils.setField(hazelcastTargetPdkDataNode, "discoveredTargetFieldMaps", discoveredFields);
		doCallRealMethod().when(hazelcastTargetPdkDataNode).cacheDiscoveredTargetFields(any(TapTable.class));
		doCallRealMethod().when(hazelcastTargetPdkDataNode).targetFieldMapForFromTapValue(anyString(), anyMap());

		LinkedHashMap<String, TapField> physicalFields = new LinkedHashMap<>();
		physicalFields.put("birth_date", new TapField("birth_date", "DATE"));
		TapTable physicalTable = new TapTable();
		physicalTable.setId("target_table");
		physicalTable.setNameFieldMap(physicalFields);
		Map<String, TapField> logicalFields = Collections.singletonMap(
				"birth_date", new TapField("birth_date", "CHAR(10)"));

		hazelcastTargetPdkDataNode.cacheDiscoveredTargetFields(physicalTable);
		Map<String, TapField> resolvedFields = hazelcastTargetPdkDataNode.targetFieldMapForFromTapValue(
				"target_table", logicalFields);

		assertSame(physicalFields.get("birth_date"), resolvedFields.get("birth_date"));
		assertEquals("CHAR(10)", logicalFields.get("birth_date").getDataType());
	}

	@Nested
	class ExactlyOnceTransactionStopTest {
		private WriteRecordFunction writeCache;
		private AtomicBoolean running;
		private List<TapdataEvent> events;
		private List<TapEvent> records;

		@BeforeEach
		void setUp() {
			running = new AtomicBoolean(true);
			when(hazelcastTargetPdkDataNode.isRunning()).thenAnswer(invocation -> running.get());
			ConnectorNode connector = mock(ConnectorNode.class);
			ConnectorFunctions functions = mock(ConnectorFunctions.class);
			writeCache = mock(WriteRecordFunction.class);
			when(connector.getConnectorFunctions()).thenReturn(functions);
			when(functions.getWriteRecordFunction()).thenReturn(writeCache);
			when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connector);
			Node node = mock(TableNode.class);
			when(node.getId()).thenReturn("target-node");
			when(hazelcastTargetPdkDataNode.getNode()).thenReturn(node);
			DataProcessorContext context = mock(DataProcessorContext.class);
			TapTableMap tables = mock(TapTableMap.class);
			when(context.getTapTableMap()).thenReturn(tables);
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode, "dataProcessorContext", context);
			PDKMethodInvoker invoker = mock(PDKMethodInvoker.class);
			doCallRealMethod().when(invoker).runnable(any());
			doCallRealMethod().when(invoker).getRunnable();
			when(hazelcastTargetPdkDataNode.createPdkMethodInvoker()).thenReturn(invoker);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).processExactlyOnceWriteCache(anyList(), anyList(), anyBoolean());
			doCallRealMethod().when(hazelcastTargetPdkDataNode).throwTapCodeException(any(), any());
			Map<String, Object> cacheRow = new HashMap<>();
			cacheRow.put(ExactlyOnceUtil.NODE_ID_COL_NAME, "target-node");
			cacheRow.put(ExactlyOnceUtil.TABLE_NAME_COL_NAME, "t1");
			cacheRow.put(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME, "event-1");
			cacheRow.put(ExactlyOnceUtil.TIMESTAMP_COL_NAME, 1000L);
			TapdataEvent event = new TapdataEvent();
			event.setExactlyOnceWriteCache(TapInsertRecordEvent.create().after(cacheRow).init());
			events = Collections.singletonList(event);
			records = Collections.singletonList(new TapInsertRecordEvent().init());
		}

		@Test
		void stopAfterBusinessWriteMustRollbackInsteadOfCommittingWithoutCache() throws Throwable {
			doAnswer(invocation -> { running.set(false); return null; })
					.when(hazelcastTargetPdkDataNode).processEvents(anyList(), eq(false));
			assertThrows(ExactlyOnceWriteCancelledException.class, this::writeBatch);
			verify(hazelcastTargetPdkDataNode).transactionRollback();
			verify(hazelcastTargetPdkDataNode, never()).transactionCommit();
			verifyNoInteractions(writeCache);
		}

		@Test
		void stopDuringCacheWriteMustRollbackTheWholeBatch() throws Throwable {
			doAnswer(invocation -> { running.set(false); return null; })
					.when(writeCache).writeRecord(any(), anyList(), any(), any());
			assertThrows(ExactlyOnceWriteCancelledException.class, this::writeBatch);
			verify(hazelcastTargetPdkDataNode).transactionRollback();
			verify(hazelcastTargetPdkDataNode, never()).transactionCommit();
		}

		@Test
		void runningBatchCommitsBusinessDataAndCacheTogether() throws Throwable {
			writeBatch();
			verify(hazelcastTargetPdkDataNode).processEvents(records, false);
			verify(writeCache).writeRecord(any(), anyList(), any(), any());
			verify(hazelcastTargetPdkDataNode).transactionCommit();
			verify(hazelcastTargetPdkDataNode, never()).transactionRollback();
		}

		@Test
		void stoppedCancellationIsRecognizedThroughSerialConsumerWrapping() {
			doCallRealMethod().when(hazelcastTargetPdkDataNode).isStoppedExactlyOnceWrite(any());
			RuntimeException wrapped = new RuntimeException(new ExactlyOnceWriteCancelledException());
			assertFalse(hazelcastTargetPdkDataNode.isStoppedExactlyOnceWrite(wrapped));
			running.set(false);
			assertTrue(hazelcastTargetPdkDataNode.isStoppedExactlyOnceWrite(wrapped));
			assertFalse(hazelcastTargetPdkDataNode.isStoppedExactlyOnceWrite(new RuntimeException("write failed")));
		}

		@Test
		void interruptedStoppedCancellationIsRecognizedThroughPdkWrapping() {
			doCallRealMethod().when(hazelcastTargetPdkDataNode).isStoppedExactlyOnceWrite(any());
			running.set(false);
			Throwable wrapped = new io.tapdata.pdk.core.error.TapPdkRunnerUnknownException(new ExactlyOnceWriteCancelledException());
			boolean interrupted = Thread.currentThread().isInterrupted();
			Thread.currentThread().interrupt();
			try {
				assertTrue(hazelcastTargetPdkDataNode.isStoppedExactlyOnceWrite(wrapped));
				assertTrue(Thread.currentThread().isInterrupted());
			} finally {
				if (!interrupted) Thread.interrupted();
			}
		}

		@Test
		void cancellationWithRollbackFailureMustRemainAWriteError() throws Throwable {
			doAnswer(invocation -> { running.set(false); return null; })
					.when(hazelcastTargetPdkDataNode).processEvents(anyList(), eq(false));
			doThrow(new RuntimeException("rollback failed")).when(hazelcastTargetPdkDataNode).transactionRollback();
			TapCodeException error = assertThrows(TapCodeException.class, this::writeBatch);
			assertFalse(ExactlyOnceWriteCancelledException.isCleanCancellation(error));
			verify(hazelcastTargetPdkDataNode, never()).transactionCommit();
		}

		@Test
		void exactlyOnceThrottlePreAdmissionRunsOnceAcrossPdkRetries() throws Throwable {
			org.bson.types.ObjectId taskOid = new org.bson.types.ObjectId("65f000000000000000000905");
			TaskDto eoTask = new TaskDto();
			eoTask.setId(taskOid);
			eoTask.setSyncType("migrate");
			eoTask.setType("initial_sync+cdc");
			DataProcessorContext ctx = (DataProcessorContext) ReflectionTestUtils.getField(hazelcastTargetPdkDataNode, "dataProcessorContext");
			when(ctx.getTaskDto()).thenReturn(eoTask);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).resolveTargetThrottlePhase(any());

			io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry reg =
					io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry.getInstance();
			java.util.EnumMap<com.tapdata.tm.commons.throttle.ThrottlePhase, com.tapdata.tm.commons.throttle.ThrottlePhaseLimit> phases =
					new java.util.EnumMap<>(com.tapdata.tm.commons.throttle.ThrottlePhase.class);
			phases.put(com.tapdata.tm.commons.throttle.ThrottlePhase.CDC,
					com.tapdata.tm.commons.throttle.ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build());
			io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntime rt = reg.openRuntime(
					new io.tapdata.flow.engine.V2.throttle.TaskRunKey("t1", "migrate", taskOid.toHexString(), 1L),
					com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto.builder()
							.taskId(taskOid.toHexString()).desiredVersion(1L).phases(phases).build(),
					true);
			try {
				TapInsertRecordEvent rec1 = TapInsertRecordEvent.create().init().table("t1").after(Map.of("id", 1));
				TapInsertRecordEvent rec2 = TapInsertRecordEvent.create().init().table("t1").after(Map.of("id", 2));
				rec1.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "CDC");
				rec2.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "CDC");
				List<TapEvent> twoRecords = List.of(rec1, rec2);
				rt.getAggregator().snapshotAndRollWindow();

				try (MockedStatic<PDKInvocationMonitor> monitor = mockStatic(PDKInvocationMonitor.class)) {
					monitor.when(() -> PDKInvocationMonitor.invoke(any(), any(), any())).thenAnswer(invocation -> {
						PDKMethodInvoker invoker = invocation.getArgument(2);
						// Simulate PDK retry running the transaction runnable twice
						invoker.getRunnable().run();
						invoker.getRunnable().run();
						return null;
					});
					hazelcastTargetPdkDataNode.processExactlyOnceWriteCache(events, twoRecords, true);
				}

				verify(hazelcastTargetPdkDataNode, times(2)).transactionBegin();
				long admitted = rt.getAggregator().snapshotAndRollWindow().stream()
						.filter(s -> s.getDirection() == com.tapdata.tm.commons.throttle.ThrottleDirection.OUTPUT)
						.mapToLong(com.tapdata.tm.commons.throttle.TaskThrottleTelemetrySample::getAdmittedEvents)
						.sum();
				assertEquals(2L, admitted, "Pre-admission before PDK retry must count quota and telemetry only ONCE");
			} finally {
				reg.closeRuntime(taskOid.toHexString(), true, "test cleanup");
				reg.drainPendingStopEvidences();
			}
		}

		@Test
		void exactlyOnceTransactionTracksActiveTargetWriterUntilCommitOrRollbackCompletes() throws Throwable {
			org.bson.types.ObjectId taskOid = new org.bson.types.ObjectId("65f000000000000000000906");
			TaskDto eoTask = new TaskDto();
			eoTask.setId(taskOid);
			eoTask.setSyncType("migrate");
			eoTask.setType("initial_sync+cdc");
			DataProcessorContext ctx = (DataProcessorContext) ReflectionTestUtils.getField(hazelcastTargetPdkDataNode, "dataProcessorContext");
			when(ctx.getTaskDto()).thenReturn(eoTask);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).resolveTargetThrottlePhase(any());

			io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry reg =
					io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry.getInstance();
			java.util.EnumMap<com.tapdata.tm.commons.throttle.ThrottlePhase, com.tapdata.tm.commons.throttle.ThrottlePhaseLimit> phases =
					new java.util.EnumMap<>(com.tapdata.tm.commons.throttle.ThrottlePhase.class);
			phases.put(com.tapdata.tm.commons.throttle.ThrottlePhase.CDC,
					com.tapdata.tm.commons.throttle.ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build());
			final io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntime rt = reg.openRuntime(
					new io.tapdata.flow.engine.V2.throttle.TaskRunKey("t1", "migrate", taskOid.toHexString(), 1L),
					com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto.builder()
							.taskId(taskOid.toHexString()).desiredVersion(1L).phases(phases).build(),
					true);
			try {
				TapInsertRecordEvent rec = TapInsertRecordEvent.create().init().table("t1").after(Map.of("id", 1));
				rec.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "CDC");
				List<TapEvent> records = List.of(rec);

				// 1. Commit in progress: activeTargetWriters MUST stay > 0 until transactionCommit returns
				java.util.concurrent.CountDownLatch enteredCommit = new java.util.concurrent.CountDownLatch(1);
				java.util.concurrent.CountDownLatch releaseCommit = new java.util.concurrent.CountDownLatch(1);
				java.util.concurrent.atomic.AtomicBoolean observedActiveDuringProcessEvents = new java.util.concurrent.atomic.AtomicBoolean(false);
				doAnswer(inv -> {
					observedActiveDuringProcessEvents.set(rt.hasActiveTargetWriters());
					return null;
				}).when(hazelcastTargetPdkDataNode).processEvents(anyList(), eq(false));
				doAnswer(inv -> {
					enteredCommit.countDown();
					assertTrue(releaseCommit.await(5, java.util.concurrent.TimeUnit.SECONDS));
					return null;
				}).when(hazelcastTargetPdkDataNode).transactionCommit();

				java.util.concurrent.ExecutorService exec = java.util.concurrent.Executors.newSingleThreadExecutor();
				try {
					java.util.concurrent.Future<?> commitFuture = exec.submit(() -> {
						try (MockedStatic<PDKInvocationMonitor> monitor = mockStatic(PDKInvocationMonitor.class)) {
							monitor.when(() -> PDKInvocationMonitor.invoke(any(), any(), any())).thenAnswer(invocation -> {
								PDKMethodInvoker invoker = invocation.getArgument(2);
								invoker.getRunnable().run();
								return null;
							});
							hazelcastTargetPdkDataNode.processExactlyOnceWriteCache(events, records, true);
						} catch (Throwable t) {
							throw new RuntimeException(t);
						}
					});
					assertTrue(enteredCommit.await(5, java.util.concurrent.TimeUnit.SECONDS));
					assertTrue(observedActiveDuringProcessEvents.get(),
							"Active target writer must already be tracked during processEvents inside exactly-once tx");
					assertTrue(rt.hasActiveTargetWriters(),
							"Active target writer must remain tracked while transactionCommit is in flight");
					assertFalse(rt.awaitActiveWritersSettled(50L),
							"Graceful shutdown MUST NOT report writeSettled=true while exactly-once commit is still running");
					releaseCommit.countDown();
					commitFuture.get(5, java.util.concurrent.TimeUnit.SECONDS);
					assertFalse(rt.hasActiveTargetWriters(), "Active target writer must release after commit finishes");
					assertTrue(rt.awaitActiveWritersSettled(100L));
				} finally {
					exec.shutdownNow();
				}

				// 2. Rollback in progress: activeTargetWriters MUST stay > 0 until transactionRollback finishes
				final io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntime rtRollback = reg.openRuntime(
						new io.tapdata.flow.engine.V2.throttle.TaskRunKey("t1", "migrate", taskOid.toHexString(), 2L),
						com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto.builder()
								.taskId(taskOid.toHexString()).desiredVersion(1L).phases(phases).build(),
						true);
				java.util.concurrent.atomic.AtomicBoolean observedActiveDuringRollback = new java.util.concurrent.atomic.AtomicBoolean(false);
				doThrow(new RuntimeException("tx write failed")).when(hazelcastTargetPdkDataNode).processEvents(anyList(), eq(false));
				doAnswer(inv -> {
					observedActiveDuringRollback.set(rtRollback.hasActiveTargetWriters());
					return null;
				}).when(hazelcastTargetPdkDataNode).transactionRollback();

				try (MockedStatic<PDKInvocationMonitor> monitor = mockStatic(PDKInvocationMonitor.class)) {
					monitor.when(() -> PDKInvocationMonitor.invoke(any(), any(), any())).thenAnswer(invocation -> {
						PDKMethodInvoker invoker = invocation.getArgument(2);
						invoker.getRunnable().run();
						return null;
					});
					assertThrows(TapCodeException.class,
							() -> hazelcastTargetPdkDataNode.processExactlyOnceWriteCache(events, records, true));
				}
				assertTrue(observedActiveDuringRollback.get(),
						"Active target writer must stay tracked while transactionRollback is executing");
				assertFalse(rtRollback.hasActiveTargetWriters(),
						"Active target writer must release after transactionRollback finishes");
			} finally {
				reg.closeRuntime(taskOid.toHexString(), true, "test cleanup");
				reg.drainPendingStopEvidences();
			}
		}

		@Test
		void chunkedWriteRecordRetrySkipsAlreadyCommittedChunksWithoutReplay() throws Throwable {
			ObjectId taskOid = new ObjectId();
			TaskDto taskDto = new TaskDto();
			taskDto.setId(taskOid);
			taskDto.setSyncType("migrate");
			DataProcessorContext ctx = (DataProcessorContext) ReflectionTestUtils.getField(hazelcastTargetPdkDataNode, "dataProcessorContext");
			when(ctx.getTaskDto()).thenReturn(taskDto);
			TapTable table = new TapTable("t1");
			table.setName("t1");
			table.setAncestorsName("t1");
			TapTableMap<String, TapTable> tapTableMap = ctx.getTapTableMap();
			when(tapTableMap.get("t1")).thenReturn(table);
			when(hazelcastTargetPdkDataNode.getTgtTableNameFromTapEvent(any())).thenReturn("t1");
			ConnectorNode activeConnector = hazelcastTargetPdkDataNode.getConnectorNode();
			io.tapdata.pdk.core.tapnode.TapNodeInfo nodeInfo = mock(io.tapdata.pdk.core.tapnode.TapNodeInfo.class);
			io.tapdata.pdk.apis.spec.TapNodeSpecification nodeSpec = new io.tapdata.pdk.apis.spec.TapNodeSpecification();
			nodeSpec.setId("mock-target");
			nodeSpec.setName("mock-target");
			when(nodeInfo.getTapNodeSpecification()).thenReturn(nodeSpec);
			when(activeConnector.getTapNodeInfo()).thenReturn(nodeInfo);
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode, "logger", org.apache.logging.log4j.LogManager.getLogger(HazelcastTargetPdkDataNode.class));
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode, "syncMetricCollector", mock(io.tapdata.metric.collector.ISyncMetricCollector.class));
			io.tapdata.flow.engine.V2.policy.WritePolicyService mockWritePolicy = mock(io.tapdata.flow.engine.V2.policy.WritePolicyService.class);
			doAnswer(inv -> {
				List<TapRecordEvent> recs = inv.getArgument(1);
				@SuppressWarnings("unchecked")
				com.tapdata.tm.commons.function.ThrowableFunction<Void, List<TapRecordEvent>, Throwable> runner = inv.getArgument(2);
				runner.apply(recs);
				return null;
			}).when(mockWritePolicy).writeRecordWithPolicyControl(anyString(), anyList(), any());
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode, "writePolicyService", mockWritePolicy);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).writeRecord(anyList(), anyBoolean());
			doCallRealMethod().when(hazelcastTargetPdkDataNode).resolveTargetThrottlePhase(any());
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeDataFuncAspect(eq(WriteRecordFuncAspect.class), any(), any());

			List<Integer> writtenIds = new ArrayList<>();
			java.util.concurrent.atomic.AtomicBoolean failedChunk2Once = new java.util.concurrent.atomic.AtomicBoolean(false);
			doAnswer(inv -> {
				List<TapRecordEvent> chunk = inv.getArgument(1);
				int firstId = ((Number) ((TapInsertRecordEvent) chunk.get(0)).getAfter().get("id")).intValue();
				if (firstId == 3 && failedChunk2Once.compareAndSet(false, true)) {
					throw new RuntimeException("transient target timeout on chunk 2");
				}
				for (TapRecordEvent rec : chunk) {
					writtenIds.add(((Number) ((TapInsertRecordEvent) rec).getAfter().get("id")).intValue());
				}
				return null;
			}).when(writeCache).writeRecord(any(), anyList(), any(), any());

			io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry reg =
					io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry.getInstance();
			reg.setAgentId("agent-chunk-retry");
			java.util.EnumMap<com.tapdata.tm.commons.throttle.ThrottlePhase, com.tapdata.tm.commons.throttle.ThrottlePhaseLimit> phases =
					new java.util.EnumMap<>(com.tapdata.tm.commons.throttle.ThrottlePhase.class);
			// 2 events/s burst -> 6 records split into 3 chunks of 2 records each
			phases.put(com.tapdata.tm.commons.throttle.ThrottlePhase.FULL,
					com.tapdata.tm.commons.throttle.ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(2L).build());
			reg.openRuntime(
					new io.tapdata.flow.engine.V2.throttle.TaskRunKey("t1", "migrate", taskOid.toHexString(), 1L),
					com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto.builder()
							.taskId(taskOid.toHexString()).desiredVersion(1L).phases(phases).build(),
					true);
			try {
				List<TapEvent> sixRecords = new ArrayList<>();
				for (int i = 1; i <= 6; i++) {
					TapInsertRecordEvent rec = TapInsertRecordEvent.create().init().table("t1").after(Map.of("id", i));
					rec.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "INITIAL_SYNC");
					sixRecords.add(rec);
				}
				try (MockedStatic<CpuMemoryCollector> cm = mockStatic(CpuMemoryCollector.class);
					 MockedStatic<PDKInvocationMonitor> monitor = mockStatic(PDKInvocationMonitor.class)) {
					monitor.when(() -> PDKInvocationMonitor.invoke(any(), any(), any())).thenAnswer(invocation -> {
						PDKMethodInvoker invoker = invocation.getArgument(2);
						try {
							invoker.getRunnable().run();
						} catch (Throwable retryable) {
							// Simulate PDKMethodInvoker retrying the runnable after chunk 2 transient error
							invoker.getRunnable().run();
						}
						return null;
					});
					hazelcastTargetPdkDataNode.writeRecord(sixRecords, true);
				}
				assertTrue(failedChunk2Once.get(), "Test must actually exercise retry on chunk 2");
				assertEquals(List.of(1, 2, 3, 4, 5, 6), writtenIds,
						"Committed chunk 1 (ids 1,2) must NEVER be replayed when PDK retries after chunk 2 failure");
			} finally {
				reg.closeRuntime(taskOid.toHexString(), true, "test cleanup");
				reg.drainPendingStopEvidences();
			}
		}

		private void writeBatch() {
			try (MockedStatic<PDKInvocationMonitor> monitor = mockStatic(PDKInvocationMonitor.class)) {
				monitor.when(() -> PDKInvocationMonitor.invoke(any(), any(), any())).thenAnswer(invocation -> {
					PDKMethodInvoker invoker = invocation.getArgument(2);
					invoker.getRunnable().run();
					return null;
				});
				hazelcastTargetPdkDataNode.processExactlyOnceWriteCache(events, records, true);
			}
		}
	}

	@Nested
	@DisplayName("ProcessEvents Method Test")
	class processEventsTest {
		@BeforeEach
		void beforeEach() {
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode, "obsLogger", mockObsLogger);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).processEvents(anyList());
			doCallRealMethod().when(hazelcastTargetPdkDataNode).processEvents(anyList(), nullable(Boolean.class));
            doReturn(true).when(hazelcastTargetPdkDataNode).isWriteGroupByTableEnable();
		}

		@Test
		@SneakyThrows
		@DisplayName("Main process test, all dml event")
		void mainProcessTest() {
			try (MockedStatic<CpuMemoryCollector> cm = mockStatic(CpuMemoryCollector.class)) {
				cm.when(() -> CpuMemoryCollector.listening(any(), any())).thenAnswer(invocation -> {
					return null;
				});
			int tableCount = 10;
			int rows = 3000;
			List<TapEvent> tapEvents = mockTapEvents(tableCount, rows);
			doAnswer(invocationOnMock -> {
				Object argument = invocationOnMock.getArgument(0);
				assertNotNull(argument);
				assertInstanceOf(List.class, argument);
				List list = (List) argument;
				assertEquals(rows / tableCount, list.size());
				return null;
			}).when(hazelcastTargetPdkDataNode).writeRecord(anyList(),anyBoolean());
				Node node = mock(TableNode.class);
				when(node.getId()).thenReturn(new ObjectId().toHexString());
				when(hazelcastTargetPdkDataNode.getNode()).thenReturn(node);
			hazelcastTargetPdkDataNode.processEvents(tapEvents);
			verify(hazelcastTargetPdkDataNode, times(tableCount)).writeRecord(anyList(),anyBoolean());
		}}
		@DisplayName("test write record without tableName")
		@Test
		void test1(){
			try (MockedStatic<CpuMemoryCollector> cm = mockStatic(CpuMemoryCollector.class)) {
				cm.when(() -> CpuMemoryCollector.listening(any(), any())).thenAnswer(invocation -> {
					return null;
				});
			List<TapEvent> tapEvents=new ArrayList<>();
			TapUpdateRecordEvent tapEvent=TapUpdateRecordEvent.create();
			tapEvents.add(tapEvent);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).writeRecord(tapEvents,true);
			Node node = mock(TableNode.class);
			when(node.getId()).thenReturn(new ObjectId().toHexString());
			when(hazelcastTargetPdkDataNode.getNode()).thenReturn(node);
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> {
				hazelcastTargetPdkDataNode.writeRecord(tapEvents,true);
			});
			assertEquals(TaskTargetProcessorExCode_15.WRITE_RECORD_GET_TARGET_TABLE_NAME_FAILED,tapCodeException.getCode());

		}}
		@Nested
		class testExecuteTruncateFunction{
			ConnectorNode connectorNode;

			@BeforeEach
			void init() {
				connectorNode = mock(ConnectorNode.class);
				when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);
				ConnectorFunctions connectorFunctions = new ConnectorFunctions();
				ClearTableFunction clearTableFunction = new ClearTableFunction() {
					@Override
					public void clearTable(TapConnectorContext connectorContext, TapClearTableEvent clearTableEvent) throws Throwable {

					}
				};
				connectorFunctions.supportClearTable(clearTableFunction);
				when(connectorNode.getConnectorFunctions()).thenReturn(connectorFunctions);
			}
			@DisplayName("test TruncateFunction failed")
			@Test
			void test1() {
				TapClearTableEvent tapClearTableEvent = TapSimplify.clearTableEvent("test1");
				when(hazelcastTargetPdkDataNode.executeDataFuncAspect(any(), any(), any())).thenThrow(new TapCodeException(TaskTargetProcessorExCode_15.CLEAR_TABLE_FAILED));
				when(hazelcastTargetPdkDataNode.executeTruncateFunction(tapClearTableEvent)).thenCallRealMethod();
				doCallRealMethod().when(hazelcastTargetPdkDataNode).throwTapCodeException(any(), any());
				TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> {
					hazelcastTargetPdkDataNode.executeTruncateFunction(tapClearTableEvent);
				});
				assertEquals(TaskTargetProcessorExCode_15.CLEAR_TABLE_FAILED,tapCodeException.getCode());
			}
			@DisplayName("test TruncateFunction success")
			@Test
			void test2(){
				TapClearTableEvent tapClearTableEvent = TapSimplify.clearTableEvent("test1");
				when(hazelcastTargetPdkDataNode.executeTruncateFunction(tapClearTableEvent)).thenCallRealMethod();
				doAnswer(invocationOnMock -> {
					Callable argument = invocationOnMock.getArgument(1);
					argument.call();
					CommonUtils.AnyErrorConsumer argument1 = invocationOnMock.getArgument(2);
					argument1.accept(new TruncateTableFuncAspect());
					return null;
				}).when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(),any(),any());
				boolean result = hazelcastTargetPdkDataNode.executeTruncateFunction(tapClearTableEvent);
				verify(hazelcastTargetPdkDataNode,times(1)).executeTruncateFunction(tapClearTableEvent);
				assertEquals(true,result);
			}
		}

		@Nested
		class testProcessExactlyOnceWriteCache{
			@BeforeEach
			void init(){
				when(hazelcastTargetPdkDataNode.isRunning()).thenReturn(true);
				DataProcessorContext context = mock(DataProcessorContext.class);
				when(context.getTapTableMap()).thenReturn(mock(TapTableMap.class));
				ReflectionTestUtils.setField(hazelcastTargetPdkDataNode, "dataProcessorContext", context);
			}
			@Test
			void test1(){
				List<TapdataEvent> tapdataEvents=new ArrayList<>();
				TapdataEvent tapdataEvent=new TapdataEvent();
				TapInsertRecordEvent tapInsertRecordEvent=TapInsertRecordEvent.create();
				Map<String,Object> after=new HashMap<>();
				after.put("exactlyId","scn");
				after.put("timestamp",System.currentTimeMillis());
				tapInsertRecordEvent.setAfter(after);
				tapdataEvent.setExactlyOnceWriteCache(tapInsertRecordEvent);
				tapdataEvents.add(tapdataEvent);
				List<TapEvent> tapEvents=new ArrayList<>();
				ConnectorNode connectorNode = mock(ConnectorNode.class);
				when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);
				Node node = mock(Node.class);
				when(node.getId()).thenReturn("nodeId");
				when(hazelcastTargetPdkDataNode.getNode()).thenReturn((Node) node);
				ConnectorFunctions connectorFunctions = mock(ConnectorFunctions.class);
				when(connectorNode.getConnectorFunctions()).thenReturn(connectorFunctions);
				mockWriteFunction writer = spy(new mockWriteFunction());
				when(connectorFunctions.getWriteRecordFunction()).thenReturn(writer);
				PDKMethodInvoker pdkMethodInvoker = mock(PDKMethodInvoker.class);
				when(hazelcastTargetPdkDataNode.createPdkMethodInvoker()).thenReturn(pdkMethodInvoker);
				doCallRealMethod().when(pdkMethodInvoker).runnable(any());
				doCallRealMethod().when(pdkMethodInvoker).getRunnable();
				doCallRealMethod().when(hazelcastTargetPdkDataNode).processExactlyOnceWriteCache(tapdataEvents, tapEvents, true);
				doCallRealMethod().when(hazelcastTargetPdkDataNode).throwTapCodeException(any(),any());
				doNothing().when(hazelcastTargetPdkDataNode).transactionBegin();
				doNothing().when(hazelcastTargetPdkDataNode).processEvents(any());
				doNothing().when(hazelcastTargetPdkDataNode).transactionRollback();
				try(MockedStatic<PDKInvocationMonitor> pdkInvocationMonitorMockedStatic = mockStatic(PDKInvocationMonitor.class);){
					pdkInvocationMonitorMockedStatic.when(()->{PDKInvocationMonitor.invoke(any(),any(),any());}).thenAnswer((invocationOnMock -> {
						PDKMethodInvoker argument = (PDKMethodInvoker) invocationOnMock.getArgument(2);
						CommonUtils.AnyError runnable = argument.getRunnable();
						TapCodeException tapCodeException = assertThrows(TapCodeException.class, runnable::run);
						assertEquals(TapExactlyOnceWriteExCode_22.WRITE_CACHE_FAILED,tapCodeException.getCode());
						return null;
					}));
					hazelcastTargetPdkDataNode.processExactlyOnceWriteCache(tapdataEvents, tapEvents, true);
				}
				try { verify(writer).writeRecord(any(), anyList(), any(), any()); }
				catch (Throwable error) { throw new AssertionError(error); }
			}
			class mockWriteFunction implements WriteRecordFunction{

				@Override
				public void writeRecord(TapConnectorContext connectorContext, List<TapRecordEvent> recordEvents, TapTable table, Consumer<WriteListResult<TapRecordEvent>> consumer) throws Throwable {
					throw new RuntimeException("write failed");
				}
			}
		}
		@Nested
		class TestWriteRecord{
			DataProcessorContext dataProcessorContext;
			WritePolicyService writePolicyService;
			Logger logger;
			ISyncMetricCollector iSyncMetricCollector;
			@BeforeEach
			void BeforeEach(){
				logger = mock(Logger.class);
				dataProcessorContext = mock(DataProcessorContext.class);
				writePolicyService = mock(WritePolicyService.class);
				iSyncMetricCollector = mock(ISyncMetricCollector.class);
				ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"syncMetricCollector",iSyncMetricCollector);
				ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"dataProcessorContext",dataProcessorContext);
				ReflectionTestUtils.setField(hazelcastTargetPdkDataNode, "logger", logger);
				ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"writePolicyService",writePolicyService);
				doCallRealMethod().when(hazelcastTargetPdkDataNode).writeRecord(anyList(),anyBoolean());
			}
			@DisplayName("test throw tapBaseException with tableName")
			@Test
			void test1() throws Throwable {
				try (MockedStatic<CpuMemoryCollector> cm = mockStatic(CpuMemoryCollector.class)) {
					cm.when(() -> CpuMemoryCollector.listening(any(), any())).thenAnswer(invocation -> {
						return null;
					});
				TapPdkRetryableEx retryWrite = new TapPdkRetryableEx("Mysql", new RuntimeException("Can not find id"));
				retryWrite.setTableName("testId");
				doThrow(retryWrite).when(writePolicyService).writeRecordWithPolicyControl(any(),any(),any());
				Map<String, Object> after = new HashMap<>();
				TapInsertRecordEvent tapInsertRecordEvent = new TapInsertRecordEvent();
				tapInsertRecordEvent.setTableId("testId");
				after.put("id", 12);
				after.put("name", "testName");
				List<TapEvent> events = new ArrayList<>();
				events.add(tapInsertRecordEvent);
				Node node = mock(TableNode.class);
				when(node.getId()).thenReturn(new ObjectId().toHexString());
				when(hazelcastTargetPdkDataNode.getNode()).thenReturn(node);
				when(hazelcastTargetPdkDataNode.getTgtTableNameFromTapEvent(any())).thenReturn("testId");
				TapTableMap tapTableMap = mock(TapTableMap.class);
				TapTable tapTable = mock(TapTable.class);
				when(tapTable.getId()).thenReturn("testId");
				when(tapTableMap.get(anyString())).thenReturn(tapTable);
				when(dataProcessorContext.getTapTableMap()).thenReturn(tapTableMap);
				doNothing().when(hazelcastTargetPdkDataNode).handleTapTablePrimaryKeys(any());
				doNothing().when(hazelcastTargetPdkDataNode).removeNotSupportFields(any(TapEvent.class),anyString());
				ConnectorNode connectorNode = mock(ConnectorNode.class);
				ConnectorFunctions connectorFunctions = mock(ConnectorFunctions.class);
				WriteRecordFunction writeRecordFunction = new WriteRecordFunction() {
					@Override
					public void writeRecord(TapConnectorContext connectorContext, List<TapRecordEvent> recordEvents, TapTable table, Consumer<WriteListResult<TapRecordEvent>> consumer) throws Throwable {

					}
				};
				PDKMethodInvoker pdkMethodInvoker = mock(PDKMethodInvoker.class);
				when(hazelcastTargetPdkDataNode.createPdkMethodInvoker()).thenReturn(pdkMethodInvoker);
				when(connectorFunctions.getWriteRecordFunction()).thenReturn(writeRecordFunction);
				when(connectorNode.getConnectorFunctions()).thenReturn(connectorFunctions);
				when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);

				doCallRealMethod().when(pdkMethodInvoker).runnable(any());
				doCallRealMethod().when(pdkMethodInvoker).getRunnable();
				try(MockedStatic<LoggerUtils> loggerUtilsMockedStatic = mockStatic(LoggerUtils.class);
					MockedStatic<PDKInvocationMonitor> pdkInvocationMonitorMockedStatic = mockStatic(PDKInvocationMonitor.class)) {
					loggerUtilsMockedStatic.when(() -> {
						LoggerUtils.targetNodeMessage(any());
					}).thenReturn("132");
					pdkInvocationMonitorMockedStatic.when(()->{PDKInvocationMonitor.invoke(any(),any(),any());}).thenAnswer((invocationOnMock -> {
						PDKMethodInvoker argument = (PDKMethodInvoker) invocationOnMock.getArgument(2);
						CommonUtils.AnyError runnable = argument.getRunnable();
						runnable.run();
						return null;
					}));
					doAnswer(invocationOnMock -> {
						CommonUtils.AnyErrorConsumer argument = (CommonUtils.AnyErrorConsumer) invocationOnMock.getArgument(2);
						WriteRecordFuncAspect writeRecordFuncAspect = mock(WriteRecordFuncAspect.class);
						TapPdkRetryableEx tapPdkRetryableEx = assertThrows(TapPdkRetryableEx.class, () -> {
							argument.accept(writeRecordFuncAspect);
						});
						assertEquals("testId",tapPdkRetryableEx.getTableName());
						return null;
					}).when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(),any(),any());

					hazelcastTargetPdkDataNode.writeRecord(events,true);
				}
			}}
			@Test
			void test2() throws Throwable {
				try (MockedStatic<CpuMemoryCollector> cm = mockStatic(CpuMemoryCollector.class)) {
					cm.when(() -> CpuMemoryCollector.listening(any(), any())).thenAnswer(invocation -> {
						return null;
					});
				TapPdkRunnerUnknownException retryWrite = new TapPdkRunnerUnknownException( new RuntimeException("Can not find id"));
				retryWrite.setTableName("testId");
				doThrow(retryWrite).when(writePolicyService).writeRecordWithPolicyControl(any(),any(),any());
				Map<String, Object> after = new HashMap<>();
				TapInsertRecordEvent tapInsertRecordEvent = new TapInsertRecordEvent();
				tapInsertRecordEvent.setTableId("testId");
				after.put("id", 12);
				after.put("name", "testName");
				List<TapEvent> events = new ArrayList<>();
				events.add(tapInsertRecordEvent);
				Node node = mock(TableNode.class);
				when(node.getId()).thenReturn(new ObjectId().toHexString());
				when(hazelcastTargetPdkDataNode.getNode()).thenReturn(node);
				when(hazelcastTargetPdkDataNode.getTgtTableNameFromTapEvent(any())).thenReturn("testId");
				TapTableMap tapTableMap = mock(TapTableMap.class);
				TapTable tapTable = mock(TapTable.class);
				when(tapTable.getId()).thenReturn("testId");
				when(tapTableMap.get(anyString())).thenReturn(tapTable);
				when(dataProcessorContext.getTapTableMap()).thenReturn(tapTableMap);
				doNothing().when(hazelcastTargetPdkDataNode).handleTapTablePrimaryKeys(any());
				doNothing().when(hazelcastTargetPdkDataNode).removeNotSupportFields(any(TapEvent.class),anyString());
				ConnectorNode connectorNode = mock(ConnectorNode.class);
				ConnectorFunctions connectorFunctions = mock(ConnectorFunctions.class);
				WriteRecordFunction writeRecordFunction = new WriteRecordFunction() {
					@Override
					public void writeRecord(TapConnectorContext connectorContext, List<TapRecordEvent> recordEvents, TapTable table, Consumer<WriteListResult<TapRecordEvent>> consumer) throws Throwable {

					}
				};
				PDKMethodInvoker pdkMethodInvoker = mock(PDKMethodInvoker.class);
				when(hazelcastTargetPdkDataNode.createPdkMethodInvoker()).thenReturn(pdkMethodInvoker);
				when(connectorFunctions.getWriteRecordFunction()).thenReturn(writeRecordFunction);
				when(connectorNode.getConnectorFunctions()).thenReturn(connectorFunctions);
				when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);

				doCallRealMethod().when(pdkMethodInvoker).runnable(any());
				doCallRealMethod().when(pdkMethodInvoker).getRunnable();
				try(MockedStatic<LoggerUtils> loggerUtilsMockedStatic = mockStatic(LoggerUtils.class);
					MockedStatic<PDKInvocationMonitor> pdkInvocationMonitorMockedStatic = mockStatic(PDKInvocationMonitor.class)) {
					loggerUtilsMockedStatic.when(() -> {
						LoggerUtils.targetNodeMessage(any());
					}).thenReturn("132");
					pdkInvocationMonitorMockedStatic.when(()->{PDKInvocationMonitor.invoke(any(),any(),any());}).thenAnswer((invocationOnMock -> {
						PDKMethodInvoker argument = (PDKMethodInvoker) invocationOnMock.getArgument(2);
						CommonUtils.AnyError runnable = argument.getRunnable();
						runnable.run();
						return null;
					}));
					doAnswer(invocationOnMock -> {
						CommonUtils.AnyErrorConsumer argument = (CommonUtils.AnyErrorConsumer) invocationOnMock.getArgument(2);
						WriteRecordFuncAspect writeRecordFuncAspect = mock(WriteRecordFuncAspect.class);
						TapPdkRunnerUnknownException tapPdkRunnerUnknownException = assertThrows(TapPdkRunnerUnknownException.class, () -> {
							argument.accept(writeRecordFuncAspect);
						});
						assertEquals("testId",tapPdkRunnerUnknownException.getTableName());
						return null;
					}).when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(),any(),any());

					hazelcastTargetPdkDataNode.writeRecord(events,true);
				}
			}
		}}
		@Nested
		class testeventExactlyOnceWriteCheckExists{
			@Test
			void test2(){
				TapdataEvent tapdataEvent=new TapdataEvent();
				TapInsertRecordEvent tapInsertRecordEvent=TapInsertRecordEvent.create();
				Map<String,Object> after=new HashMap<>();
				after.put(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME,"scn");
				after.put("timestamp",System.currentTimeMillis());
				tapInsertRecordEvent.setAfter(after);
				tapdataEvent.setExactlyOnceWriteCache(tapInsertRecordEvent);
				OverflowToRocksDBSet exactlyOnceCache = new OverflowToRocksDBSet();
				exactlyOnceCache.add("scn");
				ReflectionTestUtils.setField(hazelcastTargetPdkDataNode, "exactlyOnceCache", exactlyOnceCache);
				doCallRealMethod().when(hazelcastTargetPdkDataNode).eventExactlyOnceWriteCheckExists(any());
				try {
					assertTrue(hazelcastTargetPdkDataNode.eventExactlyOnceWriteCheckExists(tapdataEvent));
					TapdataEvent missEvent = new TapdataEvent();
					TapInsertRecordEvent missInsert = TapInsertRecordEvent.create();
					Map<String,Object> missAfter = new HashMap<>();
					missAfter.put(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME, "other");
					missInsert.setAfter(missAfter);
					missEvent.setExactlyOnceWriteCache(missInsert);
					assertFalse(hazelcastTargetPdkDataNode.eventExactlyOnceWriteCheckExists(missEvent));
					assertFalse(hazelcastTargetPdkDataNode.eventExactlyOnceWriteCheckExists(null));
					assertFalse(hazelcastTargetPdkDataNode.eventExactlyOnceWriteCheckExists(new TapdataEvent()));
				} finally {
					exactlyOnceCache.close();
				}
			}
		}

		@NotNull
		private List<TapEvent> mockTapEvents(int tableCount, int rows) {
			LinkedBlockingQueue<String> tableNames = new LinkedBlockingQueue<>();
			IntStream.range(0, tableCount).forEach(i -> tableNames.offer("table_" + (i + 1)));
			List<TapEvent> tapEvents = new ArrayList<>();
			IntStream.range(0, rows).forEach(i -> {
				TapInsertRecordEvent tapInsertRecordEvent = new TapInsertRecordEvent();
				String tableName;
				try {
					tableName = tableNames.take();
				} catch (InterruptedException e) {
					throw new RuntimeException(e);
				}
				tapInsertRecordEvent.table(tableName);
				when(hazelcastTargetPdkDataNode.getTgtTableNameFromTapEvent(tapInsertRecordEvent)).thenReturn(tableName);
				tableNames.offer(tableName);
				tapInsertRecordEvent.after(new HashMap<>());
				tapInsertRecordEvent.setReferenceTime(System.currentTimeMillis());
				tapEvents.add(tapInsertRecordEvent);
			});
			return tapEvents;
		}
	}

	@Nested
	class CreateTableTest{
		private TapTableMap tapTableMap;
		private TableInitFuncAspect funcAspect;
		private Node<?> node;
		private ExistsDataProcessEnum existsDataProcessEnum;
		private String tableId;
		@BeforeEach
		void beforeEach(){
			tapTableMap = mock(TapTableMap.class);
			funcAspect = mock(TableInitFuncAspect.class);
			node = mock(TableNode.class);
			existsDataProcessEnum = mock(ExistsDataProcessEnum.class);
			tableId = "test";
			doCallRealMethod().when(hazelcastTargetPdkDataNode).createTable(tapTableMap,funcAspect,node,existsDataProcessEnum,tableId,true);
		}
		@Test
		@DisplayName("test createTable method when tapTable is null")
		void testCreateTable1(){
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> hazelcastTargetPdkDataNode.createTable(tapTableMap, funcAspect, node, existsDataProcessEnum, tableId, true));
			assertEquals(tapCodeException.getCode(),TaskTargetProcessorExCode_15.INIT_TARGET_TABLE_TAP_TABLE_NULL);
		}
		@Test
		@DisplayName("test createTable method when tableId equals TAP_EXACTLY_ONCE_CACHE")
		void testCreateTable2(){
			tableId = "_TAP_EXACTLY_ONCE_CACHE";
			when(tapTableMap.get(tableId)).thenReturn(mock(TapTable.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).createTable(tapTableMap,funcAspect,node,existsDataProcessEnum,tableId,true);
			hazelcastTargetPdkDataNode.createTable(tapTableMap,funcAspect,node,existsDataProcessEnum,tableId,true);
			verify(hazelcastTargetPdkDataNode, new Times(0)).syncIndex(anyString(), any(TapTable.class), anyList(), anyBoolean());
		}
		@Test
		@DisplayName("test createTable method normal")
		void testCreateTable3(){
			when(tapTableMap.get(tableId)).thenReturn(mock(TapTable.class));
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"writeStrategy","appendWrite");
			when(funcAspect.state(TableInitFuncAspect.STATE_PROCESS)).thenReturn(mock(TableInitFuncAspect.class));
			hazelcastTargetPdkDataNode.createTable(tapTableMap,funcAspect,node,existsDataProcessEnum,tableId,true);
			verify(hazelcastTargetPdkDataNode,new Times(1)).syncIndex(anyString(),any(TapTable.class),anyList(),anyBoolean());
		}
	}
	@Nested
	class SyncIndexTest{
		private String tableId;
		private TapTable tapTable;
		private boolean autoCreateTable;
		private ObsLogger obsLogger;
		private ConnectorFunctions connectorFunctions;
		private CreateIndexFunction createIndexFunction;
		private GetTableInfoFunction getTableInfoFunction;
		private QueryIndexesFunction queryIndexesFunction;
		@BeforeEach
		@SneakyThrows
		void beforeEach(){
			tableId = "test";
			tapTable = mock(TapTable.class);
			obsLogger = mock(ObsLogger.class);
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"obsLogger",obsLogger);
			ConnectorNode connectorNode = mock(ConnectorNode.class);
			when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);
			connectorFunctions = mock(ConnectorFunctions.class);
			when(connectorNode.getConnectorFunctions()).thenReturn(connectorFunctions);
			when(connectorNode.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));
			createIndexFunction = mock(CreateIndexFunction.class);
			getTableInfoFunction = mock(GetTableInfoFunction.class);
			queryIndexesFunction = mock(QueryIndexesFunction.class);

		}
		@Test
		@DisplayName("test sync method when sync index switch is off")
		void testSyncIndex1(){
			when(hazelcastTargetPdkDataNode.checkSyncIndexOpen()).thenReturn(false);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).syncIndex(tableId, tapTable, null, autoCreateTable);
			hazelcastTargetPdkDataNode.syncIndex(tableId, tapTable, null,autoCreateTable);
			verify(hazelcastTargetPdkDataNode, new Times(0)).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
		}
		@Test
		@DisplayName("test sync method when autoCreateTable is false")
		void testSyncIndex2(){
			when(hazelcastTargetPdkDataNode.checkSyncIndexOpen()).thenReturn(true);
			autoCreateTable = false;
			doCallRealMethod().when(hazelcastTargetPdkDataNode).syncIndex(tableId, tapTable,null, autoCreateTable);
			hazelcastTargetPdkDataNode.syncIndex(tableId, tapTable, null, autoCreateTable);
			verify(obsLogger, new Times(1)).warn(anyString(),anyString());
		}
		@Test
		@DisplayName("test sync method when create index function is null")
		void testSyncIndex3(){
			autoCreateTable = true;
			when(hazelcastTargetPdkDataNode.checkSyncIndexOpen()).thenReturn(true);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(null);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).syncIndex(tableId, tapTable, null, autoCreateTable);
			hazelcastTargetPdkDataNode.syncIndex(tableId, tapTable,null, autoCreateTable);
			verify(hazelcastTargetPdkDataNode, new Times(0)).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
		}
		@Test
		@DisplayName("test sync method when get table info function is null")
		void testSyncIndex4(){
			autoCreateTable = true;
			when(hazelcastTargetPdkDataNode.checkSyncIndexOpen()).thenReturn(true);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(createIndexFunction);
			when(connectorFunctions.getGetTableInfoFunction()).thenReturn(null);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).syncIndex(tableId, tapTable, null,autoCreateTable);
			hazelcastTargetPdkDataNode.syncIndex(tableId, tapTable, null,autoCreateTable);
			verify(hazelcastTargetPdkDataNode, new Times(0)).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
		}
		@Test
		@DisplayName("test sync method when query index function is null")
		void testSyncIndex5(){
			autoCreateTable = true;
			when(hazelcastTargetPdkDataNode.checkSyncIndexOpen()).thenReturn(true);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(createIndexFunction);
			when(connectorFunctions.getGetTableInfoFunction()).thenReturn(getTableInfoFunction);
			when(connectorFunctions.getQueryIndexesFunction()).thenReturn(null);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).syncIndex(tableId, tapTable,null, autoCreateTable);
			hazelcastTargetPdkDataNode.syncIndex(tableId, tapTable, null, autoCreateTable);
			verify(hazelcastTargetPdkDataNode, new Times(0)).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
		}
		@Test
		@DisplayName("test sync method when table count more than threshold")
		@SneakyThrows
		void testSyncIndex6(){
			autoCreateTable = true;
			when(hazelcastTargetPdkDataNode.checkSyncIndexOpen()).thenReturn(true);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(createIndexFunction);
			when(connectorFunctions.getGetTableInfoFunction()).thenReturn(getTableInfoFunction);
			when(connectorFunctions.getQueryIndexesFunction()).thenReturn(queryIndexesFunction);
			TableInfo tableInfo = mock(TableInfo.class);
			when(tableInfo.getNumOfRows()).thenReturn(5000001L);
			when(getTableInfoFunction.getTableInfo(any(TapConnectorContext.class),anyString())).thenReturn(tableInfo);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).syncIndex(tableId, tapTable, null,autoCreateTable);
			hazelcastTargetPdkDataNode.syncIndex(tableId, tapTable, null,autoCreateTable);
			verify(hazelcastTargetPdkDataNode, new Times(0)).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
		}
		@Test
		@DisplayName("test sync method when table count is unknown")
		@SneakyThrows
		void testSyncIndex11(){
			autoCreateTable = true;
			when(hazelcastTargetPdkDataNode.checkSyncIndexOpen()).thenReturn(true);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(createIndexFunction);
			when(connectorFunctions.getGetTableInfoFunction()).thenReturn(getTableInfoFunction);
			when(connectorFunctions.getQueryIndexesFunction()).thenReturn(queryIndexesFunction);
			TableInfo tableInfo = mock(TableInfo.class);
			when(tableInfo.getNumOfRows()).thenReturn(null);
			when(getTableInfoFunction.getTableInfo(any(TapConnectorContext.class),anyString())).thenReturn(tableInfo);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).syncIndex(tableId, tapTable, null,autoCreateTable);
			hazelcastTargetPdkDataNode.syncIndex(tableId, tapTable, null,autoCreateTable);
			verify(obsLogger, new Times(1)).warn(anyString(),anyString());
		}
		@Test
		@DisplayName("test sync method when table info is null")
		@SneakyThrows
		void testSyncIndex12(){
			autoCreateTable = true;
			when(hazelcastTargetPdkDataNode.checkSyncIndexOpen()).thenReturn(true);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(createIndexFunction);
			when(connectorFunctions.getGetTableInfoFunction()).thenReturn(getTableInfoFunction);
			when(connectorFunctions.getQueryIndexesFunction()).thenReturn(queryIndexesFunction);
			when(getTableInfoFunction.getTableInfo(any(TapConnectorContext.class),anyString())).thenReturn(null);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).syncIndex(tableId, tapTable, null,autoCreateTable);
			hazelcastTargetPdkDataNode.syncIndex(tableId, tapTable, null, autoCreateTable);
			verify(obsLogger, new Times(1)).warn(anyString(),anyString());
		}
		@Test
		@DisplayName("test sync method when indices is null")
		@SneakyThrows
		void testSyncIndex13(){
			autoCreateTable = true;
			when(hazelcastTargetPdkDataNode.checkSyncIndexOpen()).thenReturn(true);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(createIndexFunction);
			when(connectorFunctions.getGetTableInfoFunction()).thenReturn(getTableInfoFunction);
			when(connectorFunctions.getQueryIndexesFunction()).thenReturn(queryIndexesFunction);
			TableInfo tableInfo = mock(TableInfo.class);
			when(tableInfo.getNumOfRows()).thenReturn(1L);
			when(getTableInfoFunction.getTableInfo(any(TapConnectorContext.class),anyString())).thenReturn(tableInfo);
			when(tapTable.getIndexList()).thenReturn(null);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).syncIndex(tableId, tapTable, null,autoCreateTable);
			hazelcastTargetPdkDataNode.syncIndex(tableId, tapTable, null,autoCreateTable);
			verify(hazelcastTargetPdkDataNode, new Times(0)).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
		}
		@Test
		@DisplayName("test sync method when exists index with same name")
		@SneakyThrows
		void testSyncIndex7(){
			doCallRealMethod().when(hazelcastTargetPdkDataNode).queryExistsIndexes(any(), any());
			autoCreateTable = true;
			when(hazelcastTargetPdkDataNode.checkSyncIndexOpen()).thenReturn(true);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(createIndexFunction);
			when(connectorFunctions.getGetTableInfoFunction()).thenReturn(getTableInfoFunction);
			when(connectorFunctions.getQueryIndexesFunction()).thenReturn(queryIndexesFunction);
			TableInfo tableInfo = mock(TableInfo.class);
			when(tableInfo.getNumOfRows()).thenReturn(1L);
			when(getTableInfoFunction.getTableInfo(any(TapConnectorContext.class),anyString())).thenReturn(tableInfo);
			List<TapIndex> indices = new ArrayList<>();
			TapIndex tapIndex = mock(TapIndex.class);
			when(tapIndex.getUnique()).thenReturn(false);
			when(tapIndex.getPrimary()).thenReturn(false);
			when(tapIndex.getName()).thenReturn("index");
			indices.add(tapIndex);
			when(tapTable.getIndexList()).thenReturn(indices);
			doAnswer(invocationOnMock -> {
				Consumer consumer = invocationOnMock.getArgument(2);
				List<TapIndex> tapIndexList = new ArrayList<>();
				tapIndexList.add(tapIndex);
				consumer.accept(tapIndexList);
				return null;
			}).when(queryIndexesFunction).query(any(),any(),any());
			doCallRealMethod().when(hazelcastTargetPdkDataNode).tapIndexEquals(any(TapIndex.class), any(TapIndex.class), eq(true));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).syncIndex(tableId, tapTable, indices,autoCreateTable);
			hazelcastTargetPdkDataNode.syncIndex(tableId, tapTable, indices,autoCreateTable);
			verify(hazelcastTargetPdkDataNode, new Times(0)).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
		}
		@Test
		@DisplayName("test sync method when exists index with same field")
		@SneakyThrows
		void testSyncIndex8(){
			doCallRealMethod().when(hazelcastTargetPdkDataNode).queryExistsIndexes(any(), any());
			autoCreateTable = true;
			when(hazelcastTargetPdkDataNode.checkSyncIndexOpen()).thenReturn(true);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(createIndexFunction);
			when(connectorFunctions.getGetTableInfoFunction()).thenReturn(getTableInfoFunction);
			when(connectorFunctions.getQueryIndexesFunction()).thenReturn(queryIndexesFunction);
			TableInfo tableInfo = mock(TableInfo.class);
			when(tableInfo.getNumOfRows()).thenReturn(1L);
			when(getTableInfoFunction.getTableInfo(any(TapConnectorContext.class),anyString())).thenReturn(tableInfo);
			List<TapIndex> indices = new ArrayList<>();
			TapIndex tapIndex = mock(TapIndex.class);
			when(tapIndex.getUnique()).thenReturn(false);
			when(tapIndex.getPrimary()).thenReturn(false);
			when(tapIndex.getName()).thenReturn("index");
			List<TapIndexField> indexFields = new ArrayList<>();
			TapIndexField indexField = mock(TapIndexField.class);
			when(indexField.getName()).thenReturn("indexField");
			indexFields.add(indexField);
			when(tapIndex.getIndexFields()).thenReturn(indexFields);
			indices.add(tapIndex);
			when(tapTable.getIndexList()).thenReturn(indices);
			doAnswer(invocationOnMock -> {
				Consumer consumer = invocationOnMock.getArgument(2);
				List<TapIndex> tapIndexList = new ArrayList<>();
				TapIndex index = mock(TapIndex.class);
				when(index.getName()).thenReturn("index1");
				when(index.getIndexFields()).thenReturn(indexFields);
				tapIndexList.add(index);
				consumer.accept(tapIndexList);
				return null;
			}).when(queryIndexesFunction).query(any(),any(),any());
			doCallRealMethod().when(hazelcastTargetPdkDataNode).tapIndexEquals(any(TapIndex.class), any(TapIndex.class), eq(true));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).syncIndex(tableId, tapTable, indices,autoCreateTable);
			hazelcastTargetPdkDataNode.syncIndex(tableId, tapTable, indices,autoCreateTable);
			verify(hazelcastTargetPdkDataNode, new Times(0)).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
		}
		@Test
		@DisplayName("test sync method when exists index with different field")
		@SneakyThrows
		void testSyncIndex14(){
			doCallRealMethod().when(hazelcastTargetPdkDataNode).queryExistsIndexes(any(), any());
			autoCreateTable = true;
			when(hazelcastTargetPdkDataNode.checkSyncIndexOpen()).thenReturn(true);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(createIndexFunction);
			when(connectorFunctions.getGetTableInfoFunction()).thenReturn(getTableInfoFunction);
			when(connectorFunctions.getQueryIndexesFunction()).thenReturn(queryIndexesFunction);
			TableInfo tableInfo = mock(TableInfo.class);
			when(tableInfo.getNumOfRows()).thenReturn(1L);
			when(getTableInfoFunction.getTableInfo(any(TapConnectorContext.class),anyString())).thenReturn(tableInfo);
			List<TapIndex> indices = new ArrayList<>();
			TapIndex tapIndex = mock(TapIndex.class);
			when(tapIndex.getUnique()).thenReturn(false);
			when(tapIndex.getPrimary()).thenReturn(false);
			when(tapIndex.getName()).thenReturn("index");
			List<TapIndexField> indexFields = new ArrayList<>();
			TapIndexField indexField = mock(TapIndexField.class);
			when(indexField.getName()).thenReturn("indexField");
			indexFields.add(indexField);
			when(tapIndex.getIndexFields()).thenReturn(indexFields);
			indices.add(tapIndex);
			List<TapIndexField> indexFields1 = new ArrayList<>();
			TapIndexField indexField1 = mock(TapIndexField.class);
			when(indexField1.getName()).thenReturn("indexField1");
			indexFields1.add(indexField1);
			when(tapTable.getIndexList()).thenReturn(indices);
			doAnswer(invocationOnMock -> {
				Consumer consumer = invocationOnMock.getArgument(2);
				List<TapIndex> tapIndexList = new ArrayList<>();
				TapIndex index = mock(TapIndex.class);
				when(index.getName()).thenReturn("index1");
				when(index.getIndexFields()).thenReturn(indexFields1);
				tapIndexList.add(index);
				consumer.accept(tapIndexList);
				return null;
			}).when(queryIndexesFunction).query(any(),any(),any());
			doCallRealMethod().when(hazelcastTargetPdkDataNode).syncIndex(tableId, tapTable, indices,autoCreateTable);
			hazelcastTargetPdkDataNode.syncIndex(tableId, tapTable, indices,autoCreateTable);
			verify(hazelcastTargetPdkDataNode, new Times(1)).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
		}
		@Test
		@DisplayName("test sync method when exists index with different asc")
		@SneakyThrows
		void testSyncIndex15(){
			doCallRealMethod().when(hazelcastTargetPdkDataNode).queryExistsIndexes(any(), any());
			autoCreateTable = true;
			when(hazelcastTargetPdkDataNode.checkSyncIndexOpen()).thenReturn(true);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(createIndexFunction);
			when(connectorFunctions.getGetTableInfoFunction()).thenReturn(getTableInfoFunction);
			when(connectorFunctions.getQueryIndexesFunction()).thenReturn(queryIndexesFunction);
			TableInfo tableInfo = mock(TableInfo.class);
			when(tableInfo.getNumOfRows()).thenReturn(1L);
			when(getTableInfoFunction.getTableInfo(any(TapConnectorContext.class),anyString())).thenReturn(tableInfo);
			List<TapIndex> indices = new ArrayList<>();
			TapIndex tapIndex = mock(TapIndex.class);
			when(tapIndex.getUnique()).thenReturn(false);
			when(tapIndex.getPrimary()).thenReturn(false);
			when(tapIndex.getName()).thenReturn("index");
			List<TapIndexField> indexFields = new ArrayList<>();
			TapIndexField indexField = mock(TapIndexField.class);
			when(indexField.getName()).thenReturn("indexField");
			when(indexField.getFieldAsc()).thenReturn(true);
			indexFields.add(indexField);
			when(tapIndex.getIndexFields()).thenReturn(indexFields);
			indices.add(tapIndex);
			List<TapIndexField> indexFields1 = new ArrayList<>();
			TapIndexField indexField1 = mock(TapIndexField.class);
			when(indexField1.getName()).thenReturn("indexField");
			when(indexField1.getFieldAsc()).thenReturn(false);
			indexFields1.add(indexField1);
			when(tapTable.getIndexList()).thenReturn(indices);
			doAnswer(invocationOnMock -> {
				Consumer consumer = invocationOnMock.getArgument(2);
				List<TapIndex> tapIndexList = new ArrayList<>();
				TapIndex index = mock(TapIndex.class);
				when(index.getName()).thenReturn("index1");
				when(index.getIndexFields()).thenReturn(indexFields1);
				tapIndexList.add(index);
				consumer.accept(tapIndexList);
				return null;
			}).when(queryIndexesFunction).query(any(),any(),any());
			doCallRealMethod().when(hazelcastTargetPdkDataNode).syncIndex(tableId, tapTable, indices,autoCreateTable);
			hazelcastTargetPdkDataNode.syncIndex(tableId, tapTable, indices,autoCreateTable);
			verify(hazelcastTargetPdkDataNode, new Times(1)).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
		}
		@Test
		@DisplayName("test sync method when exists index when index name is null")
		@SneakyThrows
		void testSyncIndex16(){
			doCallRealMethod().when(hazelcastTargetPdkDataNode).queryExistsIndexes(any(), any());
			autoCreateTable = true;
			when(hazelcastTargetPdkDataNode.checkSyncIndexOpen()).thenReturn(true);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(createIndexFunction);
			when(connectorFunctions.getGetTableInfoFunction()).thenReturn(getTableInfoFunction);
			when(connectorFunctions.getQueryIndexesFunction()).thenReturn(queryIndexesFunction);
			TableInfo tableInfo = mock(TableInfo.class);
			when(tableInfo.getNumOfRows()).thenReturn(1L);
			when(getTableInfoFunction.getTableInfo(any(TapConnectorContext.class),anyString())).thenReturn(tableInfo);
			List<TapIndex> indices = new ArrayList<>();
			TapIndex tapIndex = mock(TapIndex.class);
			when(tapIndex.getUnique()).thenReturn(false);
			when(tapIndex.getPrimary()).thenReturn(false);
			when(tapIndex.getName()).thenReturn("index");
			List<TapIndexField> indexFields = new ArrayList<>();
			TapIndexField indexField = mock(TapIndexField.class);
			when(indexField.getName()).thenReturn(null);
			indexFields.add(indexField);
			when(tapIndex.getIndexFields()).thenReturn(indexFields);
			indices.add(tapIndex);
			when(tapTable.getIndexList()).thenReturn(indices);
			doAnswer(invocationOnMock -> {
				Consumer consumer = invocationOnMock.getArgument(2);
				List<TapIndex> tapIndexList = new ArrayList<>();
				TapIndex index = mock(TapIndex.class);
				when(index.getName()).thenReturn("index1");
				when(index.getIndexFields()).thenReturn(indexFields);
				tapIndexList.add(index);
				consumer.accept(tapIndexList);
				return null;
			}).when(queryIndexesFunction).query(any(),any(),any());
			doCallRealMethod().when(hazelcastTargetPdkDataNode).tapIndexEquals(any(TapIndex.class), any(TapIndex.class), eq(true));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).syncIndex(tableId, tapTable, indices,autoCreateTable);
			hazelcastTargetPdkDataNode.syncIndex(tableId, tapTable, indices,autoCreateTable);
			verify(hazelcastTargetPdkDataNode, new Times(0)).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
		}
		@Test
		@DisplayName("test sync method normally")
		@SneakyThrows
		void testSyncIndex9(){
			autoCreateTable = true;
			when(hazelcastTargetPdkDataNode.checkSyncIndexOpen()).thenReturn(true);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(createIndexFunction);
			when(connectorFunctions.getGetTableInfoFunction()).thenReturn(getTableInfoFunction);
			when(connectorFunctions.getQueryIndexesFunction()).thenReturn(queryIndexesFunction);
			TableInfo tableInfo = mock(TableInfo.class);
			when(tableInfo.getNumOfRows()).thenReturn(1L);
			when(getTableInfoFunction.getTableInfo(any(TapConnectorContext.class),anyString())).thenReturn(tableInfo);
			List<TapIndex> indices = new ArrayList<>();
			TapIndex tapIndex = mock(TapIndex.class);
			when(tapIndex.getUnique()).thenReturn(false);
			when(tapIndex.getPrimary()).thenReturn(false);
			when(tapIndex.getName()).thenReturn("index");
			List<TapIndexField> indexFields = new ArrayList<>();
			TapIndexField indexField = mock(TapIndexField.class);
			when(indexField.getName()).thenReturn("indexField");
			indexFields.add(indexField);
			when(tapIndex.getIndexFields()).thenReturn(indexFields);
			indices.add(tapIndex);
			when(tapTable.getIndexList()).thenReturn(indices);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).syncIndex(tableId, tapTable, indices,autoCreateTable);
			hazelcastTargetPdkDataNode.syncIndex(tableId, tapTable, indices,autoCreateTable);
			verify(hazelcastTargetPdkDataNode, new Times(1)).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
		}
		@Test
		@DisplayName("test sync method with exception")
		@SneakyThrows
		void testSyncIndex10(){
			autoCreateTable = true;
			when(hazelcastTargetPdkDataNode.checkSyncIndexOpen()).thenReturn(true);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(createIndexFunction);
			when(connectorFunctions.getGetTableInfoFunction()).thenReturn(getTableInfoFunction);
			when(connectorFunctions.getQueryIndexesFunction()).thenReturn(queryIndexesFunction);
			TableInfo tableInfo = mock(TableInfo.class);
			when(tableInfo.getNumOfRows()).thenReturn(1L);
			when(getTableInfoFunction.getTableInfo(any(TapConnectorContext.class),anyString())).thenReturn(tableInfo);
			List<TapIndex> indices = new ArrayList<>();
			TapIndex tapIndex = mock(TapIndex.class);
			when(tapIndex.getUnique()).thenReturn(false);
			when(tapIndex.getPrimary()).thenReturn(false);
			when(tapIndex.getName()).thenReturn("index");
			List<TapIndexField> indexFields = new ArrayList<>();
			TapIndexField indexField = mock(TapIndexField.class);
			indexFields.add(indexField);
			when(tapIndex.getIndexFields()).thenReturn(indexFields);
			indices.add(tapIndex);
			when(tapTable.getIndexList()).thenReturn(indices);
			List<TapIndex> tapIndices=new ArrayList<>();
			when(hazelcastTargetPdkDataNode.queryExistsIndexes(any(),any())).thenReturn(tapIndices);
			when(hazelcastTargetPdkDataNode.executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class))).thenThrow(new RuntimeException("failed"));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).syncIndex(tableId, tapTable, indices,autoCreateTable);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).throwTapCodeException(any(),any());
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> hazelcastTargetPdkDataNode.syncIndex(tableId, tapTable, indices,autoCreateTable));
			assertEquals(TaskTargetProcessorExCode_15.CREATE_INDEX_FAILED,tapCodeException.getCode());
		}
	}
	@Nested
	class CheckSyncIndexOpenTest{
		private Node node;
		private DataParentNode dataParentNode;
		@BeforeEach
		void beforeEach(){
			node = mock(DatabaseNode.class);
			dataParentNode = (DataParentNode) node;
			doCallRealMethod().when(hazelcastTargetPdkDataNode).checkSyncIndexOpen();
		}
		@Test
		@DisplayName("test checkSyncIndexOpen method when switch is on")
		void testCheckSyncIndexOpen1(){
			when(dataParentNode.getSyncIndexEnable()).thenReturn(true);
			when(hazelcastTargetPdkDataNode.getNode()).thenReturn(node);
			boolean actual = hazelcastTargetPdkDataNode.checkSyncIndexOpen();
			assertEquals(true, actual);
		}
		@Test
		@DisplayName("test checkSyncIndexOpen method when switch is off")
		void testCheckSyncIndexOpen2(){
			when(dataParentNode.getSyncIndexEnable()).thenReturn(false);
			when(hazelcastTargetPdkDataNode.getNode()).thenReturn(node);
			boolean actual = hazelcastTargetPdkDataNode.checkSyncIndexOpen();
			assertEquals(false, actual);
		}
		@Test
		@DisplayName("test checkSyncIndexOpen method when node is null")
		void testCheckSyncIndexOpen3(){
			when(hazelcastTargetPdkDataNode.getNode()).thenReturn(null);
			boolean actual = hazelcastTargetPdkDataNode.checkSyncIndexOpen();
			assertEquals(false, actual);
		}
		@Test
		@DisplayName("test checkSyncIndexOpen method when node is not database node or table node")
		void testCheckSyncIndexOpen4(){
			Node node1 = mock(Node.class);
			when(hazelcastTargetPdkDataNode.getNode()).thenReturn(node1);
			boolean actual = hazelcastTargetPdkDataNode.checkSyncIndexOpen();
			assertEquals(false, actual);
		}
	}

	@Nested
	class CheckSyncForeignKeyOpenTest{
		private Node node;
		private DataParentNode dataParentNode;
		@BeforeEach
		void beforeEach(){
			node = mock(DatabaseNode.class);
			dataParentNode = (DataParentNode) node;
			doCallRealMethod().when(hazelcastTargetPdkDataNode).checkSyncForeignKeyOpen();
		}
		@Test
		@DisplayName("test checkSyncForeignKeyOpen method when switch is on")
		void testCheckSyncForeignKeyOpen1(){
			when(dataParentNode.getSyncForeignKeyEnable()).thenReturn(true);
			when(hazelcastTargetPdkDataNode.getNode()).thenReturn(node);
			boolean actual = hazelcastTargetPdkDataNode.checkSyncForeignKeyOpen();
			assertEquals(true, actual);
		}
		@Test
		@DisplayName("test checkSyncForeignKeyOpen method when switch is off")
		void testCheckSyncForeignKeyOpen2(){
			when(dataParentNode.getSyncForeignKeyEnable()).thenReturn(false);
			when(hazelcastTargetPdkDataNode.getNode()).thenReturn(node);
			boolean actual = hazelcastTargetPdkDataNode.checkSyncForeignKeyOpen();
			assertEquals(false, actual);
		}
		@Test
		@DisplayName("test checkSyncForeignKeyOpen method when node is null")
		void testCheckSyncForeignKeyOpen3(){
			when(hazelcastTargetPdkDataNode.getNode()).thenReturn(null);
			boolean actual = hazelcastTargetPdkDataNode.checkSyncForeignKeyOpen();
			assertEquals(false, actual);
		}
		@Test
		@DisplayName("test checkSyncForeignKeyOpen method when node is not database node or table node")
		void testCheckSyncForeignKeyOpen4(){
			Node node1 = mock(Node.class);
			when(hazelcastTargetPdkDataNode.getNode()).thenReturn(node1);
			boolean actual = hazelcastTargetPdkDataNode.checkSyncForeignKeyOpen();
			assertEquals(false, actual);
		}
	}

	@Nested
	class executeCreateIndexFunctionTest {

		private TapTableMap<String, TapTable> tapTableMap;

		@BeforeEach
		void setUp() {
			when(hazelcastTargetPdkDataNode.executeCreateIndexFunction(any())).thenCallRealMethod();
			tapTableMap = mock(TapTableMap.class);
			DataProcessorContext dataProcessorContext = mock(DataProcessorContext.class);
			when(dataProcessorContext.getTapTableMap()).thenReturn(tapTableMap);
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode, "dataProcessorContext", dataProcessorContext);
		}

		@Test
		@DisplayName("test main process")
		@SneakyThrows
		void test1() {
			List<TapIndex> tapIndices = new ArrayList<>();
			tapIndices.add(new TapIndex()
					.indexField(new TapIndexField().name("test_id").fieldAsc(true))
					.indexField(new TapIndexField().name("test_id1").fieldAsc(false)));
			tapIndices.add(new TapIndex()
					.name("dup_index")
					.indexField(new TapIndexField().name("dup_id").fieldAsc(true)));
			TapCreateIndexEvent tapCreateIndexEvent = new TapCreateIndexEvent()
					.indexList(tapIndices);
			tapCreateIndexEvent.setTableId("test");
			TapTable tapTable = new TapTable("test");
			when(tapTableMap.get("test")).thenReturn(tapTable);
			CreateIndexFunction createIndexFunction = mock(CreateIndexFunction.class);
			ConnectorFunctions connectorFunctions = mock(ConnectorFunctions.class);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(createIndexFunction);
			ConnectorNode connectorNode = mock(ConnectorNode.class);
			when(connectorNode.getConnectorFunctions()).thenReturn(connectorFunctions);
			when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);
			List<TapIndex> existsIndexes = new ArrayList<>();
			existsIndexes.add(tapIndices.get(1));
			when(hazelcastTargetPdkDataNode.queryExistsIndexes(tapTable, tapIndices)).thenReturn(existsIndexes);
			TapConnectorContext connectorContext = mock(TapConnectorContext.class);
			when(connectorNode.getConnectorContext()).thenReturn(connectorContext);
			doCallRealMethod().when(connectorNode).applyClassLoaderContext(any());
			doAnswer(invocationOnMock -> {
				Object argument3 = invocationOnMock.getArgument(2);
				((CommonUtils.AnyErrorConsumer<?>) argument3).accept(null);
				return null;
			}).when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(), any(), any());
			boolean result = hazelcastTargetPdkDataNode.executeCreateIndexFunction(tapCreateIndexEvent);
			assertTrue(result);
			assertEquals(1, tapCreateIndexEvent.getIndexList().size());
			verify(hazelcastTargetPdkDataNode).queryExistsIndexes(tapTable, tapIndices);
			verify(createIndexFunction).createIndex(connectorContext, tapTable, tapCreateIndexEvent);
		}
		@Test
		@DisplayName("test main process")
		@SneakyThrows
		void testException() {
			List<TapIndex> tapIndices = new ArrayList<>();
			tapIndices.add(new TapIndex()
					.indexField(new TapIndexField().name("test_id").fieldAsc(true))
					.indexField(new TapIndexField().name("test_id1").fieldAsc(false)));
			tapIndices.add(new TapIndex()
					.name("dup_index")
					.indexField(new TapIndexField().name("dup_id").fieldAsc(true)));
			TapCreateIndexEvent tapCreateIndexEvent = new TapCreateIndexEvent()
					.indexList(tapIndices);
			tapCreateIndexEvent.setTableId("test");
			TapTable tapTable = new TapTable("test");
			when(tapTableMap.get("test")).thenReturn(tapTable);
			CreateIndexFunction createIndexFunction = mock(CreateIndexFunction.class);
			ConnectorFunctions connectorFunctions = mock(ConnectorFunctions.class);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(createIndexFunction);
			ConnectorNode connectorNode = mock(ConnectorNode.class);
			when(connectorNode.getConnectorFunctions()).thenReturn(connectorFunctions);
			when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);
			List<TapIndex> existsIndexes = new ArrayList<>();
			existsIndexes.add(tapIndices.get(1));
			when(hazelcastTargetPdkDataNode.queryExistsIndexes(tapTable, tapIndices)).thenReturn(existsIndexes);
			TapConnectorContext connectorContext = mock(TapConnectorContext.class);
			when(connectorNode.getConnectorContext()).thenReturn(connectorContext);
			doCallRealMethod().when(connectorNode).applyClassLoaderContext(any());
			doThrow(new RuntimeException("create failed")).when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(), any(), any());
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> {
				hazelcastTargetPdkDataNode.executeCreateIndexFunction(tapCreateIndexEvent);
			});
			assertEquals(TaskTargetProcessorExCode_15.CREATE_INDEX_FAILED,tapCodeException.getCode());


		}

		@Test
		@DisplayName("test event's tableId is empty")
		void test2() {
			TapCreateIndexEvent tapCreateIndexEvent = new TapCreateIndexEvent();
			TapEventException tapEventException = assertThrows(TapEventException.class, () -> hazelcastTargetPdkDataNode.executeCreateIndexFunction(tapCreateIndexEvent));
			assertEquals(TaskTargetProcessorExCode_15.CREATE_INDEX_EVENT_TABLE_ID_EMPTY, tapEventException.getCode());
			assertNotNull(tapEventException.getEvents());
			assertEquals(1, tapEventException.getEvents().size());
			assertEquals(tapCreateIndexEvent, tapEventException.getEvents().get(0));
		}

		@Test
		@DisplayName("test cannot get TapTable by tableId")
		void test3() {
			TapCreateIndexEvent tapCreateIndexEvent = new TapCreateIndexEvent();
			tapCreateIndexEvent.setTableId("test");
			when(tapTableMap.get("test")).thenReturn(null);
			TapEventException tapEventException = assertThrows(TapEventException.class, () -> hazelcastTargetPdkDataNode.executeCreateIndexFunction(tapCreateIndexEvent));
			assertEquals(TaskTargetProcessorExCode_15.CREATE_INDEX_TABLE_NOT_FOUND, tapEventException.getCode());
			assertNotNull(tapEventException.getEvents());
			assertEquals(1, tapEventException.getEvents().size());
			assertEquals(tapCreateIndexEvent, tapEventException.getEvents().get(0));
		}

		@Test
		@DisplayName("test not support CreateIndexFunction")
		void test4() {
			TapCreateIndexEvent tapCreateIndexEvent = new TapCreateIndexEvent();
			tapCreateIndexEvent.setTableId("test");
			TapTable tapTable = new TapTable("test");
			when(tapTableMap.get("test")).thenReturn(tapTable);
			ConnectorFunctions connectorFunctions = mock(ConnectorFunctions.class);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(null);
			ConnectorNode connectorNode = mock(ConnectorNode.class);
			when(connectorNode.getConnectorFunctions()).thenReturn(connectorFunctions);
			when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);
			assertFalse(hazelcastTargetPdkDataNode.executeCreateIndexFunction(tapCreateIndexEvent));
		}

		@Test
		@DisplayName("test queryExistsIndexes error")
		@SneakyThrows
		void test5() {
			List<TapIndex> tapIndices = new ArrayList<>();
			tapIndices.add(new TapIndex()
					.indexField(new TapIndexField().name("test_id").fieldAsc(true))
					.indexField(new TapIndexField().name("test_id1").fieldAsc(false)));
			tapIndices.add(new TapIndex()
					.name("dup_index")
					.indexField(new TapIndexField().name("dup_id").fieldAsc(true)));
			TapCreateIndexEvent tapCreateIndexEvent = new TapCreateIndexEvent()
					.indexList(tapIndices);
			tapCreateIndexEvent.setTableId("test");
			TapTable tapTable = new TapTable("test");
			when(tapTableMap.get("test")).thenReturn(tapTable);
			CreateIndexFunction createIndexFunction = mock(CreateIndexFunction.class);
			ConnectorFunctions connectorFunctions = mock(ConnectorFunctions.class);
			when(connectorFunctions.getCreateIndexFunction()).thenReturn(createIndexFunction);
			ConnectorNode connectorNode = mock(ConnectorNode.class);
			when(connectorNode.getConnectorFunctions()).thenReturn(connectorFunctions);
			when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);
			when(hazelcastTargetPdkDataNode.queryExistsIndexes(tapTable, tapIndices)).thenThrow(new RuntimeException("test"));

			TapEventException tapEventException = assertThrows(TapEventException.class, () -> hazelcastTargetPdkDataNode.executeCreateIndexFunction(tapCreateIndexEvent));
			assertEquals(TaskTargetProcessorExCode_15.CREATE_INDEX_QUERY_EXISTS_INDEX_FAILED, tapEventException.getCode());
			assertNotNull(tapEventException.getEvents());
			assertEquals(1, tapEventException.getEvents().size());
			assertEquals(tapCreateIndexEvent, tapEventException.getEvents().get(0));
		}

	}
	@Nested
	class createTargetIndexTest{
		private List<String> updateConditionFields;
		private boolean createUnique;
		private String tableId;
		private TapTable tapTable;
		private boolean createdTable;
		private List<TapIndex> tapIndices;

		@BeforeEach
		void beforeEach(){
			updateConditionFields = new ArrayList<>();
			updateConditionFields.add("field");
			tableId = "table";
			tapTable = mock(TapTable.class);
			ArrayList<String> pks = new ArrayList<>();
			when(tapTable.primaryKeys()).thenReturn(pks);
			when(hazelcastTargetPdkDataNode.usePkAsUpdateConditions(updateConditionFields,pks)).thenReturn(false);
			createUnique = true;
			createdTable = true;
			String writeStrategy = "updateOrInsert";
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"writeStrategy",writeStrategy);
			Boolean unwindProcess = false;
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"unwindProcess",unwindProcess);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"obsLogger",mockObsLogger);
			ConnectorNode connectorNode = mock(ConnectorNode.class);
			when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);
			ConnectorFunctions functions = mock(ConnectorFunctions.class);
			when(connectorNode.getConnectorFunctions()).thenReturn(functions);
			when(functions.getCreateIndexFunction()).thenReturn(mock(CreateIndexFunction.class));
			tapIndices = new ArrayList<>();
			doCallRealMethod().when(hazelcastTargetPdkDataNode).createTargetIndex(updateConditionFields,createUnique,tableId,tapTable,createdTable, tapIndices);
		}
		@Test
		@DisplayName("test createTargetIndex method for build error consumer")
		void test1(){
			hazelcastTargetPdkDataNode.createTargetIndex(updateConditionFields,createUnique,tableId,tapTable,createdTable, tapIndices);
			verify(hazelcastTargetPdkDataNode,new Times(1)).buildErrorConsumer(tableId);
		}
		@Test
		@SneakyThrows
		@DisplayName("test createTargetIndex method when index already exists")
		void test3(){
			List<TapIndex> existsIndexes = new ArrayList<>();
			existsIndexes.add(mock(TapIndex.class));
			when(hazelcastTargetPdkDataNode.queryExistsIndexes(any(TapTable.class),anyList())).thenReturn(existsIndexes);
			hazelcastTargetPdkDataNode.createTargetIndex(updateConditionFields,createUnique,tableId,tapTable,createdTable, tapIndices);
			verify(hazelcastTargetPdkDataNode,never()).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
		}
		@DisplayName("test createTargetIndex error exception")
		@Test
		void test4(){
			when(hazelcastTargetPdkDataNode.executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class))).thenThrow(new RuntimeException("mock error"));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).throwTapCodeException(any(),any());
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> {
				hazelcastTargetPdkDataNode.createTargetIndex(updateConditionFields, createUnique, tableId, tapTable, createdTable, tapIndices);
			});
			assertEquals(tapCodeException.getCode(),TaskTargetProcessorExCode_15.CREATE_INDEX_FAILED);
		}
	}
	@Nested
	class clearDataTest{
		private ExistsDataProcessEnum existsDataProcessEnum;
		private String tableId = "test";
		@Test
		@DisplayName("test clearData method for build error consumer")
		void test1(){
			SyncTypeEnum syncType = SyncTypeEnum.INITIAL_SYNC;
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"syncType",syncType);
			existsDataProcessEnum = ExistsDataProcessEnum.REMOVE_DATE;
			ConnectorNode connectorNode = mock(ConnectorNode.class);
			when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);
			ConnectorFunctions functions = mock(ConnectorFunctions.class);
			when(connectorNode.getConnectorFunctions()).thenReturn(functions);
			when(functions.getClearTableFunction()).thenReturn(mock(ClearTableFunction.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).clearData(existsDataProcessEnum,tableId);
			hazelcastTargetPdkDataNode.clearData(existsDataProcessEnum,tableId);
			verify(hazelcastTargetPdkDataNode,new Times(1)).buildErrorConsumer(tableId);
		}
		@Test
		@DisplayName("test clearData method for exception")
		void test2(){
			SyncTypeEnum syncType = SyncTypeEnum.INITIAL_SYNC;
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"syncType",syncType);
			existsDataProcessEnum = ExistsDataProcessEnum.REMOVE_DATE;
			ConnectorNode connectorNode = mock(ConnectorNode.class);
			when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);
			ConnectorFunctions functions = mock(ConnectorFunctions.class);
			when(connectorNode.getConnectorFunctions()).thenReturn(functions);
			when(functions.getClearTableFunction()).thenReturn(mock(ClearTableFunction.class));
			doThrow(new RuntimeException("clearData")).when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).clearData(existsDataProcessEnum,tableId);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).throwTapCodeException(any(),any());
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> {
				hazelcastTargetPdkDataNode.clearData(existsDataProcessEnum, tableId);
			});
			assertEquals(tapCodeException.getCode(),TaskTargetProcessorExCode_15.CLEAR_TABLE_FAILED);
		}
	}
	@Nested
	class dropTableTest{
		private ExistsDataProcessEnum existsDataProcessEnum;
		private String tableId = "test";
		@Test
		@DisplayName("test dropTable method for build error consumer")
		void test1(){
			TapTable mockTable = mock(TapTable.class);
			when(mockTable.getId()).thenReturn(tableId);
			SyncTypeEnum syncType = SyncTypeEnum.INITIAL_SYNC;
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"syncType",syncType);
			existsDataProcessEnum = ExistsDataProcessEnum.DROP_TABLE;
			ConnectorNode connectorNode = mock(ConnectorNode.class);
			when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);
			ConnectorFunctions functions = mock(ConnectorFunctions.class);
			when(connectorNode.getConnectorFunctions()).thenReturn(functions);
			when(functions.getDropTableFunction()).thenReturn(mock(DropTableFunction.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).dropTable(existsDataProcessEnum,mockTable,true);
			hazelcastTargetPdkDataNode.dropTable(existsDataProcessEnum,mockTable,true);
			verify(hazelcastTargetPdkDataNode,new Times(1)).buildErrorConsumer(tableId);
		}
	}
	@Nested
	class executeNewFieldFunctionTest{
		private TapNewFieldEvent tapNewFieldEvent;
		private TapTable tapTable;
		@BeforeEach
		void beforeEach(){
			tapNewFieldEvent = new TapNewFieldEvent();
			tapNewFieldEvent.setTableId("test");
			List<TapField> fields = new ArrayList<>();
			TapField newField = new TapField();
			newField.setName("newField");
			fields.add(newField);
			tapNewFieldEvent.setNewFields(fields);
			dataProcessorContext = mock(DataProcessorContext.class);
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"dataProcessorContext",dataProcessorContext);
			TapTableMap tapTableMap = mock(TapTableMap.class);
			when(dataProcessorContext.getTapTableMap()).thenReturn(tapTableMap);
			tapTable = new TapTable();
			tapTable.setId("table");
			LinkedHashMap<String, TapField> nameFieldMap = new LinkedHashMap<>();
			nameFieldMap.put("field1",mock(TapField.class));
			nameFieldMap.put("newField",newField);
			tapTable.setNameFieldMap(nameFieldMap);
			when(tapTableMap.get("test")).thenReturn(tapTable);
			ConnectorNode connectorNode = mock(ConnectorNode.class);
			when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);
			ConnectorFunctions functions = mock(ConnectorFunctions.class);
			when(connectorNode.getConnectorFunctions()).thenReturn(functions);
			when(functions.getNewFieldFunction()).thenReturn(mock(NewFieldFunction.class));
		}
		@Test
		@DisplayName("test executeNewFieldFunction method for build error consumer")
		void test1(){
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeNewFieldFunction(tapNewFieldEvent);
			hazelcastTargetPdkDataNode.executeNewFieldFunction(tapNewFieldEvent);
			verify(hazelcastTargetPdkDataNode,new Times(1)).buildErrorConsumer("table");
		}
		@Test
		@DisplayName("test executeNewFieldFunction method for ADD_NEW_FIELD_GET_TAP_TABLE_FAILED Exception")
		void test2(){
			TapNewFieldEvent tapNewFieldEvent1 = new TapNewFieldEvent();
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeNewFieldFunction(tapNewFieldEvent1);
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> {
				hazelcastTargetPdkDataNode.executeNewFieldFunction(tapNewFieldEvent1);
			});
			assertEquals(tapCodeException.getCode(),TaskTargetProcessorExCode_15.ADD_NEW_FIELD_GET_TAP_TABLE_FAILED);
		}
		@Test
		@DisplayName("test executeNewFieldFunction method for ADD_NEW_FIELD_GET_TAP_TABLE_FAILED Exception")
		void test3(){
			List<TapField> fields = new ArrayList<>();
			TapField newField = new TapField();
			newField.setName("newField2");
			fields.add(newField);
			tapNewFieldEvent.setNewFields(fields);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeNewFieldFunction(tapNewFieldEvent);
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> {
				hazelcastTargetPdkDataNode.executeNewFieldFunction(tapNewFieldEvent);
			});
			assertEquals(tapCodeException.getCode(),TaskTargetProcessorExCode_15.ADD_NEW_FIELD_IS_NULL);
		}
		@Test
		@DisplayName("test executeNewFieldFunction method for ADD_NEW_FIELD_EXECUTE_FAILED Exception")
		void test4(){

			doThrow(new RuntimeException("add new field failed")).when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).throwTapCodeException(any(),any());
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeNewFieldFunction(tapNewFieldEvent);
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> {
				hazelcastTargetPdkDataNode.executeNewFieldFunction(tapNewFieldEvent);
			});
			assertEquals(tapCodeException.getCode(),TaskTargetProcessorExCode_15.ADD_NEW_FIELD_EXECUTE_FAILED);
		}
	}
	@Nested
	class executeAlterFieldNameFunctionTest{
		private TapAlterFieldNameEvent tapAlterFieldNameEvent;
		@BeforeEach
		void doInit(){
			tapAlterFieldNameEvent = mock(TapAlterFieldNameEvent.class);
			when(tapAlterFieldNameEvent.getTableId()).thenReturn("test");
			ConnectorNode connectorNode = mock(ConnectorNode.class);
			when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);
			ConnectorFunctions functions = mock(ConnectorFunctions.class);
			when(connectorNode.getConnectorFunctions()).thenReturn(functions);
			when(functions.getAlterFieldNameFunction()).thenReturn(mock(AlterFieldNameFunction.class));
		}
		@Test
		@DisplayName("test executeAlterFieldNameFunction method for build error consumer")
		void test1(){
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeAlterFieldNameFunction(tapAlterFieldNameEvent);
			hazelcastTargetPdkDataNode.executeAlterFieldNameFunction(tapAlterFieldNameEvent);
			verify(hazelcastTargetPdkDataNode,new Times(1)).buildErrorConsumer("test");
		}
		@DisplayName("test executeAlterFieldNameFunction for exception ALTER_FIELD_NAME_EXECUTE_FAILED")
		@Test
		void test2(){
			doThrow(new RuntimeException("alter field name failed")).when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeAlterFieldNameFunction(tapAlterFieldNameEvent);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).throwTapCodeException(any(),any());
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> {
				hazelcastTargetPdkDataNode.executeAlterFieldNameFunction(tapAlterFieldNameEvent);
			});
			assertEquals(tapCodeException.getCode(),TaskTargetProcessorExCode_15.ALTER_FIELD_NAME_EXECUTE_FAILED);
		}
	}
	@Nested
	class executeAlterFieldAttrFunctionTest{
		private TapAlterFieldAttributesEvent tapAlterFieldAttributesEvent;
		private TapTable tapTable;
		@BeforeEach
		void beforeEach(){
			tapAlterFieldAttributesEvent = mock(TapAlterFieldAttributesEvent.class);
			when(tapAlterFieldAttributesEvent.getTableId()).thenReturn("test");
			dataProcessorContext = mock(DataProcessorContext.class);
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"dataProcessorContext",dataProcessorContext);
			TapTableMap tapTableMap = mock(TapTableMap.class);
			when(dataProcessorContext.getTapTableMap()).thenReturn(tapTableMap);
			tapTable = new TapTable();
			tapTable.setId("table");
			LinkedHashMap<String, TapField> nameFieldMap = new LinkedHashMap<>();
			nameFieldMap.put("field1",mock(TapField.class));
			tapTable.setNameFieldMap(nameFieldMap);
			when(tapTableMap.get("test")).thenReturn(tapTable);
			ConnectorNode connectorNode = mock(ConnectorNode.class);
			when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);
			ConnectorFunctions functions = mock(ConnectorFunctions.class);
			when(connectorNode.getConnectorFunctions()).thenReturn(functions);
			when(functions.getAlterFieldAttributesFunction()).thenReturn(mock(AlterFieldAttributesFunction.class));
		}
		@Test
		@DisplayName("test executeAlterFieldAttrFunction method for build error consumer")
		void test1(){
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeAlterFieldAttrFunction(tapAlterFieldAttributesEvent);
			hazelcastTargetPdkDataNode.executeAlterFieldAttrFunction(tapAlterFieldAttributesEvent);
			verify(hazelcastTargetPdkDataNode,new Times(1)).buildErrorConsumer("table");
		}
		@DisplayName("test executeAlterFieldAttrFunction exception for ALTER_FIELD_ATTR_CANNOT_GET_TAP_TABLE")
		@Test
		void test2(){
			TapAlterFieldAttributesEvent tapAlterFieldAttributesEvent = mock(TapAlterFieldAttributesEvent.class);
			when(tapAlterFieldAttributesEvent.getTableId()).thenReturn("test1");
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeAlterFieldAttrFunction(tapAlterFieldAttributesEvent);
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> {
				hazelcastTargetPdkDataNode.executeAlterFieldAttrFunction(tapAlterFieldAttributesEvent);
			});
			assertEquals(tapCodeException.getCode(),TaskTargetProcessorExCode_15.ALTER_FIELD_ATTR_CANNOT_GET_TAP_TABLE);
		}
		@DisplayName("test executeAlterFieldAttrFunction exception for ALTER_FIELD_ATTR_EXECUTE_FAILED")
		@Test
		void test3(){
			doThrow(new RuntimeException("run alter field attr failed")).when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeAlterFieldAttrFunction(tapAlterFieldAttributesEvent);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).throwTapCodeException(any(),any());
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> {
				hazelcastTargetPdkDataNode.executeAlterFieldAttrFunction(tapAlterFieldAttributesEvent);
			});
			assertEquals(tapCodeException.getCode(),TaskTargetProcessorExCode_15.ALTER_FIELD_ATTR_EXECUTE_FAILED);

		}
	}
	@Nested
	class executeDropFieldFunctionTest{
		private TapDropFieldEvent tapDropFieldEvent;
		@BeforeEach
		void beforeEach(){
			tapDropFieldEvent = mock(TapDropFieldEvent.class);
			when(tapDropFieldEvent.getTableId()).thenReturn("test");
			ConnectorNode connectorNode = mock(ConnectorNode.class);
			when(hazelcastTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);
			ConnectorFunctions functions = mock(ConnectorFunctions.class);
			when(connectorNode.getConnectorFunctions()).thenReturn(functions);
			when(functions.getDropFieldFunction()).thenReturn(mock(DropFieldFunction.class));
		}
		@Test
		@DisplayName("test executeDropFieldFunction method for build error consumer")
		void test1(){
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeDropFieldFunction(tapDropFieldEvent);
			hazelcastTargetPdkDataNode.executeDropFieldFunction(tapDropFieldEvent);
			verify(hazelcastTargetPdkDataNode,new Times(1)).buildErrorConsumer("test");
		}
		@DisplayName("test executeDropFieldFunction method for DROP_FIELD_EXECUTE_FAILED exception")
		@Test
		void test2(){
			doThrow(new RuntimeException("drop field")).when(hazelcastTargetPdkDataNode).executeDataFuncAspect(any(Class.class),any(Callable.class),any(CommonUtils.AnyErrorConsumer.class));
			doCallRealMethod().when(hazelcastTargetPdkDataNode).executeDropFieldFunction(tapDropFieldEvent);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).throwTapCodeException(any(),any());
			TapCodeException tapCodeException = assertThrows(TapCodeException.class, () -> {
				hazelcastTargetPdkDataNode.executeDropFieldFunction(tapDropFieldEvent);
			});
			assertEquals(tapCodeException.getCode(),TaskTargetProcessorExCode_15.DROP_FIELD_EXECUTE_FAILED);
		}
	}
	@Nested
	class updateDagTest{
		@DisplayName("test update Dag when create table Event")
		@Test
		void test1(){
			TapCreateTableEvent tapCreateTableEvent = new TapCreateTableEvent();
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapCreateTableEvent);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).updateDAG(tapdataEvent);
			hazelcastTargetPdkDataNode.updateDAG(tapdataEvent);
			verify(hazelcastTargetPdkDataNode,new Times(1)).updateDAG(tapdataEvent);
		}
		@DisplayName("test update Dag when tapAlterFieldNameEvent Event when Data Transformation")
		@Test
		void test2(){
			allSetup();
			Map<String, List<String>> updateConditionFieldsMap = new HashMap<>();
			List<String> updateConditionFields = new ArrayList<>();
			updateConditionFields.add("id");
			updateConditionFieldsMap.put("dummy_test",updateConditionFields);
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"updateConditionFieldsMap",updateConditionFieldsMap);
			TapAlterFieldNameEvent tapAlterFieldNameEvent=new TapAlterFieldNameEvent();
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapAlterFieldNameEvent);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).updateDAG(tapdataEvent);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).getNode();
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode, "dataProcessorContext", dataProcessorContext);
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"processorBaseContext",processorBaseContext);
			hazelcastTargetPdkDataNode.updateDAG(tapdataEvent);
			TableNode node = (TableNode) processorBaseContext.getNode();
			List<String> updateConditionFields1 = node.getUpdateConditionFields();
			assertEquals(updateConditionFields,updateConditionFields1);
		}
		@DisplayName("test update Dag when tapAlterFieldNameEvent Event when Data Replications")
		@Test
		void test3(){
			setUpDatabaseNode();
			Map<String, List<String>> concurrentWritePartitionMap =new HashMap<>();
			List<String> list=new ArrayList<>();
			list.add("partition1");
			concurrentWritePartitionMap.put("dummyTest",list);
			TapAlterFieldNameEvent tapAlterFieldNameEvent=new TapAlterFieldNameEvent();
			tapAlterFieldNameEvent.setTableId("dummyTest");
			TapdataEvent tapdataEvent = new TapdataEvent();
			tapdataEvent.setTapEvent(tapAlterFieldNameEvent);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).updateDAG(tapdataEvent);
			doCallRealMethod().when(hazelcastTargetPdkDataNode).getNode();
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode, "dataProcessorContext", dataProcessorContext);
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"processorBaseContext",processorBaseContext);
			ReflectionTestUtils.setField(hazelcastTargetPdkDataNode,"concurrentWritePartitionMap",concurrentWritePartitionMap);
			hazelcastTargetPdkDataNode.updateDAG(tapdataEvent);
			DatabaseNode node = (DatabaseNode) processorBaseContext.getNode();
			assertEquals(node.getConcurrentWritePartitionMap().size(),concurrentWritePartitionMap.size());
		}
	}
	@Nested
	class checkCreateUniqueIndexOpenTest{
		private Node node;
		private DataParentNode dataParentNode;
		@BeforeEach
		void beforeEach(){
			node = mock(DatabaseNode.class);
			dataParentNode = (DataParentNode) node;
			doCallRealMethod().when(hazelcastTargetPdkDataNode).checkCreateUniqueIndexOpen();
		}
		@Test
		@DisplayName("test checkCreateUniqueIndexOpen method when switch is on")
		void test1(){
			when(dataParentNode.getUniqueIndexEnable()).thenReturn(true);
			when(hazelcastTargetPdkDataNode.getNode()).thenReturn(node);
			boolean actual = hazelcastTargetPdkDataNode.checkCreateUniqueIndexOpen();
			assertEquals(true, actual);
		}
		@Test
		@DisplayName("test checkCreateUniqueIndexOpen method when switch is off")
		void test2(){
			when(dataParentNode.getUniqueIndexEnable()).thenReturn(false);
			when(hazelcastTargetPdkDataNode.getNode()).thenReturn(node);
			boolean actual = hazelcastTargetPdkDataNode.checkCreateUniqueIndexOpen();
			assertEquals(false, actual);
		}
		@Test
		@DisplayName("test checkCreateUniqueIndexOpen method when node is null")
		void test3(){
			when(hazelcastTargetPdkDataNode.getNode()).thenReturn(null);
			boolean actual = hazelcastTargetPdkDataNode.checkCreateUniqueIndexOpen();
			assertEquals(true, actual);
		}
		@Test
		@DisplayName("test checkCreateUniqueIndexOpen method when node is not database node or table node")
		void test4(){
			Node node1 = mock(Node.class);
			when(hazelcastTargetPdkDataNode.getNode()).thenReturn(node1);
			boolean actual = hazelcastTargetPdkDataNode.checkCreateUniqueIndexOpen();
			assertEquals(true, actual);
		}
	}

	@Nested
	class testFilterSubPartitionTableTableMap {
		@Test
		void testFilterSubPartitionTableTableMap() {

			DataProcessorContext context = mock(DataProcessorContext.class);
			TapTableMap<String, TapTable> tableMap = TapTableMap.create("test");

			TapTable table = new TapTable();
			table.setId("test");
			table.setName("test");
			table.setPartitionInfo(new TapPartition());
			table.setPartitionMasterTableId("test");
			tableMap.putNew("test", table, "test");

			table = new TapTable();
			table.setId("test1");
			table.setName("test1");
			table.setPartitionInfo(new TapPartition());
			table.setPartitionMasterTableId("test1_1");
			tableMap.putNew("test1", table, "test1");

			TaskDto taskDto = new TaskDto();
			taskDto.setSyncType(SyncTypeEnum.INITIAL_SYNC.getSyncType());
			taskDto.setType(SyncTypeEnum.INITIAL_SYNC.getSyncType());
			when(context.getTaskDto()).thenReturn(taskDto);
			when(context.getTapTableMap()).thenReturn(tableMap);
			Node node = new DatabaseNode();
			node.setId("test");
			node.setName("test");
			when(context.getNode()).thenReturn(node);

			HazelcastTargetPdkDataNode targetPdkDataNode = new HazelcastTargetPdkDataNode(context);
			targetPdkDataNode.syncTargetPartitionTableEnable = Boolean.TRUE;

			Set<String> result = targetPdkDataNode.filterSubPartitionTableTableMap();

			Assertions.assertNotNull(result);
			Assertions.assertEquals(1, result.size());

			targetPdkDataNode.syncTargetPartitionTableEnable = Boolean.FALSE;
			result = targetPdkDataNode.filterSubPartitionTableTableMap();

			Assertions.assertNotNull(result);
			Assertions.assertEquals(2, result.size());

		}
	}

	@Test
	public void testDropTable() {
		DataProcessorContext context = mock(DataProcessorContext.class);
		TaskDto taskDto = new TaskDto();
		taskDto.setSyncType(SyncTypeEnum.INITIAL_SYNC.getSyncType());
		taskDto.setType(SyncTypeEnum.INITIAL_SYNC.getSyncType());
		when(context.getTaskDto()).thenReturn(taskDto);

		Node node = new DatabaseNode();
		node.setId("test");
		node.setName("test");
		when(context.getNode()).thenReturn(node);

		HazelcastTargetPdkDataNode targetPdkDataNode = new HazelcastTargetPdkDataNode(context);
		targetPdkDataNode.syncTargetPartitionTableEnable = Boolean.TRUE;

		HazelcastTargetPdkDataNode spyTargetPdkDataNode = spy(targetPdkDataNode);

		ConnectorNode connectorNode = mock(ConnectorNode.class);
		ConnectorFunctions connectorFunction = mock(ConnectorFunctions.class);
		DropTableFunction dropTableFunction = new DropTableFunction() {
			@Override
			public void dropTable(TapConnectorContext connectorContext, TapDropTableEvent dropTableEvent) throws Throwable {

			}
		};
		DropPartitionTableFunction dropPartititonTableFunction = new DropPartitionTableFunction() {
			@Override
			public void dropTable(TapConnectorContext connectorContext, TapDropTableEvent dropTableEvent) throws Exception {

			}
		};
		when(connectorFunction.getDropTableFunction()).thenReturn(dropTableFunction);

		when(connectorFunction.getDropPartitionTableFunction()).thenReturn(dropPartititonTableFunction);
		when(connectorNode.getConnectorFunctions()).thenReturn(connectorFunction);
		when(spyTargetPdkDataNode.getConnectorNode()).thenReturn(connectorNode);
		doAnswer(answer -> {
			Callable aspectCallable = answer.getArgument(1);
			aspectCallable.call();
			return null;
		}).when(spyTargetPdkDataNode).executeDataFuncAspect(any(), any(), any());

		doAnswer(answer -> {
			Callable aspectCallable = answer.getArgument(1);
			CommonUtils.AnyErrorConsumer anyErrorConsumer = answer.getArgument(2);
			aspectCallable.call();
			anyErrorConsumer.accept(null);
			return null;
		}).when(spyTargetPdkDataNode).executeDataFuncAspect(any(), any(), any());

		TapTable table = new TapTable();
		table.setId("test");
		table.setName("test");
		table.setPartitionInfo(new TapPartition());
		spyTargetPdkDataNode.dropTable(ExistsDataProcessEnum.DROP_TABLE, table, true);

		verify(spyTargetPdkDataNode, times(1)).executeDataFuncAspect(any(), any(), any());
	}

	@Test
	void testWriteDDL() {
		DataProcessorContext context = mock(DataProcessorContext.class);
		TaskDto taskDto = new TaskDto();
		taskDto.setSyncType(SyncTypeEnum.INITIAL_SYNC.getSyncType());
		taskDto.setType(SyncTypeEnum.INITIAL_SYNC.getSyncType());
		when(context.getTaskDto()).thenReturn(taskDto);

		Node node = new DatabaseNode();
		node.setId("test");
		node.setName("test");
		when(context.getNode()).thenReturn(node);

		HazelcastTargetPdkDataNode targetPdkDataNode = new HazelcastTargetPdkDataNode(context);
		targetPdkDataNode.syncTargetPartitionTableEnable = true;
		targetPdkDataNode.uploadDagService = new AtomicBoolean();
		ClassHandlers ddlEventHandlers = mock(ClassHandlers.class);
		ObsLogger obsLogger = mock(ObsLogger.class);
		ReflectionTestUtils.setField(targetPdkDataNode, "ddlEventHandlers", ddlEventHandlers);
		ReflectionTestUtils.setField(targetPdkDataNode, "obsLogger", obsLogger);
		Map<String, Map<String, TapField>> physicalFields = new ConcurrentHashMap<>();
		physicalFields.put("test", Collections.singletonMap("event_time", new TapField("event_time", "datetime").scale(3)));
		ReflectionTestUtils.setField(targetPdkDataNode, "discoveredTargetFieldMaps", physicalFields);
		when(ddlEventHandlers.handle(any())).thenReturn(true);


		List<TapEvent> events = new ArrayList<>();
		TapCreateTableEvent createEvent = new TapCreateTableEvent();
		createEvent.setTableId("test");
		createEvent.setTable(new TapTable());
		events.add(createEvent);
		createEvent = new TapCreateTableEvent();
		createEvent.setTableId("test1");
		TapTable partitionTable = new TapTable();
		partitionTable.setId("test_2");
		partitionTable.setName("test_2");
		partitionTable.setPartitionMasterTableId("test");
		partitionTable.setPartitionInfo(new TapPartition());
		createEvent.setTable(partitionTable);
		events.add(createEvent);
		TapAlterFieldAttributesEvent alterEvent = new TapAlterFieldAttributesEvent();
		alterEvent.setTableId("test");
		events.add(alterEvent);
		TapDropTableEvent dropEvent = new TapDropTableEvent();
		dropEvent.setTableId("test_1");
		events.add(dropEvent);

		targetPdkDataNode.writeDDL(events);
		assertFalse(physicalFields.containsKey("test"));
		Map<String, TapField> updatedLogicalFields = Collections.singletonMap(
				"event_time", new TapField("event_time", "datetime2").scale(7));
		assertSame(updatedLogicalFields, targetPdkDataNode.targetFieldMapForFromTapValue("test", updatedLogicalFields));

		targetPdkDataNode.syncTargetPartitionTableEnable = false;
		targetPdkDataNode.writeDDL(events);

		verify(ddlEventHandlers,times(7)).handle(any());
	}

	@Test
	void unrelatedNewFieldKeepsPhysicalDateTimeWhileAlterInvalidatesOnlyChangedField() {
		DataProcessorContext context = mock(DataProcessorContext.class);
		TaskDto taskDto = new TaskDto();
		taskDto.setSyncType(SyncTypeEnum.INITIAL_SYNC.getSyncType());
		taskDto.setType(SyncTypeEnum.INITIAL_SYNC.getSyncType());
		when(context.getTaskDto()).thenReturn(taskDto);
		Node<?> node = new DatabaseNode();
		node.setId("test");
		node.setName("test");
		doReturn(node).when(context).getNode();

		HazelcastTargetPdkDataNode target = new HazelcastTargetPdkDataNode(context);
		target.uploadDagService = new AtomicBoolean();
		ClassHandlers handlers = mock(ClassHandlers.class);
		when(handlers.handle(any())).thenReturn(true);
		ReflectionTestUtils.setField(target, "ddlEventHandlers", handlers);
		ReflectionTestUtils.setField(target, "obsLogger", mock(ObsLogger.class));
		Map<String, Map<String, TapField>> discovered = new ConcurrentHashMap<>();
		Map<String, TapField> physical = new LinkedHashMap<>();
		physical.put("event_time", new TapField("event_time", "datetime").scale(3));
		physical.put("other", new TapField("other", "datetime").scale(3));
		discovered.put("test", physical);
		ReflectionTestUtils.setField(target, "discoveredTargetFieldMaps", discovered);
		LinkedHashMap<String, TapField> logical = new LinkedHashMap<>();
		logical.put("event_time", new TapField("event_time", "datetime2").scale(7));
		logical.put("other", new TapField("other", "datetime2").scale(7));
		logical.put("note", new TapField("note", "varchar(64)"));
		TapTable table = new TapTable();
		table.setId("test");
		table.setNameFieldMap(logical);
		TapTableMap<String, TapTable> tableMap = mock(TapTableMap.class);
		when(tableMap.get("test")).thenReturn(table);
		when(context.getTapTableMap()).thenReturn(tableMap);
		TapCodecsRegistry registry = TapCodecsRegistry.create();
		registry.registerFromTapValueV2(TapDateTimeValue.class, (value, field) ->
				field == null ? "NO_TARGET_METADATA" : field.getDataType() + ":" + field.getScale());
		TapCodecsFilterManager manager = TapCodecsFilterManager.create(registry);
		Map<String, Object> beforeDdl = new LinkedHashMap<>();
		beforeDdl.put("event_time", new TapDateTimeValue(new DateTime(LocalDateTime.of(2026, 10, 28, 12, 0))));
		target.fromTapValue(beforeDdl, manager, "test");
		assertEquals("datetime:3", beforeDdl.get("event_time"));

		TapNewFieldEvent addNote = new TapNewFieldEvent().field(new TapField("note", "varchar(64)"));
		addNote.setTableId("test");
		target.writeDDL(Collections.singletonList(addNote));
		assertSame(physical.get("event_time"),
				target.targetFieldMapForFromTapValue("test", logical).get("event_time"));
		Map<String, Object> afterUnrelatedDdl = new LinkedHashMap<>();
		afterUnrelatedDdl.put("event_time", new TapDateTimeValue(new DateTime(LocalDateTime.of(2026, 10, 28, 12, 0))));
		target.fromTapValue(afterUnrelatedDdl, manager, "test");
		assertEquals("datetime:3", afterUnrelatedDdl.get("event_time"));

		TapAlterFieldAttributesEvent alterTime = new TapAlterFieldAttributesEvent();
		alterTime.setTableId("test");
		alterTime.setFieldName("event_time");
		target.writeDDL(Collections.singletonList(alterTime));
		Map<String, TapField> resolved = target.targetFieldMapForFromTapValue("test", logical);
		assertSame(logical.get("event_time"), resolved.get("event_time"));
		assertSame(physical.get("other"), resolved.get("other"));
		Map<String, Object> afterAlter = new LinkedHashMap<>();
		afterAlter.put("event_time", new TapDateTimeValue(new DateTime(LocalDateTime.of(2026, 10, 28, 12, 0))));
		afterAlter.put("other", new TapDateTimeValue(new DateTime(LocalDateTime.of(2026, 10, 28, 12, 0))));
		target.fromTapValue(afterAlter, manager, "test");
		assertEquals("datetime2:7", afterAlter.get("event_time"));
		assertEquals("datetime:3", afterAlter.get("other"));
	}

	@Test
	@DisplayName("Skip physical table creation when create table event only updates models")
	void testSkipCreateTableForModelUpdate() {
		TapCreateTableEvent createTableEvent = new TapCreateTableEvent();
		createTableEvent.setTableId("dynamic_table");
		createTableEvent.addInfo("SKIP_TARGET_CREATE_TABLE", true);
		ReflectionTestUtils.setField(hazelcastTargetPdkDataNode, "obsLogger", mockObsLogger);

		Boolean result = ReflectionTestUtils.invokeMethod(
				hazelcastTargetPdkDataNode,
				"executeCreateTableFunction",
				createTableEvent
		);

		assertTrue(result);
		verify(hazelcastTargetPdkDataNode, never()).getTgtTableNameFromTapEvent(any(TapEvent.class));
		verify(hazelcastTargetPdkDataNode, never()).createTable(any(), any(AtomicBoolean.class), anyBoolean());
	}

	@Nested
	class testWriteRecord {

		private HazelcastTargetPdkDataNode targetDataNode;
		private DataProcessorContext context;
		private TapTableMap<String, TapTable> tableMap;
		private ISyncMetricCollector syncMetricCollector;

		@BeforeEach
		void beforeEach() {
			context = mock(DataProcessorContext.class);
			TaskDto taskDto = new TaskDto();
            taskDto.setId(ObjectId.get());
			taskDto.setSyncType(SyncTypeEnum.INITIAL_SYNC.getSyncType());
			taskDto.setType(SyncTypeEnum.INITIAL_SYNC.getSyncType());
			when(context.getTaskDto()).thenReturn(taskDto);

			Node node = new DatabaseNode();
			node.setId("test");
			node.setName("test");
			when(context.getNode()).thenReturn(node);

			tableMap = TapTableMap.create("nodeId");
			when(context.getTapTableMap()).thenReturn(tableMap);

			targetDataNode = new HazelcastTargetPdkDataNode(context);
			ReflectionTestUtils.setField(targetDataNode, "partitionTapTables", new HashMap<>());
			syncMetricCollector = mock(ISyncMetricCollector.class);;
			targetDataNode.syncMetricCollector = syncMetricCollector;
		}

		@Test
		void testWriteRecord() {

			List<TapEvent> events = Stream.generate(() -> {
				TapInsertRecordEvent e = new TapInsertRecordEvent();
				e.setTableId("test");
				e.setPartitionMasterTableId("test_1");
				return e;
			}).limit(5).collect(Collectors.toList());

			TapTable table = new TapTable();
			table.setId("test");
			table.setName("test");
			table.setPartitionMasterTableId("test");
			table.setPartitionInfo(new TapPartition());
			tableMap.putNew("test", table, "node_id_test");

			HazelcastTargetPdkDataNode spyTargetDataNode = spy(targetDataNode);
			doNothing().when(spyTargetDataNode).handleTapTablePrimaryKeys(any());
			ConnectorNode connectorNode = mock(ConnectorNode.class);
			ConnectorFunctions connectorFunctions = mock(ConnectorFunctions.class);
			WriteRecordFunction writeRecord = new WriteRecordFunction() {
				@Override
				public void writeRecord(TapConnectorContext connectorContext, List<TapRecordEvent> recordEvents, TapTable table, Consumer<WriteListResult<TapRecordEvent>> consumer) throws Throwable {

				}
			};
			when(connectorFunctions.getWriteRecordFunction()).thenReturn(writeRecord);
			when(connectorNode.getConnectorFunctions()).thenReturn(connectorFunctions);
			when(connectorNode.getDagId()).thenReturn("test");
			when(connectorNode.getAssociateId()).thenReturn("test");
			TapNodeInfo tapNodeInfo = new TapNodeInfo();
			tapNodeInfo.setTapNodeSpecification(new TapNodeSpecification());
			tapNodeInfo.getTapNodeSpecification().setGroup("mysql");
			tapNodeInfo.getTapNodeSpecification().setVersion("v1.0.0");
			when(connectorNode.getTapNodeInfo()).thenReturn(tapNodeInfo);
			when(spyTargetDataNode.getConnectorNode()).thenReturn(connectorNode);
			PDKMethodInvoker pdkMethodInvoker = mock(PDKMethodInvoker.class);
			doReturn(pdkMethodInvoker).when(spyTargetDataNode).createPdkMethodInvoker();

			doAnswer(answer -> {
				Callable aspectCallable = answer.getArgument(1);
				aspectCallable.call();
				return null;
			}).when(spyTargetDataNode).executeDataFuncAspect(any(), any(), any());

			Assertions.assertDoesNotThrow(() -> {
				spyTargetDataNode.writeRecord(events,true);
			});
			verify(syncMetricCollector, times(1)).log(anyList());

		}

		@Test
		void testWriteRecordWhenClosedShouldNotAccessConnector() {
			List<TapEvent> events = Stream.generate(() -> {
				TapInsertRecordEvent e = new TapInsertRecordEvent();
				e.setTableId("test");
				return e;
			}).limit(1).collect(Collectors.toList());

			TapTable table = new TapTable();
			table.setId("test");
			table.setName("test");
			tableMap.putNew("test", table, "node_id_test");

			HazelcastTargetPdkDataNode spyTargetDataNode = spy(targetDataNode);
			AtomicBoolean closed = (AtomicBoolean) ReflectionTestUtils.getField(spyTargetDataNode, "closed");
			closed.set(true);
			doThrow(new AssertionError("connector should not be accessed when target node is closed"))
					.when(spyTargetDataNode).getConnectorNode();

			assertDoesNotThrow(() -> spyTargetDataNode.writeRecord(events, true));
			verify(spyTargetDataNode, never()).getConnectorNode();
			verify(syncMetricCollector, never()).log(anyList());
		}

		@Test
		void testDoCloseShouldWaitTargetConsumersBeforeReleaseConnector() throws Exception {
			HazelcastTargetPdkDataNode spyTargetDataNode = spy(targetDataNode);
			PartitionConcurrentProcessor initialPartitionConcurrentProcessor = mock(PartitionConcurrentProcessor.class);
			PartitionConcurrentProcessor cdcPartitionConcurrentProcessor = mock(PartitionConcurrentProcessor.class);
			ThreadPoolExecutorEx queueConsumerThreadPool = mock(ThreadPoolExecutorEx.class);
			when(queueConsumerThreadPool.awaitTermination(60L, TimeUnit.SECONDS)).thenReturn(true);
			doReturn(null).when(spyTargetDataNode).getConnectorNode();
			ReflectionTestUtils.setField(spyTargetDataNode, "obsLogger", mock(ObsLogger.class));

			ReflectionTestUtils.setField(spyTargetDataNode, "initialPartitionConcurrentProcessor", initialPartitionConcurrentProcessor);
			ReflectionTestUtils.setField(spyTargetDataNode, "cdcPartitionConcurrentProcessor", cdcPartitionConcurrentProcessor);
			ReflectionTestUtils.setField(spyTargetDataNode, "queueConsumerThreadPool", queueConsumerThreadPool);

			assertDoesNotThrow(spyTargetDataNode::doClose);

			verify(initialPartitionConcurrentProcessor).stopAndAwaitRunningTasks(60L, TimeUnit.SECONDS);
			verify(initialPartitionConcurrentProcessor, never()).stop();
			verify(initialPartitionConcurrentProcessor, never()).forceStop();
			verify(cdcPartitionConcurrentProcessor).stopAndAwaitRunningTasks(60L, TimeUnit.SECONDS);
			verify(cdcPartitionConcurrentProcessor, never()).stop();
			verify(cdcPartitionConcurrentProcessor, never()).forceStop();
			verify(queueConsumerThreadPool).shutdown();
			verify(queueConsumerThreadPool).awaitTermination(60L, TimeUnit.SECONDS);
			verify(queueConsumerThreadPool, never()).shutdownNow();
		}
	}

	@Nested
	@DisplayName("getUpdateConditionFields Method Test")
	class getUpdateConditionFieldsTest {
		private TapTable tapTable;

		@BeforeEach
		void beforeEach() {
			tapTable = mock(TapTable.class);
			when(tapTable.getId()).thenReturn("test_table");
			when(tapTable.primaryKeys(true)).thenReturn(new LinkedHashSet<>(Arrays.asList("id")));
		}

		private List<String> invoke(Node<?> node) {
			return ReflectionTestUtils.invokeMethod(hazelcastTargetPdkDataNode, "getUpdateConditionFields", node, tapTable);
		}

		@Test
		@DisplayName("DatabaseNode with empty list for table falls back to primary keys and writes back to map")
		void databaseNodeEmptyFallbackToPk() {
			DatabaseNode node = mock(DatabaseNode.class);
			Map<String, List<String>> map = new HashMap<>();
			map.put("test_table", new ArrayList<>());
			when(node.getUpdateConditionFieldMap()).thenReturn(map);
			assertEquals(Arrays.asList("id"), invoke(node));
			assertEquals(Arrays.asList("id"), map.get("test_table"));
		}

		@Test
		@DisplayName("DatabaseNode with absent table key falls back to primary keys")
		void databaseNodeAbsentFallbackToPk() {
			DatabaseNode node = mock(DatabaseNode.class);
			Map<String, List<String>> map = new HashMap<>();
			when(node.getUpdateConditionFieldMap()).thenReturn(map);
			assertEquals(Arrays.asList("id"), invoke(node));
		}

		@Test
		@DisplayName("DatabaseNode with configured fields returns them")
		void databaseNodeConfigured() {
			DatabaseNode node = mock(DatabaseNode.class);
			Map<String, List<String>> map = new HashMap<>();
			map.put("test_table", new ArrayList<>(Arrays.asList("name")));
			when(node.getUpdateConditionFieldMap()).thenReturn(map);
			assertEquals(Arrays.asList("name"), invoke(node));
		}
	}
}
