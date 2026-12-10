package io.tapdata.flow.engine.V2.throttle;

import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.AgentThrottleDeltaResponse;
import com.tapdata.tm.commons.throttle.TaskThrottleApplyReceipt;
import com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto;
import com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto;
import com.tapdata.tm.commons.throttle.TaskThrottleTelemetrySample;
import com.tapdata.tm.commons.throttle.ThrottleDirection;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import com.tapdata.tm.commons.throttle.WaitReason;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.observable.metric.throttle.MonotonicClock;
import io.tapdata.observable.metric.throttle.ThrottleAggregatorRegistry;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.target.FlushOffsetFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class EngineThrottleNodeIntegrationUnitTest {

    private TaskThrottleRuntimeRegistry registry;

    @BeforeEach
    void setup() {
        registry = new TaskThrottleRuntimeRegistry(
                new AgentMemoryBudgetPool(10_000_000L, 50_000L, 5_000L, 0L, MonotonicClock.SYSTEM),
                MonotonicClock.SYSTEM
        );
        registry.setAgentId("agent-it-1");
        TaskThrottleRuntimeRegistry.setInstanceForTest(registry);
    }

    @AfterEach
    void tearDown() {
        registry.resetForTest();
        TaskThrottleRuntimeRegistry.setInstanceForTest(new TaskThrottleRuntimeRegistry());
    }

    private static List<TapRecordEvent> insertEvents(int count) {
        List<TapRecordEvent> list = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            list.add(TapInsertRecordEvent.create()
                    .init()
                    .table("orders")
                    .after(Map.of("id", i, "payload", "val-" + i)));
        }
        return list;
    }

    @Test
    void sourceAdmitSlicesBatchAttachesLeaseInfoAndReleasesBudgetOnTargetCompletion() throws Exception {
        String taskId = new ObjectId().toHexString();
        Map<ThrottlePhase, ThrottlePhaseLimit> limits = new EnumMap<>(ThrottlePhase.class);
        limits.put(ThrottlePhase.FULL, ThrottlePhaseLimit.builder()
                .enabled(true)
                .eventsPerSec(10_000L) // normalBurst = 1_000/slice
                .bytesPerSec(50_000_000L)
                .build());
        TaskThrottlePolicyDto policy = TaskThrottlePolicyDto.builder()
                .tenantId("t1")
                .taskKind("sync")
                .taskId(taskId)
                .desiredVersion(1L)
                .phases(limits)
                .build();

        TaskThrottleRuntime runtime = registry.openRuntime(new TaskRunKey("t1", "sync", taskId, 3L), policy, true);
        List<TapdataEvent> inFlightEvents = new ArrayList<>();

        TaskThrottleRuntime.AdmitOutcome outcome = runtime.admitSourceBatch(
                "src-1",
                "conn-src",
                ThrottlePhase.FULL,
                insertEvents(25),
                e -> ((TapRecordEvent) e).getTableId(),
                () -> false,
                slice -> {
                    for (TapRecordEvent rec : slice.events()) {
                        TapdataEvent td = new TapdataEvent();
                        td.setTapEvent(rec);
                        TaskThrottleRuntime.attachLeaseInfo(
                                td, slice.lease().getLeaseId(), slice.sourceNodeId(), slice.batchSeq());
                        inFlightEvents.add(td);
                    }
                }
        );
        assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED, outcome);
        assertEquals(25, inFlightEvents.size());
        assertNotNull(inFlightEvents.get(0).getInfo(TaskThrottleRuntime.INFO_KEY_LEASE_ID));
        assertTrue(runtime.getInFlightBudget().snapshot().usedBytes() > 0L);

        // Simulate target finishing all 25 events -> capacity budget drains cleanly to 0
        runtime.onTargetEventsCompleted("tgt-1", inFlightEvents);
        assertEquals(0L, runtime.getInFlightBudget().snapshot().usedBytes());
        assertEquals(0L, runtime.getInFlightBudget().snapshot().usedBatches());
    }

    @Test
    void postDebitCancellationAccountsForCancelledEventsWithoutReissuingTokens() {
        String taskId = new ObjectId().toHexString();
        Map<ThrottlePhase, ThrottlePhaseLimit> limits = new EnumMap<>(ThrottlePhase.class);
        limits.put(ThrottlePhase.FULL, ThrottlePhaseLimit.builder()
                .enabled(true)
                .eventsPerSec(1_000L)
                .bytesPerSec(10_000_000L)
                .build());
        TaskThrottlePolicyDto policy = TaskThrottlePolicyDto.builder()
                .tenantId("t1").taskKind("sync").taskId(taskId).desiredVersion(1L).phases(limits).build();

        TaskThrottleRuntime runtime = registry.openRuntime(new TaskRunKey("t1", "sync", taskId, 8L), policy, true);
        AtomicBoolean cancelled = new AtomicBoolean(false);

        // Simulate downstream enqueue rejecting due to concurrent stop after slice tokens were debited
        assertThrows(IllegalStateException.class, () -> runtime.admitSourceBatch(
                "src-1",
                "conn-src",
                ThrottlePhase.FULL,
                insertEvents(3),
                e -> "orders",
                cancelled::get,
                slice -> {
                    cancelled.set(true);
                    throw new IllegalStateException("queue closed after debit");
                }
        ));

        List<TaskThrottleTelemetrySample> samples = runtime.snapshotAndRollTelemetry();
        assertFalse(samples.isEmpty());
        assertEquals(3L, samples.get(0).getCancelledAfterDebitEvents());
        assertTrue(samples.get(0).getCancelledEstimatedBytes() > 0L);
        assertEquals(0L, runtime.getInFlightBudget().snapshot().usedBytes());
    }

    @Test
    void targetCheckpointAppendsEpochForProtectedRunAndBlocksOnceFenced() {
        ObjectId oid = new ObjectId();
        String taskId = oid.toHexString();

        TaskDto task = new TaskDto();
        task.setId(oid);
        task.setSyncType(TaskDto.SYNC_TYPE_SYNC);

        HazelcastTargetPdkBaseNode node = mock(HazelcastTargetPdkBaseNode.class);
        ClientMongoOperator mongo = mock(ClientMongoOperator.class);
        DataProcessorContext ctx = new DataProcessorContext.DataProcessorContextBuilder().withTaskDto(task).build();
        ReflectionTestUtils.setField(node, "dataProcessorContext", ctx);
        ReflectionTestUtils.setField(node, "clientMongoOperator", mongo);
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(node, "saveSnapshotLock", new Object());
        ReflectionTestUtils.setField(node, "flushOffset", new AtomicBoolean(true));
        ReflectionTestUtils.setField(node, "uploadDagService", new AtomicBoolean(false));
        SyncProgress progress = new SyncProgress();
        progress.setSyncStage("CDC");
        progress.setStreamOffset("cp-1");
        ReflectionTestUtils.setField(node, "syncProgressMap", Map.of("src,tgt", progress));
        doCallRealMethod().when(node).saveToSnapshot();

        // 1. Unregistered runtime -> exact legacy collection string preserved
        assertTrue(node.saveToSnapshot());
        ArgumentCaptor<String> colCaptor = ArgumentCaptor.forClass(String.class);
        verify(mongo, times(1)).insertOne(any(), colCaptor.capture());
        assertEquals("Task/syncProgress/" + taskId, colCaptor.getValue());

        // 2. Protected runtime opened at runEpoch=5 -> appends ?runEpoch=5&agentId=...
        TaskThrottleRuntime runtime = registry.openRuntime(new TaskRunKey("t1", "sync", taskId, 5L), null, true);
        assertTrue(node.saveToSnapshot());
        verify(mongo, times(2)).insertOne(any(), colCaptor.capture());
        assertTrue(colCaptor.getValue().contains("runEpoch=5"));
        assertTrue(colCaptor.getValue().contains("agentId=agent-it-1"));

        // 3. Stale epoch fenced via TM delta directive (authorizedRunEpoch=6) -> blocks checkpoint persistence
        AgentThrottleDeltaResponse delta = AgentThrottleDeltaResponse.builder()
                .cursor(99L)
                .sampleConfigVersion(2L)
                .cdcSampleRefreshIntervalSeconds(15)
                .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                        .taskId(taskId)
                        .authorizedRunEpoch(6L)
                        .protectedRun(true)
                        .build()))
                .build();
        registry.applyDelta(delta);

        assertTrue(runtime.isFenced());
        assertEquals(15, runtime.getInputMeter().getCdcSampleCache().getRefreshIntervalSeconds());
        assertFalse(node.saveToSnapshot());
        // No 3rd insertOne issued!
        verify(mongo, times(2)).insertOne(any(), anyString());
    }

    @Test
    void syncClientPublishesCapabilitiesReceiptsTelemetryAndStopEvidenceWithResilience() {
        String taskId = new ObjectId().toHexString();
        Map<ThrottlePhase, ThrottlePhaseLimit> limits = new EnumMap<>(ThrottlePhase.class);
        limits.put(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(500L).build());
        TaskThrottlePolicyDto policy = TaskThrottlePolicyDto.builder()
                .tenantId("t1").taskKind("sync").taskId(taskId).desiredVersion(2L).phases(limits).build();
        TaskThrottleRuntime runtime = registry.openRuntime(new TaskRunKey("t1", "sync", taskId, 11L), policy, true);
        runtime.getAggregator().activateSlot(ThrottlePhase.FULL, com.tapdata.tm.commons.throttle.ThrottleDirection.INPUT, 2L);

        ClientMongoOperator mockOp = mock(ClientMongoOperator.class);
        AgentThrottleSyncClient client = new AgentThrottleSyncClient(mockOp, registry);

        assertTrue(client.registerCapabilities());
        ArgumentCaptor<Map<String, Object>> capPayloadCaptor = ArgumentCaptor.forClass(Map.class);
        verify(mockOp).postOne(capPayloadCaptor.capture(), eq(AgentThrottleSyncClient.RESOURCE_CAPABILITIES), eq(Object.class));
        Map<String, Object> capPayload = capPayloadCaptor.getValue();
        assertNotNull(capPayload.get("publicKey"));
        assertNotNull(capPayload.get("processSessionId"));
        assertNotNull(capPayload.get("registrationSignature"));
        assertTrue(com.tapdata.tm.commons.throttle.AgentThrottleSignature.verify(
                String.valueOf(capPayload.get("publicKey")),
                com.tapdata.tm.commons.throttle.AgentThrottleSignature.capabilityPayload(
                        "agent-it-1",
                        ((Number) capPayload.get("reportedAt")).longValue(),
                        String.valueOf(capPayload.get("publicKey")),
                        String.valueOf(capPayload.get("processSessionId"))),
                String.valueOf(capPayload.get("registrationSignature"))));

        assertTrue(client.flushPendingReceipts());
        verify(mockOp).postOne(anyMap(), eq(AgentThrottleSyncClient.RESOURCE_RECEIPTS), eq(Object.class));

        assertTrue(client.flushTelemetrySamples());
        verify(mockOp).postOne(anyMap(), eq(AgentThrottleSyncClient.RESOURCE_TELEMETRY), eq(Object.class));

        // Stop produces verifiable signed evidence; TM outage keeps evidence queued for retry
        TaskThrottleStopEvidenceDto ev = registry.closeRuntime(taskId, true, "graceful test stop");
        assertNotNull(ev);
        assertEquals(11L, ev.getOldRunEpoch());
        assertEquals("agent-it-1", ev.getOldAgentId());
        assertTrue(ev.isWriteSettled());
        assertNotNull(ev.getAgentSignature());
        assertTrue(com.tapdata.tm.commons.throttle.AgentThrottleSignature.verify(
                registry.getAgentPublicKeyBase64(),
                com.tapdata.tm.commons.throttle.AgentThrottleSignature.stopEvidencePayload(ev),
                ev.getAgentSignature()));

        doThrow(new RuntimeException("TM down")).when(mockOp)
                .postOne(anyMap(), eq(AgentThrottleSyncClient.RESOURCE_STOP_EVIDENCE), eq(Object.class));
        assertFalse(client.reportStopEvidence(ev));
        assertEquals(1, registry.drainPendingStopEvidences().size());
    }

    @Test
    void syncCycleAutoRegistersCapabilitiesReportsSampleVersionUpdatesAndLazyOpensRunningTasks() {
        String runningTaskId = new ObjectId().toHexString();
        ClientMongoOperator mockOp = mock(ClientMongoOperator.class);
        AgentThrottleSyncClient client = new AgentThrottleSyncClient(mockOp, registry);

        registry.registerRunningTask(runningTaskId, "t1", "migrate");
        assertNull(registry.getActive(runningTaskId));

        Map<ThrottlePhase, ThrottlePhaseLimit> cdcLimits = new EnumMap<>(ThrottlePhase.class);
        cdcLimits.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(50L).build());
        TaskThrottlePolicyDto hotPolicy = TaskThrottlePolicyDto.builder()
                .tenantId("t1").taskKind("migrate").taskId(runningTaskId).desiredVersion(1L).phases(cdcLimits).build();
        AgentThrottleDeltaResponse deltaWithSampleAndHotPolicy = AgentThrottleDeltaResponse.builder()
                .cursor(120L)
                .sampleConfigVersion(5L)
                .cdcSampleRefreshIntervalSeconds(15)
                .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                        .tenantId("t1")
                        .taskKind("migrate")
                        .taskId(runningTaskId)
                        .authorizedRunEpoch(0L)
                        .protectedRun(false)
                        .policy(hotPolicy)
                        .build()))
                .build();
        when(mockOp.findOne(anyMap(), eq(AgentThrottleSyncClient.RESOURCE_DELTA), eq(AgentThrottleDeltaResponse.class)))
                .thenReturn(deltaWithSampleAndHotPolicy)
                .thenReturn(AgentThrottleDeltaResponse.builder().cursor(120L).sampleConfigVersion(5L).cdcSampleRefreshIntervalSeconds(15).build());

        // Cycle 1: scheduledSyncCycle auto-registers capabilities once, then re-registers once after sampleConfigVersion advances
        client.scheduledSyncCycle();
        verify(mockOp, times(2)).postOne(anyMap(), eq(AgentThrottleSyncClient.RESOURCE_CAPABILITIES), eq(Object.class));
        verify(mockOp, times(1)).postOne(anyMap(), eq(AgentThrottleSyncClient.RESOURCE_RECEIPTS), eq(Object.class));
        TaskThrottleRuntime lazyOpened = registry.getActive(runningTaskId);
        assertNotNull(lazyOpened);
        assertEquals(15, lazyOpened.getInputMeter().getCdcSampleCache().getRefreshIntervalSeconds());

        // Cycle 2 within 60s refresh window with unchanged sample version: no redundant capabilities POST
        client.scheduledSyncCycle();
        verify(mockOp, times(2)).postOne(anyMap(), eq(AgentThrottleSyncClient.RESOURCE_CAPABILITIES), eq(Object.class));

        registry.unregisterRunningTask(runningTaskId);
    }

    @Test
    void schedulerTenantResolutionFallbackAndAggregatorRegistryLifecycle() {
        TaskDto onlyUserId = new TaskDto();
        onlyUserId.setUserId("user-uid-1");
        assertEquals("user-uid-1", TapdataTaskScheduler.resolveThrottleTenantId(onlyUserId, null));

        TaskDto withCustomId = new TaskDto();
        withCustomId.setCustomId("custom-1");
        withCustomId.setUserId("user-uid-1");
        assertEquals("custom-1", TapdataTaskScheduler.resolveThrottleTenantId(withCustomId, null));

        TaskThrottlePolicyDto withPolicyTenant = TaskThrottlePolicyDto.builder().tenantId("policy-tenant-1").build();
        assertEquals("policy-tenant-1", TapdataTaskScheduler.resolveThrottleTenantId(withCustomId, withPolicyTenant));
        assertEquals("", TapdataTaskScheduler.resolveThrottleTenantId(null, null));

        String taskId = new ObjectId().toHexString();
        TaskThrottleRuntime runtime = registry.openRuntime(new TaskRunKey("user-uid-1", "migrate", taskId, 1L), null, true);
        assertSame(runtime.getAggregator(), ThrottleAggregatorRegistry.get(taskId));
        registry.closeRuntime(taskId, true, "done");
        assertNull(ThrottleAggregatorRegistry.get(taskId));
    }

    @Test
    void syncClientHandlesMissingOperatorUnknownAgentAndControlPlaneErrorsGracefully() {
        AgentThrottleSyncClient noOpClient = new AgentThrottleSyncClient(null, null);
        assertFalse(noOpClient.ensureCapabilitiesRegistered(true));
        assertFalse(noOpClient.registerCapabilities());
        assertFalse(noOpClient.pullDeltaAndApply());
        assertFalse(noOpClient.flushPendingReceipts());
        assertFalse(noOpClient.flushTelemetrySamples());
        assertTrue(noOpClient.reportStopEvidence(null));
        noOpClient.flushPendingStopEvidences();

        TaskThrottleStopEvidenceDto ev = TaskThrottleStopEvidenceDto.builder()
                .tenantId("t1").taskKind("migrate").taskId("task-x").oldRunEpoch(1L).build();
        TaskThrottleRuntimeRegistry prev = TaskThrottleRuntimeRegistry.getInstance();
        try {
            TaskThrottleRuntimeRegistry temp = new TaskThrottleRuntimeRegistry();
            TaskThrottleRuntimeRegistry.setInstanceForTest(temp);
            assertSame(temp, TaskThrottleRuntimeRegistry.getInstance());

            AgentThrottleSyncClient tempNoOp = new AgentThrottleSyncClient(null, temp);
            assertFalse(tempNoOp.ensureCapabilitiesRegistered(true));
            assertFalse(tempNoOp.registerCapabilities());
            assertFalse(tempNoOp.reportStopEvidence(ev));
            assertEquals(1, temp.drainPendingStopEvidences().size());

            ClientMongoOperator failingOp = mock(ClientMongoOperator.class);
            when(failingOp.findOne(anyMap(), eq(AgentThrottleSyncClient.RESOURCE_DELTA), eq(AgentThrottleDeltaResponse.class)))
                    .thenThrow(new RuntimeException("delta timeout"));
            doThrow(new RuntimeException("post failed")).when(failingOp).postOne(anyMap(), anyString(), eq(Object.class));

            temp.setAgentId("agent-err-1");
            TaskThrottlePolicyDto p = TaskThrottlePolicyDto.builder()
                    .tenantId("t1").taskKind("migrate").taskId("task-y").desiredVersion(1L).build();
            TaskThrottleRuntime rt = temp.openRuntime(new TaskRunKey("t1", "migrate", "task-y", 1L), p, true);
            rt.getAggregator().activateSlot(ThrottlePhase.FULL, com.tapdata.tm.commons.throttle.ThrottleDirection.INPUT, 1L);

            AgentThrottleSyncClient errClient = new AgentThrottleSyncClient(failingOp, temp);
            assertFalse(errClient.registerCapabilities());
            assertFalse(errClient.pullDeltaAndApply());
            assertFalse(errClient.flushPendingReceipts());
            assertFalse(errClient.flushTelemetrySamples());
            TaskThrottleRuntimeRegistry.setInstanceForTest(null);
            assertNotNull(TaskThrottleRuntimeRegistry.getInstance());
        } finally {
            TaskThrottleRuntimeRegistry.setInstanceForTest(prev);
        }
    }

    @Test
    void stopEvidenceDropsPermanentRejectionsAndCapsTransientRetries() {
        ClientMongoOperator mockOp = mock(ClientMongoOperator.class);
        AgentThrottleSyncClient client = new AgentThrottleSyncClient(mockOp, registry);

        TaskThrottleStopEvidenceDto staleEv = TaskThrottleStopEvidenceDto.builder()
                .tenantId("t1").taskKind("migrate").taskId("deleted-task")
                .oldRunEpoch(1L).evidenceRef("ev-stale-1").build();
        doThrow(new RuntimeException("STALE_RUN_EPOCH: No protected throttle run"))
                .when(mockOp).postOne(anyMap(), eq(AgentThrottleSyncClient.RESOURCE_STOP_EVIDENCE), eq(Object.class));
        registry.requeueStopEvidence(staleEv);
        client.flushPendingStopEvidences();
        assertTrue(registry.drainPendingStopEvidences().isEmpty());

        TaskThrottleStopEvidenceDto flakyEv = TaskThrottleStopEvidenceDto.builder()
                .tenantId("t1").taskKind("migrate").taskId("flaky-task")
                .oldRunEpoch(2L).evidenceRef("ev-flaky-1").build();
        doThrow(new RuntimeException("connection reset"))
                .when(mockOp).postOne(anyMap(), eq(AgentThrottleSyncClient.RESOURCE_STOP_EVIDENCE), eq(Object.class));
        for (int i = 1; i <= AgentThrottleSyncClient.MAX_STOP_EVIDENCE_RETRIES + 2; i++) {
            assertFalse(client.reportStopEvidence(flakyEv));
            List<TaskThrottleStopEvidenceDto> queued = registry.drainPendingStopEvidences();
            assertEquals(1, queued.size(), "Transient failures must not drop stop evidence on attempt " + i);
            assertEquals("ev-flaky-1", queued.get(0).getEvidenceRef());
            registry.requeueStopEvidence(queued.get(0));
        }

        // Newer epoch supersedes older epoch for same taskId, while stale epoch cannot overwrite newer epoch
        TaskThrottleStopEvidenceDto olderForFlaky = TaskThrottleStopEvidenceDto.builder()
                .tenantId("t1").taskKind("migrate").taskId("flaky-task")
                .oldRunEpoch(1L).evidenceRef("ev-flaky-old").build();
        registry.requeueStopEvidence(olderForFlaky);
        List<TaskThrottleStopEvidenceDto> kept = registry.drainPendingStopEvidences();
        assertEquals(1, kept.size());
        assertEquals(2L, kept.get(0).getOldRunEpoch());
        registry.requeueStopEvidence(kept.get(0));

        // Once control-plane connectivity recovers, queued stop evidence succeeds and drains cleanly
        doReturn(Map.of("ok", true))
                .when(mockOp).postOne(anyMap(), eq(AgentThrottleSyncClient.RESOURCE_STOP_EVIDENCE), eq(Object.class));
        client.flushPendingStopEvidences();
        assertTrue(registry.drainPendingStopEvidences().isEmpty());
    }

    @Test
    void cdcUnknownBytesSampleBoundsResampleRetriesAndDegradesGracefullyWithoutSpinning() throws Exception {
        String taskId = new ObjectId().toHexString();
        Map<ThrottlePhase, ThrottlePhaseLimit> limits = new EnumMap<>(ThrottlePhase.class);
        limits.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder()
                .enabled(true)
                .bytesPerSec(50_000_000L) // bytes-only, no QPS
                .build());
        limits.put(ThrottlePhase.FULL, ThrottlePhaseLimit.builder()
                .enabled(true)
                .bytesPerSec(50_000_000L)
                .build());
        TaskThrottlePolicyDto policy = TaskThrottlePolicyDto.builder()
                .tenantId("t1").taskKind("sync").taskId(taskId).desiredVersion(1L).phases(limits).build();
        TaskThrottleRuntime runtime = registry.openRuntime(new TaskRunKey("t1", "sync", taskId, 1L), policy, true);

        // Build CDC batch spanning 6 tables (> coldStartSamplesPerBatch=4): initial estimate is null,
        // bounded retry must re-meter remaining groups and admit cleanly without permanent deadlock!
        List<TapRecordEvent> multiTableCdc = new ArrayList<>();
        for (int t = 0; t < 6; t++) {
            multiTableCdc.add(TapInsertRecordEvent.create().init().table("tbl_" + t).after(Map.of("id", t, "v", "payload-" + t)));
        }
        List<TapRecordEvent> admitted = new ArrayList<>();
        TaskThrottleRuntime.AdmitOutcome cdcOutcome = runtime.admitSourceBatch(
                "src-1", "conn-1", ThrottlePhase.CDC, multiTableCdc,
                e -> ((TapRecordEvent) e).getTableId(), () -> false, slice -> admitted.addAll(slice.events()));
        assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED, cdcOutcome);
        assertEquals(6, admitted.size());

        // Cyclic payload causes FULL MeterBudgetExceededException (estimatedBytes=null) -> must degrade and pass instead of spinning
        Map<String, Object> cyclic = new java.util.HashMap<>();
        cyclic.put("self", cyclic);
        List<TapRecordEvent> cyclicFull = List.of(TapInsertRecordEvent.create().init().table("cyclic_tbl").after(cyclic));
        List<TapRecordEvent> fullAdmitted = new ArrayList<>();
        TaskThrottleRuntime.AdmitOutcome fullOutcome = runtime.admitSourceBatch(
                "src-1", "conn-1", ThrottlePhase.FULL, cyclicFull,
                e -> "cyclic_tbl", () -> false, slice -> fullAdmitted.addAll(slice.events()));
        assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED, fullOutcome);
        assertEquals(1, fullAdmitted.size());
    }

    @Test
    void skewedBatchSubslicesDynamicallyAndLazyZeroEpochRuntimePreservesCheckpointAndReceiptsRequeue() throws Exception {
        String taskId = new ObjectId().toHexString();
        Map<ThrottlePhase, ThrottlePhaseLimit> limits = new EnumMap<>(ThrottlePhase.class);
        limits.put(ThrottlePhase.FULL, ThrottlePhaseLimit.builder()
                .enabled(true)
                .bytesPerSec(50_000L) // normalBurst=50KB, maxAtomic=250KB
                .build());
        TaskThrottlePolicyDto policy = TaskThrottlePolicyDto.builder()
                .tenantId("t1").taskKind("sync").taskId(taskId).desiredVersion(1L).phases(limits).build();
        TaskThrottleRuntime runtime = registry.openRuntime(new TaskRunKey("t1", "sync", taskId, 2L), policy, true);

        // Skewed batch: 40 tiny 20B events + 4 large ~4KB events (single slice average could exceed 1s burst if unsplit)
        List<TapRecordEvent> skewed = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            skewed.add(TapInsertRecordEvent.create().init().table("t").after(Map.of("i", i)));
        }
        String bigVal = "x".repeat(4_000);
        for (int i = 0; i < 4; i++) {
            skewed.add(TapInsertRecordEvent.create().init().table("t").after(Map.of("i", 100 + i, "big", bigVal)));
        }
        List<TapRecordEvent> passed = new ArrayList<>();
        TaskThrottleRuntime.AdmitOutcome outcome = runtime.admitSourceBatch(
                "src-1", "conn-1", ThrottlePhase.FULL, skewed, e -> "t", () -> false,
                slice -> passed.addAll(slice.events()));
        assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED, outcome);
        assertEquals(44, passed.size());

        // Lazy runtime opened with authorizedRunEpoch=0 MUST NOT mark protectedRun or attach ?runEpoch=0
        String lazyTaskId = new ObjectId().toHexString();
        registry.registerRunningTask(lazyTaskId, "t1", "migrate");
        AgentThrottleDeltaResponse delta = AgentThrottleDeltaResponse.builder()
                .cursor(50L)
                .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                        .tenantId("t1").taskKind("migrate").taskId(lazyTaskId).authorizedRunEpoch(0L).protectedRun(false)
                        .policy(policy).build()))
                .build();
        registry.applyDelta(delta);
        TaskThrottleRuntime lazyRt = registry.getActive(lazyTaskId);
        assertNotNull(lazyRt);
        assertFalse(lazyRt.isProtectedRun());
        assertEquals("Task/syncProgress/" + lazyTaskId,
                lazyRt.buildSyncProgressResource("Task/syncProgress/" + lazyTaskId, "agent-it-1"));

        // Receipt POST failure MUST requeue receipts so next cycle delivers them cleanly
        ClientMongoOperator mockOp = mock(ClientMongoOperator.class);
        AgentThrottleSyncClient syncClient = new AgentThrottleSyncClient(mockOp, registry);
        doThrow(new RuntimeException("transient outage"))
                .when(mockOp).postOne(anyMap(), eq(AgentThrottleSyncClient.RESOURCE_RECEIPTS), eq(Object.class));
        assertFalse(syncClient.flushPendingReceipts());
        List<TaskThrottleApplyReceipt> pendingAfterFail = registry.drainPendingReceipts();
        assertFalse(pendingAfterFail.isEmpty());
        registry.requeueReceipts(pendingAfterFail);
        doReturn(Map.of()).when(mockOp).postOne(anyMap(), eq(AgentThrottleSyncClient.RESOURCE_RECEIPTS), eq(Object.class));
        assertTrue(syncClient.flushPendingReceipts());
    }

    @Test
    void applyDeltaHoldsCursorOnFailureAndSchedulerWiresDagTopologyCorrectly() {
        String taskId = new ObjectId().toHexString();
        TaskThrottleRuntime runtime = registry.openRuntime(new TaskRunKey("t1", "sync", taskId, 3L), null, true);

        // Failing directive leaves lastDeltaCursor unchanged; successful pass advances cursor
        registry.applyDelta(AgentThrottleDeltaResponse.builder()
                .cursor(200L)
                .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                        .taskId(taskId)
                        .authorizedRunEpoch(3L)
                        .policy(null)
                        .build()))
                .build());
        assertEquals(200L, registry.getLastDeltaCursor());

        TaskThrottleRuntime spyRuntime = spy(runtime);
        registry.unregisterRunningTask(taskId);
        @SuppressWarnings("unchecked")
        java.util.concurrent.ConcurrentHashMap<String, TaskThrottleRuntime> map =
                (java.util.concurrent.ConcurrentHashMap<String, TaskThrottleRuntime>) ReflectionTestUtils.getField(registry, "activeRuntimes");
        map.put(taskId, spyRuntime);
        doThrow(new RuntimeException("simulated apply failure")).when(spyRuntime).applyPolicy(any(), any(), any());

        TaskThrottlePolicyDto p = TaskThrottlePolicyDto.builder().taskId(taskId).desiredVersion(2L).build();
        registry.applyDelta(AgentThrottleDeltaResponse.builder()
                .cursor(300L)
                .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                        .taskId(taskId).authorizedRunEpoch(3L).policy(p).build()))
                .build());
        assertEquals(200L, registry.getLastDeltaCursor()); // Held at 200 on error!

        // DAG topology extraction separates independent branches for WriteBackpressureSignal
        TableNode s1 = new TableNode();
        s1.setId("src-1");
        TableNode s2 = new TableNode();
        s2.setId("src-2");
        TableNode t1 = new TableNode();
        t1.setId("tgt-1");
        TableNode t2 = new TableNode();
        t2.setId("tgt-2");
        List<Node> nodes = List.of(s1, s2, t1, t2);
        List<Edge> edges = List.of(new Edge("src-1", "tgt-1"), new Edge("src-2", "tgt-2"));
        DAG dag = DAG.build(new com.tapdata.tm.commons.task.dto.Dag(edges, nodes));
        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId());
        taskDto.setDag(dag);
        Map<String, java.util.Set<String>> topology = TapdataTaskScheduler.extractSourceToTargetTopology(taskDto);
        assertEquals(java.util.Set.of("tgt-1"), topology.get("src-1"));
        assertEquals(java.util.Set.of("tgt-2"), topology.get("src-2"));

        runtime.registerTopology(topology);
        runtime.getBackpressureSignal().markTargetWaiting("tgt-1", WaitReason.RATE_WAIT);
        assertTrue(runtime.getBackpressureSignal().shouldPauseSourcePull("src-1"));
        assertFalse(runtime.getBackpressureSignal().shouldPauseSourcePull("src-2"));
    }

    private static final class TestClock implements MonotonicClock {
        private final AtomicLong monoNanos = new AtomicLong(1_000_000_000L);
        private final AtomicLong utcMillis = new AtomicLong(1_700_000_000_000L);

        void advanceMillis(long ms) {
            monoNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(ms));
            utcMillis.addAndGet(ms);
        }

        @Override
        public long nanoTime() {
            return monoNanos.get();
        }

        @Override
        public long currentTimeMillis() {
            return utcMillis.get();
        }
    }

    @Test
    void disabledPhaseBypassesBudgetWhileEnabledLargeBatchSplitsAndSingleOversizedUnitClampsWithoutFailing() {
        TestClock vClock = new TestClock();
        AgentMemoryBudgetPool pool = new AgentMemoryBudgetPool(8_192L, 1_000L, 1_000L, 512L, vClock);
        TaskRunKey key = new TaskRunKey("t1", "sync", "task-hard-budget", 1L);
        TaskThrottleRuntime runtime = new TaskThrottleRuntime(key, pool, vClock, true,
                4_096L, 500L, 500L, 512L);

        // Policy enables CDC only: disabled FULL phase bypasses InFlightBudget and slicing completely
        EnumMap<ThrottlePhase, ThrottlePhaseLimit> cdcOnlyPhases = new EnumMap<>(ThrottlePhase.class);
        cdcOnlyPhases.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(1_000L).build());
        runtime.applyPolicy(TaskThrottlePolicyDto.builder().taskId("task-hard-budget").desiredVersion(1L).phases(cdcOnlyPhases).build(), "agent-1", null);

        List<TapRecordEvent> bigFullBatch = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            TapInsertRecordEvent ev = TapInsertRecordEvent.create().init().table("orders")
                    .after(Map.of("id", i, "payload", "x".repeat(450)));
            ev.setTime(System.currentTimeMillis());
            bigFullBatch.add(ev);
        }

        AtomicInteger bypassedEvents = new AtomicInteger();
        AtomicInteger bypassedSlices = new AtomicInteger();
        TaskThrottleRuntime.AdmitOutcome bypassOutcome = runtime.admitSourceBatch(
                "src-1", "ep-1", ThrottlePhase.FULL, bigFullBatch,
                e -> ((TapRecordEvent) e).getTableId(), () -> false,
                slice -> {
                    bypassedSlices.incrementAndGet();
                    bypassedEvents.addAndGet(slice.events().size());
                    assertNull(slice.lease(), "Disabled FULL phase must bypass InFlightBudget without allocating a lease");
                });
        assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED, bypassOutcome);
        assertEquals(20, bypassedEvents.get());
        assertEquals(1, bypassedSlices.get(), "Disabled FULL phase must pass through unsplit");

        // Once FULL throttling is enabled, oversized batch splits into budget-safe slices and single huge event clamps cleanly
        EnumMap<ThrottlePhase, ThrottlePhaseLimit> fullEnabledPhases = new EnumMap<>(ThrottlePhase.class);
        fullEnabledPhases.put(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(10_000L).build());
        fullEnabledPhases.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(1_000L).build());
        runtime.applyPolicy(TaskThrottlePolicyDto.builder().taskId("task-hard-budget").desiredVersion(2L).phases(fullEnabledPhases).build(), "agent-1", null);
        vClock.advanceMillis(1_000L);

        AtomicInteger admittedEvents = new AtomicInteger();
        AtomicInteger sliceCount = new AtomicInteger();
        TaskThrottleRuntime.AdmitOutcome batchOutcome = runtime.admitSourceBatch(
                "src-1", "ep-1", ThrottlePhase.FULL, bigFullBatch,
                e -> ((TapRecordEvent) e).getTableId(), () -> false,
                slice -> {
                    sliceCount.incrementAndGet();
                    admittedEvents.addAndGet(slice.events().size());
                    assertNotNull(slice.lease());
                    slice.lease().release(slice.lease().getHolderVersion());
                });
        assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED, batchOutcome);
        assertEquals(20, admittedEvents.get());
        assertTrue(sliceCount.get() > 1, "Oversized throttled FULL batch should be forced into multiple budget-safe slices");

        // Single huge event exceeding hard budget must clamp and still admit cleanly without throwing
        TapInsertRecordEvent singleHuge = TapInsertRecordEvent.create().init().table("orders")
                .after(Map.of("id", 999, "payload", "z".repeat(8_000)));
        singleHuge.setTime(System.currentTimeMillis());
        AtomicInteger hugeCount = new AtomicInteger();
        TaskThrottleRuntime.AdmitOutcome singleOutcome = runtime.admitSourceBatch(
                "src-1", "ep-1", ThrottlePhase.FULL, List.of(singleHuge),
                e -> ((TapRecordEvent) e).getTableId(), () -> false,
                slice -> {
                    hugeCount.addAndGet(slice.events().size());
                    assertNotNull(slice.lease());
                    slice.lease().release(slice.lease().getHolderVersion());
                });
        assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED, singleOutcome);
        assertEquals(1, hugeCount.get());
    }

    @Test
    void indivisibleUnitsExceedingFiveSecondAtomicCapWaitAndAdmitViaOverdraft() throws Exception {
        TestClock vClock = new TestClock();
        AgentMemoryBudgetPool pool = new AgentMemoryBudgetPool(64L * 1024L * 1024L, 1_000_000L, 10_000L, 0L, vClock);
        TaskRunKey key = new TaskRunKey("t1", "sync", "task-atomic-pass", 2L);
        TaskThrottleRuntime runtime = new TaskThrottleRuntime(key, pool, vClock, true);

        // Configure tight CDC limits: bytesPerSec = 1_000 (5s maxAtomic = 5_000B), eventsPerSec = 100 (5s maxAtomic = 500)
        EnumMap<ThrottlePhase, ThrottlePhaseLimit> phases = new EnumMap<>(ThrottlePhase.class);
        phases.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).bytesPerSec(1_000L).eventsPerSec(100L).build());
        runtime.applyPolicy(TaskThrottlePolicyDto.builder().taskId("task-atomic-pass").desiredVersion(1L).phases(phases).build(), "agent-1", null);

        AtomicBoolean keepAdvancing = new AtomicBoolean(true);
        Thread clockDriver = new Thread(() -> {
            while (keepAdvancing.get()) {
                vClock.advanceMillis(200L);
                runtime.getController().applyPolicy(
                        TaskThrottlePolicyDto.builder().taskId("task-atomic-pass").desiredVersion(1L).phases(phases).build(),
                        "agent-1", null);
                try {
                    Thread.sleep(5L);
                } catch (InterruptedException ignored) {
                    break;
                }
            }
        });
        clockDriver.setDaemon(true);
        clockDriver.start();
        try {
            // Single CDC record ~7KB > 5KB atomic limit: cannot split, must admit cleanly via overdraft instead of failing
            TapInsertRecordEvent singleBigCdc = TapInsertRecordEvent.create().init().table("orders")
                    .after(Map.of("id", 1, "blob", "a".repeat(7_000)));
            singleBigCdc.setTime(vClock.currentTimeMillis());
            AtomicInteger admitted = new AtomicInteger();
            TaskThrottleRuntime.AdmitOutcome inOutcome = runtime.admitSourceBatch(
                    "src-1", "ep-1", ThrottlePhase.CDC, List.of(singleBigCdc),
                    e -> ((TapRecordEvent) e).getTableId(), () -> false,
                    slice -> {
                        admitted.addAndGet(slice.events().size());
                        slice.lease().release(slice.lease().getHolderVersion());
                    });
            assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED, inOutcome);
            assertEquals(1, admitted.get());

            // Output retry batch (splittable=false) with 600 events > 500 QPS atomic limit: must succeed via overdraft
            List<TapRecordEvent> retryChunk = insertEvents(600);
            AtomicInteger written = new AtomicInteger();
            runtime.executeTargetWriteChunked(
                    "tgt-1", "ep-2", ThrottlePhase.CDC, retryChunk,
                    e -> ((TapRecordEvent) e).getTableId(), false, () -> false,
                    chunk -> written.addAndGet(chunk.size()));
            assertEquals(600, written.get());
        } finally {
            keepAdvancing.set(false);
            clockDriver.join(2_000L);
        }
    }

    @Test
    void targetWriteClearOnSkipAndTtlExpirationAndStopVsFenceBehavior() throws Exception {
        TestClock vClock = new TestClock();
        WriteBackpressureSignal signal = new WriteBackpressureSignal(null, vClock, TimeUnit.SECONDS.toNanos(10L));
        signal.registerDependency("src-1", "tgt-1");
        signal.markTargetWaiting("tgt-1", WaitReason.WRITE_IO_WAIT);
        assertTrue(signal.shouldPauseSourcePull("src-1"));

        // Explicit clear on skipErrorTable clears immediately
        signal.clearTargetWaiting("tgt-1");
        assertFalse(signal.shouldPauseSourcePull("src-1"));

        // Without explicit clear, TTL expires WRITE_IO_WAIT after 10s
        signal.markTargetWaiting("tgt-1", WaitReason.WRITE_IO_WAIT);
        vClock.advanceMillis(9_500L);
        assertTrue(signal.shouldPauseSourcePull("src-1"));
        vClock.advanceMillis(1_000L);
        assertFalse(signal.shouldPauseSourcePull("src-1"));

        // Cancelled/stopped target write throws ThrottleWriteCancelledException without calling writer so offset will not advance
        TaskRunKey key = new TaskRunKey("t1", "sync", "task-stop-vs-fence", 3L);
        TaskThrottleRuntime runtime = new TaskThrottleRuntime(key, registry.getAgentMemoryPool(), vClock, true);
        EnumMap<ThrottlePhase, ThrottlePhaseLimit> phases = new EnumMap<>(ThrottlePhase.class);
        phases.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(1L).build());
        runtime.applyPolicy(TaskThrottlePolicyDto.builder().taskId("task-stop-vs-fence").desiredVersion(1L).phases(phases).build(), "agent-1", null);

        AtomicBoolean writerCalled = new AtomicBoolean(false);
        assertThrows(TaskThrottleRuntime.ThrottleWriteCancelledException.class, () -> runtime.executeTargetWriteChunked(
                "tgt-1", "ep-2", ThrottlePhase.CDC, insertEvents(2),
                e -> ((TapRecordEvent) e).getTableId(), true, () -> true,
                chunk -> writerCalled.set(true)));
        assertFalse(writerCalled.get());

        // Fenced runtime explicitly fails target write with ThrottleRunFencedException and surfaces fenced source outcome
        runtime.markFenced("displaced by epoch 4");
        assertThrows(TaskThrottleRuntime.ThrottleRunFencedException.class, () -> runtime.executeTargetWriteChunked(
                "tgt-1", "ep-2", ThrottlePhase.CDC, insertEvents(2),
                e -> ((TapRecordEvent) e).getTableId(), true, () -> false,
                chunk -> writerCalled.set(true)));
        assertFalse(writerCalled.get());

        TaskThrottleRuntime.AdmitOutcome srcOutcome = runtime.admitSourceBatch(
                "src-1", "ep-1", ThrottlePhase.CDC, insertEvents(2),
                e -> ((TapRecordEvent) e).getTableId(), () -> false, slice -> {});
        assertEquals(TaskThrottleRuntime.AdmitOutcome.FENCED_OR_STOPPED, srcOutcome);
        assertTrue(runtime.isFenced());
        assertTrue(runtime.buildFencedException("Source CDC read").getMessage().contains("displaced by epoch 4"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void telemetryFlushFailureRequeuesBoundedSamplesAndMergesOnNextSync() {
        ClientMongoOperator operator = mock(ClientMongoOperator.class);
        AgentThrottleSyncClient client = new AgentThrottleSyncClient(operator, registry);

        TaskThrottleTelemetrySample s1 = TaskThrottleTelemetrySample.builder()
                .runEpoch(1L).sampleSeq(1L).phase(ThrottlePhase.CDC).direction(ThrottleDirection.INPUT).admittedEvents(10L).build();
        TaskThrottleTelemetrySample s2 = TaskThrottleTelemetrySample.builder()
                .runEpoch(1L).sampleSeq(2L).phase(ThrottlePhase.CDC).direction(ThrottleDirection.INPUT).admittedEvents(20L).build();
        registry.requeueTelemetry(Map.of("task-t1", List.of(s1)));

        when(operator.postOne(any(), eq(AgentThrottleSyncClient.RESOURCE_TELEMETRY), eq(Object.class)))
                .thenThrow(new RuntimeException("TM temporary down"))
                .thenReturn(Map.of("ok", true));

        assertFalse(client.flushTelemetrySamples());
        registry.requeueTelemetry(Map.of("task-t1", List.of(s2)));
        assertTrue(client.flushTelemetrySamples());

        ArgumentCaptor<Map<String, Object>> cap = ArgumentCaptor.forClass(Map.class);
        verify(operator, times(2)).postOne(cap.capture(), eq(AgentThrottleSyncClient.RESOURCE_TELEMETRY), eq(Object.class));
        Map<String, List<?>> uploadedSecond = (Map<String, List<?>>) cap.getAllValues().get(1).get("samplesByTask");
        assertEquals(2, uploadedSecond.get("task-t1").size());

        // Bounded queue drops oldest entries beyond MAX_PENDING_TELEMETRY_SAMPLES_PER_TASK (60)
        List<TaskThrottleTelemetrySample> overflow = new ArrayList<>();
        for (long seq = 1L; seq <= 75L; seq++) {
            overflow.add(TaskThrottleTelemetrySample.builder()
                    .runEpoch(1L).sampleSeq(seq).phase(ThrottlePhase.CDC).direction(ThrottleDirection.OUTPUT).build());
        }
        registry.requeueTelemetry(Map.of("task-overflow", overflow));
        Map<String, List<TaskThrottleTelemetrySample>> drained = registry.snapshotTelemetryAll();
        assertEquals(TaskThrottleRuntimeRegistry.MAX_PENDING_TELEMETRY_SAMPLES_PER_TASK, drained.get("task-overflow").size());
        assertEquals(16L, drained.get("task-overflow").get(0).getSampleSeq());
        assertEquals(75L, drained.get("task-overflow").get(59).getSampleSeq());
    }

    @Test
    void fencedCheckpointBlocksSourceFlushOffsetAndMongoWrite() throws Throwable {
        ObjectId oid = new ObjectId();
        String taskId = oid.toHexString();
        TaskDto task = new TaskDto();
        task.setId(oid);
        task.setSyncType(TaskDto.SYNC_TYPE_SYNC);

        FlushOffsetFunction flushOffsetFn = mock(FlushOffsetFunction.class);
        ConnectorFunctions connectorFunctions = mock(ConnectorFunctions.class);
        when(connectorFunctions.getFlushOffsetFunction()).thenReturn(flushOffsetFn);
        ConnectorNode sourceConnectorNode = mock(ConnectorNode.class);
        when(sourceConnectorNode.getConnectorFunctions()).thenReturn(connectorFunctions);

        HazelcastTargetPdkBaseNode node = mock(HazelcastTargetPdkBaseNode.class);
        ClientMongoOperator mongo = mock(ClientMongoOperator.class);
        DataProcessorContext ctx = new DataProcessorContext.DataProcessorContextBuilder().withTaskDto(task).build();
        ReflectionTestUtils.setField(node, "dataProcessorContext", ctx);
        ReflectionTestUtils.setField(node, "clientMongoOperator", mongo);
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(node, "saveSnapshotLock", new Object());
        ReflectionTestUtils.setField(node, "flushOffset", new AtomicBoolean(true));
        ReflectionTestUtils.setField(node, "uploadDagService", new AtomicBoolean(false));
        ReflectionTestUtils.setField(node, "sourceConnectorNodeMap", Map.of("src", sourceConnectorNode));

        SyncProgress progress = new SyncProgress();
        progress.setSyncStage("CDC");
        progress.setStreamOffsetObj(Map.of("seq", 10L));
        ReflectionTestUtils.setField(node, "syncProgressMap", Map.of("src,tgt", progress));
        doCallRealMethod().when(node).saveToSnapshot();

        TaskThrottleRuntime runtime = registry.openRuntime(new TaskRunKey("t1", "sync", taskId, 1L), null, true);
        runtime.markFenced("fenced before flushOffset");

        assertFalse(node.saveToSnapshot());
        verify(flushOffsetFn, never()).flushOffset(any(), any());
        verify(mongo, never()).insertOne(any(), anyString());
    }

    @Test
    void clearTargetWaitingPreservesSharedOutputWaitWhileAnotherTargetWaitsAndDispatchCancelDoesNotCountAdmitted() {
        String taskId = new ObjectId().toHexString();
        TaskThrottleRuntime runtime = registry.openRuntime(new TaskRunKey("t1", "sync", taskId, 1L), null, true);

        runtime.getAggregator().activateSlot(ThrottlePhase.FULL, ThrottleDirection.OUTPUT, 1L);
        runtime.getBackpressureSignal().markTargetWaiting("tgt-B", WaitReason.WRITE_IO_WAIT);
        runtime.getAggregator().updateWaitState(
                ThrottlePhase.FULL,
                ThrottleDirection.OUTPUT,
                WaitReason.WRITE_IO_WAIT,
                java.util.EnumSet.noneOf(com.tapdata.tm.commons.throttle.ThrottleDimension.class),
                0.0d,
                com.tapdata.tm.commons.throttle.LogPositionStatus.NORMAL);

        // Skipping an error on tgt-A must NOT wipe out tgt-B's active OUTPUT wait
        runtime.clearTargetWaiting("tgt-A", ThrottlePhase.FULL);
        List<TaskThrottleTelemetrySample> midSamples = runtime.snapshotAndRollTelemetry();
        TaskThrottleTelemetrySample midOut = midSamples.stream()
                .filter(s -> s.getPhase() == ThrottlePhase.FULL && s.getDirection() == ThrottleDirection.OUTPUT)
                .findFirst().orElseThrow();
        assertEquals(WaitReason.WRITE_IO_WAIT, midOut.getWaitReason());

        // Clearing the last waiting target updates live waitReason to NONE immediately,
        // and the next rolled window reports NONE once the prior partial-window WRITE_IO_WAIT rolls off.
        runtime.clearTargetWaiting("tgt-B", ThrottlePhase.FULL);
        assertEquals(WaitReason.NONE.code(), runtime.getAggregator().latestNumericMetrics()
                .get(com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_THROTTLE_WAIT_REASON_CODE).intValue());
        runtime.snapshotAndRollTelemetry();
        List<TaskThrottleTelemetrySample> afterClearSamples = runtime.snapshotAndRollTelemetry();
        TaskThrottleTelemetrySample clearedOut = afterClearSamples.stream()
                .filter(s -> s.getPhase() == ThrottlePhase.FULL && s.getDirection() == ThrottleDirection.OUTPUT)
                .findFirst().orElseThrow();
        assertEquals(WaitReason.NONE, clearedOut.getWaitReason());

        // Regression (#7): SliceDispatchCancelledException after quota debit must NOT record admittedEvents
        Map<ThrottlePhase, ThrottlePhaseLimit> limits = new EnumMap<>(ThrottlePhase.class);
        limits.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(1000L).build());
        runtime.applyPolicy(TaskThrottlePolicyDto.builder().taskId(taskId).desiredVersion(1L).phases(limits).build(), "agent-it-1", null);

        TaskThrottleRuntime.AdmitOutcome outcome = runtime.admitSourceBatch(
                "src-1", "ep-1", ThrottlePhase.CDC, insertEvents(3),
                e -> ((TapRecordEvent) e).getTableId(), () -> false,
                slice -> {
                    throw new TaskThrottleRuntime.SliceDispatchCancelledException("lock/running cancelled before enqueue");
                });
        assertEquals(TaskThrottleRuntime.AdmitOutcome.CANCELLED, outcome);
        assertEquals(0L, runtime.getInFlightBudget().snapshot().usedBytes());
        assertEquals(0L, runtime.getInFlightBudget().snapshot().usedRecords());

        List<TaskThrottleTelemetrySample> cancelSamples = runtime.snapshotAndRollTelemetry();
        TaskThrottleTelemetrySample cdcIn = cancelSamples.stream()
                .filter(s -> s.getPhase() == ThrottlePhase.CDC && s.getDirection() == ThrottleDirection.INPUT)
                .findFirst().orElseThrow();
        assertEquals(0L, cdcIn.getAdmittedEvents());
        assertEquals(3L, cdcIn.getCancelledAfterDebitEvents());
    }

    @Test
    void silentFanOutBranchReclaimsStaleLeaseAfterGraceOnlyWhenNoTargetIsWaiting() {
        String taskId = new ObjectId().toHexString();
        AtomicLong fakeNanos = new AtomicLong(1_000_000_000L);
        MonotonicClock testClock = new MonotonicClock() {
            @Override
            public long nanoTime() {
                return fakeNanos.get();
            }

            @Override
            public long currentTimeMillis() {
                return fakeNanos.get() / 1_000_000L;
            }
        };
        AgentMemoryBudgetPool pool = new AgentMemoryBudgetPool(10_000_000L, 50_000L, 5_000L, 0L, testClock);
        TaskThrottleRuntime runtime = new TaskThrottleRuntime(
                new TaskRunKey("t1", "sync", taskId, 1L),
                pool,
                testClock,
                true,
                1_000_000L,
                1_000L,
                100L,
                0L,
                TimeUnit.MILLISECONDS.toNanos(50L));
        runtime.registerTopology(Map.of("src-1", java.util.Set.of("tgt-active", "tgt-silent")));
        EnumMap<ThrottlePhase, ThrottlePhaseLimit> silentPhases = new EnumMap<>(ThrottlePhase.class);
        silentPhases.put(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(10_000L).build());
        runtime.applyPolicy(TaskThrottlePolicyDto.builder()
                .taskId(taskId).desiredVersion(1L).phases(silentPhases).build(), "agent-1", null);
        // Newly enabled dimensions start from an empty bucket; advance fake clock to refill QPS tokens.
        fakeNanos.addAndGet(TimeUnit.SECONDS.toNanos(1L));

        List<TapdataEvent> dispatchedBatch1 = new ArrayList<>();
        TaskThrottleRuntime.AdmitOutcome out1 = runtime.admitSourceBatch(
                "src-1", "ep-1", ThrottlePhase.FULL, insertEvents(2),
                e -> ((TapRecordEvent) e).getTableId(), () -> false,
                slice -> {
                    for (TapRecordEvent rec : slice.events()) {
                        TapdataEvent td = new TapdataEvent();
                        td.setTapEvent(rec);
                        TaskThrottleRuntime.attachLeaseInfo(
                                td, slice.lease().getLeaseId(), slice.sourceNodeId(), slice.batchSeq());
                        dispatchedBatch1.add(td);
                    }
                });
        assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED, out1);
        assertEquals(2L, runtime.getInFlightBudget().snapshot().usedRecords());

        // While tgt-silent is actively marked as waiting (slow target under backpressure), do NOT sweep early
        runtime.getBackpressureSignal().markTargetWaiting("tgt-silent", WaitReason.RATE_WAIT);
        runtime.onTargetEventsCompleted("tgt-active", dispatchedBatch1);
        fakeNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(80L));
        runtime.onTargetEventsCompleted("tgt-active", dispatchedBatch1);
        assertEquals(2L, runtime.getInFlightBudget().snapshot().usedRecords());

        // Once no downstream target is waiting, tgt-active progress + grace expiry sweeps the silent branch lease
        runtime.getBackpressureSignal().clearTargetWaiting("tgt-silent");
        runtime.onTargetEventsCompleted("tgt-active", dispatchedBatch1);
        fakeNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(60L));
        runtime.onTargetEventsCompleted("tgt-active", dispatchedBatch1);
        assertEquals(0L, runtime.getInFlightBudget().snapshot().usedRecords());
    }

    @Test
    void shareCdcPreservesOrderingWhenMixedWithNullTapEventWrappers() {
        String taskId = new ObjectId().toHexString();
        Map<ThrottlePhase, ThrottlePhaseLimit> limits = new EnumMap<>(ThrottlePhase.class);
        limits.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(1_000_000L).build());
        TaskThrottleRuntime runtime = registry.openRuntime(
                new TaskRunKey("t1", "logCollector", taskId, 1L),
                TaskThrottlePolicyDto.builder().taskId(taskId).desiredVersion(1L).phases(limits).build(),
                true);

        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId(taskId));
        taskDto.setSyncType("logCollector");
        taskDto.setType("cdc");
        com.tapdata.tm.commons.dag.logCollector.LogCollectorNode logNode = new com.tapdata.tm.commons.dag.logCollector.LogCollectorNode();
        logNode.setId("lc-node-1");
        DataProcessorContext ctx = DataProcessorContext.newBuilder().withTaskDto(taskDto).withNode(logNode).build();

        List<String> forwardedOrder = new ArrayList<>();
        io.tapdata.node.pdk.processor.TapProcessorNode mockDelegate = mock(io.tapdata.node.pdk.processor.TapProcessorNode.class);
        doAnswer(inv -> {
            @SuppressWarnings("unchecked")
            List<com.tapdata.entity.TapdataShareLogEvent> batch = inv.getArgument(0);
            for (com.tapdata.entity.TapdataShareLogEvent ev : batch) {
                forwardedOrder.add(String.valueOf(ev.getInfo("tag")));
            }
            return null;
        }).when(mockDelegate).processShareLog(anyList());

        io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkShareCDCNode node =
                new io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkShareCDCNode(ctx, mockDelegate) {
                    @Override
                    public boolean isRunning() {
                        return true;
                    }
                };

        List<com.tapdata.entity.TapdataShareLogEvent> mixedBatch = List.of(
                shareLogEvent("dml-1", true),
                shareLogEvent("marker-1", false),
                shareLogEvent("dml-2", true),
                shareLogEvent("dml-3", true),
                shareLogEvent("marker-2", false),
                shareLogEvent("dml-4", true)
        );
        ReflectionTestUtils.invokeMethod(node, "processShareLog", mixedBatch);

        assertEquals(List.of("dml-1", "marker-1", "dml-2", "dml-3", "marker-2", "dml-4"), forwardedOrder);
        assertSame(runtime, TaskThrottleRuntimeRegistry.getInstance().getActive(taskId));
    }

    @Test
    void sourceCdcThrottledPathCommitsOffsetAtomicallyOnFinalSliceAndPreventsConcurrentCallbackRegression() throws Exception {
        String taskId = new ObjectId().toHexString();
        Map<ThrottlePhase, ThrottlePhaseLimit> limits = new EnumMap<>(ThrottlePhase.class);
        // eventsPerSec=20 -> normalBurst = max(1, 20/10) = 2 events/slice, so 5 events split into 3 slices
        limits.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder()
                .enabled(true)
                .eventsPerSec(20L)
                .bytesPerSec(50_000_000L)
                .build());
        TaskThrottleRuntime runtime = registry.openRuntime(
                new TaskRunKey("t1", "sync", taskId, 1L),
                TaskThrottlePolicyDto.builder().taskId(taskId).desiredVersion(1L).phases(limits).build(),
                true);

        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId(taskId));
        taskDto.setSyncType("sync");
        taskDto.setType("cdc");
        TableNode srcNode = new TableNode();
        srcNode.setId("src-cdc-1");
        DataProcessorContext ctx = DataProcessorContext.newBuilder().withTaskDto(taskDto).withNode(srcNode).build();

        SyncProgress syncProgress = new SyncProgress();
        syncProgress.setStreamOffsetObj("offset-0");
        List<Object> observedWrapOffsets = java.util.Collections.synchronizedList(new ArrayList<>());
        List<String> enqueuedTags = java.util.Collections.synchronizedList(new ArrayList<>());
        List<Object> offsetDuringEnqueue = java.util.Collections.synchronizedList(new ArrayList<>());
        AtomicBoolean sawLockHeldDuringEnqueue = new AtomicBoolean(true);
        java.util.concurrent.CountDownLatch batch1EnteredEnqueue = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch batch2Started = new java.util.concurrent.CountDownLatch(1);

        io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode node =
                new io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode(ctx) {
                    @Override
                    public boolean isRunning() {
                        return true;
                    }

                    @Override
                    protected List<TapdataEvent> wrapTapdataEvent(List<io.tapdata.entity.event.TapEvent> events,
                                                                  com.tapdata.entity.SyncStage syncStage,
                                                                  Object offsetObj) {
                        observedWrapOffsets.add(offsetObj);
                        List<TapdataEvent> wrapped = new ArrayList<>(events.size());
                        for (io.tapdata.entity.event.TapEvent ev : events) {
                            TapdataEvent td = new TapdataEvent();
                            td.setTapEvent(ev);
                            td.setStreamOffset(offsetObj);
                            wrapped.add(td);
                        }
                        return wrapped;
                    }

                    @Override
                    public void enqueue(TapdataEvent tapdataEvent) {
                        Object runnerLockObj = ReflectionTestUtils.getField(this, "sourceRunnerLock");
                        if (runnerLockObj instanceof java.util.concurrent.locks.ReentrantLock rl && !rl.isHeldByCurrentThread()) {
                            sawLockHeldDuringEnqueue.set(false);
                        }
                        TapInsertRecordEvent rec = (TapInsertRecordEvent) tapdataEvent.getTapEvent();
                        String tag = String.valueOf(rec.getAfter().get("tag"));
                        enqueuedTags.add(tag);
                        offsetDuringEnqueue.add(syncProgress.getStreamOffsetObj());
                        if ("b1-0".equals(tag)) {
                            batch1EnteredEnqueue.countDown();
                            try {
                                batch2Started.await(2, TimeUnit.SECONDS);
                            } catch (InterruptedException ignored) {
                                Thread.currentThread().interrupt();
                            }
                        }
                    }

                    @Override
                    public io.tapdata.exception.TapCodeException errorHandle(Throwable throwable, String msg) {
                        throw new AssertionError("Unexpected errorHandle: " + msg, throwable);
                    }
                };
        ReflectionTestUtils.setField(node, "syncProgress", syncProgress);
        ReflectionTestUtils.setField(node, "cdcDelayCalculation", new com.tapdata.tm.commons.cdcdelay.CdcDelayDisable());

        @SuppressWarnings("unchecked")
        io.tapdata.pdk.apis.consumer.StreamReadConsumer consumer =
                (io.tapdata.pdk.apis.consumer.StreamReadConsumer) ReflectionTestUtils.invokeMethod(
                        node, "generateStreamReadConsumer", mock(ConnectorNode.class), null);
        assertNotNull(consumer);

        List<io.tapdata.entity.event.TapEvent> batch1 = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            TapInsertRecordEvent ev = TapInsertRecordEvent.create().init().table("orders")
                    .after(Map.of("tag", "b1-" + i));
            ev.setTime(System.currentTimeMillis());
            batch1.add(ev);
        }
        List<io.tapdata.entity.event.TapEvent> batch2 = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            TapInsertRecordEvent ev = TapInsertRecordEvent.create().init().table("orders")
                    .after(Map.of("tag", "b2-" + i));
            ev.setTime(System.currentTimeMillis());
            batch2.add(ev);
        }

        // Concurrent callback B (offset-O2) starts while callback A (offset-O1) is mid-batch across slices.
        // Callback A must finish all its slices and commit O1 before callback B runs and commits O2 — never regressing to O1.
        Thread t1 = new Thread(() -> consumer.accept(batch1, "offset-O1"));
        Thread t2 = new Thread(() -> {
            try {
                assertTrue(batch1EnteredEnqueue.await(5, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            batch2Started.countDown();
            consumer.accept(batch2, "offset-O2");
        });
        t1.start();
        t2.start();
        t1.join(10_000L);
        t2.join(10_000L);
        assertFalse(t1.isAlive());
        assertFalse(t2.isAlive());

        assertTrue(sawLockHeldDuringEnqueue.get(), "enqueue must execute while holding sourceRunnerLock");
        assertEquals(List.of("b1-0", "b1-1", "b1-2", "b1-3", "b1-4", "b2-0", "b2-1"), enqueuedTags);
        // Non-final slices of batch1 received null offsetObj and did NOT prematurely advance syncProgress
        assertTrue(observedWrapOffsets.size() >= 4, "batch1 should split across multiple slices before batch2");
        assertNull(observedWrapOffsets.get(0));
        assertNull(observedWrapOffsets.get(1));
        assertEquals("offset-O1", observedWrapOffsets.get(2));
        assertEquals("offset-O2", observedWrapOffsets.get(3));
        // During all batch1 slices' enqueue, syncProgress was still offset-0; once batch2 started, syncProgress was already offset-O1
        assertEquals("offset-0", offsetDuringEnqueue.get(0));
        assertEquals("offset-0", offsetDuringEnqueue.get(4));
        assertEquals("offset-O1", offsetDuringEnqueue.get(5));
        // Final committed offset must be offset-O2 (never regressed to offset-O1)
        assertEquals("offset-O2", syncProgress.getStreamOffsetObj());
        assertSame(runtime, TaskThrottleRuntimeRegistry.getInstance().getActive(taskId));
    }

    @Test
    void targetStageMappingSkipErrorAspectAndCleanWriteCancellationWorkEndToEnd() throws Throwable {
        String taskId = new ObjectId().toHexString();
        Map<ThrottlePhase, ThrottlePhaseLimit> limits = new EnumMap<>(ThrottlePhase.class);
        // eventsPerSec=20 -> normalBurst = 2 events/chunk, so 5 events must split into 3 throttled chunks!
        limits.put(ThrottlePhase.FULL, ThrottlePhaseLimit.builder()
                .enabled(true)
                .eventsPerSec(20L)
                .bytesPerSec(50_000_000L)
                .build());
        TaskThrottleRuntime runtime = registry.openRuntime(
                new TaskRunKey("t1", "sync", taskId, 1L),
                TaskThrottlePolicyDto.builder().taskId(taskId).desiredVersion(1L).phases(limits).build(),
                true);

        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId(taskId));
        taskDto.setSyncType("sync");
        taskDto.setType("initial_sync+cdc");
        TableNode tgtNode = new TableNode();
        tgtNode.setId("tgt-pdk-1");
        io.tapdata.schema.TapTableMap<String, io.tapdata.entity.schema.TapTable> tapTableMap =
                io.tapdata.schema.TapTableMap.create("tgt-pdk-1");
        io.tapdata.entity.schema.TapTable ordersTable = new io.tapdata.entity.schema.TapTable("orders");
        ordersTable.setId("orders");
        ordersTable.setName("orders");
        tapTableMap.putNew("orders", ordersTable, "orders");
        DataProcessorContext ctx = DataProcessorContext.newBuilder()
                .withTaskDto(taskDto)
                .withNode(tgtNode)
                .withTapTableMap(tapTableMap)
                .build();

        AtomicBoolean nodeRunning = new AtomicBoolean(true);
        AtomicBoolean nodeInCdc = new AtomicBoolean(true);
        ConnectorNode connectorNode = mock(ConnectorNode.class, org.mockito.Mockito.RETURNS_DEEP_STUBS);
        io.tapdata.pdk.apis.functions.ConnectorFunctions functions = new io.tapdata.pdk.apis.functions.ConnectorFunctions();
        List<Integer> chunkSizesWritten = new ArrayList<>();
        functions.supportWriteRecord((connectorContext, tapRecordEvents, table, consumer) -> {
            chunkSizesWritten.add(tapRecordEvents.size());
        });
        when(connectorNode.getConnectorFunctions()).thenReturn(functions);
        when(connectorNode.getConnectorContext()).thenReturn(mock(io.tapdata.pdk.apis.context.TapConnectorContext.class));
        when(connectorNode.getDagId()).thenReturn("dag-1");
        when(connectorNode.getAssociateId()).thenReturn("assoc-1");
        when(connectorNode.getTapNodeInfo().getTapNodeSpecification().getId()).thenReturn("dummy-mysql");
        when(connectorNode.getTapNodeInfo().getTapNodeSpecification().getGroup()).thenReturn("mysql");
        when(connectorNode.getTapNodeInfo().getTapNodeSpecification().getVersion()).thenReturn("v1.0.0");
        doAnswer(inv -> {
            inv.<Runnable>getArgument(0).run();
            return null;
        }).when(connectorNode).applyClassLoaderContext(any());
        io.tapdata.pdk.core.entity.params.PDKMethodInvoker invoker = io.tapdata.pdk.core.entity.params.PDKMethodInvoker.create();

        io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode targetNode =
                new io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode(ctx) {
                    @Override
                    public boolean isRunning() {
                        return nodeRunning.get();
                    }

                    @Override
                    protected boolean isInCdc() {
                        return nodeInCdc.get();
                    }

                    @Override
                    public ConnectorNode getConnectorNode() {
                        return connectorNode;
                    }

                    @Override
                    public io.tapdata.pdk.core.entity.params.PDKMethodInvoker createPdkMethodInvoker() {
                        return invoker;
                    }

                    @Override
                    public String getTgtTableNameFromTapEvent(io.tapdata.entity.event.TapEvent event) {
                        return "orders";
                    }

                    @Override
                    protected void handleTapTablePrimaryKeys(io.tapdata.entity.schema.TapTable table) {
                    }
                };
        ReflectionTestUtils.setField(targetNode, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(targetNode, "syncMetricCollector", mock(io.tapdata.metric.collector.ISyncMetricCollector.class));

        // R7-2: INITIAL_SYNC event must resolve to FULL even when target node has already entered inCdc=true
        TapInsertRecordEvent initEv = TapInsertRecordEvent.create().init().table("orders").after(Map.of("id", 1));
        initEv.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "INITIAL_SYNC");
        ThrottlePhase resolvedInit = ReflectionTestUtils.invokeMethod(targetNode, "resolveTargetThrottlePhase", initEv);
        assertEquals(ThrottlePhase.FULL, resolvedInit);

        TapInsertRecordEvent cdcEv = TapInsertRecordEvent.create().init().table("orders").after(Map.of("id", 2));
        cdcEv.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "CDC");
        assertEquals(ThrottlePhase.CDC,
                ReflectionTestUtils.invokeMethod(targetNode, "resolveTargetThrottlePhase", cdcEv));

        TapInsertRecordEvent untaggedEv = TapInsertRecordEvent.create().init().table("orders").after(Map.of("id", 3));
        assertEquals(ThrottlePhase.CDC,
                ReflectionTestUtils.invokeMethod(targetNode, "resolveTargetThrottlePhase", untaggedEv));

        // R7-3: When SkipErrorDataAspect intercepts and sets enableSkipErrorEvent=true, output write is STILL chunked & metered
        io.tapdata.flow.engine.V2.policy.WritePolicyService writePolicy =
                mock(io.tapdata.flow.engine.V2.policy.WritePolicyService.class);
        doAnswer(inv -> {
            @SuppressWarnings("unchecked")
            List<TapRecordEvent> recs = inv.getArgument(1);
            @SuppressWarnings("unchecked")
            com.tapdata.tm.commons.function.ThrowableFunction<Void, List<TapRecordEvent>, Throwable> fn = inv.getArgument(2);
            fn.apply(recs);
            return null;
        }).when(writePolicy).writeRecordWithPolicyControl(anyString(), anyList(), any());
        ReflectionTestUtils.setField(targetNode, "writePolicyService", writePolicy);

        io.tapdata.entity.aspect.AspectInterceptor<io.tapdata.aspect.SkipErrorDataAspect> skipInterceptor = aspect -> {
            if (aspect.getPdkMethodInvoker() != null) {
                aspect.getPdkMethodInvoker().setEnableSkipErrorEvent(true);
            }
            try {
                aspect.getWriteRecordFunction().apply(aspect.getTapRecordEvents());
            } catch (Throwable t) {
                throw new RuntimeException(t);
            }
            io.tapdata.entity.aspect.AspectInterceptResult res = new io.tapdata.entity.aspect.AspectInterceptResult();
            res.setIntercepted(true);
            return res;
        };
        try (org.mockito.MockedStatic<io.tapdata.aspect.utils.AspectUtils> mockedAspect =
                     org.mockito.Mockito.mockStatic(io.tapdata.aspect.utils.AspectUtils.class, org.mockito.Mockito.CALLS_REAL_METHODS)) {
            mockedAspect.when(() -> io.tapdata.aspect.utils.AspectUtils.executeAspect(
                            eq(io.tapdata.aspect.SkipErrorDataAspect.class), any()))
                    .thenAnswer(inv -> {
                        @SuppressWarnings("unchecked")
                        java.util.concurrent.Callable<io.tapdata.aspect.SkipErrorDataAspect> supplier = inv.getArgument(1);
                        return skipInterceptor.intercept(supplier.call());
                    });
            List<io.tapdata.entity.event.TapEvent> fiveFullEvents = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                TapInsertRecordEvent ev = TapInsertRecordEvent.create().init().table("orders").after(Map.of("id", i));
                ev.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "INITIAL_SYNC");
                fiveFullEvents.add(ev);
            }
            ReflectionTestUtils.invokeMethod(targetNode, "writeRecord", fiveFullEvents, true);

            assertTrue(invoker.isEnableSkipErrorEvent(), "SkipErrorDataAspect must have handled the write");
            assertEquals(List.of(2, 2, 1), chunkSizesWritten, "SkipErrorEvent writes must be chunked by FULL output throttle");
            var samples = runtime.snapshotAndRollTelemetry();
            long outAdmitted = samples.stream()
                    .filter(s -> s.getPhase() == ThrottlePhase.FULL
                            && s.getDirection() == ThrottleDirection.OUTPUT)
                    .mapToLong(TaskThrottleTelemetrySample::getAdmittedEvents)
                    .sum();
            assertEquals(5L, outAdmitted, "OUTPUT telemetry must record admitted events for SkipErrorEvent tasks");
        }

        // P0-2: Clean write cancellation is recognized when stopped and throws in ShareCDC instead of silently returning
        nodeRunning.set(false);
        Throwable wrappedCancel = new RuntimeException(
                new TaskThrottleRuntime.ThrottleWriteCancelledException("stopped mid-batch"));
        assertTrue(Boolean.TRUE.equals(
                ReflectionTestUtils.invokeMethod(targetNode, "isStoppedThrottleWrite", wrappedCancel)));

        io.tapdata.node.pdk.processor.TapProcessorNode mockShareDelegate = mock(io.tapdata.node.pdk.processor.TapProcessorNode.class);
        io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkShareCDCNode shareNode =
                new io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkShareCDCNode(ctx, mockShareDelegate) {
                    @Override
                    public boolean isRunning() {
                        return false;
                    }
                };
        assertThrows(TaskThrottleRuntime.ThrottleWriteCancelledException.class, () ->
                ReflectionTestUtils.invokeMethod(shareNode, "processShareLog",
                        List.of(shareLogEvent("dml-cancel", true))));
        verify(mockShareDelegate, never()).processShareLog(anyList());
    }

    @Test
    void interruptedWaitExitsWithoutSpinningAndBackpressureYieldsPoolHeadOfLine() throws Exception {
        // P1-2: Interrupted thread exits acquireBlocking immediately as CANCELLED instead of busy-spinning
        TaskThrottleRuntime interruptRt = new TaskThrottleRuntime(
                new TaskRunKey("t1", "sync", "task-irq", 1L), registry.getAgentMemoryPool(), MonotonicClock.SYSTEM, true);
        EnumMap<ThrottlePhase, ThrottlePhaseLimit> phases = new EnumMap<>(ThrottlePhase.class);
        phases.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(1L).build());
        interruptRt.applyPolicy(TaskThrottlePolicyDto.builder()
                .taskId("task-irq").desiredVersion(1L).phases(phases).build(), "agent-1", null);
        // Drain initial 1 token
        interruptRt.admitSourceBatch("src-1", "ep-1", ThrottlePhase.CDC, insertEvents(1),
                e -> "orders", () -> false, slice -> slice.lease().release(slice.lease().getHolderVersion()));

        java.util.concurrent.atomic.AtomicReference<TaskThrottleRuntime.AdmitOutcome> irqOutcome =
                new java.util.concurrent.atomic.AtomicReference<>();
        Thread irqWorker = new Thread(() -> {
            Thread.currentThread().interrupt();
            irqOutcome.set(interruptRt.admitSourceBatch("src-1", "ep-1", ThrottlePhase.CDC, insertEvents(1),
                    e -> "orders", () -> false, slice -> {}));
        });
        irqWorker.start();
        irqWorker.join(2_000L);
        assertFalse(irqWorker.isAlive(), "Interrupted worker must not spin");
        assertEquals(TaskThrottleRuntime.AdmitOutcome.CANCELLED, irqOutcome.get());

        // P1-3: Head-of-line task entering backpressure pause yields AgentMemoryBudgetPool queue so peer task acquires immediately
        AgentMemoryBudgetPool smallPool = new AgentMemoryBudgetPool(2_000L, 1_000L, 100L, 0L, MonotonicClock.SYSTEM);
        TaskThrottleRuntime holderRt = new TaskThrottleRuntime(
                new TaskRunKey("t1", "sync", "task-holder", 1L), smallPool, MonotonicClock.SYSTEM, true);
        CapacityLease initialLease = holderRt.getInFlightBudget().tryAcquireLease(
                1_500L, 1L, 1L, "src-h", "src-h", 1L, java.util.Set.of(), true);
        assertNotNull(initialLease);

        TaskThrottleRuntime blockedHeadRt = new TaskThrottleRuntime(
                new TaskRunKey("t1", "sync", "task-head", 1L), smallPool, MonotonicClock.SYSTEM, true);
        EnumMap<ThrottlePhase, ThrottlePhaseLimit> headPhases = new EnumMap<>(ThrottlePhase.class);
        headPhases.put(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(10_000L).build());
        blockedHeadRt.applyPolicy(TaskThrottlePolicyDto.builder()
                .taskId("task-head").desiredVersion(1L).phases(headPhases).build(), "agent-1", null);
        TaskThrottleRuntime peerRt = new TaskThrottleRuntime(
                new TaskRunKey("t1", "sync", "task-peer", 1L), smallPool, MonotonicClock.SYSTEM, true);

        // Task-head tries to reserve 1_000B -> fails (only 500B free) and becomes head of smallPool waitQueue
        assertNull(blockedHeadRt.getInFlightBudget().tryAcquireLease(
                1_000L, 1L, 1L, "src-a", "src-a", 1L, java.util.Set.of(), true));
        assertEquals(1, smallPool.snapshot().waitingTaskCount());

        // Task-head target enters RATE_WAIT backpressure; next acquire loop on task-head yields waitQueue slot!
        blockedHeadRt.getBackpressureSignal().markTargetWaiting("tgt-a", WaitReason.RATE_WAIT);
        AtomicBoolean cancelHead = new AtomicBoolean(false);
        Thread headThread = new Thread(() -> {
            blockedHeadRt.admitSourceBatch("src-a", "ep-a", ThrottlePhase.FULL, insertEvents(1),
                    e -> "orders", cancelHead::get, slice -> {});
        });
        headThread.start();
        long deadline = System.currentTimeMillis() + 3_000L;
        while (smallPool.snapshot().waitingTaskCount() > 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(10L);
        }
        assertEquals(0, smallPool.snapshot().waitingTaskCount(), "Backpressure-paused head task must release pool wait-queue slot");

        // Free initial lease -> peerRt must now acquire 1_000B immediately without being blocked behind task-head!
        initialLease.release(initialLease.getHolderVersion());
        CapacityLease peerLease = peerRt.getInFlightBudget().tryAcquireLease(
                1_000L, 1L, 1L, "src-b", "src-b", 1L, java.util.Set.of(), true);
        assertNotNull(peerLease, "Peer task must acquire agent memory once head task yields on backpressure");
        peerLease.release(peerLease.getHolderVersion());

        cancelHead.set(true);
        blockedHeadRt.getBackpressureSignal().clearTargetWaiting("tgt-a");
        headThread.join(2_000L);
        assertFalse(headThread.isAlive());
    }

    @Test
    void r8Fixes_migrateEpochZeroPlaceholderLazyShareCdcRetentionAndFenceVisibility() {
        TaskThrottleRuntimeRegistry registry = TaskThrottleRuntimeRegistry.getInstance();
        registry.setAgentId("agent-r8");
        registry.drainPendingReceipts();
        registry.drainPendingStopEvidences();

        // R8-1: Running task first opens an unprotected epoch=0 placeholder runtime, then upgrades to protected epoch=1
        String taskId = "65f00000000000000000r801";
        registry.registerRunningTask(taskId, "tenant-r8", "migrate", Map.of("src-1", java.util.Set.of("tgt-1")));
        try {
            EnumMap<ThrottlePhase, ThrottlePhaseLimit> initialEnabledPhases = new EnumMap<>(ThrottlePhase.class);
            initialEnabledPhases.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build());
            AgentThrottleDeltaResponse deltaV1 = AgentThrottleDeltaResponse.builder()
                    .cursor(101L)
                    .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                            .tenantId("tenant-r8")
                            .taskKind("migrate")
                            .taskId(taskId)
                            .authorizedRunEpoch(0L)
                            .protectedRun(false)
                            .fenced(false)
                            .policy(TaskThrottlePolicyDto.builder()
                                    .tenantId("tenant-r8")
                                    .taskKind("migrate")
                                    .taskId(taskId)
                                    .desiredVersion(1L)
                                    .phases(initialEnabledPhases)
                                    .build())
                            .build()))
                    .build();
            registry.applyDelta(deltaV1);
            TaskThrottleRuntime placeholder = registry.getActive(taskId);
            assertNotNull(placeholder);
            assertEquals(0L, placeholder.getRunKey().getRunEpoch());
            assertFalse(placeholder.isFenced());
            registry.drainPendingReceipts();

            EnumMap<ThrottlePhase, ThrottlePhaseLimit> enabledPhases = new EnumMap<>(ThrottlePhase.class);
            enabledPhases.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(50L).build());
            AgentThrottleDeltaResponse deltaV2 = AgentThrottleDeltaResponse.builder()
                    .cursor(102L)
                    .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                            .tenantId("tenant-r8")
                            .taskKind("migrate")
                            .taskId(taskId)
                            .authorizedRunEpoch(1L)
                            .protectedRun(true)
                            .fenced(false)
                            .policy(TaskThrottlePolicyDto.builder()
                                    .tenantId("tenant-r8")
                                    .taskKind("migrate")
                                    .taskId(taskId)
                                    .desiredVersion(2L)
                                    .phases(enabledPhases)
                                    .build())
                            .build()))
                    .build();
            registry.applyDelta(deltaV2);

            TaskThrottleRuntime migrated = registry.getActive(taskId);
            assertNotNull(migrated);
            assertNotSame(placeholder, migrated);
            assertEquals(1L, migrated.getRunKey().getRunEpoch());
            assertTrue(migrated.isProtectedRun());
            assertFalse(migrated.isFenced(), "Migrated runtime must stay healthy and not be fenced");
            assertFalse(placeholder.isFenced(), "Retired epoch-0 placeholder must not throw fence exceptions");
            assertEquals(Map.of("src-1", java.util.Set.of("tgt-1")), migrated.getSourceToTargetsSnapshot());

            List<TaskThrottleApplyReceipt> receipts = registry.drainPendingReceipts();
            assertEquals(1, receipts.size());
            assertEquals(1L, receipts.get(0).getRunEpoch());
            assertEquals(2L, receipts.get(0).getPolicyVersion());
            assertEquals("APPLIED", receipts.get(0).getOutcome());
            assertTrue(registry.drainPendingStopEvidences().isEmpty(), "Placeholder migration must not emit epoch-0 stop evidence");

            // R8-4: fenceRuntime keeps fenced runtime visible in getActive without emitting write-settled stop evidence
            registry.fenceRuntime(taskId, "Uncertain start failure");
            TaskThrottleRuntime fencedVisible = registry.getActive(taskId);
            assertNotNull(fencedVisible, "Fenced runtime must remain visible to prevent silent unthrottled fallback");
            assertTrue(fencedVisible.isFenced());
            assertTrue(registry.drainPendingStopEvidences().isEmpty(), "Uncertain fence must not emit write-settled stop evidence");
        } finally {
            registry.closeRuntime(taskId, true, "test cleanup");
            registry.unregisterRunningTask(taskId);
            registry.drainPendingStopEvidences();
        }

        // R8-2: Share-CDC retention listener is lazily attached even when throttle runtime opens after context creation
        org.bson.types.ObjectId shareTaskOid = new org.bson.types.ObjectId("65f000000000000000000802");
        String shareTaskId = shareTaskOid.toHexString();
        TaskDto shareTaskDto = new TaskDto();
        shareTaskDto.setId(shareTaskOid);
        shareTaskDto.setName("r8-share-task");
        shareTaskDto.setType("initial_sync+cdc");
        shareTaskDto.setSyncType("migrate");
        com.tapdata.tm.commons.dag.nodes.DatabaseNode shareSrcNode = new com.tapdata.tm.commons.dag.nodes.DatabaseNode();
        shareSrcNode.setId("src-share-r8");
        shareSrcNode.setName("src-share-r8");
        DataProcessorContext shareCtx = DataProcessorContext.newBuilder()
                .withTaskDto(shareTaskDto)
                .withNode(shareSrcNode)
                .build();
        io.tapdata.flow.engine.V2.sharecdc.ShareCdcRetentionListener listener =
                new io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode(shareCtx) {
                    io.tapdata.flow.engine.V2.sharecdc.ShareCdcRetentionListener exposeLazyListener() {
                        return createLazyShareCdcRetentionListener();
                    }
                }.exposeLazyListener();
        // Before runtime opens, callbacks are safe no-ops
        assertDoesNotThrow(() -> listener.onWindowObserved("orders", 10L, 1L, 20L, System.currentTimeMillis(), 3));
        assertDoesNotThrow(() -> listener.onPositionExpired("orders", 10L, "expired before runtime"));

        // Now runtime lazily opens while CDC is already running
        TaskThrottleRuntime lazyRt = registry.openRuntime(
                new TaskRunKey("tenant-r8", "migrate", shareTaskId, 1L), null, true);
        try {
            listener.onWindowObserved("orders", 15L, 10L, 20L, System.currentTimeMillis() - 1_000L, 3);
            assertFalse(lazyRt.getLogRetentionMonitor().shouldStopAutoRetry());
            listener.onPositionExpired("orders", 15L, "ringbuffer rolled over");
            assertTrue(lazyRt.getLogRetentionMonitor().shouldStopAutoRetry(),
                    "Lazily opened throttle runtime must receive share-CDC position expired notifications");
        } finally {
            registry.closeRuntime(shareTaskId, true, "test cleanup");
            registry.drainPendingStopEvidences();
        }
    }

    @Test
    void r9Fixes_placeholderMigrationHandoffNoSpinNoLostBatchStrictStopGuardExactlyOncePreAdmitAndTaskTargetCheckpoint() throws Exception {
        // #1: Source thread blocked on epoch-0 placeholder capacity exits cleanly without CPU spin and hands off batch to epoch-1 runtime
        AgentMemoryBudgetPool smallPool = new AgentMemoryBudgetPool(2_000L, 1_000L, 100L, 0L, MonotonicClock.SYSTEM);
        TaskThrottleRuntime holder = new TaskThrottleRuntime(
                new TaskRunKey("t1", "migrate", "holder-r9", 1L), smallPool, MonotonicClock.SYSTEM, true);
        CapacityLease heldLease = holder.getInFlightBudget().tryAcquireLease(
                1_800L, 1L, 1L, "src-h", "src-h", 1L, java.util.Set.of(), true);
        assertNotNull(heldLease);

        TaskThrottleRuntime placeholder = new TaskThrottleRuntime(
                new TaskRunKey("t1", "migrate", "task-r9-handoff", 0L), smallPool, MonotonicClock.SYSTEM, false);
        EnumMap<ThrottlePhase, ThrottlePhaseLimit> handoffPhases = new EnumMap<>(ThrottlePhase.class);
        handoffPhases.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(10_000L).build());
        placeholder.applyPolicy(TaskThrottlePolicyDto.builder()
                .taskId("task-r9-handoff").desiredVersion(1L).phases(handoffPhases).build(), "agent-1", null);
        TaskThrottleRuntime migrated = new TaskThrottleRuntime(
                new TaskRunKey("t1", "migrate", "task-r9-handoff", 1L), smallPool, MonotonicClock.SYSTEM, true);
        migrated.applyPolicy(TaskThrottlePolicyDto.builder()
                .taskId("task-r9-handoff").desiredVersion(1L).phases(handoffPhases).build(), "agent-1", null);

        List<Integer> dispatchedCounts = java.util.Collections.synchronizedList(new ArrayList<>());
        java.util.concurrent.atomic.AtomicReference<TaskThrottleRuntime.AdmitOutcome> outcomeRef =
                new java.util.concurrent.atomic.AtomicReference<>();
        Thread srcThread = new Thread(() -> outcomeRef.set(placeholder.admitSourceBatch(
                "src-1", "ep-1", ThrottlePhase.CDC, insertEvents(3), e -> "orders", () -> false,
                slice -> {
                    dispatchedCounts.add(slice.events().size());
                    slice.lease().release(slice.lease().getHolderVersion());
                })));
        srcThread.start();
        Thread.sleep(60L);

        // Migrate placeholder to epoch-1 runtime while releasing pool space -> must hand off without spinning or losing the 3 events!
        placeholder.retirePlaceholderTo(migrated);
        heldLease.release(heldLease.getHolderVersion());
        srcThread.join(3_000L);
        assertFalse(srcThread.isAlive(), "Migrated source thread must not spin on invalidated placeholder budget");
        assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED, outcomeRef.get());
        assertEquals(3, dispatchedCounts.stream().mapToInt(Integer::intValue).sum(),
                "In-flight batch during epoch-0 migration must be handed off with zero dropped events");

        // #2: Duplicate delta directives for already-applied desiredVersion do not emit redundant receipts
        TaskThrottleRuntimeRegistry registry = TaskThrottleRuntimeRegistry.getInstance();
        registry.setAgentId("agent-r9");
        registry.drainPendingReceipts();
        String idempTaskId = "65f000000000000000000902";
        EnumMap<ThrottlePhase, ThrottlePhaseLimit> cdcPhases = new EnumMap<>(ThrottlePhase.class);
        cdcPhases.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build());
        TaskThrottlePolicyDto pV2 = TaskThrottlePolicyDto.builder()
                .tenantId("t1").taskKind("migrate").taskId(idempTaskId).desiredVersion(2L).phases(cdcPhases).build();
        registry.openRuntime(new TaskRunKey("t1", "migrate", idempTaskId, 1L), pV2, true);
        registry.drainPendingReceipts();
        registry.applyDelta(AgentThrottleDeltaResponse.builder()
                .cursor(500L)
                .fullSync(true)
                .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                        .tenantId("t1").taskKind("migrate").taskId(idempTaskId)
                        .authorizedRunEpoch(1L).protectedRun(true).fenced(false).policy(pV2).build()))
                .build());
        assertTrue(registry.drainPendingReceipts().isEmpty(),
                "Periodic full-sync delta for already-applied version must not emit duplicate receipts");
        registry.closeRuntime(idempTaskId, true, "cleanup");
        registry.drainPendingStopEvidences();

        // #6: isStoppedThrottleWrite MUST return false while node is still running even if runtime was removed/closed
        ObjectId guardTaskOid = new ObjectId("65f000000000000000000906");
        TaskDto guardTask = new TaskDto();
        guardTask.setId(guardTaskOid);
        guardTask.setName("r9-guard");
        guardTask.setType("initial_sync+cdc");
        guardTask.setSyncType("migrate");
        com.tapdata.tm.commons.dag.nodes.DatabaseNode tgtNode = new com.tapdata.tm.commons.dag.nodes.DatabaseNode();
        tgtNode.setId("tgt-r9");
        tgtNode.setName("tgt-r9");
        DataProcessorContext tgtCtx = DataProcessorContext.newBuilder().withTaskDto(guardTask).withNode(tgtNode).build();
        AtomicBoolean nodeRunning = new AtomicBoolean(true);
        java.util.function.Predicate<Throwable> checkStoppedThrottle =
                new io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode(tgtCtx) {
                    @Override
                    public boolean isRunning() {
                        return nodeRunning.get();
                    }

                    java.util.function.Predicate<Throwable> exposeChecker() {
                        return this::isStoppedThrottleWrite;
                    }
                }.exposeChecker();
        TaskThrottleRuntime.ThrottleWriteCancelledException cancelEx =
                new TaskThrottleRuntime.ThrottleWriteCancelledException("unexpected cancel");
        assertFalse(checkStoppedThrottle.test(cancelEx),
                "Running target node must never swallow ThrottleWriteCancelledException when runtime is absent");
        nodeRunning.set(false);
        assertTrue(checkStoppedThrottle.test(cancelEx),
                "Stopped target node cleanly exits on ThrottleWriteCancelledException");

        // #4b: Legacy HazelcastTaskTarget.saveToSnapshot enforces beforeCheckpointPersist and appends runEpoch
        ObjectId legacyTargetOid = new ObjectId("65f000000000000000000904");
        TaskDto legacyTask = new TaskDto();
        legacyTask.setId(legacyTargetOid);
        legacyTask.setName("r9-legacy-target");
        legacyTask.setType("initial_sync+cdc");
        legacyTask.setSyncType("migrate");
        DataProcessorContext legacyCtx = DataProcessorContext.newBuilder()
                .withTaskDto(legacyTask)
                .withNode(tgtNode)
                .withConfigurationCenter(new com.tapdata.constant.ConfigurationCenter())
                .build();
        io.tapdata.flow.engine.V2.node.hazelcast.data.HazelcastTaskTarget legacyTarget =
                mock(io.tapdata.flow.engine.V2.node.hazelcast.data.HazelcastTaskTarget.class, org.mockito.Mockito.CALLS_REAL_METHODS);
        org.springframework.test.util.ReflectionTestUtils.setField(legacyTarget, "dataProcessorContext", legacyCtx);
        org.springframework.test.util.ReflectionTestUtils.setField(legacyTarget, "syncProgressMap", new java.util.concurrent.ConcurrentHashMap<>());
        com.tapdata.mongo.ClientMongoOperator mockOp = mock(com.tapdata.mongo.ClientMongoOperator.class);
        org.springframework.test.util.ReflectionTestUtils.setField(legacyTarget, "clientMongoOperator", mockOp);
        TaskThrottleRuntime legacyRt = registry.openRuntime(
                new TaskRunKey("t1", "migrate", legacyTargetOid.toHexString(), 3L), null, true);
        try {
            assertTrue(legacyTarget.saveToSnapshot());
            org.mockito.ArgumentCaptor<String> colCap = org.mockito.ArgumentCaptor.forClass(String.class);
            verify(mockOp).insertOne(any(), colCap.capture());
            assertTrue(colCap.getValue().contains("runEpoch=3"),
                    "HazelcastTaskTarget.saveToSnapshot must append authorized runEpoch, got: " + colCap.getValue());

            legacyRt.markFenced("fenced legacy test");
            assertFalse(legacyTarget.saveToSnapshot(), "Fenced runtime must block HazelcastTaskTarget.saveToSnapshot");
        } finally {
            registry.closeRuntime(legacyTargetOid.toHexString(), true, "cleanup");
            registry.drainPendingStopEvidences();
        }

        // #5: admitTargetAtomicWriteBeforeTransaction performs OUTPUT metering & rate admission before transactionBegin
        TaskThrottleRuntime eoRt = new TaskThrottleRuntime(
                new TaskRunKey("t1", "migrate", "task-eo-pre", 1L), smallPool, MonotonicClock.SYSTEM, true);
        EnumMap<ThrottlePhase, ThrottlePhaseLimit> eoPhases = new EnumMap<>(ThrottlePhase.class);
        eoPhases.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(50L).build());
        eoRt.applyPolicy(TaskThrottlePolicyDto.builder()
                .taskId("task-eo-pre").desiredVersion(1L).phases(eoPhases).build(), "agent-r9", null);
        eoRt.admitTargetAtomicWriteBeforeTransaction("tgt-1", "ep-1", ThrottlePhase.CDC, insertEvents(4), e -> "orders", () -> false);
        assertEquals(4L, eoRt.getAggregator().snapshotAndRollWindow().stream()
                .filter(s -> s.getDirection() == ThrottleDirection.OUTPUT)
                .mapToLong(TaskThrottleTelemetrySample::getAdmittedEvents).sum());

        // #9: resolveEndpointId prefers connections.id, falls back to node.id, and handles nulls cleanly
        com.tapdata.entity.Connections conn = new com.tapdata.entity.Connections();
        conn.setId("conn-ep-9");
        DataProcessorContext ctxWithConn = DataProcessorContext.newBuilder()
                .withTaskDto(guardTask)
                .withNode(tgtNode)
                .withConnections(conn)
                .build();
        assertEquals("conn-ep-9", TaskThrottleRuntimeRegistry.resolveEndpointId(ctxWithConn, tgtNode));
        assertEquals("tgt-r9", TaskThrottleRuntimeRegistry.resolveEndpointId(tgtCtx, tgtNode));
        assertEquals("", TaskThrottleRuntimeRegistry.resolveEndpointId(null, null));
    }

    @Test
    void staleLowerEpochDirectivesAndStaleFencesNeverFenceNewerLocalRuntime() {
        TaskThrottleRuntimeRegistry reg = TaskThrottleRuntimeRegistry.getInstance();
        reg.setAgentId("agent-a");
        String taskId = "65f000000000000000000913";
        EnumMap<ThrottlePhase, ThrottlePhaseLimit> v2Phases = new EnumMap<>(ThrottlePhase.class);
        v2Phases.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(200L).build());
        TaskThrottlePolicyDto pV2 = TaskThrottlePolicyDto.builder()
                .tenantId("t1").taskKind("migrate").taskId(taskId).desiredVersion(2L).phases(v2Phases).build();
        TaskThrottleRuntime rt = reg.openRuntime(new TaskRunKey("t1", "migrate", taskId, 2L), pV2, true);
        try {
            // 1. Stale in-flight directive from epoch=1 (fenced=false) arriving after epoch=2 opened MUST be ignored
            reg.applyDelta(AgentThrottleDeltaResponse.builder()
                    .cursor(10L)
                    .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                            .tenantId("t1").taskKind("migrate").taskId(taskId)
                            .authorizedRunEpoch(1L).protectedRun(true).fenced(false)
                            .policy(TaskThrottlePolicyDto.builder()
                                    .tenantId("t1").taskKind("migrate").taskId(taskId).desiredVersion(1L).build())
                            .build()))
                    .build());
            assertFalse(rt.isFenced(), "Stale epoch=1 directive must not fence active epoch=2 runtime");
            assertEquals(2L, rt.getController().getAppliedVersion());

            // 2. Stale displaced fence directive from epoch=1 (fenced=true, e.g. task moved A->B->A) MUST be ignored
            reg.applyDelta(AgentThrottleDeltaResponse.builder()
                    .cursor(11L)
                    .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                            .tenantId("t1").taskKind("migrate").taskId(taskId)
                            .authorizedRunEpoch(1L).protectedRun(true).fenced(true)
                            .build()))
                    .build());
            assertFalse(rt.isFenced(), "Stale epoch=1 fenced=true directive must not fence active epoch=2 runtime");

            // 3. Legitimate displacement fence carrying newer epoch=3 (>= local epoch=2) MUST still fence immediately
            reg.applyDelta(AgentThrottleDeltaResponse.builder()
                    .cursor(12L)
                    .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                            .tenantId("t1").taskKind("migrate").taskId(taskId)
                            .authorizedRunEpoch(3L).protectedRun(true).fenced(true)
                            .build()))
                    .build());
            assertTrue(rt.isFenced(), "Valid epoch=3 fence directive must fence local epoch=2 runtime");
        } finally {
            reg.closeRuntime(taskId, true, "cleanup");
            reg.drainPendingStopEvidences();
        }
    }

    @Test
    void unprotectedDisabledPolicyDirectiveNeverReopensRuntimeAndRetentionUsesWriteTimestamp() {
        TaskThrottleRuntimeRegistry reg = TaskThrottleRuntimeRegistry.getInstance();
        reg.setAgentId("agent-disabled-check");
        String taskId = "65f000000000000000000914";
        reg.registerRunningTask(taskId, "t1", "migrate");
        try {
            // 1. After user disables all phases & restarts unprotected, delta carries protectedRun=false & all phases disabled -> MUST NOT open runtime
            EnumMap<ThrottlePhase, ThrottlePhaseLimit> allDisabled = new EnumMap<>(ThrottlePhase.class);
            allDisabled.put(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(false).build());
            allDisabled.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(false).build());
            reg.applyDelta(AgentThrottleDeltaResponse.builder()
                    .cursor(20L)
                    .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                            .tenantId("t1").taskKind("migrate").taskId(taskId)
                            .authorizedRunEpoch(2L).protectedRun(false).fenced(false)
                            .policy(TaskThrottlePolicyDto.builder()
                                    .tenantId("t1").taskKind("migrate").taskId(taskId).desiredVersion(3L).phases(allDisabled).build())
                            .build()))
                    .build());
            assertNull(reg.getActive(taskId),
                    "Unprotected directive with all phases disabled must NOT open a throttle runtime on restarted unthrottled task");

            // 2. Also must not open runtime for unprotected directive with empty phases
            reg.applyDelta(AgentThrottleDeltaResponse.builder()
                    .cursor(21L)
                    .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                            .tenantId("t1").taskKind("migrate").taskId(taskId)
                            .authorizedRunEpoch(2L).protectedRun(false).fenced(false)
                            .policy(TaskThrottlePolicyDto.builder()
                                    .tenantId("t1").taskKind("migrate").taskId(taskId).desiredVersion(4L).phases(Map.of()).build())
                            .build()))
                    .build());
            assertNull(reg.getActive(taskId));

            // 3. Re-enabling a phase opens runtime normally
            EnumMap<ThrottlePhase, ThrottlePhaseLimit> reEnabled = new EnumMap<>(ThrottlePhase.class);
            reEnabled.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(80L).build());
            reg.applyDelta(AgentThrottleDeltaResponse.builder()
                    .cursor(22L)
                    .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                            .tenantId("t1").taskKind("migrate").taskId(taskId)
                            .authorizedRunEpoch(2L).protectedRun(true).fenced(false)
                            .policy(TaskThrottlePolicyDto.builder()
                                    .tenantId("t1").taskKind("migrate").taskId(taskId).desiredVersion(5L).phases(reEnabled).build())
                            .build()))
                    .build());
            TaskThrottleRuntime opened = reg.getActive(taskId);
            assertNotNull(opened, "Enabled/protected directive must open throttle runtime");

            // 4. ShareCdcRetentionListener: missing write timestamp (<=0) marks UNKNOWN rather than false CRITICAL_90; fresh write timestamp marks NORMAL
            ObjectId oid = new ObjectId(taskId);
            TaskDto taskDto = new TaskDto();
            taskDto.setId(oid);
            taskDto.setSyncType("migrate");
            taskDto.setType("initial_sync+cdc");
            com.tapdata.tm.commons.dag.nodes.DatabaseNode srcNode = new com.tapdata.tm.commons.dag.nodes.DatabaseNode();
            srcNode.setId("src-ret-1");
            DataProcessorContext ctx = DataProcessorContext.newBuilder().withTaskDto(taskDto).withNode(srcNode).build();
            io.tapdata.flow.engine.V2.sharecdc.ShareCdcRetentionListener listener =
                    new io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode(ctx) {
                        io.tapdata.flow.engine.V2.sharecdc.ShareCdcRetentionListener expose() {
                            return createLazyShareCdcRetentionListener();
                        }
                    }.expose();

            listener.onWindowObserved("orders", 100L, 50L, 200L, 0L, 3);
            assertEquals(com.tapdata.tm.commons.throttle.LogPositionStatus.UNKNOWN,
                    opened.getLogRetentionMonitor().worstStatus(),
                    "Missing ringbuffer write timestamp must report UNKNOWN instead of false CRITICAL_90");

            long recentWriteMs = System.currentTimeMillis() - 60_000L;
            listener.onWindowObserved("orders", 101L, 50L, 200L, recentWriteMs, 3);
            assertEquals(com.tapdata.tm.commons.throttle.LogPositionStatus.NORMAL,
                    opened.getLogRetentionMonitor().worstStatus(),
                    "Recent ringbuffer write timestamp within TTL must report NORMAL");
        } finally {
            reg.closeRuntime(taskId, true, "cleanup");
            reg.unregisterRunningTask(taskId);
            reg.drainPendingStopEvidences();
            reg.drainPendingReceipts();
        }
    }

    @Test
    void permanentTelemetryRejectionIsNotRequeuedAndActiveSlowTargetWriteProtectsInFlightLease() throws Exception {
        // #3638-2 Agent side: NotAuthorized rejection on telemetry upload drops poisoned batch instead of requeuing forever
        TaskThrottleRuntimeRegistry localReg = new TaskThrottleRuntimeRegistry();
        localReg.setAgentId("agent-poison-test");
        TaskThrottleRuntime rt = localReg.openRuntime(new TaskRunKey("t1", "migrate", "task-poison", 1L), null, true);
        rt.getAggregator().activateSlot(ThrottlePhase.CDC, ThrottleDirection.OUTPUT, 1L);
        ClientMongoOperator mockOp = mock(ClientMongoOperator.class);
        doThrow(new RuntimeException("NotAuthorized: deleted task"))
                .when(mockOp).postOne(anyMap(), eq(AgentThrottleSyncClient.RESOURCE_TELEMETRY), eq(Object.class));
        AgentThrottleSyncClient syncClient = new AgentThrottleSyncClient(mockOp, localReg);
        assertFalse(syncClient.flushTelemetrySamples());
        localReg.closeRuntime("task-poison", true, "done");
        assertTrue(localReg.snapshotTelemetryAll().isEmpty(),
                "Permanently rejected telemetry batch (NotAuthorized) must not stay requeued to poison future tasks");

        // #3638-5: Active slow target write prevents source sweep from reclaiming in-flight lease past 30s grace
        java.util.concurrent.atomic.AtomicLong nanoClock = new java.util.concurrent.atomic.AtomicLong(1_000_000L);
        MonotonicClock clock = new MonotonicClock() {
            @Override
            public long nanoTime() {
                return nanoClock.get();
            }

            @Override
            public long currentTimeMillis() {
                return java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(nanoClock.get());
            }
        };
        AgentMemoryBudgetPool pool = new AgentMemoryBudgetPool(100_000L, 1_000L, 100L, 0L, clock);
        TaskThrottleRuntime slowRt = new TaskThrottleRuntime(
                new TaskRunKey("t1", "migrate", "task-slow-write", 1L), pool, clock, true);
        slowRt.registerTopology(Map.of("src-1", java.util.Set.of("tgt-slow")));
        CapacityLease slowLease = slowRt.getInFlightBudget().tryAcquireLease(
                1_000L, 10L, 1L, "src-1", "src-1", 1L, java.util.Set.of("tgt-slow"), false);
        assertNotNull(slowLease);
        // Mark lease observed behind at t=0
        assertEquals(0, slowRt.getInFlightBudget().flushOlderLeasesForSource("src-1", 2L));
        nanoClock.addAndGet(java.util.concurrent.TimeUnit.SECONDS.toNanos(35L));

        // While tgt-slow is actively writing a slow chunk (>30s), sweep MUST NOT reclaim slowLease,
        // and completing the chunk refreshes the lease lag timer!
        java.util.concurrent.CountDownLatch insideWrite = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch releaseWrite = new java.util.concurrent.CountDownLatch(1);
        Thread writerThread = new Thread(() -> {
            try {
                slowRt.executeTargetWriteChunked("tgt-slow", "ep-1", ThrottlePhase.CDC, insertEvents(2), e -> "orders",
                        false, () -> false, chunk -> {
                            insideWrite.countDown();
                            releaseWrite.await(5, java.util.concurrent.TimeUnit.SECONDS);
                        });
            } catch (Exception ignored) {
            }
        });
        writerThread.start();
        assertTrue(insideWrite.await(5, java.util.concurrent.TimeUnit.SECONDS));
        try {
            // While slow target write is in flight, source sweep returns 0 and keeps slowLease intact
            Integer sweptWhileWriting = org.springframework.test.util.ReflectionTestUtils.invokeMethod(
                    slowRt, "sweepSilentBranchesIfNeeded", "src-1", 2L, false);
            assertEquals(0, sweptWhileWriting);
            assertFalse(slowLease.isReleased(), "In-flight lease must not be reclaimed while target write is active");
        } finally {
            releaseWrite.countDown();
            writerThread.join(5_000L);
        }
        // After chunk completed, filtered/unacked old leases MUST still reclaim once past grace (not endlessly reset by traffic)
        Integer sweptAfterWrite = org.springframework.test.util.ReflectionTestUtils.invokeMethod(
                slowRt, "sweepSilentBranchesIfNeeded", "src-1", 2L, false);
        assertEquals(1, sweptAfterWrite, "Filtered/stale lease past 30s grace must reclaim once active target write finishes");
        assertTrue(slowLease.isReleased());
    }

    @Test
    void r16Fixes_disableThrottleBypassesBudgetExpiredEntersTelemetryMemoryPoolAntiStarvationReceiptsAndRetryGuard() throws Exception {
        // 1. Disabling throttle at runtime immediately wakes blocked source & bypasses budget/backpressure
        AgentMemoryBudgetPool tightPool = new AgentMemoryBudgetPool(2_000L, 1_000L, 100L, 0L, MonotonicClock.SYSTEM);
        TaskThrottleRuntime holder = new TaskThrottleRuntime(
                new TaskRunKey("t1", "sync", "task-r16-holder", 1L), tightPool, MonotonicClock.SYSTEM, true);
        CapacityLease held = holder.getInFlightBudget().tryAcquireLease(
                1_800L, 1L, 1L, "src-h", "src-h", 1L, java.util.Set.of(), true);
        assertNotNull(held);

        TaskThrottleRuntime toggleRt = new TaskThrottleRuntime(
                new TaskRunKey("t1", "sync", "task-r16-toggle", 1L), tightPool, MonotonicClock.SYSTEM, true);
        EnumMap<ThrottlePhase, ThrottlePhaseLimit> enabledFull = new EnumMap<>(ThrottlePhase.class);
        enabledFull.put(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(10_000L).build());
        toggleRt.applyPolicy(TaskThrottlePolicyDto.builder()
                .taskId("task-r16-toggle").desiredVersion(1L).phases(enabledFull).build(), "agent-r16", null);

        java.util.concurrent.atomic.AtomicReference<TaskThrottleRuntime.AdmitOutcome> blockedOutcome =
                new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<CapacityLease> dispatchedLease =
                new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicInteger dispatchedCount = new java.util.concurrent.atomic.AtomicInteger(0);
        Thread blockedSrc = new Thread(() -> blockedOutcome.set(toggleRt.admitSourceBatch(
                "src-1", "ep-1", ThrottlePhase.FULL, insertEvents(4), e -> "orders", () -> false, slice -> {
                    dispatchedLease.set(slice.lease());
                    dispatchedCount.addAndGet(slice.events().size());
                })));
        blockedSrc.start();
        Thread.sleep(60L);
        assertTrue(blockedSrc.isAlive(), "Enabled phase should block when memory pool is saturated");

        // Disable FULL throttling at runtime -> blocked thread must wake up and bypass budget with null lease!
        EnumMap<ThrottlePhase, ThrottlePhaseLimit> disabledAll = new EnumMap<>(ThrottlePhase.class);
        disabledAll.put(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(false).build());
        disabledAll.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(false).build());
        toggleRt.applyPolicy(TaskThrottlePolicyDto.builder()
                .taskId("task-r16-toggle").desiredVersion(2L).phases(disabledAll).build(), "agent-r16", null);
        blockedSrc.join(3_000L);
        assertFalse(blockedSrc.isAlive(), "Disabling throttling must wake blocked source immediately");
        assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED, blockedOutcome.get());
        assertNull(dispatchedLease.get(), "Disabled phase must not hold an in-flight budget lease");
        assertEquals(4, dispatchedCount.get());

        // Subsequent batches while disabled must also bypass budget & backpressure completely
        toggleRt.getBackpressureSignal().markTargetWaiting("tgt-1", WaitReason.WRITE_IO_WAIT);
        java.util.concurrent.atomic.AtomicInteger bypassCount = new java.util.concurrent.atomic.AtomicInteger(0);
        TaskThrottleRuntime.AdmitOutcome bypassOut = toggleRt.admitSourceBatch(
                "src-1", "ep-1", ThrottlePhase.FULL, insertEvents(5), e -> "orders", () -> false, slice -> {
                    assertNull(slice.lease());
                    bypassCount.addAndGet(slice.events().size());
                });
        assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED, bypassOut);
        assertEquals(5, bypassCount.get());
        assertEquals(0L, toggleRt.getInFlightBudget().snapshot().usedBytes());
        held.release(held.getHolderVersion());

        // 2. EXPIRED log position enters telemetry immediately and survives closeRuntime()
        TaskThrottleRuntimeRegistry localReg = new TaskThrottleRuntimeRegistry();
        localReg.setAgentId("agent-r16-exp");
        String expTaskId = "65f000000000000000000991";
        TaskThrottleRuntime expRt = localReg.openRuntime(new TaskRunKey("t1", "sync", expTaskId, 2L), null, true);
        expRt.recordLogPositionExpired("share-log:orders", "1234", "evicted by TTL");
        assertTrue(expRt.getLogRetentionMonitor().shouldStopAutoRetry());
        localReg.closeRuntime(expTaskId, true, "stopped after EXPIRED");
        Map<String, List<TaskThrottleTelemetrySample>> pendingTelemetry = localReg.snapshotTelemetryAll();
        assertTrue(pendingTelemetry.containsKey(expTaskId), "EXPIRED telemetry must be preserved across closeRuntime");
        assertTrue(pendingTelemetry.get(expTaskId).stream()
                        .anyMatch(s -> s.getLogPositionStatus() == com.tapdata.tm.commons.throttle.LogPositionStatus.EXPIRED),
                "Final telemetry snapshot after closeRuntime must carry LogPositionStatus.EXPIRED");

        // 3. AgentMemoryBudgetPool pins large waiter after MAX_HEAD_YIELDS_BEFORE_PIN to prevent starvation
        AgentMemoryBudgetPool antiStarvePool = new AgentMemoryBudgetPool(1_000L, 1_000L, 100L, 0L, MonotonicClock.SYSTEM);
        assertTrue(antiStarvePool.tryReserve("holder", 600L, 1L, 1L, false, false)); // 400B free
        assertFalse(antiStarvePool.tryReserve("big-task", 800L, 1L, 1L, false, true)); // big-task queued at head
        assertFalse(antiStarvePool.tryReserve("small-task", 200L, 1L, 1L, false, true)); // small-task behind big-task
        for (int i = 0; i < AgentMemoryBudgetPool.MAX_HEAD_YIELDS_BEFORE_PIN; i++) {
            assertFalse(antiStarvePool.tryReserve("big-task", 800L, 1L, 1L, false, true));
            assertTrue(antiStarvePool.tryReserve("small-task", 200L, 1L, 1L, false, true));
            antiStarvePool.release(200L, 1L, 1L, false);
            assertFalse(antiStarvePool.tryReserve("small-task", 200L, 1L, 1L, false, true));
        }
        // Now big-task has reached MAX_HEAD_YIELDS_BEFORE_PIN: it MUST stay pinned at head and block small-task
        assertFalse(antiStarvePool.tryReserve("big-task", 800L, 1L, 1L, false, true));
        assertFalse(antiStarvePool.tryReserve("small-task", 200L, 1L, 1L, false, true),
                "Small peer must not starve pinned large waiter once head-yield limit is reached");
        antiStarvePool.release(600L, 1L, 1L, false);
        assertTrue(antiStarvePool.tryReserve("big-task", 800L, 1L, 1L, false, true),
                "Pinned large waiter must acquire once memory is freed");
        antiStarvePool.release(800L, 1L, 1L, false);

        // 4. flushPendingReceipts drops non-retryable NotAuthorized error instead of infinite requeue
        TaskThrottleRuntimeRegistry rcptReg = new TaskThrottleRuntimeRegistry();
        rcptReg.setAgentId("agent-r16-rcpt");
        rcptReg.openRuntime(new TaskRunKey("t1", "sync", "task-rcpt-poison", 1L),
                TaskThrottlePolicyDto.builder().taskId("task-rcpt-poison").desiredVersion(1L).phases(enabledFull).build(),
                true);
        com.tapdata.mongo.ClientMongoOperator mockOp = mock(com.tapdata.mongo.ClientMongoOperator.class);
        doThrow(new RuntimeException("NotAuthorized: stale agent"))
                .when(mockOp).postOne(anyMap(), eq(AgentThrottleSyncClient.RESOURCE_RECEIPTS), eq(Object.class));
        AgentThrottleSyncClient rcptClient = new AgentThrottleSyncClient(mockOp, rcptReg);
        assertFalse(rcptClient.flushPendingReceipts());
        assertTrue(rcptReg.drainPendingReceipts().isEmpty(),
                "Permanently rejected receipts (NotAuthorized) must be dropped instead of requeued forever");

        // 5. Unknown byte metering charges conservative fallback bytes (1024B/record) instead of 0 under bytes-only throttle
        AtomicLong monoClock = new AtomicLong(1_000_000_000L);
        MonotonicClock fixedClock = new MonotonicClock() {
            @Override
            public long nanoTime() {
                return monoClock.get();
            }

            @Override
            public long currentTimeMillis() {
                return TimeUnit.NANOSECONDS.toMillis(monoClock.get());
            }
        };
        TaskThrottleRuntime fallbackBytesRt = new TaskThrottleRuntime(
                new TaskRunKey("t1", "sync", "task-r16-bytes", 1L),
                new AgentMemoryBudgetPool(10_000_000L, 10_000L, 1_000L, 0L, fixedClock),
                fixedClock, true);
        EnumMap<ThrottlePhase, ThrottlePhaseLimit> tightBytesOnly = new EnumMap<>(ThrottlePhase.class);
        tightBytesOnly.put(ThrottlePhase.FULL, ThrottlePhaseLimit.builder()
                .enabled(true)
                .bytesPerSec(1_024L) // 1KB/s burst -> 1 unmeterable cyclic record consumes the full 1KB burst!
                .build());
        fallbackBytesRt.applyPolicy(TaskThrottlePolicyDto.builder()
                .taskId("task-r16-bytes").desiredVersion(1L).phases(tightBytesOnly).build(), "agent-r16", null);
        // Newly enabled dimensions start from an empty bucket; advance fixedClock by 1s to fill the 1KB burst.
        monoClock.addAndGet(TimeUnit.SECONDS.toNanos(1L));
        Map<String, Object> cyclic = new java.util.HashMap<>();
        cyclic.put("self", cyclic);
        List<TapRecordEvent> cyclicOne = List.of(TapInsertRecordEvent.create().init().table("c").after(cyclic));
        assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED, fallbackBytesRt.admitSourceBatch(
                "src-1", "ep-1", ThrottlePhase.FULL, cyclicOne, e -> "c", () -> false,
                slice -> slice.lease().release(slice.lease().getHolderVersion())));
        // Second immediate call at the exact same timestamp MUST see depleted byte bucket (not 0-byte bypass)!
        TaskThrottleController.AcquireResult secondProbe = fallbackBytesRt.getController().tryAcquire(
                ThrottlePhase.FULL, ThrottleDirection.INPUT, 512L, 1L, true, true, null);
        assertEquals(TaskThrottleController.Outcome.RATE_WAIT, secondProbe.outcome(),
                "Unknown byte metering must deduct conservative fallback bytes instead of 0-byte bypass");

        // 6. Local auto-retry throttle guard blocks fenced, EXPIRED, reassigned agent, and changed runEpoch; preserves latest policy
        io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler scheduler = new io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler();
        org.springframework.test.util.ReflectionTestUtils.setField(scheduler, "instanceNo", "agent-local-1");
        TaskThrottleRuntime liveRt = new TaskThrottleRuntime(
                new TaskRunKey("t1", "sync", "task-retry-guard", 3L), registry.getAgentMemoryPool(), MonotonicClock.SYSTEM, true);
        TaskThrottlePolicyDto latestPolicy = TaskThrottlePolicyDto.builder()
                .taskId("task-retry-guard").desiredVersion(7L).phases(enabledFull).build();
        liveRt.applyPolicy(latestPolicy, "agent-local-1", null);

        TaskDto sameOwnerDto = new TaskDto();
        sameOwnerDto.setAgentId("agent-local-1");
        sameOwnerDto.setStatus(TaskDto.STATUS_RUNNING);
        sameOwnerDto.setAttrs(new java.util.HashMap<>()); // simulates lazy activation where TaskDto.attrs lacked throttle attrs
        assertTrue(Boolean.TRUE.equals(org.springframework.test.util.ReflectionTestUtils.invokeMethod(
                scheduler, "canProceedLocalAutoRetryWithThrottleGuard", sameOwnerDto, liveRt)));
        assertEquals(3L, sameOwnerDto.getAttrs().get("throttleRunEpoch"));
        assertEquals(Boolean.TRUE, sameOwnerDto.getAttrs().get("throttleProtected"));
        assertEquals(latestPolicy, sameOwnerDto.getAttrs().get("throttlePolicy"));

        TaskDto reassignedDto = new TaskDto();
        reassignedDto.setAgentId("agent-other-2");
        reassignedDto.setStatus(TaskDto.STATUS_RUNNING);
        assertFalse(Boolean.TRUE.equals(org.springframework.test.util.ReflectionTestUtils.invokeMethod(
                scheduler, "canProceedLocalAutoRetryWithThrottleGuard", reassignedDto, liveRt)));

        TaskDto newerEpochDto = new TaskDto();
        newerEpochDto.setAgentId("agent-local-1");
        newerEpochDto.setStatus(TaskDto.STATUS_RUNNING);
        newerEpochDto.setAttrs(Map.of("throttleRunEpoch", 4L, "throttleProtected", true));
        assertFalse(Boolean.TRUE.equals(org.springframework.test.util.ReflectionTestUtils.invokeMethod(
                scheduler, "canProceedLocalAutoRetryWithThrottleGuard", newerEpochDto, liveRt)));

        liveRt.recordLogPositionExpired("share-log:orders", "100", "expired");
        assertFalse(Boolean.TRUE.equals(org.springframework.test.util.ReflectionTestUtils.invokeMethod(
                scheduler, "canProceedLocalAutoRetryWithThrottleGuard", sameOwnerDto, liveRt)));

        TaskThrottleRuntime fencedRt = new TaskThrottleRuntime(
                new TaskRunKey("t1", "sync", "task-retry-fenced", 3L), registry.getAgentMemoryPool(), MonotonicClock.SYSTEM, true);
        fencedRt.markFenced("displaced");
        assertFalse(Boolean.TRUE.equals(org.springframework.test.util.ReflectionTestUtils.invokeMethod(
                scheduler, "canProceedLocalAutoRetryWithThrottleGuard", sameOwnerDto, fencedRt)));

        // 7. Same-epoch local auto-retry / reopen must NEVER reset sampleSeq back to 1 (even under same ms or clock jump back)
        AtomicLong wallMs = new AtomicLong(1_796_000_000_000L);
        MonotonicClock retryClock = new MonotonicClock() {
            @Override
            public long nanoTime() {
                return wallMs.get() * 1_000_000L;
            }

            @Override
            public long currentTimeMillis() {
                return wallMs.get();
            }
        };
        TaskThrottleRuntimeRegistry retryReg = new TaskThrottleRuntimeRegistry(
                new AgentMemoryBudgetPool(10_000_000L, 10_000L, 1_000L, 0L, retryClock), retryClock);
        retryReg.setAgentId("agent-seq-retry");
        TaskRunKey retryKey = new TaskRunKey("t1", "sync", "task-retry-seq", 5L);

        TaskThrottleRuntime run1 = retryReg.openRuntime(retryKey, latestPolicy, true);
        run1.getAggregator().activateSlot(ThrottlePhase.CDC, ThrottleDirection.INPUT, 7L);
        long run1Seq1 = run1.snapshotAndRollTelemetry().get(0).getSampleSeq();
        long run1Seq2 = run1.snapshotAndRollTelemetry().get(0).getSampleSeq();
        assertTrue(run1Seq2 > run1Seq1);

        // Local auto-retry replaces runtime directly with the exact same runEpoch=5 even when wall clock moved backward!
        wallMs.addAndGet(-5_000L);
        TaskThrottleRuntime run2 = retryReg.openRuntime(retryKey, latestPolicy, true);
        run2.getAggregator().activateSlot(ThrottlePhase.CDC, ThrottleDirection.INPUT, 7L);
        long run2Seq1 = run2.snapshotAndRollTelemetry().get(0).getSampleSeq();
        assertTrue(run2Seq1 > run1Seq2,
                "Local auto-retry reopening same runEpoch must continue strictly above previous sampleSeq (" + run1Seq2 + "), got " + run2Seq1);

        // Close and reopen same runEpoch=5 (e.g. heartbeat recovery / local stop+start) also preserves monotonic sampleSeq
        retryReg.closeRuntime("task-retry-seq", true, "retry close");
        TaskThrottleRuntime run3 = retryReg.openRuntime(retryKey, latestPolicy, true);
        run3.getAggregator().activateSlot(ThrottlePhase.CDC, ThrottleDirection.INPUT, 7L);
        long run3Seq1 = run3.snapshotAndRollTelemetry().get(0).getSampleSeq();
        assertTrue(run3Seq1 > run2Seq1,
                "Reopening same runEpoch after closeRuntime must remain strictly monotonic (" + run2Seq1 + "), got " + run3Seq1);

        // Cross-process restart with a fresh registry at a later wall clock starts strictly above prior process's timestamp base
        wallMs.addAndGet(10_000L);
        TaskThrottleRuntimeRegistry freshProcessReg = new TaskThrottleRuntimeRegistry(
                new AgentMemoryBudgetPool(10_000_000L, 10_000L, 1_000L, 0L, retryClock), retryClock);
        TaskThrottleRuntime run4 = freshProcessReg.openRuntime(retryKey, latestPolicy, true);
        run4.getAggregator().activateSlot(ThrottlePhase.CDC, ThrottleDirection.INPUT, 7L);
        long run4Seq1 = run4.snapshotAndRollTelemetry().get(0).getSampleSeq();
        assertTrue(run4Seq1 > run3Seq1,
                "Fresh process reopening same runEpoch at later wall time must start strictly above prior sampleSeq");

        // 8. ShareCDC wrapped CancellationException (via AspectUtils RuntimeException) converts to ThrottleWriteCancelledException
        //    both when !isRunning() and when thread is interrupted, and isStoppedThrottleWrite recognizes both cleanly
        AtomicBoolean shareNodeRunning = new AtomicBoolean(false);
        TaskDto shareTaskDto = new TaskDto();
        shareTaskDto.setId(new ObjectId());
        shareTaskDto.setSyncType("logCollector");
        shareTaskDto.setType("cdc");
        com.tapdata.tm.commons.dag.logCollector.LogCollectorNode lcNode = new com.tapdata.tm.commons.dag.logCollector.LogCollectorNode();
        lcNode.setId("lc-cancel-node");
        DataProcessorContext shareCtx = DataProcessorContext.newBuilder().withTaskDto(shareTaskDto).withNode(lcNode).build();
        io.tapdata.node.pdk.processor.TapProcessorNode mockProc =
                mock(io.tapdata.node.pdk.processor.TapProcessorNode.class);
        doThrow(new RuntimeException("AspectUtils wrapper", new java.util.concurrent.CancellationException("stop write")))
                .when(mockProc).processShareLog(anyList());
        io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkShareCDCNode shareNode =
                new io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkShareCDCNode(shareCtx, mockProc) {
                    @Override
                    public boolean isRunning() {
                        return shareNodeRunning.get();
                    }
                };

        List<com.tapdata.entity.TapdataShareLogEvent> sampleShareLogs = List.of(shareLogEvent("e1", true));
        // (a) Stopped (!isRunning()): wrapped CancellationException -> ThrottleWriteCancelledException & recognized by isStoppedThrottleWrite
        shareNodeRunning.set(false);
        TaskThrottleRuntime.ThrottleWriteCancelledException stoppedEx = assertThrows(
                TaskThrottleRuntime.ThrottleWriteCancelledException.class,
                () -> ReflectionTestUtils.invokeMethod(shareNode, "processShareLog", sampleShareLogs));
        assertEquals(Boolean.TRUE, ReflectionTestUtils.invokeMethod(shareNode, "isStoppedThrottleWrite", stoppedEx));

        // (b1) B5: Running=true and task is NOT stopping: stray thread interrupt must NOT be treated as normal stop!
        shareNodeRunning.set(true);
        Thread.currentThread().interrupt();
        try {
            RuntimeException strayInterruptedEx = assertThrows(
                    RuntimeException.class,
                    () -> ReflectionTestUtils.invokeMethod(shareNode, "processShareLog", sampleShareLogs));
            assertFalse(strayInterruptedEx instanceof TaskThrottleRuntime.ThrottleWriteCancelledException,
                    "Stray interrupt while node & task are still running must report error instead of silent cancellation");
            TaskThrottleRuntime.ThrottleWriteCancelledException syntheticCancel =
                    new TaskThrottleRuntime.ThrottleWriteCancelledException("interrupted while running");
            assertEquals(Boolean.FALSE, ReflectionTestUtils.invokeMethod(shareNode, "isStoppedThrottleWrite", syntheticCancel),
                    "isStoppedThrottleWrite must return false on stray interrupt while task is still running");
        } finally {
            Thread.interrupted();
        }

        // (b2) Running=true (cached) while task is genuinely stopping (marked stopping in registry): interrupt converts & exits cleanly
        TaskThrottleRuntimeRegistry.getInstance().markTaskStopping(shareTaskDto.getId().toHexString());
        Thread.currentThread().interrupt();
        try {
            TaskThrottleRuntime.ThrottleWriteCancelledException stoppingInterruptedEx = assertThrows(
                    TaskThrottleRuntime.ThrottleWriteCancelledException.class,
                    () -> ReflectionTestUtils.invokeMethod(shareNode, "processShareLog", sampleShareLogs));
            assertEquals(Boolean.TRUE, ReflectionTestUtils.invokeMethod(shareNode, "isStoppedThrottleWrite", stoppingInterruptedEx));
        } finally {
            Thread.interrupted();
            TaskThrottleRuntimeRegistry.getInstance().clearTaskStopping(shareTaskDto.getId().toHexString());
        }

        // (c) Running=true and NOT interrupted: must propagate original RuntimeException instead of swallowing as stopped cancellation
        RuntimeException activeEx = assertThrows(
                RuntimeException.class,
                () -> ReflectionTestUtils.invokeMethod(shareNode, "processShareLog", sampleShareLogs));
        assertFalse(activeEx instanceof TaskThrottleRuntime.ThrottleWriteCancelledException);
        assertEquals(Boolean.FALSE, ReflectionTestUtils.invokeMethod(shareNode, "isStoppedThrottleWrite", activeEx));
    }

    @Test
    void persistedIdentityRotationAndGracefulShutdownFlushOrReloadStopEvidence() throws Exception {
        java.nio.file.Path tempWorkDir = java.nio.file.Files.createTempDirectory("tapdata-throttle-persist-test-");
        try {
            // 1. Keypair persistence across process restarts keeps publicKey & stop-evidence signatures identical
            TaskThrottleRuntimeRegistry reg1 = new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
            reg1.configurePersistence("agent-persist-1", tempWorkDir);
            String persistedPub = reg1.getAgentPublicKeyBase64();
            assertNotNull(persistedPub);

            TaskThrottleRuntimeRegistry reg2 = new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
            reg2.configurePersistence("agent-persist-1", tempWorkDir);
            assertEquals(persistedPub, reg2.getAgentPublicKeyBase64(),
                    "Restarted Agent process MUST reuse persisted Ed25519 key pair");

            // Explicit key rotation produces valid previousKeyRotationSignature and clears once registered
            String rotatedPub = reg2.rotateKeyPair();
            assertNotEquals(persistedPub, rotatedPub);
            var rotatedCap = reg2.buildCapabilities();
            assertNotNull(rotatedCap.getPreviousKeyRotationSignature());
            assertTrue(com.tapdata.tm.commons.throttle.AgentThrottleSignature.verify(
                    persistedPub,
                    com.tapdata.tm.commons.throttle.AgentThrottleSignature.keyRotationPayload("agent-persist-1", persistedPub, rotatedPub),
                    rotatedCap.getPreviousKeyRotationSignature()));
            reg2.acknowledgeCapabilitiesRegistered(rotatedPub);
            assertNull(reg2.buildCapabilities().getPreviousKeyRotationSignature());

            // 2. Graceful shutdown (@PreDestroy) closes active protected runtimes; if TM is unreachable during SIGTERM,
            //    signed stop evidence is persisted to disk and replayed automatically after restart!
            TaskThrottlePolicyDto cdcPolicy = TaskThrottlePolicyDto.builder()
                    .tenantId("t1").taskKind("sync").taskId("task-graceful-1").desiredVersion(1L)
                    .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))
                    .build();
            reg2.registerRunningTask("task-graceful-1", "t1", "sync");
            reg2.openRuntime(new TaskRunKey("t1", "sync", "task-graceful-1", 3L), cdcPolicy, true);

            com.tapdata.mongo.ClientMongoOperator offlineMongo = mock(com.tapdata.mongo.ClientMongoOperator.class);
            when(offlineMongo.postOne(any(), eq(AgentThrottleSyncClient.RESOURCE_STOP_EVIDENCE), eq(Object.class)))
                    .thenThrow(new RuntimeException("TM temporarily unreachable during rolling restart"));
            AgentThrottleSyncClient offlineClient = new AgentThrottleSyncClient(offlineMongo, reg2);
            offlineClient.shutdownGracefully();

            assertNull(reg2.getActive("task-graceful-1"), "Graceful shutdown must close active runtime");
            java.nio.file.Path savedEvFile = tempWorkDir.resolve(".tapdata-throttle")
                    .resolve("agent-persist-1").resolve("pending-stop-evidences.json");
            assertTrue(java.nio.file.Files.isRegularFile(savedEvFile),
                    "Undelivered graceful stop evidence must be persisted across JVM exit");

            // Simulate fresh JVM startup loading persisted identity + pending stop evidences and delivering to TM
            TaskThrottleRuntimeRegistry regRestarted = new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
            regRestarted.configurePersistence("agent-persist-1", tempWorkDir);
            assertEquals(rotatedPub, regRestarted.getAgentPublicKeyBase64());
            assertEquals(1, regRestarted.snapshotPendingStopEvidences().size());

            com.tapdata.mongo.ClientMongoOperator onlineMongo = mock(com.tapdata.mongo.ClientMongoOperator.class);
            List<Map<String, Object>> uploadedPayloads = new ArrayList<>();
            when(onlineMongo.postOne(any(), eq(AgentThrottleSyncClient.RESOURCE_STOP_EVIDENCE), eq(Object.class)))
                    .thenAnswer(inv -> {
                        uploadedPayloads.add(inv.getArgument(0));
                        return Map.of("ok", 1);
                    });
            AgentThrottleSyncClient onlineClient = new AgentThrottleSyncClient(onlineMongo, regRestarted);
            onlineClient.flushPendingStopEvidences();

            assertEquals(1, uploadedPayloads.size());
            assertEquals("task-graceful-1", uploadedPayloads.get(0).get("taskId"));
            assertEquals(Boolean.TRUE, uploadedPayloads.get(0).get("writeSettled"));
            assertTrue(regRestarted.snapshotPendingStopEvidences().isEmpty());
            assertFalse(java.nio.file.Files.exists(savedEvFile),
                    "Persisted stop evidence file must be cleaned up once delivered to TM");

            // 3. TapdataTaskScheduler#destroy (@PreDestroy) stops running TaskClients and flushes graceful stop evidences
            this.registry.setAgentId("agent-sched-destroy");
            this.registry.registerRunningTask("task-sched-destroy", "t1", "sync");
            this.registry.openRuntime(new TaskRunKey("t1", "sync", "task-sched-destroy", 5L), cdcPolicy, true);
            TapdataTaskScheduler scheduler = new TapdataTaskScheduler();
            @SuppressWarnings("unchecked")
            io.tapdata.flow.engine.V2.task.TaskClient<TaskDto> runningClient = mock(io.tapdata.flow.engine.V2.task.TaskClient.class);
            when(runningClient.isRunning()).thenReturn(true);
            when(runningClient.stop()).thenReturn(true);
            Map<String, io.tapdata.flow.engine.V2.task.TaskClient<TaskDto>> clientMap = new java.util.concurrent.ConcurrentHashMap<>();
            clientMap.put("task-sched-destroy", runningClient);
            ReflectionTestUtils.setField(scheduler, "taskClientMap", clientMap);
            List<Map<String, Object>> destroyUploaded = new ArrayList<>();
            ClientMongoOperator schedMongo = mock(ClientMongoOperator.class);
            when(schedMongo.postOne(any(), eq(AgentThrottleSyncClient.RESOURCE_STOP_EVIDENCE), eq(Object.class)))
                    .thenAnswer(inv -> {
                        destroyUploaded.add(inv.getArgument(0));
                        return Map.of("ok", 1);
                    });
            ReflectionTestUtils.setField(scheduler, "agentThrottleSyncClient", new AgentThrottleSyncClient(schedMongo, this.registry));
            scheduler.destroy();
            verify(runningClient, times(1)).stop();
            assertNull(this.registry.getActive("task-sched-destroy"));
            assertEquals(1, destroyUploaded.size());
            assertEquals("task-sched-destroy", destroyUploaded.get(0).get("taskId"));
        } finally {
            try (var walk = java.nio.file.Files.walk(tempWorkDir)) {
                walk.sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
                    try {
                        java.nio.file.Files.deleteIfExists(p);
                    } catch (java.io.IOException ignored) {
                    }
                });
            }
        }
    }

    @Test
    void engineChecklistRegressionCoversWorkDirTimingRetryProjectionSlowWriterProtectionQueueYieldAndPlaceholderSeq() throws Exception {
        // 1. B1(b): TapdataTaskScheduler#resolvePersistenceWorkDir prioritizes @Value("${tapdata.work.dir:}") before configCenter WORK_DIR is populated
        java.nio.file.Path injectedWorkDir = java.nio.file.Files.createTempDirectory("tapdata-injected-workdir-");
        try {
            TapdataTaskScheduler dirSched = new TapdataTaskScheduler();
            ReflectionTestUtils.setField(dirSched, "tapdataWorkDir", injectedWorkDir.toString());
            assertEquals(injectedWorkDir.toString(), ReflectionTestUtils.invokeMethod(dirSched, "resolvePersistenceWorkDir"));

            // 2. B4 & S3: safeQueryTaskById projection includes agentId & throttle attrs; guard leaves unprotected tasks untouched
            //    while blocking agent/epoch handoff under actual projected fields and reporting STOPPED when STOPPING
            ClientMongoOperator projMongo = mock(ClientMongoOperator.class);
            ArgumentCaptor<org.springframework.data.mongodb.core.query.Query> queryCap =
                    ArgumentCaptor.forClass(org.springframework.data.mongodb.core.query.Query.class);
            when(projMongo.findOne(queryCap.capture(), anyString(), eq(TaskDto.class))).thenAnswer(inv -> {
                org.bson.Document fieldsObj = queryCap.getValue().getFieldsObject();
                TaskDto projected = new TaskDto();
                projected.setId(new ObjectId("65f000000000000000000777"));
                projected.setStatus(TaskDto.STATUS_RUNNING);
                if (fieldsObj.containsKey("agentId")) {
                    projected.setAgentId("agent-new-owner");
                }
                Map<String, Object> projectedAttrs = new java.util.HashMap<>();
                if (fieldsObj.containsKey("attrs.throttleProtected")) {
                    projectedAttrs.put("throttleProtected", true);
                }
                if (fieldsObj.containsKey("attrs.throttleRunEpoch")) {
                    projectedAttrs.put("throttleRunEpoch", 2L);
                }
                projected.setAttrs(projectedAttrs);
                return projected;
            });
            TapdataTaskScheduler retrySched = new TapdataTaskScheduler();
            ReflectionTestUtils.setField(retrySched, "clientMongoOperator", projMongo);
            ReflectionTestUtils.setField(retrySched, "instanceNo", "agent-old-owner");

            TaskDto projectedTask = ReflectionTestUtils.invokeMethod(retrySched, "safeQueryTaskById", "65f000000000000000000777");
            assertNotNull(projectedTask);
            assertEquals("agent-new-owner", projectedTask.getAgentId(), "safeQueryTaskById projection must include agentId");
            assertEquals(Boolean.TRUE, projectedTask.getAttrs().get("throttleProtected"), "projection must include attrs.throttleProtected");
            assertEquals(2L, projectedTask.getAttrs().get("throttleRunEpoch"), "projection must include attrs.throttleRunEpoch");

            TaskThrottlePolicyDto cdcPol = TaskThrottlePolicyDto.builder()
                    .tenantId("t1").taskKind("sync").taskId("65f000000000000000000777").desiredVersion(1L)
                    .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))
                    .build();
            TaskThrottleRuntime localRt = this.registry.openRuntime(
                    new TaskRunKey("t1", "sync", "65f000000000000000000777", 1L), cdcPol, true);
            assertFalse((Boolean) ReflectionTestUtils.invokeMethod(
                    retrySched, "canProceedLocalAutoRetryWithThrottleGuard", projectedTask, localRt),
                    "Projected TaskDto showing reassigned agent/epoch MUST block local auto-retry");

            // Unprotected task (no runtime, no throttleProtected attr) MUST proceed even if status is STOPPING or null
            TaskDto unprotectedStopping = new TaskDto();
            unprotectedStopping.setStatus(TaskDto.STATUS_STOPPING);
            assertTrue((Boolean) ReflectionTestUtils.invokeMethod(
                    retrySched, "canProceedLocalAutoRetryWithThrottleGuard", unprotectedStopping, null),
                    "Unthrottled tasks must not be intercepted by throttle retry guard");
            assertTrue((Boolean) ReflectionTestUtils.invokeMethod(
                    retrySched, "canProceedLocalAutoRetryWithThrottleGuard", null, null));

            // Protected task in STOPPING returns ABORT_REPORT_STOPPED so scheduler reports STOPPED terminal status
            projectedTask.setAgentId("agent-old-owner");
            projectedTask.setStatus(TaskDto.STATUS_STOPPING);
            Object stoppingDecision = ReflectionTestUtils.invokeMethod(
                    retrySched, "evaluateLocalAutoRetryGuard", projectedTask, localRt);
            assertEquals("ABORT_REPORT_STOPPED", String.valueOf(stoppingDecision));

            // 3. S2: Head task blocked on its own task-level budget cancels its Agent-pool waiter so sibling tasks do not stall
            AgentMemoryBudgetPool sharedPool = new AgentMemoryBudgetPool(10_000L, 1_000L, 100L, 0L, MonotonicClock.SYSTEM);
            InFlightBudget bFiller = new InFlightBudget(new TaskRunKey("t1", "sync", "filler", 1L), sharedPool, 10_000L, 1_000L, 100L, 0L);
            InFlightBudget bHead = new InFlightBudget(new TaskRunKey("t1", "sync", "head-task", 1L), sharedPool, 4_000L, 1_000L, 100L, 0L);
            InFlightBudget bSibling = new InFlightBudget(new TaskRunKey("t1", "sync", "sibling-task", 1L), sharedPool, 10_000L, 1_000L, 100L, 0L);
            CapacityLease headOwnFill = bHead.tryAcquireLease(3_000L, 1L, 1L, "src", false);
            assertNotNull(headOwnFill);
            CapacityLease tempTight = bFiller.tryAcquireLease(6_500L, 1L, 1L, "src", false);
            assertNotNull(tempTight); // sharedPool occupied = 9_500 / 10_000
            assertNull(bHead.tryAcquireLease(1_000L, 1L, 1L, "src", true)); // fits task (3000+1000<=4000), fails agent pool -> head of waitingTasks!
            assertNull(bSibling.tryAcquireLease(2_000L, 1L, 1L, "src", true)); // queued behind head-task
            tempTight.release(tempTight.getHolderVersion()); // free agent pool
            // Now head-task requests 2000B -> fails its OWN task cap (3000+2000 > 4000) -> MUST yield queue head so sibling-task succeeds!
            assertNull(bHead.tryAcquireLease(2_000L, 1L, 1L, "src", true));
            CapacityLease siblingAcquired = bSibling.tryAcquireLease(2_000L, 1L, 1L, "src", true);
            assertNotNull(siblingAcquired, "Sibling task must not be blocked when prior head task is stuck on its own task-level budget");

            // 4. S1: Active slow target writer protects older concurrent partition lease past 30s grace in onTargetEventsCompleted
            java.util.concurrent.atomic.AtomicLong nanoClock = new java.util.concurrent.atomic.AtomicLong(1_000_000_000L);
            MonotonicClock mockClock = new MonotonicClock() {
                @Override public long nanoTime() { return nanoClock.get(); }
                @Override public long currentTimeMillis() { return nanoClock.get() / 1_000_000L; }
            };
            TaskThrottleRuntime slowWriteRt = new TaskThrottleRuntime(
                    new TaskRunKey("t1", "sync", "slow-part-task", 1L),
                    new AgentMemoryBudgetPool(64L * 1024 * 1024, 100_000L, 10_000L, 0L, mockClock),
                    mockClock, true);
            slowWriteRt.registerTopology(Map.of("src-1", java.util.Set.of("tgt-1")));
            CapacityLease partALease = slowWriteRt.getInFlightBudget().tryAcquireLease(
                    4_096L, 10L, 1L, "src-1", "src-1", 1L, java.util.Set.of("tgt-1"), false);
            assertNotNull(partALease);
            @SuppressWarnings("unchecked")
            Map<String, AtomicInteger> activeWriters =
                    (Map<String, AtomicInteger>) ReflectionTestUtils.getField(slowWriteRt, "activeTargetWriters");
            activeWriters.put("tgt-1", new AtomicInteger(1)); // Partition A still actively writing on tgt-1!
            TapdataEvent fastDoneEv = new TapdataEvent();
            TaskThrottleRuntime.attachLeaseInfo(fastDoneEv, "done-lease", "src-1", 5L);
            slowWriteRt.onTargetEventsCompleted("tgt-1", List.of(fastDoneEv)); // marks observedBehind
            nanoClock.addAndGet(TimeUnit.SECONDS.toNanos(45L));
            slowWriteRt.onTargetEventsCompleted("tgt-1", List.of(fastDoneEv));
            assertNotNull(slowWriteRt.getInFlightBudget().getLease(partALease.getLeaseId()),
                    "Older partition lease must NOT be reclaimed while target still has an active slow writer");
            activeWriters.get("tgt-1").set(0);
            slowWriteRt.onTargetEventsCompleted("tgt-1", List.of(fastDoneEv));
            nanoClock.addAndGet(TimeUnit.SECONDS.toNanos(35L));
            slowWriteRt.onTargetEventsCompleted("tgt-1", List.of(fastDoneEv));
            assertNull(slowWriteRt.getInFlightBudget().getLease(partALease.getLeaseId()),
                    "Once active target writers finish, stale older lease reclaims normally after grace");

            // 5. S5-2 & S5-7: Placeholder migration preserves batchSeq monotonicity, and fenced directive clears sampleSeq tracking
            this.registry.registerRunningTask("task-ph-seq", "t1", "sync");
            TaskThrottleRuntime ph = this.registry.openRuntime(new TaskRunKey("t1", "sync", "task-ph-seq", 0L), null, false);
            ph.advanceBatchSeqAtLeast(42L);
            this.registry.applyDelta(AgentThrottleDeltaResponse.builder()
                    .cursor(10L)
                    .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                            .tenantId("t1").taskKind("sync").taskId("task-ph-seq")
                            .authorizedRunEpoch(1L).protectedRun(true).policy(cdcPol).build()))
                    .build());
            TaskThrottleRuntime migratedRt = this.registry.getActive("task-ph-seq");
            assertNotNull(migratedRt);
            assertTrue(migratedRt.currentBatchSeq() >= 42L,
                    "Migrated runtime must inherit batchSeq watermark from placeholder instead of resetting to 1");
            this.registry.applyDelta(AgentThrottleDeltaResponse.builder()
                    .cursor(11L)
                    .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                            .tenantId("t1").taskKind("sync").taskId("task-ph-seq")
                            .authorizedRunEpoch(2L).fenced(true).build()))
                    .build());
            @SuppressWarnings("unchecked")
            Map<String, Long> seqMap = (Map<String, Long>) ReflectionTestUtils.getField(this.registry, "maxSampleSeqByTaskEpoch");
            assertFalse(seqMap.keySet().stream().anyMatch(k -> k.startsWith("task-ph-seq:")),
                    "Fenced directive must clean up sampleSeq high-water entries for displaced task");
        } finally {
            try (var walk = java.nio.file.Files.walk(injectedWorkDir)) {
                walk.sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
                    try {
                        java.nio.file.Files.deleteIfExists(p);
                    } catch (java.io.IOException ignored) {
                    }
                });
            }
        }
    }

    @Test
    void engineStartupResumeRegistersCapabilityFirstRetriesTransientFailureRecoversEpochAndSkipsRejectedTask() throws Exception {
        TaskThrottleRuntimeRegistry resumeReg = new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
        resumeReg.setAgentId("agent-startup-a");
        // Seed a pending prior-epoch stop evidence to verify flush-before-resume ordering
        TaskThrottleStopEvidenceDto priorEv = resumeReg.signStopEvidence(TaskThrottleStopEvidenceDto.builder()
                .taskId("65f000000000000000000996")
                .oldAgentId("agent-startup-a")
                .oldRunEpoch(1L)
                .evidenceRef("prior-ev-1")
                .observedAt(1_700_000_000_000L)
                .writeSettled(true)
                .build());
        resumeReg.requeueStopEvidence(priorEv);

        List<String> callOrder = java.util.Collections.synchronizedList(new ArrayList<>());
        AtomicInteger resumeCalls = new AtomicInteger(0);
        ClientMongoOperator startupMongo = mock(ClientMongoOperator.class);
        // 1st attempt: capability registration fails transiently -> must retry
        AtomicBoolean capFailedOnce = new AtomicBoolean(false);
        when(startupMongo.postOne(any(), eq(AgentThrottleSyncClient.RESOURCE_CAPABILITIES), eq(Object.class)))
                .thenAnswer(inv -> {
                    callOrder.add("capabilities");
                    if (capFailedOnce.compareAndSet(false, true)) {
                        throw new RuntimeException("TM temporarily down on boot");
                    }
                    return Map.of("ok", 1);
                });
        when(startupMongo.postOne(any(), eq(AgentThrottleSyncClient.RESOURCE_STOP_EVIDENCE), eq(Object.class)))
                .thenAnswer(inv -> {
                    callOrder.add("stop-evidence");
                    return Map.of("ok", 1);
                });
        TaskThrottlePolicyDto resumedPolicy = TaskThrottlePolicyDto.builder()
                .tenantId("t1").taskKind("sync").taskId("65f000000000000000000996").desiredVersion(2L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(150L).build()))
                .build();
        when(startupMongo.postOne(any(), eq(AgentThrottleSyncClient.RESOURCE_RESUME_AUTHORIZE),
                eq(com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeResponse.class)))
                .thenAnswer(inv -> {
                    callOrder.add("resume-authorize");
                    Map<String, Object> body = inv.getArgument(0);
                    String taskIdArg = String.valueOf(body.get("taskId"));
                    if ("65f000000000000000000999".equals(taskIdArg)) {
                        throw new RuntimeException("Persistent TM 503 for retry-cap test");
                    }
                    assertEquals(1L, ((Number) body.get("expectedRunEpoch")).longValue(),
                            "Agent startup resume request must carry snapshot expectedRunEpoch");
                    if ("65f000000000000000000997".equals(taskIdArg)) {
                        // Case 3: Definitively rejected (reassigned to agent-b) -> must NOT start locally!
                        return com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeResponse.builder()
                                .allowed(false).retryable(false).reason("Reassigned to agent-b").build();
                    }
                    int n = resumeCalls.incrementAndGet();
                    if (n == 1) {
                        // Case 4: Transient network failure on 1st resume-authorize call -> must retry!
                        throw new RuntimeException("Transient 503 during TM rolling upgrade");
                    }
                    return com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeResponse.builder()
                            .allowed(true).retryable(false).protectedRun(true).runEpoch(2L).policy(resumedPolicy).build();
                });

        AgentThrottleSyncClient syncClient = new AgentThrottleSyncClient(startupMongo, resumeReg);
        List<TaskDto> startedTasks = java.util.Collections.synchronizedList(new ArrayList<>());
        TapdataTaskScheduler startupSched = new TapdataTaskScheduler() {
            @Override
            public void sendStartTask(TaskDto taskDto) {
                startedTasks.add(taskDto);
            }

            @Override
            protected long computeStartupResumeBackoffMillis(int attempt) {
                return 20L; // Fast backoff for deterministic unit test
            }

            @Override
            protected int maxStartupResumeRetryAttempts() {
                return 2;
            }

            @Override
            protected String resolveCurrentWorkerSingletonLock() {
                return "unit-lock-a";
            }
        };
        ReflectionTestUtils.setField(startupSched, "agentThrottleSyncClient", syncClient);

        try {
            @SuppressWarnings("unchecked")
            Map<String, TaskDto> pendingMap =
                    (Map<String, TaskDto>) ReflectionTestUtils.getField(startupSched, "engineStartPendingTaskMap");
            @SuppressWarnings("unchecked")
            Map<String, Object> activeClients =
                    (Map<String, Object>) ReflectionTestUtils.getField(startupSched, "taskClientMap");

            // Protected task 996: 1st call fails on capability registration (retry queued) -> 2nd fails on resume-authorize (retry queued) -> 3rd succeeds!
            TaskDto protectedTask = new TaskDto();
            protectedTask.setId(new ObjectId("65f000000000000000000996"));
            protectedTask.setName("protected-resume-task");
            protectedTask.setType("initial_sync+cdc");
            protectedTask.setSyncType("sync");
            protectedTask.setAttrs(new java.util.HashMap<>(Map.of("throttleProtected", true, "throttleRunEpoch", 1L)));
            pendingMap.put("65f000000000000000000996", protectedTask);

            assertFalse((Boolean) ReflectionTestUtils.invokeMethod(startupSched, "processSingleEngineStartupTask", protectedTask));
            assertEquals(0, startedTasks.size());

            @SuppressWarnings("unchecked")
            java.util.concurrent.LinkedBlockingQueue<TaskDto> startupQueue =
                    (java.util.concurrent.LinkedBlockingQueue<TaskDto>) ReflectionTestUtils.getField(startupSched, "engineStartTaskQueue");
            TaskDto retry1 = startupQueue.poll(2, TimeUnit.SECONDS);
            assertNotNull(retry1, "Transient capability failure must schedule retry back into engineStartTaskQueue");
            assertFalse((Boolean) ReflectionTestUtils.invokeMethod(startupSched, "processSingleEngineStartupTask", retry1));
            assertEquals(0, startedTasks.size());

            TaskDto retry2 = startupQueue.poll(2, TimeUnit.SECONDS);
            assertNotNull(retry2, "Transient resume-authorize failure must schedule retry back into engineStartTaskQueue");
            assertTrue((Boolean) ReflectionTestUtils.invokeMethod(startupSched, "processSingleEngineStartupTask", retry2));
            assertEquals(1, startedTasks.size());
            assertEquals(2L, startedTasks.get(0).getAttrs().get("throttleRunEpoch"),
                    "Resumed task must launch with newly advanced runEpoch=2 from TM");
            assertEquals(resumedPolicy, startedTasks.get(0).getAttrs().get("throttlePolicy"));
            // Verify strict ordering: capabilities registered & prior stop evidence flushed BEFORE resume-authorize
            int firstCapSuccessIdx = callOrder.lastIndexOf("capabilities");
            int stopEvIdx = callOrder.indexOf("stop-evidence");
            int firstResumeIdx = callOrder.indexOf("resume-authorize");
            assertTrue(firstCapSuccessIdx >= 0 && firstCapSuccessIdx < firstResumeIdx);
            assertTrue(stopEvIdx > firstCapSuccessIdx && stopEvIdx < firstResumeIdx);

            // [R1 Engine Guard] Task queued at startup, then started normally at epoch=2 BEFORE queued entry is polled
            // (either removed from engineStartPendingTaskMap or present in taskClientMap) -> stale entry MUST be skipped without calling TM!
            int resumeCallsBeforeStaleQueue = resumeCalls.get();
            TaskDto staleQueuedByPendingRemoval = new TaskDto();
            staleQueuedByPendingRemoval.setId(new ObjectId("65f00000000000000000099a"));
            staleQueuedByPendingRemoval.setName("already-handled-by-normal-start");
            staleQueuedByPendingRemoval.setAttrs(new java.util.HashMap<>(Map.of("throttleProtected", true, "throttleRunEpoch", 1L)));
            // Not in pendingMap (simulating StartTaskOperation finally removal)
            assertFalse((Boolean) ReflectionTestUtils.invokeMethod(startupSched, "processSingleEngineStartupTask", staleQueuedByPendingRemoval));
            assertEquals(resumeCallsBeforeStaleQueue, resumeCalls.get(),
                    "Queued entry removed from engineStartPendingTaskMap must be skipped before calling resume-authorize");

            TaskDto staleQueuedAlreadyRunning = new TaskDto();
            staleQueuedAlreadyRunning.setId(new ObjectId("65f00000000000000000099b"));
            staleQueuedAlreadyRunning.setName("already-running-in-taskClientMap");
            staleQueuedAlreadyRunning.setAttrs(new java.util.HashMap<>(Map.of("throttleProtected", true, "throttleRunEpoch", 1L)));
            pendingMap.put("65f00000000000000000099b", staleQueuedAlreadyRunning);
            activeClients.put("65f00000000000000000099b", mock(io.tapdata.flow.engine.V2.task.TaskClient.class));
            assertFalse((Boolean) ReflectionTestUtils.invokeMethod(startupSched, "processSingleEngineStartupTask", staleQueuedAlreadyRunning));
            assertEquals(resumeCallsBeforeStaleQueue, resumeCalls.get(),
                    "Queued entry whose task is already in taskClientMap must be skipped before calling resume-authorize");
            assertFalse(pendingMap.containsKey("65f00000000000000000099b"));
            activeClients.remove("65f00000000000000000099b");

            // Case 3: Rejected task (reassigned to agent-b) must NOT invoke sendStartTask and must NOT schedule further retries!
            TaskDto rejectedTask = new TaskDto();
            rejectedTask.setId(new ObjectId("65f000000000000000000997"));
            rejectedTask.setName("reassigned-task");
            rejectedTask.setAttrs(new java.util.HashMap<>(Map.of("throttleProtected", true, "throttleRunEpoch", 1L)));
            pendingMap.put("65f000000000000000000997", rejectedTask);
            assertFalse((Boolean) ReflectionTestUtils.invokeMethod(startupSched, "processSingleEngineStartupTask", rejectedTask));
            assertEquals(1, startedTasks.size(), "Rejected task must never be started locally");
            assertFalse(pendingMap.containsKey("65f000000000000000000997"));

            // [R5 Retry Cap] Persistent transient failures stop retrying & release pending ping once maxStartupResumeRetryAttempts (2) is exceeded
            TaskDto cappedTask = new TaskDto();
            cappedTask.setId(new ObjectId("65f000000000000000000999"));
            cappedTask.setName("capped-retry-task");
            cappedTask.setAttrs(new java.util.HashMap<>(Map.of("throttleProtected", true, "throttleRunEpoch", 5L)));
            pendingMap.put("65f000000000000000000999", cappedTask);
            assertFalse((Boolean) ReflectionTestUtils.invokeMethod(startupSched, "processSingleEngineStartupTask", cappedTask));
            TaskDto capRetry1 = startupQueue.poll(2, TimeUnit.SECONDS);
            assertNotNull(capRetry1);
            assertFalse((Boolean) ReflectionTestUtils.invokeMethod(startupSched, "processSingleEngineStartupTask", capRetry1));
            TaskDto capRetry2 = startupQueue.poll(2, TimeUnit.SECONDS);
            assertNotNull(capRetry2);
            // 3rd failure exceeds maxStartupResumeRetryAttempts=2 -> removed from pendingMap and no longer queued!
            assertFalse((Boolean) ReflectionTestUtils.invokeMethod(startupSched, "processSingleEngineStartupTask", capRetry2));
            assertFalse(pendingMap.containsKey("65f000000000000000000999"),
                    "Exceeding maxStartupResumeRetryAttempts must remove task from engineStartPendingTaskMap");
            assertNull(startupQueue.poll(60, TimeUnit.MILLISECONDS));

            // [R2] HazelcastTargetPdkBaseNode.isTargetStoppingForThrottleCancel returns true when Jet job left RUNNING,
            //      and conservatively returns false when Jet job lookup throws
            com.tapdata.tm.commons.dag.nodes.DatabaseNode r2DbNode = new com.tapdata.tm.commons.dag.nodes.DatabaseNode();
            r2DbNode.setId("tgt-r2");
            r2DbNode.setName("tgt-r2");
            DataProcessorContext r2Ctx = DataProcessorContext.newBuilder().withTaskDto(protectedTask).withNode(r2DbNode).build();
            io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode targetNode =
                    new io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode(r2Ctx) {
                        @Override
                        public boolean isRunning() {
                            return true;
                        }
                    };
            com.hazelcast.jet.core.Processor.Context jetCtx = mock(com.hazelcast.jet.core.Processor.Context.class);
            com.hazelcast.core.HazelcastInstance hzInst = mock(com.hazelcast.core.HazelcastInstance.class);
            com.hazelcast.jet.JetService jetSvc = mock(com.hazelcast.jet.JetService.class);
            com.hazelcast.jet.Job suspendedJob = mock(com.hazelcast.jet.Job.class);
            when(suspendedJob.getStatus()).thenReturn(com.hazelcast.jet.core.JobStatus.SUSPENDED);
            when(jetCtx.hazelcastInstance()).thenReturn(hzInst);
            when(jetCtx.jobId()).thenReturn(77L);
            when(hzInst.getJet()).thenReturn(jetSvc);
            when(jetSvc.getJob(77L)).thenReturn(suspendedJob);
            ReflectionTestUtils.setField(targetNode, "jetContext", jetCtx);
            Thread.currentThread().interrupt();
            try {
                assertEquals(Boolean.TRUE, ReflectionTestUtils.invokeMethod(targetNode, "isTargetStoppingForThrottleCancel"));

                when(hzInst.getJet()).thenThrow(new RuntimeException("Jet service lookup failed"));
                Boolean stoppingOnJetError = ReflectionTestUtils.invokeMethod(targetNode, "isTargetStoppingForThrottleCancel");
                assertEquals(Boolean.FALSE, stoppingOnJetError,
                        "Jet job lookup failure while node isRunning()=true must conservatively return false");
            } finally {
                Thread.interrupted();
            }

            // Unprotected task still starts directly with zero control-plane roundtrip
            TaskDto plainTask = new TaskDto();
            plainTask.setId(new ObjectId("65f000000000000000000998"));
            plainTask.setName("plain-unthrottled-task");
            assertTrue((Boolean) ReflectionTestUtils.invokeMethod(startupSched, "processSingleEngineStartupTask", plainTask));
            assertEquals(2, startedTasks.size());
        } finally {
            startupSched.destroy();
        }
    }

    @Test
    void fullSyncReconcileFencesMultiHopOrphanedRuntimeProtectsNewRuntimeOnOutOfOrderPullAndSkipsIncompleteDelta() {
        AtomicLong monoNanos = new AtomicLong(10_000_000_000L);
        MonotonicClock mockClock = new MonotonicClock() {
            @Override
            public long nanoTime() {
                return monoNanos.get();
            }

            @Override
            public long currentTimeMillis() {
                return monoNanos.get() / 1_000_000L;
            }
        };
        TaskThrottleRuntimeRegistry reg = new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), mockClock);
        reg.setAgentId("agent-a");

        TaskThrottlePolicyDto cdcPol = TaskThrottlePolicyDto.builder()
                .tenantId("t1").taskKind("sync").taskId("task-abc")
                .desiredVersion(1L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))
                .build();

        // 1) A opens protected runtime at t=10s (epoch=1), plus an unprotected epoch=0 placeholder for an unthrottled task
        TaskThrottleRuntime orphanA = reg.openRuntime(new TaskRunKey("t1", "sync", "task-abc", 1L), cdcPol, true);
        TaskThrottleRuntime unprotected = reg.openRuntime(new TaskRunKey("t1", "sync", "task-unthrottled", 0L), null, false);
        TaskThrottleRuntime stillOwnedByA = reg.openRuntime(
                new TaskRunKey("t1", "sync", "task-still-a", 2L),
                TaskThrottlePolicyDto.builder().tenantId("t1").taskKind("sync").taskId("task-still-a").desiredVersion(1L)
                        .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build())).build(),
                true);

        // 2) Failed pull or null/incomplete response MUST NOT fence anything
        ClientMongoOperator flakyMongo = mock(ClientMongoOperator.class);
        AgentThrottleSyncClient syncClient = new AgentThrottleSyncClient(flakyMongo, reg);
        when(flakyMongo.findOne(org.mockito.ArgumentMatchers.<Map<String, Object>>any(), eq(AgentThrottleSyncClient.RESOURCE_DELTA), eq(AgentThrottleDeltaResponse.class)))
                .thenThrow(new RuntimeException("TM network timeout"))
                .thenReturn(null);
        assertFalse(syncClient.pullDeltaAndApply());
        assertFalse(orphanA.isFenced(), "Failed pullDelta must skip fullSync reconciliation");
        assertTrue(syncClient.pullDeltaAndApply());
        assertFalse(orphanA.isFenced(), "Null delta response must skip fullSync reconciliation");
        reg.applyDelta(AgentThrottleDeltaResponse.builder().cursor(5L).fullSync(true).directives(null).build(),
                monoNanos.addAndGet(1_000_000_000L));
        assertFalse(orphanA.isFenced(), "Incomplete delta with null directives must skip fullSync reconciliation");

        // 3) Out-of-order HTTP race: pull starts at t=20s BEFORE task-new-after-pull opens at t=21s!
        long pullStartNanos = monoNanos.addAndGet(10_000_000_000L); // 20s
        monoNanos.addAndGet(1_000_000_000L); // 21s -> newly authorized task opens locally AFTER pull started
        TaskThrottleRuntime newlyStarted = reg.openRuntime(
                new TaskRunKey("t1", "sync", "task-new-after-pull", 1L),
                TaskThrottlePolicyDto.builder().tenantId("t1").taskKind("sync").taskId("task-new-after-pull").desiredVersion(1L)
                        .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build())).build(),
                true);

        // Simulate A->B->C handoff: fullSync delta from TM only lists task-still-a (task-abc moved A->B->C so neither active nor previousAgentId=A)
        AgentThrottleDeltaResponse fullSyncDelta = AgentThrottleDeltaResponse.builder()
                .schemaVersion(1)
                .cursor(8L)
                .fullSync(true)
                .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                        .tenantId("t1").taskKind("sync").taskId("task-still-a")
                        .authorizedRunEpoch(2L).protectedRun(true).fenced(false)
                        .policy(stillOwnedByA.getLatestPolicyDto())
                        .build()))
                .build();
        reg.applyDelta(fullSyncDelta, pullStartNanos);

        assertTrue(orphanA.isFenced(), "A->B->C orphaned protected runtime on reconnected Agent A MUST be fenced on fullSync");
        assertFalse(stillOwnedByA.isFenced(), "Active runtime still owned by Agent A must remain unfenced");
        assertFalse(newlyStarted.isFenced(), "Runtime created AFTER pullStartedMonoNanos must NOT be fenced by out-of-order fullSync response");
        assertFalse(unprotected.isFenced(), "Unprotected epoch=0 runtime must NEVER be fenced by fullSync reconciliation");
        @SuppressWarnings("unchecked")
        Map<String, Long> seqMap = (Map<String, Long>) ReflectionTestUtils.getField(reg, "maxSampleSeqByTaskEpoch");
        assertFalse(seqMap.keySet().stream().anyMatch(k -> k.startsWith("task-abc:")));
    }

    @Test
    void unknownBytesFallbackSlicesWithinBurstAndReslicesSplittableChunksOnBothDimensionsAndEndpointsUntilSingleRecordOverdraft() throws Exception {
        AtomicLong fakeNanos = new AtomicLong(1_000_000_000L);
        MonotonicClock fastClock = new MonotonicClock() {
            @Override
            public long nanoTime() {
                // Auto-advance slightly on each poll so token bucket waits never block real wall time in unit test
                return fakeNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(250L));
            }

            @Override
            public long currentTimeMillis() {
                return fakeNanos.get() / 1_000_000L;
            }
        };
        AgentMemoryBudgetPool pool = new AgentMemoryBudgetPool(64L * 1024 * 1024, 200_000L, 8_192L, 0L, fastClock);
        TaskThrottleRuntime rt = new TaskThrottleRuntime(new TaskRunKey("t1", "sync", "task-slice-fallback", 1L), pool, fastClock, true);

        // Configure FULL BYTES = 4096 B/s ONLY (QPS disabled): 1s burst = 4096B (4 unknown records @ 1024B), 5s atomic limit = 20480B (20 records)
        rt.applyPolicy(TaskThrottlePolicyDto.builder()
                .taskId("task-slice-fallback").desiredVersion(1L)
                .phases(Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).bytesPerSec(4_096L).build()))
                .build(), "agent-1", null);

        // Build 25 deeply-nested records (> 64 depth) so meterFullBatch hits MeterBudgetExceededException -> estimatedBytes == null!
        List<TapRecordEvent> deepEvents = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            Map<String, Object> nested = Map.of("leaf", i);
            for (int d = 0; d < 70; d++) {
                nested = Map.of("d" + d, nested);
            }
            deepEvents.add(TapInsertRecordEvent.create().init().table("deep_t").after(nested));
        }

        // 1) Source admitSourceBatch with unknown bytes MUST slice into <= 4 records per slice (never 25-record mega-overdraft!)
        List<Integer> sourceSliceSizes = new ArrayList<>();
        TaskThrottleRuntime.AdmitOutcome srcOut = rt.admitSourceBatch(
                "src-1", "ep-1", ThrottlePhase.FULL, deepEvents,
                e -> ((TapRecordEvent) e).getTableId(), () -> false,
                slice -> {
                    sourceSliceSizes.add(slice.events().size());
                    if (slice.lease() != null) {
                        slice.lease().release(slice.lease().getHolderVersion());
                    }
                });
        assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED, srcOut);
        assertEquals(25, sourceSliceSizes.stream().mapToInt(Integer::intValue).sum());
        assertTrue(sourceSliceSizes.stream().allMatch(sz -> sz <= 4),
                "Unknown-bytes FULL source batch must slice by 1024B/record <= 4096B burst, got: " + sourceSliceSizes);

        // 2) Target executeTargetWriteChunked (splittable=true) with unknown bytes MUST also slice into <= 4 records!
        List<Integer> targetSliceSizes = new ArrayList<>();
        rt.executeTargetWriteChunked(
                "tgt-1", "ep-1", ThrottlePhase.FULL, deepEvents,
                e -> ((TapRecordEvent) e).getTableId(), true, () -> false,
                chunk -> targetSliceSizes.add(chunk.size()));
        assertEquals(25, targetSliceSizes.stream().mapToInt(Integer::intValue).sum());
        assertTrue(targetSliceSizes.stream().allMatch(sz -> sz <= 4),
                "Unknown-bytes FULL target batch must slice by 1024B/record <= 4096B burst, got: " + targetSliceSizes);

        // 3) Finite termination & mid-flight QPS/BYTES tightening reslice:
        //    Configure FULL BYTES = 1000 B/s (5s atomic limit = 5000 B) & QPS = 1 /s (5s atomic limit = 5 events).
        //    Feed 6 splittable records where each single record is ~8000 B (> 5000 B 5s atomic limit!):
        //    slicing / reslicing halves down to 1 record (splittable=false), admitting each single record via overdraft without infinite loop!
        List<TapRecordEvent>indivisibleOversizeRecords = new ArrayList<>();
        String bigPayload = "X".repeat(8_000);
        for (int i = 0; i < 6; i++) {
            indivisibleOversizeRecords.add(TapInsertRecordEvent.create().init().table("big_t").after(Map.of("id", i, "p", bigPayload)));
        }
        rt.applyPolicy(TaskThrottlePolicyDto.builder()
                .taskId("task-slice-fallback").desiredVersion(2L)
                .phases(Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).bytesPerSec(1_000L).eventsPerSec(1L).build()))
                .build(), "agent-1", null);

        List<Integer> haltedToOneSrc = new ArrayList<>();
        assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED, rt.admitSourceBatch(
                "src-1", "ep-1", ThrottlePhase.FULL, indivisibleOversizeRecords,
                e -> ((TapRecordEvent) e).getTableId(), () -> false,
                slice -> {
                    haltedToOneSrc.add(slice.events().size());
                    if (slice.lease() != null) {
                        slice.lease().release(slice.lease().getHolderVersion());
                    }
                }));
        assertEquals(List.of(1, 1, 1, 1, 1, 1), haltedToOneSrc,
                "Source reslicing must terminate at single-record overdraft when every record > 5s atomic limit");
        assertEquals(0L, rt.getInFlightBudget().snapshot().usedBytes(), "Resliced attempts must never leak InFlightBudget leases");

        List<Integer> haltedToOneTgt = new ArrayList<>();
        rt.executeTargetWriteChunked(
                "tgt-1", "ep-1", ThrottlePhase.FULL, indivisibleOversizeRecords,
                e -> ((TapRecordEvent) e).getTableId(), true, () -> false,
                chunk -> haltedToOneTgt.add(chunk.size()));
        assertEquals(List.of(1, 1, 1, 1, 1, 1), haltedToOneTgt,
                "Target reslicing must terminate at single-record overdraft when every record > 5s atomic limit");

        // Also force mid-flight QPS hot-tightening right after initial probe (probe saw QPS=1000 -> slice=12, then hot-updated to QPS=1 -> 5s max=5)
        rt.applyPolicy(TaskThrottlePolicyDto.builder()
                .taskId("task-slice-fallback").desiredVersion(3L)
                .phases(Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(1_000L).build()))
                .build(), "agent-1", null);
        List<TapRecordEvent> twelveSmall = insertEvents(12);
        AtomicBoolean tightenedOnce = new AtomicBoolean(false);
        List<Integer> qpsResliced = new ArrayList<>();
        rt.executeTargetWriteChunked(
                "tgt-1", "ep-1", ThrottlePhase.FULL, twelveSmall,
                e -> {
                    if (tightenedOnce.compareAndSet(false, true)) {
                        // Hot-lower QPS to 1/s (5s atomic limit = 5) right after probe so first 12-event chunk hits QPS EXCEEDS_ATOMIC_LIMIT!
                        rt.applyPolicy(TaskThrottlePolicyDto.builder()
                                .taskId("task-slice-fallback").desiredVersion(4L)
                                .phases(Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(1L).build()))
                                .build(), "agent-1", null);
                    }
                    return ((TapRecordEvent) e).getTableId();
                },
                true, () -> false,
                chunk -> qpsResliced.add(chunk.size()));
        assertEquals(12, qpsResliced.stream().mapToInt(Integer::intValue).sum());
        assertTrue(qpsResliced.stream().allMatch(sz -> sz <= 5),
                "Mid-flight QPS tightening must reslice splittable chunk below 5s QPS atomic limit (5), got: " + qpsResliced);

        // 4) Non-splittable transactional write (exactly-once admitTargetAtomicWriteBeforeTransaction) preserves whole-batch overdraft!
        assertDoesNotThrow(() -> rt.admitTargetAtomicWriteBeforeTransaction(
                "tgt-1", "ep-1", ThrottlePhase.FULL, twelveSmall,
                e -> ((TapRecordEvent) e).getTableId(), () -> false));
    }

    @Test
    void partitionParallelReadKeepsFullTelemetryDuringInitialSyncAndStopsFullZeroEmissionOnlyAfterSnapshotCompletion() throws Exception {
        AtomicLong fakeNanos = new AtomicLong(5_000_000_000L);
        MonotonicClock clock = new MonotonicClock() {
            @Override
            public long nanoTime() {
                return fakeNanos.get();
            }

            @Override
            public long currentTimeMillis() {
                return fakeNanos.get() / 1_000_000L;
            }
        };
        AgentMemoryBudgetPool pool = new AgentMemoryBudgetPool(64L * 1024 * 1024, 200_000L, 8_192L, 0L, clock);
        TaskThrottleRuntime rt = new TaskThrottleRuntime(new TaskRunKey("t1", "sync", "task-part-full-end", 1L), pool, clock, true);
        rt.registerTopology(Map.of("src-1", java.util.Set.of("tgt-1")));
        rt.applyPolicy(TaskThrottlePolicyDto.builder()
                .taskId("task-part-full-end").desiredVersion(1L)
                .phases(Map.of(
                        ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(1_000L).build(),
                        ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(1_000L).build()))
                .build(), "agent-1", null);
        fakeNanos.addAndGet(TimeUnit.SECONDS.toNanos(1L));

        // 1) Partition parallel read starts CDC stream FIRST, then FULL partitions run concurrently
        rt.admitSourceBatch("src-1", "ep-1", ThrottlePhase.CDC, insertEvents(2),
                e -> ((TapRecordEvent) e).getTableId(), () -> false,
                s -> { if (s.lease() != null) s.lease().release(s.lease().getHolderVersion()); });
        rt.executeTargetWriteChunked("tgt-1", "ep-1", ThrottlePhase.CDC, insertEvents(2),
                e -> ((TapRecordEvent) e).getTableId(), true, () -> false, chunk -> {});

        rt.admitSourceBatch("src-1", "ep-1", ThrottlePhase.FULL, insertEvents(3),
                e -> ((TapRecordEvent) e).getTableId(), () -> false,
                s -> { if (s.lease() != null) s.lease().release(s.lease().getHolderVersion()); });
        rt.executeTargetWriteChunked("tgt-1", "ep-1", ThrottlePhase.FULL, insertEvents(3),
                e -> ((TapRecordEvent) e).getTableId(), true, () -> false, chunk -> {});

        fakeNanos.addAndGet(TimeUnit.SECONDS.toNanos(5L));
        List<TaskThrottleTelemetrySample> activeWindow = rt.snapshotAndRollTelemetry();
        assertEquals(2L, activeWindow.stream().filter(s -> s.getPhase() == ThrottlePhase.FULL).count());

        // 2) Idle window DURING initial sync (snapshot NOT completed yet, even though CDC already ran!):
        //    FULL INPUT & OUTPUT slots MUST still emit valid 0-rate telemetry (no coverage gap!)
        fakeNanos.addAndGet(TimeUnit.SECONDS.toNanos(5L));
        List<TaskThrottleTelemetrySample> midFullIdleWindow = rt.snapshotAndRollTelemetry();
        assertEquals(2L, midFullIdleWindow.stream()
                .filter(s -> s.getPhase() == ThrottlePhase.FULL && s.getAdmittedEvents() == 0L
                        && Long.valueOf(0L).equals(s.getEstimatedAdmittedBytes()))
                .count(),
                "While snapshot is still in progress, idle FULL slots must continue reporting valid 0 rate without gaps");

        // 3) Source finishes snapshot first -> FULL INPUT stops zero-idle emission, while FULL OUTPUT stays active until target finishes!
        rt.onSourceInitialSyncCompleted("src-1");
        fakeNanos.addAndGet(TimeUnit.SECONDS.toNanos(5L));
        List<TaskThrottleTelemetrySample> sourceDoneOnlyWindow = rt.snapshotAndRollTelemetry();
        assertFalse(sourceDoneOnlyWindow.stream()
                .anyMatch(s -> s.getPhase() == ThrottlePhase.FULL && s.getDirection() == ThrottleDirection.INPUT),
                "After source snapshot completion, idle FULL INPUT must stop emitting zero-value samples");
        assertTrue(sourceDoneOnlyWindow.stream()
                .anyMatch(s -> s.getPhase() == ThrottlePhase.FULL && s.getDirection() == ThrottleDirection.OUTPUT),
                "FULL OUTPUT must stay active until target processes TapdataCompleteSnapshotEvent");

        // 4) Target processes TapdataCompleteSnapshotEvent (also verify multi-source counter in HazelcastTargetPdkBaseNode!)
        ObjectId nodeTaskOid = new ObjectId("65f00000000000000000099c");
        String nodeTaskId = nodeTaskOid.toHexString();
        TaskDto nodeTask = new TaskDto();
        nodeTask.setId(nodeTaskOid);
        nodeTask.setName("snap-end-task");
        nodeTask.setType("initial_sync+cdc");
        nodeTask.setSyncType("migrate");
        nodeTask.setDag(mock(com.tapdata.tm.commons.dag.DAG.class));
        com.tapdata.tm.commons.dag.nodes.DatabaseNode dbNode = new com.tapdata.tm.commons.dag.nodes.DatabaseNode();
        dbNode.setId("tgt-1");
        dbNode.setName("tgt-1");
        DataProcessorContext dpCtx = DataProcessorContext.newBuilder().withTaskDto(nodeTask).withNode(dbNode).build();
        TaskThrottleRuntime nodeRt = this.registry.openRuntime(new TaskRunKey("t1", "migrate", nodeTaskId, 1L), null, false);
        nodeRt.registerTopology(Map.of("src-a", java.util.Set.of("tgt-1"), "src-b", java.util.Set.of("tgt-1")));
        nodeRt.getAggregator().activateSlot(ThrottlePhase.FULL, ThrottleDirection.OUTPUT, 0L);

        Map<String, Object> gVars = com.tapdata.entity.task.config.TaskGlobalVariable.INSTANCE.getTaskGlobalVariable(nodeTaskId);
        gVars.put(String.join("_", com.tapdata.entity.task.config.TaskGlobalVariable.SOURCE_INITIAL_COUNTER_KEY, "tgt-1"),
                new AtomicInteger(2));
        io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode targetNode =
                new io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode(dpCtx) {
                    @Override
                    protected void processConnectorAfterSnapshot() {
                    }

                    @Override
                    protected void allInitialCompleteNotify() {
                    }
                };
        ReflectionTestUtils.setField(targetNode, "skipErrorTable", mock(io.tapdata.task.skiperrortable.ISkipErrorTable.class));
        ReflectionTestUtils.setField(targetNode, "syncMetricCollector", mock(io.tapdata.metric.collector.ISyncMetricCollector.class));

        // 1st source completes snapshot (remaining=1) -> FULL OUTPUT still active
        ReflectionTestUtils.invokeMethod(targetNode, "handleTapdataCompleteSnapshotEvent");
        assertEquals(1L, nodeRt.snapshotAndRollTelemetry().stream().filter(s -> s.getPhase() == ThrottlePhase.FULL).count());
        assertEquals(1L, nodeRt.snapshotAndRollTelemetry().stream().filter(s -> s.getPhase() == ThrottlePhase.FULL).count());
        // 2nd source completes snapshot (remaining=0) -> FULL OUTPUT deactivated!
        ReflectionTestUtils.invokeMethod(targetNode, "handleTapdataCompleteSnapshotEvent");
        assertEquals(0L, nodeRt.snapshotAndRollTelemetry().stream().filter(s -> s.getPhase() == ThrottlePhase.FULL).count(),
                "Once final TapdataCompleteSnapshotEvent arrives at target, FULL OUTPUT must stop emitting zero-value samples");
        com.tapdata.entity.task.config.TaskGlobalVariable.INSTANCE.removeTask(nodeTaskId);

        // Complete target on rt as well, and disable CDC throttling mid-run:
        // FULL emits 0 samples, while running CDC keeps emitting valid 0-rate samples for AC-16/AC-32 coverage!
        rt.onTargetInitialSyncCompleted("tgt-1");
        rt.applyPolicy(TaskThrottlePolicyDto.builder()
                .taskId("task-part-full-end").desiredVersion(2L)
                .phases(Map.of(
                        ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(false).build(),
                        ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(false).build()))
                .build(), "agent-1", null);
        fakeNanos.addAndGet(TimeUnit.SECONDS.toNanos(5L));
        List<TaskThrottleTelemetrySample> postSnapshotWindow = rt.snapshotAndRollTelemetry();
        assertEquals(0L, postSnapshotWindow.stream().filter(s -> s.getPhase() == ThrottlePhase.FULL).count(),
                "Completed FULL phase must emit zero telemetry samples in subsequent windows");
        assertEquals(2L, postSnapshotWindow.stream()
                .filter(s -> s.getPhase() == ThrottlePhase.CDC && Long.valueOf(0L).equals(s.getEstimatedAdmittedBytes()))
                .count(),
                "Running CDC stage must continue reporting valid 0 rate even when throttling is disabled (PRD AC-16/AC-32)");
    }

    @Test
    void localAutoRetryWithProjectedTaskWithoutDagPreservesFanOutTopologyAndLeaseAccounting() {
        ObjectId taskOid = new ObjectId("65f00000000000000000099d");
        String taskId = taskOid.toHexString();
        com.tapdata.tm.commons.dag.nodes.DatabaseNode srcNode = new com.tapdata.tm.commons.dag.nodes.DatabaseNode();
        srcNode.setId("src-fanout");
        com.tapdata.tm.commons.dag.nodes.DatabaseNode tgtA = new com.tapdata.tm.commons.dag.nodes.DatabaseNode();
        tgtA.setId("tgt-a");
        com.tapdata.tm.commons.dag.nodes.DatabaseNode tgtB = new com.tapdata.tm.commons.dag.nodes.DatabaseNode();
        tgtB.setId("tgt-b");
        com.tapdata.tm.commons.dag.DAG fanOutDag = mock(com.tapdata.tm.commons.dag.DAG.class);
        when(fanOutDag.getSourceNodes()).thenReturn(List.of(srcNode));
        when(fanOutDag.getTargetNodes()).thenReturn(List.of(tgtA, tgtB));
        when(fanOutDag.getEdges()).thenReturn(new java.util.LinkedList<>(List.of(
                new com.tapdata.tm.commons.dag.Edge("src-fanout", "tgt-a"),
                new com.tapdata.tm.commons.dag.Edge("src-fanout", "tgt-b"))));

        TaskThrottlePolicyDto policyDto = TaskThrottlePolicyDto.builder()
                .tenantId("t1").taskKind("sync").taskId(taskId).desiredVersion(1L)
                .phases(Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))
                .build();

        TaskDto initialTask = new TaskDto();
        initialTask.setId(taskOid);
        initialTask.setName("fanout-retry-task");
        initialTask.setSyncType("sync");
        initialTask.setCustomId("t1");
        initialTask.setDag(fanOutDag);
        Map<String, Object> attrs = new java.util.HashMap<>();
        attrs.put("throttleRunEpoch", 1L);
        attrs.put("throttleProtected", true);
        attrs.put("throttlePolicy", policyDto);
        initialTask.setAttrs(attrs);

        TapdataTaskScheduler scheduler = new TapdataTaskScheduler();
        ReflectionTestUtils.invokeMethod(scheduler, "openThrottleRuntimeIfConfigured", initialTask);
        assertEquals(java.util.Set.of("tgt-a", "tgt-b"),
                this.registry.getRunningTaskTopology(taskId).get("src-fanout"),
                "Initial startup must register fan-out source->targets topology");

        // Simulate local auto-retry receiving a projected TaskDto (dag == null) from safeQueryTaskById
        TaskDto projectedRetryTask = new TaskDto();
        projectedRetryTask.setId(taskOid);
        projectedRetryTask.setName("fanout-retry-task");
        projectedRetryTask.setSyncType("sync");
        projectedRetryTask.setCustomId("t1");
        projectedRetryTask.setDag(null);
        projectedRetryTask.setAttrs(new java.util.HashMap<>(attrs));

        ReflectionTestUtils.invokeMethod(scheduler, "openThrottleRuntimeIfConfigured", projectedRetryTask);
        assertEquals(java.util.Set.of("tgt-a", "tgt-b"),
                this.registry.getRunningTaskTopology(taskId).get("src-fanout"),
                "Retry with dag=null projection MUST preserve previously registered fan-out topology");

        TaskThrottleRuntime retriedRt = this.registry.getActive(taskId);
        assertNotNull(retriedRt);

        // Admit a source batch and stamp lease onto events; acking ONLY tgt-a must NOT release the lease until tgt-b also acks!
        List<TapdataEvent> emitted = new ArrayList<>();
        retriedRt.admitSourceBatch("src-fanout", "ep-1", ThrottlePhase.FULL, insertEvents(4),
                e -> ((TapRecordEvent) e).getTableId(), () -> false, slice -> {
                    for (io.tapdata.entity.event.TapEvent ev : slice.events()) {
                        TapdataEvent wrapped = new TapdataEvent();
                        wrapped.setTapEvent(ev);
                        if (slice.lease() != null) {
                            wrapped.addInfo(TaskThrottleRuntime.INFO_KEY_LEASE_ID, slice.lease().getLeaseId());
                        }
                        wrapped.addInfo(TaskThrottleRuntime.INFO_KEY_SOURCE_NODE_ID, "src-fanout");
                        wrapped.addInfo(TaskThrottleRuntime.INFO_KEY_BATCH_SEQ, slice.batchSeq());
                        emitted.add(wrapped);
                    }
                });
        assertEquals(4, emitted.size());
        assertTrue(retriedRt.getInFlightBudget().snapshot().usedRecords() > 0L);

        retriedRt.onTargetEventsCompleted("tgt-a", emitted);
        assertTrue(retriedRt.getInFlightBudget().snapshot().usedRecords() > 0L,
                "Ack from only one fan-out target (tgt-a) MUST keep source lease occupied while tgt-b is still pending");

        retriedRt.onTargetEventsCompleted("tgt-b", emitted);
        assertEquals(0L, retriedRt.getInFlightBudget().snapshot().usedRecords(),
                "Once all fan-out targets (tgt-a & tgt-b) ack, source lease must be fully released");
    }

    @Test
    void closeThrottleRuntimeOnStopAwaitsActiveWritersAndDowngradesUnsettledEvidence() throws Exception {
        TaskThrottlePolicyDto policyDto = TaskThrottlePolicyDto.builder()
                .tenantId("t1").taskKind("migrate").taskId("65f00000000000000000099e").desiredVersion(1L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))
                .build();

        // 1. Active writer DOES NOT finish within timeout -> writeSettled MUST be downgraded to false
        ObjectId unsettledOid = new ObjectId("65f00000000000000000099e");
        String unsettledId = unsettledOid.toHexString();
        TaskThrottleRuntime unsettledRt = this.registry.openRuntime(
                new TaskRunKey("t1", "migrate", unsettledId, 1L), policyDto, true);
        TaskDto unsettledTask = new TaskDto();
        unsettledTask.setId(unsettledOid);
        unsettledTask.setSyncType("migrate");
        TapdataTaskScheduler scheduler = new TapdataTaskScheduler();
        AgentThrottleSyncClient syncClient = mock(AgentThrottleSyncClient.class);
        ReflectionTestUtils.setField(scheduler, "agentThrottleSyncClient", syncClient);
        ReflectionTestUtils.setField(scheduler, "logger", org.apache.logging.log4j.LogManager.getLogger(TapdataTaskScheduler.class));

        try (TaskThrottleRuntime.ActiveWriterHandle inFlight = unsettledRt.trackActiveTargetWriter("tgt-eo")) {
            ReflectionTestUtils.invokeMethod(
                    scheduler, "closeThrottleRuntimeOnStop", unsettledTask, true, 60L, "Task stopped cleanly: STOPPED");
        }
        org.mockito.ArgumentCaptor<com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto> evCap =
                org.mockito.ArgumentCaptor.forClass(com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto.class);
        verify(syncClient, times(1)).reportStopEvidence(evCap.capture());
        assertFalse(evCap.getValue().isWriteSettled(),
                "Stop evidence MUST report writeSettled=false when an active target writer is still running past timeout");
        assertTrue(evCap.getValue().getNote().contains("did not settle"),
                "Downgraded evidence note should explain unsettled timeout");
        assertTrue(unsettledRt.isClosed(), "awaitActiveWritersSettled must mark runtime closed to block late writers");

        // 2. Active writer finishes before timeout -> closeThrottleRuntimeOnStop waits and reports writeSettled=true
        ObjectId settledOid = new ObjectId("65f00000000000000000099f");
        String settledId = settledOid.toHexString();
        TaskThrottleRuntime settledRt = this.registry.openRuntime(
                new TaskRunKey("t1", "migrate", settledId, 2L), policyDto, true);
        TaskDto settledTask = new TaskDto();
        settledTask.setId(settledOid);
        settledTask.setSyncType("migrate");

        TaskThrottleRuntime.ActiveWriterHandle draining = settledRt.trackActiveTargetWriter("tgt-eo");
        java.util.concurrent.ScheduledExecutorService releaser = java.util.concurrent.Executors.newSingleThreadScheduledExecutor();
        try {
            releaser.schedule(draining::close, 80L, TimeUnit.MILLISECONDS);
            long startMs = System.currentTimeMillis();
            ReflectionTestUtils.invokeMethod(
                    scheduler, "closeThrottleRuntimeOnStop", settledTask, true, 1_500L, "Task stopped cleanly: STOPPED");
            long elapsedMs = System.currentTimeMillis() - startMs;
            assertTrue(elapsedMs >= 50L, "closeThrottleRuntimeOnStop should wait until draining writer finishes");
        } finally {
            draining.close();
            releaser.shutdownNow();
        }
        verify(syncClient, times(2)).reportStopEvidence(evCap.capture());
        assertTrue(evCap.getValue().isWriteSettled(),
                "Stop evidence MUST report writeSettled=true once active writer completes within timeout");
        assertFalse(settledRt.hasActiveTargetWriters());

        // 3. Direct closeRuntime with no active writers reports writeSettled=true immediately
        TaskThrottleRuntime idleRt = this.registry.openRuntime(
                new TaskRunKey("t1", "migrate", "65f0000000000000000009a0", 1L), policyDto, true);
        assertNotNull(idleRt);
        com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto idleEv =
                this.registry.closeRuntime("65f0000000000000000009a0", true, "idle stop");
        assertNotNull(idleEv);
        assertTrue(idleEv.isWriteSettled());

        // 4. After closeRuntime marks runtime closed, late write attempts must cancel without invoking writer
        java.util.concurrent.atomic.AtomicBoolean invoked = new java.util.concurrent.atomic.AtomicBoolean(false);
        assertThrows(TaskThrottleRuntime.ThrottleWriteCancelledException.class, () ->
                idleRt.executeTargetWriteChunked("tgt-eo", "ep-1", ThrottlePhase.CDC, insertEvents(1),
                        e -> ((TapRecordEvent) e).getTableId(), false, () -> false, chunk -> invoked.set(true)));
        assertFalse(invoked.get(), "Closed runtime must never execute target writer callback");
    }

    @Test
    void unthrottledSupportedTaskOpensZeroEpochMeteringRuntimeAndSkipsStopEvidence() {
        TapdataTaskScheduler scheduler = new TapdataTaskScheduler();
        AgentThrottleSyncClient syncClient = mock(AgentThrottleSyncClient.class);
        ReflectionTestUtils.setField(scheduler, "agentThrottleSyncClient", syncClient);
        ReflectionTestUtils.setField(scheduler, "logger", org.apache.logging.log4j.LogManager.getLogger(TapdataTaskScheduler.class));

        // 1. Internal unsupported task kind must NOT open a metering runtime
        ObjectId hbOid = new ObjectId("65f0000000000000000009b0");
        TaskDto hbTask = new TaskDto();
        hbTask.setId(hbOid);
        hbTask.setSyncType("connHeartbeat");
        hbTask.setCustomId("t1");
        ReflectionTestUtils.invokeMethod(scheduler, "openThrottleRuntimeIfConfigured", hbTask);
        assertNull(this.registry.getActive(hbOid.toHexString()),
                "Unsupported internal task kind must skip permanent metering runtime");

        // 2. Unthrottled supported task (sync/migrate/log_collector) opens runEpoch=0L, protectedRun=false runtime
        ObjectId unthOid = new ObjectId("65f0000000000000000009b1");
        String unthId = unthOid.toHexString();
        TaskDto unthTask = new TaskDto();
        unthTask.setId(unthOid);
        unthTask.setSyncType("log_collector");
        unthTask.setCustomId("t1");
        unthTask.setAttrs(new java.util.HashMap<>());
        ReflectionTestUtils.invokeMethod(scheduler, "openThrottleRuntimeIfConfigured", unthTask);

        TaskThrottleRuntime meteringRt = this.registry.getActive(unthId);
        assertNotNull(meteringRt, "Unthrottled supported task must open permanent metering runtime");
        assertEquals(0L, meteringRt.getRunKey().getRunEpoch());
        assertEquals("logCollector", meteringRt.getRunKey().getTaskKind());
        assertFalse(meteringRt.isProtectedRun());
        assertNotNull(io.tapdata.observable.metric.throttle.ThrottleAggregatorRegistry.get(unthId));

        // Zero-lease bypass still records telemetry samples
        assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED,
                meteringRt.admitSourceBatch("src-1", "ep-1", ThrottlePhase.CDC, insertEvents(2),
                        e -> ((TapRecordEvent) e).getTableId(), () -> false, slice -> assertNull(slice.lease())));
        assertFalse(meteringRt.snapshotAndRollTelemetry().isEmpty(),
                "Unthrottled metering runtime must emit telemetry samples");

        // 3. Stale fenced or disabled directive must NOT fence or migrate an unprotected epoch=0 runtime
        this.registry.applyDelta(AgentThrottleDeltaResponse.builder()
                .cursor(10L)
                .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                        .tenantId("t1").taskKind("logCollector").taskId(unthId)
                        .authorizedRunEpoch(5L).protectedRun(false).fenced(true).build()))
                .build());
        assertFalse(meteringRt.isFenced(), "Stale fenced directive must not fence unprotected epoch=0 metering runtime");

        TaskThrottlePolicyDto disabledPolicy = TaskThrottlePolicyDto.builder()
                .tenantId("t1").taskKind("logCollector").taskId(unthId).desiredVersion(3L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(false).eventsPerSec(100L).build()))
                .build();
        this.registry.applyDelta(AgentThrottleDeltaResponse.builder()
                .cursor(11L)
                .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                        .tenantId("t1").taskKind("logCollector").taskId(unthId)
                        .authorizedRunEpoch(5L).protectedRun(false).fenced(false).policy(disabledPolicy).build()))
                .build());
        assertSame(meteringRt, this.registry.getActive(unthId),
                "Stale disabled policy must not upgrade unprotected epoch=0 runtime");
        assertTrue(this.registry.drainPendingReceipts().isEmpty());

        // 4. Stopping an unprotected metering runtime must NOT wait for writers or report stop evidence
        try (TaskThrottleRuntime.ActiveWriterHandle ignored = meteringRt.trackActiveTargetWriter("tgt-1")) {
            long t0 = System.currentTimeMillis();
            ReflectionTestUtils.invokeMethod(
                    scheduler, "closeThrottleRuntimeOnStop", unthTask, true, 1_500L, "unthrottled stop");
            assertTrue(System.currentTimeMillis() - t0 < 500L,
                    "Stopping unprotected metering runtime must not block on writer settle timeout");
        }
        assertTrue(meteringRt.isClosed());
        assertNull(this.registry.getActive(unthId));
        assertNull(io.tapdata.observable.metric.throttle.ThrottleAggregatorRegistry.get(unthId));
        verify(syncClient, never()).reportStopEvidence(any());

        // 5. Hot-enabling throttling on a running epoch=0 metering runtime still upgrades cleanly
        ObjectId hotOid = new ObjectId("65f0000000000000000009b2");
        String hotId = hotOid.toHexString();
        TaskDto hotTask = new TaskDto();
        hotTask.setId(hotOid);
        hotTask.setSyncType("sync");
        hotTask.setCustomId("t1");
        ReflectionTestUtils.invokeMethod(scheduler, "openThrottleRuntimeIfConfigured", hotTask);
        TaskThrottleRuntime initialHot = this.registry.getActive(hotId);
        assertNotNull(initialHot);
        assertEquals(0L, initialHot.getRunKey().getRunEpoch());

        TaskThrottlePolicyDto enabledPolicy = TaskThrottlePolicyDto.builder()
                .tenantId("t1").taskKind("sync").taskId(hotId).desiredVersion(1L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(50L).build()))
                .build();
        this.registry.applyDelta(AgentThrottleDeltaResponse.builder()
                .cursor(12L)
                .directives(List.of(AgentThrottleDeltaResponse.TaskDirective.builder()
                        .tenantId("t1").taskKind("sync").taskId(hotId)
                        .authorizedRunEpoch(2L).protectedRun(true).fenced(false).policy(enabledPolicy).build()))
                .build());
        TaskThrottleRuntime upgraded = this.registry.getActive(hotId);
        assertNotNull(upgraded);
        assertNotSame(initialHot, upgraded);
        assertEquals(2L, upgraded.getRunKey().getRunEpoch());
        assertTrue(upgraded.isProtectedRun());
        this.registry.closeRuntime(hotId, true, "cleanup");
    }

    private static com.tapdata.entity.TapdataShareLogEvent shareLogEvent(String tag, boolean withTapEvent) {
        com.tapdata.entity.TapdataShareLogEvent ev = new com.tapdata.entity.TapdataShareLogEvent();
        ev.addInfo("tag", tag);
        if (withTapEvent) {
            ev.setTapEvent(TapInsertRecordEvent.create().init().table("orders").after(Map.of("id", tag)));
        }
        return ev;
    }
}
