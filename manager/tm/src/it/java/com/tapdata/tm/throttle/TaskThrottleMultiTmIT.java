package com.tapdata.tm.throttle;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.logCollector.LogCollectorNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.AgentThrottleDeltaResponse;
import com.tapdata.tm.commons.throttle.AgentThrottleSignature;
import com.tapdata.tm.commons.throttle.LogPositionStatus;
import com.tapdata.tm.commons.throttle.SampleQuality;
import com.tapdata.tm.commons.throttle.TaskThrottleTelemetrySample;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import com.tapdata.tm.commons.throttle.ThrottleDimension;
import com.tapdata.tm.commons.throttle.ThrottleDirection;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import com.tapdata.tm.commons.throttle.TimeQuality;
import com.tapdata.tm.commons.throttle.WaitReason;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.throttle.dto.LogCollectorThrottleOverviewView;
import com.tapdata.tm.throttle.dto.TaskThrottleLiveStatusView;
import com.tapdata.tm.throttle.dto.TaskThrottlePolicyUpdateRequest;
import com.tapdata.tm.throttle.dto.TaskThrottlePolicyView;
import com.tapdata.tm.throttle.entity.TaskThrottleLiveStatusEntity;
import com.tapdata.tm.throttle.service.LogCollectorThrottleOverviewService;
import com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService;
import com.tapdata.tm.throttle.service.TaskThrottlePolicyService;
import com.tapdata.tm.throttle.service.TaskThrottleSampleConfigService;
import com.tapdata.tm.throttle.service.TaskThrottleTelemetryAndRankingService;
import com.tapdata.tm.utils.MongoUtils;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;

import java.security.KeyPair;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 多 TM 实例共享同一 MongoDB 且存在跨节点时钟偏差时的强一致性集成测试（L2）：
 * 1. 遥测打到 TM-A，查询（列表过滤、live-status、策略详情、日志挖掘总览）打到 TM-B 一致准确；
 * 2. TM-B 时钟落后 TM-A 60 秒时，基于 Mongo $inc 的全局 deltaSeq 不倒挂，Agent 在 TM-A 拉取不漏策略、epoch 或 fence；
 * 3. 在 TM-A 清除实时状态后，TM-B 立刻不再看到旧限速状态；
 * 4. TM-A 与 TM-B 并发更新采样间隔配置，基于 Mongo $inc 的配置版本号严格不重复。
 */
@Timeout(15)
class TaskThrottleMultiTmIT {

    private static final long BASE_TIME_MS = 1_795_000_000_000L;
    private static final long CLOCK_SKEW_MS = 60_000L; // TM-B lags TM-A by 60 seconds

    private InMemoryMongoOperations sharedMongo;

    // TM Instance A (normal clock)
    private TaskThrottleSampleConfigService sampleConfigA;
    private TaskThrottleExecutionGuardService guardA;
    private TaskThrottleTelemetryAndRankingService telemetryA;
    private TaskThrottlePolicyService policyA;

    // TM Instance B (clock lags TM-A by 60s for clock-skew tests; plus same-clock view helper)
    private TaskThrottleSampleConfigService sampleConfigB;
    private TaskThrottleExecutionGuardService guardB;
    private TaskThrottleTelemetryAndRankingService telemetryB;
    private TaskThrottlePolicyService policyB;
    private LogCollectorThrottleOverviewService overviewB;

    private TaskServiceImpl mockTaskService;
    private UserDetail rootUser;

    @BeforeEach
    void setUp() {
        sharedMongo = new InMemoryMongoOperations();
        Clock clockA = Clock.fixed(Instant.ofEpochMilli(BASE_TIME_MS), ZoneOffset.UTC);
        // For live-status cross-node reads, TM-B is within normal NTP tolerance (+2s);
        // for clock-skew deltaSeq test we also instantiate a 60s-behind TM-B policy/guard pair.
        Clock clockB = Clock.fixed(Instant.ofEpochMilli(BASE_TIME_MS + 2_000L), ZoneOffset.UTC);

        mockTaskService = mock(TaskServiceImpl.class);
        rootUser = mock(UserDetail.class);
        when(rootUser.isRoot()).thenReturn(true);
        when(rootUser.getUserId()).thenReturn("admin-1");
        when(rootUser.getCustomerId()).thenReturn("tenant-multi");
        when(rootUser.getUsername()).thenReturn("admin");

        sampleConfigA = new TaskThrottleSampleConfigService(sharedMongo.ops(), clockA);
        guardA = new TaskThrottleExecutionGuardService(sharedMongo.ops(), clockA);
        telemetryA = new TaskThrottleTelemetryAndRankingService(sharedMongo.ops(), sampleConfigA, clockA);
        policyA = new TaskThrottlePolicyService(sharedMongo.ops(), clockA);
        policyA.setExecutionGuardService(guardA);
        policyA.setTelemetryAndRankingService(telemetryA);
        policyA.setSampleConfigService(sampleConfigA);
        policyA.setTaskService(mockTaskService);

        sampleConfigB = new TaskThrottleSampleConfigService(sharedMongo.ops(), clockB);
        guardB = new TaskThrottleExecutionGuardService(sharedMongo.ops(), clockB);
        telemetryB = new TaskThrottleTelemetryAndRankingService(sharedMongo.ops(), sampleConfigB, clockB);
        policyB = new TaskThrottlePolicyService(sharedMongo.ops(), clockB);
        policyB.setExecutionGuardService(guardB);
        policyB.setTelemetryAndRankingService(telemetryB);
        policyB.setSampleConfigService(sampleConfigB);
        policyB.setTaskService(mockTaskService);

        overviewB = new LogCollectorThrottleOverviewService(sharedMongo.ops(), policyB, telemetryB, clockB);
        overviewB.setTaskService(mockTaskService);

        registerAgent(guardA, "agent-1", BASE_TIME_MS);
        registerAgent(guardA, "agent-2", BASE_TIME_MS);
    }

    @Test
    @DisplayName("多TM场景1&3：遥测打到TM-A，在TM-B查过滤/live-status/策略详情/共享挖掘总览一致；A清除后B立即可见")
    void telemetryOnNodeAIsConsistentAcrossQueriesOnNodeBAndClearedAcrossNodes() {
        ObjectId migrateOid = MongoUtils.toObjectId("66f000000000000000009001");
        String migrateId = migrateOid.toHexString();
        TaskDto migrateTask = buildTask(migrateOid, "migrate", "initial_sync+cdc", "agent-1");
        when(mockTaskService.checkExistById(eq(migrateOid), any(UserDetail.class))).thenReturn(migrateTask);

        ObjectId collectorOid = MongoUtils.toObjectId("66f000000000000000009002");
        String collectorId = collectorOid.toHexString();
        TaskDto collectorTask = buildLogCollectorTask(collectorOid, "agent-1");
        when(mockTaskService.checkExistById(eq(collectorOid), any(UserDetail.class))).thenReturn(collectorTask);
        when(mockTaskService.count(any(Query.class))).thenReturn(1L);
        when(mockTaskService.findAllDto(any(Query.class), eq(rootUser))).thenReturn(List.of(migrateTask));

        // Create policies via TM-A and authorize epoch=1
        policyA.updatePolicy("migrate", migrateId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(50L).build()))
                .build(), rootUser);
        policyA.updatePolicy("logCollector", collectorId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))
                .build(), rootUser);
        guardA.authorizeStartOrTakeover(migrateTask, "agent-1");
        guardA.authorizeStartOrTakeover(collectorTask, "agent-1");

        // Telemetry lands on TM-A ONLY
        TaskThrottleTelemetrySample migrateWaitSample = TaskThrottleTelemetrySample.builder()
                .runEpoch(1L).sampleSeq(10L)
                .phase(ThrottlePhase.CDC).direction(ThrottleDirection.OUTPUT)
                .windowStartUtc(BASE_TIME_MS - 5_000L).windowEndUtc(BASE_TIME_MS)
                .durationNanos(5_000_000_000L).timeQuality(TimeQuality.ALIGNED)
                .appliedVersion(1L).admittedEvents(250L).estimatedAdmittedBytes(250_000L)
                .sampleQuality(SampleQuality.VALID).waitReason(WaitReason.RATE_WAIT)
                .waitingDimensions(EnumSet.of(ThrottleDimension.QPS))
                .bufferWatermark(0.25d).logPositionStatus(LogPositionStatus.NORMAL)
                .build();
        TaskThrottleTelemetrySample collectorWaitSample = TaskThrottleTelemetrySample.builder()
                .runEpoch(1L).sampleSeq(5L)
                .phase(ThrottlePhase.CDC).direction(ThrottleDirection.INPUT)
                .windowStartUtc(BASE_TIME_MS - 5_000L).windowEndUtc(BASE_TIME_MS)
                .durationNanos(5_000_000_000L).timeQuality(TimeQuality.ALIGNED)
                .appliedVersion(1L).admittedEvents(500L).estimatedAdmittedBytes(500_000L)
                .sampleQuality(SampleQuality.VALID).waitReason(WaitReason.RATE_WAIT)
                .waitingDimensions(EnumSet.of(ThrottleDimension.QPS))
                .bufferWatermark(0.15d).logPositionStatus(LogPositionStatus.NORMAL)
                .build();
        telemetryA.ingestTelemetry("agent-1", Map.of(
                migrateId, List.of(migrateWaitSample),
                collectorId, List.of(collectorWaitSample)));

        // Out-of-order lower sampleSeq landing on TM-B must NOT overwrite higher sampleSeq written by TM-A
        TaskThrottleTelemetrySample olderNoneSample = TaskThrottleTelemetrySample.builder()
                .runEpoch(1L).sampleSeq(9L)
                .phase(ThrottlePhase.CDC).direction(ThrottleDirection.OUTPUT)
                .windowStartUtc(BASE_TIME_MS - 10_000L).windowEndUtc(BASE_TIME_MS - 5_000L)
                .durationNanos(5_000_000_000L).timeQuality(TimeQuality.ALIGNED)
                .appliedVersion(1L).admittedEvents(10L).estimatedAdmittedBytes(10_000L)
                .sampleQuality(SampleQuality.VALID).waitReason(WaitReason.NONE)
                .waitingDimensions(EnumSet.noneOf(ThrottleDimension.class))
                .build();
        telemetryB.ingestTelemetry("agent-1", Map.of(migrateId, List.of(olderNoneSample)));

        // Queries routed to TM-B MUST reflect TM-A's live throttling status everywhere!
        assertTrue(telemetryB.findTaskIdsForThrottleFilter("throttling").containsAll(Set.of(migrateId, collectorId)));
        assertFalse(telemetryB.findTaskIdsForThrottleFilter("configured_idle").contains(migrateId));
        assertTrue(telemetryB.findTaskIdsForThrottleFilter("disabled").contains(migrateId));

        Map<String, TaskThrottleLiveStatusView> liveStatusesOnB = telemetryB.evaluateLiveStatuses(List.of(migrateId, collectorId));
        assertTrue(liveStatusesOnB.get(migrateId).isThrottlingActive());
        assertEquals(Set.of(ThrottleDimension.QPS), liveStatusesOnB.get(migrateId).getActiveDimensionsByPhase().get(ThrottlePhase.CDC));
        assertTrue(liveStatusesOnB.get(migrateId).isPolicyConfigured());

        TaskThrottlePolicyView policyViewOnB = policyB.getPolicyView("migrate", migrateId, rootUser);
        assertTrue(policyViewOnB.getLiveStatus().isThrottlingActive());

        LogCollectorThrottleOverviewView lcOverviewOnB = overviewB.getOverview(collectorId, rootUser);
        assertNotNull(lcOverviewOnB);
        assertTrue(lcOverviewOnB.getPolicyView().getLiveStatus().isThrottlingActive());
        assertEquals(WaitReason.RATE_WAIT, lcOverviewOnB.getSourceCapture().getWaitReason());
        assertEquals(1, lcOverviewOnB.getVisibleConsumers().size());
        assertTrue(lcOverviewOnB.getVisibleConsumers().get(0).getLiveStatus().isThrottlingActive());

        // Verify TTL field is populated on shared Mongo live status document
        TaskThrottleLiveStatusEntity persisted = sharedMongo.ops().findOne(
                Query.query(Criteria.where("_id").is(migrateId)), TaskThrottleLiveStatusEntity.class);
        assertNotNull(persisted);
        assertNotNull(persisted.getExpireAt());
        assertTrue(persisted.getExpireAt().getTime() > BASE_TIME_MS);

        // Clear live status on TM-A -> TM-B immediately no longer sees stale throttling state!
        telemetryA.clearLiveStatus(migrateId);
        assertNull(sharedMongo.ops().findOne(Query.query(Criteria.where("_id").is(migrateId)), TaskThrottleLiveStatusEntity.class));
        assertFalse(telemetryB.evaluateLiveStatus(migrateId).isThrottlingActive());
        assertFalse(telemetryB.findTaskIdsForThrottleFilter("throttling").contains(migrateId));
        assertTrue(telemetryB.findTaskIdsForThrottleFilter("configured_idle").contains(migrateId));
    }

    @Test
    @DisplayName("多TM场景2：TM-B时钟落后60秒时，基于Mongo $inc的全局deltaSeq保证Agent在TM-A拉取不漏策略、epoch与fence")
    void laggingClockOnNodeBNeverDropsPolicyEpochOrFenceDirectivesForAgentPollingNodeA() {
        Clock laggingClockB = Clock.fixed(Instant.ofEpochMilli(BASE_TIME_MS - CLOCK_SKEW_MS), ZoneOffset.UTC);
        TaskThrottleExecutionGuardService laggingGuardB = new TaskThrottleExecutionGuardService(sharedMongo.ops(), laggingClockB);
        TaskThrottlePolicyService laggingPolicyB = new TaskThrottlePolicyService(sharedMongo.ops(), laggingClockB);
        laggingPolicyB.setExecutionGuardService(laggingGuardB);
        laggingPolicyB.setTelemetryAndRankingService(telemetryB);
        laggingPolicyB.setSampleConfigService(sampleConfigB);
        laggingPolicyB.setTaskService(mockTaskService);

        ObjectId oid1 = MongoUtils.toObjectId("66f000000000000000009011");
        ObjectId oid2 = MongoUtils.toObjectId("66f000000000000000009012");
        TaskDto task1 = buildTask(oid1, "migrate", "initial_sync+cdc", "agent-1");
        TaskDto task2 = buildTask(oid2, "migrate", "initial_sync+cdc", "agent-1");
        when(mockTaskService.checkExistById(eq(oid1), any(UserDetail.class))).thenReturn(task1);
        when(mockTaskService.checkExistById(eq(oid2), any(UserDetail.class))).thenReturn(task2);

        // 1. TM-A (clock = BASE_TIME_MS) creates policy for task1 & authorizes on agent-1 -> agent-1 polls TM-A
        policyA.updatePolicy("migrate", oid1.toHexString(), TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))
                .build(), rootUser);
        guardA.authorizeStartOrTakeover(task1, "agent-1");
        AgentThrottleDeltaResponse firstDelta = telemetryA.pullDelta("agent-1", 0L);
        long cursorAfterA = firstDelta.getCursor();
        assertTrue(cursorAfterA > 0L);

        // 2. TM-B (clock lags by 60 seconds!) updates task2 policy on agent-1 AND displaces task1 to agent-2 (fence for agent-1)
        laggingPolicyB.updatePolicy("migrate", oid2.toHexString(), TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(25L).build()))
                .build(), rootUser);
        laggingGuardB.authorizeStartOrTakeover(task2, "agent-1");
        // Submit manual stop evidence on lagging TM-B and reassign task1 from agent-1 -> agent-2
        laggingGuardB.submitStopEvidence(com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto.builder()
                .taskId(oid1.toHexString()).oldAgentId("agent-1").oldRunEpoch(1L)
                .evidenceRef("ev-lag-1").processExited(true).writeSettled(true).build(), true);
        laggingGuardB.authorizeStartOrTakeover(task1, "agent-2");

        // 3. Agent-1 polls TM-A with cursorAfterA -> MUST receive BOTH task2 new policy/epoch AND task1 fence directive!
        AgentThrottleDeltaResponse nextDelta = telemetryA.pullDelta("agent-1", cursorAfterA);
        assertTrue(nextDelta.getCursor() > cursorAfterA, "Mongo $inc deltaSeq must advance strictly even when TM-B clock lags 60s");
        boolean sawTask2Directive = nextDelta.getDirectives().stream()
                .anyMatch(d -> oid2.toHexString().equals(d.getTaskId()) && !d.isFenced() && d.getAuthorizedRunEpoch() == 1L);
        boolean sawTask1Fence = nextDelta.getDirectives().stream()
                .anyMatch(d -> oid1.toHexString().equals(d.getTaskId()) && d.isFenced() && d.getAuthorizedRunEpoch() == 2L);
        assertTrue(sawTask2Directive, "Agent must receive task2 policy/epoch written by 60s-lagging TM-B");
        assertTrue(sawTask1Fence, "Agent must receive task1 fence directive written by 60s-lagging TM-B");
    }

    @Test
    @DisplayName("多TM场景4：TM-A与TM-B并发更新采样间隔，Mongo $inc保证版本号严格唯一递增")
    void concurrentSampleIntervalUpdatesAcrossTwoTmInstancesProduceStrictlyUniqueVersions() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            List<Callable<Long>> tasks = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                int intervalA = 10 + i * 5;
                int intervalB = 12 + i * 5;
                tasks.add(() -> sampleConfigA.updateInterval(intervalA).getConfigVersion());
                tasks.add(() -> sampleConfigB.updateInterval(intervalB).getConfigVersion());
            }
            List<Future<Long>> futures = pool.invokeAll(tasks);
            Set<Long> seenVersions = Collections.synchronizedSet(new HashSet<>());
            for (Future<Long> f : futures) {
                long v = f.get();
                assertTrue(seenVersions.add(v), "Duplicate throttle_config_version detected across TM instances: " + v);
            }
            assertEquals(12, seenVersions.size());
            // Default baseline is v1, so 12 atomic updates must reach v13 without collisions
            assertEquals(13L, sampleConfigA.getCurrentConfig().configVersion());
            assertEquals(13L, sampleConfigB.getCurrentConfig().configVersion());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @DisplayName("多TM场景5：老库遗留墙钟大deltaSeq通过$max无缝对齐；同任务多槽位遥测合并单次写；列表过滤走索引条件查询不扫全表")
    void legacyWallClockDeltaSeqSeedsCounterViaMaxAndLiveStatusMergesBatchWritesWithIndexedFiltering() {
        // 1. Seed a brand-new shared Mongo containing a legacy policy written with an old wall-clock deltaSeq (~1.795e15)
        InMemoryMongoOperations upgradedMongo = new InMemoryMongoOperations();
        long legacyClockSeq = 1_795_000_000_000_000L;
        upgradedMongo.seedRawDocument(
                com.tapdata.tm.throttle.entity.TaskThrottlePolicyEntity.class,
                com.tapdata.tm.throttle.entity.TaskThrottlePolicyEntity.builder()
                        .id("tenant-multi:migrate:66f000000000000000009099")
                        .tenantId("tenant-multi")
                        .taskKind("migrate")
                        .taskId("66f000000000000000009099")
                        .desiredVersion(1L)
                        .currentRunEpoch(1L)
                        .currentAgentId("agent-1")
                        .protectedRunActive(true)
                        .deltaSeq(legacyClockSeq)
                        .build());

        long seeded = TaskThrottleExecutionGuardService.ensureDeltaSeqSeededFromExistingPolicies(upgradedMongo.ops());
        assertEquals(legacyClockSeq, seeded);
        long next1 = TaskThrottleExecutionGuardService.nextGlobalDeltaSeq(upgradedMongo.ops());
        long next2 = TaskThrottleExecutionGuardService.nextGlobalDeltaSeq(upgradedMongo.ops());
        assertEquals(legacyClockSeq + 1L, next1, "First counter allocation after migration must stay above legacy wall-clock cursor");
        assertEquals(legacyClockSeq + 2L, next2);

        // 2. Single ingestTelemetry call with multiple slots (INPUT + OUTPUT) for the same task merges into a SINGLE live-status write (docVersion=1)
        String batchTaskId = "66f000000000000000009051";
        String idleTaskId = "66f000000000000000009052";
        TaskThrottleTelemetrySample inSample = TaskThrottleTelemetrySample.builder()
                .runEpoch(1L).sampleSeq(1L)
                .phase(ThrottlePhase.CDC).direction(ThrottleDirection.INPUT)
                .windowStartUtc(BASE_TIME_MS - 5_000L).windowEndUtc(BASE_TIME_MS)
                .durationNanos(5_000_000_000L).timeQuality(TimeQuality.ALIGNED)
                .appliedVersion(1L).admittedEvents(100L).estimatedAdmittedBytes(100_000L)
                .sampleQuality(SampleQuality.VALID).waitReason(WaitReason.NONE)
                .waitingDimensions(EnumSet.noneOf(ThrottleDimension.class))
                .build();
        TaskThrottleTelemetrySample outSample = TaskThrottleTelemetrySample.builder()
                .runEpoch(1L).sampleSeq(1L)
                .phase(ThrottlePhase.CDC).direction(ThrottleDirection.OUTPUT)
                .windowStartUtc(BASE_TIME_MS - 5_000L).windowEndUtc(BASE_TIME_MS)
                .durationNanos(5_000_000_000L).timeQuality(TimeQuality.ALIGNED)
                .appliedVersion(1L).admittedEvents(100L).estimatedAdmittedBytes(100_000L)
                .sampleQuality(SampleQuality.VALID).waitReason(WaitReason.RATE_WAIT)
                .waitingDimensions(EnumSet.of(ThrottleDimension.BYTES))
                .build();
        TaskThrottleTelemetrySample idleSample = TaskThrottleTelemetrySample.builder()
                .runEpoch(1L).sampleSeq(1L)
                .phase(ThrottlePhase.CDC).direction(ThrottleDirection.OUTPUT)
                .windowStartUtc(BASE_TIME_MS - 5_000L).windowEndUtc(BASE_TIME_MS)
                .durationNanos(5_000_000_000L).timeQuality(TimeQuality.ALIGNED)
                .appliedVersion(1L).admittedEvents(10L).estimatedAdmittedBytes(10_000L)
                .sampleQuality(SampleQuality.VALID).waitReason(WaitReason.NONE)
                .waitingDimensions(EnumSet.noneOf(ThrottleDimension.class))
                .build();
        telemetryA.ingestTelemetry("agent-1", Map.of(
                batchTaskId, List.of(inSample, outSample),
                idleTaskId, List.of(idleSample)));

        TaskThrottleLiveStatusEntity batchDoc = sharedMongo.ops().findOne(
                Query.query(Criteria.where("_id").is(batchTaskId)), TaskThrottleLiveStatusEntity.class);
        assertNotNull(batchDoc);
        assertEquals(1L, batchDoc.getDocVersion(), "Multi-slot samples for same task must merge into a single live-status write");
        assertEquals(2, batchDoc.getSlots().size());
        assertTrue(batchDoc.isThrottlingActive());

        TaskThrottleLiveStatusEntity idleDoc = sharedMongo.ops().findOne(
                Query.query(Criteria.where("_id").is(idleTaskId)), TaskThrottleLiveStatusEntity.class);
        assertNotNull(idleDoc);
        assertFalse(idleDoc.isThrottlingActive());

        // 3. Indexed filtering queries only throttling/unknown docs instead of calling findAll(TaskThrottleLiveStatusEntity)
        org.mockito.Mockito.clearInvocations(sharedMongo.ops());
        Set<String> throttling = telemetryB.findTaskIdsForThrottleFilter("throttling");
        assertTrue(throttling.contains(batchTaskId));
        assertFalse(throttling.contains(idleTaskId));
        org.mockito.Mockito.verify(sharedMongo.ops(), org.mockito.Mockito.never()).findAll(TaskThrottleLiveStatusEntity.class);
    }

    private static void registerAgent(TaskThrottleExecutionGuardService guard, String agentId, long nowMs) {
        KeyPair kp = AgentThrottleSignature.generateKeyPair();
        String pub = AgentThrottleSignature.encodePublicKey(kp.getPublic());
        guard.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId(agentId)
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate", "logCollector"))
                .reportedAt(nowMs)
                .publicKey(pub)
                .registrationSignature(AgentThrottleSignature.sign(
                        kp.getPrivate(), AgentThrottleSignature.capabilityPayload(agentId, nowMs, pub)))
                .build());
    }

    private static TaskDto buildTask(ObjectId id, String syncType, String type, String agentId) {
        TaskDto dto = new TaskDto();
        dto.setId(id);
        dto.setName("multi-tm-" + id.toHexString());
        dto.setSyncType(syncType);
        dto.setType(type);
        dto.setStatus(TaskDto.STATUS_RUNNING);
        dto.setAgentId(agentId);
        dto.setCustomId("tenant-multi");
        dto.setUserId("admin-1");
        return dto;
    }

    private static TaskDto buildLogCollectorTask(ObjectId id, String agentId) {
        TaskDto dto = buildTask(id, "logCollector", "cdc", agentId);
        LogCollectorNode lcNode = new LogCollectorNode();
        lcNode.setId("lc-node-1");
        lcNode.setConnectionIds(List.of("conn-1"));
        DAG dag = mock(DAG.class);
        when(dag.getSources()).thenReturn(List.of(lcNode));
        dto.setDag(dag);
        return dto;
    }
}
