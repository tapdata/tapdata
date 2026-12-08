package com.tapdata.tm.throttle;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.AgentThrottleDeltaResponse;
import com.tapdata.tm.commons.throttle.AgentThrottleSignature;
import com.tapdata.tm.commons.throttle.LogPositionStatus;
import com.tapdata.tm.commons.throttle.SampleQuality;
import com.tapdata.tm.commons.throttle.TaskThrottleApplyReceipt;
import com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto;
import com.tapdata.tm.commons.throttle.TaskThrottleTelemetrySample;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import com.tapdata.tm.commons.throttle.ThrottleDimension;
import com.tapdata.tm.commons.throttle.ThrottleDirection;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import com.tapdata.tm.commons.throttle.TimeQuality;
import com.tapdata.tm.commons.throttle.WaitReason;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.task.service.chart.ChartViewService;
import com.tapdata.tm.throttle.controller.AgentThrottleController;
import com.tapdata.tm.throttle.dto.TaskThrottleLiveStatusView;
import com.tapdata.tm.throttle.dto.TaskThrottlePolicyUpdateRequest;
import com.tapdata.tm.throttle.dto.TaskThrottlePolicyView;
import com.tapdata.tm.throttle.dto.TaskThrottleRankingResponse;
import com.tapdata.tm.throttle.entity.TaskThrottleChangeLogEntity;
import com.tapdata.tm.throttle.entity.TaskThrottlePolicyEntity;
import com.tapdata.tm.throttle.entity.TaskThrottleStopEvidenceEntity;
import com.tapdata.tm.throttle.entity.TaskThrottleTelemetryEntity;
import com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService;
import com.tapdata.tm.throttle.service.TaskThrottleIndexInitializer;
import com.tapdata.tm.throttle.service.TaskThrottlePolicyService;
import com.tapdata.tm.throttle.service.TaskThrottleSampleConfigService;
import com.tapdata.tm.throttle.service.TaskThrottleTelemetryAndRankingService;
import com.tapdata.tm.utils.MongoUtils;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.MongoOperations;
import org.springframework.data.mongodb.core.index.IndexDefinition;
import org.springframework.data.mongodb.core.index.IndexOperations;
import org.springframework.data.mongodb.core.query.Query;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TaskThrottleTelemetryAndRankingServiceTest {

    private MutableClock clock;
    private InMemoryMongoOperations mongo;
    private TaskThrottlePolicyService policyService;
    private TaskThrottleExecutionGuardService guardService;
    private TaskThrottleSampleConfigService sampleConfigService;
    private TaskThrottleTelemetryAndRankingService telemetryService;
    private AgentThrottleController agentController;
    private ChartViewService chartViewService;
    private UserDetail user;
    private Map<String, java.security.KeyPair> agentKeys;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(1_700_000_000_000L);
        mongo = new InMemoryMongoOperations();
        agentKeys = new java.util.HashMap<>();
        policyService = new TaskThrottlePolicyService(mongo.ops(), clock);
        guardService = new TaskThrottleExecutionGuardService(mongo.ops(), clock);
        sampleConfigService = new TaskThrottleSampleConfigService(mongo.ops(), clock);
        telemetryService = new TaskThrottleTelemetryAndRankingService(mongo.ops(), sampleConfigService, clock);
        chartViewService = mock(ChartViewService.class);
        telemetryService.setChartViewService(chartViewService);

        policyService.setExecutionGuardService(guardService);
        policyService.setTelemetryAndRankingService(telemetryService);

        agentController = new AgentThrottleController(guardService, telemetryService);
        user = mock(UserDetail.class);
        when(user.getCustomerId()).thenReturn("tenant-1");
        when(user.getUserId()).thenReturn("user-1");
        when(user.getUsername()).thenReturn("alice");
    }

    @Test
    void pullDeltaSupportsCursorIncrementsAndFencingForDisplacedAgent() {
        registerAgent("agent-1");
        registerAgent("agent-2");

        ObjectId oid = MongoUtils.toObjectId("65f000000000000000000201");
        String taskId = oid.toHexString();
        policyService.updatePolicy("sync", taskId, updateReq(0L, 1_000_000L), user);

        TaskDto taskDto = buildTask(oid, "sync", "t1");
        guardService.authorizeStartOrTakeover(taskDto, "agent-1");

        AgentThrottleDeltaResponse full = agentController.pullDelta("agent-1", 0L).getData();
        assertTrue(full.isFullSync());
        assertEquals(1, full.getDirectives().size());
        assertFalse(full.getDirectives().get(0).isFenced());
        assertEquals(1L, full.getDirectives().get(0).getAuthorizedRunEpoch());

        long cursor1 = full.getCursor();
        AgentThrottleDeltaResponse emptyIncr = agentController.pullDelta("agent-1", cursor1).getData();
        assertFalse(emptyIncr.isFullSync());
        assertTrue(emptyIncr.getDirectives().isEmpty());

        // Advance policy on same agent -> incremental delta returns v2
        clock.advanceMillis(100L);
        policyService.updatePolicy("sync", taskId, updateReq(1L, 2_000_000L), user);
        AgentThrottleDeltaResponse v2Incr = agentController.pullDelta("agent-1", cursor1).getData();
        assertEquals(1, v2Incr.getDirectives().size());
        assertEquals(2L, v2Incr.getDirectives().get(0).getPolicy().getDesiredVersion());

        // Takeover to agent-2 -> old agent-1 must receive fenced=true directive
        clock.advanceMillis(100L);
        agentController.uploadStopEvidence(signStopEvidence("agent-1", TaskThrottleStopEvidenceDto.builder()
                .taskId(taskId)
                .oldAgentId("agent-1")
                .oldRunEpoch(1L)
                .evidenceRef("graceful-1")
                .observedAt(clock.millis())
                .processExited(false)
                .writeSettled(true)
                .build()));
        guardService.authorizeStartOrTakeover(taskDto, "agent-2");

        AgentThrottleDeltaResponse oldAgentDelta = agentController.pullDelta("agent-1", v2Incr.getCursor()).getData();
        assertEquals(1, oldAgentDelta.getDirectives().size());
        assertTrue(oldAgentDelta.getDirectives().get(0).isFenced());
        assertEquals(2L, oldAgentDelta.getDirectives().get(0).getAuthorizedRunEpoch());
    }

    @Test
    void ingestReceiptsHandlesIdempotencyMonotonicOrderingAndFailureRetention() {
        registerAgent("agent-1");
        ObjectId oid = MongoUtils.toObjectId("65f000000000000000000202");
        String taskId = oid.toHexString();

        policyService.updatePolicy("sync", taskId, updateReq(0L, 1_000_000L), user);
        TaskDto taskDto = buildTask(oid, "sync", "t2");
        guardService.authorizeStartOrTakeover(taskDto, "agent-1");
        clock.advanceMillis(10L);
        policyService.updatePolicy("sync", taskId, updateReq(1L, 2_000_000L), user);

        String taskKey = TaskThrottlePolicyEntity.buildTaskKey("tenant-1", "sync", taskId);

        // Apply v2 first -> appliedVersion = 2
        telemetryService.ingestReceipts("agent-1", List.of(TaskThrottleApplyReceipt.builder()
                .taskKey(taskKey)
                .runEpoch(1L)
                .policyVersion(2L)
                .outcome("APPLIED")
                .skippedVersions(List.of(1L))
                .appliedAt(clock.millis())
                .build()));

        // Redelivery of v2 + out-of-order v1 + stale epoch 0 must NOT regress appliedVersion=2
        telemetryService.ingestReceipts("agent-1", List.of(
                TaskThrottleApplyReceipt.builder().taskKey(taskKey).runEpoch(1L).policyVersion(2L).outcome("APPLIED").build(),
                TaskThrottleApplyReceipt.builder().taskKey(taskKey).runEpoch(1L).policyVersion(1L).outcome("APPLIED").build(),
                TaskThrottleApplyReceipt.builder().taskKey(taskKey).runEpoch(0L).policyVersion(9L).outcome("APPLIED").build()
        ));

        TaskThrottlePolicyView afterApplied = policyService.getPolicyView("sync", taskId, user);
        assertEquals(2L, afterApplied.getAppliedVersion());
        assertEquals(2_000_000L, afterApplied.getAppliedPhases().get(ThrottlePhase.FULL).getBytesPerSec());
        assertEquals(TaskThrottlePolicyEntity.APPLY_APPLIED, afterApplied.getApplyStatus());

        // Deduplicated receipt rows in ChangeLog: exactly 1 row for (taskKey,1,2)
        long receipt2Count = mongo.ops().findAll(TaskThrottleChangeLogEntity.class).stream()
                .filter(c -> TaskThrottleChangeLogEntity.EVENT_APPLY_RECEIPT.equals(c.getEventType())
                        && c.getRunEpoch() == 1L && c.getPolicyVersion() == 2L)
                .count();
        assertEquals(1L, receipt2Count);

        // Failed receipt keeps last appliedVersion=2 and appliedPhases intact while marking APPLY_FAILED
        clock.advanceMillis(10L);
        policyService.updatePolicy("sync", taskId, updateReq(2L, 3_000_000L), user);
        telemetryService.ingestReceipts("agent-1", List.of(TaskThrottleApplyReceipt.builder()
                .taskKey(taskKey)
                .runEpoch(1L)
                .policyVersion(3L)
                .outcome("FAILED")
                .reason("Agent apply rejected")
                .appliedAt(clock.millis())
                .build()));

        TaskThrottlePolicyView afterFailed = policyService.getPolicyView("sync", taskId, user);
        assertEquals(2L, afterFailed.getAppliedVersion());
        assertEquals(2_000_000L, afterFailed.getAppliedPhases().get(ThrottlePhase.FULL).getBytesPerSec());
        assertEquals(TaskThrottlePolicyEntity.APPLY_FAILED, afterFailed.getApplyStatus());
        assertEquals("Agent apply rejected", afterFailed.getLastApplyReason());
    }

    @Test
    void evaluateLiveStatusEnforcesEpochSeqBackfillCutoffAnd15sUnknownExpiry() {
        registerAgent("agent-1");
        ObjectId oid = MongoUtils.toObjectId("65f000000000000000000203");
        String taskId = oid.toHexString();
        policyService.updatePolicy("sync", taskId, updateReq(0L, 1_000_000L), user);
        guardService.authorizeStartOrTakeover(buildTask(oid, "sync", "t3"), "agent-1");

        // Fresh RATE_WAIT telemetry -> active
        telemetryService.ingestTelemetry("agent-1", Map.of(taskId, List.of(
                sample(taskId, 1L, 10L, ThrottlePhase.FULL, ThrottleDirection.OUTPUT,
                        clock.millis() - 5_000L, clock.millis(), WaitReason.RATE_WAIT,
                        EnumSet.of(ThrottleDimension.BYTES), 1_000L, SampleQuality.VALID, TimeQuality.ALIGNED)
        )));
        TaskThrottleLiveStatusView live = telemetryService.evaluateLiveStatus(taskId);
        assertTrue(live.isThrottlingActive());
        assertFalse(live.isStatusUnknown());
        assertEquals(Set.of(ThrottleDimension.BYTES), live.getActiveDimensionsByPhase().get(ThrottlePhase.FULL));

        // Historical backfill (>30s old) and lower seq / stale epoch must NOT override current live state
        telemetryService.ingestTelemetry("agent-1", Map.of(taskId, List.of(
                sample(taskId, 1L, 99L, ThrottlePhase.FULL, ThrottleDirection.OUTPUT,
                        clock.millis() - 65_000L, clock.millis() - 60_000L, WaitReason.NONE,
                        EnumSet.noneOf(ThrottleDimension.class), 500L, SampleQuality.VALID, TimeQuality.ALIGNED),
                sample(taskId, 1L, 5L, ThrottlePhase.FULL, ThrottleDirection.OUTPUT,
                        clock.millis() - 5_000L, clock.millis(), WaitReason.NONE,
                        EnumSet.noneOf(ThrottleDimension.class), 500L, SampleQuality.VALID, TimeQuality.ALIGNED)
        )));
        assertTrue(telemetryService.evaluateLiveStatus(taskId).isThrottlingActive());

        // Advance > 15s without new telemetry -> statusUnknown=true, throttlingActive=false
        clock.advanceMillis(16_000L);
        TaskThrottleLiveStatusView expired = telemetryService.evaluateLiveStatus(taskId);
        assertTrue(expired.isStatusUnknown());
        assertFalse(expired.isThrottlingActive());

        // Duplicate upload (seq=10) must be deduplicated in Mongo, leaving 3 distinct docs (seq 10, 99, 5)
        telemetryService.ingestTelemetry("agent-1", Map.of(taskId, List.of(
                sample(taskId, 1L, 10L, ThrottlePhase.FULL, ThrottleDirection.OUTPUT,
                        clock.millis() - 21_000L, clock.millis() - 16_000L, WaitReason.RATE_WAIT,
                        EnumSet.of(ThrottleDimension.BYTES), 1_000L, SampleQuality.VALID, TimeQuality.ALIGNED)
        )));
        assertEquals(3, mongo.ops().find(new Query(), TaskThrottleTelemetryEntity.class).size());
    }

    @Test
    void rankingComputesUnionDeduplicatedCoverageAt90PercentAndExcludesInvalidTasks() {
        long end = clock.millis();
        long start = end - 300_000L;

        ObjectId oidA = MongoUtils.toObjectId("65f000000000000000000301");
        ObjectId oidB = MongoUtils.toObjectId("65f000000000000000000302");
        ObjectId oidC = MongoUtils.toObjectId("65f000000000000000000303");
        ObjectId oidD = MongoUtils.toObjectId("65f000000000000000000304");
        ObjectId oidE = MongoUtils.toObjectId("65f000000000000000000305");

        when(chartViewService.getViewTaskDtoByUser(user)).thenReturn(List.of(
                buildTask(oidA, "sync", "task-A-overlap"),
                buildTask(oidB, "migrate", "task-B-top"),
                buildTask(oidC, "logCollector", "task-C-low-cov"),
                buildTask(oidD, "sync", "task-D-unaligned"),
                buildTask(oidE, "sync", "task-E-missing-bytes")
        ));

        // Enable throttle policy only on task-A to verify throttleEnabled flag propagation
        policyService.updatePolicy("sync", oidA.toHexString(), updateReq(0L, 5_000_000L), user);

        telemetryService.ingestTelemetry("agent-1", Map.of(
                // Task A: FULL [0, 200s] + CDC [100s, 280s] -> union = 280s (93.3% >= 90%), total bytes = 280_000_000 -> 1.0 MB/s
                oidA.toHexString(), List.of(
                        sample(oidA.toHexString(), 1L, 1L, ThrottlePhase.FULL, ThrottleDirection.OUTPUT,
                                start, start + 200_000L, WaitReason.NONE, EnumSet.noneOf(ThrottleDimension.class),
                                200_000_000L, SampleQuality.VALID, TimeQuality.ALIGNED),
                        sample(oidA.toHexString(), 1L, 2L, ThrottlePhase.CDC, ThrottleDirection.OUTPUT,
                                start + 100_000L, start + 280_000L, WaitReason.NONE, EnumSet.noneOf(ThrottleDimension.class),
                                80_000_000L, SampleQuality.VALID, TimeQuality.ALIGNED)
                ),
                // Task B: [0, 290s] -> 290s (96.7%), 580_000_000 -> 2.0 MB/s
                oidB.toHexString(), List.of(
                        sample(oidB.toHexString(), 1L, 1L, ThrottlePhase.FULL, ThrottleDirection.OUTPUT,
                                start, start + 290_000L, WaitReason.NONE, EnumSet.noneOf(ThrottleDimension.class),
                                580_000_000L, SampleQuality.VALID, TimeQuality.ALIGNED)
                ),
                // Task C: 240s -> 80% < 90% -> excluded
                oidC.toHexString(), List.of(
                        sample(oidC.toHexString(), 1L, 1L, ThrottlePhase.CDC, ThrottleDirection.OUTPUT,
                                start, start + 240_000L, WaitReason.NONE, EnumSet.noneOf(ThrottleDimension.class),
                                1_000_000L, SampleQuality.VALID, TimeQuality.ALIGNED)
                ),
                // Task D: unaligned clock -> excluded
                oidD.toHexString(), List.of(
                        sample(oidD.toHexString(), 1L, 1L, ThrottlePhase.FULL, ThrottleDirection.OUTPUT,
                                start, start + 295_000L, WaitReason.NONE, EnumSet.noneOf(ThrottleDimension.class),
                                1_000_000L, SampleQuality.VALID, TimeQuality.UNALIGNED)
                ),
                // Task E: pending sample quality -> excluded
                oidE.toHexString(), List.of(
                        sample(oidE.toHexString(), 1L, 1L, ThrottlePhase.CDC, ThrottleDirection.OUTPUT,
                                start, start + 295_000L, WaitReason.NONE, EnumSet.noneOf(ThrottleDimension.class),
                                null, SampleQuality.ACCUMULATING, TimeQuality.ALIGNED)
                )
        ));

        TaskThrottleRankingResponse ranking =
                telemetryService.queryEstimatedDataRateRanking(user, ThrottleDirection.OUTPUT, 300L, 5);

        assertEquals(ThrottleConstants.METER_VERSION, ranking.getMeterVersion());
        assertEquals(2, ranking.getItems().size());
        // Sorted descending: Task B (2.0 MB/s) before Task A (1.0 MB/s)
        assertEquals("task-B-top", ranking.getItems().get(0).getTaskName());
        assertEquals(2.0d, ranking.getItems().get(0).getEstimatedMbPerSec(), 1e-6);
        assertFalse(ranking.getItems().get(0).isThrottleEnabled());

        TaskThrottleRankingResponse.RankingItem itemA = ranking.getItems().get(1);
        assertEquals("task-A-overlap", itemA.getTaskName());
        assertEquals(280.0d, itemA.getCoveredSeconds(), 1e-6); // union, NOT 380s
        assertEquals(1.0d, itemA.getEstimatedMbPerSec(), 1e-6);
        assertTrue(itemA.isThrottleEnabled());

        assertEquals(3, ranking.getExcluded().size());
        Map<String, String> excludedReasons = new java.util.HashMap<>();
        for (TaskThrottleRankingResponse.ExcludedItem ex : ranking.getExcluded()) {
            excludedReasons.put(ex.getTaskName(), ex.getReason());
        }
        assertEquals("COVERAGE_BELOW_90_PERCENT", excludedReasons.get("task-C-low-cov"));
        assertEquals("CLOCK_UNALIGNED", excludedReasons.get("task-D-unaligned"));
        assertEquals("MISSING_BYTES_OR_SAMPLE", excludedReasons.get("task-E-missing-bytes"));
    }

    @Test
    void evaluateLiveStatusesBatchPopulatesPolicyConfiguredAndConfiguredPhases() {
        registerAgent("agent-1");
        String configuredId = MongoUtils.toObjectId("65f000000000000000000401").toHexString();
        String disabledId = MongoUtils.toObjectId("65f000000000000000000402").toHexString();
        String unconfiguredId = MongoUtils.toObjectId("65f000000000000000000403").toHexString();

        policyService.updatePolicy("sync", configuredId, updateReq(0L, 1_500_000L), user);
        policyService.updatePolicy("sync", disabledId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder()
                        .enabled(false)
                        .bytesPerSec(1_500_000L)
                        .build()))
                .build(), user);

        Map<String, TaskThrottleLiveStatusView> views = telemetryService.evaluateLiveStatuses(
                List.of(configuredId, disabledId, unconfiguredId));

        TaskThrottleLiveStatusView configured = views.get(configuredId);
        assertNotNull(configured);
        assertTrue(configured.isPolicyConfigured());
        assertEquals(Set.of(ThrottlePhase.FULL), configured.getConfiguredPhases());
        assertFalse(configured.isThrottlingActive());

        TaskThrottleLiveStatusView disabled = views.get(disabledId);
        assertNotNull(disabled);
        assertFalse(disabled.isPolicyConfigured());
        assertTrue(disabled.getConfiguredPhases().isEmpty());

        TaskThrottleLiveStatusView unconfigured = views.get(unconfiguredId);
        assertNotNull(unconfigured);
        assertFalse(unconfigured.isPolicyConfigured());
        assertTrue(unconfigured.getConfiguredPhases().isEmpty());
    }

    @Test
    void ingestReceiptsFallsBackToTaskIdWhenTenantPrefixIsMissingAndCanonicalizesAuditLog() {
        registerAgent("agent-1");
        ObjectId oid = MongoUtils.toObjectId("65f000000000000000000410");
        String taskId = oid.toHexString();

        UserDetail daasUser = mock(UserDetail.class);
        when(daasUser.getCustomerId()).thenReturn(null);
        when(daasUser.getUserId()).thenReturn("daas-user-42");
        when(daasUser.getUsername()).thenReturn("admin");

        TaskDto taskDto = new TaskDto();
        taskDto.setId(oid);
        taskDto.setSyncType("migrate");
        taskDto.setType("initial_sync+cdc");
        taskDto.setName("daas-migrate");
        taskDto.setCustomId(null);
        taskDto.setUserId("daas-user-42");

        policyService.updatePolicy("migrate", taskId, updateReq(0L, 1_000_000L), daasUser);
        guardService.authorizeStartOrTakeover(taskDto, "agent-1");

        // Receipt arrives with blank tenant prefix ":migrate:<taskId>"
        String blankTenantKey = TaskThrottlePolicyEntity.buildTaskKey("", "migrate", taskId);
        telemetryService.ingestReceipts("agent-1", List.of(TaskThrottleApplyReceipt.builder()
                .taskKey(blankTenantKey)
                .runEpoch(1L)
                .policyVersion(1L)
                .outcome("APPLIED")
                .appliedAt(clock.millis())
                .build()));

        TaskThrottlePolicyView view = policyService.getPolicyView("migrate", taskId, daasUser);
        assertEquals(1L, view.getAppliedVersion());
        assertEquals(TaskThrottlePolicyEntity.APPLY_APPLIED, view.getApplyStatus());
        assertNotNull(view.getAppliedPhases());

        String canonicalKey = TaskThrottlePolicyEntity.buildTaskKey("daas-user-42", "migrate", taskId);
        TaskThrottleChangeLogEntity receiptLog = mongo.ops().findAll(TaskThrottleChangeLogEntity.class).stream()
                .filter(c -> TaskThrottleChangeLogEntity.EVENT_APPLY_RECEIPT.equals(c.getEventType())
                        && taskId.equals(c.getTaskId()))
                .findFirst()
                .orElse(null);
        assertNotNull(receiptLog);
        assertEquals(canonicalKey, receiptLog.getTaskKey());
        assertEquals("daas-user-42", receiptLog.getTenantId());
        assertEquals("migrate", receiptLog.getTaskKind());
    }

    @Test
    void indexInitializerEnsuresTtlAndHotQueryIndexesResilientlyAndIngestSetsExpireAt() {
        registerAgent("agent-1");
        ObjectId oid = MongoUtils.toObjectId("65f000000000000000000411");
        String taskId = oid.toHexString();
        policyService.updatePolicy("sync", taskId, updateReq(0L, 1_000_000L), user);
        guardService.authorizeStartOrTakeover(buildTask(oid, "sync", "t-ttl"), "agent-1");

        long endUtc = clock.millis();
        telemetryService.ingestTelemetry("agent-1", Map.of(taskId, List.of(
                sample(taskId, 1L, 1L, ThrottlePhase.CDC, ThrottleDirection.OUTPUT,
                        endUtc - 5_000L, endUtc, WaitReason.NONE, EnumSet.noneOf(ThrottleDimension.class),
                        10_000L, SampleQuality.VALID, TimeQuality.ALIGNED)
        )));
        List<TaskThrottleTelemetryEntity> savedDocs = mongo.ops().findAll(TaskThrottleTelemetryEntity.class);
        assertEquals(1, savedDocs.size());
        assertEquals(new Date(endUtc), savedDocs.get(0).getExpireAt());

        MongoOperations mockMongo = mock(MongoOperations.class);
        IndexOperations telemetryIdxOps = mock(IndexOperations.class);
        IndexOperations policyIdxOps = mock(IndexOperations.class);
        IndexOperations changeLogIdxOps = mock(IndexOperations.class);
        IndexOperations stopEvidenceIdxOps = mock(IndexOperations.class);
        IndexOperations liveStatusIdxOps = mock(IndexOperations.class);
        doReturn(telemetryIdxOps).when(mockMongo).indexOps(TaskThrottleTelemetryEntity.class);
        doReturn(policyIdxOps).when(mockMongo).indexOps(TaskThrottlePolicyEntity.class);
        doReturn(changeLogIdxOps).when(mockMongo).indexOps(TaskThrottleChangeLogEntity.class);
        doReturn(stopEvidenceIdxOps).when(mockMongo).indexOps(TaskThrottleStopEvidenceEntity.class);
        doReturn(liveStatusIdxOps).when(mockMongo).indexOps(com.tapdata.tm.throttle.entity.TaskThrottleLiveStatusEntity.class);
        doThrow(new RuntimeException("existing ttl options conflict"))
                .doReturn("idx_ok")
                .when(telemetryIdxOps).ensureIndex(any(IndexDefinition.class));

        TaskThrottleIndexInitializer initializer = new TaskThrottleIndexInitializer(mockMongo);
        assertDoesNotThrow(initializer::ensureIndexes);
        verify(telemetryIdxOps, times(2)).ensureIndex(any(IndexDefinition.class));
        verify(policyIdxOps, times(2)).ensureIndex(any(IndexDefinition.class));
        verify(liveStatusIdxOps, times(3)).ensureIndex(any(IndexDefinition.class));

        org.mockito.ArgumentCaptor<IndexDefinition> changeLogCap = org.mockito.ArgumentCaptor.forClass(IndexDefinition.class);
        verify(changeLogIdxOps, times(2)).ensureIndex(changeLogCap.capture());
        List<IndexDefinition> changeLogDefs = changeLogCap.getAllValues();
        IndexDefinition dedupDef = changeLogDefs.stream()
                .filter(d -> d.getIndexKeys().containsKey("dedupKey"))
                .findFirst()
                .orElseThrow();
        assertEquals(Boolean.TRUE, dedupDef.getIndexOptions().getBoolean("unique"));
        IndexDefinition changeLogTaskDef = changeLogDefs.stream()
                .filter(d -> d.getIndexKeys().containsKey("taskId") && d.getIndexKeys().containsKey("occurredAt"))
                .findFirst()
                .orElseThrow();
        assertNotNull(changeLogTaskDef);

        org.mockito.ArgumentCaptor<IndexDefinition> stopEvCap = org.mockito.ArgumentCaptor.forClass(IndexDefinition.class);
        verify(stopEvidenceIdxOps, times(1)).ensureIndex(stopEvCap.capture());
        assertTrue(stopEvCap.getValue().getIndexKeys().containsKey("taskId"));
        assertTrue(stopEvCap.getValue().getIndexKeys().containsKey("oldRunEpoch"));
        assertTrue(stopEvCap.getValue().getIndexKeys().containsKey("consumed"));
    }

    @Test
    void liveStatusExposesNonRateWaitsRejectsFutureEpochAndResetsWhenAuthorizedEpochDrops() {
        registerAgent("agent-1");
        ObjectId oid = MongoUtils.toObjectId("65f000000000000000000412");
        String taskId = oid.toHexString();
        policyService.updatePolicy("sync", taskId, updateReq(0L, 1_000_000L), user);
        guardService.authorizeStartOrTakeover(buildTask(oid, "sync", "t-live-wait"), "agent-1"); // epoch=1

        // 1. Future runEpoch (99 > authorized 1) must NOT hijack tracker
        telemetryService.ingestTelemetry("agent-1", Map.of(taskId, List.of(
                sample(taskId, 99L, 1L, ThrottlePhase.CDC, ThrottleDirection.OUTPUT,
                        clock.millis() - 5_000L, clock.millis(), WaitReason.RATE_WAIT,
                        EnumSet.of(ThrottleDimension.QPS), 1_000L, SampleQuality.VALID, TimeQuality.ALIGNED)
        )));
        TaskThrottleLiveStatusView afterFuture = telemetryService.evaluateLiveStatus(taskId);
        assertNull(afterFuture.getLastReportedAtUtc());
        assertEquals(0L, afterFuture.getRunEpoch());

        // 2. Non-RATE_WAIT (WRITE_IO_WAIT, BUFFER_WAIT, BACKPRESSURE_WAIT) is preserved in activeWaits without faking throttlingActive
        telemetryService.ingestTelemetry("agent-1", Map.of(taskId, List.of(
                TaskThrottleTelemetrySample.builder()
                        .runEpoch(1L).sampleSeq(2L).meterVersion(ThrottleConstants.METER_VERSION)
                        .phase(ThrottlePhase.CDC).direction(ThrottleDirection.OUTPUT)
                        .windowStartUtc(clock.millis() - 5_000L).windowEndUtc(clock.millis())
                        .durationNanos(5_000_000_000L).timeQuality(TimeQuality.ALIGNED).appliedVersion(1L)
                        .admittedEvents(100L).estimatedAdmittedBytes(10_000L).sampleCount(2L)
                        .sampleQuality(SampleQuality.VALID).waitReason(WaitReason.WRITE_IO_WAIT)
                        .waitingDimensions(EnumSet.noneOf(ThrottleDimension.class)).bufferWatermark(0.85d)
                        .logPositionStatus(null)
                        .build()
        )));
        TaskThrottleLiveStatusView liveIoWait = telemetryService.evaluateLiveStatus(taskId);
        assertFalse(liveIoWait.isThrottlingActive());
        assertEquals(1, liveIoWait.getActiveWaits().size());
        assertEquals(WaitReason.WRITE_IO_WAIT, liveIoWait.getActiveWaits().get(0).getWaitReason());
        assertEquals(LogPositionStatus.UNKNOWN, liveIoWait.getActiveWaits().get(0).getLogPositionStatus());

        // 3. Policy takeover pushes authorizedEpoch to 2; a stale TM snapshot holding authorizedEpoch=1 MUST NOT regress live status back to epoch=1
        String taskKey = TaskThrottlePolicyEntity.buildTaskKey("tenant-1", "sync", taskId);
        mongo.ops().updateFirst(
                Query.query(org.springframework.data.mongodb.core.query.Criteria.where("_id").is(taskKey)),
                new org.springframework.data.mongodb.core.query.Update().set("currentRunEpoch", 2L),
                TaskThrottlePolicyEntity.class);
        telemetryService.ingestTelemetry("agent-1", Map.of(taskId, List.of(
                sample(taskId, 2L, 1L, ThrottlePhase.CDC, ThrottleDirection.INPUT,
                        clock.millis() - 5_000L, clock.millis(), WaitReason.BUFFER_WAIT,
                        EnumSet.noneOf(ThrottleDimension.class), 1_000L, SampleQuality.VALID, TimeQuality.ALIGNED)
        )));
        assertEquals(2L, telemetryService.evaluateLiveStatus(taskId).getRunEpoch());

        mongo.ops().updateFirst(
                Query.query(org.springframework.data.mongodb.core.query.Criteria.where("_id").is(taskKey)),
                new org.springframework.data.mongodb.core.query.Update().set("currentRunEpoch", 1L),
                TaskThrottlePolicyEntity.class);
        telemetryService.ingestTelemetry("agent-1", Map.of(taskId, List.of(
                sample(taskId, 1L, 99L, ThrottlePhase.CDC, ThrottleDirection.INPUT,
                        clock.millis() - 5_000L, clock.millis(), WaitReason.BACKPRESSURE_WAIT,
                        EnumSet.noneOf(ThrottleDimension.class), 1_000L, SampleQuality.VALID, TimeQuality.ALIGNED)
        )));
        TaskThrottleLiveStatusView preservedEpoch2 = telemetryService.evaluateLiveStatus(taskId);
        assertEquals(2L, preservedEpoch2.getRunEpoch(), "Stale lower authorizedEpoch must never regress persisted live status epoch");
        assertEquals(WaitReason.BUFFER_WAIT, preservedEpoch2.getActiveWaits().get(0).getWaitReason());

        // Explicit clearLiveStatus resets state cleanly when a task is rebuilt
        telemetryService.clearLiveStatus(taskId);
        clock.advanceMillis(20_000L);
        telemetryService.ingestTelemetry("agent-1", Map.of(taskId, List.of(
                sample(taskId, 1L, 1L, ThrottlePhase.CDC, ThrottleDirection.INPUT,
                        clock.millis() - 5_000L, clock.millis(), WaitReason.BACKPRESSURE_WAIT,
                        EnumSet.noneOf(ThrottleDimension.class), 1_000L, SampleQuality.VALID, TimeQuality.ALIGNED)
        )));
        TaskThrottleLiveStatusView recovered = telemetryService.evaluateLiveStatus(taskId);
        assertEquals(1L, recovered.getRunEpoch());
        assertFalse(recovered.isStatusUnknown());
        assertEquals(WaitReason.BACKPRESSURE_WAIT, recovered.getActiveWaits().get(0).getWaitReason());
    }

    @Test
    void rankingHonorsCustomWindowSecondsInRangeAndRejectsInvalidValues() {
        long end = clock.millis();
        long start600 = end - 600_000L;
        ObjectId oid = MongoUtils.toObjectId("65f000000000000000000413");
        String taskId = oid.toHexString();
        when(chartViewService.getViewTaskDtoByUser(user)).thenReturn(List.of(buildTask(oid, "sync", "win-600-task")));

        // 560s covered out of 600s -> 93.3% >= 90%, 560MB / 560s = 1.0 MB/s
        telemetryService.ingestTelemetry("agent-1", Map.of(taskId, List.of(
                sample(taskId, 1L, 1L, ThrottlePhase.CDC, ThrottleDirection.OUTPUT,
                        start600, start600 + 560_000L, WaitReason.NONE, EnumSet.noneOf(ThrottleDimension.class),
                        560_000_000L, SampleQuality.VALID, TimeQuality.ALIGNED)
        )));
        TaskThrottleRankingResponse win600 =
                telemetryService.queryEstimatedDataRateRanking(user, ThrottleDirection.OUTPUT, 600L, 5);
        assertEquals(600L, win600.getWindowSeconds());
        assertEquals(1, win600.getItems().size());
        assertEquals(1.0d, win600.getItems().get(0).getEstimatedMbPerSec(), 1e-6);

        for (long invalid : new long[]{-1L, 0L, 60L, 7200L}) {
            BizException ex = assertThrows(BizException.class,
                    () -> telemetryService.queryEstimatedDataRateRanking(user, ThrottleDirection.OUTPUT, invalid, 5));
            assertEquals(ThrottleConstants.ERR_INVALID_WINDOW, ex.getErrorCode());
        }
    }

    @Test
    void staleStopEvidenceDoesNotClearLiveStatusOfCurrentEpochAndRankingIsolatesRunEpoch() {
        registerAgent("agent-live-1");
        ObjectId t1Oid = MongoUtils.toObjectId("65f000000000000000000301");
        String t1Id = t1Oid.toHexString();
        TaskDto t1 = buildTask(t1Oid, "sync", "epoch-isolated-task");

        policyService.updatePolicy("sync", t1Id, updateReq(0L, 1_000_000L), user);
        assertEquals(1L, guardService.authorizeStartOrTakeover(t1, "agent-live-1").runEpoch());

        telemetryService.ingestTelemetry("agent-live-1", Map.of(t1Id, List.of(sample(
                t1Id, 1L, 1L, ThrottlePhase.FULL, ThrottleDirection.OUTPUT,
                clock.millis() - 300_000L, clock.millis(),
                WaitReason.NONE, Set.of(), 3_000_000_000L, SampleQuality.VALID, TimeQuality.ALIGNED))));

        assertNotNull(guardService.submitStopEvidence(signStopEvidence("agent-live-1", TaskThrottleStopEvidenceDto.builder()
                .taskId(t1Id).oldAgentId("agent-live-1").oldRunEpoch(1L).evidenceRef("ev-1").observedAt(clock.millis()).writeSettled(true).build()), false));
        registerAgent("agent-live-2");
        assertEquals(2L, guardService.authorizeStartOrTakeover(t1, "agent-live-2").runEpoch());

        telemetryService.ingestTelemetry("agent-live-2", Map.of(t1Id, List.of(sample(
                t1Id, 2L, 1L, ThrottlePhase.FULL, ThrottleDirection.OUTPUT,
                clock.millis() - 300_000L, clock.millis(),
                WaitReason.RATE_WAIT, Set.of(ThrottleDimension.BYTES), 300_000_000L, SampleQuality.VALID, TimeQuality.ALIGNED))));
        assertTrue(telemetryService.evaluateLiveStatus(t1Id).isThrottlingActive());

        // Stale stop evidence arriving late must NOT clear live status of epoch 2
        agentController.uploadStopEvidence(signStopEvidence("agent-live-1", TaskThrottleStopEvidenceDto.builder()
                .taskId(t1Id).oldAgentId("agent-live-1").oldRunEpoch(1L).evidenceRef("late-stale-ev").observedAt(clock.millis()).writeSettled(true).build()));
        assertTrue(telemetryService.evaluateLiveStatus(t1Id).isThrottlingActive());

        // Ranking must ONLY aggregate epoch 2 samples (1 MB/s), NOT merge epoch 1 (10 MB/s) + epoch 2
        when(chartViewService.getViewTaskDtoByUser(user)).thenReturn(List.of(t1));
        TaskThrottleRankingResponse ranking = telemetryService.queryEstimatedDataRateRanking(
                user, ThrottleDirection.OUTPUT, 300L, 5);
        assertEquals(1, ranking.getItems().size());
        assertEquals(300_000_000L, ranking.getItems().get(0).getTotalEstimatedBytes());
        assertEquals(1.0d, ranking.getItems().get(0).getEstimatedMbPerSec(), 0.05d);
    }

    @Test
    void applyThrottleStatusWhereRewritesPrePaginationCriteriaSafely() {
        registerAgent("agent-w-1");
        ObjectId enabledOid = MongoUtils.toObjectId("65f000000000000000000401");
        String enabledId = enabledOid.toHexString();
        policyService.updatePolicy("sync", enabledId, updateReq(0L, 1_000_000L), user);

        com.tapdata.tm.base.dto.Where enabledWhere = new com.tapdata.tm.base.dto.Where();
        enabledWhere.put("throttleStatus", "enabled");
        assertTrue(telemetryService.applyThrottleStatusWhere(enabledWhere));
        assertFalse(enabledWhere.containsKey("throttleStatus"));
        assertEquals(Map.of("$in", List.of(enabledOid)), enabledWhere.get("_id"));

        // Single _id equal to an enabled task combined with throttleStatus=disabled is disjoint -> short-circuits false
        com.tapdata.tm.base.dto.Where disabledConflictWhere = new com.tapdata.tm.base.dto.Where();
        disabledConflictWhere.put("throttleStatus", "disabled");
        disabledConflictWhere.put("_id", enabledOid);
        assertFalse(telemetryService.applyThrottleStatusWhere(disabledConflictWhere));

        // Single _id of a non-enabled task combined with throttleStatus=disabled remains valid without $and
        ObjectId nonEnabledOid = MongoUtils.toObjectId("65f000000000000000000499");
        com.tapdata.tm.base.dto.Where disabledNonConflictWhere = new com.tapdata.tm.base.dto.Where();
        disabledNonConflictWhere.put("throttleStatus", "disabled");
        disabledNonConflictWhere.put("_id", nonEnabledOid);
        assertTrue(telemetryService.applyThrottleStatusWhere(disabledNonConflictWhere));
        assertFalse(disabledNonConflictWhere.containsKey("$and"));
        assertEquals(nonEnabledOid, disabledNonConflictWhere.get("_id"));

        // Non-mergeable _id operator falls back to appending $and without clobbering existing operator
        com.tapdata.tm.base.dto.Where disabledFallbackWhere = new com.tapdata.tm.base.dto.Where();
        disabledFallbackWhere.put("throttleStatus", "disabled");
        disabledFallbackWhere.put("_id", Map.of("$ne", nonEnabledOid));
        assertTrue(telemetryService.applyThrottleStatusWhere(disabledFallbackWhere));
        assertTrue(disabledFallbackWhere.containsKey("$and"));

        com.tapdata.tm.base.dto.Where waitingWhere = new com.tapdata.tm.base.dto.Where();
        waitingWhere.put("throttleStatus", "waiting_agent");
        assertFalse(telemetryService.applyThrottleStatusWhere(waitingWhere));

        telemetryService.ingestTelemetry("agent-w-1", Map.of(enabledId, List.of(sample(
                enabledId, 0L, 1L, ThrottlePhase.CDC, ThrottleDirection.INPUT,
                clock.millis() - 5_000L, clock.millis(),
                WaitReason.RATE_WAIT, Set.of(ThrottleDimension.QPS), 100L, SampleQuality.VALID, TimeQuality.ALIGNED))));
        com.tapdata.tm.base.dto.Where throttlingWhere = new com.tapdata.tm.base.dto.Where();
        throttlingWhere.put("throttleStatus", "throttling");
        assertTrue(telemetryService.applyThrottleStatusWhere(throttlingWhere));
        assertEquals(Map.of("$in", List.of(enabledOid)), throttlingWhere.get("_id"));

        // While enabledId is actively throttling, configured_idle returns false (empty set)
        com.tapdata.tm.base.dto.Where idleWhileActiveWhere = new com.tapdata.tm.base.dto.Where();
        idleWhileActiveWhere.put("throttleStatus", "configured_idle");
        assertFalse(telemetryService.applyThrottleStatusWhere(idleWhileActiveWhere));

        // Second configured task without active throttling matches configured_idle
        ObjectId idleOid = MongoUtils.toObjectId("65f000000000000000000402");
        policyService.updatePolicy("sync", idleOid.toHexString(), updateReq(0L, 2_000_000L), user);
        com.tapdata.tm.base.dto.Where idleWhere = new com.tapdata.tm.base.dto.Where();
        idleWhere.put("throttleStatus", "configured_idle");
        assertTrue(telemetryService.applyThrottleStatusWhere(idleWhere));
        assertEquals(Map.of("$in", List.of(idleOid)), idleWhere.get("_id"));

        // Advancing clock past 15s marks enabledId statusUnknown=true so unknown filter matches enabledId
        clock.advanceMillis(16_000L);
        com.tapdata.tm.base.dto.Where unknownWhere = new com.tapdata.tm.base.dto.Where();
        unknownWhere.put("throttleStatus", "unknown");
        assertTrue(telemetryService.applyThrottleStatusWhere(unknownWhere));
        assertEquals(Map.of("$in", List.of(enabledOid)), unknownWhere.get("_id"));
    }

    private void registerAgent(String agentId) {
        java.security.KeyPair kp = agentKeys.computeIfAbsent(agentId, k -> AgentThrottleSignature.generateKeyPair());
        String pubKey = AgentThrottleSignature.encodePublicKey(kp.getPublic());
        long reportedAt = clock.millis();
        String sig = AgentThrottleSignature.sign(
                kp.getPrivate(), AgentThrottleSignature.capabilityPayload(agentId, reportedAt, pubKey));
        guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId(agentId)
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate", "logCollector"))
                .reportedAt(reportedAt)
                .publicKey(pubKey)
                .registrationSignature(sig)
                .build());
    }

    private TaskThrottleStopEvidenceDto signStopEvidence(String agentId, TaskThrottleStopEvidenceDto dto) {
        java.security.KeyPair kp = agentKeys.get(agentId);
        assertNotNull(kp, "Missing keyPair for agent " + agentId);
        dto.setAgentSignature(AgentThrottleSignature.sign(kp.getPrivate(), AgentThrottleSignature.stopEvidencePayload(dto)));
        return dto;
    }

    @Test
    void applyThrottleStatusWhereMergesExistingPipelineIdsAndDisjointSetsCleanly() {
        ObjectId id1 = new ObjectId("65f000000000000000000901");
        ObjectId id2 = new ObjectId("65f000000000000000000902");
        ObjectId id3 = new ObjectId("65f000000000000000000903");
        ObjectId otherId = new ObjectId("65f000000000000000000904");

        // Configure id2 & otherId as enabled (idle), id1 & id3 disabled
        mongo.ops().insert(TaskThrottlePolicyEntity.builder()
                .id(TaskThrottlePolicyEntity.buildTaskKey("tenant-1", "sync", id2.toHexString()))
                .taskId(id2.toHexString())
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(10L).build()))
                .build());
        mongo.ops().insert(TaskThrottlePolicyEntity.builder()
                .id(TaskThrottlePolicyEntity.buildTaskKey("tenant-1", "sync", otherId.toHexString()))
                .taskId(otherId.toHexString())
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(10L).build()))
                .build());

        // 1. Pipeline ($in: [id1, id2, id3]) + configured_idle (id2, otherId) -> single _id $in [id2], no $and
        com.tapdata.tm.base.dto.Where whereIdle = new com.tapdata.tm.base.dto.Where();
        whereIdle.put("id", Map.of("$in", List.of(id1.toHexString(), id2.toHexString(), id3.toHexString())));
        whereIdle.put("throttleStatus", "configured_idle");
        assertTrue(telemetryService.applyThrottleStatusWhere(whereIdle));
        assertFalse(whereIdle.containsKey("$and"));
        assertFalse(whereIdle.containsKey("id"));
        assertEquals(Map.of("$in", List.of(id2)), whereIdle.get("_id"));

        // 2. Pipeline ($in: [id1, id2, id3]) + disabled (exclude id2, otherId) -> _id $in [id1, id3]
        com.tapdata.tm.base.dto.Where whereDisabled = new com.tapdata.tm.base.dto.Where();
        whereDisabled.put("id", Map.of("$in", List.of(id1.toHexString(), id2.toHexString(), id3.toHexString())));
        whereDisabled.put("throttleStatus", "disabled");
        assertTrue(telemetryService.applyThrottleStatusWhere(whereDisabled));
        assertFalse(whereDisabled.containsKey("$and"));
        assertEquals(Map.of("$in", List.of(id1, id3)), whereDisabled.get("_id"));

        // 3. Disjoint Pipeline ([id1]) + configured_idle -> returns false cleanly
        com.tapdata.tm.base.dto.Where whereDisjoint = new com.tapdata.tm.base.dto.Where();
        whereDisjoint.put("_id", Map.of("$in", List.of(id1.toHexString())));
        whereDisjoint.put("throttleStatus", "configured_idle");
        assertFalse(telemetryService.applyThrottleStatusWhere(whereDisjoint));
    }

    @Test
    void agentControlPlaneEndpointsEnforceCallerOwnershipAndReceiptVersionBounds() {
        registerAgent("agent-tenant1");
        ObjectId oid1 = MongoUtils.toObjectId("65f000000000000000000421");
        String t1Id = oid1.toHexString();
        ObjectId unthrottledOid = MongoUtils.toObjectId("65f000000000000000000422");
        String unthrottledId = unthrottledOid.toHexString();

        policyService.updatePolicy("sync", t1Id, updateReq(0L, 1_000_000L), user);
        TaskDto t1Dto = buildTask(oid1, "sync", "t1-sync");
        guardService.authorizeStartOrTakeover(t1Dto, "agent-tenant1");
        // Advance desiredVersion to 2 while run is active -> applyStatus becomes APPLY_PENDING
        policyService.updatePolicy("sync", t1Id, updateReq(1L, 2_000_000L), user);

        String taskKey = TaskThrottlePolicyEntity.buildTaskKey("tenant-1", "sync", t1Id);

        // Spec-10: receipt with policyVersion > desiredVersion (e.g. 99 > 2) is ignored
        telemetryService.ingestReceipts("agent-tenant1", List.of(TaskThrottleApplyReceipt.builder()
                .taskKey(taskKey).runEpoch(1L).policyVersion(99L).outcome("APPLIED").appliedAt(clock.millis()).build()));
        assertEquals(0L, policyService.getPolicyView("sync", t1Id, user).getAppliedVersion());

        // Spec-10: intermediate v1 (< desiredVersion=2) advances appliedVersion=1 but keeps APPLY_PENDING
        telemetryService.ingestReceipts("agent-tenant1", List.of(TaskThrottleApplyReceipt.builder()
                .taskKey(taskKey).runEpoch(1L).policyVersion(1L).outcome("APPLIED").appliedAt(clock.millis()).build()));
        TaskThrottlePolicyView afterV1 = policyService.getPolicyView("sync", t1Id, user);
        assertEquals(1L, afterV1.getAppliedVersion());
        assertEquals(TaskThrottlePolicyEntity.APPLY_PENDING, afterV1.getApplyStatus());

        // Intermediate v1 FAILED also does NOT overwrite APPLY_PENDING for desiredVersion=2
        telemetryService.ingestReceipts("agent-tenant1", List.of(TaskThrottleApplyReceipt.builder()
                .taskKey(taskKey).runEpoch(1L).policyVersion(1L).outcome("FAILED").reason("stale fail").build()));
        assertEquals(TaskThrottlePolicyEntity.APPLY_PENDING, policyService.getPolicyView("sync", t1Id, user).getApplyStatus());

        // Reaching desiredVersion=2 transitions applyStatus to APPLY_APPLIED
        telemetryService.ingestReceipts("agent-tenant1", List.of(TaskThrottleApplyReceipt.builder()
                .taskKey(taskKey).runEpoch(1L).policyVersion(2L).outcome("APPLIED").appliedAt(clock.millis()).build()));
        assertEquals(2L, policyService.getPolicyView("sync", t1Id, user).getAppliedVersion());
        assertEquals(TaskThrottlePolicyEntity.APPLY_APPLIED, policyService.getPolicyView("sync", t1Id, user).getApplyStatus());

        // R7-4: Caller authorization on /delta, /receipts, /telemetry
        com.tapdata.tm.task.service.TaskServiceImpl mockTaskSvc = mock(com.tapdata.tm.task.service.TaskServiceImpl.class);
        telemetryService.setTaskService(mockTaskSvc);
        TaskDto ownedUnthrottled = buildTask(unthrottledOid, "sync", "plain-sync");
        ownedUnthrottled.setAgentId("agent-tenant1");

        UserDetail ownerAgentCaller = mock(UserDetail.class);
        when(ownerAgentCaller.isRoot()).thenReturn(false);
        when(ownerAgentCaller.getCustomerId()).thenReturn("tenant-1");
        when(ownerAgentCaller.getUserId()).thenReturn("user-1");
        when(ownerAgentCaller.getAuthType()).thenReturn(com.tapdata.tm.accessToken.dto.AuthType.ACCESS_CODE.getValue());
        when(mockTaskSvc.checkExistById(unthrottledOid, ownerAgentCaller)).thenReturn(ownedUnthrottled);

        // Register capability bound to tenant-1
        java.security.KeyPair kp1 = com.tapdata.tm.commons.throttle.AgentThrottleSignature.generateKeyPair();
        String pub1 = com.tapdata.tm.commons.throttle.AgentThrottleSignature.encodePublicKey(kp1.getPublic());
        long repAt = clock.millis();
        guardService.registerCapabilities(com.tapdata.tm.commons.throttle.AgentThrottleCapabilities.builder()
                .schemaVersion(1).agentId("agent-tenant1").throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION).reportedAt(repAt)
                .publicKey(pub1)
                .registrationSignature(com.tapdata.tm.commons.throttle.AgentThrottleSignature.sign(
                        kp1.getPrivate(),
                        com.tapdata.tm.commons.throttle.AgentThrottleSignature.capabilityPayload("agent-tenant1", repAt, pub1)))
                .build(), ownerAgentCaller);

        UserDetail otherTenantCaller = mock(UserDetail.class);
        when(otherTenantCaller.isRoot()).thenReturn(false);
        when(otherTenantCaller.getCustomerId()).thenReturn("tenant-evil");
        when(otherTenantCaller.getUserId()).thenReturn("user-evil");
        when(otherTenantCaller.getAuthType()).thenReturn(com.tapdata.tm.accessToken.dto.AuthType.ACCESS_CODE.getValue());

        UserDetail webSessionCaller = mock(UserDetail.class);
        when(webSessionCaller.getAuthType()).thenReturn(com.tapdata.tm.accessToken.dto.AuthType.USERNAME_LOGIN.getValue());

        java.util.concurrent.atomic.AtomicReference<UserDetail> activeCaller = new java.util.concurrent.atomic.AtomicReference<>(webSessionCaller);
        com.tapdata.tm.throttle.controller.AgentThrottleController securedCtrl =
                new com.tapdata.tm.throttle.controller.AgentThrottleController(guardService, telemetryService) {
                    @Override
                    protected UserDetail currentUser() {
                        return activeCaller.get();
                    }
                };

        // Web session rejected on /delta, /receipts, /telemetry
        assertEquals("NotAuthorized", assertThrows(BizException.class,
                () -> securedCtrl.pullDelta("agent-tenant1", 0L)).getErrorCode());
        assertEquals("NotAuthorized", assertThrows(BizException.class,
                () -> securedCtrl.uploadReceipts(Map.of("agentId", "agent-tenant1", "receipts", List.of()))).getErrorCode());
        assertEquals("NotAuthorized", assertThrows(BizException.class,
                () -> securedCtrl.uploadTelemetry(Map.of("agentId", "agent-tenant1", "samplesByTask", Map.of()))).getErrorCode());

        // Cross-tenant & unknown agent rejected
        activeCaller.set(otherTenantCaller);
        assertEquals("NotAuthorized", assertThrows(BizException.class,
                () -> securedCtrl.pullDelta("agent-tenant1", 0L)).getErrorCode());
        assertEquals("NotAuthorized", assertThrows(BizException.class,
                () -> securedCtrl.pullDelta("non-existent-agent", 0L)).getErrorCode());

        // Authorized tenant-1 agent succeeds for its own policy & unthrottled task, but fails if spoofing foreign taskId
        activeCaller.set(ownerAgentCaller);
        assertEquals(1, securedCtrl.pullDelta("agent-tenant1", 0L).getData().getDirectives().size());
        long now = clock.millis();
        securedCtrl.uploadTelemetry(Map.of("agentId", "agent-tenant1", "samplesByTask", Map.of(
                unthrottledId, List.of(sample(unthrottledId, 0L, 1L, ThrottlePhase.CDC, ThrottleDirection.OUTPUT,
                        now - 5000L, now, WaitReason.NONE, Set.of(), 4096L, SampleQuality.VALID, TimeQuality.ALIGNED))
        )));
        ObjectId foreignTaskOid = MongoUtils.toObjectId("65f000000000000000000429");
        when(mockTaskSvc.checkExistById(foreignTaskOid, ownerAgentCaller))
                .thenThrow(new BizException("Task.NotFound", "foreign task"));
        assertEquals("NotAuthorized", assertThrows(BizException.class,
                () -> securedCtrl.uploadTelemetry(Map.of("agentId", "agent-tenant1", "samplesByTask", Map.of(
                        foreignTaskOid.toHexString(), List.of(sample(foreignTaskOid.toHexString(), 1L, 1L, ThrottlePhase.CDC,
                                ThrottleDirection.OUTPUT, now - 5000L, now, WaitReason.RATE_WAIT,
                                Set.of(ThrottleDimension.QPS), 1024L, SampleQuality.VALID, TimeQuality.ALIGNED))
                )))).getErrorCode());

        // #3638-2: Mixed batch containing one deleted/unauthorized poison task + one healthy task isolates the poison task
        Map<String, Object> mixedMap = new java.util.LinkedHashMap<>();
        mixedMap.put(foreignTaskOid.toHexString(), List.of(sample(foreignTaskOid.toHexString(), 1L, 2L, ThrottlePhase.CDC,
                ThrottleDirection.OUTPUT, now - 5000L, now, WaitReason.RATE_WAIT,
                Set.of(ThrottleDimension.QPS), 1024L, SampleQuality.VALID, TimeQuality.ALIGNED)));
        mixedMap.put(unthrottledId, List.of(sample(unthrottledId, 0L, 2L, ThrottlePhase.CDC,
                ThrottleDirection.OUTPUT, now - 5000L, now, WaitReason.RATE_WAIT,
                Set.of(ThrottleDimension.BYTES), 8192L, SampleQuality.VALID, TimeQuality.ALIGNED)));
        assertDoesNotThrow(() -> securedCtrl.uploadTelemetry(Map.of("agentId", "agent-tenant1", "samplesByTask", mixedMap)));
        assertTrue(telemetryService.evaluateLiveStatus(unthrottledId).isThrottlingActive(),
                "Healthy task in the same batch must still be ingested when another task is deleted/unauthorized");

        // #3638-7: MeasurementEntity.averageValues aggregates categorical codes by worst rank & bitmask by bitwise OR (never averages)
        com.tapdata.tm.monitor.entity.MeasurementEntity meas = new com.tapdata.tm.monitor.entity.MeasurementEntity();
        io.tapdata.common.sample.request.Sample s1 = new io.tapdata.common.sample.request.Sample();
        s1.setDate(new Date(now - 5000L));
        s1.setVs(Map.of(
                com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_THROTTLE_LOG_POSITION_STATUS_CODE, LogPositionStatus.NORMAL.code(),
                com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_THROTTLE_WAIT_REASON_CODE, WaitReason.NONE.code(),
                com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_THROTTLE_WAITING_DIM_MASK, 1));
        io.tapdata.common.sample.request.Sample s2 = new io.tapdata.common.sample.request.Sample();
        s2.setDate(new Date(now));
        s2.setVs(Map.of(
                com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_THROTTLE_LOG_POSITION_STATUS_CODE, LogPositionStatus.UNKNOWN.code(),
                com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_THROTTLE_WAIT_REASON_CODE, WaitReason.BUFFER_WAIT.code(),
                com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_THROTTLE_WAITING_DIM_MASK, 2));
        meas.setSamples(List.of(s1, s2));
        Map<String, Number> avg = meas.averageValues();
        assertEquals(LogPositionStatus.UNKNOWN.code(),
                avg.get(com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_THROTTLE_LOG_POSITION_STATUS_CODE).intValue(),
                "NORMAL(0) + UNKNOWN(3) must aggregate to worst status UNKNOWN(3), never averaged to 1.5/WARN_70");
        assertEquals(WaitReason.BUFFER_WAIT.code(),
                avg.get(com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_THROTTLE_WAIT_REASON_CODE).intValue(),
                "NONE(0) + BUFFER_WAIT(3) must aggregate to worst reason BUFFER_WAIT(3), never averaged");
        assertEquals(3,
                avg.get(com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_THROTTLE_WAITING_DIM_MASK).intValue(),
                "Bitmask must combine via bitwise OR (1 | 2 = 3), never averaged");

        // S5-3: sampleConfigVersion & cumulative cancelled counters take window max instead of arithmetic mean
        io.tapdata.common.sample.request.Sample ms1 = new io.tapdata.common.sample.request.Sample();
        ms1.setDate(new Date(now - 5000L));
        ms1.setVs(Map.of(
                com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_SAMPLE_CONFIG_VERSION, 2L,
                com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_CANCELLED_AFTER_DEBIT_EVENTS, 4L,
                com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_CANCELLED_ESTIMATED_BYTES, 4_096L));
        io.tapdata.common.sample.request.Sample ms2 = new io.tapdata.common.sample.request.Sample();
        ms2.setDate(new Date(now));
        ms2.setVs(Map.of(
                com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_SAMPLE_CONFIG_VERSION, 5L,
                com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_CANCELLED_AFTER_DEBIT_EVENTS, 9L,
                com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_CANCELLED_ESTIMATED_BYTES, 9_216L));
        com.tapdata.tm.monitor.entity.MeasurementEntity measMax = new com.tapdata.tm.monitor.entity.MeasurementEntity();
        measMax.setSamples(List.of(ms1, ms2));
        Map<String, Number> avgMax = measMax.averageValues();
        assertEquals(5L, avgMax.get(com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_SAMPLE_CONFIG_VERSION).longValue());
        assertEquals(9L, avgMax.get(com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_CANCELLED_AFTER_DEBIT_EVENTS).longValue());
        assertEquals(9_216L, avgMax.get(com.tapdata.tm.commons.metrics.MetricCons.SS.VS.F_CANCELLED_ESTIMATED_BYTES).longValue());

        // S5-5: Ranking boundary-straddling sample pro-rates admitted bytes by clipped interval overlap
        ObjectId clipOid = MongoUtils.toObjectId("65f000000000000000000979");
        String clipTaskId = clipOid.toHexString();
        TaskDto clipTask = buildTask(clipOid, "sync", "clip-ranking-task");
        when(chartViewService.getViewTaskDtoByUser(user)).thenReturn(List.of(clipTask));
        // Window [now - 300_000, now]: first sample straddles [now - 303_000, now - 298_000] (2s of 5s inside -> 40% of 100MB = 40MB)
        // plus [now - 298_000, now] (298s inside -> 260MB) => total 300MB over 300s = 1.0 MB/s (not 360MB / 300s = 1.2 MB/s)
        telemetryService.ingestTelemetry("agent-1", Map.of(clipTaskId, List.of(
                sample(clipTaskId, 1L, 1L, ThrottlePhase.CDC, ThrottleDirection.INPUT,
                        now - 303_000L, now - 298_000L, WaitReason.NONE, Set.of(), 100_000_000L, SampleQuality.VALID, TimeQuality.ALIGNED),
                sample(clipTaskId, 1L, 2L, ThrottlePhase.CDC, ThrottleDirection.INPUT,
                        now - 298_000L, now, WaitReason.NONE, Set.of(), 260_000_000L, SampleQuality.VALID, TimeQuality.ALIGNED)
        )));
        var clipRanking = telemetryService.queryEstimatedDataRateRanking(user, ThrottleDirection.INPUT, 300L, 5);
        var clipRankedItem = clipRanking.getItems().stream()
                .filter(it -> clipTaskId.equals(it.getTaskId()))
                .findFirst().orElse(null);
        assertNotNull(clipRankedItem);
        assertEquals(1.0d, clipRankedItem.getEstimatedMbPerSec(), 1e-4,
                "Boundary-straddling sample must pro-rate bytes proportionally to clipped overlap");

        // S5-6: LogCollectorController#find escapes regex metacharacters in connectionName & taskName filters
        telemetryService.ingestTelemetry("agent-1", Map.of(clipTaskId, List.of(
                sample(clipTaskId, 1L, 3L, ThrottlePhase.CDC, ThrottleDirection.INPUT,
                        now - 5_000L, now, WaitReason.RATE_WAIT, Set.of(ThrottleDimension.QPS), 1_000L, SampleQuality.VALID, TimeQuality.ALIGNED)
        )));
        com.tapdata.tm.task.service.LogCollectorService mockLcSvc = mock(com.tapdata.tm.task.service.LogCollectorService.class);
        when(mockLcSvc.find(any(), any())).thenReturn(new com.tapdata.tm.base.dto.Page<>(0L, List.of()));
        com.tapdata.tm.task.controller.LogCollectorController lcCtrl = new com.tapdata.tm.task.controller.LogCollectorController() {
            @Override
            public UserDetail getLoginUser() {
                return user;
            }
        };
        lcCtrl.setLogCollectorService(mockLcSvc);
        lcCtrl.setLogCollectorExtendService(mock(com.tapdata.tm.task.service.LogCollectorExtendService.class));
        lcCtrl.setTaskService(mock(com.tapdata.tm.task.service.TaskService.class));
        com.tapdata.tm.ds.service.impl.DataSourceService mockDsSvc = mock(com.tapdata.tm.ds.service.impl.DataSourceService.class);
        com.tapdata.tm.commons.schema.DataSourceConnectionDto dsDto = new com.tapdata.tm.commons.schema.DataSourceConnectionDto();
        dsDto.setId(new ObjectId("65f000000000000000000980"));
        org.mockito.ArgumentCaptor<Query> dsQueryCap = org.mockito.ArgumentCaptor.forClass(Query.class);
        when(mockDsSvc.findAll(dsQueryCap.capture())).thenReturn(List.of(dsDto));
        lcCtrl.setTaskThrottleTelemetryAndRankingService(telemetryService);
        lcCtrl.setDataSourceService(mockDsSvc);
        String rawFilterJson = "{\"where\":{\"connectionName\":\"conn[prod](a*b+)\",\"taskName\":\"task[1](\",\"throttleStatus\":\"throttling\"},\"limit\":20,\"skip\":0}";
        try (var dpMock = org.mockito.Mockito.mockStatic(com.tapdata.tm.permissions.DataPermissionHelper.class)) {
            dpMock.when(() -> com.tapdata.tm.permissions.DataPermissionHelper.check(
                    any(), any(), any(), any(), any(), any(), any()))
                    .thenAnswer(inv -> ((java.util.function.Supplier<?>) inv.getArgument(5)).get());
            assertDoesNotThrow(() -> lcCtrl.find(rawFilterJson));
        }
        assertNotNull(dsQueryCap.getValue());
        String queryStr = String.valueOf(dsQueryCap.getValue().getQueryObject());
        assertTrue(queryStr.contains("\\Qconn[prod](a*b+)\\E"), "connectionName regex must be escaped via Pattern.quote");

        // Poison receipt isolation: an unauthorized receipt in the same batch must be skipped without blocking valid receipts
        registerAgent("agent-good-rcpt");
        registerAgent("agent-other-rcpt");
        ObjectId rcptGoodOid = MongoUtils.toObjectId("65f000000000000000000971");
        ObjectId rcptStolenOid = MongoUtils.toObjectId("65f000000000000000000972");
        String rcptGoodId = rcptGoodOid.toHexString();
        String rcptStolenId = rcptStolenOid.toHexString();
        policyService.updatePolicy("sync", rcptGoodId, updateReq(0L, 1_000_000L), user);
        policyService.updatePolicy("sync", rcptStolenId, updateReq(0L, 1_000_000L), user);
        guardService.authorizeStartOrTakeover(buildTask(rcptGoodOid, "sync", "rcpt-good"), "agent-good-rcpt");
        guardService.authorizeStartOrTakeover(buildTask(rcptStolenOid, "sync", "rcpt-stolen"), "agent-other-rcpt");

        UserDetail agentCaller = mock(UserDetail.class);
        when(agentCaller.getCustomerId()).thenReturn("tenant-1");
        when(agentCaller.getUserId()).thenReturn("user-1");
        when(agentCaller.isRoot()).thenReturn(false);

        List<TaskThrottleApplyReceipt> mixedReceipts = List.of(
                TaskThrottleApplyReceipt.builder()
                        .taskKey(TaskThrottlePolicyEntity.buildTaskKey("tenant-1", "sync", rcptStolenId))
                        .runEpoch(1L).policyVersion(1L).outcome("APPLIED").appliedAt(now).build(),
                TaskThrottleApplyReceipt.builder()
                        .taskKey(TaskThrottlePolicyEntity.buildTaskKey("tenant-1", "sync", rcptGoodId))
                        .runEpoch(1L).policyVersion(1L).outcome("APPLIED").appliedAt(now).build()
        );
        assertDoesNotThrow(() -> telemetryService.ingestReceipts("agent-good-rcpt", mixedReceipts, agentCaller));
        TaskThrottlePolicyView goodView = policyService.getPolicyView("sync", rcptGoodId, user);
        assertEquals(1L, goodView.getAppliedVersion(), "Valid receipt after poison receipt must still be applied");
        assertEquals(TaskThrottlePolicyEntity.APPLY_APPLIED, goodView.getApplyStatus());
        TaskThrottlePolicyView stolenView = policyService.getPolicyView("sync", rcptStolenId, user);
        assertEquals(0L, stolenView.getAppliedVersion(), "Unauthorized poison receipt must be skipped");
    }

    private static TaskDto buildTask(ObjectId id, String syncType, String name) {
        TaskDto dto = new TaskDto();
        dto.setId(id);
        dto.setSyncType(syncType);
        dto.setType("initial_sync+cdc");
        dto.setName(name);
        dto.setCustomId("tenant-1");
        dto.setUserId("user-1");
        return dto;
    }

    private static TaskThrottlePolicyUpdateRequest updateReq(long expectedVer, long bytesPerSec) {
        return TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(expectedVer)
                .phases(Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder()
                        .enabled(true)
                        .bytesPerSec(bytesPerSec)
                        .build()))
                .build();
    }

    private static TaskThrottleTelemetrySample sample(
            String taskId,
            long runEpoch,
            long seq,
            ThrottlePhase phase,
            ThrottleDirection dir,
            long startUtc,
            long endUtc,
            WaitReason waitReason,
            Set<ThrottleDimension> waitingDims,
            Long estimatedBytes,
            SampleQuality sampleQuality,
            TimeQuality timeQuality) {
        return TaskThrottleTelemetrySample.builder()
                .runEpoch(runEpoch)
                .sampleSeq(seq)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .phase(phase)
                .direction(dir)
                .windowStartUtc(startUtc)
                .windowEndUtc(endUtc)
                .durationNanos((endUtc - startUtc) * 1_000_000L)
                .timeQuality(timeQuality)
                .appliedVersion(1L)
                .admittedEvents(1000L)
                .estimatedAdmittedBytes(estimatedBytes)
                .sampleCount(estimatedBytes == null ? 0L : 10L)
                .sampleQuality(sampleQuality)
                .waitReason(waitReason)
                .waitingDimensions(waitingDims)
                .bufferWatermark(0.2d)
                .logPositionStatus(LogPositionStatus.NORMAL)
                .build();
    }

    @Test
    void pullDeltaMarksFullSyncOnlyWhenActiveQueryActuallyExecuted() {
        registerAgent("agent-a");
        var validFull = telemetryService.pullDelta("agent-a", 0L);
        assertTrue(validFull.isFullSync());
        assertNotNull(validFull.getDirectives());

        var blankAgentResp = telemetryService.pullDelta("   ", 0L);
        assertFalse(blankAgentResp.isFullSync(), "Blank agentId skipped DB query so fullSync must be false");

        TaskThrottleTelemetryAndRankingService nullMongoSvc =
                new TaskThrottleTelemetryAndRankingService(null, sampleConfigService, clock);
        assertFalse(nullMongoSvc.pullDelta("agent-a", 0L).isFullSync(),
                "Unavailable mongo storage must never mark empty response as fullSync=true");
    }

    @Test
    void unthrottledTaskStaleTelemetryIsNotMarkedUnknownAndRemainsDisabled() {
        ObjectId unthrottledOid = MongoUtils.toObjectId("65f000000000000000000499");
        String unthrottledId = unthrottledOid.toHexString();
        telemetryService.ingestTelemetry("agent-1", Map.of(unthrottledId, List.of(sample(
                unthrottledId, 0L, 1L, ThrottlePhase.CDC, ThrottleDirection.OUTPUT,
                clock.millis() - 5_000L, clock.millis(),
                WaitReason.NONE, Set.of(), 512L, SampleQuality.VALID, TimeQuality.ALIGNED))));

        // Advance beyond the 15s live-status expiry window after an unthrottled task stops without stop-evidence
        clock.advanceMillis(20_000L);

        Map<String, TaskThrottleLiveStatusView> liveStatuses = telemetryService.evaluateLiveStatuses(List.of(unthrottledId));
        TaskThrottleLiveStatusView view = liveStatuses.get(unthrottledId);
        assertNotNull(view);
        assertFalse(view.isPolicyConfigured());
        assertFalse(view.isStatusUnknown(), "Unthrottled task must not be flagged statusUnknown after stopping");

        com.tapdata.tm.base.dto.Where unknownWhere = new com.tapdata.tm.base.dto.Where();
        unknownWhere.put("throttleStatus", "unknown");
        assertFalse(telemetryService.applyThrottleStatusWhere(unknownWhere),
                "Unthrottled task with expired metering telemetry must not match throttleStatus=unknown");

        com.tapdata.tm.base.dto.Where disabledWhere = new com.tapdata.tm.base.dto.Where();
        disabledWhere.put("throttleStatus", "disabled");
        assertTrue(telemetryService.applyThrottleStatusWhere(disabledWhere));
        assertNull(disabledWhere.get("_id"),
                "Unthrottled task with expired metering telemetry must remain included in throttleStatus=disabled");
    }

    private static final class MutableClock extends Clock {
        private final AtomicLong millis;

        MutableClock(long initialMillis) {
            this.millis = new AtomicLong(initialMillis);
        }

        void advanceMillis(long delta) {
            millis.addAndGet(delta);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(millis.get());
        }
    }
}
