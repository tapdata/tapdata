package io.tapdata.engine.it;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.AgentThrottleDeltaResponse;
import com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeResponse;
import com.tapdata.tm.commons.throttle.AgentThrottleSignature;
import com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import io.tapdata.engine.it.mock.MockTM;
import io.tapdata.flow.engine.V2.throttle.AgentMemoryBudgetPool;
import io.tapdata.flow.engine.V2.throttle.AgentThrottleSyncClient;
import io.tapdata.flow.engine.V2.throttle.TaskRunKey;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntime;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry;
import io.tapdata.observable.metric.throttle.MonotonicClock;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-15.4 防双写 Ed25519 停机证据签名、缺证据拒续跑（{@code STOP_EVIDENCE_REQUIRED}）、
 * {@code pending-stop-evidences.json} 代次去重/500上限/删档、可重试 vs 永久拒绝分流、
 * 损坏密钥自愈保留证据、{@code fullSync} 多跳孤儿围栏与同窗豁免，以及未排空写 {@code writeSettled=false}（MongoDB 副本集真库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#210} 6 条 MongoDB 用例：
 * {@code ENG-11-06}、{@code ENG-15.4-03} ~ {@code ENG-15.4-07}。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-15.4 防双写 Ed25519 停机证据、落盘补报与 fullSync 围栏（MongoDB 真库）")
class ThrottleStopEvidencePersistenceMongoIT {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static EngineFeatureHarness harness;

    @TempDir
    Path tempWorkDir;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithoutDbForge();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @AfterEach
    void resetMockRoutes() {
        harness.tm().clearHttpFaults();
        harness.tm().clearCustomEndpoints();
    }

    @Test
    @DisplayName("ENG-11-06 Ed25519 停机证据签发、缺证据拒续跑 STOP_EVIDENCE_REQUIRED、落盘补报验签与旧 runEpoch 断点拦截")
    void eng11_06_stopEvidenceSignRejectResumePersistReplayVerifyAndStaleEpochCheckpointFence() throws Exception {
        ClientMongoOperator op = Stage6ALifecycleSupport.newFastFailHttpOperator(harness);
        Path workDir = tempWorkDir.resolve("eng11-06");
        String agentId = harness.runtime().getInstanceNo();

        // 1. 启用 MockTM 限速控制面，验证缺证据续跑被拒 STOP_EVIDENCE_REQUIRED
        MockTM.ThrottleMock throttleMock = harness.tm().enableThrottleMock();
        throttleMock.setResumeAuthorizeResponseJson(
                "{\"code\":\"ok\",\"data\":{\"allowed\":false,\"retryable\":false,\"reason\":\""
                        + ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED
                        + ": Stop evidence required before resume\"}}");

        TaskThrottleRuntimeRegistry reg1 = new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
        reg1.configurePersistence(agentId, workDir);
        AgentThrottleSyncClient client1 = new AgentThrottleSyncClient(op, reg1);

        // 在真 MongoDB 同步任务上打开受保护限速运行态（runEpoch=3）
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("stop_ev_1106");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "ev_seed"));
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng11-06-stop-evidence",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        String taskId = harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.mongoIntPkFields());
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));

            TaskThrottleRuntime runtime = reg1.openRuntime(new TaskRunKey("tenant-1", "migrate", taskId, 3L), null, true);

            // 缺停机证据时续跑授权必须返回 allowed=false + STOP_EVIDENCE_REQUIRED
            AgentThrottleResumeAuthorizeResponse rejected = client1.authorizeStartupResume(taskId, 3L, "lock-1");
            assertNotNull(rejected);
            assertFalse(rejected.isAllowed());
            assertNotNull(rejected.getReason());
            assertTrue(rejected.getReason().contains(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED),
                    "缺停机证据拒续跑必须携带 STOP_EVIDENCE_REQUIRED，实际=" + rejected.getReason());

            // 模拟旧 runEpoch 被围栏后写断点被拦截
            runtime.markFenced("TM advanced epoch to 4");
            assertFalse(runtime.beforeCheckpointPersist(), "旧 runEpoch 被围栏后 beforeCheckpointPersist 必须返回 false 拒绝写断点");

            // 2. 停机签发 Ed25519 停机证据，上报 TM 遭遇 500 故障 → 必须落盘 pending-stop-evidences.json
            harness.stopCleanly(taskId);
            TaskThrottleStopEvidenceDto evidence = reg1.closeRuntime(taskId, true, "Graceful stop for handoff");
            assertNotNull(evidence);
            assertNotNull(evidence.getAgentSignature());
            String pubKey = reg1.buildCapabilities().getPublicKey();
            assertTrue(AgentThrottleSignature.verify(pubKey, AgentThrottleSignature.stopEvidencePayload(evidence), evidence.getAgentSignature()),
                    "签发的停机证据必须能用当前 Agent 公钥通过 Ed25519 验签");

            harness.tm().injectHttpFault(AgentThrottleSyncClient.RESOURCE_STOP_EVIDENCE, 500, 1);
            assertFalse(client1.reportStopEvidence(evidence), "TM 500 时上报失败应返回 false 并保留在落盘队列");
            harness.tm().clearHttpFaults();

            Path pendingFile = workDir.resolve(".tapdata-throttle").resolve(agentId).resolve("pending-stop-evidences.json");
            assertTrue(Files.isRegularFile(pendingFile), "上报失败必须落盘 pending-stop-evidences.json");

            // 3. 模拟进程重启：新建 Registry 挂载同一 workDir，复用同一 Ed25519 密钥并自动回载 pending-stop-evidences.json 补报验签
            TaskThrottleRuntimeRegistry reg2 = new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
            reg2.configurePersistence(agentId, workDir);
            assertEquals(pubKey, reg2.buildCapabilities().getPublicKey(), "重启挂载同一 workDir 必须复用原 Ed25519 公钥");
            assertEquals(1, reg2.snapshotPendingStopEvidences().size(), "重启必须回载未确认的停机证据");

            AgentThrottleSyncClient client2 = new AgentThrottleSyncClient(op, reg2);
            client2.flushPendingStopEvidences();

            assertTrue(reg2.snapshotPendingStopEvidences().isEmpty(), "补报成功后内存待补报队列必须清空");
            assertFalse(Files.exists(pendingFile), "全部补报确认后 pending-stop-evidences.json 必须物理删除");
            assertEquals(1, throttleMock.stopEvidences().size(), "MockTM 应收到 1 条重启补报停机证据");

            TaskThrottleStopEvidenceDto received = JSON.readValue(
                    throttleMock.stopEvidences().get(0), TaskThrottleStopEvidenceDto.class);
            assertEquals(taskId, received.getTaskId());
            assertEquals(3L, received.getOldRunEpoch());
            assertTrue(AgentThrottleSignature.verify(pubKey, AgentThrottleSignature.stopEvidencePayload(received), received.getAgentSignature()),
                    "TM 侧用持久化公钥验签重启补报的停机证据必须通过");
        } finally {
            harness.stopIfRunning(taskId);
        }
    }

    @Test
    @DisplayName("ENG-15.4-03 pending-stop-evidences.json 代次去重、500 条上限淘汰与清空物理删档")
    void eng15_4_03_pendingStopEvidenceEpochDedupMax500EvictionAndDeleteFileWhenEmpty() throws Exception {
        Path workDir = tempWorkDir.resolve("eng15-4-03");
        TaskThrottleRuntimeRegistry reg = new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
        reg.configurePersistence("agent-154-03", workDir);
        Path pendingFile = workDir.resolve(".tapdata-throttle").resolve("agent-154-03").resolve("pending-stop-evidences.json");

        // 1. 同 taskId 新 oldRunEpoch 覆盖旧代次、较旧代次晚到被忽略、重复 evidenceRef 去重
        TaskThrottleStopEvidenceDto ep2 = buildEvidence("task-dup", 2L, "ref-ep2");
        TaskThrottleStopEvidenceDto ep5 = buildEvidence("task-dup", 5L, "ref-ep5");
        TaskThrottleStopEvidenceDto ep3Late = buildEvidence("task-dup", 3L, "ref-ep3-late");
        TaskThrottleStopEvidenceDto ep5SameRef = buildEvidence("task-dup", 5L, "ref-ep5");

        reg.requeueStopEvidence(ep2);
        reg.requeueStopEvidence(ep5);
        reg.requeueStopEvidence(ep3Late);
        reg.requeueStopEvidence(ep5SameRef);

        List<TaskThrottleStopEvidenceDto> afterDedup = reg.snapshotPendingStopEvidences();
        assertEquals(1, afterDedup.size(), "同 taskId 只应保留最高代次 1 条证据");
        assertEquals(5L, afterDedup.get(0).getOldRunEpoch());
        assertEquals("ref-ep5", afterDedup.get(0).getEvidenceRef());
        assertTrue(Files.isRegularFile(pendingFile));

        // 2. 填满至超过 MAX_PENDING_STOP_EVIDENCES=500，最旧项被淘汰且总数严格封顶 500
        reg.removeStopEvidence(ep5);
        for (int i = 1; i <= TaskThrottleRuntimeRegistry.MAX_PENDING_STOP_EVIDENCES + 5; i++) {
            reg.requeueStopEvidence(buildEvidence("task-cap-" + i, 1L, "ref-cap-" + i));
        }
        List<TaskThrottleStopEvidenceDto> capped = reg.snapshotPendingStopEvidences();
        assertEquals(TaskThrottleRuntimeRegistry.MAX_PENDING_STOP_EVIDENCES, capped.size(),
                "待补报队列必须严格受限于 MAX_PENDING_STOP_EVIDENCES=500");
        assertEquals("task-cap-6", capped.get(0).getTaskId(), "最旧的 5 条证据必须被 FIFO 淘汰");
        assertEquals("task-cap-505", capped.get(capped.size() - 1).getTaskId());

        // 3. 全部移除后磁盘文件必须物理删除
        for (TaskThrottleStopEvidenceDto ev : capped) {
            reg.removeStopEvidence(ev);
        }
        assertTrue(reg.snapshotPendingStopEvidences().isEmpty());
        assertFalse(Files.exists(pendingFile), "全部移除后 persistPendingStopEvidences() 必须物理删除磁盘文件");
    }

    @Test
    @DisplayName("ENG-15.4-04 AgentThrottleSyncClient#reportStopEvidence 可重试限频保留 vs 5 类永久拒绝立即丢弃")
    void eng15_4_04_reportStopEvidenceTransientRetryLimitVsPermanentRejectionDrop() throws Exception {
        ClientMongoOperator op = Stage6ALifecycleSupport.newFastFailHttpOperator(harness);
        Path workDir = tempWorkDir.resolve("eng15-4-04");
        TaskThrottleRuntimeRegistry reg = new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
        reg.configurePersistence("agent-154-04", workDir);
        Path pendingFile = workDir.resolve(".tapdata-throttle").resolve("agent-154-04").resolve("pending-stop-evidences.json");
        AgentThrottleSyncClient syncClient = new AgentThrottleSyncClient(op, reg);

        // 1. 临时网络/500 故障：保留在队列和磁盘，连续 7 次失败按 MAX_STOP_EVIDENCE_RETRIES=5 限频告警并持续计数
        TaskThrottleStopEvidenceDto transientEv = reg.signStopEvidence(buildEvidence("task-transient", 1L, "ref-transient"));
        harness.tm().injectHttpFault(AgentThrottleSyncClient.RESOURCE_STOP_EVIDENCE, 500, 100);
        try {
            for (int i = 0; i < 7; i++) {
                assertFalse(syncClient.reportStopEvidence(transientEv));
            }
            @SuppressWarnings("unchecked")
            Map<String, java.util.concurrent.atomic.AtomicInteger> failureCounters =
                    (Map<String, java.util.concurrent.atomic.AtomicInteger>) org.springframework.test.util.ReflectionTestUtils
                            .getField(syncClient, "stopEvidenceFailures");
            assertNotNull(failureCounters);
            assertEquals(7, failureCounters.get("ref-transient").get(),
                    "临时故障 7 次上报失败应精确累计失败计数 7 并保留队列（第 6 次起按 MAX_STOP_EVIDENCE_RETRIES=5 限频）");
            assertEquals(1, reg.snapshotPendingStopEvidences().size(), "临时故障证据必须留在待补报队列");
            assertTrue(Files.isRegularFile(pendingFile), "临时故障证据必须保留在磁盘文件");
        } finally {
            harness.tm().clearHttpFaults();
            reg.removeStopEvidence(transientEv);
        }

        // 2. 5 类不可重试永久拒绝错误：全部立即移除队列与磁盘记录
        List<String> permanentErrors = List.of(
                ThrottleConstants.ERR_STALE_RUN_EPOCH,
                ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED,
                ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED,
                "NotAuthorized: signature mismatch",
                "No protected throttle run for task"
        );
        for (int i = 0; i < permanentErrors.size(); i++) {
            String errCode = permanentErrors.get(i);
            TaskThrottleStopEvidenceDto permEv = reg.signStopEvidence(buildEvidence("task-perm-" + i, 2L, "ref-perm-" + i));
            reg.requeueStopEvidence(permEv);
            assertTrue(Files.isRegularFile(pendingFile));

            harness.tm().registerCustomEndpoint("POST", AgentThrottleSyncClient.RESOURCE_STOP_EVIDENCE, (m, r, q, body) -> {
                throw new RuntimeException(errCode);
            });
            try {
                // 使用带精确异常消息的 ClientMongoOperator 验证非可重试识别与移除
                ClientMongoOperator failingOp = org.mockito.Mockito.mock(ClientMongoOperator.class);
                org.mockito.Mockito.doThrow(new RuntimeException("TM rejected: " + errCode))
                        .when(failingOp)
                        .postOne(org.mockito.ArgumentMatchers.any(),
                                org.mockito.ArgumentMatchers.eq(AgentThrottleSyncClient.RESOURCE_STOP_EVIDENCE),
                                org.mockito.ArgumentMatchers.eq(Object.class));
                AgentThrottleSyncClient permClient = new AgentThrottleSyncClient(failingOp, reg);

                assertFalse(permClient.reportStopEvidence(permEv));
                assertTrue(reg.snapshotPendingStopEvidences().isEmpty(),
                        "永久拒绝错误 [" + errCode + "] 必须立即移除队列记录");
                assertFalse(Files.exists(pendingFile),
                        "永久拒绝错误 [" + errCode + "] 移除后必须删除空 pending-stop-evidences.json");
            } finally {
                harness.tm().clearCustomEndpoints();
            }
        }
    }

    @Test
    @DisplayName("ENG-15.4-05 agent-identity.properties 损坏时重启自愈再生有效密钥且保留待补报证据")
    void eng15_4_05_corruptedIdentitySelfHealsRegeneratesKeysAndPreservesPendingEvidences() throws Exception {
        Path workDir = tempWorkDir.resolve("eng15-4-05");
        String agentId = "agent-corrupt-05";
        Path stateDir = workDir.resolve(".tapdata-throttle").resolve(agentId);
        Files.createDirectories(stateDir);

        // 预置损坏的 agent-identity.properties 与合法的 pending-stop-evidences.json
        Path idFile = stateDir.resolve("agent-identity.properties");
        Files.writeString(idFile, "publicKey=NOT_VALID_BASE64!!!\nprivateKey=CORRUPTED_GARBAGE\n", StandardCharsets.UTF_8);

        TaskThrottleStopEvidenceDto savedEv = buildEvidence("task-keep-05", 9L, "ref-keep-05");
        Path pendingFile = stateDir.resolve("pending-stop-evidences.json");
        Files.write(pendingFile, JSON.writeValueAsBytes(List.of(savedEv)));

        TaskThrottleRuntimeRegistry reg = new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
        reg.configurePersistence(agentId, workDir);

        AgentThrottleCapabilities caps = reg.buildCapabilities();
        assertTrue(AgentThrottleSignature.isValidPublicKey(caps.getPublicKey()),
                "损坏身份文件自愈后必须重新生成合法 Ed25519 密钥对");
        assertTrue(AgentThrottleSignature.verify(
                caps.getPublicKey(),
                AgentThrottleSignature.capabilityPayload(agentId, caps.getReportedAt(), caps.getPublicKey(), caps.getProcessSessionId()),
                caps.getRegistrationSignature()), "新生成密钥对必须可正常签名并验签");

        // 确认磁盘文件已被新密钥覆写恢复，且未确认的待补报证据完整加载
        String healedText = Files.readString(idFile, StandardCharsets.UTF_8);
        assertFalse(healedText.contains("CORRUPTED_GARBAGE"));
        assertTrue(healedText.contains("publicKey="), "自愈后磁盘文件必须已覆写持久化新公钥");
        List<TaskThrottleStopEvidenceDto> loaded = reg.snapshotPendingStopEvidences();
        assertEquals(1, loaded.size(), "身份文件损坏自愈时必须完整保留未确认的待补报证据");
        assertEquals("task-keep-05", loaded.get(0).getTaskId());
        assertEquals(9L, loaded.get(0).getOldRunEpoch());
    }

    @Test
    @DisplayName("ENG-15.4-06 applyDelta fullSync=true 围栏多跳迁移孤儿运行态且豁免同窗新建任务")
    void eng15_4_06_applyDeltaFullSyncFencesOrphanMultiHopRuntimeAndExemptsConcurrentNewTask() {
        AtomicLong monoNanos = new AtomicLong(1_000_000L);
        MonotonicClock fakeClock = new MonotonicClock() {
            @Override
            public long nanoTime() {
                return monoNanos.get();
            }

            @Override
            public long currentTimeMillis() {
                return 1_700_000_000_000L + (monoNanos.get() / 1_000_000L);
            }
        };
        TaskThrottleRuntimeRegistry reg = new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), fakeClock);
        reg.setAgentId("agent-A");

        // T=1ms：创建受保护孤儿任务（模拟 A->B->C 多跳迁移后已不在 TM 发给 A 的活跃列表）与仍在活跃列表中的任务
        TaskThrottleRuntime orphanRuntime = reg.openRuntime(new TaskRunKey("t1", "sync", "task-orphan", 4L), null, true);
        TaskThrottleRuntime activeRuntime = reg.openRuntime(new TaskRunKey("t1", "sync", "task-active", 2L), null, true);
        TaskThrottleRuntime unprotectedRuntime = reg.openRuntime(new TaskRunKey("t1", "sync", "task-unprot", 0L), null, false);

        // T=5ms：记录 pullStartedMonoNanos，随后在 T=6ms（>= pullStartedMonoNanos）同窗新建受保护任务
        long pullStartedMonoNanos = 5_000_000L;
        monoNanos.set(6_000_000L);
        TaskThrottleRuntime sameWindowNewRuntime = reg.openRuntime(new TaskRunKey("t1", "sync", "task-same-win", 1L), null, true);

        AgentThrottleDeltaResponse fullSyncDelta = AgentThrottleDeltaResponse.builder()
                .cursor(100L)
                .fullSync(true)
                .directives(List.of(
                        AgentThrottleDeltaResponse.TaskDirective.builder()
                                .taskId("task-active")
                                .authorizedRunEpoch(2L)
                                .protectedRun(true)
                                .fenced(false)
                                .build()))
                .build();

        reg.applyDelta(fullSyncDelta, pullStartedMonoNanos);

        assertTrue(orphanRuntime.isFenced(),
                "fullSync=true 中缺席且 createdMonoNanos < pullStartedMonoNanos 的受保护孤儿运行态必须被自动围栏");
        assertTrue(orphanRuntime.getFenceReason().contains("Full-sync reconciliation fenced orphaned local runEpoch 4"));
        assertFalse(activeRuntime.isFenced(), "出现在 fullSync 活跃列表的受保护任务不得被围栏");
        assertFalse(sameWindowNewRuntime.isFenced(),
                "createdMonoNanos >= pullStartedMonoNanos 的同窗新建受保护任务必须豁免围栏");
        assertFalse(unprotectedRuntime.isFenced(), "非受保护（runEpoch=0）任务不走孤儿围栏");
    }

    @Test
    @DisplayName("ENG-15.4-07 closeRuntime 在途写未排空标记 writeSettled=false 与非受保护任务静默退出")
    void eng15_4_07_closeRuntimeMarksWriteSettledFalseOnUnsettledWriterAndSkipsEvidenceForUnprotected() throws Exception {
        Path workDir = tempWorkDir.resolve("eng15-4-07");
        TaskThrottleRuntimeRegistry reg = new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
        reg.configurePersistence("agent-154-07", workDir);
        Path pendingFile = workDir.resolve(".tapdata-throttle").resolve("agent-154-07").resolve("pending-stop-evidences.json");

        // 1. 受保护任务存在未释放 ActiveWriterHandle 且超 settleTimeoutMillis=80ms → writeSettled=false + note 追加提示
        TaskThrottleRuntime protectedRt = reg.openRuntime(new TaskRunKey("t1", "migrate", "task-unsettled", 5L), null, true);
        TaskThrottleRuntime.ActiveWriterHandle stuckWriter = protectedRt.trackActiveTargetWriter("tgt-node-1");
        try {
            assertTrue(protectedRt.hasActiveTargetWriters());
            TaskThrottleStopEvidenceDto ev = reg.closeRuntime("task-unsettled", true, 80L, "Graceful stop");
            assertNotNull(ev);
            assertFalse(ev.isWriteSettled(), "在途目标写未排空超时时 writeSettled 必须降级为 false");
            assertNotNull(ev.getNote());
            assertTrue(ev.getNote().contains("active target writes did not settle within 80ms"),
                    "note 必须追加未排空超时提示，实际=" + ev.getNote());
            assertNotNull(ev.getAgentSignature(), "受保护任务仍应签发带 Ed25519 签名的证据");
            assertEquals(1, reg.snapshotPendingStopEvidences().size());
        } finally {
            stuckWriter.close();
            reg.drainPendingStopEvidences();
            reg.persistPendingStopEvidences();
        }
        assertFalse(Files.exists(pendingFile));

        // 2. 非受保护任务（protectedRun=false）停机 → 返回 null、不签发、不入队、不落盘
        reg.openRuntime(new TaskRunKey("t1", "migrate", "task-unprotected", 0L), null, false);
        TaskThrottleStopEvidenceDto none = reg.closeRuntime("task-unprotected", true, 50L, "Normal stop");
        assertNull(none, "protectedRun=false 任务 closeRuntime 必须返回 null");
        assertTrue(reg.snapshotPendingStopEvidences().isEmpty(), "非受保护任务停机绝不入待补报队列");
        assertFalse(Files.exists(pendingFile), "非受保护任务停机绝不落盘 pending-stop-evidences.json");
    }

    private static TaskThrottleStopEvidenceDto buildEvidence(String taskId, long runEpoch, String ref) {
        return TaskThrottleStopEvidenceDto.builder()
                .tenantId("tenant-1")
                .taskKind("migrate")
                .taskId(taskId)
                .oldAgentId("agent-it")
                .oldRunEpoch(runEpoch)
                .source(TaskThrottleStopEvidenceDto.SOURCE_AGENT_GRACEFUL_STOP)
                .evidenceRef(ref)
                .observedAt(System.currentTimeMillis())
                .submittedBy("agent:agent-it")
                .writeSettled(true)
                .processExited(false)
                .note("test evidence")
                .build();
    }
}
