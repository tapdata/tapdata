package io.tapdata.engine.it;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.AgentThrottleDeltaResponse;
import com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeResponse;
import com.tapdata.tm.commons.throttle.AgentThrottleSignature;
import com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import io.tapdata.engine.it.mock.MockTM;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.flow.engine.V2.throttle.AgentMemoryBudgetPool;
import io.tapdata.flow.engine.V2.throttle.AgentThrottleSyncClient;
import io.tapdata.flow.engine.V2.throttle.TaskRunKey;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntime;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry;
import io.tapdata.observable.metric.throttle.MonotonicClock;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-15.4 防双写 Ed25519 停机证据签名（正常停机 + 启动失败双路径）、缺证据拒续跑（{@code STOP_EVIDENCE_REQUIRED}）、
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
    @DisplayName("ENG-11-06 Ed25519 停机证据签发（正常停机与启动失败双路径）、缺证据拒续跑、落盘补报验签与旧 runEpoch 断点拦截")
    void eng11_06_stopEvidenceSignRejectResumePersistReplayVerifyAndStaleEpochCheckpointFence() throws Exception {
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
        TaskThrottleRuntimeRegistry originalGlobalRegistry = TaskThrottleRuntimeRegistry.getInstance();
        Object originalSyncClient = ReflectionTestUtils.getField(scheduler, "agentThrottleSyncClient");

        ClientMongoOperator op = Stage6ALifecycleSupport.newFastFailHttpOperator(harness);
        Path workDir = tempWorkDir.resolve("eng11-06");
        String agentId = harness.runtime().getInstanceNo();

        // 安装全局受控 TaskThrottleRuntimeRegistry 与 scheduler.agentThrottleSyncClient，
        // 使真实 MongoDB 任务生命周期与停机证据/围栏完全受同一全局 registry 控制（B09）
        TaskThrottleRuntimeRegistry reg1 = new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
        reg1.configurePersistence(agentId, workDir);
        AgentThrottleSyncClient client1 = new AgentThrottleSyncClient(op, reg1);

        String taskId = harness.newObjectIdHex();
        String startFailTaskId = harness.newObjectIdHex();
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        cleanup.register(() -> {
            TaskThrottleRuntimeRegistry.setInstanceForTest(originalGlobalRegistry);
            ReflectionTestUtils.setField(scheduler, "agentThrottleSyncClient", originalSyncClient);
        });
        cleanup.register(() -> harness.tm().clearHttpFaults());
        cleanup.register(() -> harness.tm().clearCustomEndpoints());
        cleanup.register(() -> harness.stopIfRunning(taskId));
        cleanup.register(() -> harness.stopIfRunning(startFailTaskId));
        cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, startFailTaskId));

        try {
            TaskThrottleRuntimeRegistry.setInstanceForTest(reg1);
            ReflectionTestUtils.setField(scheduler, "agentThrottleSyncClient", client1);

            MockTM.ThrottleMock throttleMock = harness.tm().enableThrottleMock();
            throttleMock.setResumeAuthorizeResponseJson(
                    "{\"code\":\"ok\",\"data\":{\"allowed\":false,\"retryable\":false,\"reason\":\""
                            + ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED
                            + ": Stop evidence required before resume\"}}");

            // 1. 启动真实受保护 MongoDB 同步任务（attrs 携带 throttleProtected=true, throttleRunEpoch=3L）
            EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("stop_ev_1106");
            String coll = pair.table();
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "ev_seed"));

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    taskId, "it-eng11-06-stop-evidence",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
            Map<String, Object> taskAttrs = new LinkedHashMap<>();
            taskAttrs.put("throttleProtected", true);
            taskAttrs.put("throttleRunEpoch", 3L);
            task.setAttrs(taskAttrs);

            harness.trackTask(taskId);
            harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.mongoIntPkFields());
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));

            // 校验真实任务已自动在全局 reg1 安装受保护运行态（runEpoch=3L）
            TaskThrottleRuntime activeRuntime = reg1.getActive(taskId);
            assertNotNull(activeRuntime, "真实受保护任务启动后必须在全局 TaskThrottleRuntimeRegistry 安装 activeRuntime");
            assertEquals(3L, activeRuntime.getRunKey().getRunEpoch(), "真实任务安装运行态 runEpoch 必须为 3");
            assertTrue(activeRuntime.isProtectedRun(), "真实任务运行态必须为 protectedRun=true");

            // 2. 验证缺停机证据续跑授权被 TM 拒绝（STOP_EVIDENCE_REQUIRED）
            AgentThrottleResumeAuthorizeResponse rejected = client1.authorizeStartupResume(taskId, 3L, "lock-1");
            assertNotNull(rejected);
            assertFalse(rejected.isAllowed());
            assertNotNull(rejected.getReason());
            assertTrue(rejected.getReason().contains(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED),
                    "缺停机证据拒续跑必须携带 STOP_EVIDENCE_REQUIRED，实际=" + rejected.getReason());

            // 3. 对真实任务全局 activeRuntime 施加围栏，同时先注入 RESOURCE_STOP_EVIDENCE HTTP 500 故障：
            //    写入增量后验证：
            //      (a) 围栏生效后真实任务绝不再向 MockTM 上报任何 POST Task/syncProgress/{taskId}；
            //      (b) 真实任务命中围栏异常后，TapdataTaskScheduler#errorOrStopTask 自动跳过本地重试、本地自停并调用
            //          closeThrottleRuntimeOnStop 签发 Ed25519 停机证据；因 TM 返回 500 自动落盘 pending-stop-evidences.json！
            AtomicBoolean countSyncProgressAfterFence = new AtomicBoolean(false);
            AtomicInteger syncProgressHitsAfterFence = new AtomicInteger(0);
            harness.tm().registerCustomEndpoint("POST", ConnectorConstant.TASK_COLLECTION + "/syncProgress/" + taskId, (m, r, q, body) -> {
                if (countSyncProgressAfterFence.get()) {
                    syncProgressHitsAfterFence.incrementAndGet();
                }
                return null;
            });

            String pubKey = reg1.buildCapabilities().getPublicKey();
            int stopEvidencesBeforeStop = throttleMock.stopEvidences().size();
            harness.tm().injectHttpFault(AgentThrottleSyncClient.RESOURCE_STOP_EVIDENCE, 500, 10);

            activeRuntime.markFenced("TM advanced epoch to 4");
            assertFalse(activeRuntime.beforeCheckpointPersist(), "真实任务运行态围栏后 beforeCheckpointPersist 必须返回 false");
            countSyncProgressAfterFence.set(true);

            // 写入源变更触发目标/源节点命中真实围栏并由调度器自动自停落盘停机证据
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", 2).append("name", "after_fence"));
            Path pendingFile = workDir.resolve(".tapdata-throttle").resolve(agentId).resolve("pending-stop-evidences.json");
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(150),
                    () -> !scheduler.getTaskClientMap().containsKey(taskId)
                            && Files.isRegularFile(pendingFile)
                            && !reg1.snapshotPendingStopEvidences().isEmpty(),
                    "真实任务命中围栏后调度器必须自动自停释放 TaskClient，并因 TM 500 将 Ed25519 停机证据落盘至 pending-stop-evidences.json");
            ItAssertions.assertRemainsTrue(Duration.ofSeconds(1), Duration.ofMillis(200),
                    () -> syncProgressHitsAfterFence.get() == 0,
                    "真实任务运行态被围栏后绝不得再向 TM 上报 syncProgress，实际命中=" + syncProgressHitsAfterFence.get());
            harness.tm().clearHttpFaults();

            // 4. 模拟进程重启：新建 reg2 挂载同一 workDir，复用同一 Ed25519 公钥并补报验签并物理删档
            TaskThrottleRuntimeRegistry reg2 = new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
            reg2.configurePersistence(agentId, workDir);
            assertEquals(pubKey, reg2.buildCapabilities().getPublicKey(), "重启挂载同一 workDir 必须复用原 Ed25519 公钥");
            assertEquals(1, reg2.snapshotPendingStopEvidences().size(), "重启必须回载未确认的停机证据");

            AgentThrottleSyncClient client2 = new AgentThrottleSyncClient(op, reg2);
            client2.flushPendingStopEvidences();

            assertTrue(reg2.snapshotPendingStopEvidences().isEmpty(), "补报成功后内存待补报队列必须清空");
            assertFalse(Files.exists(pendingFile), "全部补报确认后 pending-stop-evidences.json 必须物理删除");
            assertEquals(stopEvidencesBeforeStop + 1, throttleMock.stopEvidences().size(),
                    "MockTM 应收到 1 条重启补报停机证据");

            TaskThrottleStopEvidenceDto received = JSON.readValue(
                    throttleMock.stopEvidences().get(throttleMock.stopEvidences().size() - 1),
                    TaskThrottleStopEvidenceDto.class);
            assertEquals(taskId, received.getTaskId());
            assertEquals(3L, received.getOldRunEpoch());
            assertTrue(AgentThrottleSignature.verify(pubKey, AgentThrottleSignature.stopEvidencePayload(received), received.getAgentSignature()),
                    "TM 侧用持久化公钥验签重启补报的停机证据必须通过");

            // 4b. 签发路径 A2（正常停机 STOP_GRACEFUL 经 closeThrottleRuntimeOnStop 自动签发并直接上报验签）
            TaskThrottleRuntimeRegistry.setInstanceForTest(reg2);
            ReflectionTestUtils.setField(scheduler, "agentThrottleSyncClient", client2);
            String gracefulTaskId = harness.newObjectIdHex();
            cleanup.register(() -> harness.stopIfRunning(gracefulTaskId));
            EngineFeatureHarness.DbPair gracefulPair = harness.mongoToMongoWithGate("stop_ev_graceful");
            String gracefulColl = gracefulPair.table();
            gracefulPair.sourceMongo().collection(gracefulColl).insertOne(new Document("_id", 1).append("name", "graceful_seed"));
            TaskDto gracefulTask = TaskDtoBuilder.buildMigrateTask(
                    gracefulTaskId, "it-eng11-06-graceful-stop-evidence",
                    gracefulPair.sourceSpec().id, gracefulPair.targetSpec().id, List.of(gracefulColl));
            gracefulTask.setAttrs(new LinkedHashMap<>(Map.of("throttleProtected", true, "throttleRunEpoch", 4L)));
            harness.trackTask(gracefulTaskId);
            harness.prepareAndStartCdc(gracefulPair, gracefulTask, Stage6ALifecycleSupport.mongoIntPkFields());
            EngineFeatureHarness.awaitMongoCount(gracefulPair.targetMongo(), gracefulColl, 1L, Duration.ofSeconds(45));
            int beforeGracefulCount = throttleMock.stopEvidences().size();
            harness.stopCleanly(gracefulTaskId);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                    () -> throttleMock.stopEvidences().size() > beforeGracefulCount,
                    "正常停机 STOP_GRACEFUL 必须由 closeThrottleRuntimeOnStop 自动签发并上报停机证据");
            TaskThrottleStopEvidenceDto gracefulEv = JSON.readValue(
                    throttleMock.stopEvidences().get(throttleMock.stopEvidences().size() - 1),
                    TaskThrottleStopEvidenceDto.class);
            assertEquals(gracefulTaskId, gracefulEv.getTaskId());
            assertEquals(4L, gracefulEv.getOldRunEpoch());
            assertTrue(gracefulEv.isWriteSettled(), "正常停机停机证据 writeSettled 必须为 true");
            assertTrue(AgentThrottleSignature.verify(pubKey, AgentThrottleSignature.stopEvidencePayload(gracefulEv), gracefulEv.getAgentSignature()),
                    "正常停机路径签发的停机证据必须通过 Ed25519 验签");

            // 5. 签发路径 B（真实启动前失败自动经 reportStartFailureThrottleStopEvidence 签发并上报停机证据）

            TaskDto failStartTask = TaskDtoBuilder.buildMigrateTask(
                    startFailTaskId, "it-eng11-06-start-fail-evidence",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
            Map<String, Object> failAttrs = new LinkedHashMap<>();
            failAttrs.put("throttleProtected", true);
            failAttrs.put("throttleRunEpoch", 5L);
            failStartTask.setAttrs(failAttrs);
            TaskFixture.prepareCustom(harness.runtime(), failStartTask,
                    List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                            TaskFixture.TableModelSpec.table(coll, Stage6ALifecycleSupport.mongoIntPkFields()))));
            // 注入启动提交前失败（模拟 TM 拒绝 Task/running 状态认领返回空 successIds，使 startSubmitted==false），
            // 精准触发 TapdataTaskScheduler#startTask L886-887 reportStartFailureThrottleStopEvidence
            harness.tm().registerCustomEndpoint("POST", ConnectorConstant.TASK_COLLECTION + "/running/" + startFailTaskId,
                    (m, r, q, body) -> "{\"code\":\"ok\",\"data\":{\"successIds\":[]}}".getBytes(StandardCharsets.UTF_8));
            int beforeFailEvidenceCount = throttleMock.stopEvidences().size();

            harness.trackTask(startFailTaskId);
            harness.runtime().submitTask(failStartTask);
            harness.runtime().awaitTaskStatus(startFailTaskId, 60, TaskDto.STATUS_ERROR);

            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                    () -> throttleMock.stopEvidences().size() > beforeFailEvidenceCount,
                    "受保护任务启动失败前必须经 reportStartFailureThrottleStopEvidence 自动签发并上报停机证据");

            TaskThrottleStopEvidenceDto failEv = JSON.readValue(
                    throttleMock.stopEvidences().get(throttleMock.stopEvidences().size() - 1),
                    TaskThrottleStopEvidenceDto.class);
            assertEquals(startFailTaskId, failEv.getTaskId());
            assertEquals(5L, failEv.getOldRunEpoch());
            assertTrue(failEv.isWriteSettled(), "启动提交前失败未执行过写入，writeSettled 必须为 true");
            assertNotNull(failEv.getNote());
            assertTrue(failEv.getNote().contains("Start task failed"), "启动失败证据 note 必须标明启动失败原因，实际=" + failEv.getNote());
            assertTrue(AgentThrottleSignature.verify(pubKey, AgentThrottleSignature.stopEvidencePayload(failEv), failEv.getAgentSignature()),
                    "启动失败路径签发的停机证据必须通过 Ed25519 验签");
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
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
            Map<String, AtomicInteger> failureCounters =
                    (Map<String, AtomicInteger>) ReflectionTestUtils.getField(syncClient, "stopEvidenceFailures");
            assertNotNull(failureCounters);
            assertEquals(7, failureCounters.get("ref-transient").get(),
                    "临时故障 7 次上报失败应精确累计失败计数 7 并保留队列（第 6 次起按 MAX_STOP_EVIDENCE_RETRIES=5 限频）");
            assertEquals(1, reg.snapshotPendingStopEvidences().size(), "临时故障证据必须留在待补报队列");
            assertTrue(Files.isRegularFile(pendingFile), "临时故障证据必须保留在磁盘文件");
        } finally {
            harness.tm().clearHttpFaults();
            reg.removeStopEvidence(transientEv);
        }

        // 2. 5 类不可重试永久拒绝错误：全部通过真实 HTTP Client 消费 MockTM 返回错误响应（删除未使用假路由，MINOR 6），
        //    立即移除队列、清除失败计数器并物理删除空 pending-stop-evidences.json
        List<String> permanentErrors = List.of(
                ThrottleConstants.ERR_STALE_RUN_EPOCH,
                ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED,
                ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED,
                "NotAuthorized: signature mismatch",
                "No protected throttle run for task"
        );
        for (int i = 0; i < permanentErrors.size(); i++) {
            String errCode = permanentErrors.get(i);
            String ref = "ref-perm-" + i;
            TaskThrottleStopEvidenceDto permEv = reg.signStopEvidence(buildEvidence("task-perm-" + i, 2L, ref));
            reg.requeueStopEvidence(permEv);
            assertTrue(Files.isRegularFile(pendingFile));

            AtomicInteger httpHits = new AtomicInteger(0);
            harness.tm().registerCustomEndpoint("POST", AgentThrottleSyncClient.RESOURCE_STOP_EVIDENCE, (m, r, q, body) -> {
                httpHits.incrementAndGet();
                String errJson = "{\"code\":\"" + errCode + "\",\"message\":\"TM rejected: " + errCode + "\"}";
                return errJson.getBytes(StandardCharsets.UTF_8);
            });
            try {
                assertFalse(syncClient.reportStopEvidence(permEv));
                assertEquals(1, httpHits.get(), "永久拒绝错误 [" + errCode + "] 必须经真实 HTTP 路由消费");
                assertTrue(reg.snapshotPendingStopEvidences().isEmpty(),
                        "永久拒绝错误 [" + errCode + "] 必须立即移除队列记录");
                assertFalse(Files.exists(pendingFile),
                        "永久拒绝错误 [" + errCode + "] 移除后必须删除空 pending-stop-evidences.json");
                @SuppressWarnings("unchecked")
                Map<String, AtomicInteger> counters =
                        (Map<String, AtomicInteger>) ReflectionTestUtils.getField(syncClient, "stopEvidenceFailures");
                assertNull(counters.get(ref), "永久拒绝丢弃后必须同步清除 stopEvidenceFailures 计数器");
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

        String healedText = Files.readString(idFile, StandardCharsets.UTF_8);
        assertFalse(healedText.contains("CORRUPTED_GARBAGE"));
        assertTrue(healedText.contains("publicKey="), "自愈后磁盘文件必须已覆写持久化新公钥");
        assertTrue(healedText.contains("privateKey="), "自愈后磁盘文件必须已覆写持久化新私钥");
        List<TaskThrottleStopEvidenceDto> loaded = reg.snapshotPendingStopEvidences();
        assertEquals(1, loaded.size(), "身份文件损坏自愈时必须完整保留未确认的待补报证据");
        assertEquals("task-keep-05", loaded.get(0).getTaskId());
        assertEquals(9L, loaded.get(0).getOldRunEpoch());

        // 二次挂载同一目录验证已自愈落盘的新密钥稳定复用，不会再次再生
        TaskThrottleRuntimeRegistry regAfterHeal = new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
        regAfterHeal.configurePersistence(agentId, workDir);
        assertEquals(caps.getPublicKey(), regAfterHeal.buildCapabilities().getPublicKey(),
                "自愈覆写后的身份文件必须可被后续重启稳定加载复用");
    }

    @Test
    @DisplayName("ENG-15.4-06 applyDelta fullSync=true 围栏多跳迁移孤儿运行态且豁免同窗新建任务（含精确等于边界）")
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

        // T=1ms：创建受保护孤儿任务、仍在活跃列表中的任务及非受保护任务
        TaskThrottleRuntime orphanRuntime = reg.openRuntime(new TaskRunKey("t1", "sync", "task-orphan", 4L), null, true);
        TaskThrottleRuntime activeRuntime = reg.openRuntime(new TaskRunKey("t1", "sync", "task-active", 2L), null, true);
        TaskThrottleRuntime unprotectedRuntime = reg.openRuntime(new TaskRunKey("t1", "sync", "task-unprot", 0L), null, false);

        // T=5ms（精确等于 pullStartedMonoNanos 边界）：新建受保护任务，验证 >= 豁免边界
        long pullStartedMonoNanos = 5_000_000L;
        monoNanos.set(pullStartedMonoNanos);
        TaskThrottleRuntime exactBoundaryRuntime = reg.openRuntime(new TaskRunKey("t1", "sync", "task-exact-eq", 1L), null, true);

        // T=6ms（大于 pullStartedMonoNanos）：同窗新建受保护任务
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
        assertFalse(exactBoundaryRuntime.isFenced(),
                "createdMonoNanos == pullStartedMonoNanos 精确等于边界的受保护任务必须豁免围栏");
        assertFalse(sameWindowNewRuntime.isFenced(),
                "createdMonoNanos > pullStartedMonoNanos 的同窗新建受保护任务必须豁免围栏");
        assertFalse(unprotectedRuntime.isFenced(), "非受保护（runEpoch=0）任务不走孤儿围栏");
    }

    @Test
    @DisplayName("ENG-15.4-07 closeRuntime 在途写未排空标记 writeSettled=false 与非受保护任务静默退出")
    void eng15_4_07_closeRuntimeMarksWriteSettledFalseOnUnsettledWriterAndSkipsEvidenceForUnprotected() throws Exception {
        Path workDir = tempWorkDir.resolve("eng15-4-07");
        TaskThrottleRuntimeRegistry reg = new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
        reg.configurePersistence("agent-154-07", workDir);
        Path pendingFile = workDir.resolve(".tapdata-throttle").resolve("agent-154-07").resolve("pending-stop-evidences.json");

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
