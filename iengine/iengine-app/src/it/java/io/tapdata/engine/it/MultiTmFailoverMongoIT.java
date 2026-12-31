package io.tapdata.engine.it;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.Updates;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.constant.ConfigurationCenter;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.mongo.HttpClientMongoOperator;
import com.tapdata.mongo.RestTemplateOperator;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeResponse;
import com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto;
import com.tapdata.tm.sdk.available.TmAvailableRestTemplate;
import com.tapdata.tm.sdk.available.TmStatusService;
import io.tapdata.dbforge.sdk.model.DbType;
import io.tapdata.engine.it.mock.MockTM;
import io.tapdata.flow.engine.V2.throttle.AgentThrottleSyncClient;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry;
import io.tapdata.testsupport.DbForgeLeasePool;
import io.tapdata.testsupport.DbForgeTestGate;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RealConnectorGate;
import io.tapdata.testsupport.util.ItAssertions;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.core5.util.TimeValue;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.client.ClientHttpRequestFactory;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.web.client.RestTemplate;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-20.4 MongoDB 载体多 TM 高可用切主集成测试套件（覆盖 ENG-20.4-001 及 ENG-20.4-006 ~ ENG-20.4-011）：
 * <ol>
 *   <li>{@code ENG-20.4-001}：主 TM-A 强停期间 MongoDB 全量+增量不断流且 {@code streamOffset} 前移；</li>
 *   <li>{@code ENG-20.4-006}：TM-A 连续返回 HTTP 502 时自动切主 TM-B，MongoDB CDC 零丢数；</li>
 *   <li>{@code ENG-20.4-007}：TM-A 注入 Read timed out 超时挂起时切主 TM-B，MongoDB CDC 不断流；</li>
 *   <li>{@code ENG-20.4-008}：WS 切主 TM-B（强断言 {@code wsChannels} 与 {@code reconcileAssignedTasksAsync}），
 *       对账消费 {@code stopping} 与 {@code wait_run}；</li>
 *   <li>{@code ENG-20.4-009}：TM-A 推进 {@code currentRunEpoch} 后丢响应、切 TM-B 原样重放旧 epoch 幂等恢复
 *       （以 Strict XFAIL 锁定生产缺陷 {@code tapdata/tapdata-baseit#234/ENG-20.4-DEF-01}）；</li>
 *   <li>{@code ENG-20.4-010}：过期 {@code processSessionId} 携旧 epoch 重放被非重试拒绝且不围栏活体 writer；</li>
 *   <li>{@code ENG-20.4-011}：云模式 {@code TmAvailableRestTemplate} 遇 {@code IOException} 切主时校验连接池驱逐与
 *       {@code TmStatusService} 恢复回调补报（以 Strict XFAIL 锁定生产缺陷 {@code tapdata/tapdata-baseit#234/ENG-20.4-DEF-02}）。</li>
 * </ol>
 */
class MultiTmFailoverMongoIT {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Test
    @DisplayName("ENG-20.4-001: 主 TM-A 强停期间真实 MongoDB 全量+增量自动切主 TM-B，不断流且 streamOffset 前移")
    void shouldKeepMongoCdcContinuousWhenPrimaryTmStops() throws Exception {
        requireMongoDbForge();
        MongoEnv env = provisionMongoEnv("eng204_001");
        String instanceNo = "engine-it-mongo-stop";
        try (MultiEngineClusterHarness cluster = MultiEngineClusterHarness.startWithDualMockTm(instanceNo, env.extMongoUri)) {
            env.src.insertDoc(env.collection, new Document("_id", 1).append("name", "init-1"));
            env.src.insertDoc(env.collection, new Document("_id", 2).append("name", "init-2"));

            String taskId = submitMongoMigrateTask(cluster, instanceNo, env, "eng204-001");
            cluster.awaitTaskStatus(taskId, Duration.ofSeconds(90), TaskDto.STATUS_RUNNING);
            cluster.awaitSyncStage(taskId, "CDC", Duration.ofSeconds(90));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300),
                    () -> env.tgt.count(env.collection) == 2,
                    "初始全量 2 条文档应到达目标 MongoDB 集合");

            long hbBeforeStop = cluster.latestHeartbeatMillis(instanceNo);
            int progressCountBefore = cluster.secondaryTm().getSyncProgressHistory(taskId).size();

            // 强停主 TM-A
            cluster.primaryTm().stop();

            // 切主期间持续写入与更新源库文档
            env.src.insertDoc(env.collection, new Document("_id", 3).append("name", "cdc-during-failover"));
            env.src.updateDoc(env.collection, new Document("_id", 1), new Document("$set", new Document("name", "init-1-updated")));
            env.src.insertDoc(env.collection, new Document("_id", 4).append("name", "cdc-after-failover"));

            // 断言心跳切至 TM-B、目标集合数据零丢失零重复、任务维持 running 且 streamOffset 前移
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(300),
                    () -> cluster.latestHeartbeatMillis(instanceNo) > hbBeforeStop,
                    "主 TM-A 强停后引擎心跳应切至备 TM-B 并持续前移");
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300),
                    () -> env.tgt.count(env.collection) == 4
                            && "init-1-updated".equals(docField(env.tgt.findById(env.collection, 1), "name"))
                            && "cdc-after-failover".equals(docField(env.tgt.findById(env.collection, 4), "name")),
                    "主 TM-A 强停切主期间 MongoDB CDC 增量写入与更新应零丢失同步至目标集合");
            assertEquals(TaskDto.STATUS_RUNNING, cluster.taskStatus(taskId), "切主期间任务不应中断或重启");
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(300),
                    () -> cluster.secondaryTm().getSyncProgressHistory(taskId).size() > progressCountBefore,
                    "切主至 TM-B 后 syncProgress/streamOffset 应持续前移");

            stopTaskCleanly(cluster, taskId);
        } finally {
            env.cleanup();
        }
    }

    @Test
    @DisplayName("ENG-20.4-006: 主 TM-A 连续返回 HTTP 502 时引擎切主 TM-B，真实 MongoDB 增量同步不断流零丢数")
    void shouldKeepMongoCdcContinuousOnPrimaryTmHttp502() throws Exception {
        requireMongoDbForge();
        MongoEnv env = provisionMongoEnv("eng204_006");
        String instanceNo = "engine-it-mongo-502";
        try (MultiEngineClusterHarness cluster = MultiEngineClusterHarness.startWithDualMockTm(instanceNo, env.extMongoUri)) {
            env.src.insertDoc(env.collection, new Document("_id", 1).append("name", "seed-502"));

            String taskId = submitMongoMigrateTask(cluster, instanceNo, env, "eng204-006");
            cluster.awaitTaskStatus(taskId, Duration.ofSeconds(90), TaskDto.STATUS_RUNNING);
            cluster.awaitSyncStage(taskId, "CDC", Duration.ofSeconds(90));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300),
                    () -> env.tgt.count(env.collection) == 1,
                    "初始 1 条文档应同步至目标集合");

            // 向主 TM-A 注入连续 HTTP 502 故障
            long hbBefore = cluster.latestHeartbeatMillis(instanceNo);
            cluster.primaryTm().injectHttpFault("", 502, 200);

            env.src.insertDoc(env.collection, new Document("_id", 2).append("name", "cdc-502-a"));
            env.src.insertDoc(env.collection, new Document("_id", 3).append("name", "cdc-502-b"));

            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(300),
                    () -> cluster.latestHeartbeatMillis(instanceNo) > hbBefore,
                    "TM-A 持续返回 502 时引擎应切换至 TM-B 续报心跳");
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300),
                    () -> env.tgt.count(env.collection) == 3
                            && "cdc-502-b".equals(docField(env.tgt.findById(env.collection, 3), "name")),
                    "TM-A 连续 502 期间 MongoDB CDC 应不断流且零丢数");
            assertEquals(TaskDto.STATUS_RUNNING, cluster.taskStatus(taskId), "任务应持续运行无报错停止");

            cluster.primaryTm().clearHttpFaults();
            stopTaskCleanly(cluster, taskId);
        } finally {
            env.cleanup();
        }
    }

    @Test
    @DisplayName("ENG-20.4-007: 主 TM-A 注入 Read timed out 超时挂起时引擎切主 TM-B，真实 MongoDB 增量不假死不断流")
    void shouldKeepMongoCdcContinuousOnPrimaryTmReadTimeout() throws Exception {
        requireMongoDbForge();
        MongoEnv env = provisionMongoEnv("eng204_007");
        String instanceNo = "engine-it-mongo-timeout";
        CountDownLatch releaseHang = new CountDownLatch(1);
        try (MultiEngineClusterHarness cluster = MultiEngineClusterHarness.startWithDualMockTm(instanceNo, env.extMongoUri)) {
            env.src.insertDoc(env.collection, new Document("_id", 1).append("name", "seed-timeout"));

            String taskId = submitMongoMigrateTask(cluster, instanceNo, env, "eng204-007");
            cluster.awaitTaskStatus(taskId, Duration.ofSeconds(90), TaskDto.STATUS_RUNNING);
            cluster.awaitSyncStage(taskId, "CDC", Duration.ofSeconds(90));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300),
                    () -> env.tgt.count(env.collection) == 1,
                    "初始 1 条文档应同步至目标集合");

            // 在主 TM-A 注入长时间挂起以触发引擎 Read timed out
            cluster.primaryTm().registerCustomEndpoint("POST", "Workers", (m, r, q, body) -> {
                try {
                    releaseHang.await(90_000L, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return "{\"code\":\"ok\",\"data\":{}}".getBytes(StandardCharsets.UTF_8);
            });
            cluster.primaryTm().registerCustomEndpoint("POST", "Task", (m, r, q, body) -> {
                try {
                    releaseHang.await(90_000L, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return "{\"code\":\"ok\",\"data\":{}}".getBytes(StandardCharsets.UTF_8);
            });

            env.src.insertDoc(env.collection, new Document("_id", 2).append("name", "cdc-timeout-a"));
            env.src.insertDoc(env.collection, new Document("_id", 3).append("name", "cdc-timeout-b"));

            ItAwait.awaitUntil(Duration.ofSeconds(90), Duration.ofMillis(500),
                    () -> env.tgt.count(env.collection) == 3
                            && "cdc-timeout-b".equals(docField(env.tgt.findById(env.collection, 3), "name")),
                    "TM-A 超时挂起切主期间 MongoDB 增量同步不应假死断流");
            assertEquals(TaskDto.STATUS_RUNNING, cluster.taskStatus(taskId));

            cluster.primaryTm().clearCustomEndpoints();
            releaseHang.countDown();
            stopTaskCleanly(cluster, taskId);
        } finally {
            releaseHang.countDown();
            env.cleanup();
        }
    }

    @Test
    @DisplayName("ENG-20.4-008: 断开 TM-A WS 并在窗口内下发 stopping/wait_run，验证 TM-B wsChannels 与对账消费")
    void shouldReconcileStoppingAndWaitRunAfterWsFailover() throws Exception {
        requireMongoDbForge();
        MongoEnv env1 = provisionMongoEnv("eng204_008_a");
        MongoEnv env2 = provisionMongoEnv("eng204_008_b");
        String instanceNo = "engine-it-mongo-ws";
        try (MultiEngineClusterHarness cluster = MultiEngineClusterHarness.startWithDualMockTm(instanceNo, env1.extMongoUri)) {
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(300),
                    () -> cluster.primaryTm().getWsConnectedAgentIds().contains(instanceNo),
                    "引擎 WS 初始应连向主 TM-A");

            env1.src.insertDoc(env1.collection, new Document("_id", 1).append("name", "task1-init"));
            String task1Id = submitMongoMigrateTask(cluster, instanceNo, env1, "eng204-008-t1");
            cluster.awaitTaskStatus(task1Id, Duration.ofSeconds(90), TaskDto.STATUS_RUNNING);
            cluster.awaitSyncStage(task1Id, "CDC", Duration.ofSeconds(90));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300),
                    () -> env1.tgt.count(env1.collection) == 1,
                    "task1 初始数据应同步完成");

            // 断开 TM-A（触发 WS 切主至 TM-B），在断连窗口中下发 task1=stopping 与 task2=wait_run
            env2.src.insertDoc(env2.collection, new Document("_id", 10).append("name", "task2-after-ws-failover"));
            cluster.primaryTm().stop();
            cluster.requestStopTask(task1Id);
            String task2Id = submitMongoMigrateTask(cluster, instanceNo, env2, "eng204-008-t2");

            // 防假绿双断言：TM-B 存在活跃 wsChannels 且真实触发 reconcileAssignedTasksAsync("ws-connected")
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(300),
                    () -> cluster.secondaryTm().getWsConnectedAgentIds().contains(instanceNo),
                    "WS 切主后备 TM-B wsChannels 必须包含引擎实例 " + instanceNo);
            cluster.engineA().awaitLogContaining("Reconcile assigned tasks triggered by: ws-connected",
                    Duration.ofSeconds(20));

            // 断言旧任务平稳停止、新任务启动并同步真实 MongoDB 数据
            cluster.awaitTaskStatus(task1Id, Duration.ofSeconds(60), TaskDto.STATUS_STOP, "stopped");
            cluster.awaitTaskStatus(task2Id, Duration.ofSeconds(90), TaskDto.STATUS_RUNNING);
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300),
                    () -> env2.tgt.count(env2.collection) == 1
                            && "task2-after-ws-failover".equals(docField(env2.tgt.findById(env2.collection, 10), "name")),
                    "WS 对账启动的新 MongoDB 任务应正常同步数据至目标集合");

            stopTaskCleanly(cluster, task2Id);
        } finally {
            env1.cleanup();
            env2.cleanup();
        }
    }

    @Test
    @DisplayName("ENG-20.4-009: TM-A 推进 epoch 至 2 后丢响应、切 TM-B 重放旧 expectedRunEpoch=1 幂等恢复（Strict XFAIL 锁 ENG-20.4-DEF-01）")
    void shouldRecoverIdempotentlyWhenEpochAdvanceDropsResponse() throws Exception {
        requireMongoDbForge();
        DbForgeLeasePool.LeaseEndpoint mongoEp = DbForgeProvisioner.acquireSlot("eng204_epoch_mongo", DbType.MONGODB);
        String mongoUri = TaskFixture.mongoUri(
                mongoEp.host(), mongoEp.port(), mongoEp.username(), mongoEp.password(), mongoEp.database());
        String policyCollName = "it_throttle_policy_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        String taskId = new ObjectId().toHexString();
        String agentId = "engine-it-epoch-009";

        MockTM.SharedStore sharedStore = new MockTM.SharedStore();
        MockTM tmA = new MockTM(0, sharedStore);
        MockTM tmB = new MockTM(0, sharedStore);
        tmA.start();
        tmB.start();

        try (MongoClient mongoClient = MongoClients.create(mongoUri)) {
            MongoDatabase db = mongoClient.getDatabase(mongoEp.database());
            MongoCollection<Document> policyColl = db.getCollection(policyCollName);
            try {
                // 在真实 MongoDB 预置受限速保护任务策略：epoch=1
                policyColl.insertOne(new Document("_id", taskId)
                        .append("taskId", taskId)
                        .append("protectedRunActive", true)
                        .append("currentAgentId", agentId)
                        .append("currentRunEpoch", 1L));

                AtomicInteger tmAResumeHits = new AtomicInteger();
                AtomicInteger tmBResumeHits = new AtomicInteger();
                AtomicReference<String> tmASessionId = new AtomicReference<>();
                AtomicReference<String> tmBSessionId = new AtomicReference<>();
                AtomicReference<Long> tmBExpectedEpoch = new AtomicReference<>();

                // 注册能力端点
                byte[] capOk = "{\"code\":\"ok\",\"data\":{\"accepted\":true}}".getBytes(StandardCharsets.UTF_8);
                tmA.registerCustomEndpoint("POST", "agent-throttle/capabilities", (m, r, q, body) -> capOk);
                tmB.registerCustomEndpoint("POST", "agent-throttle/capabilities", (m, r, q, body) -> capOk);

                // TM-A：按生产 TaskThrottleExecutionGuardService:625-667 执行 MongoDB CAS 推进 epoch 1->2，
                // 随后模拟丢弃 HTTP 响应（直接停掉 TM-A / 抛 I/O 异常触发 RestTemplateOperator 切主 TM-B 重放）
                tmA.registerCustomEndpoint("POST", "agent-throttle/resume-authorize", (m, r, q, body) -> {
                    tmAResumeHits.incrementAndGet();
                    JsonNode req = OBJECT_MAPPER.readTree(body);
                    long expectedEpoch = req.path("expectedRunEpoch").asLong();
                    tmASessionId.set(req.path("processSessionId").asText());
                    Document updated = casAdvanceEpochInMongo(policyColl, taskId, agentId, expectedEpoch);
                    assertNotNull(updated, "TM-A 首次 CAS 应成功将 currentRunEpoch 推进至 2");
                    // 推进后立即断开响应（返回 502 / 触发 RestTemplateOperator 切主原样重放同一 POST 载荷）
                    throw new IOException("Simulated response drop after MongoDB epoch commit on TM-A");
                });

                // TM-B：严格对齐生产 TaskThrottleExecutionGuardService:625-667（无同会话幂等记录）：
                // 查到 currentRunEpoch=2 != expectedRunEpoch=1，返回 allowed=false, retryable=false
                tmB.registerCustomEndpoint("POST", "agent-throttle/resume-authorize", (m, r, q, body) -> {
                    tmBResumeHits.incrementAndGet();
                    JsonNode req = OBJECT_MAPPER.readTree(body);
                    long expectedEpoch = req.path("expectedRunEpoch").asLong();
                    tmBSessionId.set(req.path("processSessionId").asText());
                    tmBExpectedEpoch.set(expectedEpoch);
                    Document policy = policyColl.find(Filters.eq("_id", taskId)).first();
                    long currentEpoch = policy != null ? policy.getLong("currentRunEpoch") : 0L;
                    if (currentEpoch != expectedEpoch) {
                        String rejected = "{\"code\":\"ok\",\"data\":{\"allowed\":false,\"retryable\":false,"
                                + "\"reason\":\"Stale or mismatched expectedRunEpoch " + expectedEpoch
                                + " (currentRunEpoch=" + currentEpoch + ")\"}}";
                        return rejected.getBytes(StandardCharsets.UTF_8);
                    }
                    Document updated = casAdvanceEpochInMongo(policyColl, taskId, agentId, expectedEpoch);
                    long next = updated != null ? updated.getLong("currentRunEpoch") : currentEpoch;
                    return ("{\"code\":\"ok\",\"data\":{\"allowed\":true,\"retryable\":false,\"protectedRun\":true,\"runEpoch\":" + next + "}}")
                            .getBytes(StandardCharsets.UTF_8);
                });

                // 使用真实 RestTemplateOperator + ClientMongoOperator + AgentThrottleSyncClient 发起重启恢复鉴权
                RestTemplateOperator restOp = new RestTemplateOperator(
                        List.of(tmA.getBaseUrl(), tmB.getBaseUrl()), 3, () -> 10_000L, 2_000, 2_000, 2_000);
                ClientMongoOperator clientMongoOperator = new HttpClientMongoOperator(null, null, restOp, new ConfigurationCenter());
                TaskThrottleRuntimeRegistry registry = TaskThrottleRuntimeRegistry.getInstance();
                registry.setAgentId(agentId);
                AgentThrottleSyncClient syncClient = new AgentThrottleSyncClient(clientMongoOperator, registry);

                AgentThrottleResumeAuthorizeResponse resp = syncClient.authorizeStartupResume(taskId, 1L, "lock-" + agentId);

                // 1. 验证前置事实（在 expectKnownDefect 之外硬断言）
                assertEquals(1, tmAResumeHits.get(), "首轮请求必须先命中 TM-A");
                assertEquals(1, tmBResumeHits.get(), "TM-A 丢响应后 RestTemplateOperator 必须切主 TM-B 原样重放");
                assertEquals(tmASessionId.get(), tmBSessionId.get(), "切主重放应携带完全相同的 processSessionId");
                assertEquals(1L, tmBExpectedEpoch.get(), "切主重放应原样携带 expectedRunEpoch=1");
                Document afterPolicy = policyColl.find(Filters.eq("_id", taskId)).first();
                assertNotNull(afterPolicy);
                assertEquals(2L, afterPolicy.getLong("currentRunEpoch"),
                        "epoch 必须仅推进一次至 2，严禁重复推进至 3");

                // 2. 锁定生产缺陷 ENG-20.4-DEF-01：TaskThrottleExecutionGuardService:625-667 缺同会话幂等记录
                ItAssertions.expectKnownDefectAssertion(
                        "tapdata/tapdata-baseit#234/ENG-20.4-DEF-01",
                        "TaskThrottleExecutionGuardService:625-667 缺少同会话幂等记录导致 TM-B 重放旧 expectedRunEpoch 被非重试拒绝",
                        "同会话幂等恢复应放行",
                        () -> {
                            assertNotNull(resp, "TM-B 响应不应为空");
                            assertTrue(resp.isAllowed(),
                                    "同会话幂等恢复应放行并维持 runEpoch=2，实际 allowed=" + resp.isAllowed()
                                            + ", retryable=" + resp.isRetryable() + ", reason=" + resp.getReason());
                            assertEquals(2L, resp.getRunEpoch(), "幂等恢复返回 runEpoch 应为 2");
                        });
            } finally {
                policyColl.drop();
            }
        } finally {
            tmA.stop();
            tmB.stop();
        }
    }

    @Test
    @DisplayName("ENG-20.4-010: 过期 processSessionId 携旧 expectedRunEpoch=1 重放被 TM-B 非重试拒绝且不驱逐 epoch=2 活体 writer")
    void shouldRejectStaleSessionEpochReplayWithoutFencingLiveWriter() throws Exception {
        requireMongoDbForge();
        MongoEnv env = provisionMongoEnv("eng204_010");
        String policyCollName = "it_throttle_stale_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        String instanceNo = "engine-it-stale-010";
        String liveSessionId = "live-session-" + UUID.randomUUID();
        String staleSessionId = "stale-session-" + UUID.randomUUID();

        try (MultiEngineClusterHarness cluster = MultiEngineClusterHarness.startWithDualMockTm(instanceNo, env.extMongoUri);
             MongoClient mongoClient = MongoClients.create(env.extMongoUri)) {
            MongoDatabase extDb = mongoClient.getDatabase(env.extMongoDb);
            MongoCollection<Document> policyColl = extDb.getCollection(policyCollName);
            try {
                // 启动活体 MongoDB writer（代表已推进至 epoch=2 的受保护任务）
                env.src.insertDoc(env.collection, new Document("_id", 1).append("name", "live-writer-seed"));
                String taskId = submitMongoMigrateTask(cluster, instanceNo, env, "eng204-010");
                cluster.awaitTaskStatus(taskId, Duration.ofSeconds(90), TaskDto.STATUS_RUNNING);
                cluster.awaitSyncStage(taskId, "CDC", Duration.ofSeconds(90));
                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300),
                        () -> env.tgt.count(env.collection) == 1,
                        "活体 writer 初始同步应完成");

                policyColl.insertOne(new Document("_id", taskId)
                        .append("taskId", taskId)
                        .append("protectedRunActive", true)
                        .append("currentAgentId", instanceNo)
                        .append("currentRunEpoch", 2L)
                        .append("activeProcessSessionId", liveSessionId));

                // 在 TM-B 注册按生产契约校验 processSessionId 与 expectedRunEpoch 的 resume-authorize
                cluster.secondaryTm().registerCustomEndpoint("POST", "agent-throttle/resume-authorize", (m, r, q, body) -> {
                    JsonNode req = OBJECT_MAPPER.readTree(body);
                    String reqSession = req.path("processSessionId").asText();
                    long reqEpoch = req.path("expectedRunEpoch").asLong();
                    Document policy = policyColl.find(Filters.eq("_id", taskId)).first();
                    long curEpoch = policy != null ? policy.getLong("currentRunEpoch") : 0L;
                    String curSession = policy != null ? policy.getString("activeProcessSessionId") : "";
                    if (!curSession.equals(reqSession) || curEpoch != reqEpoch) {
                        return ("{\"code\":\"ok\",\"data\":{\"allowed\":false,\"retryable\":false,"
                                + "\"reason\":\"Stale Agent processSessionId or expectedRunEpoch rejected\"}}")
                                .getBytes(StandardCharsets.UTF_8);
                    }
                    return ("{\"code\":\"ok\",\"data\":{\"allowed\":true,\"retryable\":false,\"runEpoch\":" + curEpoch + "}}")
                            .getBytes(StandardCharsets.UTF_8);
                });

                // 过期会话携 expectedRunEpoch=1 向 TM-B 重放
                RestTemplateOperator staleOp = new RestTemplateOperator(
                        List.of(cluster.secondaryTm().getBaseUrl()), 1, () -> 5_000L, 2_000, 2_000, 2_000);
                AgentThrottleResumeAuthorizeResponse staleResp = staleOp.postOne(
                        Map.of("agentId", instanceNo,
                                "taskId", taskId,
                                "expectedRunEpoch", 1L,
                                "processSessionId", staleSessionId),
                        "agent-throttle/resume-authorize",
                        AgentThrottleResumeAuthorizeResponse.class);

                assertNotNull(staleResp);
                assertFalse(staleResp.isAllowed(), "过期会话重放必须被拒绝");
                assertFalse(staleResp.isRetryable(), "过期会话拒绝必须为非重试（retryable=false）");

                // 校验 MongoDB epoch 仍为 2 且活体 writer 未被围栏中断，继续单写无双写
                Document afterPolicy = policyColl.find(Filters.eq("_id", taskId)).first();
                assertNotNull(afterPolicy);
                assertEquals(2L, afterPolicy.getLong("currentRunEpoch"), "活体 epoch=2 不得被篡改");
                assertEquals(liveSessionId, afterPolicy.getString("activeProcessSessionId"), "活体 session 不得被覆盖");

                env.src.insertDoc(env.collection, new Document("_id", 2).append("name", "live-writer-after-stale-reject"));
                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300),
                        () -> env.tgt.count(env.collection) == 2
                                && "live-writer-after-stale-reject".equals(docField(env.tgt.findById(env.collection, 2), "name")),
                        "过期会话被拒后，活体 epoch=2 writer 应持续正常写入且目标集合零双写");
                assertEquals(TaskDto.STATUS_RUNNING, cluster.taskStatus(taskId), "活体 writer 不应被误围栏停止");

                stopTaskCleanly(cluster, taskId);
            } finally {
                policyColl.drop();
            }
        } finally {
            env.cleanup();
        }
    }

    @Test
    @DisplayName("ENG-20.4-011: 云模式 TmAvailableRestTemplate 遇底层 IOException 切主 TM-B 补报限速状态并锁连接池驱逐缺陷（ENG-20.4-DEF-02）")
    void shouldEvictIdleSocketsAndFlushThrottleStateInCloudMode() throws Exception {
        requireMongoDbForge();
        MockTM.SharedStore sharedStore = new MockTM.SharedStore();
        MockTM tmA = new MockTM(0, sharedStore);
        MockTM tmB = new MockTM(0, sharedStore);
        tmA.start();
        tmB.start();
        try {
            MockTM.ThrottleMock tmBThrottle = tmB.enableThrottleMock();
            tmB.registerCustomEndpoint("POST", "Workers/cloud-probe", (m, r, q, body) ->
                    "{\"code\":\"ok\",\"data\":{\"accepted\":true}}".getBytes(StandardCharsets.UTF_8));

            // 构造真实 RestTemplateOperator 并挂载真实云模式 TmAvailableRestTemplate（与 CloudRestTemplate 同基类逻辑）
            RestTemplateOperator cloudOp = new RestTemplateOperator(
                    List.of(tmA.getBaseUrl(), tmB.getBaseUrl()), 3, () -> 10_000L, 2_000, 1_500, 2_000);
            AtomicInteger evictIdleCalls = new AtomicInteger();
            installCloudRestTemplateAndEvictSpy(cloudOp, evictIdleCalls);

            // 构造真实 AgentThrottleSyncClient + 待补报停止证据，并注册 TmStatusService 恢复回调
            ClientMongoOperator throttleOperator = new HttpClientMongoOperator(null, null, cloudOp, new ConfigurationCenter());
            TaskThrottleRuntimeRegistry registry = TaskThrottleRuntimeRegistry.getInstance();
            String agentId = "engine-it-cloud-011";
            registry.setAgentId(agentId);
            AgentThrottleSyncClient syncClient = new AgentThrottleSyncClient(throttleOperator, registry);

            TaskThrottleStopEvidenceDto pendingEvidence = TaskThrottleStopEvidenceDto.builder()
                    .oldAgentId(agentId)
                    .taskId(new ObjectId().toHexString())
                    .oldRunEpoch(1L)
                    .source(TaskThrottleStopEvidenceDto.SOURCE_AGENT_GRACEFUL_STOP)
                    .evidenceRef("ev-cloud-011-" + UUID.randomUUID())
                    .observedAt(System.currentTimeMillis())
                    .processExited(true)
                    .writeSettled(true)
                    .note("cloud-failover-probe")
                    .build();
            registry.requeueStopEvidence(pendingEvidence);

            AtomicBoolean recoveryCallbackFired = new AtomicBoolean(false);
            TmStatusService.setAvailable();
            TmStatusService.registeredTmAvailableHandler(() -> {
                if (recoveryCallbackFired.compareAndSet(false, true)) {
                    syncClient.registerCapabilities();
                    syncClient.flushPendingStopEvidences();
                }
            });

            // 停掉 TM-A 使云模式 TmAvailableRestTemplate 触发真实底层 IOException（Connection refused）
            tmA.stop();
            assertTrue(cloudOp.postOne(Map.of("probe", "cloud-io-failover"), "Workers/cloud-probe"),
                    "云模式切主至 TM-B 后请求应成功返回");

            // 1. 验证 TmStatusService 恢复回调已触发，向 TM-B 补报限速能力与停止证据
            assertTrue(recoveryCallbackFired.get(), "切主至 TM-B 恢复可用后应触发 TmStatusService 恢复回调");
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(200),
                    () -> !tmBThrottle.capabilitiesRequests().isEmpty() && !tmBThrottle.stopEvidences().isEmpty(),
                    "恢复回调应向 TM-B 补报限速能力与待发停止证据");

            // 2. 锁定生产缺陷 ENG-20.4-DEF-02：TmAvailableRestTemplate:55-73 吞掉 IOException 转为合成 503 导致跳过 evictIdleConnections
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#234/ENG-20.4-DEF-02",
                    "TmAvailableRestTemplate:40-74 吞掉 IOException 转为合成 HTTP 200 {\"code\":\"503\"} 导致云模式跳过 evictIdleConnections",
                    "云模式触发底层 IOException 后应驱逐空闲连接池",
                    () -> assertTrue(evictIdleCalls.get() > 0,
                            "云模式触发底层 IOException 后应驱逐空闲连接池，实际 evictIdleCalls=" + evictIdleCalls.get()));
        } finally {
            TmStatusService.setAvailable();
            tmA.stop();
            tmB.stop();
        }
    }

    private static void requireMongoDbForge() {
        DbForgeTestGate.requireOrSkip(
                DbForgeTestGate.isDbForgeConfigured(),
                "DBForge",
                "MultiTmFailoverMongoIT 需要供应真实 MongoDB 副本集源/目标与外存");
        RealConnectorGate.require("mongodb");
    }

    private static MongoEnv provisionMongoEnv(String prefix) {
        DbForgeLeasePool.LeaseEndpoint srcEp = DbForgeProvisioner.acquireSlot("mongo_src", DbType.MONGODB);
        DbForgeLeasePool.LeaseEndpoint tgtEp = DbForgeProvisioner.acquireSlot("mongo_tgt", DbType.MONGODB);
        DbForgeLeasePool.LeaseEndpoint extEp = DbForgeProvisioner.acquireSlot("ext_mongo", DbType.MONGODB);
        String collection = "it_" + prefix + "_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        String srcUri = TaskFixture.mongoUri(srcEp.host(), srcEp.port(), srcEp.username(), srcEp.password(), srcEp.database());
        String tgtUri = TaskFixture.mongoUri(tgtEp.host(), tgtEp.port(), tgtEp.username(), tgtEp.password(), tgtEp.database());
        String extUri = TaskFixture.mongoUri(extEp.host(), extEp.port(), extEp.username(), extEp.password(), extEp.database());
        TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.mongodb(
                new ObjectId().toHexString(), srcEp.host(), srcEp.port(), srcEp.username(), srcEp.password(), srcEp.database())
                .name("mongo-src-" + collection);
        TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.mongodb(
                new ObjectId().toHexString(), tgtEp.host(), tgtEp.port(), tgtEp.username(), tgtEp.password(), tgtEp.database())
                .name("mongo-tgt-" + collection);
        return new MongoEnv(
                collection,
                srcSpec,
                tgtSpec,
                DirectDbVerifiers.mongo(srcUri, srcEp.database()),
                DirectDbVerifiers.mongo(tgtUri, tgtEp.database()),
                extUri,
                extEp.database());
    }

    private static String submitMongoMigrateTask(
            MultiEngineClusterHarness cluster, String instanceNo, MongoEnv env, String taskName) {
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                new ObjectId().toHexString(), taskName, env.srcSpec.id, env.tgtSpec.id, List.of(env.collection));
        Field idField = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
        idField.setPrimaryKeyPosition(1);
        Field nameField = TaskFixture.field("name", "STRING", "{\"type\":10}", false, 2);
        List<Field> fields = List.of(idField, nameField);
        MockTM storeTm = cluster.secondaryTm() != null ? cluster.secondaryTm() : cluster.primaryTm();
        TaskFixture.prepareCustom(
                storeTm,
                task,
                List.of(env.srcSpec, env.tgtSpec),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID,
                        List.of(new TaskFixture.TableModelSpec(env.collection, "collection", fields, List.of())))
        );
        return cluster.submitTaskTo(task, instanceNo);
    }

    private static void stopTaskCleanly(MultiEngineClusterHarness cluster, String taskId) {
        cluster.requestStopTask(taskId);
        cluster.awaitTaskStatus(taskId, Duration.ofSeconds(60), TaskDto.STATUS_STOP, "stopped");
    }

    private static Document casAdvanceEpochInMongo(
            MongoCollection<Document> policyColl, String taskId, String agentId, long expectedEpoch) {
        return policyColl.findOneAndUpdate(
                Filters.and(
                        Filters.eq("_id", taskId),
                        Filters.eq("currentAgentId", agentId),
                        Filters.eq("currentRunEpoch", expectedEpoch),
                        Filters.eq("protectedRunActive", true)),
                Updates.set("currentRunEpoch", expectedEpoch + 1L),
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
    }

    private static Object docField(Document doc, String field) {
        return doc == null ? null : doc.get(field);
    }

    private static void installCloudRestTemplateAndEvictSpy(
            RestTemplateOperator op, AtomicInteger evictIdleCalls) throws Exception {
        java.lang.reflect.Field rtField = RestTemplateOperator.class.getDeclaredField("restTemplate");
        rtField.setAccessible(true);
        RestTemplate existing = (RestTemplate) rtField.get(op);
        ClientHttpRequestFactory factory = existing.getRequestFactory();

        TmAvailableRestTemplate cloudStyleRt = new TmAvailableRestTemplate(factory);
        cloudStyleRt.setMessageConverters(List.of(new MappingJackson2HttpMessageConverter()));
        rtField.set(op, cloudStyleRt);

        java.lang.reflect.Field cmField = RestTemplateOperator.class.getDeclaredField("connectionManager");
        cmField.setAccessible(true);
        PoolingHttpClientConnectionManager spyCm = new PoolingHttpClientConnectionManager() {
            @Override
            public void closeIdle(TimeValue idleTime) {
                evictIdleCalls.incrementAndGet();
                super.closeIdle(idleTime);
            }
        };
        cmField.set(op, spyCm);
    }

    private record MongoEnv(
            String collection,
            TaskFixture.ConnSpec srcSpec,
            TaskFixture.ConnSpec tgtSpec,
            DirectDbVerifiers.DirectMongoVerifier src,
            DirectDbVerifiers.DirectMongoVerifier tgt,
            String extMongoUri,
            String extMongoDb) {
        void cleanup() {
            try {
                src.dropCollection(collection);
            } catch (Exception ignored) {
            }
            try {
                tgt.dropCollection(collection);
            } catch (Exception ignored) {
            }
        }
    }
}
