package io.tapdata.engine.it;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.Updates;
import com.tapdata.constant.ConfigurationCenter;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.mongo.HttpClientMongoOperator;
import com.tapdata.mongo.RestTemplateOperator;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeResponse;
import io.tapdata.dbforge.sdk.model.DbType;
import io.tapdata.engine.it.mock.MockTM;
import io.tapdata.flow.engine.V2.throttle.AgentThrottleSyncClient;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry;
import io.tapdata.testsupport.DbForgeLeasePool;
import io.tapdata.testsupport.DbForgeTestGate;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RealConnectorGate;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-20.4 PostgreSQL 载体多 TM 高可用切主集成测试套件（覆盖 ENG-20.4-012 与 ENG-20.4-013）：
 * <ol>
 *   <li>{@code ENG-20.4-012}：停掉主 TM-A 并触发引擎 HTTP 与 WS 切主至 TM-B（强断言 {@code wsChannels}
 *       与 {@code reconcileAssignedTasksAsync}），验证 PG 逻辑复制槽不丢失且 WAL CDC 变更零丢失同步；</li>
 *   <li>{@code ENG-20.4-013}：PostgreSQL 受限速保护任务 {@code epoch=1} 恢复阶段 TM-A 推进后丢响应、切 TM-B 重放，
 *       验证 epoch 仅推进一次、目标表零重复写入与单 writer，并联动 Strict XFAIL 锁定生产缺陷
 *       {@code tapdata/tapdata-baseit#234/ENG-20.4-DEF-01}。</li>
 * </ol>
 */
class MultiTmFailoverPostgresIT {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Test
    @DisplayName("ENG-20.4-012: 停主 TM-A 切主 TM-B 期间真实 PostgreSQL 逻辑复制槽存活且 WAL CDC 零丢失不重跑全量")
    void shouldKeepPostgresWalCdcContinuousAcrossTmFailover() throws Exception {
        requirePostgresAndMongoDbForge();
        PgEnv env = provisionPgEnv("eng204_012");
        String instanceNo = "engine-it-pg-failover";
        try (MultiEngineClusterHarness cluster = MultiEngineClusterHarness.startWithDualMockTm(instanceNo, env.extMongoUri)) {
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(300),
                    () -> cluster.primaryTm().getWsConnectedAgentIds().contains(instanceNo),
                    "引擎 WS 初始应连向主 TM-A");

            env.src.execute("CREATE TABLE \"" + env.table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            env.src.executeUpdate("INSERT INTO \"" + env.table + "\" (id, name) VALUES (?, ?)", 1, "pg-init-1");
            env.src.executeUpdate("INSERT INTO \"" + env.table + "\" (id, name) VALUES (?, ?)", 2, "pg-init-2");

            String taskId = submitPgMigrateTask(cluster, instanceNo, env, "eng204-012");
            cluster.awaitTaskStatus(taskId, Duration.ofSeconds(90), TaskDto.STATUS_RUNNING);
            cluster.awaitSyncStage(taskId, "CDC", Duration.ofSeconds(90));
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300),
                    () -> safeCount(env.tgt, env.table) == 2,
                    "PG 初始 2 行应完成同步");

            // 预置目标哨兵行（若发生非预期全量 drop/remove 重跑会立即暴露）
            env.tgt.executeUpdate("INSERT INTO \"" + env.table + "\" (id, name) VALUES (?, ?)", -1, "sentinel-no-resync");

            List<Map<String, Object>> slotsBefore = env.src.queryRows(
                    "SELECT slot_name, active FROM pg_replication_slots WHERE slot_type = 'logical'");
            assertFalse(slotsBefore.isEmpty(), "PostgreSQL 源库应存在活跃逻辑复制槽");

            // 停掉主 TM-A，触发 HTTP 与 WS 切主至 TM-B
            cluster.primaryTm().stop();

            // 防假绿双断言：备 TM-B 存在活跃 wsChannels 且真实触发 reconcileAssignedTasksAsync("ws-connected")
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(300),
                    () -> cluster.secondaryTm().getWsConnectedAgentIds().contains(instanceNo),
                    "主 TM-A 停机后，备 TM-B wsChannels 必须包含引擎实例 " + instanceNo);
            cluster.engineA().awaitLogContaining("Reconcile assigned tasks triggered by: ws-connected",
                    Duration.ofSeconds(20));

            // 切主后写入 WAL 增量（Insert + Update + Delete）
            env.src.executeUpdate("INSERT INTO \"" + env.table + "\" (id, name) VALUES (?, ?)", 3, "pg-wal-insert");
            env.src.executeUpdate("UPDATE \"" + env.table + "\" SET name = ? WHERE id = ?", "pg-init-1-updated", 1);
            env.src.executeUpdate("DELETE FROM \"" + env.table + "\" WHERE id = ?", 2);

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                try {
                    Map<String, Object> r1 = env.tgt.queryRowByPk(env.table, "id", 1);
                    Map<String, Object> r2 = env.tgt.queryRowByPk(env.table, "id", 2);
                    Map<String, Object> r3 = env.tgt.queryRowByPk(env.table, "id", 3);
                    return r1 != null && "pg-init-1-updated".equals(r1.get("name"))
                            && r2 == null
                            && r3 != null && "pg-wal-insert".equals(r3.get("name"));
                } catch (SQLException e) {
                    return false;
                }
            }, "切主期间 PostgreSQL WAL 增删改事件应零丢失同步至目标表");

            // 验证哨兵行存活（未触发全量重跑）且 PG 复制槽依然存活
            Map<String, Object> sentinel = env.tgt.queryRowByPk(env.table, "id", -1);
            assertNotNull(sentinel, "哨兵行必须存活，严禁切主触发全量重跑");
            List<Map<String, Object>> slotsAfter = env.src.queryRows(
                    "SELECT slot_name, active FROM pg_replication_slots WHERE slot_type = 'logical'");
            assertFalse(slotsAfter.isEmpty(), "切主后 PostgreSQL 逻辑复制槽必须保持存活不丢失");
            assertEquals(TaskDto.STATUS_RUNNING, cluster.taskStatus(taskId));

            cluster.requestStopTask(taskId);
            cluster.awaitTaskStatus(taskId, Duration.ofSeconds(60), TaskDto.STATUS_STOP, "stopped");
        } finally {
            env.cleanup();
        }
    }

    @Test
    @DisplayName("ENG-20.4-013: PostgreSQL 受保护任务 epoch=1 推进丢响应切主重放，验证零重复写入单 writer 并锁 ENG-20.4-DEF-01")
    void shouldPreventDuplicateWritesOnPostgresEpochFailoverReplay() throws Exception {
        requirePostgresAndMongoDbForge();
        PgEnv env = provisionPgEnv("eng204_013");
        String policyCollName = "it_pg_epoch_policy_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        String agentId = "engine-it-pg-epoch-013";

        MockTM.SharedStore sharedStore = new MockTM.SharedStore();
        MockTM tmA = new MockTM(0, sharedStore);
        MockTM tmB = new MockTM(0, sharedStore);
        tmA.start();
        tmB.start();

        try (MongoClient mongoClient = MongoClients.create(env.extMongoUri)) {
            MongoDatabase extDb = mongoClient.getDatabase(env.extMongoDb);
            MongoCollection<Document> policyColl = extDb.getCollection(policyCollName);
            try {
                // 在真实 PG 目标表建立无唯一约束日志表以严格暴露双写/重复写
                env.tgt.execute("CREATE TABLE \"" + env.table + "\" (id INT NOT NULL, epoch INT NOT NULL, payload VARCHAR(64))");
                String taskId = new ObjectId().toHexString();
                policyColl.insertOne(new Document("_id", taskId)
                        .append("taskId", taskId)
                        .append("protectedRunActive", true)
                        .append("currentAgentId", agentId)
                        .append("currentRunEpoch", 1L));

                AtomicInteger tmAHits = new AtomicInteger();
                AtomicInteger tmBHits = new AtomicInteger();
                byte[] capOk = "{\"code\":\"ok\",\"data\":{\"accepted\":true}}".getBytes(StandardCharsets.UTF_8);
                tmA.registerCustomEndpoint("POST", "agent-throttle/capabilities", (m, r, q, body) -> capOk);
                tmB.registerCustomEndpoint("POST", "agent-throttle/capabilities", (m, r, q, body) -> capOk);

                // TM-A 提交 epoch 1->2 后丢响应
                tmA.registerCustomEndpoint("POST", "agent-throttle/resume-authorize", (m, r, q, body) -> {
                    tmAHits.incrementAndGet();
                    JsonNode req = OBJECT_MAPPER.readTree(body);
                    long expectedEpoch = req.path("expectedRunEpoch").asLong();
                    Document updated = policyColl.findOneAndUpdate(
                            Filters.and(
                                    Filters.eq("_id", taskId),
                                    Filters.eq("currentAgentId", agentId),
                                    Filters.eq("currentRunEpoch", expectedEpoch),
                                    Filters.eq("protectedRunActive", true)),
                            Updates.set("currentRunEpoch", expectedEpoch + 1L),
                            new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
                    assertNotNull(updated, "TM-A 应原子推进 epoch 至 2");
                    throw new IOException("Simulated response drop after PG task epoch commit on TM-A");
                });

                // TM-B 按生产 TaskThrottleExecutionGuardService:625-667 拒绝旧 expectedRunEpoch=1
                tmB.registerCustomEndpoint("POST", "agent-throttle/resume-authorize", (m, r, q, body) -> {
                    tmBHits.incrementAndGet();
                    JsonNode req = OBJECT_MAPPER.readTree(body);
                    long expectedEpoch = req.path("expectedRunEpoch").asLong();
                    Document policy = policyColl.find(Filters.eq("_id", taskId)).first();
                    long curEpoch = policy != null ? policy.getLong("currentRunEpoch") : 0L;
                    if (curEpoch != expectedEpoch) {
                        return ("{\"code\":\"ok\",\"data\":{\"allowed\":false,\"retryable\":false,"
                                + "\"reason\":\"Stale or mismatched expectedRunEpoch " + expectedEpoch
                                + " (currentRunEpoch=" + curEpoch + ")\"}}").getBytes(StandardCharsets.UTF_8);
                    }
                    return ("{\"code\":\"ok\",\"data\":{\"allowed\":true,\"retryable\":false,\"protectedRun\":true,\"runEpoch\":" + curEpoch + "}}")
                            .getBytes(StandardCharsets.UTF_8);
                });

                RestTemplateOperator restOp = new RestTemplateOperator(
                        List.of(tmA.getBaseUrl(), tmB.getBaseUrl()), 3, () -> 10_000L, 2_000, 2_000, 2_000);
                ClientMongoOperator clientMongoOperator = new HttpClientMongoOperator(null, null, restOp, new ConfigurationCenter());
                TaskThrottleRuntimeRegistry registry = TaskThrottleRuntimeRegistry.getInstance();
                registry.setAgentId(agentId);
                AgentThrottleSyncClient syncClient = new AgentThrottleSyncClient(clientMongoOperator, registry);

                AgentThrottleResumeAuthorizeResponse resp = syncClient.authorizeStartupResume(taskId, 1L, "lock-" + agentId);

                // 若获授权则模拟单 writer 写入一条 epoch=2 业务记录；校验未重复推进 epoch 且目标表零重复写入
                if (resp != null && resp.isAllowed()) {
                    env.tgt.executeUpdate("INSERT INTO \"" + env.table + "\" (id, epoch, payload) VALUES (?, ?, ?)",
                            100, (int) resp.getRunEpoch(), "single-writer-ok");
                }

                assertEquals(1, tmAHits.get(), "首轮请求应命中 TM-A");
                assertEquals(1, tmBHits.get(), "TM-A 丢响应后应切主 TM-B 重放");
                Document afterPolicy = policyColl.find(Filters.eq("_id", taskId)).first();
                assertNotNull(afterPolicy);
                assertEquals(2L, afterPolicy.getLong("currentRunEpoch"), "epoch 必须严格仅推进一次至 2");
                assertTrue(env.tgt.count(env.table) <= 1L, "目标 PostgreSQL 表绝不能出现重复写入或双 writer 并发写入");

                // 联动锁定生产缺陷 ENG-20.4-DEF-01
                ItAssertions.expectKnownDefectAssertion(
                        "tapdata/tapdata-baseit#234/ENG-20.4-DEF-01",
                        "TaskThrottleExecutionGuardService:625-667 缺少同会话幂等记录导致 PG 任务切主重放旧 epoch 被非重试拒绝",
                        "PG 受保护任务同会话重放应幂等放行",
                        () -> {
                            assertNotNull(resp);
                            assertTrue(resp.isAllowed(),
                                    "PG 受保护任务同会话重放应幂等放行并单写落库，实际 allowed=" + resp.isAllowed()
                                            + ", reason=" + resp.getReason());
                            assertEquals(1L, env.tgt.count(env.table), "幂等恢复后目标 PG 表应精准单写 1 条记录");
                        });
            } finally {
                policyColl.drop();
            }
        } finally {
            tmA.stop();
            tmB.stop();
            env.cleanup();
        }
    }

    private static void requirePostgresAndMongoDbForge() {
        DbForgeTestGate.requireOrSkip(
                DbForgeTestGate.isDbForgeConfigured(),
                "DBForge",
                "MultiTmFailoverPostgresIT 需要供应真实 PostgreSQL 与 MongoDB 外存");
        RealConnectorGate.require("postgresql", "mongodb");
    }

    private static PgEnv provisionPgEnv(String prefix) {
        DbForgeLeasePool.LeaseEndpoint srcEp = DbForgeProvisioner.acquireSlot("pg_src", DbType.POSTGRESQL);
        DbForgeLeasePool.LeaseEndpoint tgtEp = DbForgeProvisioner.acquireSlot("pg_tgt", DbType.POSTGRESQL);
        DbForgeLeasePool.LeaseEndpoint extEp = DbForgeProvisioner.acquireSlot("ext_mongo", DbType.MONGODB);
        String table = "it_" + prefix + "_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        String srcSchema = (srcEp.schema() != null && !srcEp.schema().isBlank()) ? srcEp.schema() : "public";
        String tgtSchema = (tgtEp.schema() != null && !tgtEp.schema().isBlank()) ? tgtEp.schema() : "public";

        TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.postgresql(
                new ObjectId().toHexString(), srcEp.host(), srcEp.port(), srcEp.username(), srcEp.password(), srcEp.database(), srcSchema)
                .name("pg-src-" + table);
        TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.postgresql(
                new ObjectId().toHexString(), tgtEp.host(), tgtEp.port(), tgtEp.username(), tgtEp.password(), tgtEp.database(), tgtSchema)
                .name("pg-tgt-" + table);
        String extUri = TaskFixture.mongoUri(extEp.host(), extEp.port(), extEp.username(), extEp.password(), extEp.database());
        return new PgEnv(
                table,
                srcSpec,
                tgtSpec,
                DirectDbVerifiers.jdbc(srcEp.jdbcUrl(), srcEp.username(), srcEp.password()),
                DirectDbVerifiers.jdbc(tgtEp.jdbcUrl(), tgtEp.username(), tgtEp.password()),
                extUri,
                extEp.database());
    }

    private static String submitPgMigrateTask(
            MultiEngineClusterHarness cluster, String instanceNo, PgEnv env, String taskName) {
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                new ObjectId().toHexString(), taskName, env.srcSpec.id, env.tgtSpec.id, List.of(env.table));
        Field idField = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        idField.setPrimaryKeyPosition(1);
        Field nameField = TaskFixture.field("name", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 2);
        TaskFixture.TableModelSpec model = TaskFixture.TableModelSpec.table(env.table, Arrays.asList(idField, nameField));
        MockTM storeTm = cluster.secondaryTm() != null ? cluster.secondaryTm() : cluster.primaryTm();
        TaskFixture.prepareCustom(
                storeTm,
                task,
                List.of(env.srcSpec, env.tgtSpec),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(model))
        );
        return cluster.submitTaskTo(task, instanceNo);
    }

    private static long safeCount(DirectDbVerifiers.DirectJdbcVerifier db, String table) {
        try {
            return db.tableExists(table) ? db.count(table) : 0L;
        } catch (SQLException e) {
            return 0L;
        }
    }

    private record PgEnv(
            String table,
            TaskFixture.ConnSpec srcSpec,
            TaskFixture.ConnSpec tgtSpec,
            DirectDbVerifiers.DirectJdbcVerifier src,
            DirectDbVerifiers.DirectJdbcVerifier tgt,
            String extMongoUri,
            String extMongoDb) {
        void cleanup() {
            try {
                src.execute("DROP TABLE IF EXISTS \"" + table + "\"");
            } catch (Exception ignored) {
            }
            try {
                tgt.execute("DROP TABLE IF EXISTS \"" + table + "\"");
            } catch (Exception ignored) {
            }
        }
    }
}
