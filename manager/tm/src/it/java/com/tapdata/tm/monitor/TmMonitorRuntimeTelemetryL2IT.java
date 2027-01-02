package com.tapdata.tm.monitor;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.commons.metrics.MetricCons;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MinimalEngineClient;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;

import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TM-12.2 L2 跨组件集成测试：通过真实 {@link MinimalEngineClient} 与内嵌 Tomcat HTTP 边界验证
 * 引擎心跳 {@code pingTime} 服务端覆写、时序指标批量上报与查询、里程碑全量耗时保留、以及增量节点事件时间戳暴露。
 */
@Timeout(120)
@Tag("tm-l2")
@DisplayName("TM-12.2 L2 引擎到 TM 运行态遥测、心跳、里程碑与事件时间戳端到端闭环")
class TmMonitorRuntimeTelemetryL2IT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    @DisplayName("TM-12.2-L2-01 (Seed TM-09-08): 引擎上报时钟偏移 pingTime，TM 经真实 HTTP 边界强制覆写为服务端时间并持续推进")
    void shouldOverwriteSkewedClientPingTimeWithServerTime() throws Exception {
        seed.forceBuildProfile("DAAS");
        MultiTenantAuthFixture.Identity admin = auth.admin("tm122-l2-ping-" + System.nanoTime());
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("ping-src"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), admin.user());
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("ping-tgt"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), admin.user());
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("ping-task"), TaskDto.STATUS_RUNNING, srcConn, tgtConn, List.of("orders"), admin.user());

        String agentId = "agent-tm122-ping-" + System.nanoTime();
        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, admin.user().getExternalUserId())) {
            assertFalse(engine.isClosed(), "MinimalEngineClient 应成功连入真实 TM /ws/agent");

            // 1) 上报一个严重偏移（1970 年附近）的客户端 pingTime
            long skewedClientPing = 123_456_789L;
            long beforeServerMs = System.currentTimeMillis();
            String where = URLEncoder.encode("{\"_id\":\"" + taskId.toHexString() + "\"}", StandardCharsets.UTF_8);
            HttpResponse<String> resp1 = httpPostJson(
                    "/api/Task/update?where=" + where,
                    "{\"$set\":{\"pingTime\":" + skewedClientPing + "}}",
                    agentBearerHeaders(admin.accessToken()));
            long afterServerMs = System.currentTimeMillis();

            assertEquals(200, resp1.statusCode(), "POST /api/Task/update 应返回 200: " + resp1.body());
            JsonNode body1 = MAPPER.readTree(resp1.body());
            assertEquals("ok", body1.path("code").asText());

            Document taskDoc1 = mongoTemplate.getCollection("Task").find(new Document("_id", taskId)).first();
            assertNotNull(taskDoc1);
            long persistedPing1 = ((Number) taskDoc1.get("pingTime")).longValue();
            assertTrue(persistedPing1 >= beforeServerMs - 1_000L && persistedPing1 <= afterServerMs + 1_000L,
                    "TM 必须用服务端时钟覆写偏移的客户端 pingTime: persisted=" + persistedPing1 + ", window=[" + beforeServerMs + "," + afterServerMs + "]");

            // 2) 空闲 CDC 再次心跳上报另一个偏移值（未来 10 年），TM 仍覆写为当前服务端时间且单调不倒退
            long futureSkewedPing = System.currentTimeMillis() + 10L * 365 * 24 * 3600 * 1000L;
            HttpResponse<String> resp2 = httpPostJson(
                    "/api/Task/update?where=" + where,
                    "{\"$set\":{\"pingTime\":" + futureSkewedPing + "}}",
                    agentBearerHeaders(admin.accessToken()));
            assertEquals(200, resp2.statusCode());

            Document taskDoc2 = mongoTemplate.getCollection("Task").find(new Document("_id", taskId)).first();
            assertNotNull(taskDoc2);
            long persistedPing2 = ((Number) taskDoc2.get("pingTime")).longValue();
            assertTrue(persistedPing2 >= persistedPing1, "连续心跳 pingTime 应保持推进");
            assertTrue(persistedPing2 < futureSkewedPing - 60_000L, "未来偏移 pingTime 也必须被服务端时间覆写");
        }
    }

    @Test
    @DisplayName("TM-12.2-L2-02: 引擎上报 BulkRequest 样本至 /api/measurement/points/v2 并验证 query/v2、Task.delayTime 与 full_statistics")
    void shouldIngestBulkSamplesAndExposeViaQueryV2DelayTimeAndFullStatistics() throws Exception {
        seed.forceBuildProfile("DAAS");
        MultiTenantAuthFixture.Identity admin = auth.admin("tm122-l2-metrics-" + System.nanoTime());
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("m-src"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), admin.user());
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("m-tgt"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), admin.user());
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("m-task"), TaskDto.STATUS_RUNNING, srcConn, tgtConn, List.of("orders"), admin.user());
        String taskIdHex = taskId.toHexString();
        String taskRecordId = new ObjectId().toHexString();

        mongoTemplate.getCollection("Task").updateOne(
                new Document("_id", taskId),
                new Document("$set", new Document("taskRecordId", taskRecordId).append("attrs", new Document())));

        String agentId = "agent-tm122-metrics-" + System.nanoTime();
        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, admin.user().getExternalUserId())) {
            assertFalse(engine.isClosed());

            long now = System.currentTimeMillis();
            long expectedLag = 1_850L;
            String bulkPayload = MAPPER.writeValueAsString(Map.of(
                    "samples", List.of(
                            Map.of(
                                    "tags", Map.of(
                                            MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code(),
                                            MetricCons.Tags.F_TASK_ID, taskIdHex,
                                            MetricCons.Tags.F_TASK_RECORD_ID, taskRecordId),
                                    "sample", Map.of(
                                            "date", now,
                                            "vs", Map.of(
                                                    MetricCons.SS.VS.F_OUTPUT_QPS, 128.5D,
                                                    MetricCons.SS.VS.F_REPLICATE_LAG, expectedLag))),
                            Map.of(
                                    "tags", Map.of(
                                            MetricCons.Tags.F_TYPE, MetricCons.SampleType.TABLE.code(),
                                            MetricCons.Tags.F_TASK_ID, taskIdHex,
                                            MetricCons.Tags.F_TASK_RECORD_ID, taskRecordId,
                                            MetricCons.Tags.F_TABLE, "orders"),
                                    "sample", Map.of(
                                            "date", now,
                                            "vs", Map.of(
                                                    MetricCons.SS.VS.F_SNAPSHOT_ROW_TOTAL, 500L,
                                                    MetricCons.SS.VS.F_SNAPSHOT_INSERT_ROW_TOTAL, 250L,
                                                    MetricCons.SS.VS.F_SNAPSHOT_SYNC_RATE, 0.5D))))));

            HttpResponse<String> ingestResp = httpPostJson(
                    "/api/measurement/points/v2", bulkPayload, agentBearerHeaders(admin.accessToken()));
            assertEquals(200, ingestResp.statusCode(), "points/v2 上报失败: " + ingestResp.body());
            assertEquals("ok", MAPPER.readTree(ingestResp.body()).path("code").asText());

            try {
                // 1) 验证 Task.delayTime 与 replicateLag 一致
                Document taskDoc = mongoTemplate.getCollection("Task").find(new Document("_id", taskId)).first();
                assertNotNull(taskDoc);
                assertEquals(expectedLag, ((Number) taskDoc.get("delayTime")).longValue(),
                        "Task.delayTime 应实时同步为上报的 replicateLag");

                // 2) 验证 POST /api/measurement/query/v2 可读回 task 指标
                String queryPayload = MAPPER.writeValueAsString(Map.of(
                        "startAt", now - 300_000L,
                        "endAt", now + 300_000L,
                        "samples", Map.of(
                                "taskInstant", Map.of(
                                        "type", "instant",
                                        "tags", Map.of(
                                                MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code(),
                                                MetricCons.Tags.F_TASK_ID, taskIdHex,
                                                MetricCons.Tags.F_TASK_RECORD_ID, taskRecordId),
                                        "fields", List.of(MetricCons.SS.VS.F_OUTPUT_QPS, MetricCons.SS.VS.F_REPLICATE_LAG)))));
                HttpResponse<String> queryResp = httpPostJson(
                        "/api/measurement/query/v2", queryPayload, admin.bearerHeaders());
                assertEquals(200, queryResp.statusCode(), "query/v2 查询失败: " + queryResp.body());
                JsonNode queryJson = MAPPER.readTree(queryResp.body());
                assertEquals("ok", queryJson.path("code").asText());
                JsonNode instantArr = queryJson.path("data").path("samples").path("taskInstant");
                assertTrue(instantArr.isArray() && instantArr.size() == 1, "query/v2 应返回 1 条 taskInstant 样本");
                assertEquals(expectedLag, instantArr.get(0).path(MetricCons.SS.VS.F_REPLICATE_LAG).asLong());

                // 3) 验证 GET /api/measurement/full_statistics 返回表全量进度
                HttpResponse<String> statsResp = httpGet(
                        "/api/measurement/full_statistics?taskRecordId=" + taskRecordId + "&page=1&size=20",
                        admin.bearerHeaders());
                assertEquals(200, statsResp.statusCode(), "full_statistics 查询失败: " + statsResp.body());
                JsonNode statsJson = MAPPER.readTree(statsResp.body());
                assertEquals("ok", statsJson.path("code").asText());
                assertEquals(1L, statsJson.path("data").path("total").asLong());
                JsonNode item = statsJson.path("data").path("items").get(0);
                assertEquals("orders", item.path("originTable").asText());
                assertEquals("ING", item.path("fullSyncStatus").asText());
            } finally {
                mongoTemplate.remove(Query.query(Criteria.where("tags.taskId").is(taskIdHex)), MeasurementEntity.COLLECTION_NAME);
            }
        }
    }

    @Test
    @DisplayName("TM-12.2-L2-03 (Seed TM-09-18): 上报 SNAPSHOT FINISH (begin/end) 后重启上报 SNAPSHOT SKIP 保留非零全量耗时")
    void shouldRetainNonZeroFullSyncDurationWhenRestartReportsSnapshotSkip() throws Exception {
        seed.forceBuildProfile("DAAS");
        MultiTenantAuthFixture.Identity admin = auth.admin("tm122-l2-milestone-" + System.nanoTime());
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("ms-src"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), admin.user());
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("ms-tgt"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), admin.user());
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("ms-task"), TaskDto.STATUS_RUNNING, srcConn, tgtConn, List.of("orders"), admin.user());

        String agentId = "agent-tm122-milestone-" + System.nanoTime();
        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, admin.user().getExternalUserId())) {
            assertFalse(engine.isClosed());

            long beginTs = 1_739_000_000_000L;
            long endTs = beginTs + 45_000L;
            String where = URLEncoder.encode("{\"_id\":\"" + taskId.toHexString() + "\"}", StandardCharsets.UTF_8);

            // 1) 首轮全量完成：上报 SNAPSHOT FINISH 并带 begin/end
            String finishBody = MAPPER.writeValueAsString(Map.of(
                    "$set", Map.of(
                            "attrs.milestone", Map.of(
                                    "SNAPSHOT", Map.of(
                                            "code", "SNAPSHOT",
                                            "status", "FINISH",
                                            "begin", beginTs,
                                            "end", endTs,
                                            "totals", 100L,
                                            "progress", 100L)))));
            HttpResponse<String> finishResp = httpPostJson(
                    "/api/Task/update?where=" + where, finishBody, agentBearerHeaders(admin.accessToken()));
            assertEquals(200, finishResp.statusCode(), "上报 SNAPSHOT FINISH 失败: " + finishResp.body());

            // 2) 模拟无重置重启进入 CDC：上报 SNAPSHOT SKIP 且保留原 begin/end
            String skipBody = MAPPER.writeValueAsString(Map.of(
                    "$set", Map.of(
                            "attrs.milestone", Map.of(
                                    "SNAPSHOT", Map.of(
                                            "code", "SNAPSHOT",
                                            "status", "SKIP",
                                            "begin", beginTs,
                                            "end", endTs,
                                            "totals", 100L,
                                            "progress", 100L),
                                    "CDC", Map.of(
                                            "code", "CDC",
                                            "status", "RUNNING",
                                            "begin", endTs + 1_000L)))));
            HttpResponse<String> skipResp = httpPostJson(
                    "/api/Task/update?where=" + where, skipBody, agentBearerHeaders(admin.accessToken()));
            assertEquals(200, skipResp.statusCode(), "上报 SNAPSHOT SKIP 失败: " + skipResp.body());

            // 3) 通过真实 GET /api/Task/{id} 验证 TM 保留了非零全量耗时 (end - begin == 45000ms)
            HttpResponse<String> detailResp = httpGet(
                    "/api/Task/" + taskId.toHexString(), admin.bearerHeaders());
            assertEquals(200, detailResp.statusCode(), "GET /api/Task/{id} 失败: " + detailResp.body());
            JsonNode detailJson = MAPPER.readTree(detailResp.body());
            assertEquals("ok", detailJson.path("code").asText());
            JsonNode snapshotMilestone = detailJson.path("data").path("attrs").path("milestone").path("SNAPSHOT");
            assertEquals("SKIP", snapshotMilestone.path("status").asText());
            long persistedBegin = snapshotMilestone.path("begin").asLong();
            long persistedEnd = snapshotMilestone.path("end").asLong();
            assertEquals(beginTs, persistedBegin);
            assertEquals(endTs, persistedEnd);
            assertTrue(persistedEnd - persistedBegin == 45_000L,
                    "无重置重启上报 SNAPSHOT=SKIP 后 TM 必须保留原始非零全量耗时 (45000ms)");
        }
    }

    @Test
    @DisplayName("TM-12.2-L2-04 (Seed TM-09-07): 增量任务上报 nodeCurrentEventTimestamp/currentEventTimestamp 在详情与 query/v2 实时暴露且 error 后保留")
    void shouldExposeNodeAndTaskCurrentEventTimestampInTaskDetailAndQueryV2() throws Exception {
        seed.forceBuildProfile("DAAS");
        MultiTenantAuthFixture.Identity admin = auth.admin("tm122-l2-eventts-" + System.nanoTime());
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("ev-src"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), admin.user());
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("ev-tgt"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), admin.user());
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("ev-task"), TaskDto.STATUS_RUNNING, srcConn, tgtConn, List.of("orders"), admin.user());
        String taskIdHex = taskId.toHexString();

        String agentId = "agent-tm122-eventts-" + System.nanoTime();
        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, admin.user().getExternalUserId())) {
            assertFalse(engine.isClosed());

            long eventTs = 1_739_555_666_000L;
            String nodeId = "node-target-cdc-1";
            String where = URLEncoder.encode("{\"_id\":\"" + taskIdHex + "\"}", StandardCharsets.UTF_8);

            // 1) 上报增量节点与任务事件时间戳（并确保 attrs 存在以通过 query/v2 回填路径）
            String updatePayload = MAPPER.writeValueAsString(Map.of(
                    "$set", Map.of(
                            "currentEventTimestamp", eventTs,
                            "nodeCurrentEventTimestamp", Map.of(nodeId, eventTs),
                            "attrs.milestone", Map.of("SNAPSHOT", Map.of("progress", 1L)))));
            HttpResponse<String> updateResp = httpPostJson(
                    "/api/Task/update?where=" + where, updatePayload, agentBearerHeaders(admin.accessToken()));
            assertEquals(200, updateResp.statusCode(), "上报事件时间戳失败: " + updateResp.body());

            // 2) 验证 GET /api/Task/{id} 实时暴露
            HttpResponse<String> detailResp = httpGet("/api/Task/" + taskIdHex, admin.bearerHeaders());
            assertEquals(200, detailResp.statusCode());
            JsonNode detailData = MAPPER.readTree(detailResp.body()).path("data");
            assertEquals(eventTs, detailData.path("currentEventTimestamp").asLong());
            assertEquals(eventTs, detailData.path("nodeCurrentEventTimestamp").path(nodeId).asLong());

            // 3) 验证任务切为 error 状态后仍保留 nodeCurrentEventTimestamp，且 POST /api/measurement/query/v2 可回填暴露
            HttpResponse<String> errResp = httpPostJson(
                    "/api/Task/update?where=" + where,
                    "{\"$set\":{\"status\":\"error\"}}",
                    agentBearerHeaders(admin.accessToken()));
            assertEquals(200, errResp.statusCode());

            long now = System.currentTimeMillis();
            String queryPayload = MAPPER.writeValueAsString(Map.of(
                    "startAt", now - 300_000L,
                    "endAt", now + 300_000L,
                    "samples", Map.of(
                            "nodeData", Map.of(
                                    "type", "instant",
                                    "tags", Map.of(
                                            MetricCons.Tags.F_TYPE, MetricCons.SampleType.NODE.code(),
                                            MetricCons.Tags.F_TASK_ID, taskIdHex,
                                            MetricCons.Tags.F_NODE_ID, nodeId),
                                    "fields", List.of(MetricCons.SS.VS.F_CURR_EVENT_TS)))));
            HttpResponse<String> queryResp = httpPostJson(
                    "/api/measurement/query/v2", queryPayload, admin.bearerHeaders());
            assertEquals(200, queryResp.statusCode(), "query/v2 回填查询失败: " + queryResp.body());
            JsonNode nodeSamples = MAPPER.readTree(queryResp.body()).path("data").path("samples").path("nodeData");
            assertTrue(nodeSamples.isArray() && nodeSamples.size() == 1,
                    "任务 error 后 query/v2 仍应通过 Task.nodeCurrentEventTimestamp 回填暴露节点增量时间戳");
            assertEquals(eventTs, nodeSamples.get(0).path(MetricCons.SS.VS.F_CURR_EVENT_TS).asLong());
        }
    }
}
