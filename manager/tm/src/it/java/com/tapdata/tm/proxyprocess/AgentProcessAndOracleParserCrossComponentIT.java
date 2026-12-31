package com.tapdata.tm.proxyprocess;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.proxyprocess.constant.AgentProcessType;
import com.tapdata.tm.proxyprocess.entity.AgentProcessEntity;
import com.tapdata.tm.proxyprocess.repository.AgentProcessRepository;
import com.tapdata.tm.proxyprocess.service.auth.AgentAccessTokenIssuer;
import com.tapdata.tm.proxyprocess.service.impl.OracleLogParserAgentProcessProjectionService;
import io.tapdata.testsupport.stub.InProcessHttpMockServer;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static com.tapdata.tm.ws.Stage8ATm05Support.COLL_AGENT_PROCESS;
import static com.tapdata.tm.ws.Stage8ATm05Support.COLL_RAW_SERVER_STATE;
import static com.tapdata.tm.ws.Stage8ATm05Support.browserHeaders;
import static com.tapdata.tm.ws.Stage8ATm05Support.cleanupAgentProcessByAgentId;
import static com.tapdata.tm.ws.Stage8ATm05Support.parseJson;
import static com.tapdata.tm.ws.Stage8ATm05Support.seedRawServerState;
import static com.tapdata.tm.ws.Stage8ATm05Support.toJson;
import static org.junit.jupiter.api.Assertions.*;

@Tag("tm-l2")
@DisplayName("TM-05.6 代理进程 HTTP 指令转发与 Oracle Log Parser 远程运维 L2 IT")
class AgentProcessAndOracleParserCrossComponentIT extends AbstractTmIntegrationTest {

    @Autowired
    private AgentProcessRepository agentProcessRepository;

    @Autowired
    private AgentAccessTokenIssuer agentAccessTokenIssuer;

    @Autowired
    private OracleLogParserAgentProcessProjectionService projectionService;

    private final List<String> cleanupAgentIds = new ArrayList<>();
    private final List<String> cleanupServiceIds = new ArrayList<>();
    private final List<ObjectId> cleanupUserOids = new ArrayList<>();

    @AfterEach
    void cleanupAll() {
        for (String aid : cleanupAgentIds) {
            cleanupAgentProcessByAgentId(mongoTemplate, aid);
        }
        cleanupAgentIds.clear();
        for (String sid : cleanupServiceIds) {
            mongoTemplate.getCollection(COLL_RAW_SERVER_STATE).deleteMany(new Document("serviceId", sid));
            cleanupAgentProcessByAgentId(mongoTemplate, sid);
        }
        cleanupServiceIds.clear();
        for (ObjectId uid : cleanupUserOids) {
            mongoTemplate.getCollection(com.tapdata.tm.it.harness.TmTestData.COLL_ACCESS_TOKEN)
                    .deleteMany(new Document("userId", uid));
        }
        cleanupUserOids.clear();
    }

    private String registerRunningReader(UserDetail owner, String tok, String agentId, int port) {
        cleanupUserOids.add(new ObjectId(owner.getUserId()));
        cleanupAgentIds.add(agentId);
        long t1 = System.currentTimeMillis();
        JsonNode reg = parseJson(httpPostJson("/api/agent-process/register", toJson(Map.of(
                "agentName", "reader-" + agentId,
                "agentId", agentId,
                "agentType", AgentProcessType.DB2_FOR_Z_CDC_READER.getValue(),
                "advertiseIp", "127.0.0.1",
                "advertisePort", port,
                "startTime", t1,
                "clientId", new ObjectId().toHexString(),
                "clientSecret", "ReaderMockSecret123456!"
        )), browserHeaders(tok)).body());
        assertEquals("ok", reg.path("code").asText(), reg.toString());
        String pid = reg.path("data").path("proxyProcessId").asText();
        JsonNode st = parseJson(httpPostJson("/api/agent-process/status", toJson(Map.of(
                "agentId", agentId, "startTime", t1, "pid", 4321, "status", "RUNNING"
        )), browserHeaders(tok)).body());
        assertEquals("ok", st.path("code").asText(), st.toString());
        return pid;
    }

    @Test
    @DisplayName("TM-05.6-11 同步转发指令至 RUNNING 代理进程（自动携 Bearer Token 与 query/body）")
    void shouldForwardCommandWithBearerTokenToMockAgent() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05611-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);

        try (InProcessHttpMockServer mock = InProcessHttpMockServer.startHttp()) {
            mock.whenPost("/reader/echo", InProcessHttpMockServer.ResponseSpec.withHeaders(
                    200, "{\"echo\":\"ok\"}", Map.of("X-Mock-Agent", "yes")));
            String pid = registerRunningReader(admin, tok, "ap-s8a-05611-" + System.nanoTime(), mock.port());

            JsonNode resp = parseJson(httpPostJson("/api/agent-process/command", toJson(Map.of(
                    "proxyProcessId", pid,
                    "type", "http",
                    "value", Map.of(
                            "method", "POST",
                            "path", "/reader/echo",
                            "query", Map.of("k", "v1"),
                            "body", Map.of("hello", "world")
                    )
            )), browserHeaders(tok)).body());
            assertEquals("ok", resp.path("code").asText(), resp.toString());
            assertEquals(200, resp.path("data").path("statusCode").asInt());
            assertEquals("{\"echo\":\"ok\"}", resp.path("data").path("body").asText());
            JsonNode headersNode = resp.path("data").path("headers");
            String mockHeaderVal = null;
            var it = headersNode.fields();
            while (it.hasNext()) {
                var e = it.next();
                if ("X-Mock-Agent".equalsIgnoreCase(e.getKey()) && e.getValue().isArray() && !e.getValue().isEmpty()) {
                    mockHeaderVal = e.getValue().get(0).asText();
                    break;
                }
            }
            assertEquals("yes", mockHeaderVal, headersNode.toString());

            var recorded = mock.awaitRequest(r -> "/reader/echo".equals(r.path()), Duration.ofSeconds(5));
            assertTrue(recorded.firstHeader("Authorization").startsWith("Bearer "));
            assertTrue(recorded.rawQuery().contains("k=v1"));
            assertTrue(recorded.body().contains("world"));
        }
    }

    @Test
    @DisplayName("TM-05.6-12 上游 4xx/5xx 原样透传与令牌 invalidate 后重新签发")
    void shouldPassThroughUpstreamErrorsAndReissueTokenAfterInvalidate() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05612-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);

        try (InProcessHttpMockServer mock = InProcessHttpMockServer.startHttp()) {
            mock.whenGet("/reader/err",
                    InProcessHttpMockServer.ResponseSpec.json(401, "{\"err\":\"expired\"}"),
                    InProcessHttpMockServer.ResponseSpec.json(500, "{\"err\":\"boom\"}"));
            String pid = registerRunningReader(admin, tok, "ap-s8a-05612-" + System.nanoTime(), mock.port());

            JsonNode r401 = parseJson(httpPostJson("/api/agent-process/command", toJson(Map.of(
                    "proxyProcessId", pid, "type", "http", "value", Map.of("method", "GET", "path", "/reader/err")
            )), browserHeaders(tok)).body());
            assertEquals(401, r401.path("data").path("statusCode").asInt());
            assertTrue(r401.path("data").path("body").asText().contains("expired"));
            String tok1 = mock.requestsForPath("/reader/err").get(0).firstHeader("Authorization");

            AgentProcessEntity entity = agentProcessRepository.findById(new ObjectId(pid)).orElseThrow();
            agentAccessTokenIssuer.invalidate(entity);

            JsonNode r500 = parseJson(httpPostJson("/api/agent-process/command", toJson(Map.of(
                    "proxyProcessId", pid, "type", "http", "value", Map.of("method", "GET", "path", "/reader/err")
            )), browserHeaders(tok)).body());
            assertEquals(500, r500.path("data").path("statusCode").asInt());
            String tok2 = mock.requestsForPath("/reader/err").get(1).firstHeader("Authorization");
            assertNotEquals(tok1, tok2, "invalidate 后二次转发应携全新签发的 Bearer Token");
        }
    }

    @Test
    @DisplayName("TM-05.6-13 Oracle Log Parser 远程 start/stop/restart 指令下发与非法指令拦截")
    void shouldForwardOracleParserLifecycleCommands() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05613-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String sid = "olp-s8a-05613-" + System.nanoTime();
        cleanupServiceIds.add(sid);

        try (InProcessHttpMockServer mock = InProcessHttpMockServer.startHttp()) {
            mock.whenPost("/api/oracle-log-parser/start", InProcessHttpMockServer.ResponseSpec.json(200, "{\"status\":\"ok\",\"message\":\"started\"}"));
            mock.whenPost("/api/oracle-log-parser/stop", InProcessHttpMockServer.ResponseSpec.json(200, "{\"status\":\"ok\",\"message\":\"stopped\"}"));
            mock.whenPost("/api/oracle-log-parser/restart", InProcessHttpMockServer.ResponseSpec.json(200, "{\"status\":\"ok\",\"message\":\"restarted\"}"));
            seedRawServerState(seed, mongoTemplate, sid, "OracleLogParser", "127.0.0.1", mock.port(), "sleep", new Date(), false);

            for (String cmd : List.of("start", "stop", "restart")) {
                JsonNode res = parseJson(httpPostJson("/api/clusterStates/oracle-log-parser?serverId=" + sid + "&command=" + cmd,
                        "", browserHeaders(tok)).body());
                assertEquals("ok", res.path("code").asText(), res.toString());
            }
            assertEquals(1, mock.requestsForPath("/api/oracle-log-parser/start").size());
            assertEquals(1, mock.requestsForPath("/api/oracle-log-parser/stop").size());
            assertEquals(1, mock.requestsForPath("/api/oracle-log-parser/restart").size());

            int beforeInvalid = mock.requests().size();
            JsonNode bad = parseJson(httpPostJson("/api/clusterStates/oracle-log-parser?serverId=" + sid + "&command=bad",
                    "", browserHeaders(tok)).body());
            assertEquals("oracle.log.parser.unable.invalid.command", bad.path("code").asText());
            assertEquals(beforeInvalid, mock.requests().size());
        }

        // 远端不可达 -> command.failed
        String downSid = "olp-s8a-05613-down-" + System.nanoTime();
        cleanupServiceIds.add(downSid);
        seedRawServerState(seed, mongoTemplate, downSid, "OracleLogParser", "127.0.0.1", 1, "sleep", new Date(), false);
        assertEquals("oracle.log.parser.command.failed",
                parseJson(httpPostJson("/api/clusterStates/oracle-log-parser?serverId=" + downSid + "&command=start",
                        "", browserHeaders(tok)).body()).path("code").asText());
    }

    @Test
    @DisplayName("TM-05.6-14 Oracle Log Parser 远程配置更新组装转发与空配置拦截")
    void shouldForwardOracleParserConfigUpdateAndRejectEmptyConfig() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05614-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String sid = "olp-s8a-05614-" + System.nanoTime();
        cleanupServiceIds.add(sid);

        try (InProcessHttpMockServer mock = InProcessHttpMockServer.startHttp()) {
            mock.whenPost("/api/oracle-log-parser/config", InProcessHttpMockServer.ResponseSpec.json(200, "{\"status\":\"ok\"}"));
            seedRawServerState(seed, mongoTemplate, sid, "OracleLogParser", "127.0.0.1", mock.port(), "sleep", new Date(), false);

            JsonNode ok = parseJson(httpPostJson("/api/clusterStates/oracle-log-parser/update-config?serverId=" + sid,
                    toJson(Map.of("oracleUrl", "jdbc:oracle:thin:@//127.0.0.1:1521/ORCL")), browserHeaders(tok)).body());
            assertEquals("ok", ok.path("code").asText(), ok.toString());
            JsonNode sentBody = parseJson(mock.requestsForPath("/api/oracle-log-parser/config").get(0).body());
            assertEquals(sid, sentBody.path("service_id").asText());
            assertEquals("s", sentBody.path("flag").asText());
            assertTrue(sentBody.has("oracle_url"));
            assertFalse(sentBody.has("map_table"));

            JsonNode empty = parseJson(httpPostJson("/api/clusterStates/oracle-log-parser/update-config?serverId=" + sid,
                    "{}", browserHeaders(tok)).body());
            assertEquals("oracle.log.parser.update.config.cannot.be.empty", empty.path("code").asText());
            assertEquals(1, mock.requestsForPath("/api/oracle-log-parser/config").size());
        }
        String downSid = "olp-s8a-05614-down-" + System.nanoTime();
        cleanupServiceIds.add(downSid);
        seedRawServerState(seed, mongoTemplate, downSid, "OracleLogParser", "127.0.0.1", 1, "sleep", new Date(), false);
        assertEquals("oracle.log.parser.update.config.failed",
                parseJson(httpPostJson("/api/clusterStates/oracle-log-parser/update-config?serverId=" + downSid,
                        toJson(Map.of("oracleUrl", "jdbc:oracle:thin:@//127.0.0.1:1521/ORCL")), browserHeaders(tok)).body()).path("code").asText());
    }

    @Test
    @DisplayName("TM-05.6-15 Oracle Log Parser SN 文本上传升级与远端查询闭环")
    void shouldUpgradeAndQueryOracleParserLicenseSn() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05615-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String sid = "olp-s8a-05615-" + System.nanoTime();
        cleanupServiceIds.add(sid);

        try (InProcessHttpMockServer mock = InProcessHttpMockServer.startHttp()) {
            mock.whenPost("/api/oracle-log-parser/license-update",
                    InProcessHttpMockServer.ResponseSpec.json(200, "{\"status\":\"ok\",\"message\":\"updated\"}"));
            mock.whenGet("/api/oracle-log-parser/license",
                    InProcessHttpMockServer.ResponseSpec.json(200, "{\"status\":\"ok\",\"message\":\"valid\",\"data\":{\"license_key\":\"LIC-123\"}}"));
            seedRawServerState(seed, mongoTemplate, sid, "OracleLogParser", "127.0.0.1", mock.port(), "sleep", new Date(), false);

            JsonNode up = parseJson(httpPostMultipart("/api/clusterStates/oracle-log-parser/upgrade-sn?serverId=" + sid,
                    "file", "license.txt", "AUTH-CODE-XYZ".getBytes(), "text/plain", Map.of(), browserHeaders(tok)).body());
            assertEquals("ok", up.path("code").asText(), up.toString());
            assertEquals("AUTH-CODE-XYZ", parseJson(mock.requestsForPath("/api/oracle-log-parser/license-update").get(0).body())
                    .path("AuthorizationCode").asText());

            JsonNode sn = parseJson(httpGet("/api/clusterStates/oracle-log-parser/sn?serverId=" + sid, browserHeaders(tok)).body());
            assertEquals("ok", sn.path("code").asText(), sn.toString());
            assertEquals("valid", sn.path("data").path("message").asText());
        }
        String downSid = "olp-s8a-05615-down-" + System.nanoTime();
        cleanupServiceIds.add(downSid);
        seedRawServerState(seed, mongoTemplate, downSid, "OracleLogParser", "127.0.0.1", 1, "sleep", new Date(), false);
        assertEquals("oracle.log.parser.update.sn.failed",
                parseJson(httpPostMultipart("/api/clusterStates/oracle-log-parser/upgrade-sn?serverId=" + downSid,
                        "file", "license.txt", "AUTH-CODE-XYZ".getBytes(), "text/plain", Map.of(), browserHeaders(tok)).body()).path("code").asText());
        assertEquals("oracle.log.parser.find.sn.failed",
                parseJson(httpGet("/api/clusterStates/oracle-log-parser/sn?serverId=" + downSid, browserHeaders(tok)).body()).path("code").asText());
    }

    @Test
    @DisplayName("TM-05.6-16 Oracle Log Parser 节点清理与 AgentProcess 投影删除联动一致性")
    void shouldRemoveProjectionAfterOracleParserNodeCleanup() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05616-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String sid = "olp-s8a-05616-" + System.nanoTime();
        cleanupServiceIds.add(sid);
        seedRawServerState(seed, mongoTemplate, sid, "OracleLogParser", "127.0.0.1", 9123, "sleep", new Date(), false);

        projectionService.refreshService(sid);
        JsonNode listBefore = parseJson(httpGet("/api/agent-process?agentType=OracleLogParser", browserHeaders(tok)).body());
        assertTrue(listBefore.toString().contains(sid), listBefore.toString());

        JsonNode del = parseJson(httpRequest("DELETE", "/api/clusterStates/oracle-log-parser?serverId=" + sid,
                null, browserHeaders(tok)).body());
        assertEquals("ok", del.path("code").asText());
        projectionService.refreshService(sid);

        assertEquals(0L, mongoTemplate.getCollection(COLL_AGENT_PROCESS).countDocuments(new Document("agentId", sid)));
        JsonNode afterCmd = parseJson(httpPostJson("/api/clusterStates/oracle-log-parser?serverId=" + sid + "&command=start",
                "", browserHeaders(tok)).body());
        assertEquals("oracle.log.parser.unable.find.server", afterCmd.path("code").asText());
    }
}
