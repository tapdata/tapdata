package com.tapdata.tm.proxyprocess;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.cluster.dto.RawServerInfo;
import com.tapdata.tm.cluster.dto.RawServerStateDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.proxyprocess.constant.AgentProcessStatus;
import com.tapdata.tm.proxyprocess.constant.AgentProcessType;
import com.tapdata.tm.proxyprocess.entity.AgentProcessEntity;
import com.tapdata.tm.proxyprocess.repository.AgentProcessRepository;
import com.tapdata.tm.proxyprocess.service.ProxyProcessCommandService;
import com.tapdata.tm.proxyprocess.service.auth.AgentAccessTokenIssuer;
import com.tapdata.tm.proxyprocess.service.auth.AgentTokenValidator;
import com.tapdata.tm.proxyprocess.service.impl.OracleLogParserAgentProcessProjectionService;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static com.tapdata.tm.ws.Stage8ATm05Support.COLL_AGENT_PROCESS;
import static com.tapdata.tm.ws.Stage8ATm05Support.COLL_RAW_SERVER_STATE;
import static com.tapdata.tm.ws.Stage8ATm05Support.COLL_REGISTERED_CLIENT;
import static com.tapdata.tm.ws.Stage8ATm05Support.browserHeaders;
import static com.tapdata.tm.ws.Stage8ATm05Support.cleanupAgentProcessByAgentId;
import static com.tapdata.tm.ws.Stage8ATm05Support.encodeQueryParam;
import static com.tapdata.tm.ws.Stage8ATm05Support.findAllByFilter;
import static com.tapdata.tm.ws.Stage8ATm05Support.parseJson;
import static com.tapdata.tm.ws.Stage8ATm05Support.seedRawServerState;
import static com.tapdata.tm.ws.Stage8ATm05Support.seedRegisteredClient;
import static com.tapdata.tm.ws.Stage8ATm05Support.toJson;
import static org.junit.jupiter.api.Assertions.*;

@Tag("tm-l1")
@DisplayName("TM-05.6 AgentProcess 凭证管控、状态计算与 Oracle Log Parser 校验 L1 IT")
class AgentProcessAndOracleParserMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private com.tapdata.tm.cluster.controller.ClusterStateController clusterStateController;

    @Autowired
    private AgentProcessRepository agentProcessRepository;

    @Autowired
    private AgentTokenValidator agentTokenValidator;

    @Autowired
    private AgentAccessTokenIssuer agentAccessTokenIssuer;

    @Autowired
    private ProxyProcessCommandService commandService;

    @Autowired
    private OracleLogParserAgentProcessProjectionService projectionService;

    private final List<String> cleanupAgentIds = new ArrayList<>();
    private final List<String> cleanupServiceIds = new ArrayList<>();

    @AfterEach
    void cleanupProxyProcess() {
        for (String aid : cleanupAgentIds) {
            cleanupAgentProcessByAgentId(mongoTemplate, aid);
        }
        cleanupAgentIds.clear();
        for (String sid : cleanupServiceIds) {
            mongoTemplate.getCollection(COLL_RAW_SERVER_STATE).deleteMany(new Document("serviceId", sid));
            cleanupAgentProcessByAgentId(mongoTemplate, sid);
        }
        cleanupServiceIds.clear();
    }

    private String uniqueAgent(String tag) {
        String id = "ap-s8a-" + tag + "-" + System.nanoTime();
        cleanupAgentIds.add(id);
        return id;
    }

    private String registerAgent(String tok, String agentId, String agentType, int port, long startTime,
                                 String clientId, String clientSecret) {
        Map<String, Object> body = new java.util.LinkedHashMap<>();
        body.put("agentName", "name-" + agentId);
        body.put("agentId", agentId);
        body.put("agentType", agentType);
        body.put("advertiseIp", "127.0.0.1");
        body.put("advertisePort", port);
        body.put("startTime", startTime);
        if (clientId != null) body.put("clientId", clientId);
        if (clientSecret != null) body.put("clientSecret", clientSecret);
        JsonNode resp = parseJson(httpPostJson("/api/agent-process/register", toJson(body), browserHeaders(tok)).body());
        assertEquals("ok", resp.path("code").asText(), resp.toString());
        return resp.path("data").path("proxyProcessId").asText();
    }

    @Test
    @DisplayName("TM-05.6-01 Agent 进程注册按 (agentId, agentType) 隔离、同进程保态与新 startTime 清零")
    void shouldIsolateByAgentIdAndTypeAndResetOnNewStartTime() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05601-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String agentId = uniqueAgent("01");
        long t1 = System.currentTimeMillis();

        String pidA = registerAgent(tok, agentId, "TypeA", 8080, t1, null, null);
        String pidB = registerAgent(tok, agentId, "TypeB", 8081, t1, null, null);
        assertNotEquals(pidA, pidB);

        // 上报 RUNNING
        JsonNode st = parseJson(httpPostJson("/api/agent-process/status", toJson(Map.of(
                "agentId", agentId, "startTime", t1, "pid", 1001, "status", "running", "cpuUsage", 15.0, "memoryUsage", 30.0
        )), browserHeaders(tok)).body());
        assertEquals("ok", st.path("code").asText(), st.toString());

        // 同 startTime 重注册保态
        registerAgent(tok, agentId, "TypeA", 8080, t1, null, null);
        Document docSame = mongoTemplate.getCollection(COLL_AGENT_PROCESS).find(new Document("_id", new ObjectId(pidA))).first();
        assertEquals("RUNNING", docSame.getString("status"));
        assertEquals(1001, com.tapdata.tm.ws.Stage8ATm05Support.asInt(docSame, "pid"));

        // 新 startTime 重注册清零
        registerAgent(tok, agentId, "TypeA", 8080, t1 + 1000L, null, null);
        Document docNew = mongoTemplate.getCollection(COLL_AGENT_PROCESS).find(new Document("_id", new ObjectId(pidA))).first();
        assertNull(docNew.getString("status"));
        assertNull(docNew.getInteger("pid"));

        // 端口越界拒收
        JsonNode badPort = parseJson(httpPostJson("/api/agent-process/register", toJson(Map.of(
                "agentName", "bad", "agentId", uniqueAgent("01-bad"), "agentType", "TypeA",
                "advertiseIp", "127.0.0.1", "advertisePort", 70000, "startTime", t1
        )), browserHeaders(tok)).body());
        assertNotEquals("ok", badPort.path("code").asText());
    }

    @Test
    @DisplayName("TM-05.6-02 Agent 凭证校验、AES-GCM 密文+SHA256 哈希落库与拒收记录 FAILED")
    void shouldStoreGcmCipherAndHashAndMarkFailedOnConflict() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05602-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String agentId = uniqueAgent("02");
        String clientId = new ObjectId().toHexString();
        String secret = "StrongSecretValue123456!";
        long t1 = System.currentTimeMillis();

        String pid = registerAgent(tok, agentId, AgentProcessType.DB2_FOR_Z_CDC_READER.getValue(), 9001, t1, clientId, secret);
        Document saved = mongoTemplate.getCollection(COLL_AGENT_PROCESS).find(new Document("_id", new ObjectId(pid))).first();
        assertNotNull(saved.getString("clientSecretHash"));
        assertTrue(saved.getString("clientSecretCipher").startsWith("gcm:"));
        assertFalse(saved.toJson().contains(secret), "Mongo 文档严禁落明文 clientSecret");

        // 仅传 clientId 拒收并记录 FAILED
        String partialAgent = uniqueAgent("02-part");
        String partialPid = registerAgent(tok, partialAgent, AgentProcessType.DB2_FOR_Z_CDC_READER.getValue(), 9002, t1, null, null);
        JsonNode partialResp = parseJson(httpPostJson("/api/agent-process/register", toJson(Map.of(
                "agentName", "p", "agentId", partialAgent, "agentType", AgentProcessType.DB2_FOR_Z_CDC_READER.getValue(),
                "advertiseIp", "127.0.0.1", "advertisePort", 9002, "startTime", t1, "clientId", new ObjectId().toHexString()
        )), browserHeaders(tok)).body());
        assertNotEquals("ok", partialResp.path("code").asText());
        Document failedDoc = mongoTemplate.getCollection(COLL_AGENT_PROCESS).find(new Document("_id", new ObjectId(partialPid))).first();
        assertEquals(AgentProcessStatus.FAILED, failedDoc.getString("status"));
        assertNotNull(failedDoc.getString("errorReason"));

        // clientId 冲突拒收
        String conflictAgent = uniqueAgent("02-dup");
        JsonNode dupResp = parseJson(httpPostJson("/api/agent-process/register", toJson(Map.of(
                "agentName", "d", "agentId", conflictAgent, "agentType", AgentProcessType.DB2_FOR_Z_CDC_READER.getValue(),
                "advertiseIp", "127.0.0.1", "advertisePort", 9003, "startTime", t1,
                "clientId", clientId, "clientSecret", secret
        )), browserHeaders(tok)).body());
        assertNotEquals("ok", dupResp.path("code").asText());
    }

    @Test
    @DisplayName("TM-05.6-03 Agent 状态上报按 (agentId, startTime) 匹配、乱序时间纠偏与 effectiveStatus")
    void shouldMatchStartTimeCorrectClockSkewAndComputeEffectiveStatus() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05603-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String agentId = uniqueAgent("03");
        long t1 = System.currentTimeMillis();
        String pid = registerAgent(tok, agentId, "StatusTest", 9010, t1, null, null);

        // 旧 startTime 拒收
        JsonNode staleStart = parseJson(httpPostJson("/api/agent-process/status", toJson(Map.of(
                "agentId", agentId, "startTime", t1 - 5000L, "pid", 12, "status", "RUNNING"
        )), browserHeaders(tok)).body());
        assertNotEquals("ok", staleStart.path("code").asText());

        // 非法状态拒收
        JsonNode badStatus = parseJson(httpPostJson("/api/agent-process/status", toJson(Map.of(
                "agentId", agentId, "startTime", t1, "pid", 12, "status", "BOGUS"
        )), browserHeaders(tok)).body());
        assertNotEquals("ok", badStatus.path("code").asText());

        // 正常上报后回退时间上报自动纠偏为当前时间
        long later = System.currentTimeMillis() + 10_000L;
        httpPostJson("/api/agent-process/status", toJson(Map.of(
                "agentId", agentId, "startTime", t1, "pid", 12, "status", "running", "statusReportTime", later
        )), browserHeaders(tok));
        long beforeBack = System.currentTimeMillis();
        httpPostJson("/api/agent-process/status", toJson(Map.of(
                "agentId", agentId, "startTime", t1, "pid", 12, "status", "running", "statusReportTime", t1 - 10_000L
        )), browserHeaders(tok));
        Document afterSkew = mongoTemplate.getCollection(COLL_AGENT_PROCESS).find(new Document("_id", new ObjectId(pid))).first();
        assertTrue(afterSkew.getLong("statusReportTime") >= beforeBack, "回退时间戳应自动纠偏为当前时间");

        // 超时 > 5min 判 OFFLINE
        seed.backdateEpochMillis(COLL_AGENT_PROCESS, new ObjectId(pid), "statusReportTime", java.time.Duration.ofMinutes(6));
        JsonNode list = parseJson(httpGet("/api/agent-process?proxyProcessId=" + pid, browserHeaders(tok)).body());
        assertEquals(AgentProcessStatus.OFFLINE, list.path("data").path("items").get(0).path("status").asText());
    }

    @Test
    @DisplayName("TM-05.6-04 代理进程列表多维过滤排序分页与 types 去重有序")
    void shouldFilterSortPaginateAgentProcessesAndListDistinctTypes() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05604-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String a1 = uniqueAgent("04-1");
        String a2 = uniqueAgent("04-2");
        long t1 = System.currentTimeMillis();
        String pid1 = registerAgent(tok, a1, "ZetaType-" + t1, 9020, t1, null, null);
        registerAgent(tok, a2, "AlphaType-" + t1, 9021, t1, null, null);

        // 非法 ObjectId 返空页
        JsonNode invalid = parseJson(httpGet("/api/agent-process?proxyProcessId=not-hex", browserHeaders(tok)).body());
        assertEquals(0, invalid.path("data").path("total").asInt());

        // 大写 hex 仍命中
        JsonNode upper = parseJson(httpGet("/api/agent-process?proxyProcessId=" + pid1.toUpperCase(), browserHeaders(tok)).body());
        assertEquals(1, upper.path("data").path("total").asInt());

        // 大页码安全分页
        JsonNode bigPage = parseJson(httpGet("/api/agent-process?page=999999&pageSize=10000", browserHeaders(tok)).body());
        assertEquals("ok", bigPage.path("code").asText());
        assertTrue(bigPage.path("data").path("items").isEmpty());

        // 非法 sortOrder / sortBy 拒收
        assertNotEquals("ok", parseJson(httpGet("/api/agent-process?sortOrder=SIDEWAYS", browserHeaders(tok)).body()).path("code").asText());
        assertNotEquals("ok", parseJson(httpGet("/api/agent-process?sortBy=badField", browserHeaders(tok)).body()).path("code").asText());

        // /types 去重有序
        JsonNode types = parseJson(httpGet("/api/agent-process/types", browserHeaders(tok)).body()).path("data");
        List<String> typeList = new ArrayList<>();
        types.forEach(n -> typeList.add(n.asText()));
        assertTrue(typeList.indexOf("AlphaType-" + t1) < typeList.indexOf("ZetaType-" + t1));
    }

    @Test
    @DisplayName("TM-05.6-05 client-secret 显式解密鉴权受控、篡改拦截与列表静默降级")
    void shouldProtectRevealClientSecretAndDegradeQuietlyInList() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05605-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String agentId = uniqueAgent("05");
        String clientId = new ObjectId().toHexString();
        String secret = "RevealableSecretValue999!";
        String pid = registerAgent(tok, agentId, "RevealType", 9030, System.currentTimeMillis(), clientId, secret);

        // 未登录拦截
        HttpResponse<String> unauth = httpGet("/api/agent-process/" + pid + "/client-secret", Map.of("Accept-Language", "en-US"));
        assertNotEquals(200, unauth.statusCode());

        // 授权正常还原
        JsonNode revealed = parseJson(httpGet("/api/agent-process/" + pid + "/client-secret", browserHeaders(tok)).body());
        assertEquals(secret, revealed.path("data").path("clientSecret").asText());

        // 篡改密文后单点报错、列表降级为 null
        mongoTemplate.getCollection(COLL_AGENT_PROCESS).updateOne(
                new Document("_id", new ObjectId(pid)),
                new Document("$set", new Document("clientSecretCipher", "gcm:dGFtcGVyZWQtY2lwaGVydGV4dC0xMjM0NTY3OA=="))
        );
        JsonNode tamperedSingle = parseJson(httpGet("/api/agent-process/" + pid + "/client-secret", browserHeaders(tok)).body());
        assertNotEquals("ok", tamperedSingle.path("code").asText());

        JsonNode list = parseJson(httpGet("/api/agent-process?proxyProcessId=" + pid, browserHeaders(tok)).body());
        assertEquals("ok", list.path("code").asText());
        JsonNode secretNode = list.path("data").path("items").get(0).path("clientSecret");
        assertTrue(secretNode.isNull() || secretNode.isMissingNode(), list.toString());
    }

    @Test
    @DisplayName("TM-05.6-06 删除代理进程登记并精准清理遗留 'AgentProcess ' 前缀 OAuth 客户端")
    void shouldDeleteAgentProcessAndCleanupOnlyLegacyOAuthClient() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05606-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String agentId = uniqueAgent("06");
        String clientId = new ObjectId().toHexString();
        String pid = registerAgent(tok, agentId, "DelType", 9040, System.currentTimeMillis(), clientId, "SecretForDelete123456!");

        seedRegisteredClient(seed, mongoTemplate, clientId, "AgentProcess " + clientId);
        seedRegisteredClient(seed, mongoTemplate, clientId, "NormalApiServerClient");

        JsonNode del = parseJson(httpRequest("DELETE", "/api/agent-process/" + pid, null, browserHeaders(tok)).body());
        assertEquals("ok", del.path("code").asText());
        assertNull(mongoTemplate.getCollection(COLL_AGENT_PROCESS).find(new Document("_id", new ObjectId(pid))).first());

        List<Document> left = findAllByFilter(mongoTemplate, COLL_REGISTERED_CLIENT, new Document("clientId", clientId));
        assertEquals(1, left.size());
        assertEquals("NormalApiServerClient", left.get(0).getString("clientName"));

        assertNotEquals("ok", parseJson(httpRequest("DELETE", "/api/agent-process/bad-id", null, browserHeaders(tok)).body()).path("code").asText());
        assertNotEquals("ok", parseJson(httpRequest("DELETE", "/api/agent-process/" + new ObjectId().toHexString(), null, browserHeaders(tok)).body()).path("code").asText());
    }

    @Test
    @DisplayName("TM-05.6-07 AgentTokenValidator 入站校验与 AgentAccessTokenIssuer 缓存/失效刷新")
    void shouldValidateInboundTokenAndCacheOutboundMachineToken() {
        UserDetail owner = seed.seedRegularUser("ext-s8a-05607-" + System.nanoTime());
        String token = seed.seedAccessToken(owner, 600L);

        assertEquals(new ObjectId(owner.getUserId()), agentTokenValidator.authenticate("Bearer " + token));
        assertEquals(new ObjectId(owner.getUserId()), agentTokenValidator.authenticate(token));
        assertNull(agentTokenValidator.authenticate("Bearer missing-token"));
        assertNull(agentTokenValidator.authenticate(" "));

        AgentProcessEntity entity = new AgentProcessEntity();
        entity.setId(new ObjectId());
        entity.setAgentId(uniqueAgent("07"));
        entity.setUserId(owner.getUserId());

        String first = agentAccessTokenIssuer.tokenFor(entity);
        String second = agentAccessTokenIssuer.tokenFor(entity);
        assertEquals(first, second, "TTL 裕度内应复用缓存 Token");
        seed.track(com.tapdata.tm.it.harness.TmTestData.COLL_ACCESS_TOKEN, first);

        agentAccessTokenIssuer.invalidate(entity);
        String third = agentAccessTokenIssuer.tokenFor(entity);
        assertNotEquals(first, third, "invalidate 后应签发新 Token");
        seed.track(com.tapdata.tm.it.harness.TmTestData.COLL_ACCESS_TOKEN, third);

        AgentProcessEntity badOwner = new AgentProcessEntity();
        badOwner.setAgentId("no-owner");
        assertThrows(IllegalStateException.class, () -> agentAccessTokenIssuer.tokenFor(badOwner));
    }

    @Test
    @DisplayName("TM-05.6-08 ProxyProcessCommandService 前置守卫（非 RUNNING/无凭证/SSRF/禁 PATCH）")
    void shouldGuardCommandAgainstOfflineNoCredentialSsrfAndPatch() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05608-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String agentId = uniqueAgent("08");
        long t1 = System.currentTimeMillis();
        String pid = registerAgent(tok, agentId, "CmdGuard", 9050, t1, null, null);

        // 非 RUNNING
        assertThrows(IllegalStateException.class, () -> commandService.execute(pid, "http", Map.of("method", "GET", "path", "/ok")));

        // 上报 RUNNING，但无凭证
        httpPostJson("/api/agent-process/status", toJson(Map.of("agentId", agentId, "startTime", t1, "pid", 99, "status", "RUNNING")), browserHeaders(tok));
        assertThrows(IllegalStateException.class, () -> commandService.execute(pid, "http", Map.of("method", "GET", "path", "/ok")));

        // SSRF 路径与禁用 PATCH（先补合法凭证）
        registerAgent(tok, agentId, "CmdGuard", 9050, t1, new ObjectId().toHexString(), "CommandGuardSecret12345!");
        assertThrows(IllegalArgumentException.class, () -> commandService.execute(pid, "http", Map.of("method", "GET", "path", "//evil.com")));
        assertThrows(IllegalArgumentException.class, () -> commandService.execute(pid, "http", Map.of("method", "GET", "path", "http://evil.com/a")));
        assertThrows(IllegalArgumentException.class, () -> commandService.execute(pid, "http", Map.of("method", "GET", "path", "/a?b=1")));
        assertThrows(IllegalArgumentException.class, () -> commandService.execute(pid, "http", Map.of("method", "PATCH", "path", "/a")));
    }

    @Test
    @DisplayName("TM-05.6-09 Oracle Log Parser 报告向 AgentProcess 投影状态映射、防旧覆写与跨类型防撞")
    void shouldProjectOracleLogParserReportsWithStateMappingAndGuards() {
        String serviceId = "olp-s8a-05609-" + System.nanoTime();
        cleanupServiceIds.add(serviceId);
        Date tNew = new Date();
        Date tOld = new Date(tNew.getTime() - 60_000L);

        RawServerStateDto s1 = new RawServerStateDto();
        s1.setServiceId(serviceId);
        s1.setServiceIP("127.0.0.1");
        s1.setServicePort(8088);
        s1.setTimestamp(tNew);
        s1.setReportedData(new RawServerInfo(10L, null, null, null, "sleep", null, "n1"));
        projectionService.handleReport(s1);

        AgentProcessEntity projected = agentProcessRepository.findByAgentIdAndAgentType(serviceId, AgentProcessType.ORACLE_LOG_PARSER.getValue()).orElseThrow();
        assertEquals(AgentProcessStatus.RUNNING, projected.getStatus());
        Document rawDoc = mongoTemplate.getCollection(com.tapdata.tm.ws.Stage8ATm05Support.COLL_AGENT_PROCESS)
                .find(new Document("agentId", serviceId).append("agentType", AgentProcessType.ORACLE_LOG_PARSER.getValue())).first();
        assertEquals("oracleLogParserAgentProcess", rawDoc.getString("_class"));

        // 旧时间戳不覆写
        RawServerStateDto stale = new RawServerStateDto();
        stale.setServiceId(serviceId);
        stale.setServiceIP("127.0.0.1");
        stale.setServicePort(8088);
        stale.setTimestamp(tOld);
        stale.setReportedData(new RawServerInfo(null, null, null, null, "notExists", null, null));
        projectionService.handleReport(stale);
        assertEquals(AgentProcessStatus.RUNNING,
                agentProcessRepository.findByAgentIdAndAgentType(serviceId, AgentProcessType.ORACLE_LOG_PARSER.getValue()).orElseThrow().getStatus());

        // notExists -> OFFLINE, error -> FAILED
        RawServerStateDto offline = new RawServerStateDto();
        offline.setServiceId(serviceId);
        offline.setServiceIP("127.0.0.1");
        offline.setServicePort(8088);
        offline.setTimestamp(new Date(tNew.getTime() + 1000L));
        offline.setReportedData(new RawServerInfo(null, null, null, null, "notExists", null, "n1"));
        projectionService.handleReport(offline);
        assertEquals(AgentProcessStatus.OFFLINE,
                agentProcessRepository.findByAgentIdAndAgentType(serviceId, AgentProcessType.ORACLE_LOG_PARSER.getValue()).orElseThrow().getStatus());

        RawServerStateDto err = new RawServerStateDto();
        err.setServiceId(serviceId);
        err.setServiceIP("127.0.0.1");
        err.setServicePort(8088);
        err.setTimestamp(new Date(tNew.getTime() + 2000L));
        err.setReportedData(new RawServerInfo(null, null, null, null, "error", "boom", "n1"));
        projectionService.handleReport(err);
        assertEquals(AgentProcessStatus.FAILED,
                agentProcessRepository.findByAgentIdAndAgentType(serviceId, AgentProcessType.ORACLE_LOG_PARSER.getValue()).orElseThrow().getStatus());

        // 同 agentId 已被非 OracleLogParser 占用时防覆盖（若底层存在 agentId 唯一索引捕 DuplicateKeyException 跳过；否则互不覆盖）
        String otherId = "olp-s8a-05609-occ-" + System.nanoTime();
        cleanupServiceIds.add(otherId);
        AgentProcessEntity existing = new AgentProcessEntity();
        existing.setAgentId(otherId);
        existing.setAgentType(AgentProcessType.DB2_FOR_Z_CDC_READER.getValue());
        existing.setAgentName("reader-owner");
        existing.setStatus(AgentProcessStatus.RUNNING);
        agentProcessRepository.saveAgentProcess(existing);
        RawServerStateDto conflict = new RawServerStateDto();
        conflict.setServiceId(otherId);
        conflict.setServiceIP("127.0.0.1");
        conflict.setServicePort(8089);
        conflict.setTimestamp(new Date());
        conflict.setReportedData(new RawServerInfo(1L, null, null, null, "sleep", null, "olp"));
        projectionService.handleReport(conflict);
        AgentProcessEntity kept = agentProcessRepository.findByAgentIdAndAgentType(otherId, AgentProcessType.DB2_FOR_Z_CDC_READER.getValue()).orElseThrow();
        assertEquals("reader-owner", kept.getAgentName());
        assertEquals(AgentProcessStatus.RUNNING, kept.getStatus());
    }

    @Test
    @DisplayName("TM-05.6-10 Oracle Log Parser 权限控制、参数校验与 DELETE 软删行为核实")
    void shouldEnforceOracleParserRbacAndSoftDeleteRawServerState() {
        seed.forceBuildProfile("DAAS");
        UserDetail noPerm = seed.seedRegularUser("ext-s8a-05610-n-" + System.nanoTime());
        UserDetail viewer = seed.seedRegularUser("ext-s8a-05610-v-" + System.nanoTime());
        UserDetail admin = seed.seedAdminUser("ext-s8a-05610-a-" + System.nanoTime());
        seed.seedUserPermissions(viewer, DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT);
        String noTok = seed.seedAccessToken(noPerm);
        String viewTok = seed.seedAccessToken(viewer);
        String adminTok = seed.seedAccessToken(admin);

        com.tapdata.tm.ws.Stage8ATm05Support.withPermissionService(clusterStateController,
                com.tapdata.tm.ws.Stage8ATm05Support.roleAwarePermissionService(mongoTemplate), () -> {
                    assertEquals("NotAuthorized", parseJson(httpGet("/api/clusterStates/oracle-log-parser/sn?serverId=x", browserHeaders(noTok)).body()).path("code").asText());
                    assertEquals("NotAuthorized", parseJson(httpRequest("DELETE", "/api/clusterStates/oracle-log-parser?serverId=x", null, browserHeaders(noTok)).body()).path("code").asText());
                    // 仅持查看权限：写接口启停/改配置/升 SN 均拒收
                    assertEquals("NotAuthorized", parseJson(httpPostJson("/api/clusterStates/oracle-log-parser?serverId=x&command=start", "", browserHeaders(viewTok)).body()).path("code").asText());
                    assertEquals("NotAuthorized", parseJson(httpPostJson("/api/clusterStates/oracle-log-parser/update-config?serverId=x", "{}", browserHeaders(viewTok)).body()).path("code").asText());
                    assertEquals("NotAuthorized", parseJson(httpPostMultipart("/api/clusterStates/oracle-log-parser/upgrade-sn?serverId=x",
                            "file", "sn.txt", "abc".getBytes(), "text/plain", Map.of(), browserHeaders(viewTok)).body()).path("code").asText());
                });

        // 空 serverId 与缺 IP/Port 无效节点
        assertEquals("oracle.log.parser.server.id.empty",
                parseJson(httpGet("/api/clusterStates/oracle-log-parser/sn?serverId=", browserHeaders(adminTok)).body()).path("code").asText());
        String noIpSid = "olp-s8a-05610-noip-" + System.nanoTime();
        cleanupServiceIds.add(noIpSid);
        seedRawServerState(seed, mongoTemplate, noIpSid, "OracleLogParser", null, null, "sleep", new Date(), false);
        assertEquals("oracle.log.parser.unable.invalid.server",
                parseJson(httpGet("/api/clusterStates/oracle-log-parser/sn?serverId=" + encodeQueryParam(noIpSid), browserHeaders(adminTok)).body()).path("code").asText());

        String serviceId = "olp-s8a-05610-" + System.nanoTime();
        cleanupServiceIds.add(serviceId);
        ObjectId rawId = seedRawServerState(seed, mongoTemplate, serviceId, "OracleLogParser", "127.0.0.1", 8999, "sleep", new Date(), false);

        JsonNode delResp = parseJson(httpRequest("DELETE", "/api/clusterStates/oracle-log-parser?serverId=" + encodeQueryParam(serviceId),
                null, browserHeaders(adminTok)).body());
        assertEquals("ok", delResp.path("code").asText());
        // 实查源码 RawServerStateService#deleteAll(L90) 为软删（set delete=true），并非物理删除
        Document docAfter = mongoTemplate.getCollection(COLL_RAW_SERVER_STATE).find(new Document("_id", rawId)).first();
        assertNotNull(docAfter);
        assertEquals(true, docAfter.getBoolean("delete"));
    }
}
