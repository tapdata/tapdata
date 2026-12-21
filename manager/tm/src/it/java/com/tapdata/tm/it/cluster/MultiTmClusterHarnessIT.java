package com.tapdata.tm.it.cluster;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.it.harness.MinimalEngineClient;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.MultiTmClusterHarness;
import io.tapdata.testsupport.RequiresMongo;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Date;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 真实双节点 Active-Active TM 集群底座硬化验收（零假绿）：
 * <ol>
 *   <li>TM-A 与 TM-B 独立子 JVM 共享同一真实 MongoDB 副本集；</li>
 *   <li>通过 TM-A {@code /api/users/login} 真实签发新 Token（断言异于预埋 Token），持新 Token 直调 TM-B 鉴权通过；</li>
 *   <li>验证跨节点一致性断言、{@code DrsScheduleLock} 真实过期时间注入（不删锁文档）与 {@code TcpResetProxy} 断连注入；</li>
 *   <li>保持 Engine WS 活体连接 TM-A 状态下强杀 TM-A，真实捕获 WS 断开事件后再重连 TM-B 恢复心跳与指令链路。</li>
 * </ol>
 */
@RequiresMongo
class MultiTmClusterHarnessIT {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    @DisplayName("双 TM 零假绿验收：TM-A 新签发 Token 跨节点鉴权 + 活体强杀 WS 断连切主 TM-B + 锁过期注入与代理断网")
    void shouldVerifyIssuedTokenCrossNodeLiveFailoverAndHaPrimitives() throws Exception {
        try (MultiTmClusterHarness cluster = MultiTmClusterHarness.startTwoNodes()) {
            assertTrue(cluster.nodeA().isAlive());
            assertTrue(cluster.nodeB().isAlive());

            // 1. 跨节点健康一致性断言
            Integer healthCode = cluster.assertConsistentAcrossNodes(
                    node -> node.httpGet("/health", Map.of()).statusCode(), Duration.ofSeconds(10));
            assertEquals(200, healthCode);

            // 2. 通过 TM-A 真实登录并解析新签发的 AccessToken（严禁复复用 fixture 预埋 Token）
            String tenantId = "ha-" + new ObjectId().toHexString().substring(16);
            MultiTenantAuthFixture.Identity admin = cluster.auth().admin(tenantId);

            HttpResponse<String> loginOnA = cluster.nodeA().httpPostJson("/api/users/login", admin.loginPayloadJson(), Map.of());
            assertEquals(200, loginOnA.statusCode(), "TM-A 登录 HTTP 状态应为 200: " + loginOnA.body());
            JsonNode loginJson = MAPPER.readTree(loginOnA.body());
            assertEquals("ok", loginJson.path("code").asText(), "TM-A 登录业务码应为 ok: " + loginOnA.body());
            String issuedToken = loginJson.path("data").path("id").asText();
            assertNotNull(issuedToken);
            assertFalse(issuedToken.isBlank(), "TM-A 登录必须返回真实 AccessToken: " + loginOnA.body());
            assertNotEquals(admin.accessToken(), issuedToken,
                    "必须使用 TM-A 真实新签发的 Token，禁止复用预埋 Token 造成假绿");

            // 3. 携带 TM-A 新签发 Token 直调 TM-B 验证跨节点共享会话生效
            Map<String, String> issuedBearer = Map.of("Authorization", "Bearer " + issuedToken);
            HttpResponse<String> queryOnB = cluster.nodeB().httpGet("/api/Task", issuedBearer);
            assertEquals(200, queryOnB.statusCode());
            assertEquals("ok", MAPPER.readTree(queryOnB.body()).path("code").asText(),
                    "TM-B 应认可 TM-A 新签发并落共享 Mongo 的会话 Token: " + queryOnB.body());

            // 4. 验证 DrsScheduleLock 真实过期时间注入原语（保留文档、仅推进 lockUntil 到过去时间，绝不删文档）
            String testLockName = "it_ha_expired_lock_" + tenantId;
            cluster.seedExpiredScheduleLock(testLockName, "tm-a-dead", Duration.ofSeconds(20));
            Document lockDoc = cluster.findScheduleLock(testLockName);
            assertNotNull(lockDoc, "过期锁文档必须存在且未被删除");
            assertEquals("tm-a-dead", lockDoc.getString("lockedBy"));
            Date lockUntil = lockDoc.getDate("lockUntil");
            assertNotNull(lockUntil);
            assertTrue(lockUntil.before(new Date()), "lockUntil 应早于当前时间模拟真实自然过期");

            // 5. 活体持有 Engine WS 连 TM-A，不预先关闭直接强杀 TM-A，验证真实断连事件并自动切连 TM-B
            String agentId = "it-ha-agent-" + new ObjectId().toHexString().substring(18);
            MinimalEngineClient wsOnA = cluster.nodeA().connectEngineWs(agentId, issuedToken);
            try {
                wsOnA.sendText("{\"type\":\"ping\",\"data\":{\"pingId\":\"ping-on-a\",\"pingType\":\"WEBSOCKET_HEALTH\"}}");
                assertNotNull(wsOnA.awaitMessage(m -> m.contains("ping-on-a"), Duration.ofSeconds(10)));

                // 保持 wsOnA 在线直接强杀 TM-A
                cluster.nodeA().killForcibly();
                assertFalse(cluster.nodeA().isAlive());
                String closeReason = wsOnA.awaitClosed(Duration.ofSeconds(15));
                assertNotNull(closeReason);
                assertTrue(wsOnA.isClosed(), "强杀 TM-A 后活体 WS 必须感知真实断连");
            } finally {
                wsOnA.close();
            }

            // 6. TM-B 持续健康并接管同一 agentId 的新 WS 连接，且挂载 TcpResetProxy 实测可控断网感知
            assertTrue(cluster.nodeB().isAlive());
            assertEquals(200, cluster.nodeB().httpGet("/health", Map.of()).statusCode());
            try (MultiTmClusterHarness.ProxiedEngineWs proxiedOnB = cluster.nodeB().connectEngineWsViaProxy(agentId, issuedToken)) {
                proxiedOnB.client().sendText("{\"type\":\"ping\",\"data\":{\"pingId\":\"ping-on-b\",\"pingType\":\"WEBSOCKET_HEALTH\"}}");
                assertNotNull(proxiedOnB.client().awaitMessage(m -> m.contains("ping-on-b"), Duration.ofSeconds(10)));

                proxiedOnB.network().disconnect();
                proxiedOnB.client().awaitClosed(Duration.ofSeconds(10));
                assertTrue(proxiedOnB.client().isClosed(), "TcpResetProxy 断连后代理 WS 必须感知断开");
            }
        }
    }
}
