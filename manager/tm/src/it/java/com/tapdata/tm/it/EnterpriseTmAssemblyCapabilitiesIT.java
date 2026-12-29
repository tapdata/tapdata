package com.tapdata.tm.it;

import com.tapdata.tm.alarm.service.AlarmService;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.inspect.dto.InspectDto;
import com.tapdata.tm.inspect.service.InspectService;
import com.tapdata.tm.inspect.service.InspectTaskService;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MinimalEngineClient;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.permissions.service.DataPermissionService;
import com.tapdata.tm.webhook.server.WebHookService;
import io.tapdata.testsupport.InProcessWebhookServer;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 整机企业版 {@code TMApplication}（{@code -Penterprise} 装配 {@code tm-enterprise}）L2 底座能力基线验证：
 * <ol>
 *   <li>验证企业 {@code @Primary} Service 与 {@code TaskInspectController} 在完整 Spring Boot 上下文中真实生效；</li>
 *   <li>验证真实 HTTP + {@code AuthFilter} + 企业 {@code TaskInspectController} + {@code DataPermissionHelperImpl} 端到端正反例；</li>
 *   <li>验证企业 {@code InspectTaskServiceImpl#startInspectTask} 落库并经真实 {@code /ws/agent} 派发 {@code data_inspect} 到 {@link MinimalEngineClient}；</li>
 *   <li>验证开源 {@code WebHookController} → 企业 {@code WebHookServiceImpl} → 真实 {@code WebHookHttpUtil} → {@link InProcessWebhookServer}
 *       经完整 Tomcat HTTP + RBAC {@code ModuleAccess} 权限校验（含无权拒绝 + 500 重试恢复）。</li>
 * </ol>
 *
 * <p>仅依赖 {@code tm-api} 公共接口，确保默认 {@code -Poss} 零编译影响并在未启用 {@code -Penterprise} 时显式跳过。</p>
 */
@Tag("tm-enterprise-l2")
@EnabledIf(
        value = "com.tapdata.tm.it.harness.AbstractTmIntegrationTest#isEnterpriseRuntime",
        disabledReason = "EnterpriseTmAssemblyCapabilitiesIT 需要在 -Penterprise 下运行以加载 tm-enterprise"
)
@DisplayName("企业版整机 TMApplication (-Penterprise) L2 底座能力基线")
class EnterpriseTmAssemblyCapabilitiesIT extends AbstractTmIntegrationTest {

    @Autowired
    private AlarmService alarmService;

    @Autowired
    private InspectService inspectService;

    @Autowired
    private InspectTaskService inspectTaskService;

    @Autowired
    private WebHookService<?> webHookService;

    @Autowired
    private DataPermissionService dataPermissionService;

    @BeforeEach
    void requireEnterpriseProfile() {
        seed.forceBuildProfile("DAAS");
    }

    @Test
    @DisplayName("企业 Bean @Primary 真实接管：Alarm/Inspect/WebHook/DataPermission 与 TaskInspectController 全部来自 tm-enterprise")
    void shouldWireEnterprisePrimaryBeansAndControllers() {
        assertTrue(isFromEnterpriseJar(alarmService.getClass()),
                "AlarmService 应由 tm-enterprise 实现接管，实际: " + alarmService.getClass().getName());
        assertTrue(isFromEnterpriseJar(inspectService.getClass()),
                "InspectService 应由 tm-enterprise 实现接管，实际: " + inspectService.getClass().getName());
        assertTrue(isFromEnterpriseJar(inspectTaskService.getClass()),
                "InspectTaskService 应由 tm-enterprise 实现接管，实际: " + inspectTaskService.getClass().getName());
        assertTrue(isFromEnterpriseJar(webHookService.getClass()),
                "WebHookService 应由 tm-enterprise 实现接管，实际: " + webHookService.getClass().getName());
        assertTrue(isFromEnterpriseJar(dataPermissionService.getClass()),
                "DataPermissionService 应由 tm-enterprise 实现接管，实际: " + dataPermissionService.getClass().getName());

        Object taskInspectController = webApplicationContext.getBean("taskInspectController");
        assertNotNull(taskInspectController);
        assertTrue(isFromEnterpriseJar(taskInspectController.getClass()),
                "TaskInspectController 应挂载自 tm-enterprise，实际: " + taskInspectController.getClass().getName());
    }

    @Test
    @DisplayName("整机真实 HTTP + AuthFilter + 企业 TaskInspectController + DataPermissionHelperImpl 正反例")
    void shouldServeTaskInspectViaRealHttpAuthFilterAndEnterpriseDataPermission() {
        UserDetail creator = seed.seedRegularUser("ext-ent-ti-creator-" + System.nanoTime());
        String creatorToken = seed.seedAccessToken(creator);
        UserDetail outsider = seed.seedRegularUser("ext-ent-ti-outsider-" + System.nanoTime());
        String outsiderToken = seed.seedAccessToken(outsider);

        ObjectId taskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("ent-ti-task"))
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("status", TaskDto.STATUS_EDIT)
                .append("is_deleted", false)
                .append("user_id", creator.getUserId())
                .append("customId", creator.getCustomerId())
                .append("permissions", List.of()));

        String body = """
                {
                  "enable": true,
                  "mode": "INTELLIGENT",
                  "queueCapacity": 128,
                  "checkNoPkTable": true
                }
                """;

        // 1. 未携带 Token 应被 AuthFilter 拦截
        HttpResponse<String> unauth = httpPutJson("/api/task-inspect/" + taskId.toHexString(), body, Map.of());
        assertNotEquals(200, unauth.statusCode(), "未认证请求不应通过 AuthFilter: " + unauth.body());

        // 2. 创建人携带有效 Bearer Token 写入真实 MongoDB 并回读一致
        HttpResponse<String> putResp = httpPutJson(
                "/api/task-inspect/" + taskId.toHexString(), body, bearerHeaders(creatorToken));
        assertEquals(200, putResp.statusCode(), "创建人 PUT /api/task-inspect 应成功: " + putResp.body());
        assertTrue(putResp.body().contains("\"code\":\"ok\""), "预期返回 ok: " + putResp.body());
        assertTrue(putResp.body().contains("\"queueCapacity\":128"), "返回配置应包含 queueCapacity=128: " + putResp.body());

        Document stored = seed.findDocById(TmTestData.COLL_TASK_INSPECT, taskId);
        assertNotNull(stored, "TaskInspect 必须落库真实 MongoDB");
        assertEquals(true, stored.getBoolean("enable"));
        assertEquals(128, stored.getInteger("queueCapacity"));

        HttpResponse<String> getResp = httpGet(
                "/api/task-inspect/" + taskId.toHexString(), bearerHeaders(creatorToken));
        assertEquals(200, getResp.statusCode(), "创建人 GET /api/task-inspect 应成功: " + getResp.body());
        assertTrue(getResp.body().contains("\"mode\":\"INTELLIGENT\""), "回读模式应一致: " + getResp.body());

        // 3. 反例：非创建人无数据权限访问应被企业 DataPermissionHelperImpl 拒绝
        HttpResponse<String> deniedResp = httpGet(
                "/api/task-inspect/" + taskId.toHexString(), bearerHeaders(outsiderToken));
        assertTrue(deniedResp.statusCode() != 200 || !deniedResp.body().contains("\"code\":\"ok\""),
                "无权限用户不应通过企业数据权限校验: status=" + deniedResp.statusCode() + ", body=" + deniedResp.body());
    }

    @Test
    @DisplayName("整机跨组件 L2：企业 InspectTaskServiceImpl 落库审计 runId 并经真 /ws/agent 推送 data_inspect 至引擎")
    void shouldDispatchEnterpriseInspectTaskToMinimalEngineClientOverRealWebSocket() {
        String extUserId = "ext-ent-inspect-ws-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        String agentId = "agent-ent-inspect-" + System.nanoTime();
        seed.seedOnlineWorker(agentId, admin);

        ObjectId inspectId = new ObjectId();
        String inspectName = seed.uniqueName("ent-inspect-ws");
        mongoTemplate.getCollection(TmTestData.COLL_INSPECT).insertOne(new Document("_id", inspectId)
                .append("name", inspectName)
                .append("mode", "manual")
                .append("inspectMethod", "row_count")
                .append("status", "scheduling")
                .append("is_deleted", false)
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId())
                .append("createAt", new Date())
                .append("last_updated", new Date()));
        seed.track(TmTestData.COLL_INSPECT, inspectId);

        InspectDto inspectDto = new InspectDto();
        inspectDto.setId(inspectId);
        inspectDto.setName(inspectName);
        inspectDto.setMode("manual");
        inspectDto.setInspectMethod("row_count");
        inspectDto.setStatus("scheduling");

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, extUserId)) {
            inspectTaskService.startInspectTask(inspectDto, agentId);

            String wsPayload = engine.awaitMessage(
                    msg -> msg.contains("data_inspect") && msg.contains(inspectId.toHexString()),
                    Duration.ofSeconds(15)
            );
            assertTrue(wsPayload.contains("data_inspect"), "引擎应经真实 WS 收到 data_inspect 指令: " + wsPayload);
            assertTrue(wsPayload.contains(inspectName), "WS 载荷应携带校验任务名: " + wsPayload);

            Document updated = seed.findDocById(TmTestData.COLL_INSPECT, inspectId);
            assertNotNull(updated);
            assertNotNull(updated.getString("auditRunOperationId"),
                    "企业 InspectTaskServiceImpl 必须在派发前落库 auditRunOperationId");
        }
    }

    @Test
    @DisplayName("整机真实 HTTP Webhook：RBAC 拦截无权用户 + 授权用户 create/ping 经 500 自动重试直达 InProcessWebhookServer")
    @SuppressWarnings("unchecked")
    void shouldExecuteWebhookCreateAndPingAgainstInProcessWebhookServerViaRealHttp() {
        UserDetail noPermUser = seed.seedRegularUser("ext-ent-wh-noperm-" + System.nanoTime());
        String noPermToken = seed.seedAccessToken(noPermUser);

        UserDetail allowedUser = seed.seedRegularUser("ext-ent-wh-allow-" + System.nanoTime());
        seed.seedUserPermissions(allowedUser, "v2_alarm_settings_menu");
        String allowedToken = seed.seedAccessToken(allowedUser);

        try (InProcessWebhookServer webhookServer = InProcessWebhookServer.start()) {
            webhookServer.enqueueResponse(500, "{\"err\":\"first-try-500\"}");
            webhookServer.setDefaultResponse(200, "{\"ok\":true}", Duration.ZERO);

            String hookUrl = webhookServer.url("/enterprise-assembly-ping");
            String createBody = """
                    {
                      "hookName": "%s",
                      "url": "%s",
                      "open": true,
                      "customHttpHeaders": "X-Enterprise-L2: assembly-ok",
                      "hookTypes": ["TASK_STATUS_ERROR"]
                    }
                    """.formatted(seed.uniqueName("ent-wh"), hookUrl);

            // 1. 反例：无 v2_alarm_settings_menu 权限点用户应被真实 ModuleAccess 拒绝
            HttpResponse<String> denied = httpPostJson("/api/webhook/create", createBody, bearerHeaders(noPermToken));
            assertTrue(denied.body().contains("NotAuthorized") || denied.statusCode() != 200,
                    "无告警配置权限点用户应被拦截: status=" + denied.statusCode() + ", body=" + denied.body());

            // 2. 正例：拥有真实 RoleMapping 权限点的用户创建 Webhook 并 ping，触发企业 WebHookHttpUtil 500 重试 -> 200
            HttpResponse<String> createdResp = httpPostJson(
                    "/api/webhook/create", createBody, bearerHeaders(allowedToken));
            assertEquals(200, createdResp.statusCode(), "授权用户创建 Webhook 应成功: " + createdResp.body());
            assertTrue(createdResp.body().contains("\"code\":\"ok\""), createdResp.body());

            Map<String, Object> createdMap = JsonUtil.parseJsonUseJackson(createdResp.body(), Map.class);
            Map<String, Object> createdData = (Map<String, Object>) createdMap.get("data");
            String hookId = String.valueOf(createdData.get("id"));
            assertNotNull(hookId);

            String pingBody = """
                    {
                      "id": "%s",
                      "url": "%s",
                      "customHttpHeaders": "X-Enterprise-L2: assembly-ok"
                    }
                    """.formatted(hookId, hookUrl);
            HttpResponse<String> pingResp = httpPostJson("/api/webhook/ping", pingBody, bearerHeaders(allowedToken));
            assertEquals(200, pingResp.statusCode(), "Webhook ping 应经重试成功: " + pingResp.body());
            assertTrue(pingResp.body().contains("\"code\":\"ok\""), pingResp.body());
            assertTrue(pingResp.body().contains("\"status\":\"SUCCEED\""), pingResp.body());

            assertEquals(2, webhookServer.requests().size(), "应真实发出 2 次 POST（首次 500 + 第 2 次重试 200）");
            assertEquals("assembly-ok", webhookServer.requests().get(1).firstHeader("X-Enterprise-L2"));

            Document storedHook = seed.findDocById(TmTestData.COLL_WEBHOOK_INFO, new ObjectId(hookId));
            assertNotNull(storedHook);
            assertEquals("SUCCEED", storedHook.getString("pingResult"));
        }
    }
}
