package com.tapdata.tm.it;

import com.tapdata.tm.Settings.dto.MailAccountDto;
import com.tapdata.tm.Settings.dto.TestResponseDto;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.websocket.v1.MessageInfoV1;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MinimalClusterClient;
import com.tapdata.tm.it.harness.MinimalEngineClient;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.schedule.TaskRestartSchedule;
import com.tapdata.tm.utils.MailUtils;
import io.tapdata.testsupport.InProcessSmtpServer;
import io.tapdata.testsupport.LogCapture;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Stage A1 底座能力实测回归（同时覆盖 TM-03-11 / TM-03-14 / TM-06-01 基础与进程内 SMTP / LogCapture）。
 */
@Tag("tm-l2")
@DisplayName("TM 底座能力 L2 实测（真实 HTTP 鉴权 / WS 双向 RPC / Cluster 验签 / 进程内 SMTP & Logback）")
class TmHarnessCapabilitiesIT extends AbstractTmIntegrationTest {

    @Autowired
    private SettingsService settingsService;

    @Autowired
    private TaskRestartSchedule taskRestartSchedule;

    @Test
    @DisplayName("真实 HTTP 链路：Authorization Bearer 鉴权放行与无凭据拒绝")
    void shouldAuthenticateRealHttpViaBearerAndRejectUnauthenticated() {
        UserDetail admin = seed.seedAdminUser("ext-http-" + System.nanoTime());
        String token = seed.seedAccessToken(admin);

        HttpResponse<String> unauth = httpGet("/api/Task", Map.of("Accept-Language", "en-US"));
        assertNotEquals(200, unauth.statusCode(), "未携带凭据访问受保护接口不应返回 200: " + unauth.body());

        HttpResponse<String> authed = httpGet("/api/Task", bearerHeaders(token));
        assertEquals(200, authed.statusCode(), "携带有效 Bearer Token 应通过完整 AuthFilter 链路: " + authed.body());
        assertTrue(authed.body().contains("\"code\":\"ok\""), "预期返回 ok 响应: " + authed.body());
    }

    @Test
    @DisplayName("WS MessageInfoV1 双向 RPC：@AllowRemoteCall 正常往返 & 无注解方法拦截")
    void shouldDispatchAllowRemoteCallAndRejectUnannotatedMethod() {
        String extUserId = "ext-rpc-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        String agentId = "agent-rpc-" + System.nanoTime();
        seed.seedOnlineWorker(agentId, admin);

        try (MinimalEngineClient client = MinimalEngineClient.connect(localPort, agentId, extUserId)) {
            // 1. 合法 @AllowRemoteCall 方法正常往返
            MessageInfoV1 okResp = client.callV1(
                    "dataFlowServiceImpl",
                    "pingRunningDataFlow",
                    "{\"ids\":\"task-1\"}",
                    Duration.ofSeconds(10)
            );
            assertNotNull(okResp);
            assertEquals(MessageInfoV1.RETURN_TYPE, okResp.getType());
            assertTrue(okResp.getBody().contains("\"code\":\"ok\""), "合法 @AllowRemoteCall 应返回 ok: " + okResp.getBody());

            // 2. 非 @AllowRemoteCall 方法应被安全拦截返回 NotAllowRemoteCall
            MessageInfoV1 rejected = client.callV1(
                    "settingsServiceImpl",
                    "isCloud",
                    "{}",
                    Duration.ofSeconds(10)
            );
            assertNotNull(rejected);
            assertTrue(rejected.getBody().contains("NotAllowRemoteCall"),
                    "未标注 @AllowRemoteCall 方法应被拒绝: " + rejected.getBody());
        }
    }

    @Test
    @DisplayName("/ws/cluster/ MD5 签名校验：非法签名/过期拒收，有效 statusInfo 更新 ClusterState")
    void shouldVerifyClusterWsSignatureAndUpdateClusterState() {
        String uuid = "cluster-uuid-" + System.nanoTime();
        long now = System.currentTimeMillis();

        try (MinimalClusterClient cluster = MinimalClusterClient.connect(localPort)) {
            // 1. 篡改签名拒绝
            cluster.sendRaw("{\"type\":\"statusInfo\",\"timestamp\":" + now + ",\"sign\":\"bad-sign\"}");
            String badResp = cluster.awaitMessageSince(0, m -> m.contains("Check sign failed"), Duration.ofSeconds(5));
            assertTrue(badResp.contains("Check sign failed"));

            // 2. 过期超过 10 分钟拒绝（只等待索引 >= afterBadSign 的新消息，避免误命中第 1 步历史记录）
            int afterBadSign = cluster.receivedMessages().size();
            Map<String, Object> expired = new LinkedHashMap<>();
            expired.put("data", Map.of("systemInfo", Map.of("uuid", uuid)));
            cluster.sendSigned("statusInfo", now - 11 * 60_000L, expired);
            String expiredResp = cluster.awaitMessageSince(afterBadSign, m -> m.contains("Check sign failed"), Duration.ofSeconds(5));
            assertTrue(expiredResp.contains("Check sign failed"));
            assertTrue(cluster.receivedMessages().size() > afterBadSign, "过期时间戳应独立触发一条新的拒收响应");

            // 3. 合法签名 statusInfo 落库 ClusterState
            Map<String, Object> sysInfo = new LinkedHashMap<>();
            sysInfo.put("uuid", uuid);
            sysInfo.put("process_id", "proc-" + uuid);
            sysInfo.put("hostname", "it-cluster-host");
            sysInfo.put("ip", "127.0.0.1");
            sysInfo.put("time", now);
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("reportInterval", 10000);
            data.put("systemInfo", sysInfo);
            data.put("engine", Map.of("status", "running", "process_id", "proc-" + uuid));

            cluster.sendSigned("statusInfo", now, Map.of("data", data));

            awaitUntil(Duration.ofSeconds(10),
                    () -> seed.findClusterStateByUuid(uuid) != null,
                    "ClusterState 应通过合法 /ws/cluster/ statusInfo 落库");
            Document saved = seed.findClusterStateByUuid(uuid);
            assertNotNull(saved);
            seed.track(com.tapdata.tm.it.harness.TmTestData.COLL_CLUSTER_STATE, saved.get("_id"));
        }
    }

    @Test
    @DisplayName("进程内 SMTP 捕获生产 MailUtils 告警邮件 + LogCapture 捕获 Logback 日志")
    void shouldCaptureRealTmEmailAndLogbackEvents() {
        UserDetail admin = seed.seedAdminUser("ext-mail-" + System.nanoTime());
        seed.forceBuildProfile("DAAS");

        try (InProcessSmtpServer smtp = InProcessSmtpServer.start();
             LogCapture logs = LogCapture.start(TmHarnessCapabilitiesIT.class)) {
            assertEquals("logback", logs.backendName(), "TM 运行时应自动探测 Logback 后端");

            seed.seedSmtpSettings(
                    smtp.host(),
                    smtp.port(),
                    "it-smtp-user",
                    "it-smtp-pass",
                    "noreply@tapdata.it",
                    "ops@tapdata.it",
                    "[TapData-IT] "
            );

            MailAccountDto account = settingsService.getMailAccount(admin.getUserId());
            TestResponseDto resp = MailUtils.sendHtmlEmail(
                    account,
                    List.of("ops@tapdata.it"),
                    "任务异常告警",
                    "<p>测试任务 task-9999 进入 error 状态</p>"
            );
            assertTrue(resp.isResult(), "MailUtils 向进程内 SMTP 发信应成功: " + resp);

            InProcessSmtpServer.CapturedEmail email = smtp.awaitEmail(
                    e -> e.subject().contains("任务异常告警"),
                    Duration.ofSeconds(5)
            );
            assertEquals("noreply@tapdata.it", email.from());
            assertEquals(List.of("ops@tapdata.it"), email.recipients());
            assertTrue(email.subject().startsWith("[TapData-IT] "), "主题应包含配置的 SMTP 前缀: " + email.subject());
            assertTrue(email.body().contains("task-9999"), "正文应解码还原中文与任务 ID: " + email.body());

            LoggerFactory.getLogger(TmHarnessCapabilitiesIT.class).info("harness-log-probe-ok");
            assertTrue(logs.contains("INFO", "harness-log-probe-ok"));
            logs.assertNoErrors();
        }
    }

    @Test
    @DisplayName("包 2 脚手架：seedMigrateTask + backdateField 50ms 确定性触发 scheduling_failed 超时重试")
    void shouldTriggerRetrySchedulingFailedDeterministicallyWithBackdateField() {
        seed.forceBuildProfile("DAAS");
        String extUserId = "ext-backdate-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        String agentId = "agent-backdate-" + System.nanoTime();
        seed.seedOnlineWorker(agentId, admin);

        ObjectId srcConn = seed.seedConnection(seed.uniqueName("src-mysql"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), admin);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("tgt-mysql"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), admin);
        ObjectId taskId = seed.seedMigrateTask(
                seed.uniqueName("sched-failed-retry"), TaskDto.STATUS_SCHEDULE_FAILED, srcConn, tgtConn, List.of("orders"), admin);

        // 回拨 last_updated 到 2 分钟前（超过 60s 阈值）并清除 DrsScheduleLock 锁确保本次确定性执行
        seed.backdateField(TmTestData.COLL_TASK, taskId, "last_updated", Duration.ofMinutes(2));
        seed.clearScheduleLock("retrySchedulingFailedTask_lock");

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, extUserId)) {
            taskRestartSchedule.retrySchedulingFailedTask();

            awaitUntil(Duration.ofSeconds(15), () -> {
                Document updated = seed.findTaskDoc(taskId);
                return updated != null && !TaskDto.STATUS_SCHEDULE_FAILED.equals(updated.getString("status"));
            }, "回拨 last_updated 后触发 retrySchedulingFailedTask 应将任务从 schedule_failed 推进重试");

            Document updated = seed.findTaskDoc(taskId);
            assertNotNull(updated);
            assertTrue(List.of(TaskDto.STATUS_SCHEDULING, TaskDto.STATUS_WAIT_RUN).contains(updated.getString("status")),
                    "重试后状态应推进到 scheduling 或 wait_run，实际=" + updated.getString("status"));
        }
    }

    @Test
    @DisplayName("包 2 脚手架：httpGetBytes + gunzipToString 导出任务脱敏校验 & httpPostMultipart 回环导入")
    void shouldExportGzipAndImportMultipartTaskViaRealHttp() {
        seed.forceBuildProfile("DAAS");
        UserDetail admin = seed.seedAdminUser("ext-io-" + System.nanoTime());
        String token = seed.seedAccessToken(admin);

        String secretPwd = "TopSecretItPwd#9988";
        ObjectId srcConn = seed.seedConnection(
                seed.uniqueName("export-src"), "Mysql", "mysql-hash",
                Map.of("host", "127.0.0.1", "port", 3306, "username", "root", "password", secretPwd), admin);
        ObjectId tgtConn = seed.seedConnection(
                seed.uniqueName("export-tgt"), "Mysql", "mysql-hash",
                Map.of("host", "127.0.0.1", "port", 3306, "username", "root", "password", secretPwd), admin);
        String taskName = seed.uniqueName("export-migrate");
        ObjectId taskId = seed.seedMigrateTask(taskName, "edit", srcConn, tgtConn, List.of("users"), admin);

        // 1. 真实 HTTP 下载 .json.gz 导出包并解压断言
        HttpResponse<byte[]> exported = httpGetBytes(
                "/api/Task/batch/load?taskId=" + taskId.toHexString(), bearerHeaders(token));
        assertEquals(200, exported.statusCode(), "导出任务接口应返回 200");
        assertTrue(exported.body() != null && exported.body().length > 20, "导出 gzip 字节流不应为空");

        String exportedJson = gunzipToString(exported.body());
        assertTrue(exportedJson.contains(taskName), "解压后的导出包应包含源任务名: " + taskName);
        assertFalse(exportedJson.contains(secretPwd), "导出包严禁泄露连接明文密码");

        // 2. 真实 HTTP Multipart 回环导入（import_as_copy）
        HttpResponse<String> imported = httpPostMultipart(
                "/api/Task/batch/import",
                "file",
                "it-export.json.gz",
                exported.body(),
                "application/gzip",
                Map.of("cover", "false", "importMode", "import_as_copy"),
                bearerHeaders(token));
        assertEquals(200, imported.statusCode(), "Multipart 导入应返回 200: " + imported.body());
        assertTrue(imported.body().contains("\"code\":\"ok\""), "导入响应应为 ok: " + imported.body());
    }

    @Test
    @DisplayName("包 2 脚手架：高频实体播种（DatabaseTypes/Metadata/UserGroup/AlarmRule/Inspect）与 WS 预设构建校验")
    void shouldSeedHighFrequencyEntitiesAndSupportWsResponderPresets() {
        UserDetail admin = seed.seedAdminUser("ext-seed-" + System.nanoTime());
        ObjectId connId = seed.seedConnection(seed.uniqueName("meta-conn"), "Mysql", "mysql-hash-it", Map.of(), admin);
        ObjectId dbTypeId = seed.seedDatabaseType("mysql-it", "mysql-hash-it", "Mysql", "{\"bigint\":{\"to\":\"TapNumber\"}}");
        ObjectId metaId = seed.seedMetadataTable(connId, "orders", "id", List.of("amount", "status"), admin);
        ObjectId parentGroupId = seed.seedUserGroup(seed.uniqueName("grp-parent"), null, List.of(admin.getUserId()), admin);
        ObjectId childGroupId = seed.seedUserGroup(seed.uniqueName("grp-child"), parentGroupId, List.of(admin.getUserId()), admin);
        ObjectId ruleId = seed.seedAlarmRule("TASK_STATUS_ERROR", 5000, 1, admin);
        ObjectId syncTaskId = seed.seedSyncTask(seed.uniqueName("sync-task"), "edit", connId, "orders", connId, "orders_tgt", admin);
        ObjectId inspectId = seed.seedInspect(seed.uniqueName("inspect"), syncTaskId.toHexString(), "manual", "row_count", admin);
        ObjectId alarmId = seed.seedAlarmInfo(syncTaskId, "sync-task", "ING", admin);

        assertNotNull(seed.findDocById(TmTestData.COLL_DATABASE_TYPES, dbTypeId));
        assertNotNull(seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, metaId));
        assertEquals(parentGroupId.toHexString(), seed.findDocById(TmTestData.COLL_USER_GROUP, childGroupId).getString("parentId"));
        assertNotNull(seed.findDocById(TmTestData.COLL_ALARM_RULE, ruleId));
        assertNotNull(seed.findDocById(TmTestData.COLL_INSPECT, inspectId));
        assertNotNull(seed.findDocById(TmTestData.COLL_ALARM_INFO, alarmId));
        assertTrue(seed.findMessageQueueDocs("non-existent-receiver").isEmpty());

        String agentId = "agent-preset-" + System.nanoTime();
        seed.seedOnlineWorker(agentId, admin);
        try (MinimalEngineClient client = MinimalEngineClient.connect(localPort, agentId, admin.getExternalUserId())) {
            client.stubTestConnection(true, null)
                    .stubDiscoverSchema(List.of("orders", "items"))
                    .stubTaskReset(true, "reset-ok");

            awaitUntil(Duration.ofSeconds(10),
                    () -> com.tapdata.tm.ws.endpoint.WebSocketManager.containsSession(agentId),
                    "等待 /ws/agent 会话注册到 WebSocketManager");
            try {
                com.tapdata.tm.ws.endpoint.WebSocketManager.sendMessage(agentId, "{\"type\":\"testConnection\",\"id\":\"conn-preset-1\"}");
                com.tapdata.tm.ws.endpoint.WebSocketManager.sendMessage(agentId, "{\"type\":\"discoverSchema\",\"id\":\"conn-preset-1\"}");
                com.tapdata.tm.ws.endpoint.WebSocketManager.sendMessage(agentId, "{\"type\":\"resetTask\",\"taskId\":\"task-preset-1\"}");
            } catch (java.io.IOException e) {
                throw new AssertionError("通过 WebSocketManager 下发预设验证指令失败", e);
            }

            awaitUntil(Duration.ofSeconds(10),
                    () -> client.autoReplies().size() >= 3,
                    "等待 3 个 stub* 自动应答器全部触发并回推报文");
            List<String> replies = client.autoReplies();
            assertTrue(replies.stream().anyMatch(r -> r.contains("\"testConnectionResult\"") && r.contains("\"ready\"") && r.contains("conn-preset-1")),
                    "应触发 testConnection 预设回执: " + replies);
            assertTrue(replies.stream().anyMatch(r -> r.contains("\"discoverSchemaResult\"") && r.contains("\"orders\"") && r.contains("\"items\"")),
                    "应触发 discoverSchema 预设回执: " + replies);
            assertTrue(replies.stream().anyMatch(r -> r.contains("\"taskResetResult\"") && r.contains("TASK_SUCCEED") && r.contains("reset-ok")),
                    "应触发 resetTask 预设回执: " + replies);
        }
    }
}
