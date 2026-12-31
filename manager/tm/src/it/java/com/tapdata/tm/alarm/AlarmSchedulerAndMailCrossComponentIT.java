package com.tapdata.tm.alarm;

import com.tapdata.tm.Settings.dto.MailAccountDto;
import com.tapdata.tm.Settings.dto.SettingsDto;
import com.tapdata.tm.Settings.dto.TestMailDto;
import com.tapdata.tm.Settings.dto.TestResponseDto;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.Settings.service.SettingsServiceImpl;
import com.tapdata.tm.alarm.service.AlarmService;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.commons.alarm.AlarmStatusEnum;
import com.tapdata.tm.commons.alarm.Level;
import com.tapdata.tm.commons.task.constant.AlarmKeyEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.schedule.TaskAlarmScheduler;
import com.tapdata.tm.utils.MailUtils;
import com.tapdata.tm.utils.SendStatus;
import io.tapdata.testsupport.InProcessSmtpServer;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.util.ItAssertions;
import jakarta.mail.Session;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Properties;

import static com.tapdata.tm.alarm.Stage9BTm10Support.deleteByIds;
import static com.tapdata.tm.alarm.Stage9BTm10Support.overrideField;
import static com.tapdata.tm.alarm.Stage9BTm10Support.seedRawTask;
import static com.tapdata.tm.alarm.Stage9BTm10Support.shortTag;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Tag("tm-l2")
@DisplayName("TM-10.3 任务/引擎告警调度、SMTP 黑名单/部分投递与防明文密码红线 L2 集成测试")
class AlarmSchedulerAndMailCrossComponentIT extends AbstractTmIntegrationTest {

    @Autowired
    private TaskAlarmScheduler taskAlarmScheduler;

    @Autowired
    private SettingsService settingsService;

    @Autowired
    private SettingsServiceImpl settingsServiceImpl;

    private final List<String> createdAgentIds = new ArrayList<>();
    private final List<ObjectId> createdBlacklistIds = new ArrayList<>();

    @AfterEach
    void cleanupSchedulerArtifacts() {
        if (!createdAgentIds.isEmpty()) {
            mongoTemplate.getCollection(TmTestData.COLL_ALARM_INFO)
                    .deleteMany(new Document("agentId", new Document("$in", createdAgentIds)));
            createdAgentIds.clear();
        }
        deleteByIds(mongoTemplate, Stage9BTm10Support.COLL_BLACKLIST, createdBlacklistIds);
        createdBlacklistIds.clear();
    }

    @Test
    @DisplayName("TM-10.3-01 / TM-11-07 taskAgentAlarm 心跳超时阈值、stopping/isDeleted 检测与 OSS 容错")
    void shouldDetectOfflineWorkersInTaskAgentAlarm() throws Exception {
        UserDetail owner = auth.admin("tm103-ta-" + shortTag()).user();
        String timeoutAgent = "agent-ta-timeout-" + shortTag();
        String stoppingAgent = "agent-ta-stop-" + shortTag();
        String healthyAgent = "agent-ta-ok-" + shortTag();
        createdAgentIds.addAll(List.of(timeoutAgent, stoppingAgent, healthyAgent));

        seedWorkerDoc(timeoutAgent, "host-timeout", System.currentTimeMillis() - 120_000L, false, false, owner);
        seedWorkerDoc(stoppingAgent, "host-stop", System.currentTimeMillis(), true, false, owner);
        seedWorkerDoc(healthyAgent, "host-ok", System.currentTimeMillis() - 90_000L, false, false, owner);

        ObjectId tTimeout = seedRawTask(seed, "ta-timeout-" + shortTag(), TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_MIGRATE, owner,
                new Document("agentId", timeoutAgent));
        ObjectId tStop = seedRawTask(seed, "ta-stop-" + shortTag(), TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_SYNC, owner,
                new Document("agentId", stoppingAgent));
        ObjectId tHealthy = seedRawTask(seed, "ta-ok-" + shortTag(), TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_MIGRATE, owner,
                new Document("agentId", healthyAgent));

        seed.forceBuildProfile("DAAS");
        seed.upsertSetting("Worker", "worker_heart_timeout", null);
        seed.clearScheduleLock("task_agent_alarm_lock");

        AlarmService stubAlarm = mock(AlarmService.class);
        when(stubAlarm.checkOpen(any(TaskDto.class), isNull(), eq(AlarmKeyEnum.SYSTEM_FLOW_EGINGE_DOWN), isNull(), any(UserDetail.class)))
                .thenReturn(true);
        List<com.tapdata.tm.alarm.entity.AlarmInfo> captured = new ArrayList<>();
        org.mockito.Mockito.doAnswer(inv -> {
            captured.add(inv.getArgument(0));
            return null;
        }).when(stubAlarm).save(any());

        try (AutoCloseable ignored = overrideField(taskAlarmScheduler, "alarmService", stubAlarm)) {
            taskAlarmScheduler.taskAgentAlarm();
        }

        assertEquals(2, captured.size(), "默认 108000ms 下仅超 120s 与 stopping=true 引擎的任务应告警");
        assertTrue(captured.stream().anyMatch(a -> tTimeout.toHexString().equals(a.getTaskId())
                && a.getMetric() == AlarmKeyEnum.SYSTEM_FLOW_EGINGE_DOWN
                && a.getStatus() == AlarmStatusEnum.ING));
        assertTrue(captured.stream().anyMatch(a -> tStop.toHexString().equals(a.getTaskId())));
        assertFalse(captured.stream().anyMatch(a -> tHealthy.toHexString().equals(a.getTaskId())));
    }

    @Test
    @DisplayName("TM-10.3-02 engineHeartbeatAlarm 离线去重统计 taskCount 与心跳恢复生成 ENGINE_ONLINE(RECOVER)")
    void shouldDeduplicateEngineOfflineAndEmitRecoverOnlineEvent() {
        UserDetail owner = auth.admin("tm103-hb-" + shortTag()).user();
        String agentId = "agent-hb-" + shortTag();
        createdAgentIds.add(agentId);

        ObjectId workerDocId = seedWorkerDoc(agentId, "engine-node-01", System.currentTimeMillis() - 200_000L, false, false, owner);
        seedRawTask(seed, "hb-run-1-" + shortTag(), TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_SYNC, owner,
                new Document("agentId", agentId));
        seedRawTask(seed, "hb-run-2-" + shortTag(), TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_MIGRATE, owner,
                new Document("agentId", agentId));
        seedRawTask(seed, "hb-stop-" + shortTag(), TaskDto.STATUS_STOP, TaskDto.SYNC_TYPE_SYNC, owner,
                new Document("agentId", agentId));
        seedRawTask(seed, "hb-del-" + shortTag(), TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_SYNC, owner,
                new Document("agentId", agentId).append("is_deleted", true));

        seed.clearScheduleLock("engine_heartbeat_alarm_lock");
        taskAlarmScheduler.engineHeartbeatAlarm();
        seed.clearScheduleLock("engine_heartbeat_alarm_lock");
        taskAlarmScheduler.engineHeartbeatAlarm();

        List<Document> offlineDocs = mongoTemplate.getCollection(TmTestData.COLL_ALARM_INFO)
                .find(new Document("agentId", agentId).append("metric", AlarmKeyEnum.ENGINE_OFFLINE.name()))
                .into(new ArrayList<>());
        assertEquals(1, offlineDocs.size(), "连续扫描离线引擎不得重复生成 ENGINE_OFFLINE");
        Document offline = offlineDocs.get(0);
        assertEquals(AlarmStatusEnum.ING.name(), offline.getString("status"));
        assertEquals(2L, offline.get("param", Document.class).getLong("taskCount"),
                "taskCount 应仅统计运行中未删除的 sync/migrate 任务");

        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", workerDocId),
                new Document("$set", new Document("ping_time", System.currentTimeMillis())));
        seed.clearScheduleLock("engine_heartbeat_alarm_lock");
        taskAlarmScheduler.engineHeartbeatAlarm();

        Document recovered = mongoTemplate.getCollection(TmTestData.COLL_ALARM_INFO)
                .find(new Document("_id", offline.getObjectId("_id")))
                .first();
        assertNotNull(recovered);
        Document workerAfter = mongoTemplate.getCollection(TmTestData.COLL_WORKERS)
                .find(new Document("_id", workerDocId)).first();
        assertEquals(AlarmStatusEnum.RECOVER.name(), recovered.getString("status"),
                "worker=" + workerAfter + ", offline=" + recovered + ", heartTime="
                        + settingsService.getValueByCategoryAndKey(
                                com.tapdata.tm.Settings.constant.CategoryEnum.WORKER,
                                com.tapdata.tm.Settings.constant.KeyEnum.WORKER_HEART_TIMEOUT));
        assertNotNull(recovered.getDate("recoveryTime"));

        Document online = mongoTemplate.getCollection(TmTestData.COLL_ALARM_INFO)
                .find(new Document("agentId", agentId).append("metric", AlarmKeyEnum.ENGINE_ONLINE.name()))
                .first();
        assertNotNull(online, "心跳恢复应写入 ENGINE_ONLINE 通知事件");
        assertEquals(AlarmStatusEnum.RECOVER.name(), online.getString("status"),
                "ENGINE_ONLINE 不得以 ING 矛盾态入库");
        assertEquals(Level.RECOVERY.name(), online.getString("level"));
        assertNotNull(online.getDate("recoveryTime"));
    }

    @Test
    @DisplayName("TM-10.3-03 cleanupTaskIncrementDelayAlarm 按阈值清理延迟标记且跳过 threshold=null")
    void shouldCleanupIncrementDelayFlagsAndSkipNullThreshold() {
        UserDetail owner = auth.admin("tm103-delay-" + shortTag()).user();
        ObjectId belowThreshold = seedRawTask(seed, "d-below-" + shortTag(), TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_SYNC, owner,
                new Document("delayTime", 500L).append("taskIncrementDelay", 2000L).append("taskIncrementDelayThreshold", 1000L));
        ObjectId nullDelay = seedRawTask(seed, "d-null-" + shortTag(), TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_SYNC, owner,
                new Document("taskIncrementDelay", 2000L).append("taskIncrementDelayThreshold", 1000L));
        ObjectId stillHigh = seedRawTask(seed, "d-high-" + shortTag(), TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_SYNC, owner,
                new Document("delayTime", 1500L).append("taskIncrementDelay", 2000L).append("taskIncrementDelayThreshold", 1000L));
        ObjectId nullThreshold = seedRawTask(seed, "d-nothresh-" + shortTag(), TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_SYNC, owner,
                new Document("delayTime", 100L).append("taskIncrementDelay", 2000L));

        seed.clearScheduleLock("task_increment_delay_cleanup_lock");
        taskAlarmScheduler.cleanupTaskIncrementDelayAlarm();

        assertNull(seed.findTaskDoc(belowThreshold).get("taskIncrementDelay"));
        assertNull(seed.findTaskDoc(belowThreshold).get("taskIncrementDelayThreshold"));
        assertNull(seed.findTaskDoc(nullDelay).get("taskIncrementDelay"));
        assertEquals(2000L, ((Number) seed.findTaskDoc(stillHigh).get("taskIncrementDelay")).longValue());
        assertEquals(2000L, ((Number) seed.findTaskDoc(nullThreshold).get("taskIncrementDelay")).longValue(),
                "threshold 为 null 时不得误清标记");
    }

    @Test
    @DisplayName("TM-10.3-04 TAP-13453 防 SMTP 密码明文红线：toString 排除、日志脱敏、掩码保存与 decode=1 缺陷锁定")
    void shouldProtectSmtpPasswordFromLeakageAndRecordDecodeDefect() {
        String secretPass = "ItSmtpSecret#" + shortTag();
        seed.forceBuildProfile("DAAS");

        try (InProcessSmtpServer smtp = InProcessSmtpServer.start();
             LogCapture mailLogs = LogCapture.start(MailUtils.class, SettingsServiceImpl.class)) {
            seed.seedSmtpSettings(smtp.host(), smtp.port(), "smtp-it-user", secretPass,
                    "noreply@tapdata.it", "ops@tapdata.it", "[IT] ");

            MailAccountDto account = settingsService.getMailAccount(null);
            assertNotNull(account);
            ItAssertions.assertNoSecretLeaked(account.toString(), secretPass);

            TestResponseDto incompleteResp = MailUtils.sendHtmlEmail(
                    MailAccountDto.builder().host("").port(smtp.port()).user("u").pass(secretPass).from("a@b.com").build(),
                    List.of("ops@tapdata.it"), "sub", "body");
            assertFalse(incompleteResp.isResult());
            ItAssertions.assertNoSecretLeaked(incompleteResp.getStack(), secretPass);

            TestResponseDto okResp = MailUtils.sendHtmlEmail(account, List.of("ops@tapdata.it"), "alert", "<p>hello</p>");
            assertTrue(okResp.isResult());
            InProcessSmtpServer.CapturedEmail sent = smtp.awaitEmail(e -> e.subject().contains("alert"), Duration.ofSeconds(5));
            ItAssertions.assertNoSecretLeaked(sent.body(), secretPass);
            ItAssertions.assertNoSecretLeaked(sent.rawMime(), secretPass);

            Filter filter = new Filter(new Where().and("category", "SMTP").and("key", "smtp.server.password"));
            List<SettingsDto> maskedList = settingsServiceImpl.findALl(null, filter);
            assertEquals(1, maskedList.size());
            assertEquals("*****", maskedList.get(0).getValue());

            SettingsDto maskedSave = new SettingsDto();
            maskedSave.setId(maskedList.get(0).getId());
            maskedSave.setCategory("SMTP");
            maskedSave.setKey("smtp.server.password");
            maskedSave.setValue("*****");
            settingsServiceImpl.save(List.of(maskedSave));
            assertEquals(secretPass, settingsService.getByCategoryAndKey("SMTP", "smtp.server.password"),
                    "提交掩码 ***** 不得覆盖真库 SMTP 密码");

            List<SettingsDto> decoded = settingsServiceImpl.findALl("1", filter);
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#54/TBD-9B-01",
                    "SettingsServiceImpl#findALl(decode=1) 未解密且直接原样返回 smtp.server.password 明文",
                    "decode=1 不应直接暴露未解密的明文密码",
                    () -> assertFalse(secretPass.equals(decoded.get(0).getValue()),
                            "decode=1 不应直接暴露未解密的明文密码"));

            TestMailDto testMail = new TestMailDto();
            testMail.setSMTP_Server_Host(smtp.host());
            testMail.setSMTP_Server_Port(String.valueOf(smtp.port()));
            testMail.setSMTP_Server_User("smtp-it-user");
            testMail.setSMTP_Server_password("*****");
            testMail.setEmail_Send_Address("noreply@tapdata.it");
            testMail.setEmail_Receivers("ops@tapdata.it");
            testMail.setEmail_Communication_Protocol("NONE");
            testMail.setTitle("mask-fallback");
            testMail.setText("<p>mask test</p>");
            TestResponseDto fallbackResp = settingsServiceImpl.testSendMail(testMail);
            assertTrue(fallbackResp.isResult(), "testSendMail 遇 ***** 应从 SettingsEnum.SMTP_PASSWORD 读取真实库值并成功发信");
            assertNotNull(smtp.awaitEmail(e -> e.subject().contains("mask-fallback"), Duration.ofSeconds(5)));

            mailLogs.assertNeverContains(secretPass);
        }
    }

    @Test
    @DisplayName("TM-10.3-10 / TM-10.3-11 告警邮件黑名单过滤与 550 永久拒收/450 临时拒收部分投递语义")
    void shouldFilterBlacklistAndHandle550And450PartialDelivery() throws Exception {
        String blocked = "blocked-" + shortTag() + "@tapdata.it";
        String good = "good-" + shortTag() + "@tapdata.it";
        String good2 = "good2-" + shortTag() + "@tapdata.it";
        String bad550 = "reject550-" + shortTag() + "@tapdata.it";
        createdBlacklistIds.add(Stage9BTm10Support.seedRawBlacklist(seed,
                new Document("type", "Email").append("email", blocked).append("enable", true)));

        seed.forceBuildProfile("DAAS");
        try (InProcessSmtpServer smtp = InProcessSmtpServer.start()) {
            seed.seedSmtpSettings(smtp.host(), smtp.port(), "u", "p", "noreply@tapdata.it", good, "");
            MailAccountDto account = settingsService.getMailAccount(null);

            TestResponseDto partialBlacklist = MailUtils.sendHtmlEmail(account, List.of(blocked, good), "bl-test", "<p>hi</p>");
            assertTrue(partialBlacklist.isResult());
            InProcessSmtpServer.CapturedEmail delivered = smtp.awaitEmail(e -> e.subject().contains("bl-test"), Duration.ofSeconds(5));
            assertEquals(List.of(good), delivered.recipients());

            smtp.clear();
            TestResponseDto allBlacklisted = MailUtils.sendHtmlEmail(account, List.of(blocked), "bl-all", "<p>hi</p>");
            assertFalse(allBlacklisted.isResult());
            assertTrue(smtp.emails().isEmpty(), "全部收件人命中黑名单时 SMTP 必须零发信");

            smtp.clear();
            smtp.rejectRecipient(bad550);
            TestResponseDto partial550 = MailUtils.sendHtmlEmail(account, List.of(good, bad550, good2), "p550", "<p>hi</p>");
            assertTrue(partial550.isResult());
            assertTrue(partial550.getValidSentAddresses().containsAll(List.of(good, good2)));
            assertEquals(java.util.Set.of(bad550), partial550.getFailedAddresses());

            Properties plainProps = new Properties();
            plainProps.put("mail.smtp.host", smtp.host());
            plainProps.put("mail.smtp.port", String.valueOf(smtp.port()));
            plainProps.put("mail.smtp.auth", "true");
            plainProps.put("mail.smtp.sendpartial", "true");
            plainProps.put("mail.smtp.ssl.enable", "false");
            plainProps.put("mail.smtp.starttls.enable", "false");
            MailUtils plainMailUtils = new MailUtils() {
                @Override
                protected Session emailSession() {
                    return Session.getInstance(plainProps);
                }
            };
            ReflectionTestUtils.setField(plainMailUtils, "settingsService", settingsService);
            Method sendEmailMethod = MailUtils.class.getDeclaredMethod(
                    "sendEmail", org.jsoup.nodes.Document.class, SendStatus.class, List.class, String.class, String.class);
            sendEmailMethod.setAccessible(true);

            SendStatus permanentStatus = new SendStatus("false", "");
            sendEmailMethod.invoke(plainMailUtils, org.jsoup.Jsoup.parse("<p>perm</p>"),
                    permanentStatus, List.of(good, bad550), "perm-550", "perm-err");
            assertEquals("true", permanentStatus.getStatus(), "550 永久拒收且无 validUnsentAddresses 时应置 true 避免重复通知");
            assertTrue(permanentStatus.getDeliveredAddresses().contains(good));

            smtp.clearRejectedRecipients();
            jakarta.mail.SendFailedException tempFailure = new jakarta.mail.SendFailedException(
                    "450 temporary failure",
                    null,
                    new jakarta.mail.Address[]{new jakarta.mail.internet.InternetAddress(good)},
                    new jakarta.mail.Address[]{new jakarta.mail.internet.InternetAddress(good2)},
                    new jakarta.mail.Address[0]);
            MailUtils tempMailUtils = new MailUtils() {
                @Override
                protected Session emailSession() {
                    return Session.getInstance(plainProps);
                }

                @Override
                protected jakarta.mail.Transport connectSMTP(Session session) throws jakarta.mail.MessagingException {
                    return new jakarta.mail.Transport(session, null) {
                        @Override
                        public void connect(String host, int port, String user, String password) {
                        }

                        @Override
                        public void sendMessage(jakarta.mail.Message msg, jakarta.mail.Address[] addresses)
                                throws jakarta.mail.MessagingException {
                            throw tempFailure;
                        }

                        @Override
                        public void close() {
                        }
                    };
                }
            };
            ReflectionTestUtils.setField(tempMailUtils, "settingsService", settingsService);
            SendStatus tempStatus = new SendStatus("true", "");
            sendEmailMethod.invoke(tempMailUtils, org.jsoup.Jsoup.parse("<p>temp</p>"),
                    tempStatus, List.of(good, good2), "temp-450", "temp-err");
            assertEquals("false", tempStatus.getStatus(), "450/451 临时拒收仍有 validUnsentAddresses 时应置 false 以触发重试");
            assertEquals(java.util.Set.of(good), tempStatus.getDeliveredAddresses());
        }
    }

    private ObjectId seedWorkerDoc(String processId, String hostname, long pingTime,
                                   boolean stopping, boolean isDeleted, UserDetail owner) {
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("worker_type", "connector")
                .append("process_id", processId)
                .append("hostname", hostname)
                .append("ping_time", pingTime)
                .append("stopping", stopping)
                .append("isDeleted", isDeleted)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date());
        seed.seedRawBson(TmTestData.COLL_WORKERS, doc);
        return id;
    }
}
