package com.tapdata.tm.message;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.alarm.Stage9BTm10Support;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.alarm.Level;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.events.service.EventsService;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.message.constant.MsgTypeEnum;
import com.tapdata.tm.message.constant.SystemEnum;
import com.tapdata.tm.message.dto.MessageDto;
import com.tapdata.tm.message.service.BlacklistServiceImpl;
import com.tapdata.tm.message.service.CircuitBreakerRecoveryService;
import com.tapdata.tm.message.service.MessageServiceImpl;
import com.tapdata.tm.sms.SmsService;
import com.tapdata.tm.utils.MailUtils;
import com.tapdata.tm.utils.SendStatus;
import com.tapdata.tm.worker.service.WorkerService;
import io.tapdata.testsupport.stub.InProcessHttpMockServer;
import io.tapdata.testsupport.util.ItAssertions;
import io.tapdata.testsupport.util.SystemPropertyGuard;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.MediaType;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.test.util.AopTestUtils;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MvcResult;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static com.tapdata.tm.alarm.Stage9BTm10Support.COLL_EVENTS;
import static com.tapdata.tm.alarm.Stage9BTm10Support.COLL_MESSAGE;
import static com.tapdata.tm.alarm.Stage9BTm10Support.COLL_USER_LOG;
import static com.tapdata.tm.alarm.Stage9BTm10Support.assertMvcOk;
import static com.tapdata.tm.alarm.Stage9BTm10Support.extractCode;
import static com.tapdata.tm.alarm.Stage9BTm10Support.overrideField;
import static com.tapdata.tm.alarm.Stage9BTm10Support.parseJson;
import static com.tapdata.tm.alarm.Stage9BTm10Support.seedRawAlarmInfo;
import static com.tapdata.tm.alarm.Stage9BTm10Support.seedRawBlacklist;
import static com.tapdata.tm.alarm.Stage9BTm10Support.seedRawDelivery;
import static com.tapdata.tm.alarm.Stage9BTm10Support.seedRawMessage;
import static com.tapdata.tm.alarm.Stage9BTm10Support.shortTag;
import static com.tapdata.tm.alarm.Stage9BTm10Support.toJson;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Tag("tm-l1")
@DisplayName("TM-10.4 站内信、通知中心聚合筛选、黑名单、熔断恢复与社区版 SMS 拒绝 L1 集成测试")
class MessageNotificationBlacklistCircuitBreakerMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private MessageServiceImpl messageService;

    @Autowired
    private BlacklistServiceImpl blacklistService;

    @Autowired
    private CircuitBreakerRecoveryService circuitBreakerRecoveryService;

    @Autowired
    private SmsService smsService;

    @Autowired
    private WorkerService workerService;

    @Autowired
    @Qualifier("NotificationExecutor")
    private Executor notificationExecutor;

    @Autowired
    private com.tapdata.tm.permissions.service.ModuleAccess moduleAccess;

    private final List<String> createdUserIds = new ArrayList<>();

    @AfterEach
    void cleanupMessageSideEffects() {
        awaitNotificationExecutorIdle();
        if (!createdUserIds.isEmpty()) {
            mongoTemplate.getCollection(COLL_MESSAGE)
                    .deleteMany(new Document("user_id", new Document("$in", createdUserIds)));
            mongoTemplate.getCollection(COLL_EVENTS)
                    .deleteMany(new Document("user_id", new Document("$in", createdUserIds)));
            mongoTemplate.getCollection(COLL_USER_LOG)
                    .deleteMany(new Document("user_id", new Document("$in", createdUserIds)));
            createdUserIds.clear();
        }
        Object cbTarget = AopTestUtils.getUltimateTargetObject(circuitBreakerRecoveryService);
        ScheduledFuture<?> future = (ScheduledFuture<?>) ReflectionTestUtils.getField(cbTarget, "scheduledFuture");
        if (future != null) {
            future.cancel(true);
            ReflectionTestUtils.setField(cbTarget, "scheduledFuture", null);
        }
        AtomicBoolean checkTask = (AtomicBoolean) ReflectionTestUtils.getField(cbTarget, "checkTask");
        if (checkTask != null) {
            checkTask.set(true);
        }
    }

    private void awaitNotificationExecutorIdle() {
        if (notificationExecutor instanceof ThreadPoolTaskExecutor pool) {
            awaitUntil(Duration.ofSeconds(10),
                    () -> pool.getActiveCount() == 0
                            && (pool.getThreadPoolExecutor() == null || pool.getThreadPoolExecutor().getQueue().isEmpty()),
                    "等待 NotificationExecutor 异步任务排空");
        }
    }

    @Test
    @DisplayName("TM-10.4-01 站内信兼容接口查询、SpEL 模板渲染与隐藏载体屏蔽")
    void shouldListMessagesRenderSpelAndHideDeletedCarriers() throws Exception {
        UserDetail owner = auth.regularUser("tm104-list-" + shortTag()).user();
        UserDetail other = auth.regularUser("tm104-other-" + shortTag()).user();
        UserDetail root = auth.admin("tm104-root-" + shortTag()).user();
        createdUserIds.addAll(List.of(owner.getUserId(), other.getUserId(), root.getUserId()));

        ObjectId visibleAlarm = seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), owner,
                new Document("level", Level.WARNING.name())
                        .append("template", "LICENSE_EXPIRING")
                        .append("param", new Document("dayAlarm", 7)));
        ObjectId hiddenCarrier = seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), owner,
                new Document("isDeleted", true).append("title", "hidden-carrier"));
        ObjectId otherAlarm = seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), other,
                new Document("level", Level.WARNING.name()).append("title", "other-user-alarm"));

        MvcResult userList = mockMvc.perform(asUser(get("/api/Messages/list")
                        .param("msgType", "ALARM"), owner))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode userData = assertMvcOk(userList.getResponse().getContentAsString(), "普通用户 /Messages/list");
        assertEquals(1, userData.path("total").asInt(), "普通用户仅见本人未删除消息");
        assertTrue(userData.path("items").get(0).path("title").asText().contains("7"),
                "SpEL 模板应渲染 dayAlarm 参数");

        MvcResult rootList = mockMvc.perform(asUser(get("/api/Messages/list")
                        .param("msgType", "ALARM"), root))
                .andExpect(status().isOk())
                .andReturn();
        assertTrue(assertMvcOk(rootList.getResponse().getContentAsString(), "Root /Messages/list").path("total").asInt() >= 2,
                "Root 应可见多用户未删除消息且不包含隐藏载体");

        MvcResult hiddenById = mockMvc.perform(asUser(get("/api/Messages/{id}", hiddenCarrier.toHexString())
                        .param("fields", "{}"), owner))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode hiddenData = parseJson(hiddenById.getResponse().getContentAsString()).path("data");
        assertTrue(hiddenData.isMissingNode() || hiddenData.isNull(),
                "隐藏载体 /{id} 必须返回 null: " + hiddenById.getResponse().getContentAsString());

        MvcResult visibleById = mockMvc.perform(asUser(get("/api/Messages/{id}", visibleAlarm.toHexString())
                        .param("fields", "{}"), owner))
                .andExpect(status().isOk())
                .andReturn();
        assertEquals(visibleAlarm.toHexString(),
                assertMvcOk(visibleById.getResponse().getContentAsString(), "可见消息 /{id}").path("id").asText());

        MvcResult crossRead = mockMvc.perform(asUser(get("/api/Messages/{id}", otherAlarm.toHexString())
                        .param("fields", "{}"), owner))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode crossReadData = parseJson(crossRead.getResponse().getContentAsString()).path("data");
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#55/TM-DEF-147",
                "MessageServiceImpl#findById 未校验 user_id/customerId，导致跨租户越权读取他人站内信",
                "跨租户 GET /api/Messages/{id} 不得返回他人消息",
                () -> assertTrue(crossReadData.isMissingNode() || crossReadData.isNull(),
                        "跨租户 GET /api/Messages/{id} 不得返回他人消息"));

        MvcResult countRes = mockMvc.perform(asUser(get("/api/Messages/count")
                        .param("where", toJson(Map.of("msg", "alarm"))), owner))
                .andExpect(status().isOk())
                .andReturn();
        assertEquals(1, assertMvcOk(countRes.getResponse().getContentAsString(), "/Messages/count").asInt());
    }

    @Test
    @DisplayName("TM-10.4-02 站内信单条/批量标已读、readAll/deleteAll 租户隔离、空 where 校验及 DELETE 字段缺陷锁定")
    void shouldUpdateReadStateIsolateTenantsAndVerifyDeleteBehavior() throws Exception {
        UserDetail owner = auth.regularUser("tm104-rw-" + shortTag()).user();
        UserDetail other = auth.regularUser("tm104-rw2-" + shortTag()).user();
        createdUserIds.addAll(List.of(owner.getUserId(), other.getUserId()));

        ObjectId m1 = seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), owner, new Document("read", false));
        ObjectId m2 = seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), owner, new Document("read", false));
        ObjectId m3Old = seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), other,
                new Document("user_id", "legacy-holder").append("userId", owner.getUserId()).append("read", false));
        ObjectId otherMsg = seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), other, new Document("read", false));
        ObjectId otherMsg2 = seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), other, new Document("read", false));

        MvcResult emptyWhere = mockMvc.perform(asUser(post("/api/Messages")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(""), owner))
                .andReturn();
        String emptyWhereCode = extractCode(emptyWhere.getResponse().getContentAsString());
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#55/TM-DEF-155",
                "MessageController#read 调用 Hutool JSONUtil.parseObj(\"\") 返回空对象而非 null，空 where 静默返回 ok 未抛 InvalidParameter",
                "expected: <InvalidParameter> but was: <ok>",
                () -> assertEquals("InvalidParameter", emptyWhereCode));

        mockMvc.perform(asUser(patch("/api/Messages")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(toJson(Map.of("id", m1.toHexString()))), owner))
                .andExpect(status().isOk());
        assertTrue(findMessageDoc(m1).getBoolean("read"));
        assertFalse(findMessageDoc(m2).getBoolean("read"));

        mockMvc.perform(asUser(post("/api/Messages")
                        .param("where", toJson(Map.of("id", Map.of("inq", List.of(m2.toHexString()))))), owner))
                .andExpect(status().isOk());
        assertTrue(findMessageDoc(m2).getBoolean("read"));

        mockMvc.perform(asUser(post("/api/Messages/readAll"), owner))
                .andExpect(status().isOk());
        assertTrue(findMessageDoc(m3Old).getBoolean("read"), "readAll 应覆盖 oldUserId");
        assertFalse(findMessageDoc(otherMsg).getBoolean("read"), "readAll 不得波及其他租户");

        mockMvc.perform(asUser(delete("/api/Messages")
                        .param("where", toJson(Map.of("id", Map.of("inq", List.of(m1.toHexString()))))), owner))
                .andExpect(status().isOk());
        assertTrue(Boolean.TRUE.equals(findMessageDoc(m1).getBoolean("isDeleted")),
                "DELETE /api/Messages 应软删本人目标文档");

        mockMvc.perform(asUser(delete("/api/Messages")
                        .param("where", toJson(Map.of("id", Map.of("inq", List.of(otherMsg.toHexString()))))), owner))
                .andExpect(status().isOk());
        boolean otherDeletedByIdor = Boolean.TRUE.equals(findMessageDoc(otherMsg).getBoolean("isDeleted"));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#55/TM-DEF-146",
                "MessageServiceImpl#delete 直接调用 updateMulti 且未限定 user_id/customerId，导致跨租户越权软删他人消息",
                "DELETE /api/Messages 不得越权软删其他租户消息",
                () -> assertFalse(otherDeletedByIdor, "DELETE /api/Messages 不得越权软删其他租户消息"));

        mockMvc.perform(asUser(delete("/api/Messages/deleteAll"), owner))
                .andExpect(status().isOk());
        assertTrue(findMessageDoc(m1).getBoolean("isDeleted"));
        assertTrue(findMessageDoc(m3Old).getBoolean("isDeleted"));
        assertFalse(findMessageDoc(otherMsg2).getBoolean("isDeleted"), "deleteAll 不得波及其他租户");
    }

    @Test
    @DisplayName("TM-10.4-03 系统通知退场写入契约：无外发零落库、有外发写隐藏载体、ALARM 保持可见")
    void shouldRetireSystemNotificationsWhileKeepingHiddenCarriersAndAlarms() throws Exception {
        UserDetail owner = auth.regularUser("tm104-retire-" + shortTag()).user();
        owner.setEmail("retire-" + shortTag() + "@tapdata.it");
        createdUserIds.add(owner.getUserId());

        String notifSettings = "{\"runNotification\":["
                + "{\"label\":\"jobStarted\",\"notice\":true,\"email\":false},"
                + "{\"label\":\"jobEncounterError\",\"notice\":true,\"email\":true},"
                + "{\"label\":\"jobPaused\",\"notice\":true,\"email\":false},"
                + "{\"label\":\"inspectError\",\"notice\":true,\"email\":true},"
                + "{\"label\":\"inspectValue\",\"notice\":true,\"email\":false}]}";
        seed.forceBuildProfile("CLOUD");
        seed.upsertSetting("notification", "notification", notifSettings);

        MailUtils stubMail = mock(MailUtils.class);
        EventsService stubEvents = mock(EventsService.class);
        when(stubMail.sendHtmlMail(anyList(), anyString(), anyString(), any(), any(), anyString()))
                .thenReturn(new SendStatus("true", ""));

        try (AutoCloseable ignoredMail = overrideField(messageService, "mailUtils", stubMail);
             AutoCloseable ignoredEvents = overrideField(messageService, "eventsService", stubEvents)) {

            messageService.addSync("job-no-email", "t1", MsgTypeEnum.STARTED, "", Level.INFO, owner);
            messageService.addInspect("inspect-no-email", "i1", MsgTypeEnum.INSPECT_VALUE, Level.WARN, owner);
            messageService.addMigration("mig-paused", "t2", MsgTypeEnum.PAUSED, Level.INFO, owner);
            awaitNotificationExecutorIdle();
            assertEquals(0L, mongoTemplate.getCollection(COLL_MESSAGE).countDocuments(new Document("user_id", owner.getUserId())));

            com.tapdata.tm.user.entity.Notification userNotif = new com.tapdata.tm.user.entity.Notification();
            userNotif.setStoppedByError(new com.tapdata.tm.user.entity.StoppedByError(true, false, false));
            owner.setNotification(userNotif);
            messageService.addMigration("mig-paused-with-user-pref", "t2p", MsgTypeEnum.PAUSED, Level.INFO, owner);
            awaitNotificationExecutorIdle();
            messageService.addMigration("mig-deleted-with-user-pref", "t2d", MsgTypeEnum.DELETED, Level.INFO, owner);
            awaitNotificationExecutorIdle();
            verify(stubMail, never()).sendHtmlMail(anyList(), anyString(), anyString(), any(), any(), anyString());

            owner.setNotification(null);
            messageService.add("job-8arg", "srv-8arg", MsgTypeEnum.STARTED, SystemEnum.SYNC, "t8", "8arg-title", Level.INFO, owner);
            assertEquals(0L, mongoTemplate.getCollection(COLL_MESSAGE)
                    .countDocuments(new Document("user_id", owner.getUserId()).append("sourceId", "t8")),
                    "8 参数 add 重载遇无外发通知应零写入");

            messageService.addSync("job-err", "t3", MsgTypeEnum.STOPPED_BY_ERROR, "", Level.ERROR, owner);
            Document carrier = mongoTemplate.getCollection(COLL_MESSAGE)
                    .find(new Document("user_id", owner.getUserId()).append("msg", MsgTypeEnum.STOPPED_BY_ERROR.getValue()))
                    .first();
            assertTrue(carrier != null && Boolean.TRUE.equals(carrier.getBoolean("isDeleted")));
            verify(stubMail).sendHtmlMail(anyList(), anyString(), anyString(), any(), any(), anyString());
            verify(stubEvents).recordEvents(anyString(), anyString(), anyString(), anyString(), anyString(),
                    any(SendStatus.class), anyInt(), anyString());

            MessageDto agentDto = new MessageDto();
            agentDto.setMsg(MsgTypeEnum.CONNECTED.getValue());
            agentDto.setMessageMetadata("{\"name\":\"agent-x\",\"id\":\"a1\"}");
            messageService.add(agentDto, owner);
            Document agentDoc = mongoTemplate.getCollection(COLL_MESSAGE)
                    .find(new Document("user_id", owner.getUserId()).append("msg", MsgTypeEnum.CONNECTED.getValue()))
                    .first();
            assertTrue(agentDoc != null && Boolean.TRUE.equals(agentDoc.getBoolean("isDeleted")));

            com.tapdata.tm.message.entity.MessageEntity alarmEntity = new com.tapdata.tm.message.entity.MessageEntity();
            alarmEntity.setMsg(MsgTypeEnum.ALARM.getValue());
            alarmEntity.setUserId(owner.getUserId());
            alarmEntity.setTitle("alarm-visible");
            messageService.addMessage(alarmEntity, owner);
            Document alarmDoc = mongoTemplate.getCollection(COLL_MESSAGE)
                    .find(new Document("user_id", owner.getUserId()).append("msg", MsgTypeEnum.ALARM.getValue()))
                    .first();
            assertTrue(alarmDoc != null && !Boolean.TRUE.equals(alarmDoc.getBoolean("isDeleted")));
        }
    }

    @Test
    @DisplayName("TM-10.4-04~08 通知中心聚合、3 Tab 联合筛选、详情追溯、未读角标、已读隔离与盘点 Root 门控")
    void shouldAggregateFilterUpdateReadStateAndInventoryNotifications() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tag = shortTag();
        UserDetail owner = auth.regularUser("tm104-notif-" + tag).user();
        UserDetail other = auth.regularUser("tm104-notif2-" + tag).user();
        UserDetail root = auth.admin("tm104-nroot-" + tag).user();
        createdUserIds.addAll(List.of(owner.getUserId(), other.getUserId(), root.getUserId()));

        long now = System.currentTimeMillis();
        ObjectId alarmA = seedRawAlarmInfo(seed, "ING", "WARNING", "TASK_INCREMENT_DELAY",
                new Date(now - 5000), new Date(now - 1000),
                new Document("taskId", new ObjectId().toHexString()).append("name", "order-sync-" + tag).append("tally", 4));
        String missingAlarmId = new ObjectId().toHexString();

        seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), owner,
                new Document("alarmEventId", alarmA.toHexString()).append("read", false).append("level", "WARNING")
                        .append("title", "order-sync-warn-1").append("createTime", new Date(now - 3000))
                        .append("messageMetadata", new Document("name", "order-sync-" + tag)));
        seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), owner,
                new Document("alarmEventId", alarmA.toHexString()).append("read", false).append("level", "WARNING")
                        .append("title", "order-sync-warn-2").append("createTime", new Date(now - 2000))
                        .append("messageMetadata", new Document("name", "order-sync-" + tag)));
        seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), owner,
                new Document("alarmEventId", alarmA.toHexString()).append("read", true).append("level", "WARNING")
                        .append("title", "order-sync-warn-3").append("createTime", new Date(now - 1000))
                        .append("messageMetadata", new Document("name", "order-sync-" + tag)));
        seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), owner,
                new Document("alarmEventId", missingAlarmId).append("read", true).append("level", "CRITICAL")
                        .append("template", "TASK_STATUS_ERROR").append("title", "missing-alarm-" + tag)
                        .append("createTime", new Date(now - 4000)));
        ObjectId legacyMsgId = seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), owner,
                new Document("read", false).append("level", "WARNING").append("title", "legacy-" + tag)
                        .append("createTime", new Date(now - 5000)));
        seedRawMessage(seed, MsgTypeEnum.EXPIRING.getValue(), owner, new Document("read", false).append("title", "license"));
        seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), other, new Document("read", false).append("title", "other"));

        seedRawDelivery(seed, alarmA.toHexString(), null, "b1", "EMAIL", "FailUser@TapData.IT",
                "FAILED", new Date(now - 2000), new Document("failureMessage", "550 rejected").append("occurrenceCountSnapshot", 3));
        seedRawDelivery(seed, alarmA.toHexString(), null, "b2", "SYSTEM", owner.getUserId(),
                "SUCCESS", new Date(now - 1000), new Document("occurrenceCountSnapshot", 5));
        seedRawDelivery(seed, missingAlarmId, null, "b9", "EMAIL", "ok@tapdata.it",
                "SUCCESS", new Date(now - 3500), new Document("occurrenceCountSnapshot", 9));

        com.tapdata.tm.Permission.service.PermissionService scopedPerm = mock(com.tapdata.tm.Permission.service.PermissionService.class);
        when(scopedPerm.checkCurrentUserHasPermission(
                com.tapdata.tm.permissions.constants.DataPermissionEnumsName.V2_NOTIFICATION_RECORD, root.getUserId()))
                .thenReturn(true);
        try (AutoCloseable ignoredPerm = isEnterpriseRuntime()
                ? (AutoCloseable) () -> {}
                : Stage9BTm10Support.overridePermissionService(moduleAccess, scopedPerm)) {
            MvcResult allRes = mockMvc.perform(asUser(get("/api/notifications").param("tab", "ALL"), owner))
                    .andExpect(status().isOk()).andReturn();
            JsonNode allData = assertMvcOk(allRes.getResponse().getContentAsString(), "tab=ALL");
            assertEquals(3, allData.path("total").asInt(), "非 ALARM 消息不得进入通知中心");
            JsonNode firstItem = allData.path("items").get(0);
            assertEquals(alarmA.toHexString(), firstItem.path("id").asText());
            assertEquals(3, firstItem.path("notificationCount").asInt());

            JsonNode missingItem = findItemById(allData.path("items"), missingAlarmId);
            assertTrue(missingItem.path("alarmEventMissing").asBoolean());
            assertEquals("TASK_STATUS_ERROR", missingItem.path("metric").asText());
            assertEquals(9, missingItem.path("occurrenceCount").asInt());
            JsonNode missingFirst = missingItem.path("firstOccurrenceTime");
            assertTrue(missingFirst.isMissingNode() || missingFirst.isNull(),
                    "告警事件缺失时 firstOccurrenceTime 必须为空: " + missingItem);

            JsonNode legacyItem = findItemById(allData.path("items"), "msg:" + legacyMsgId.toHexString());
            assertTrue(legacyItem.path("legacy").asBoolean());

            MvcResult unreadRes = mockMvc.perform(asUser(get("/api/notifications").param("tab", "UNREAD"), owner))
                    .andExpect(status().isOk()).andReturn();
            assertEquals(2, assertMvcOk(unreadRes.getResponse().getContentAsString(), "tab=UNREAD").path("total").asInt());

            MvcResult conflictRes = mockMvc.perform(asUser(get("/api/notifications")
                            .param("tab", "UNREAD").param("read", "true"), owner))
                    .andExpect(status().isOk()).andReturn();
            assertEquals(0, assertMvcOk(conflictRes.getResponse().getContentAsString(), "tab=UNREAD&read=true").path("total").asInt());

            MvcResult failedRes = mockMvc.perform(asUser(get("/api/notifications")
                            .param("tab", "FAILED")
                            .param("channel", "EMAIL")
                            .param("recipient", "failuser@tapdata.it")
                            .param("metric", "TASK_INCREMENT_DELAY")
                            .param("keyword", "order-sync-" + tag), owner))
                    .andExpect(status().isOk()).andReturn();
            assertEquals(1, assertMvcOk(failedRes.getResponse().getContentAsString(), "tab=FAILED 多维筛选").path("total").asInt());

            MvcResult unreadCount = mockMvc.perform(asUser(get("/api/notifications/unread-count"), owner))
                    .andExpect(status().isOk()).andReturn();
            assertEquals(2L, assertMvcOk(unreadCount.getResponse().getContentAsString(), "unread-count").asLong());

            MvcResult detailRes = mockMvc.perform(asUser(get("/api/notifications/{id}", alarmA.toHexString()), owner))
                    .andExpect(status().isOk()).andReturn();
            JsonNode batches = assertMvcOk(detailRes.getResponse().getContentAsString(), "通知详情").path("batches");
            assertEquals(2, batches.size());
            assertEquals("b2", batches.get(0).path("batchId").asText());
            assertEquals("b1", batches.get(1).path("batchId").asText());

            MvcResult badDetail = mockMvc.perform(asUser(get("/api/notifications/msg:invalid"), owner)).andReturn();
            assertEquals("Notification.NotFound", extractCode(badDetail.getResponse().getContentAsString()));

            MvcResult previewRes = mockMvc.perform(asUser(get("/api/notifications/read-state/preview")
                            .param("read", "true"), owner))
                    .andExpect(status().isOk()).andReturn();
            assertEquals(2, assertMvcOk(previewRes.getResponse().getContentAsString(), "preview 忽略列表 read").path("count").asInt());

            MvcResult badBatch = mockMvc.perform(asUser(patch("/api/notifications/read-state")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(toJson(Map.of("read", true, "ids", List.of()))), owner))
                    .andReturn();
            assertEquals("IllegalArgument", extractCode(badBatch.getResponse().getContentAsString()));

            MvcResult nullReadBatch = mockMvc.perform(asUser(patch("/api/notifications/read-state")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(toJson(Map.of("ids", List.of(alarmA.toHexString())))), owner))
                    .andReturn();
            assertEquals("IllegalArgument", extractCode(nullReadBatch.getResponse().getContentAsString()));

            List<String> overLimitIds = IntStream.range(0, 1001).mapToObj(i -> new ObjectId().toHexString()).toList();
            MvcResult overLimitBatch = mockMvc.perform(asUser(patch("/api/notifications/read-state")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(toJson(Map.of("read", true, "ids", overLimitIds))), owner))
                    .andReturn();
            assertEquals("IllegalArgument", extractCode(overLimitBatch.getResponse().getContentAsString()));

            MvcResult rootListView = mockMvc.perform(asUser(get("/api/notifications")
                            .param("tab", "ALL")
                            .param("alarmEventId", alarmA.toHexString()), root))
                    .andExpect(status().isOk()).andReturn();
            JsonNode rootAlarmItem = assertMvcOk(rootListView.getResponse().getContentAsString(), "管理员查看他人通知").path("items").get(0);
            assertFalse(rootAlarmItem.path("readable").asBoolean(), "管理员查看他人通知 readable 必须为 false");

            mockMvc.perform(asUser(patch("/api/notifications/{id}/read-state", alarmA.toHexString())
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(toJson(Map.of("read", true))), owner))
                    .andExpect(status().isOk());
            assertEquals(0L, mongoTemplate.getCollection(COLL_MESSAGE).countDocuments(
                    new Document("alarmEventId", alarmA.toHexString()).append("user_id", owner.getUserId()).append("read", false)));
            awaitUntil(Duration.ofSeconds(5),
                    () -> mongoTemplate.getCollection(COLL_USER_LOG).countDocuments(new Document("user_id", owner.getUserId())) >= 1,
                    "标已读应写入 UserLogs 审计记录");

            mockMvc.perform(asUser(patch("/api/notifications/{id}/read-state", alarmA.toHexString())
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(toJson(Map.of("read", false))), owner))
                    .andExpect(status().isOk());
            Document unreadDoc = mongoTemplate.getCollection(COLL_MESSAGE)
                    .find(new Document("alarmEventId", alarmA.toHexString()).append("user_id", owner.getUserId())).first();
            assertNull(unreadDoc.get("readAt"));

            mockMvc.perform(asUser(patch("/api/notifications/{id}/read-state", alarmA.toHexString())
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(toJson(Map.of("read", true))), root))
                    .andExpect(status().isOk());
            assertEquals(3L, mongoTemplate.getCollection(COLL_MESSAGE).countDocuments(
                    new Document("alarmEventId", alarmA.toHexString()).append("user_id", owner.getUserId()).append("read", false)),
                    "管理员执行标已读不得改写他人消息");

            MvcResult nonRootInv = mockMvc.perform(asUser(get("/api/notifications/system-notification-inventory"), owner))
                    .andReturn();
            assertEquals("NotAuthorized", extractCode(nonRootInv.getResponse().getContentAsString()));

            MvcResult rootInv = mockMvc.perform(asUser(get("/api/notifications/system-notification-inventory"), root))
                    .andExpect(status().isOk()).andReturn();
            JsonNode invItems = assertMvcOk(rootInv.getResponse().getContentAsString(), "Root 盘点");
            assertTrue(invItems.isArray() && invItems.size() >= 1);
        }
    }

    @Test
    @DisplayName("TM-10.4-09 黑名单精确邮箱/手机号、Regex 匹配、禁用项排除及非法正则容错")
    void shouldMatchBlacklistAndTolerateInvalidRegex() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tag = shortTag();
        String blockedEmail = "deny-" + tag + "@tapdata.it";
        String disabledEmail = "allow-" + tag + "@tapdata.it";
        String blockedPhone = "1380000" + tag.substring(0, 4);
        String regexEmail = "spam-" + tag + "@evil.local";

        seedRawBlacklist(seed, new Document("type", "Email").append("email", blockedEmail).append("enable", true));
        seedRawBlacklist(seed, new Document("type", "Email").append("email", disabledEmail).append("enable", false));
        seedRawBlacklist(seed, new Document("type", "Phone").append("countryCode", "86").append("phone", blockedPhone).append("enable", true));
        seedRawBlacklist(seed, new Document("type", "Regex").append("expression", "[invalid(").append("enable", true));
        seedRawBlacklist(seed, new Document("type", "Regex").append("expression", ".*-" + tag + "@evil\\.local").append("enable", true));

        UserDetail caller = auth.regularUser("tm104-bl-" + tag).user();
        assertTrue(blacklistService.inBlacklist(blockedEmail));
        assertFalse(blacklistService.inBlacklist(disabledEmail));
        assertTrue(blacklistService.inBlacklist("86", blockedPhone));
        assertTrue(blacklistService.inBlacklist(regexEmail), "非法正则不得中断同集合后续有效正则匹配");

        MvcResult emailRes = mockMvc.perform(asUser(get("/api/Messages/blacklist")
                        .param("type", "email").param("to", blockedEmail), caller))
                .andExpect(status().isOk()).andReturn();
        assertTrue(assertMvcOk(emailRes.getResponse().getContentAsString(), "blacklist email").asBoolean());

        MvcResult phoneRes = mockMvc.perform(asUser(get("/api/Messages/blacklist")
                        .param("type", "phone").param("to", blockedPhone), caller))
                .andExpect(status().isOk()).andReturn();
        assertTrue(assertMvcOk(phoneRes.getResponse().getContentAsString(), "blacklist phone").asBoolean());

        MvcResult otherType = mockMvc.perform(asUser(get("/api/Messages/blacklist")
                        .param("type", "webhook").param("to", blockedEmail), caller))
                .andExpect(status().isOk()).andReturn();
        assertFalse(assertMvcOk(otherType.getResponse().getContentAsString(), "blacklist unknown type").asBoolean());
    }

    @Test
    @DisplayName("TM-10.4-10 云版每日邮件频控 checkMessageLimit / checkSending 真 Mongo 计数")
    void shouldEnforceCloudDailyMailLimit() {
        UserDetail owner = auth.regularUser("tm104-limit-" + shortTag()).user();
        createdUserIds.add(owner.getUserId());

        seed.forceBuildProfile("CLOUD");
        seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), owner, new Document("isSend", true).append("createTime", new Date()));
        seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), owner, new Document("isSend", true).append("createTime", new Date()));
        seedRawMessage(seed, MsgTypeEnum.ALARM.getValue(), owner,
                new Document("isSend", true).append("createTime", new Date(System.currentTimeMillis() - 48 * 3600_000L)));

        assertEquals(2L, messageService.checkMessageLimit(owner));
        try (SystemPropertyGuard ignored = SystemPropertyGuard.set("cloud_mail_limit", "2")) {
            assertFalse(messageService.checkSending(owner), "当日已发达到上限时应拒绝继续发信");
        }
        try (SystemPropertyGuard ignored = SystemPropertyGuard.set("cloud_mail_limit", "3")) {
            assertTrue(messageService.checkSending(owner));
        }
    }

    @Test
    @DisplayName("TM-10.4-11 / TM-10.4-12 Agent 批量离线熔断触发与 CircuitBreakerRecoveryService 阈值恢复")
    void shouldTriggerCircuitBreakerAndRecoverWhenAgentsReturn() throws Exception {
        UserDetail owner = auth.regularUser("tm104-cb-" + shortTag()).user();
        createdUserIds.add(owner.getUserId());
        Date windowStart = new Date(System.currentTimeMillis() - 60_000L);

        ObjectId m1 = seedRawMessage(seed, MsgTypeEnum.CONNECTION_INTERRUPTED.getValue(), owner,
                new Document("system", SystemEnum.AGENT.getValue()).append("isSend", false).append("createTime", new Date()));
        ObjectId m2 = seedRawMessage(seed, MsgTypeEnum.CONNECTION_INTERRUPTED.getValue(), owner,
                new Document("system", SystemEnum.AGENT.getValue()).append("isSend", false).append("createTime", new Date()));

        CircuitBreakerRecoveryService mockCb = mock(CircuitBreakerRecoveryService.class);
        try (InProcessHttpMockServer http = InProcessHttpMockServer.startHttp();
             SystemPropertyGuard ignoredThreshold = SystemPropertyGuard.set("offline_agent_count", "2");
             AutoCloseable ignoredCb = overrideField(messageService, "circuitBreakerRecoveryService", mockCb)) {
            http.whenPost("/feishu", InProcessHttpMockServer.ResponseSpec.json(200, "{\"ok\":true}"));

            messageService.checkAagentConnectedMessage(windowStart, 10L, http.url("/feishu"));
            assertTrue(findMessageDoc(m1).getBoolean("isSend"));
            assertTrue(findMessageDoc(m2).getBoolean("isSend"));
            assertEquals(1, http.requestsForPath("/feishu").size());
            assertTrue(http.requestsForPath("/feishu").get(0).body().contains("red"));
            verify(mockCb).checkServiceStatus(10L, http.url("/feishu"));
        }

        ObjectId m3 = seedRawMessage(seed, MsgTypeEnum.CONNECTION_INTERRUPTED.getValue(), owner,
                new Document("system", SystemEnum.AGENT.getValue()).append("isSend", false).append("createTime", new Date()));
        seed.forceBuildProfile("DAAS");
        try (InProcessHttpMockServer http = InProcessHttpMockServer.startHttp();
             SystemPropertyGuard ignoredThreshold = SystemPropertyGuard.set("offline_agent_count", "5")) {
            messageService.checkAagentConnectedMessage(windowStart, 10L, http.url("/feishu"));
            assertEquals(0, http.requestsForPath("/feishu").size(), "低于阈值不得触发熔断");
            assertFalse(findMessageDoc(m3).getBoolean("isSend"));
        }

        WorkerService stubWorkers = mock(WorkerService.class);
        when(stubWorkers.getAvailableAgentCount()).thenReturn(9L, 10L);
        java.lang.reflect.Method checkMethod = CircuitBreakerRecoveryService.class
                .getDeclaredMethod("checkAvailableAgentCount", Long.class);
        checkMethod.setAccessible(true);

        org.springframework.context.support.GenericApplicationContext tmpCtx =
                new org.springframework.context.support.GenericApplicationContext();
        tmpCtx.registerBean(WorkerService.class, () -> stubWorkers);
        tmpCtx.refresh();
        var prevCtx = com.tapdata.tm.utils.SpringContextHelper.applicationContext;
        com.tapdata.tm.utils.SpringContextHelper.applicationContext = tmpCtx;
        try (InProcessHttpMockServer http = InProcessHttpMockServer.startHttp()) {
            http.whenPost("/recover", InProcessHttpMockServer.ResponseSpec.json(200, "{\"ok\":true}"));

            for (String invalidThreshold : List.of("invalid", "0", "-0.5", "1.5")) {
                try (SystemPropertyGuard ignoredInvalid = SystemPropertyGuard.set("circuit_breaker_recovery_threshold", invalidThreshold)) {
                    when(stubWorkers.getAvailableAgentCount()).thenReturn(9L, 10L);
                    assertFalse((Boolean) checkMethod.invoke(AopTestUtils.getUltimateTargetObject(circuitBreakerRecoveryService), 10L),
                            "阈值=" + invalidThreshold + " 应回退 0.95，9 < ceil(9.5) 返回 false");
                    assertTrue((Boolean) checkMethod.invoke(AopTestUtils.getUltimateTargetObject(circuitBreakerRecoveryService), 10L),
                            "阈值=" + invalidThreshold + " 回退 0.95 后 10 >= ceil(9.5) 返回 true");
                }
            }

            Object cbTarget = AopTestUtils.getUltimateTargetObject(circuitBreakerRecoveryService);
            AtomicBoolean checkTask = (AtomicBoolean) ReflectionTestUtils.getField(cbTarget, "checkTask");
            AtomicLong available = new AtomicLong(5L);
            AtomicInteger polls = new AtomicInteger();
            when(stubWorkers.getAvailableAgentCount()).thenAnswer(inv -> {
                polls.incrementAndGet();
                return available.get();
            });

            circuitBreakerRecoveryService.checkServiceStatus(10L, http.url("/recover"));
            awaitUntil(Duration.ofSeconds(5), () -> polls.get() >= 1, "等待未恢复轮询至少执行 1 次");
            assertEquals(0, http.requestsForPath("/recover").size(), "未达恢复阈值时不得发送恢复通知");
            assertFalse(checkTask.get(), "未恢复时 checkTask 应保持 false");
            ScheduledFuture<?> firstFuture = (ScheduledFuture<?>) ReflectionTestUtils.getField(cbTarget, "scheduledFuture");
            circuitBreakerRecoveryService.checkServiceStatus(10L, http.url("/recover"));
            ScheduledFuture<?> secondFuture = (ScheduledFuture<?>) ReflectionTestUtils.getField(cbTarget, "scheduledFuture");
            org.junit.jupiter.api.Assertions.assertSame(firstFuture, secondFuture, "重入调用不得创建第二个调度任务");
            assertEquals(0, http.requestsForPath("/recover").size(), "重入调用不得误发恢复通知");

            if (firstFuture != null) {
                firstFuture.cancel(true);
                ReflectionTestUtils.setField(cbTarget, "scheduledFuture", null);
            }
            checkTask.set(true);
            available.set(10L);
            circuitBreakerRecoveryService.checkServiceStatus(10L, http.url("/recover"));
            awaitUntil(Duration.ofSeconds(5), checkTask::get, "恢复后应自动复位 checkTask=true");
            assertEquals(1, http.requestsForPath("/recover").size(), "恢复后应精确触发 1 次恢复回调");
            assertTrue(http.requestsForPath("/recover").get(0).body().contains("green"));
        } finally {
            com.tapdata.tm.utils.SpringContextHelper.applicationContext = prevCtx;
            tmpCtx.close();
        }
    }

    @Test
    @DisplayName("TM-10.4-13 / TM-10.4-14 社区版 tm-oss SmsService 7 入口抛不支持与企业版未配凭据门控")
    void shouldRejectAllSmsMethodsInOssEdition() {
        if (!isEnterpriseRuntime()) {
            assertEquals("TapOssNonSupportFunctionException",
                    assertThrows(BizException.class, () -> smsService.enableSms()).getErrorCode());
            assertEquals("TapOssNonSupportFunctionException",
                    assertThrows(BizException.class, () -> smsService.getType()).getErrorCode());
            assertEquals("TapOssNonSupportFunctionException",
                    assertThrows(BizException.class, () -> smsService.sendShortMessage("T1", "13800000000", "agent", "j1")).getErrorCode());
            assertEquals("TapOssNonSupportFunctionException",
                    assertThrows(BizException.class, () -> smsService.sendShortMessage("T1", "13800000000", "{}")).getErrorCode());
            assertEquals("TapOssNonSupportFunctionException",
                    assertThrows(BizException.class, () -> smsService.getTemplateCode(new MessageDto())).getErrorCode());
            assertEquals("TapOssNonSupportFunctionException",
                    assertThrows(BizException.class, () -> smsService.getTemplateCode(MsgTypeEnum.STOPPED_BY_ERROR)).getErrorCode());
            assertEquals("TapOssNonSupportFunctionException",
                    assertThrows(BizException.class, () -> smsService.getTemplateCode("stoppedByError")).getErrorCode());
        } else {
            assertFalse(smsService.enableSms());
            assertEquals("sms", smsService.getType());
            SendStatus status = smsService.sendShortMessage(SmsService.CONNECTED, "13800000000", SystemEnum.AGENT.getValue(), "agent-1");
            assertEquals("false", status.getStatus());
            assertEquals(SmsService.CONNECTED, smsService.getTemplateCode(MsgTypeEnum.CONNECTED));
            assertEquals(SmsService.JOB_ERROR_STOP, smsService.getTemplateCode(MsgTypeEnum.STOPPED_BY_ERROR));
            assertEquals(SmsService.TEMPLATE_PARAM_AGENT_NAME, SmsService.getTelParamNameByMessageSystem(SystemEnum.AGENT.getValue()));
            assertEquals(SmsService.TEMPLATE_PARAM_JOB_NAME, SmsService.getTelParamNameByMessageSystem(SystemEnum.MIGRATION.getValue()));
        }
    }

    private Document findMessageDoc(ObjectId id) {
        return mongoTemplate.getCollection(COLL_MESSAGE).find(new Document("_id", id)).first();
    }

    private static JsonNode findItemById(JsonNode items, String id) {
        for (JsonNode item : items) {
            if (id.equals(item.path("id").asText())) {
                return item;
            }
        }
        throw new AssertionError("未找到目标通知记录 id=" + id + ", items=" + items);
    }
}
