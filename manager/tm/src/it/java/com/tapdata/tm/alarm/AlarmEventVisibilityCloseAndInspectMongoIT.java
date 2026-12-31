package com.tapdata.tm.alarm;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.alarm.service.AlarmService;
import com.tapdata.tm.base.aop.MeasureAOP;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.alarm.AlarmStatusEnum;
import com.tapdata.tm.commons.alarm.Level;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.metrics.MetricCons;
import com.tapdata.tm.commons.task.constant.AlarmKeyEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.alarm.AlarmRuleDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.userGroup.service.UserGroupService;
import com.tapdata.tm.utils.TimeUtil;
import io.tapdata.common.sample.request.Sample;
import io.tapdata.common.sample.request.SampleRequest;
import io.tapdata.testsupport.util.ItAssertions;
import org.aspectj.lang.JoinPoint;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MvcResult;

import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.IntStream;

import static com.tapdata.tm.alarm.Stage9BTm10Support.COLL_USER_LOG;
import static com.tapdata.tm.alarm.Stage9BTm10Support.assertMvcOk;
import static com.tapdata.tm.alarm.Stage9BTm10Support.extractCode;
import static com.tapdata.tm.alarm.Stage9BTm10Support.overrideField;
import static com.tapdata.tm.alarm.Stage9BTm10Support.seedRawAlarmInfo;
import static com.tapdata.tm.alarm.Stage9BTm10Support.seedRawDelivery;
import static com.tapdata.tm.alarm.Stage9BTm10Support.seedRawInspect;
import static com.tapdata.tm.alarm.Stage9BTm10Support.seedRawTask;
import static com.tapdata.tm.alarm.Stage9BTm10Support.seedRawUserGroup;
import static com.tapdata.tm.alarm.Stage9BTm10Support.shortTag;
import static com.tapdata.tm.alarm.Stage9BTm10Support.toJson;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Tag("tm-l1")
@DisplayName("TM-10.6 告警全览统计、新旧关闭权限解耦、删组前快照与 MeasureAOP 防误报 L1 集成测试")
class AlarmEventVisibilityCloseAndInspectMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private UserGroupService userGroupService;

    @Autowired
    private MeasureAOP measureAOP;

    @Autowired
    private AlarmService alarmService;

    @Autowired
    private PermissionService permissionService;

    @Autowired
    private com.tapdata.tm.permissions.service.ModuleAccess moduleAccess;

    private final List<String> createdUserIds = new ArrayList<>();

    @AfterEach
    void cleanupAuditLogs() {
        if (!createdUserIds.isEmpty()) {
            mongoTemplate.getCollection(COLL_USER_LOG)
                    .deleteMany(new Document("user_id", new Document("$in", createdUserIds)));
            createdUserIds.clear();
        }
    }

    @Test
    @DisplayName("TM-10.6-07 Admin 全览全部告警事件、四项统计排除 ENGINE_ONLINE、notified 聚合筛选与云版隔离")
    void shouldListStatsFilterByNotifiedAndIsolateCloudScope() throws Exception {
        String tag = shortTag();
        UserDetail admin = auth.admin("tm106-adm-" + tag).user();
        UserDetail member = auth.regularUser("tm106-mem-" + tag).user();
        UserDetail other = auth.regularUser("tm106-oth-" + tag).user();
        ObjectId ownTaskId = seedRawTask(seed, "own-task-" + tag, TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_MIGRATE, member, null);
        ObjectId otherTaskId = seedRawTask(seed, "oth-task-" + tag, TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_SYNC, other, null);
        seedRawInspect(seed, "own-ins-" + tag, member, null);

        seed.forceBuildProfile("DAAS");
        seed.forceBuildProfile("DAAS");
        MvcResult beforeStatsRes = mockMvc.perform(asUser(get("/api/alarms/stats"), admin))
                .andExpect(status().isOk()).andReturn();
        JsonNode beforeStats = assertMvcOk(beforeStatsRes.getResponse().getContentAsString(), "基线 /api/alarms/stats");

        Date now = new Date();
        Date yesterday = new Date(System.currentTimeMillis() - 36 * 3600_000L);
        ObjectId aTaskIng = seedRawAlarmInfo(seed, "ING", "CRITICAL", "TASK_STATUS_ERROR", now, now,
                new Document("taskId", ownTaskId.toHexString()).append("name", "own-task-" + tag).append("summary", "SUM-" + tag));
        ObjectId aOtherTask = seedRawAlarmInfo(seed, "ING", "WARNING", "TASK_INCREMENT_DELAY", now, now,
                new Document("taskId", otherTaskId.toHexString()).append("name", "oth-task-" + tag));
        seedRawAlarmInfo(seed, "RECOVER", "RECOVERY", "ENGINE_OFFLINE", yesterday, now,
                new Document("agentId", "eng-" + tag).append("recoveryTime", now));
        seedRawAlarmInfo(seed, "RECOVER", "RECOVERY", "ENGINE_ONLINE", now, now,
                new Document("agentId", "eng-" + tag).append("recoveryTime", now));
        seedRawDelivery(seed, aTaskIng.toHexString(), null, "b1", "EMAIL", "ops@tapdata.it", "FAILED", now, null);

        MvcResult statsRes = mockMvc.perform(asUser(get("/api/alarms/stats"), admin))
                .andExpect(status().isOk()).andReturn();
        JsonNode stats = assertMvcOk(statsRes.getResponse().getContentAsString(), "Admin /api/alarms/stats");
        assertEquals(beforeStats.path("alarming").asLong() + 2L, stats.path("alarming").asLong());
        assertEquals(beforeStats.path("severe").asLong() + 1L, stats.path("severe").asLong());
        assertEquals(beforeStats.path("todayNew").asLong() + 3L, stats.path("todayNew").asLong());
        assertEquals(beforeStats.path("todayRecovered").asLong() + 1L, stats.path("todayRecovered").asLong(),
                "ENGINE_ONLINE 不得计入 todayRecovered");

        MvcResult failedNotified = mockMvc.perform(asUser(get("/api/alarms")
                        .param("notified", "FAILED")
                        .param("keyword", "own-task-" + tag), admin))
                .andExpect(status().isOk()).andReturn();
        JsonNode failedData = assertMvcOk(failedNotified.getResponse().getContentAsString(), "notified=FAILED 聚合分页");
        assertEquals(1, failedData.path("total").asInt());
        assertEquals(aTaskIng.toHexString(), failedData.path("items").get(0).path("id").asText());

        MvcResult detailRes = mockMvc.perform(asUser(get("/api/alarms/{id}", aTaskIng.toHexString()), admin))
                .andExpect(status().isOk()).andReturn();
        JsonNode detail = assertMvcOk(detailRes.getResponse().getContentAsString(), "Admin 详情");
        assertEquals("SUM-" + tag, detail.path("summary").asText());

        if (!isEnterpriseRuntime()) {
            PermissionService denyAlarm = mock(PermissionService.class);
            when(denyAlarm.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_ALARM_EVENT, member.getUserId()))
                    .thenReturn(false);
            try (AutoCloseable ignoredPerm = Stage9BTm10Support.overridePermissionService(moduleAccess, denyAlarm)) {
                MvcResult deniedList = mockMvc.perform(asUser(get("/api/alarms"), member)).andReturn();
                assertEquals("NotAuthorized", extractCode(deniedList.getResponse().getContentAsString()));
            }
        } else {
            MvcResult deniedList = mockMvc.perform(asUser(get("/api/alarms"), member)).andReturn();
            assertEquals("NotAuthorized", extractCode(deniedList.getResponse().getContentAsString()));
        }

        seed.forceBuildProfile("CLOUD");
        seed.seedUserPermissions(member, DataPermissionEnumsName.V2_ALARM_EVENT);
        MvcResult cloudDetailDenied = mockMvc.perform(asUser(get("/api/alarms/{id}", aOtherTask.toHexString()), member))
                .andReturn();
        assertEquals("Alarm.NotFound", extractCode(cloudDetailDenied.getResponse().getContentAsString()));
    }

    @Test
    @DisplayName("TM-10.6-08 新旧关闭告警接口权限解耦、上限校验、可见裁剪与逐项审计契约")
    void shouldDecoupleClosePermissionsAndAuditOnlyClosedAlarms() throws Exception {
        String tag = shortTag();
        UserDetail viewOnly = auth.userWithPermissions("tm106-view-" + tag, DataPermissionEnumsName.V2_ALARM_EVENT).user();
        UserDetail closer = auth.admin("tm106-close-" + tag).user();
        createdUserIds.addAll(List.of(viewOnly.getUserId(), closer.getUserId()));

        seed.forceBuildProfile("DAAS");
        Date now = new Date();
        ObjectId a1 = seedRawAlarmInfo(seed, "ING", "WARNING", "TASK_STATUS_ERROR", now, now,
                new Document("taskId", new ObjectId().toHexString()));

        if (!isEnterpriseRuntime()) {
            PermissionService viewOnlyPerm = mock(PermissionService.class);
            when(viewOnlyPerm.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_ALARM_EVENT, viewOnly.getUserId()))
                    .thenReturn(true);
            when(viewOnlyPerm.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_ALARM_EVENT_ACK_CLOSE, viewOnly.getUserId()))
                    .thenReturn(false);
            try (AutoCloseable ignoredPerm = Stage9BTm10Support.overridePermissionService(moduleAccess, viewOnlyPerm)) {
                MvcResult newDenied = mockMvc.perform(asUser(post("/api/alarms/close")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(toJson(List.of(a1.toHexString()))), viewOnly))
                        .andReturn();
                assertEquals("NotAuthorized", extractCode(newDenied.getResponse().getContentAsString()));

                MvcResult oldDenied = mockMvc.perform(asUser(post("/api/alarm/close")
                                .param("ids", a1.toHexString()), viewOnly))
                        .andReturn();
                assertEquals("NotAuthorized", extractCode(oldDenied.getResponse().getContentAsString()));
            }
        } else {
            MvcResult newDenied = mockMvc.perform(asUser(post("/api/alarms/close")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(toJson(List.of(a1.toHexString()))), viewOnly))
                    .andReturn();
            assertEquals("NotAuthorized", extractCode(newDenied.getResponse().getContentAsString()));

            MvcResult oldDenied = mockMvc.perform(asUser(post("/api/alarm/close")
                            .param("ids", a1.toHexString()), viewOnly))
                    .andReturn();
            assertEquals("NotAuthorized", extractCode(oldDenied.getResponse().getContentAsString()));
        }

        MvcResult emptyClose = mockMvc.perform(asUser(post("/api/alarms/close")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("[]"), closer))
                .andReturn();
        assertEquals("IllegalArgument", extractCode(emptyClose.getResponse().getContentAsString()));

        List<String> tooMany = IntStream.range(0, 1001).mapToObj(i -> new ObjectId().toHexString()).toList();
        MvcResult overLimit = mockMvc.perform(asUser(post("/api/alarms/close")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(toJson(tooMany)), closer))
                .andReturn();
        assertEquals("IllegalArgument", extractCode(overLimit.getResponse().getContentAsString()));

        MvcResult missingBatch = mockMvc.perform(asUser(post("/api/alarms/close")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(toJson(List.of(a1.toHexString(), new ObjectId().toHexString()))), closer))
                .andReturn();
        assertEquals("Alarm.NotFound", extractCode(missingBatch.getResponse().getContentAsString()));

        Object alarmEventService = webApplicationContext.getBean("alarmEventQueryService");
        Object alarmControllerBean = webApplicationContext.getBean("alarmController");
        AlarmService stubClose = mock(AlarmService.class);
        com.tapdata.tm.alarm.entity.AlarmInfo found = new com.tapdata.tm.alarm.entity.AlarmInfo();
        found.setId(a1);
        when(stubClose.query(any())).thenReturn(List.of(found));

        try (AutoCloseable ignored1 = overrideField(alarmEventService, "alarmService", stubClose);
             AutoCloseable ignored2 = overrideField(alarmControllerBean, "alarmService", stubClose)) {
            MvcResult partialLegacy = mockMvc.perform(asUser(post("/api/alarm/close")
                            .param("ids", a1.toHexString(), "bad-id"), closer))
                    .andExpect(status().isOk()).andReturn();
            JsonNode results = assertMvcOk(partialLegacy.getResponse().getContentAsString(), "旧接口逐项返回");
            assertEquals(2, results.size());
            assertEquals(a1.toHexString(), results.get(0).path("id").asText());
            assertEquals("ok", results.get(0).path("code").asText());
            assertEquals("Alarm.NotFound", results.get(1).path("code").asText());
            verify(stubClose).close(new String[]{a1.toHexString()}, closer);
            awaitUntil(java.time.Duration.ofSeconds(5),
                    () -> mongoTemplate.getCollection(COLL_USER_LOG)
                            .countDocuments(new Document("user_id", closer.getUserId()).append("objectId", a1.toHexString())) >= 1
                            || mongoTemplate.getCollection(COLL_USER_LOG)
                            .countDocuments(new Document("user_id", closer.getUserId()).append("sourceId", a1)) >= 1,
                    "旧接口关闭成功项应写入 UserLogs 审计记录");
        }
    }

    @Test
    @DisplayName("TM-10.6-09 删组拦截未删子组成员、删前捕获影响快照写审计与缺 gid 存量组安全删除")
    void shouldBlockDeleteWithUsersAndCaptureImpactBeforeDelete() throws Exception {
        String tag = shortTag();
        UserDetail admin = auth.admin("tm106-grp-" + tag).user();
        createdUserIds.add(admin.getUserId());

        ObjectId parentGrp = seedRawUserGroup(seed, "parent-" + tag, "G" + tag, null, null, admin);
        ObjectId childGrp = seedRawUserGroup(seed, "child-" + tag, "G" + tag + "01", parentGrp.toHexString(), "G" + tag, admin);
        ObjectId noGidGrp = seedRawUserGroup(seed, "nogid-" + tag, null, null, null, admin);

        UserDetail member = auth.regularUser("tm106-gm-" + tag).user();
        mongoTemplate.getCollection(TmTestData.COLL_USER).updateOne(
                new Document("_id", new ObjectId(member.getUserId())),
                new Document("$set", new Document("listtags", List.of(
                        new Document("id", childGrp.toHexString()).append("gid", "G" + tag + "01")))));

        BizException blocked = assertThrows(BizException.class,
                () -> userGroupService.deleteById(parentGrp, admin));
        assertEquals("UserGroup.Exists.User", blocked.getErrorCode());

        AlarmService stubImpact = mock(AlarmService.class);
        com.tapdata.tm.commons.task.dto.alarm.AlarmImpactView impact = new com.tapdata.tm.commons.task.dto.alarm.AlarmImpactView();
        impact.setAffectedTasks(2);
        impact.setHighRiskTasks(1);
        when(stubImpact.groupAlarmImpact(noGidGrp.toHexString())).thenAnswer(inv -> {
            assertNotNull(mongoTemplate.getCollection(TmTestData.COLL_USER_GROUP)
                    .find(new Document("_id", noGidGrp)).first(), "影响快照必须在物理删除前读取");
            return impact;
        });

        try (AutoCloseable ignored = overrideField(userGroupService, "alarmService", stubImpact)) {
            assertTrue(userGroupService.deleteById(noGidGrp, admin));
        }

        assertNull(mongoTemplate.getCollection(TmTestData.COLL_USER_GROUP)
                .find(new Document("_id", noGidGrp)).first());
        assertNotNull(mongoTemplate.getCollection(TmTestData.COLL_USER_GROUP)
                .find(new Document("_id", parentGrp)).first(), "缺 gid 组删除不得误删其他组");
        awaitUntil(java.time.Duration.ofSeconds(5),
                () -> mongoTemplate.getCollection(COLL_USER_LOG)
                        .countDocuments(new Document("user_id", admin.getUserId()).append("objectId", noGidGrp.toHexString())) >= 1
                        || mongoTemplate.getCollection(COLL_USER_LOG)
                        .countDocuments(new Document("user_id", admin.getUserId()).append("sourceId", noGidGrp)) >= 1,
                "删除用户组应写入 UserLogs 审计记录");
        Document deleteLog = mongoTemplate.getCollection(COLL_USER_LOG)
                .find(new Document("user_id", admin.getUserId()).append("objectId", noGidGrp.toHexString()))
                .first();
        if (deleteLog == null) {
            deleteLog = mongoTemplate.getCollection(COLL_USER_LOG)
                    .find(new Document("user_id", admin.getUserId()).append("sourceId", noGidGrp))
                    .first();
        }
        assertNotNull(deleteLog);
        String logJson = deleteLog.toJson();
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#57/TBD-9B-05",
                "UserLogServiceImpl#addUserLog 转写 AuditEvent 时未传递 parameter3，导致 UserGroup 删除前捕获的告警影响快照丢失",
                "UserLogs 删除审计应保留 affectedTasks 影响快照",
                () -> assertTrue(logJson.contains("affectedTasks") && logJson.contains("highRiskTasks"),
                        "UserLogs 删除审计应保留 affectedTasks 影响快照，实际=" + logJson));
    }

    @Test
    @DisplayName("TM-10.6-10 / TM-10.6-11 TimeUtil 格式化、renderSummary 回退与 MeasureAOP 防误报/延迟与无增量告警闭环")
    void shouldDropStaleAndBlockedRunSamplesInMeasureAop() throws Exception {
        assertEquals("01:02:03", TimeUtil.secondsToHhmmss(3723L));
        com.tapdata.tm.alarm.entity.AlarmInfo raw = new com.tapdata.tm.alarm.entity.AlarmInfo();
        raw.setSummary("RAW_SUMMARY");
        assertEquals("RAW_SUMMARY", alarmService.renderSummary(raw, Locale.US));
        assertNull(alarmService.renderSummary(null, Locale.US));

        String tag = shortTag();
        UserDetail owner = auth.admin("tm106-aop-" + tag).user();
        ObjectId connId = seed.seedConnection("hb-conn-" + tag, "Mysql", "mysql-hash", Map.of(), owner);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", connId),
                new Document("$set", new Document("heartbeatEnable", true)));
        ObjectId renewingTaskId = seedRawTask(seed, "aop-renew-" + tag, TaskDto.STATUS_RENEWING, TaskDto.SYNC_TYPE_SYNC, owner,
                new Document("lastTaskRecordId", "rec-new"));
        ObjectId runningTaskId = seedRawTask(seed, "aop-run-" + tag, TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_SYNC, owner,
                new Document("lastTaskRecordId", "rec-new"));
        DatabaseNode srcNode = new DatabaseNode();
        srcNode.setId("src-node-1");
        srcNode.setName("orders-src");
        srcNode.setConnectionId(connId.toHexString());
        com.tapdata.tm.commons.task.dto.Dag dag = new com.tapdata.tm.commons.task.dto.Dag();
        dag.setNodes(List.of(srcNode));
        dag.setEdges(List.of());
        ObjectId delayTaskId = seedRawTask(seed, "aop-delay-" + tag, TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_SYNC, owner,
                new Document("lastTaskRecordId", "rec-delay")
                        .append("currentEventTimestamp", 1000L)
                        .append("dag", new Document("edges", List.of())
                                .append("nodes", List.of(new Document("id", "src-node-1")
                                        .append("type", "database")
                                        .append("name", "orders-src")
                                        .append("connectionId", connId.toHexString())))));

        SampleRequest blockedSample = taskSample(renewingTaskId.toHexString(), "rec-new", 1000L, 2000L, 3000L);
        SampleRequest staleSample = taskSample(runningTaskId.toHexString(), "rec-old", 1000L, 2000L, 3000L);
        SampleRequest freshSample = taskSample(runningTaskId.toHexString(), "rec-new", 1000L, 2000L, 4500L);

        AlarmRuleDto delayRule = new AlarmRuleDto();
        delayRule.setKey(AlarmKeyEnum.TASK_INCREMENT_DELAY);
        delayRule.setPoint(2);
        delayRule.setEqualsFlag(1);
        delayRule.setMs(1000);

        List<com.tapdata.tm.alarm.entity.AlarmInfo> savedAlarms = new ArrayList<>();
        AlarmService stubAlarm = mock(AlarmService.class);
        when(stubAlarm.getAlarmRuleDtos(any())).thenAnswer(inv -> {
            TaskDto t = inv.getArgument(0);
            if (delayTaskId.equals(t.getId())) {
                return Map.of(delayTaskId.toHexString(), List.of(delayRule));
            }
            return Map.of();
        });
        when(stubAlarm.checkOpen(any(), any(), any(), any(), any(List.class))).thenAnswer(inv -> {
            AlarmKeyEnum key = inv.getArgument(2);
            return key == AlarmKeyEnum.TASK_INCREMENT_DELAY || key == AlarmKeyEnum.TASK_SOURCE_NO_INCREMENTAL_EVENT;
        });
        when(stubAlarm.find(eq(delayTaskId.toHexString()), org.mockito.ArgumentMatchers.isNull(), eq(AlarmKeyEnum.TASK_INCREMENT_DELAY)))
                .thenAnswer(inv -> savedAlarms.stream()
                        .filter(a -> a.getMetric() == AlarmKeyEnum.TASK_INCREMENT_DELAY)
                        .toList());
        when(stubAlarm.find(eq(delayTaskId.toHexString()), eq("src-node-1"), eq(AlarmKeyEnum.TASK_SOURCE_NO_INCREMENTAL_EVENT)))
                .thenReturn(List.of());
        org.mockito.Mockito.doAnswer(inv -> {
            com.tapdata.tm.alarm.entity.AlarmInfo a = inv.getArgument(0);
            if (a.getId() == null) {
                a.setId(new ObjectId());
            }
            if (a.getFirstOccurrenceTime() == null) {
                a.setFirstOccurrenceTime(new Date());
            }
            savedAlarms.add(a);
            return null;
        }).when(stubAlarm).save(any());

        try (AutoCloseable ignored = overrideField(measureAOP, "alarmService", stubAlarm)) {
            JoinPoint jp = mock(JoinPoint.class);
            when(jp.getArgs()).thenReturn(new Object[]{List.of(blockedSample, staleSample, freshSample)});
            measureAOP.addAgentMeasurement(jp);

            assertNull(seed.findTaskDoc(renewingTaskId).get("snapshotDoneAt"), "STATUS_RENEWING 样本必须丢弃");
            assertNull(seed.findTaskDoc(renewingTaskId).get("currentEventTimestamp"));
            assertEquals(2000L, seed.findTaskDoc(runningTaskId).getLong("snapshotDoneAt"), "有效新轮次样本应回写");
            assertEquals(4500L, seed.findTaskDoc(runningTaskId).getLong("currentEventTimestamp"),
                    "旧 taskRecordId 样本不得覆盖新轮次时间戳");
            verify(stubAlarm, never()).save(any());

            SampleRequest highLag1 = lagSample(delayTaskId.toHexString(), "rec-delay", 1500L);
            SampleRequest highLag2 = lagSample(delayTaskId.toHexString(), "rec-delay", 1800L);
            when(jp.getArgs()).thenReturn(new Object[]{List.of(highLag1)});
            measureAOP.addAgentMeasurement(jp);
            assertTrue(savedAlarms.isEmpty(), "未达连续 point=2 次不得触发延迟告警");

            when(jp.getArgs()).thenReturn(new Object[]{List.of(highLag2)});
            measureAOP.addAgentMeasurement(jp);
            assertEquals(1, savedAlarms.size());
            assertEquals(AlarmStatusEnum.ING, savedAlarms.get(0).getStatus());
            assertEquals(AlarmKeyEnum.TASK_INCREMENT_DELAY, savedAlarms.get(0).getMetric());
            assertEquals(1800L, ((Number) seed.findTaskDoc(delayTaskId).get("taskIncrementDelay")).longValue());
            assertEquals(1000L, ((Number) seed.findTaskDoc(delayTaskId).get("taskIncrementDelayThreshold")).longValue());

            SampleRequest lowLag = lagSample(delayTaskId.toHexString(), "rec-delay", 200L);
            when(jp.getArgs()).thenReturn(new Object[]{List.of(lowLag)});
            measureAOP.addAgentMeasurement(jp);
            assertTrue(savedAlarms.stream().anyMatch(a -> a.getMetric() == AlarmKeyEnum.TASK_INCREMENT_DELAY
                    && a.getStatus() == AlarmStatusEnum.RECOVER));
            assertNull(seed.findTaskDoc(delayTaskId).get("taskIncrementDelay"));

            SampleRequest idleSource = nodeIdleSample(delayTaskId.toHexString(), "rec-delay", "src-node-1",
                    System.currentTimeMillis() - 125_000L);
            when(jp.getArgs()).thenReturn(new Object[]{List.of(idleSource)});
            measureAOP.addAgentMeasurement(jp);
            com.tapdata.tm.alarm.entity.AlarmInfo noInc = savedAlarms.stream()
                    .filter(a -> a.getMetric() == AlarmKeyEnum.TASK_SOURCE_NO_INCREMENTAL_EVENT)
                    .findFirst().orElse(null);
            assertNotNull(noInc, "源节点空闲超 1 分钟应触发 TASK_SOURCE_NO_INCREMENTAL_EVENT");
            String idleDuration = String.valueOf(noInc.getParam().get("idleDuration"));
            assertTrue(idleDuration.matches("\\d{2}:\\d{2}:\\d{2}"), "idleDuration 应为 HH:mm:ss 格式: " + idleDuration);
        } finally {
            measureAOP.removeObsInfoByTaskId(delayTaskId.toHexString());
            measureAOP.removeObsInfoByTaskId(runningTaskId.toHexString());
            measureAOP.removeObsInfoByTaskId(renewingTaskId.toHexString());
        }
    }

    private static SampleRequest lagSample(String taskId, String taskRecordId, long replicateLag) {
        SampleRequest req = new SampleRequest();
        Map<String, String> tags = new HashMap<>();
        tags.put(MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code());
        tags.put(MetricCons.Tags.F_TASK_ID, taskId);
        tags.put(MetricCons.Tags.F_TASK_RECORD_ID, taskRecordId);
        req.setTags(tags);
        Sample sample = new Sample();
        Map<String, Number> vs = new HashMap<>();
        vs.put(MetricCons.SS.VS.F_REPLICATE_LAG, replicateLag);
        sample.setVs(vs);
        req.setSample(sample);
        return req;
    }

    private static SampleRequest nodeIdleSample(String taskId, String taskRecordId, String nodeId, long lastCapturedAt) {
        SampleRequest req = new SampleRequest();
        Map<String, String> tags = new HashMap<>();
        tags.put(MetricCons.Tags.F_TYPE, MetricCons.SampleType.NODE.code());
        tags.put(MetricCons.Tags.F_TASK_ID, taskId);
        tags.put(MetricCons.Tags.F_TASK_RECORD_ID, taskRecordId);
        tags.put(MetricCons.Tags.F_NODE_ID, nodeId);
        req.setTags(tags);
        Sample sample = new Sample();
        Map<String, Number> vs = new HashMap<>();
        vs.put(MetricCons.SS.VS.F_LAST_CAPTURED_INCREMENTAL_EVENT_AT, lastCapturedAt);
        sample.setVs(vs);
        req.setSample(sample);
        return req;
    }

    private static SampleRequest taskSample(String taskId, String taskRecordId,
                                            long snapStart, long snapDone, long currEventTs) {
        SampleRequest req = new SampleRequest();
        Map<String, String> tags = new HashMap<>();
        tags.put(MetricCons.Tags.F_TYPE, MetricCons.SampleType.TASK.code());
        tags.put(MetricCons.Tags.F_TASK_ID, taskId);
        tags.put(MetricCons.Tags.F_TASK_RECORD_ID, taskRecordId);
        req.setTags(tags);
        Sample sample = new Sample();
        Map<String, Number> vs = new HashMap<>();
        vs.put(MetricCons.SS.VS.F_SNAPSHOT_START_AT, snapStart);
        vs.put(MetricCons.SS.VS.F_SNAPSHOT_DONE_AT, snapDone);
        vs.put(MetricCons.SS.VS.F_CURR_EVENT_TS, currEventTs);
        sample.setVs(vs);
        req.setSample(sample);
        return req;
    }
}
