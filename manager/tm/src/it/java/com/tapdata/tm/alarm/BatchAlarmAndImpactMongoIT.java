package com.tapdata.tm.alarm;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.alarm.service.AlarmReceiverAccess;
import com.tapdata.tm.alarm.service.AlarmService;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiver;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiverCandidates;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiverType;
import com.tapdata.tm.commons.task.dto.alarm.BatchAlarmDetail;
import com.tapdata.tm.commons.task.dto.alarm.BatchUpdateAlarmParam;
import com.tapdata.tm.commons.task.dto.alarm.LegacyEmailReceivers;
import com.tapdata.tm.commons.task.dto.alarm.ReceiverBatchMode;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.task.controller.TaskController;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MvcResult;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tapdata.tm.alarm.Stage9BTm10Support.COLL_USER_LOG;

import static com.tapdata.tm.alarm.Stage9BTm10Support.assertMvcOk;
import static com.tapdata.tm.alarm.Stage9BTm10Support.extractCode;
import static com.tapdata.tm.alarm.Stage9BTm10Support.overrideDataPermissionByTaskId;
import static com.tapdata.tm.alarm.Stage9BTm10Support.overrideDataPermissionHelper;
import static com.tapdata.tm.alarm.Stage9BTm10Support.overrideField;
import static com.tapdata.tm.alarm.Stage9BTm10Support.overridePermissionService;
import static com.tapdata.tm.alarm.Stage9BTm10Support.seedRawTask;
import static com.tapdata.tm.alarm.Stage9BTm10Support.shortTag;
import static com.tapdata.tm.alarm.Stage9BTm10Support.toJson;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Tag("tm-l1")
@DisplayName("TM-10.2 批量告警更新模式、旧字段兼容、越界前置拦截与删人/删组影响评估入口 L1 集成测试")
class BatchAlarmAndImpactMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private TaskController taskController;

    @Autowired
    private AlarmReceiverAccess alarmReceiverAccess;

    private final List<String> createdUserIds = new ArrayList<>();
    private final List<String> createdCustomIds = new ArrayList<>();
    private Date testStartTime;

    @BeforeEach
    void captureTestStart() {
        testStartTime = new Date();
    }

    @AfterEach
    void cleanupTm102AuditLogs() {
        if (!createdUserIds.isEmpty()) {
            mongoTemplate.getCollection(COLL_USER_LOG)
                    .deleteMany(new Document("user_id", new Document("$in", createdUserIds)));
            createdUserIds.clear();
        }
        if (!createdCustomIds.isEmpty()) {
            mongoTemplate.getCollection(COLL_USER_LOG)
                    .deleteMany(new Document("customId", new Document("$in", createdCustomIds)));
            createdCustomIds.clear();
        }
        if (testStartTime != null) {
            mongoTemplate.getCollection(COLL_USER_LOG)
                    .deleteMany(new Document("user_id", "UNAUTHENTICATED")
                            .append("timestamp", new Document("$gte", testStartTime)));
        }
    }

    private UserDetail trackRegular(String tenantId) {
        UserDetail user = auth.regularUser(tenantId).user();
        createdUserIds.add(user.getUserId());
        createdCustomIds.add(user.getCustomerId());
        return user;
    }

    private UserDetail trackAdmin(String tenantId) {
        UserDetail user = auth.admin(tenantId).user();
        createdUserIds.add(user.getUserId());
        createdCustomIds.add(user.getCustomerId());
        return user;
    }

    @Test
    @DisplayName("TM-10.2-01 批量告警空请求、重复 taskIds 去重与非法 ObjectId 逐项容错")
    void shouldHandleEmptyDeduplicateTaskIdsAndIsolateIllegalIds() throws Exception {
        UserDetail owner = trackRegular("tm102-batch-" + shortTag());
        ObjectId validTaskId = seedRawTask(seed, "batch-valid-" + shortTag(), TaskDto.STATUS_EDIT, TaskDto.SYNC_TYPE_MIGRATE, owner, null);
        ObjectId deniedTaskId = seedRawTask(seed, "batch-denied-" + shortTag(), TaskDto.STATUS_EDIT, TaskDto.SYNC_TYPE_MIGRATE, owner, null);

        MvcResult emptyRes = mockMvc.perform(asUser(post("/api/Task/alarm/batch-update")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(toJson(Map.of("taskIds", List.of()))), owner))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode emptyData = assertMvcOk(emptyRes.getResponse().getContentAsString(), "空 taskIds 批量更新");
        assertEquals(0, emptyData.path("details").size());

        AlarmService stubAlarm = mock(AlarmService.class);
        AtomicInteger cacheScopeRuns = new AtomicInteger();
        doAnswer(inv -> {
            cacheScopeRuns.incrementAndGet();
            inv.<Runnable>getArgument(0).run();
            return null;
        }).when(stubAlarm).runWithReceiverCache(any(Runnable.class));
        when(stubAlarm.applyAuthorizedTaskAlarm(eq(validTaskId.toHexString()), any(BatchUpdateAlarmParam.class), eq(owner)))
                .thenReturn(BatchAlarmDetail.of(validTaskId.toHexString(), "batch-valid", "ok", null));

        Map<String, Set<DataPermissionActionEnums>> perms = Map.of(
                validTaskId.toHexString(), Set.of(DataPermissionActionEnums.Edit),
                deniedTaskId.toHexString(), Set.of(DataPermissionActionEnums.View)
        );
        try (AutoCloseable ignoredSvc = overrideField(taskController, "alarmService", stubAlarm);
             AutoCloseable ignoredPerm = overrideDataPermissionByTaskId(perms, Set.of())) {
            MvcResult res = mockMvc.perform(asUser(post("/api/Task/alarm/batch-update")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(toJson(Map.of(
                                    "taskIds", List.of("bad-id", validTaskId.toHexString(), validTaskId.toHexString(), deniedTaskId.toHexString())))),
                            owner))
                    .andExpect(status().isOk())
                    .andReturn();
            JsonNode details = assertMvcOk(res.getResponse().getContentAsString(), "批量去重与容错").path("details");
            assertEquals(1, cacheScopeRuns.get(), "批量更新应在单个 runWithReceiverCache 作用域内执行");
            assertEquals(3, details.size(), "重复 taskId 经 LinkedHashSet 去重后应仅有 3 条明细");
            assertEquals("IllegalArgument", details.get(0).path("code").asText());
            assertEquals("ok", details.get(1).path("code").asText());
            assertEquals(validTaskId.toHexString(), details.get(1).path("id").asText());
            assertTrue(!"ok".equals(details.get(2).path("code").asText()), "无 Edit 权限任务必须失败且不中断同批任务");
            verify(stubAlarm, times(1)).applyAuthorizedTaskAlarm(eq(validTaskId.toHexString()), any(), eq(owner));
            verify(stubAlarm, never()).applyAuthorizedTaskAlarm(eq(deniedTaskId.toHexString()), any(), eq(owner));
        }
    }

    @Test
    @DisplayName("TM-10.2-05 批量接口兼容旧客户端仅传 emailReceivers 的自动模式映射")
    void shouldNormalizeLegacyEmailReceiversOnBatchUpdate() throws Exception {
        BatchUpdateAlarmParam withNew = new BatchUpdateAlarmParam();
        withNew.setAlarmReceivers(List.of(new AlarmReceiver(AlarmReceiverType.USER, "u1", null)));
        withNew.setEmailReceivers(List.of("ignored@tapdata.it"));
        LegacyEmailReceivers.normalize(withNew);
        assertEquals(1, withNew.getAlarmReceivers().size());
        assertEquals(AlarmReceiverType.USER, withNew.getAlarmReceivers().get(0).getType());
        assertNull(withNew.getReceiverMode());

        BatchUpdateAlarmParam emptyLegacy = new BatchUpdateAlarmParam();
        emptyLegacy.setEmailReceivers(List.of());
        LegacyEmailReceivers.normalize(emptyLegacy);
        assertEquals(Boolean.TRUE, emptyLegacy.getUseSystemDefaultReceivers());

        UserDetail owner = trackRegular("tm102-legacy-" + shortTag());
        ObjectId taskId = seedRawTask(seed, "legacy-task-" + shortTag(), TaskDto.STATUS_EDIT, TaskDto.SYNC_TYPE_SYNC, owner, null);
        AlarmService stubAlarm = mock(AlarmService.class);
        doAnswer(inv -> {
            inv.<Runnable>getArgument(0).run();
            return null;
        }).when(stubAlarm).runWithReceiverCache(any(Runnable.class));
        ArgumentCaptor<BatchUpdateAlarmParam> captured = ArgumentCaptor.forClass(BatchUpdateAlarmParam.class);
        when(stubAlarm.applyAuthorizedTaskAlarm(eq(taskId.toHexString()), captured.capture(), eq(owner)))
                .thenReturn(BatchAlarmDetail.of(taskId.toHexString(), "legacy", "ok", null));

        try (AutoCloseable ignoredSvc = overrideField(taskController, "alarmService", stubAlarm);
             AutoCloseable ignoredPerm = overrideDataPermissionHelper(Set.of(DataPermissionActionEnums.Edit), Set.of())) {
            MvcResult res = mockMvc.perform(asUser(post("/api/Task/alarm/batch-update")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(toJson(Map.of(
                                    "taskIds", List.of(taskId.toHexString()),
                                    "emailReceivers", List.of("ops@tapdata.it", " sre@tapdata.it ")))),
                            owner))
                    .andExpect(status().isOk())
                    .andReturn();
            assertMvcOk(res.getResponse().getContentAsString(), "旧字段批量更新");
            assertEquals(ReceiverBatchMode.REPLACE, captured.getValue().getReceiverMode());
            assertEquals(2, captured.getValue().getAlarmReceivers().size());
            assertEquals("ops@tapdata.it", captured.getValue().getAlarmReceivers().get(0).getEmail());
            assertEquals("sre@tapdata.it", captured.getValue().getAlarmReceivers().get(1).getEmail());
        }
    }

    @Test
    @DisplayName("TM-10.2-06 批量非 REMOVE 新增越界目录引用整批拒绝零写入，REMOVE 模式豁免")
    void shouldRejectOutOfScopeBatchWholeRequestExceptRemove() throws Exception {
        UserDetail caller = trackRegular("tm102-scope-" + shortTag());
        String existingGroupId = new ObjectId().toHexString();
        String outScopeUserId = new ObjectId().toHexString();

        ObjectId taskA = seedRawTask(seed, "scope-a-" + shortTag(), TaskDto.STATUS_EDIT, TaskDto.SYNC_TYPE_MIGRATE, caller,
                new Document("alarmReceivers", List.of(new Document("type", "USER_GROUP").append("id", existingGroupId))));
        ObjectId taskB = seedRawTask(seed, "scope-b-" + shortTag(), TaskDto.STATUS_EDIT, TaskDto.SYNC_TYPE_MIGRATE, caller, null);

        AlarmService stubAlarm = mock(AlarmService.class);
        doAnswer(inv -> {
            inv.<Runnable>getArgument(0).run();
            return null;
        }).when(stubAlarm).runWithReceiverCache(any(Runnable.class));
        when(stubAlarm.receiverCandidates(caller.getUserId(), List.of())).thenReturn(new AlarmReceiverCandidates());
        when(stubAlarm.applyAuthorizedTaskAlarm(anyString(), any(BatchUpdateAlarmParam.class), eq(caller)))
                .thenAnswer(inv -> BatchAlarmDetail.of(inv.getArgument(0), "t", "ok", null));

        PermissionService noDirPerm = mock(PermissionService.class);
        when(noDirPerm.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_USER_MANAGEMENT, caller.getUserId()))
                .thenReturn(false);

        seed.forceBuildProfile("DAAS");
        try (AutoCloseable ignoredCtrlSvc = overrideField(taskController, "alarmService", stubAlarm);
             AutoCloseable ignoredAccessSvc = overrideField(alarmReceiverAccess, "alarmService", stubAlarm);
             AutoCloseable ignoredAccessPerm = overridePermissionService(alarmReceiverAccess, noDirPerm);
             AutoCloseable ignoredPerm = overrideDataPermissionHelper(Set.of(DataPermissionActionEnums.Edit), Set.of())) {

            MvcResult rejectedAppend = mockMvc.perform(asUser(post("/api/Task/alarm/batch-update")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(toJson(Map.of(
                                    "taskIds", List.of(taskA.toHexString(), taskB.toHexString()),
                                    "receiverMode", "APPEND",
                                    "alarmReceivers", List.of(Map.of("type", "USER_GROUP", "id", existingGroupId))))),
                            caller))
                    .andReturn();
            assertEquals("AlarmReceiver.OutOfScope", extractCode(rejectedAppend.getResponse().getContentAsString()),
                    "taskB 未持有该组引用，整批应前置拒绝");
            verify(stubAlarm, never()).applyAuthorizedTaskAlarm(anyString(), any(), any());

            MvcResult allowedRemove = mockMvc.perform(asUser(post("/api/Task/alarm/batch-update")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(toJson(Map.of(
                                    "taskIds", List.of(taskA.toHexString(), taskB.toHexString()),
                                    "receiverMode", "REMOVE",
                                    "alarmReceivers", List.of(Map.of("type", "USER", "id", outScopeUserId))))),
                            caller))
                    .andExpect(status().isOk())
                    .andReturn();
            JsonNode details = assertMvcOk(allowedRemove.getResponse().getContentAsString(), "REMOVE 豁免越界校验").path("details");
            assertEquals(2, details.size());
            verify(stubAlarm, times(2)).applyAuthorizedTaskAlarm(anyString(), any(), eq(caller));
        }
    }

    @Test
    @DisplayName("TM-11-03 / TM-11-04 / TM-10.2-02~04 / TM-10.2-07~08 批量更新双版本契约（OSS 逐项不支持 / 企业版三模式落库）")
    void shouldIsolateOssUnsupportedExceptionPerTaskInBatchUpdate() throws Exception {
        UserDetail owner = trackRegular("tm102-oss-" + shortTag());
        ObjectId t1 = seedRawTask(seed, "oss-1-" + shortTag(), TaskDto.STATUS_EDIT, TaskDto.SYNC_TYPE_MIGRATE, owner, null);
        ObjectId t2 = seedRawTask(seed, "oss-2-" + shortTag(), TaskDto.STATUS_EDIT, TaskDto.SYNC_TYPE_SYNC, owner, null);

        try (AutoCloseable ignoredPerm = overrideDataPermissionHelper(Set.of(DataPermissionActionEnums.Edit), Set.of())) {
            if (!isEnterpriseRuntime()) {
                MvcResult res = mockMvc.perform(asUser(post("/api/Task/alarm/batch-update")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(toJson(Map.of(
                                        "taskIds", List.of(t1.toHexString(), t2.toHexString()),
                                        "useSystemDefaultReceivers", true))),
                                owner))
                        .andExpect(status().isOk())
                        .andReturn();
                JsonNode details = assertMvcOk(res.getResponse().getContentAsString(), "OSS 批量逐项返回").path("details");
                assertEquals(2, details.size());
                List<String> codes = new ArrayList<>();
                details.forEach(d -> codes.add(d.path("code").asText()));
                assertEquals(List.of("TapOssNonSupportFunctionException", "TapOssNonSupportFunctionException"), codes);
            } else {
                MvcResult appendDefault = mockMvc.perform(asUser(post("/api/Task/alarm/batch-update")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(toJson(Map.of(
                                        "taskIds", List.of(t1.toHexString()),
                                        "receiverMode", "APPEND",
                                        "alarmReceivers", List.of(Map.of("type", "EMAIL", "email", "a@tapdata.it"))))),
                                owner))
                        .andExpect(status().isOk()).andReturn();
                assertEquals("SYSTEM_DEFAULT",
                        assertMvcOk(appendDefault.getResponse().getContentAsString(), "企业版默认任务 APPEND").path("details").get(0).path("code").asText());

                MvcResult replaceRes = mockMvc.perform(asUser(post("/api/Task/alarm/batch-update")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(toJson(Map.of(
                                        "taskIds", List.of(t1.toHexString(), t2.toHexString()),
                                        "receiverMode", "REPLACE",
                                        "alarmReceivers", List.of(Map.of("type", "EMAIL", "email", "a@tapdata.it"))))),
                                owner))
                        .andExpect(status().isOk()).andReturn();
                assertMvcOk(replaceRes.getResponse().getContentAsString(), "企业版 REPLACE");
                assertEquals(List.of("a@tapdata.it"), seed.findTaskDoc(t1).getList("emailReceivers", String.class));

                MvcResult removeRes = mockMvc.perform(asUser(post("/api/Task/alarm/batch-update")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(toJson(Map.of(
                                        "taskIds", List.of(t1.toHexString()),
                                        "receiverMode", "REMOVE",
                                        "alarmReceivers", List.of(Map.of("type", "EMAIL", "email", "a@tapdata.it"))))),
                                owner))
                        .andExpect(status().isOk()).andReturn();
                assertMvcOk(removeRes.getResponse().getContentAsString(), "企业版 REMOVE");
                assertEquals(List.of(), seed.findTaskDoc(t1).getList("alarmReceivers", Document.class));

                MvcResult resetRes = mockMvc.perform(asUser(post("/api/Task/alarm/batch-update")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(toJson(Map.of(
                                        "taskIds", List.of(t2.toHexString()),
                                        "useSystemDefaultReceivers", true))),
                                owner))
                        .andExpect(status().isOk()).andReturn();
                assertMvcOk(resetRes.getResponse().getContentAsString(), "企业版切回系统默认");
                assertNull(seed.findTaskDoc(t2).get("alarmReceivers"));
            }
        }
    }

    @Test
    @DisplayName("TM-11-05 / TM-10.2-09~11 用户/用户组 alarmImpact 与 alarmStats 入口鉴权及 OSS 契约")
    void shouldGateAlarmImpactAndAlarmStatsEndpoints() throws Exception {
        UserDetail admin = trackAdmin("tm102-imp-" + shortTag());
        String uid = new ObjectId().toHexString();
        String gid = new ObjectId().toHexString();

        MvcResult userImpact = mockMvc.perform(asUser(get("/api/users/{userId}/alarmImpact", uid), admin)).andReturn();
        MvcResult groupImpact = mockMvc.perform(asUser(get("/api/UserGroups/{id}/alarmImpact", gid), admin)).andReturn();
        MvcResult alarmStats = mockMvc.perform(asUser(get("/api/UserGroups/alarmStats"), admin)).andReturn();

        if (!isEnterpriseRuntime()) {
            assertEquals("TapOssNonSupportFunctionException", extractCode(userImpact.getResponse().getContentAsString()),
                    "users alarmImpact 响应: " + userImpact.getResponse().getContentAsString());
            assertEquals("TapOssNonSupportFunctionException", extractCode(groupImpact.getResponse().getContentAsString()),
                    "UserGroups alarmImpact 响应: " + groupImpact.getResponse().getContentAsString());
            assertEquals("TapOssNonSupportFunctionException", extractCode(alarmStats.getResponse().getContentAsString()),
                    "UserGroups alarmStats 响应: " + alarmStats.getResponse().getContentAsString());
        } else {
            assertMvcOk(userImpact.getResponse().getContentAsString(), "企业版用户影响评估");
            assertMvcOk(groupImpact.getResponse().getContentAsString(), "企业版组影响评估");
            assertMvcOk(alarmStats.getResponse().getContentAsString(), "企业版组告警统计");
        }
    }
}
