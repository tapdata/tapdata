package com.tapdata.tm.alarm;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.Settings.service.AlarmSettingService;
import com.tapdata.tm.alarm.controller.AlarmController;
import com.tapdata.tm.alarm.service.AlarmReceiverAccess;
import com.tapdata.tm.alarm.service.AlarmService;
import com.tapdata.tm.alarmMail.controller.AlarmMailController;
import com.tapdata.tm.alarmMail.dto.AlarmMailDto;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.alarm.GidPrefix;
import com.tapdata.tm.commons.task.constant.AlarmKeyEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiver;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiverCandidates;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiverPreview;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiverScope;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiverType;
import com.tapdata.tm.commons.task.dto.alarm.AlarmVO;
import com.tapdata.tm.commons.task.dto.alarm.LegacyEmailReceivers;
import com.tapdata.tm.commons.task.dto.alarm.PreviewEmailMask;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.task.service.AlarmReceiverTransfer;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MvcResult;

import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static com.tapdata.tm.alarm.Stage9BTm10Support.assertMvcOk;
import static com.tapdata.tm.alarm.Stage9BTm10Support.extractCode;
import static com.tapdata.tm.alarm.Stage9BTm10Support.overrideDataPermissionHelper;
import static com.tapdata.tm.alarm.Stage9BTm10Support.overrideField;
import static com.tapdata.tm.alarm.Stage9BTm10Support.overridePermissionService;
import static com.tapdata.tm.alarm.Stage9BTm10Support.parseJson;
import static com.tapdata.tm.alarm.Stage9BTm10Support.seedRawInspect;
import static com.tapdata.tm.alarm.Stage9BTm10Support.seedRawTask;
import static com.tapdata.tm.alarm.Stage9BTm10Support.shortTag;
import static com.tapdata.tm.alarm.Stage9BTm10Support.toJson;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Tag("tm-l1")
@DisplayName("TM-10.1 全局/任务/规则告警配置、多维接收人预览与范围门禁 L1 集成测试")
class AlarmConfigReceiversAndTemplateMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private AlarmController alarmController;

    @Autowired
    private AlarmMailController alarmMailController;

    @Autowired
    private AlarmReceiverAccess alarmReceiverAccess;

    @Autowired
    private AlarmSettingService alarmSettingService;

    @Autowired
    private AlarmReceiverTransfer alarmReceiverTransfer;

    @Test
    @DisplayName("TM-11-01 / TM-10.1-01 默认告警邮箱查询空列表、未登录拦截、非法邮箱拒收与 OSS 保存契约")
    void shouldValidateAlarmMailAndReturnEmptyArray() throws Exception {
        UserDetail owner = auth.regularUser("tm101-mail-" + shortTag()).user();

        MvcResult emptyRes = mockMvc.perform(asUser(get("/api/alarmMail"), owner))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode emptyData = assertMvcOk(emptyRes.getResponse().getContentAsString(), "GET /api/alarmMail");
        assertTrue(emptyData.path("emailAddressList").isArray(), "无记录时应返回空数组而非 null");
        assertEquals(0, emptyData.path("emailAddressList").size());

        long beforeCount = mongoTemplate.getCollection(TmTestData.COLL_ALARM_MAIL).countDocuments();

        MvcResult noUserRes = mockMvc.perform(post("/api/alarmMail/save")
                        .locale(java.util.Locale.US)
                        .header("Accept-Language", "en-US")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(toJson(Map.of("emailAddressList", List.of("ops@tapdata.it")))))
                .andReturn();
        assertEquals("NotLogin", extractCode(noUserRes.getResponse().getContentAsString()));
        assertEquals(beforeCount, mongoTemplate.getCollection(TmTestData.COLL_ALARM_MAIL).countDocuments(),
                "未登录调用不得写入默认告警邮箱");

        MvcResult invalidRes = mockMvc.perform(asUser(post("/api/alarmMail/save")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(toJson(Map.of("emailAddressList", List.of("good@tapdata.it", "bad-email")))), owner))
                .andExpect(status().isOk())
                .andReturn();
        assertEquals("Email.Format.wrong", extractCode(invalidRes.getResponse().getContentAsString()));
        assertEquals(beforeCount, mongoTemplate.getCollection(TmTestData.COLL_ALARM_MAIL).countDocuments(),
                "含非法邮箱时真库不得写入");

        MvcResult validSave = mockMvc.perform(asUser(post("/api/alarmMail/save")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(toJson(Map.of("emailAddressList", List.of("ops@tapdata.it", "sre@tapdata.it")))), owner))
                .andReturn();
        if (!isEnterpriseRuntime()) {
            assertEquals("TapOssNonSupportFunctionException", extractCode(validSave.getResponse().getContentAsString()));
        } else {
            assertMvcOk(validSave.getResponse().getContentAsString(), "企业版保存默认告警邮箱");
            MvcResult reread = mockMvc.perform(asUser(get("/api/alarmMail"), owner))
                    .andExpect(status().isOk())
                    .andReturn();
            JsonNode data = assertMvcOk(reread.getResponse().getContentAsString(), "回读默认告警邮箱");
            assertEquals(2, data.path("emailAddressList").size());
        }
    }

    @Test
    @DisplayName("TM-10.1-02 / TM-10.1-03 / TM-11-06 全局告警设置与规则接口契约及 AlarmKeyEnum 48 键核实")
    void shouldVerifyAlarmSettingsRulesAnd48AlarmKeys() throws Exception {
        UserDetail admin = auth.admin("tm101-settings-" + shortTag()).user();

        List<String> taskKeys = AlarmKeyEnum.getTaskAlarmKeys();
        assertEquals(48, taskKeys.size(), "AlarmKeyEnum 应包含 48 个枚举键");
        long apiServerCount = taskKeys.stream().filter(k -> k.startsWith("API_SERVER_")).count();
        assertEquals(24, apiServerCount);
        assertEquals(24, taskKeys.size() - apiServerCount);
        assertTrue(taskKeys.contains(AlarmKeyEnum.TASK_DATA_INTEGRITY_RISK.name()));
        assertTrue(taskKeys.contains(AlarmKeyEnum.INSPECT_TASK_ERROR.name()));

        MvcResult findSettings = mockMvc.perform(asUser(get("/api/Settings/alarm_find"), admin))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode settingsData = assertMvcOk(findSettings.getResponse().getContentAsString(), "GET /api/Settings/alarm_find");
        assertTrue(settingsData.isArray());

        MvcResult saveSettings = mockMvc.perform(asUser(post("/api/Settings/alarm_save")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("[]"), admin))
                .andReturn();
        MvcResult updateSettings = mockMvc.perform(asUser(post("/api/Settings/alarm_update")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"key\":\"TASK_STATUS_ERROR\",\"open\":false}"), admin))
                .andReturn();
        MvcResult findRules = mockMvc.perform(asUser(get("/api/alarm_rule/find"), admin))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode rulesData = assertMvcOk(findRules.getResponse().getContentAsString(), "GET /api/alarm_rule/find");
        assertTrue(rulesData.isArray());
        MvcResult saveRules = mockMvc.perform(asUser(post("/api/alarm_rule/save")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("[]"), admin))
                .andReturn();

        if (!isEnterpriseRuntime()) {
            assertEquals(0, settingsData.size());
            assertEquals(0, rulesData.size());
            assertFalse(alarmSettingService.isSystemNotificationStatusSupported());
            assertEquals("TapOssNonSupportFunctionException", extractCode(saveSettings.getResponse().getContentAsString()));
            assertEquals("TapOssNonSupportFunctionException", extractCode(updateSettings.getResponse().getContentAsString()));
            assertEquals("TapOssNonSupportFunctionException", extractCode(saveRules.getResponse().getContentAsString()));
        } else {
            assertTrue(alarmSettingService.isSystemNotificationStatusSupported());
            assertMvcOk(saveSettings.getResponse().getContentAsString(), "企业版保存告警设置");
            assertMvcOk(updateSettings.getResponse().getContentAsString(), "企业版更新告警开关");
            assertMvcOk(saveRules.getResponse().getContentAsString(), "企业版保存告警规则");
        }
    }

    @Test
    @DisplayName("TM-10.1-04 / TM-10.1-05 可用渠道探测与系统通知状态互斥参数校验")
    void shouldValidateChannelsAndSystemNotificationStatusParams() throws Exception {
        UserDetail owner = auth.regularUser("tm101-status-" + shortTag()).user();
        ObjectId taskId = seedRawTask(seed, "status-task-" + shortTag(), TaskDto.STATUS_EDIT, TaskDto.SYNC_TYPE_MIGRATE, owner, null);
        ObjectId inspectId = seedRawInspect(seed, "status-inspect-" + shortTag(), owner, null);

        MvcResult channelsRes = mockMvc.perform(asUser(get("/api/alarm/channels"), owner))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode channels = assertMvcOk(channelsRes.getResponse().getContentAsString(), "GET /api/alarm/channels");
        assertTrue(channels.isArray());
        if (!isEnterpriseRuntime()) {
            assertEquals(0, channels.size());
        }

        MvcResult bothParams = mockMvc.perform(asUser(get("/api/alarm/system-notification-status")
                        .param("taskId", taskId.toHexString())
                        .param("inspectId", inspectId.toHexString()), owner))
                .andReturn();
        assertEquals("IllegalArgument", extractCode(bothParams.getResponse().getContentAsString()));

        MvcResult badTaskId = mockMvc.perform(asUser(get("/api/alarm/system-notification-status")
                        .param("taskId", "not-object-id"), owner))
                .andReturn();
        assertEquals("IllegalArgument", extractCode(badTaskId.getResponse().getContentAsString()));

        MvcResult badInspectId = mockMvc.perform(asUser(get("/api/alarm/system-notification-status")
                        .param("inspectId", "not-object-id"), owner))
                .andReturn();
        assertEquals("IllegalArgument", extractCode(badInspectId.getResponse().getContentAsString()));

        try (AutoCloseable ignoredPerm = overrideDataPermissionHelper(
                Set.of(DataPermissionActionEnums.View), Set.of(DataPermissionActionEnums.View))) {
            MvcResult noParam = mockMvc.perform(asUser(get("/api/alarm/system-notification-status"), owner))
                    .andExpect(status().isOk())
                    .andReturn();
            MvcResult byTask = mockMvc.perform(asUser(get("/api/alarm/system-notification-status")
                            .param("taskId", taskId.toHexString()), owner))
                    .andExpect(status().isOk())
                    .andReturn();
            MvcResult byInspect = mockMvc.perform(asUser(get("/api/alarm/system-notification-status")
                            .param("inspectId", inspectId.toHexString()), owner))
                    .andExpect(status().isOk())
                    .andReturn();
            if (!isEnterpriseRuntime()) {
                assertFalse(assertMvcOk(noParam.getResponse().getContentAsString(), "无参状态").path("supported").asBoolean());
                assertFalse(assertMvcOk(byTask.getResponse().getContentAsString(), "按任务状态").path("supported").asBoolean());
                assertFalse(assertMvcOk(byInspect.getResponse().getContentAsString(), "按校验状态").path("supported").asBoolean());
            } else {
                assertTrue(assertMvcOk(noParam.getResponse().getContentAsString(), "无参状态").path("supported").asBoolean());
            }
        }
    }

    @Test
    @DisplayName("TM-11-02 / TM-10.1-06 / TM-10.1-07 LegacyEmailReceivers 快照回传与 updateTaskAlarm 门禁")
    void shouldNormalizeLegacyEmailReceiversAndGateUpdateTaskAlarm() throws Exception {
        AlarmVO unchanged = new AlarmVO();
        unchanged.setEmailReceivers(List.of("OPS@TAPDATA.IT", "sre@tapdata.it"));
        assertTrue(LegacyEmailReceivers.needsNormalize(unchanged));
        LegacyEmailReceivers.normalize(unchanged, List.of("ops@tapdata.it", " SRE@tapdata.it "));
        assertNull(unchanged.getAlarmReceivers(), "快照集合一致时不得压平原有 USER/USER_GROUP");

        AlarmVO changed = new AlarmVO();
        changed.setEmailReceivers(List.of(" new@tapdata.it "));
        LegacyEmailReceivers.normalize(changed, List.of("ops@tapdata.it"));
        assertEquals(1, changed.getAlarmReceivers().size());
        assertEquals(AlarmReceiverType.EMAIL, changed.getAlarmReceivers().get(0).getType());
        assertEquals("new@tapdata.it", changed.getAlarmReceivers().get(0).getEmail());

        AlarmVO emptyLegacy = new AlarmVO();
        emptyLegacy.setEmailReceivers(List.of());
        LegacyEmailReceivers.normalize(emptyLegacy, List.of("ops@tapdata.it"));
        assertNull(emptyLegacy.getAlarmReceivers(), "单任务空 emailReceivers 不应改写接收人");

        AlarmVO nodeScoped = new AlarmVO();
        nodeScoped.setNodeId("node-1");
        nodeScoped.setEmailReceivers(List.of("new@tapdata.it"));
        assertFalse(LegacyEmailReceivers.needsNormalize(nodeScoped));

        UserDetail owner = auth.regularUser("tm101-upd-" + shortTag()).user();
        ObjectId taskId = seedRawTask(seed, "upd-task-" + shortTag(), TaskDto.STATUS_EDIT, TaskDto.SYNC_TYPE_SYNC, owner,
                new Document("alarmReceivers", List.of(new Document("type", "USER").append("id", owner.getUserId())))
                        .append("emailReceivers", List.of("keep@tapdata.it")));

        MvcResult badId = mockMvc.perform(asUser(post("/api/alarm/updateTaskAlarm")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(toJson(Map.of("taskId", "bad-id"))), owner))
                .andReturn();
        assertEquals("IllegalArgument", extractCode(badId.getResponse().getContentAsString()));

        try (AutoCloseable ignoredPerm = overrideDataPermissionHelper(Set.of(), Set.of())) {
            MvcResult denied = mockMvc.perform(asUser(post("/api/alarm/updateTaskAlarm")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(toJson(Map.of("taskId", taskId.toHexString()))), owner))
                    .andReturn();
            assertEquals("insufficient.permissions", extractCode(denied.getResponse().getContentAsString()));
        }

        if (!isEnterpriseRuntime()) {
            try (AutoCloseable ignoredPerm = overrideDataPermissionHelper(
                    Set.of(DataPermissionActionEnums.Edit), Set.of())) {
                MvcResult ossResp = mockMvc.perform(asUser(post("/api/alarm/updateTaskAlarm")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(toJson(Map.of(
                                        "taskId", taskId.toHexString(),
                                        "emailReceivers", List.of("keep@tapdata.it")))), owner))
                        .andReturn();
                assertEquals("TapOssNonSupportFunctionException", extractCode(ossResp.getResponse().getContentAsString()));
            }
        }
    }

    @Test
    @DisplayName("TM-10.1-08 任务接收人预览权限脱敏：显式邮箱明文保留，目录与来源文案邮箱打码")
    void shouldMaskDirectoryEmailsInReceiverPreviewWithoutUserDirectoryPermission() throws Exception {
        UserDetail caller = auth.regularUser("tm101-prev-" + shortTag()).user();
        ObjectId taskId = seedRawTask(seed, "prev-task-" + shortTag(), TaskDto.STATUS_EDIT, TaskDto.SYNC_TYPE_MIGRATE, caller,
                new Document("alarmReceivers", List.of(
                        new Document("type", "EMAIL").append("email", "explicit@tapdata.it"),
                        new Document("type", "USER").append("id", new ObjectId().toHexString())))
                        .append("emailReceivers", List.of("explicit@tapdata.it", "secret@internal.local")));

        AlarmService stubAlarm = mock(AlarmService.class);
        when(stubAlarm.previewReceivers(taskId.toHexString(), caller.getUserId())).thenAnswer(inv -> {
            AlarmReceiverPreview p = new AlarmReceiverPreview();
            AlarmReceiverPreview.PreviewEmail e1 = new AlarmReceiverPreview.PreviewEmail();
            e1.setEmail("explicit@tapdata.it");
            e1.setSources(List.of("Manual"));
            AlarmReceiverPreview.PreviewEmail e2 = new AlarmReceiverPreview.PreviewEmail();
            e2.setEmail("secret@internal.local");
            e2.setSources(List.of("User(alice@corp.com)"));
            p.setEmails(List.of(e1, e2));
            return p;
        });

        PermissionService deniedPerm = mock(PermissionService.class);
        when(deniedPerm.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_USER_MANAGEMENT, caller.getUserId()))
                .thenReturn(false);
        PermissionService fullPerm = mock(PermissionService.class);
        when(fullPerm.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_USER_MANAGEMENT, caller.getUserId()))
                .thenReturn(true);

        seed.forceBuildProfile("DAAS");
        try (AutoCloseable ignoredPerm = overrideDataPermissionHelper(Set.of(DataPermissionActionEnums.View), Set.of());
             AutoCloseable ignoredSvc = overrideField(alarmController, "alarmService", stubAlarm);
             AutoCloseable ignoredAccess = overridePermissionService(alarmReceiverAccess, deniedPerm)) {

            MvcResult masked = mockMvc.perform(asUser(get("/api/alarm/receiverPreview")
                            .param("taskId", taskId.toHexString()), caller))
                    .andExpect(status().isOk())
                    .andReturn();
            JsonNode emails = assertMvcOk(masked.getResponse().getContentAsString(), "脱敏预览").path("emails");
            assertEquals("explicit@tapdata.it", emails.get(0).path("email").asText());
            assertEquals("s***@internal.local", emails.get(1).path("email").asText());
            assertEquals("User(a***@corp.com)", emails.get(1).path("sources").get(0).asText());
        }

        try (AutoCloseable ignoredPerm = overrideDataPermissionHelper(Set.of(DataPermissionActionEnums.View), Set.of());
             AutoCloseable ignoredSvc = overrideField(alarmController, "alarmService", stubAlarm);
             AutoCloseable ignoredAccess = overridePermissionService(alarmReceiverAccess, fullPerm)) {

            MvcResult unmasked = mockMvc.perform(asUser(get("/api/alarm/receiverPreview")
                            .param("taskId", taskId.toHexString()), caller))
                    .andExpect(status().isOk())
                    .andReturn();
            JsonNode emails = assertMvcOk(unmasked.getResponse().getContentAsString(), "全目录预览").path("emails");
            assertEquals("secret@internal.local", emails.get(1).path("email").asText());
            assertEquals("User(alice@corp.com)", emails.get(1).path("sources").get(0).asText());
        }

        assertEquals(Set.of("a@b.com"),
                PreviewEmailMask.explicitEmails(
                        List.of(new AlarmReceiver(AlarmReceiverType.EMAIL, null, " A@B.COM ")),
                        List.of("ignored@x.com")));
    }

    @Test
    @DisplayName("TM-10.1-09 校验接收人草稿预览：只读回退已保存值、防侧信道探测与 flowId 一致引用复用")
    void shouldProtectInspectReceiverPreviewFromDraftSideChannels() throws Exception {
        UserDetail caller = auth.regularUser("tm101-iprev-" + shortTag()).user();
        String groupId = new ObjectId().toHexString();
        String savedEmail = "saved@tapdata.it";
        ObjectId inspectId = seedRawInspect(seed, "inspect-prev-" + shortTag(), caller,
                new Document("alarmReceivers", List.of(
                        new Document("type", "USER_GROUP").append("id", groupId),
                        new Document("type", "EMAIL").append("email", savedEmail)))
                        .append("emailReceivers", List.of(savedEmail)));
        ObjectId flowId = seedRawTask(seed, "flow-prev-" + shortTag(), TaskDto.STATUS_EDIT, TaskDto.SYNC_TYPE_SYNC, caller,
                new Document("alarmReceivers", List.of(
                        new Document("type", "USER_GROUP").append("id", groupId))));

        AtomicReference<List<AlarmReceiver>> lastPreviewReceivers = new AtomicReference<>();
        AlarmService stubAlarm = mock(AlarmService.class);
        when(stubAlarm.previewInspectReceivers(anyList(), any(), anyString())).thenAnswer(inv -> {
            lastPreviewReceivers.set(inv.getArgument(0));
            return new AlarmReceiverPreview();
        });
        when(stubAlarm.receiverCandidates(anyString(), anyCollection())).thenReturn(new AlarmReceiverCandidates());

        PermissionService noDirPerm = mock(PermissionService.class);
        when(noDirPerm.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_USER_MANAGEMENT, caller.getUserId()))
                .thenReturn(false);
        when(noDirPerm.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_DATA_CHECK_CREATE, caller.getUserId()))
                .thenReturn(true);

        seed.forceBuildProfile("DAAS");
        try (AutoCloseable ignoredSvc = overrideField(alarmController, "alarmService", stubAlarm);
             AutoCloseable ignoredCtrlPerm = overridePermissionService(alarmController, noDirPerm);
             AutoCloseable ignoredAccess = overridePermissionService(alarmReceiverAccess, noDirPerm)) {

            try (AutoCloseable ignoredViewOnly = overrideDataPermissionHelper(
                    Set.of(DataPermissionActionEnums.View), Set.of(DataPermissionActionEnums.View))) {
                MvcResult readOnlyRes = mockMvc.perform(asUser(post("/api/alarm/receiverPreview/inspect")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(toJson(Map.of(
                                        "inspectId", inspectId.toHexString(),
                                        "alarmReceivers", List.of(Map.of("type", "EMAIL", "email", "attacker@evil.it"))))), caller))
                        .andExpect(status().isOk())
                        .andReturn();
                assertMvcOk(readOnlyRes.getResponse().getContentAsString(), "仅 View 回退已保存接收人");
                assertEquals(2, lastPreviewReceivers.get().size(), "无 Edit 权限应忽略草稿并回退库中值");
                assertTrue(lastPreviewReceivers.get().stream().anyMatch(r -> savedEmail.equals(r.getEmail())));
            }

            try (AutoCloseable ignoredEdit = overrideDataPermissionHelper(
                    Set.of(DataPermissionActionEnums.View),
                    Set.of(DataPermissionActionEnums.View, DataPermissionActionEnums.Edit))) {
                MvcResult probeRes = mockMvc.perform(asUser(post("/api/alarm/receiverPreview/inspect")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(toJson(Map.of(
                                        "inspectId", inspectId.toHexString(),
                                        "alarmReceivers", List.of(
                                                Map.of("type", "USER_GROUP", "id", groupId),
                                                Map.of("type", "EMAIL", "email", "guess@secret.it"))))), caller))
                        .andReturn();
                assertEquals("insufficient.permissions", extractCode(probeRes.getResponse().getContentAsString()),
                        "无目录权限携带未保存猜测邮箱与目录引用应拒绝防探测");

                MvcResult flowReuse = mockMvc.perform(asUser(post("/api/alarm/receiverPreview/inspect")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(toJson(Map.of(
                                        "flowId", flowId.toHexString(),
                                        "alarmReceivers", List.of(Map.of("type", "USER_GROUP", "id", groupId))))), caller))
                        .andExpect(status().isOk())
                        .andReturn();
                assertMvcOk(flowReuse.getResponse().getContentAsString(), "新建校验复用 flowId 一致引用");
            }
        }
    }

    @Test
    @DisplayName("TM-10.1-10 接收人候选列表按目录权限与云版收敛、用户邮箱置空及 inspectScope 支持")
    void shouldScopeReceiverCandidatesAndStripEmails() throws Exception {
        UserDetail caller = auth.regularUser("tm101-cand-" + shortTag()).user();
        ObjectId taskId = seedRawTask(seed, "cand-task-" + shortTag(), TaskDto.STATUS_EDIT, TaskDto.SYNC_TYPE_MIGRATE, caller, null);

        AlarmService stubAlarm = mock(AlarmService.class);
        when(stubAlarm.receiverCandidates(any(), anyCollection())).thenAnswer(inv -> {
            AlarmReceiverCandidates c = new AlarmReceiverCandidates();
            AlarmReceiverCandidates.CandidateUser u = new AlarmReceiverCandidates.CandidateUser();
            u.setId(caller.getUserId());
            u.setUsername(caller.getUsername());
            u.setEmail("member@corp.it");
            c.setUsers(List.of(u));
            return c;
        });

        PermissionService noDirPerm = mock(PermissionService.class);
        when(noDirPerm.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_USER_MANAGEMENT, caller.getUserId()))
                .thenReturn(false);
        when(noDirPerm.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_DATA_CHECK_CREATE, caller.getUserId()))
                .thenReturn(true);

        PermissionService dirPerm = mock(PermissionService.class);
        when(dirPerm.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_USER_MANAGEMENT, caller.getUserId()))
                .thenReturn(true);

        seed.forceBuildProfile("DAAS");
        try (AutoCloseable ignoredPerm = overrideDataPermissionHelper(Set.of(DataPermissionActionEnums.Edit), Set.of());
             AutoCloseable ignoredSvc = overrideField(alarmController, "alarmService", stubAlarm);
             AutoCloseable ignoredCtrlPerm = overridePermissionService(alarmController, noDirPerm);
             AutoCloseable ignoredAccess = overridePermissionService(alarmReceiverAccess, noDirPerm)) {

            MvcResult limited = mockMvc.perform(asUser(get("/api/alarm/receiverCandidates")
                            .param("taskId", taskId.toHexString()), caller))
                    .andExpect(status().isOk())
                    .andReturn();
            JsonNode users = assertMvcOk(limited.getResponse().getContentAsString(), "受限候选列表").path("users");
            assertEquals(1, users.size());
            assertTrue(users.get(0).path("email").isNull() || users.get(0).path("email").isMissingNode(),
                    "无目录权限时候选用户邮箱必须置 null");
            verify(stubAlarm).receiverCandidates(caller.getUserId(), List.of(taskId.toHexString()));

            MvcResult inspectOnly = mockMvc.perform(asUser(get("/api/alarm/receiverCandidates")
                            .param("inspectScope", "true"), caller))
                    .andExpect(status().isOk())
                    .andReturn();
            assertMvcOk(inspectOnly.getResponse().getContentAsString(), "新建校验无任务 ID 收敛返回");
            verify(stubAlarm).receiverCandidates(caller.getUserId(), List.of());
        }

        try (AutoCloseable ignoredPerm = overrideDataPermissionHelper(Set.of(DataPermissionActionEnums.Edit), Set.of());
             AutoCloseable ignoredSvc = overrideField(alarmController, "alarmService", stubAlarm);
             AutoCloseable ignoredCtrlPerm = overridePermissionService(alarmController, dirPerm);
             AutoCloseable ignoredAccess = overridePermissionService(alarmReceiverAccess, dirPerm)) {

            MvcResult full = mockMvc.perform(asUser(get("/api/alarm/receiverCandidates")
                            .param("taskId", taskId.toHexString()), caller))
                    .andExpect(status().isOk())
                    .andReturn();
            assertEquals("member@corp.it",
                    assertMvcOk(full.getResponse().getContentAsString(), "非云版全量目录候选")
                            .path("users").get(0).path("email").asText());
            verify(stubAlarm).receiverCandidates(null, List.of(taskId.toHexString()));
        }

        seed.forceBuildProfile("CLOUD");
        try (AutoCloseable ignoredPerm = overrideDataPermissionHelper(Set.of(DataPermissionActionEnums.Edit), Set.of());
             AutoCloseable ignoredSvc = overrideField(alarmController, "alarmService", stubAlarm);
             AutoCloseable ignoredCtrlPerm = overridePermissionService(alarmController, dirPerm);
             AutoCloseable ignoredAccess = overridePermissionService(alarmReceiverAccess, dirPerm)) {

            MvcResult cloudResp = mockMvc.perform(asUser(get("/api/alarm/receiverCandidates")
                            .param("taskId", taskId.toHexString()), caller))
                    .andExpect(status().isOk())
                    .andReturn();
            JsonNode cloudUsers = assertMvcOk(cloudResp.getResponse().getContentAsString(), "云版收敛候选").path("users");
            assertTrue(cloudUsers.get(0).path("email").isNull() || cloudUsers.get(0).path("email").isMissingNode(),
                    "云版即使有 V2_USER_MANAGEMENT 也应置空邮箱");
        }
    }

    @Test
    @DisplayName("TM-10.1-11 / TM-10.1-12 越界目录引用拒绝、存量失效放行、EMAIL 豁免及跨环境迁移映射")
    void shouldRejectOutOfScopeDirectoryReferencesAndAllowLegacyAndEmail() throws Exception {
        UserDetail caller = auth.regularUser("tm101-scope-" + shortTag()).user();
        String inScopeGroupId = new ObjectId().toHexString();
        String outScopeUserId = new ObjectId().toHexString();
        String legacyDeletedUserId = new ObjectId().toHexString();

        AlarmService stubAlarm = mock(AlarmService.class);
        AlarmReceiverCandidates scope = new AlarmReceiverCandidates();
        AlarmReceiverCandidates.CandidateGroup g = new AlarmReceiverCandidates.CandidateGroup();
        g.setId(inScopeGroupId);
        scope.setGroups(List.of(g));
        when(stubAlarm.receiverCandidates(caller.getUserId(), List.of())).thenReturn(scope);

        PermissionService noDirPerm = mock(PermissionService.class);
        when(noDirPerm.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_USER_MANAGEMENT, caller.getUserId()))
                .thenReturn(false);

        seed.forceBuildProfile("DAAS");
        try (AutoCloseable ignoredSvc = overrideField(alarmReceiverAccess, "alarmService", stubAlarm);
             AutoCloseable ignoredAccess = overridePermissionService(alarmReceiverAccess, noDirPerm)) {

            List<AlarmReceiver> current = List.of(new AlarmReceiver(AlarmReceiverType.USER, legacyDeletedUserId, null));

            BizException ex = assertThrows(BizException.class, () -> alarmReceiverAccess.checkNewReferences(
                    caller,
                    List.of(new AlarmReceiver(AlarmReceiverType.USER, legacyDeletedUserId, null),
                            new AlarmReceiver(AlarmReceiverType.USER, outScopeUserId, null)),
                    current));
            assertEquals("AlarmReceiver.OutOfScope", ex.getErrorCode());

            alarmReceiverAccess.checkNewReferences(
                    caller,
                    List.of(new AlarmReceiver(AlarmReceiverType.USER, legacyDeletedUserId, null),
                            new AlarmReceiver(AlarmReceiverType.USER_GROUP, inScopeGroupId, null),
                            new AlarmReceiver(AlarmReceiverType.EMAIL, null, "external@partner.org")),
                    current);

            TaskDto importTask = new TaskDto();
            importTask.setAlarmReceivers(List.of(
                    new AlarmReceiver(AlarmReceiverType.USER, outScopeUserId, null),
                    new AlarmReceiver(AlarmReceiverType.EMAIL, null, "ok@partner.org")));
            List<AlarmReceiver> dropped = alarmReceiverAccess.retainInScope(caller, importTask, List.of());
            assertEquals(1, dropped.size());
            assertEquals(outScopeUserId, dropped.get(0).getId());
            assertEquals(1, importTask.getAlarmReceivers().size());
            assertEquals("ok@partner.org", importTask.getAlarmReceivers().get(0).getEmail());
        }

        assertFalse(GidPrefix.matches("1001", null));
        assertFalse(GidPrefix.matches("1001", ""));
        assertTrue(GidPrefix.matches("001002", "001"));
        assertTrue(AlarmReceiverScope.sameSelection(
                List.of(new AlarmReceiver(AlarmReceiverType.EMAIL, null, " OPS@A.COM ")),
                List.of(new AlarmReceiver(AlarmReceiverType.EMAIL, null, "ops@a.com"))));

        TaskDto exported = new TaskDto();
        exported.setAlarmReceivers(List.of(new AlarmReceiver(AlarmReceiverType.USER, new ObjectId().toHexString(), "missing@corp.it")));
        exported.setEmailReceivers(List.of("snapshot@corp.it", "bad-email"));
        List<String> warnings = alarmReceiverTransfer.remapForImport(exported);
        assertFalse(warnings.isEmpty());
        assertEquals(List.of("snapshot@corp.it"), exported.getEmailReceivers());
        assertTrue(exported.getAlarmReceivers().stream().anyMatch(r -> "missing@corp.it".equals(r.getEmail())));
    }

    @Test
    @DisplayName("TM-10.1-13 list_task / addDatasourceMsg / task-alerts 鉴权边界与 OSS 委托契约")
    void shouldVerifyListTaskAddDatasourceMsgAndTaskAlertsAuth() throws Exception {
        UserDetail regular = auth.regularUser("tm101-ds-" + shortTag()).user();
        UserDetail admin = auth.admin("tm101-adm-" + shortTag()).user();
        String regularToken = seed.seedAccessToken(regular);
        String adminToken = seed.seedAccessToken(admin);

        HttpResponse<String> listTask = httpPostJson("/api/alarm/list_task",
                toJson(Map.of("taskId", new ObjectId().toHexString())),
                bearerHeaders(regularToken));
        JsonNode listTaskData = Stage9BTm10Support.assertHttpOk(listTask, "POST /api/alarm/list_task");
        assertTrue(listTaskData.path("nodeInfos").isArray());
        assertTrue(listTaskData.path("alarmList").isArray());

        HttpResponse<String> forbiddenDsMsg = httpPostJson("/api/alarm/addDatasourceMsg",
                toJson(Map.of("connectionId", new ObjectId().toHexString(), "summary", "test")),
                bearerHeaders(regularToken));
        assertEquals(403, forbiddenDsMsg.statusCode());
        assertEquals("NotAuthorized", parseJson(forbiddenDsMsg.body()).path("code").asText());

        HttpResponse<String> adminDsMsg = httpPostJson("/api/alarm/addDatasourceMsg",
                toJson(Map.of("connectionId", new ObjectId().toHexString(), "summary", "test")),
                bearerHeaders(adminToken));
        if (!isEnterpriseRuntime()) {
            assertEquals("TapOssNonSupportFunctionException", parseJson(adminDsMsg.body()).path("code").asText());
        } else {
            Stage9BTm10Support.assertHttpOk(adminDsMsg, "企业版 addDatasourceMsg");
        }

        HttpResponse<String> ingestResp = httpPostJson("/api/alarm/task-alerts",
                toJson(Map.of("taskId", new ObjectId().toHexString(), "message", "integrity risk")),
                bearerHeaders(adminToken));
        if (!isEnterpriseRuntime()) {
            assertEquals("TapOssNonSupportFunctionException", parseJson(ingestResp.body()).path("code").asText());
        }

        AlarmService stubSave = mock(AlarmService.class);
        try (AutoCloseable ignoredSvc = overrideField(alarmController, "alarmService", stubSave)) {
            ResponseMessage<Void> res = alarmController.ingestTaskAlert(new com.tapdata.tm.commons.task.dto.alarm.TaskAlertRequest());
            assertEquals("ok", res.getCode());
            verify(stubSave).ingestTaskAlert(any());
        }
        verify(stubSave, never()).delAlarm(anyString());
    }
}
