package com.tapdata.tm.permissions.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.init.PatchVersion;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.userLog.controller.UserLogController;
import com.tapdata.tm.userLog.service.UserLogService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.core.io.ClassPathResource;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** L2: real module access decisions, audit list gate and permission seed; permission/settings storage are boundaries. */
@Timeout(10)
class ModuleAccessIT {
    private static final String SEED_VERSION = "4.25-1";
    private static final String AUDIT_SEED_VERSION = "4.25-4";
    private static final String ADMIN_ROLE = "5b9a0a383fcba02649524bf1";
    private GenericApplicationContext context;
    private ModuleAccess access;
    private PermissionService permissions;
    private SettingsService settings;
    private UserDetail user;

    @BeforeEach
    void setUp() {
        permissions = mock(PermissionService.class);
        settings = mock(SettingsService.class);
        user = new UserDetail("u1", "customer", "u1", "unused", List.of());
        context = new GenericApplicationContext();
        context.registerBean(ModuleAccess.class, () -> new ModuleAccess(permissions, settings));
        context.refresh();
        access = context.getBean(ModuleAccess.class);
    }

    @AfterEach
    void tearDown() {
        user.setFreeAuth(false);
        context.close();
    }

    @Test
    @DisplayName("AC10 模块权限判定：权限点放行并可看全部；云版放行但不看全部；URL 白名单标记 freeAuth 不放行")
    void should_decide_by_permission_cloud_and_free_auth() {
        String perm = DataPermissionEnumsName.V2_ALARM_EVENT;
        assertThat(access.allowed(user, perm)).isFalse();
        assertThat(access.allData(user, perm)).isFalse();
        assertThatThrownBy(() -> access.require(user, perm))
                .isInstanceOfSatisfying(BizException.class, e -> assertThat(e.getErrorCode()).isEqualTo("NotAuthorized"));
        assertThat(access.allowed(null, perm)).isFalse();

        when(permissions.checkCurrentUserHasPermission(perm, "u1")).thenReturn(true);
        assertThat(access.allowed(user, perm)).isTrue();
        assertThat(access.allData(user, perm)).isTrue();
        assertThat(access.allowed(user, DataPermissionEnumsName.V2_ALARM_EVENT_ACK_CLOSE)).isFalse();

        when(settings.isCloud()).thenReturn(true);
        assertThat(access.allowed(user, DataPermissionEnumsName.V2_AUDIT_LOG)).isTrue();
        assertThat(access.allData(user, perm)).isFalse();

        // freeAuth 只标记命中 Agent/集群等 URL 白名单的请求，与模块权限无关
        when(settings.isCloud()).thenReturn(false);
        user.setFreeAuth(true);
        assertThat(access.allowed(user, DataPermissionEnumsName.V2_NOTIFICATION_RECORD)).isFalse();
        assertThat(access.allData(user, DataPermissionEnumsName.V2_NOTIFICATION_RECORD)).isFalse();

        // root 管理员在 allowed / require / allowedAny / allData 上保持一致放行
        UserDetail root = new UserDetail("admin", "customer", "admin", "unused",
                List.of(new com.tapdata.tm.config.security.SimpleGrantedAuthority("ADMIN")));
        assertThat(access.allowed(root, DataPermissionEnumsName.V2_DASHBOARD)).isTrue();
        access.require(root, DataPermissionEnumsName.V2_DASHBOARD);
    }

    @Test
    @DisplayName("AC10 操作审计列表需要审计查看权限，无权限时不查询；有权限查看全部用户日志，云版仍按原用户范围")
    void should_gate_audit_log_list() {
        UserLogService logs = mock(UserLogService.class);
        when(logs.find(any(Filter.class), eq(user), anyBoolean())).thenReturn(new Page<>());
        UserLogController controller = spy(new UserLogController(logs, access));
        doReturn(user).when(controller).getLoginUser();

        assertThatThrownBy(() -> controller.list(null)).isInstanceOf(BizException.class);
        verify(logs, never()).find(any(Filter.class), any(UserDetail.class), anyBoolean());

        when(permissions.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_AUDIT_LOG, "u1")).thenReturn(true);
        controller.list(null);
        verify(logs).find(any(Filter.class), eq(user), eq(true));

        when(settings.isCloud()).thenReturn(true);
        controller.list(null);
        verify(logs).find(any(Filter.class), eq(user), eq(false));
    }

    @Test
    @DisplayName("AC10 权限种子：新增权限树、页面路径与前端路由一致，并授予内置 admin 角色；同时创建通知链路索引")
    void should_seed_permissions_for_admin() throws IOException {
        // 补丁版本记录最新可执行补丁，权限种子资源版本独立维护。
        JsonNode seed = new ObjectMapper().readTree(read("init/idaas/" + SEED_VERSION + ".json"));

        Map<String, JsonNode> perms = new HashMap<>();
        Set<String> granted = new HashSet<>();
        Map<String, Set<String>> indexes = new HashMap<>();
        for (JsonNode block : seed) {
            if (block.has("createIndexes")) {
                block.get("indexes").forEach(i -> indexes.computeIfAbsent(block.get("createIndexes").asText(), k -> new HashSet<>())
                        .add(i.get("name").asText() + "=" + i.get("key").toString()));
                continue;
            }
            for (JsonNode update : block.get("updates")) {
                JsonNode set = update.get("u").get("$set");
                assertThat(update.get("upsert").asBoolean()).isTrue();
                if ("Permission".equals(block.get("update").asText())) {
                    assertThat(update.get("q").get("name").asText()).isEqualTo(set.get("name").asText());
                    perms.put(set.get("name").asText(), set);
                } else if ("RoleMapping".equals(block.get("update").asText())) {
                    assertThat(update.get("q").get("roleId").get("$oid").asText()).isEqualTo(ADMIN_ROLE);
                    assertThat(set.get("principalType").asText()).isEqualTo("PERMISSION");
                    granted.add(set.get("principalId").asText());
                }
            }
        }

        assertThat(perms.keySet()).containsExactlyInAnyOrder("v2_ops-center", "v2_alarm_event", "v2_alarm_event_ack_close",
                "v2_message-center", "v2_notification_record", "v2_audit_log", "v2_audit_log_list");
        assertThat(granted).isEqualTo(perms.keySet());
        assertThat(perms.keySet()).contains(DataPermissionEnumsName.V2_ALARM_EVENT, DataPermissionEnumsName.V2_ALARM_EVENT_ACK_CLOSE,
                DataPermissionEnumsName.V2_NOTIFICATION_RECORD, DataPermissionEnumsName.V2_AUDIT_LOG);
        assertParent(perms, "v2_alarm_event", "v2_ops-center");
        assertParent(perms, "v2_alarm_event_ack_close", "v2_alarm_event");
        assertParent(perms, "v2_notification_record", "v2_message-center");
        assertParent(perms, "v2_audit_log", "v2_system-management");
        assertParent(perms, "v2_audit_log_list", "v2_audit_log");
        assertPage(perms, "v2_alarm_event", "/alarm-events");
        assertPage(perms, "v2_notification_record", "/notification-records");
        assertPage(perms, "v2_audit_log_list", "/operation-audit");
        assertThat(perms.get("v2_alarm_event_ack_close").get("resources").get(0).get("type").asText()).isEqualTo("button");

        // 库内聚合按告警/消息关联投递、按告警回查消息依赖的索引，与实体声明一致
        assertThat(indexes.get("NotificationDelivery")).containsExactlyInAnyOrder(
                "alarm_channel_status={\"alarmEventId\":1,\"channel\":1,\"status\":1}",
                "message_channel_status={\"messageId\":1,\"channel\":1,\"status\":1}",
                "recipient_created={\"recipientAddress\":1,\"createTime\":-1}");
        assertThat(indexes.get("Message")).containsExactly("alarmEventId_1_createTime_-1={\"alarmEventId\":1,\"createTime\":-1}");
        org.springframework.data.mongodb.core.index.CompoundIndexes declared = com.tapdata.tm.notification.delivery.entity.NotificationDelivery.class
                .getAnnotation(org.springframework.data.mongodb.core.index.CompoundIndexes.class);
        assertThat(java.util.Arrays.stream(declared.value()).map(org.springframework.data.mongodb.core.index.CompoundIndex::name))
                .containsExactlyInAnyOrder("alarm_channel_status", "message_channel_status", "recipient_created");
    }

    @Test
    @DisplayName("TAP-13018 审计种子：导出权限挂在审计日志下并授予内置 admin，保留期设置默认 90 天，审计查询与异步登记索引")
    void should_seed_audit_permissions() throws IOException {
        assertThat(PatchVersion.valueOf(read("init/idaas/version").trim()))
                .isGreaterThanOrEqualTo(PatchVersion.valueOf(AUDIT_SEED_VERSION));
        JsonNode seed = new ObjectMapper().readTree(read("init/idaas/" + AUDIT_SEED_VERSION + ".json"));
        Map<String, JsonNode> perms = new HashMap<>();
        Set<String> granted = new HashSet<>();
        Map<String, Set<String>> indexes = new HashMap<>();
        JsonNode retention = null;
        for (JsonNode block : seed) {
            if (block.has("createIndexes")) {
                block.get("indexes").forEach(i -> indexes.computeIfAbsent(block.get("createIndexes").asText(), k -> new HashSet<>())
                        .add(i.get("name").asText()));
                continue;
            }
            for (JsonNode update : block.get("updates")) {
                assertThat(update.get("upsert").asBoolean()).isTrue();
                JsonNode set = update.get("u").get("$set");
                switch (block.get("update").asText()) {
                    case "Permission" -> perms.put(set.get("name").asText(), set);
                    case "RoleMapping" -> {
                        assertThat(update.get("q").get("roleId").get("$oid").asText()).isEqualTo(ADMIN_ROLE);
                        granted.add(set.get("principalId").asText());
                    }
                    case "Settings" -> retention = update.get("u");
                    default -> throw new AssertionError("unexpected seed block " + block.get("update"));
                }
            }
        }
        assertThat(perms).containsKeys(DataPermissionEnumsName.V2_AUDIT_LOG, "v2_audit_log_list", DataPermissionEnumsName.V2_AUDIT_LOG_EXPORT);
        assertParent(perms, DataPermissionEnumsName.V2_AUDIT_LOG_EXPORT, DataPermissionEnumsName.V2_AUDIT_LOG);
        // 角色页以页面节点开启访问，模块节点必须同时是页面（F-01：否则被授予页面的用户接口 401）
        assertThat(perms.get(DataPermissionEnumsName.V2_AUDIT_LOG).get("resources").get(0).get("type").asText()).isEqualTo("page");
        assertPage(perms, DataPermissionEnumsName.V2_AUDIT_LOG, "/operation-audit");
        assertThat(perms.get(DataPermissionEnumsName.V2_AUDIT_LOG_EXPORT).get("resources").get(0).get("type").asText()).isEqualTo("button");
        assertThat(perms.get(DataPermissionEnumsName.V2_AUDIT_LOG).get("description").asText()).isEqualTo("审计日志");
        assertPage(perms, "v2_audit_log_list", "/operation-audit");
        assertThat(granted).containsExactlyInAnyOrder(DataPermissionEnumsName.V2_AUDIT_LOG_LIST, DataPermissionEnumsName.V2_AUDIT_LOG_EXPORT);
        assertThat(retention).isNotNull();
        assertThat(retention.get("$set").get("key").asText()).isEqualTo("audit.log.retention.days");
        assertThat(retention.get("$setOnInsert").get("value").asInt()).isEqualTo(90);
        assertThat(retention.get("$setOnInsert").get("last_update").asInt()).isZero();
        assertThat(retention.get("$setOnInsert").get("last_update_by").asText()).isEmpty();
        assertThat(retention.get("$set").has("last_update")).isFalse();
        assertThat(retention.get("$set").has("last_update_by")).isFalse();
        assertThat(indexes.get("UserLogs")).contains("eventId_1", "operationId_1_timestamp_1", "type_1_timestamp_-1_eventId_-1");
        assertThat(indexes.get("AuditOperations")).containsExactly("createdAt_ttl");
    }

    private static void assertParent(Map<String, JsonNode> perms, String name, String parent) {
        assertThat(perms.get(name).get("parentId").asText()).isEqualTo(parent);
    }

    private static void assertPage(Map<String, JsonNode> perms, String name, String path) {
        JsonNode resource = perms.get(name).get("resources").get(0);
        assertThat(resource.get("type").asText()).isEqualTo("page");
        assertThat(resource.get("code").asText()).isEqualTo(name);
        assertThat(resource.get("path").asText()).isEqualTo(path);
    }

    private static String read(String path) throws IOException {
        try (InputStream in = new ClassPathResource(path).getInputStream()) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
