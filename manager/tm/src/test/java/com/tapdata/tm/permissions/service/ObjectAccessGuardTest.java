package com.tapdata.tm.permissions.service;

import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.module.dto.ModulesDto;
import com.tapdata.tm.modules.service.ModulesService;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.task.service.TaskService;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.query.Query;

import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ObjectAccessGuardTest {
    private ObjectAccessGuard guard;
    private PermissionService permissionService;
    private SettingsService settingsService;
    private TaskService taskService;
    private DataSourceService dataSourceService;
    private ModulesService modulesService;
    private UserDetail user;
    private UserDetail admin;

    @BeforeEach
    void setUp() {
        com.tapdata.tm.permissions.IDataPermissionHelper helper = mock(com.tapdata.tm.permissions.IDataPermissionHelper.class);
        when(helper.check(any(), any(), any(), any(), any(), any(), any()))
                .thenAnswer(inv -> ((java.util.function.Supplier<?>) inv.getArgument(5)).get());
        new com.tapdata.tm.permissions.DataPermissionHelper(helper);
        permissionService = mock(PermissionService.class);
        settingsService = mock(SettingsService.class);
        when(settingsService.isCloud()).thenReturn(false);
        ModuleAccess moduleAccess = new ModuleAccess(permissionService, settingsService);
        taskService = mock(TaskService.class);
        dataSourceService = mock(DataSourceService.class);
        modulesService = mock(ModulesService.class);

        guard = new ObjectAccessGuard();
        guard.setModuleAccess(moduleAccess);
        guard.setSettingsService(settingsService);
        guard.setTaskService(taskService);
        guard.setDataSourceService(dataSourceService);
        guard.setModulesService(modulesService);

        user = new UserDetail("u1", "cust-1", "u1", "pwd", List.of());
        admin = new UserDetail("admin", "cust-1", "admin", "pwd",
                List.of(new com.tapdata.tm.config.security.SimpleGrantedAuthority("ADMIN")));
    }

    @Test
    void requireTaskViewBlocksCrossTenantAndOtherOwnerUnknownSyncType() {
        ObjectId id = new ObjectId();
        TaskDto other = new TaskDto();
        other.setId(id);
        other.setUserId("u2");
        other.setCustomId("cust-1");
        other.setSyncType("other");
        when(taskService.dataPermissionFindById(eq(id), any(Field.class))).thenReturn(() -> other);

        BizException ex = assertThrows(BizException.class, () -> guard.requireTaskView(user, id.toHexString()));
        assertEquals("NotAuthorized", ex.getErrorCode());
        assertDoesNotThrow(() -> guard.requireTaskView(admin, id.toHexString()));

        TaskDto crossTenant = new TaskDto();
        crossTenant.setId(id);
        crossTenant.setUserId("u1");
        crossTenant.setCustomId("cust-2");
        crossTenant.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        when(taskService.dataPermissionFindById(eq(id), any(Field.class))).thenReturn(() -> crossTenant);
        assertThrows(BizException.class, () -> guard.requireTaskView(user, id.toHexString()));
    }

    @Test
    void requireConnectionViewRejectsWhenNotReturnedByPermissionQuery() {
        ObjectId connId = new ObjectId();
        DataSourceConnectionDto existing = new DataSourceConnectionDto();
        existing.setId(connId);
        existing.setUserId("u2");
        when(dataSourceService.findById(eq(connId), eq("userId"), eq("customId"))).thenReturn(existing);
        when(dataSourceService.findAllDto(any(Query.class), eq(user))).thenReturn(List.of());

        assertThrows(BizException.class, () -> guard.requireConnectionView(user, connId.toHexString()));

        when(dataSourceService.findAllDto(any(Query.class), eq(user))).thenReturn(List.of(existing));
        assertDoesNotThrow(() -> guard.requireConnectionView(user, connId.toHexString()));
    }

    @Test
    void apiIdentifierMatchingSupportsNormalizedPathsAndIds() {
        ObjectId modId = new ObjectId();
        ModulesDto dto = new ModulesDto();
        dto.setId(modId);
        dto.setApiVersion("v1");
        dto.setBasePath("orders");
        when(modulesService.findAllDto(any(Query.class), eq(user))).thenReturn(List.of(dto));

        Set<String> ids = guard.findAllVisibleApiIdentifiers(user);
        assertTrue(guard.matchesVisibleApi(modId.toHexString(), null, ids));
        assertTrue(guard.matchesVisibleApi(null, "/api/v1/orders/", ids));
        assertFalse(guard.matchesVisibleApi(null, "/api/v1/secret", ids));
        assertDoesNotThrow(() -> guard.requireApiMonitorView(user, "/api/v1/orders"));
        assertThrows(BizException.class, () -> guard.requireApiMonitorView(user, "/api/v1/secret"));
    }

    @Test
    void countNodeTasksRequiresAgentIdAndOverviewOrClusterPermissionInDaas() {
        Where where = new Where();
        where.put("agentId", "agent-1");
        where.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        where.put("status", TaskDto.STATUS_RUNNING);
        when(taskService.count(any(Query.class))).thenReturn(12L);

        assertNull(guard.countNodeTasksIfAuthorized(user, where, null, null));

        when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT, "u1")).thenReturn(true);
        assertEquals(12L, guard.countNodeTasksIfAuthorized(user, where, null, null));
        assertNull(guard.countNodeTasksIfAuthorized(user, new Where(), null, null));

        when(settingsService.isCloud()).thenReturn(true);
        assertNull(guard.countNodeTasksIfAuthorized(user, where, null, null));
    }

    @Test
    void requireTaskViewEvaluatesSupplierInsideCheckOfQueryAndClearsFreeAuth() {
        com.tapdata.tm.permissions.IDataPermissionHelper helper = mock(com.tapdata.tm.permissions.IDataPermissionHelper.class);
        new com.tapdata.tm.permissions.DataPermissionHelper(helper);

        ObjectId taskId = new ObjectId();
        AtomicInteger calls = new AtomicInteger();
        when(taskService.dataPermissionFindById(eq(taskId), any(Field.class))).thenReturn(() -> {
            TaskDto dto = new TaskDto();
            dto.setId(taskId);
            dto.setUserId("admin");
            dto.setCustomId("cust-1");
            dto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
            if (calls.incrementAndGet() > 1) {
                dto.setPermissionActions(Set.of("View"));
            }
            return dto;
        });
        when(helper.checkOfQuery(any(), any(), any(), any(), any(), any(), any())).thenAnswer(inv -> {
            UserDetail ud = inv.getArgument(0);
            assertFalse(ud.isFreeAuth(), "freeAuth must be cleared inside checkOfQuery");
            @SuppressWarnings("unchecked")
            java.util.function.Supplier<TaskDto> sup = inv.getArgument(3);
            TaskDto fetched = sup.get();
            @SuppressWarnings("unchecked")
            java.util.function.Supplier<Boolean> okSup = inv.getArgument(5);
            @SuppressWarnings("unchecked")
            java.util.function.Supplier<Boolean> failSup = inv.getArgument(6);
            return fetched != null && fetched.getPermissionActions() != null && fetched.getPermissionActions().contains("View")
                    ? okSup.get()
                    : failSup.get();
        });

        user.setFreeAuth();
        assertDoesNotThrow(() -> guard.requireTaskView(user, taskId.toHexString()));
        assertTrue(user.isFreeAuth(), "freeAuth must be restored after requireTaskView");
    }

    @Test
    void filterVisibleTaskIdsTemporarilyClearsFreeAuth() {
        ObjectId taskId = new ObjectId();
        TaskDto t = new TaskDto();
        t.setId(taskId);
        t.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);

        com.tapdata.tm.permissions.IDataPermissionHelper helper = mock(com.tapdata.tm.permissions.IDataPermissionHelper.class);
        when(helper.check(any(), any(), any(), any(), any(), any(), any())).thenAnswer(inv -> {
            UserDetail ud = inv.getArgument(0);
            assertFalse(ud.isFreeAuth(), "freeAuth must be cleared inside filterVisibleTaskIds");
            return ((java.util.function.Supplier<?>) inv.getArgument(5)).get();
        });
        new com.tapdata.tm.permissions.DataPermissionHelper(helper);
        when(taskService.findAllDto(any(Query.class), eq(user))).thenReturn(List.of(t));

        user.setFreeAuth();
        Set<ObjectId> visible = guard.filterVisibleTaskIds(user, List.of(t));
        assertEquals(Set.of(taskId), visible);
        assertTrue(user.isFreeAuth(), "freeAuth must be restored after filterVisibleTaskIds");
    }

    @Test
    void apiMonitorPathsMatchApiPathUtilAndPathsAndPathSetting() {
        ObjectId apiId = new ObjectId();
        com.tapdata.tm.module.dto.ModulesDto dto = new com.tapdata.tm.module.dto.ModulesDto();
        dto.setId(apiId);
        dto.setApiVersion("v1");
        dto.setBasePath("orders");
        dto.setPrefix("list");
        com.tapdata.tm.module.entity.Path customPath = new com.tapdata.tm.module.entity.Path();
        customPath.setPath("/custom/orders/summary");
        dto.setPaths(List.of(customPath));
        com.tapdata.tm.module.dto.PathSetting postSetting = new com.tapdata.tm.module.dto.PathSetting();
        postSetting.setMethod("POST");
        postSetting.setPath("/search");
        dto.setPathSetting(List.of(postSetting));

        org.mockito.ArgumentCaptor<Query> queryCaptor = org.mockito.ArgumentCaptor.forClass(Query.class);
        when(modulesService.findAllDto(queryCaptor.capture(), eq(user))).thenReturn(List.of(dto));

        Set<String> visible = guard.findAllVisibleApiIdentifiers(user);
        org.bson.Document fieldsObj = queryCaptor.getValue().getFieldsObject();
        assertTrue(fieldsObj.containsKey("paths"));
        assertTrue(fieldsObj.containsKey("pathSetting"));

        assertTrue(guard.matchesVisibleApi(null, "/api/v1/orders/list", visible));
        assertTrue(guard.matchesVisibleApi(null, "/api/v1/orders/list/search", visible));
        assertTrue(guard.matchesVisibleApi(null, "/api/v1/orders/list//search", visible));
        assertTrue(guard.matchesVisibleApi(null, "/api/v1/orders/list/GET", visible));
        assertTrue(guard.matchesVisibleApi(null, "/custom/orders/summary", visible));
        assertFalse(guard.matchesVisibleApi(null, "/api/v1/secret/list", visible));

        assertDoesNotThrow(() -> guard.requireApiMonitorView(user, "/api/v1/orders/list"));
        assertDoesNotThrow(() -> guard.requireApiMonitorView(user, "/api/v1/orders/list/search"));
        assertDoesNotThrow(() -> guard.requireApiMonitorView(user, "/custom/orders/summary"));
        assertThrows(BizException.class, () -> guard.requireApiMonitorView(user, "/api/v1/secret/list"));
    }

    @Test
    void countNodeTasksIfAuthorizedAppliesWhereShareCacheWhenArgIsNull() {
        when(permissionService.checkCurrentUserHasPermission(
                eq(DataPermissionEnumsName.V2_DASHBOARD), eq(user.getUserId()))).thenReturn(true);
        org.mockito.ArgumentCaptor<Query> queryCaptor = org.mockito.ArgumentCaptor.forClass(Query.class);
        when(taskService.count(queryCaptor.capture())).thenReturn(3L);

        Where where = new Where();
        where.put("agentId", "agent-1");
        where.put("syncType", "migrate");
        com.tapdata.tm.utils.TaskFilter.filter(where);

        Long count = guard.countNodeTasksIfAuthorized(user, where, null, null);
        assertEquals(3L, count);

        org.bson.Document queryDoc = queryCaptor.getValue().getQueryObject();
        assertTrue(queryDoc.containsKey("shareCache"), "count query must inherit shareCache filter from where");
        Object shareCacheCond = queryDoc.get("shareCache");
        assertTrue(shareCacheCond instanceof org.bson.Document doc && Boolean.TRUE.equals(doc.get("$ne")));

        // Explicit boolean argument still overrides where.shareCache
        guard.countNodeTasksIfAuthorized(user, where, null, true);
        org.bson.Document explicitDoc = queryCaptor.getValue().getQueryObject();
        assertEquals(Boolean.TRUE, explicitDoc.get("shareCache"));
    }

    @Test
    void requireTaskViewByRecordIdSupportsSharedViewerBlocksUnauthorizedAndHandlesMissing() {
        com.tapdata.tm.permissions.IDataPermissionHelper helper = mock(com.tapdata.tm.permissions.IDataPermissionHelper.class);
        new com.tapdata.tm.permissions.DataPermissionHelper(helper);

        // Missing record returns false
        when(taskService.findOne(any(Query.class))).thenReturn(null);
        assertFalse(guard.requireTaskViewByRecordId(user, "missing-rec"));

        // Shared viewer allowed via checkOfQuery
        ObjectId sharedTaskId = new ObjectId();
        TaskDto sharedTask = new TaskDto();
        sharedTask.setId(sharedTaskId);
        sharedTask.setUserId("owner-other");
        sharedTask.setCustomId("cust-1");
        sharedTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        sharedTask.setPermissionActions(Set.of("View"));
        when(taskService.findOne(any(Query.class))).thenReturn(sharedTask);
        when(taskService.dataPermissionFindById(eq(sharedTaskId), any(Field.class))).thenReturn(() -> sharedTask);
        when(helper.checkOfQuery(any(), any(), any(), any(), any(), any(), any())).thenAnswer(inv -> {
            @SuppressWarnings("unchecked")
            java.util.function.Supplier<TaskDto> sup = inv.getArgument(3);
            TaskDto fetched = sup.get();
            @SuppressWarnings("unchecked")
            java.util.function.Supplier<Boolean> okSup = inv.getArgument(5);
            @SuppressWarnings("unchecked")
            java.util.function.Supplier<Boolean> failSup = inv.getArgument(6);
            return fetched != null && fetched.getPermissionActions() != null && fetched.getPermissionActions().contains("View")
                    ? okSup.get()
                    : failSup.get();
        });
        assertTrue(guard.requireTaskViewByRecordId(user, "rec-shared"));

        // Unauthorized non-owner rejected with NotAuthorized
        ObjectId secretTaskId = new ObjectId();
        TaskDto secretTask = new TaskDto();
        secretTask.setId(secretTaskId);
        secretTask.setUserId("owner-other");
        secretTask.setCustomId("cust-1");
        secretTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        when(taskService.findOne(any(Query.class))).thenReturn(secretTask);
        when(taskService.dataPermissionFindById(eq(secretTaskId), any(Field.class))).thenReturn(() -> secretTask);
        BizException ex = assertThrows(BizException.class, () -> guard.requireTaskViewByRecordId(user, "rec-secret"));
        assertEquals("NotAuthorized", ex.getErrorCode());
    }

    @Test
    void canViewEngineViaTasksValidatesTaskAgentBinding() {
        ObjectId allowedTaskId = new ObjectId();
        org.mockito.ArgumentCaptor<Query> queryCaptor = org.mockito.ArgumentCaptor.forClass(Query.class);
        when(taskService.count(queryCaptor.capture())).thenReturn(1L);

        assertTrue(guard.canViewEngineViaTasks(user, "engine-bound", List.of(allowedTaskId.toHexString())));
        org.bson.Document queryDoc = queryCaptor.getValue().getQueryObject();
        assertEquals("engine-bound", queryDoc.get("agentId"));
        assertEquals(new org.bson.Document("$in", List.of(allowedTaskId)), queryDoc.get("_id"));
        assertEquals(new org.bson.Document("$ne", true), queryDoc.get("is_deleted"));

        when(taskService.count(any(Query.class))).thenReturn(0L);
        assertFalse(guard.canViewEngineViaTasks(user, "engine-other", List.of(allowedTaskId.toHexString())));
        assertFalse(guard.canViewEngineViaTasks(user, "engine-bound", List.of()));
        assertFalse(guard.canViewEngineViaTasks(user, "engine-bound", List.of("not-an-object-id")));
        assertFalse(guard.canViewEngineViaTasks(user, " ", List.of(allowedTaskId.toHexString())));
        assertFalse(guard.canViewEngineViaTasks(null, "engine-bound", List.of(allowedTaskId.toHexString())));
        assertTrue(guard.canViewEngineViaTasks(admin, "engine-any", List.of(allowedTaskId.toHexString())));
    }

    @Test
    void requireTaskViewAndFilterVisibleTaskIdsClearRequestAttributesToBlockAgentUserAgentBypass() {
        com.tapdata.tm.permissions.IDataPermissionHelper helper = mock(com.tapdata.tm.permissions.IDataPermissionHelper.class);
        new com.tapdata.tm.permissions.DataPermissionHelper(helper);

        ObjectId secretTaskId = new ObjectId();
        TaskDto secretTask = new TaskDto();
        secretTask.setId(secretTaskId);
        secretTask.setUserId("other-owner");
        secretTask.setCustomId("cust-1");
        secretTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        when(taskService.dataPermissionFindById(eq(secretTaskId), any(Field.class))).thenReturn(() -> secretTask);

        // Simulate enterprise DataPermissionHelperImpl.isAgentReq(): bypasses check if RequestAttributes carries User-Agent: Java/FlowEngine
        when(helper.checkOfQuery(any(), any(), any(), any(), any(), any(), any())).thenAnswer(inv -> {
            org.springframework.web.context.request.RequestAttributes attrs =
                    org.springframework.web.context.request.RequestContextHolder.getRequestAttributes();
            if (attrs instanceof org.springframework.web.context.request.ServletRequestAttributes sra) {
                String ua = sra.getRequest().getHeader("user-agent");
                if (ua != null && (ua.contains("Java") || ua.contains("Node") || ua.contains("FlowEngine"))) {
                    return ((java.util.function.Supplier<?>) inv.getArgument(5)).get();
                }
            }
            return ((java.util.function.Supplier<?>) inv.getArgument(6)).get();
        });
        when(helper.check(any(), any(), any(), any(), any(), any(), any())).thenAnswer(inv -> {
            assertNull(org.springframework.web.context.request.RequestContextHolder.getRequestAttributes(),
                    "RequestAttributes must be cleared inside data permission check");
            return ((java.util.function.Supplier<?>) inv.getArgument(5)).get();
        });
        when(taskService.findAllDto(any(Query.class), eq(user))).thenReturn(List.of());

        org.springframework.mock.web.MockHttpServletRequest req = new org.springframework.mock.web.MockHttpServletRequest();
        req.addHeader("User-Agent", "Java/17 FlowEngine");
        org.springframework.web.context.request.ServletRequestAttributes originalAttrs =
                new org.springframework.web.context.request.ServletRequestAttributes(req);
        org.springframework.web.context.request.RequestContextHolder.setRequestAttributes(originalAttrs);
        try {
            BizException ex = assertThrows(BizException.class,
                    () -> guard.requireTaskView(user, secretTaskId.toHexString()));
            assertEquals("NotAuthorized", ex.getErrorCode());
            assertEquals(originalAttrs,
                    org.springframework.web.context.request.RequestContextHolder.getRequestAttributes(),
                    "RequestAttributes must be restored after requireTaskView");

            Set<ObjectId> visible = guard.filterVisibleTaskIds(user, List.of(secretTask));
            assertTrue(visible.isEmpty());
            assertEquals(originalAttrs,
                    org.springframework.web.context.request.RequestContextHolder.getRequestAttributes(),
                    "RequestAttributes must be restored after filterVisibleTaskIds");
        } finally {
            org.springframework.web.context.request.RequestContextHolder.resetRequestAttributes();
        }
    }

    @Test
    void moduleAccessAllowedConsistentlyPermitsRootUser() {
        ModuleAccess moduleAccess = new ModuleAccess(permissionService, settingsService);
        when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_DASHBOARD, "admin")).thenReturn(false);
        assertTrue(moduleAccess.allowed(admin, DataPermissionEnumsName.V2_DASHBOARD));
        assertDoesNotThrow(() -> moduleAccess.require(admin, DataPermissionEnumsName.V2_DASHBOARD));
    }
}
