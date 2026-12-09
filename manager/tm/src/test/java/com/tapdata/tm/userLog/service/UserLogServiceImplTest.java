package com.tapdata.tm.userLog.service;

import com.tapdata.tm.audit.AuditAction;
import com.tapdata.tm.audit.AuditEvent;
import com.tapdata.tm.audit.AuditEventService;
import com.tapdata.tm.audit.AuditRequestContext;
import com.tapdata.tm.audit.LegacyAuditMapping;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.task.constant.SyncType;
import com.tapdata.tm.userLog.constant.Modular;
import com.tapdata.tm.userLog.constant.Operation;
import com.tapdata.tm.userLog.constant.UserLogTemplateKey;
import com.tapdata.tm.userLog.constant.UserLogType;
import com.tapdata.tm.userLog.dto.UserLogDto;
import com.tapdata.tm.userLog.repository.UserLogRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Properties;

import com.tapdata.tm.userLog.entity.UserLogs;
import org.bson.types.ObjectId;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.*;

public class UserLogServiceImplTest {
    private UserLogServiceImpl userLogService;
    @BeforeEach
    void beforeEach() {
        userLogService = mock(UserLogServiceImpl.class);
    }
    @Nested
    class testAddUserLogWithSystemStart {
        @Test
        void testBoolean() {
            UserDetail userDetail = mock(UserDetail.class);
            doCallRealMethod().when(userLogService).addUserLog(Modular.USER, Operation.CREATE, userDetail, null, "", true);
            userLogService.addUserLog(Modular.USER, Operation.CREATE, userDetail, null, "", true);
            verify(userLogService, times(1)).addUserLog(Modular.USER, Operation.CREATE, userDetail, null, UserLogType.USER_OPERATION, "", null, false, true);
        }
        @Test
        void testNotNull() {
            UserDetail userDetail = mock(UserDetail.class);
            doCallRealMethod().when(userLogService).addUserLog(Modular.USER, Operation.CREATE, userDetail, null, "", "");
            userLogService.addUserLog(Modular.USER, Operation.CREATE, userDetail, null, "", "");
            verify(userLogService, times(1)).addUserLog(Modular.USER, Operation.CREATE, userDetail, null, UserLogType.USER_OPERATION, "", null, false, true);
        }
        @Test
        void testIsNull() {
            UserDetail userDetail = mock(UserDetail.class);
            doCallRealMethod().when(userLogService).addUserLog(Modular.USER, Operation.CREATE, userDetail, null, "", null);
            userLogService.addUserLog(Modular.USER, Operation.CREATE, userDetail, null, "", null);
            verify(userLogService, times(1)).addUserLog(Modular.USER, Operation.CREATE, userDetail, null, UserLogType.USER_OPERATION, "", null, false, false);
        }
    }

    @Nested
    class RenderI18nMessage {
        @BeforeEach
        void beforeEach() {
            userLogService = new UserLogServiceImpl(mock(UserLogRepository.class));
        }

        @Test
        void testDefaultTemplateWithModuleName() {
            UserLogDto dto = new UserLogDto();
            dto.setUsername("alice");
            dto.setModular("connection");
            dto.setOperation("create");
            dto.setParameter1("mysql_conn");

            String message = userLogService.renderI18nMessage(dto, Locale.CHINA);

            assertEquals("用户 {user} 创建了 连接 {parameter1}", message);
        }

        @Test
        void testDefaultTemplateWithMissingModuleName() {
            UserLogDto dto = new UserLogDto();
            dto.setUsername("alice");
            dto.setModular("unknown");
            dto.setOperation("create");
            dto.setParameter1("source");

            String message = userLogService.renderI18nMessage(dto, Locale.CHINA);

            assertEquals("用户 {user} 创建了 unknown {parameter1}", message);
        }

        @Test
        void testFallbackWhenSpecificAndDefaultTemplateMissing() {
            UserLogDto dto = new UserLogDto();
            dto.setUsername("alice");
            dto.setModular("sync");
            dto.setOperation("not_exists");
            dto.setParameter1("order_sync");

            String message = userLogService.renderI18nMessage(dto, Locale.CHINA);

            assertEquals("alice sync.not_exists order_sync", message);
        }

        @Test
        void testEnglishTemplate() {
            UserLogDto dto = new UserLogDto();
            dto.setUsername("alice");
            dto.setModular("sync");
            dto.setOperation("restart");
            dto.setParameter1("order_sync");

            String message = userLogService.renderI18nMessage(dto, Locale.US);

            assertEquals("User {user} restarted Sync Task {parameter1}", message);
        }

        @Test
        void testRestartUsesDefaultTemplateWithModuleName() {
            UserLogDto dto = new UserLogDto();
            dto.setUsername("alice");
            dto.setModular("migration");
            dto.setOperation("restart");
            dto.setParameter1("order_migration");

            String message = userLogService.renderI18nMessage(dto, Locale.US);

            assertEquals("User {user} restarted Migration Task {parameter1}", message);
        }

        @Test
        void testSpecificTemplateOverridesDefaultTemplate() {
            UserLogDto dto = new UserLogDto();
            dto.setUsername("alice");
            dto.setModular("mcp");
            dto.setOperation("connected");
            dto.setParameter1("server");

            String message = userLogService.renderI18nMessage(dto, Locale.US);

            assertEquals("User {user} connected MCP", message);
        }

        @Test
        void testReadAllTemplateWithModuleName() {
            UserLogDto dto = new UserLogDto();
            dto.setUsername("alice");
            dto.setModular("message");
            dto.setOperation("readAll");

            String message = userLogService.renderI18nMessage(dto, Locale.US);

            assertEquals("User {user} marked all items in Notification as read", message);
        }

        @Test
        void testDeleteAllTemplateWithModuleName() {
            UserLogDto dto = new UserLogDto();
            dto.setUsername("alice");
            dto.setModular("message");
            dto.setOperation("deleteAll");

            String message = userLogService.renderI18nMessage(dto, Locale.US);

            assertEquals("User {user} deleted all items in Notification", message);
        }
    }

    @Nested
    class UserLogsTemplateCoverage {
        private final List<String> templateFiles = Arrays.asList(
                "userLogsTemplate.properties",
                "userLogsTemplate_en_US.properties",
                "userLogsTemplate_zh_CN.properties",
                "userLogsTemplate_zh_TW.properties"
        );

        @Test
        void testEveryOperationHasTemplate() throws IOException {
            for (String templateFile : templateFiles) {
                Properties properties = loadTemplate(templateFile);
                List<String> missingKeys = new ArrayList<>();
                for (Operation operation : Operation.values()) {
                    String defaultKey = UserLogTemplateKey.defaultOperation(operation.getValue());
                    if (properties.containsKey(defaultKey) || hasSpecificOperationTemplate(properties, operation.getValue())) {
                        continue;
                    }
                    missingKeys.add(defaultKey);
                }

                assertTrue(missingKeys.isEmpty(), templateFile + " missing operation templates: " + missingKeys);
            }
        }

        @Test
        void testEveryModularHasModuleNameTemplate() throws IOException {
            for (String templateFile : templateFiles) {
                Properties properties = loadTemplate(templateFile);
                List<String> missingKeys = new ArrayList<>();
                for (Modular modular : Modular.values()) {
                    String moduleKey = UserLogTemplateKey.moduleName(modular.getValue());
                    if (!properties.containsKey(moduleKey)) {
                        missingKeys.add(moduleKey);
                    }
                }

                assertTrue(missingKeys.isEmpty(), templateFile + " missing module name templates: " + missingKeys);
            }
        }

        @Test
        void testEverySyncTypeCanMapToModular() {
            List<String> missingMappings = new ArrayList<>();
            for (SyncType syncType : SyncType.values()) {
                Modular modular = Modular.ofTaskSyncType(syncType.getValue());
                Modular expected = switch (syncType) {
                    case SYNC -> Modular.SYNC;
                    case MIGRATE -> Modular.MIGRATION;
                    case LOG_COLLECTOR -> Modular.LOG_COLLECTOR;
                    case CONN_HEARTBEAT -> Modular.CONN_HEARTBEAT;
                };
                if (expected != modular) {
                    missingMappings.add(syncType.getValue());
                }
            }

            assertTrue(missingMappings.isEmpty(),
                    "SyncType values must map to a valid Modular in Modular.ofTaskSyncType: " + missingMappings);
            assertEquals(Modular.MEM_CACHE, Modular.ofTaskSyncType(TaskDto.SYNC_TYPE_MEM_CACHE));
            assertEquals(Modular.MIGRATION, Modular.ofTaskSyncType(TaskDto.SYNC_TYPE_TEST_RUN));
            assertEquals(Modular.MIGRATION, Modular.ofTaskSyncType(TaskDto.SYNC_TYPE_PREVIEW));
            assertEquals(Modular.MIGRATION, Modular.ofTaskSyncType(TaskDto.SYNC_TYPE_DEDUCE_SCHEMA));
            assertEquals(Modular.MIGRATION, Modular.ofTaskSyncType(null));
        }

        private Properties loadTemplate(String templateFile) throws IOException {
            Properties properties = new Properties();
            try (InputStream inputStream = getClass().getClassLoader().getResourceAsStream(templateFile)) {
                assertTrue(inputStream != null, "Template file not found: " + templateFile);
                properties.load(inputStream);
            }
            return properties;
        }

        private boolean hasSpecificOperationTemplate(Properties properties, String operation) {
            String internalPrefix = UserLogTemplateKey.PREFIX + "_";
            return properties.stringPropertyNames().stream()
                    .anyMatch(key -> key.startsWith(UserLogTemplateKey.PREFIX)
                            && !key.startsWith(internalPrefix)
                            && key.endsWith("." + operation));
        }
    }

    @Nested
    class TestAddUserLogWithSevenParameters {
        private UserLogRepository userLogRepository;
        private UserLogServiceImpl realUserLogService;
        private UserDetail userDetail;

        @BeforeEach
        void setUp() {
            userLogRepository = mock(UserLogRepository.class);
            realUserLogService = new UserLogServiceImpl(userLogRepository);
            ReflectionTestUtils.setField(realUserLogService, "userLogRepository", userLogRepository);
            userDetail = mock(UserDetail.class);
            when(userDetail.getUserId()).thenReturn("user_123");
            when(userDetail.getUsername()).thenReturn("test_user");
        }

        @Test
        void testAddUserLogWithValidSourceId() {
            String sourceId = "675fa0e310853b4b042db50c";
            String p1 = "param1";
            String p2 = "param2";
            String p3 = "{\"directTaskCount\":0}";

            realUserLogService.addUserLog(Modular.USER_GROUP, Operation.DELETE, userDetail, sourceId, p1, p2, p3);

            ArgumentCaptor<UserLogs> captor = ArgumentCaptor.forClass(UserLogs.class);
            verify(userLogRepository, times(1)).insert(captor.capture(), eq(userDetail));

            UserLogs captured = captor.getValue();
            assertEquals(Modular.USER_GROUP.getValue(), captured.getModular());
            assertEquals(Operation.DELETE.getValue(), captured.getOperation());
            assertEquals(new ObjectId(sourceId), captured.getSourceId());
            assertEquals(UserLogType.USER_OPERATION.getValue(), captured.getType());
            assertEquals(p1, captured.getParameter1());
            assertEquals(p2, captured.getParameter2());
            assertEquals(p3, captured.getParameter3());
            assertEquals("user_123", captured.getUserId());
            assertEquals("test_user", captured.getUsername());
        }

        @Test
        void should_mask_bare_access_code_on_write() {
            realUserLogService.addUserLog(Modular.ACCESS_CODE, Operation.UPDATE, userDetail, (String) null,
                    "synthetic-code", null, (String) null);
            ArgumentCaptor<UserLogs> captor = ArgumentCaptor.forClass(UserLogs.class);
            verify(userLogRepository).insert(captor.capture(), eq(userDetail));
            assertEquals("***", captor.getValue().getParameter1());
        }

        @Test
        void testAddUserLogWithNullSourceId() {
            String p1 = "param1";
            String p2 = null;
            String p3 = "{\"directTaskCount\":2}";

            realUserLogService.addUserLog(Modular.USER_GROUP, Operation.DELETE, userDetail, (String) null, p1, p2, p3);

            ArgumentCaptor<UserLogs> captor = ArgumentCaptor.forClass(UserLogs.class);
            verify(userLogRepository, times(1)).insert(captor.capture(), eq(userDetail));

            UserLogs captured = captor.getValue();
            assertEquals(Modular.USER_GROUP.getValue(), captured.getModular());
            assertEquals(Operation.DELETE.getValue(), captured.getOperation());
            assertNull(captured.getSourceId());
            assertEquals(UserLogType.USER_OPERATION.getValue(), captured.getType());
            assertEquals(p1, captured.getParameter1());
            assertNull(captured.getParameter2());
            assertEquals(p3, captured.getParameter3());
            assertEquals("user_123", captured.getUserId());
            assertEquals("test_user", captured.getUsername());
        }
    }


    @Nested
    class FindScope {
        private UserLogRepository repository;
        private UserDetail userDetail;
        private Filter filter;

        @BeforeEach
        void beforeEach() {
            repository = mock(UserLogRepository.class);
            userLogService = new UserLogServiceImpl(repository);
            ReflectionTestUtils.setField(userLogService, "userLogRepository", repository);
            userDetail = mock(UserDetail.class);
            filter = new Filter(new Where());
        }

        @Test
        void testAllDataQueriesAllUsers() {
            UserLogs log = new UserLogs();
            log.setId(new ObjectId());
            log.setUsername("bob");
            when(repository.findAll(filter)).thenReturn(List.of(log));
            when(repository.count(filter.getWhere())).thenReturn(1L);

            Page<UserLogDto> page = userLogService.find(filter, userDetail, true);

            assertEquals(1L, page.getTotal());
            assertEquals("bob", page.getItems().get(0).getUsername());
            verify(repository, never()).findAll(any(Filter.class), any(UserDetail.class));
            verify(repository, never()).count(any(Where.class), any(UserDetail.class));
        }

        @Test
        void should_mask_bare_historical_access_code_on_read() {
            UserLogs log = new UserLogs();
            log.setId(new ObjectId());
            log.setModular(Modular.ACCESS_CODE.getValue());
            log.setOperation(Operation.UPDATE.getValue());
            log.setParameter1("synthetic-code");
            when(repository.findAll(filter)).thenReturn(List.of(log));
            when(repository.count(filter.getWhere())).thenReturn(1L);

            UserLogDto safe = userLogService.find(filter, userDetail, true).getItems().get(0);

            assertEquals("***", safe.getParameter1());
        }

        @Test
        @org.junit.jupiter.api.DisplayName("历史审计查询：脱敏参数、URL和兜底文案，不修改原实体")
        void should_mask_historical_audit() {
            UserLogs log = new UserLogs();
            log.setId(new ObjectId());
            log.setUsername("operator");
            log.setModular("mcp");
            log.setOperation("unknown-operation");
            log.setParameter1("MCP POST /mcp?accessCode=synthetic-code");
            log.setParameter2("token=synthetic-token");
            log.setParameter3("{\"password\":\"synthetic password\"}");
            log.setUrl("/mcp?access%43ode=synthetic-encoded");
            log.setDesc("Bearer synthetic-bearer");
            when(repository.findAll(filter)).thenReturn(List.of(log));
            when(repository.count(filter.getWhere())).thenReturn(1L);

            UserLogDto safe = userLogService.find(filter, userDetail, true).getItems().get(0);

            assertEquals("MCP POST /mcp?accessCode=***", safe.getParameter1());
            assertEquals("token=***", safe.getParameter2());
            assertEquals("{\"password\":\"***\"}", safe.getParameter3());
            assertEquals("/mcp?access%43ode=***", safe.getUrl());
            assertEquals("Bearer ***", safe.getDesc());
            assertTrue(!safe.getI18nMessage().contains("synthetic-code"));
            assertTrue(log.getParameter1().contains("synthetic-code"));
        }

        @Test
        void testOwnDataQueriesCurrentUserScope() {
            when(repository.findAll(filter, userDetail)).thenReturn(new ArrayList<>());
            when(repository.count(filter.getWhere(), userDetail)).thenReturn(0L);

            Page<UserLogDto> page = userLogService.find(filter, userDetail);

            assertEquals(0L, page.getTotal());
            verify(repository).findAll(filter, userDetail);
            verify(repository, never()).findAll(any(Filter.class));
            verify(repository, never()).count(any(Where.class));
        }
    }

    @Nested
    class LogoutAuditConversion {
        private UserLogRepository repository;
        private AuditEventService auditEventService;
        private UserLogServiceImpl realUserLogService;

        @BeforeEach
        void setUp() {
            repository = mock(UserLogRepository.class);
            auditEventService = mock(AuditEventService.class);
            when(auditEventService.currentOperationId()).thenReturn("op-logout-test");
            realUserLogService = new UserLogServiceImpl(repository);
            ReflectionTestUtils.setField(realUserLogService, "userLogRepository", repository);
            ReflectionTestUtils.setField(realUserLogService, "auditEventService", auditEventService);
        }

        @Test
        void should_map_system_logout_to_structured_logout_action_only() {
            assertEquals(AuditAction.LOGOUT, LegacyAuditMapping.map(Modular.SYSTEM, Operation.LOGOUT));
            assertNull(LegacyAuditMapping.map(Modular.SYSTEM, Operation.UPDATE));
        }

        @Test
        void should_record_structured_logout_with_user_object_for_system_logout() {
            UserDetail userDetail = mock(UserDetail.class);
            when(userDetail.getUserId()).thenReturn("62bc5008d4958d013d97c7a6");
            when(userDetail.getUsername()).thenReturn("");
            when(userDetail.getEmail()).thenReturn("admin@admin.com");

            realUserLogService.addUserLog(Modular.SYSTEM, Operation.LOGOUT, userDetail, (String) null, "", "单会话登录挤占", false);

            ArgumentCaptor<AuditEvent> eventCaptor = ArgumentCaptor.forClass(AuditEvent.class);
            verify(auditEventService, times(1)).record(eventCaptor.capture(), eq(userDetail));
            verify(repository, never()).insert(any(UserLogs.class), any(UserDetail.class));
            AuditEvent event = eventCaptor.getValue();
            assertEquals(AuditAction.LOGOUT, event.getAction());
            assertEquals("62bc5008d4958d013d97c7a6", event.getObjectId());
            assertEquals("admin@admin.com", event.getObjectName());
            assertEquals("单会话登录挤占", event.getSummary());
        }

        @Test
        void should_skip_unauthenticated_logout_when_user_detail_is_null() {
            realUserLogService.addUserLog(Modular.SYSTEM, Operation.LOGOUT, (UserDetail) null, "");

            verify(auditEventService, never()).record(any(AuditEvent.class), any());
            verify(repository, never()).insert(any(UserLogs.class), any());
        }

        @Test
        void should_skip_legacy_logout_when_already_in_audited_scope() {
            AuditRequestContext context = new AuditRequestContext();
            context.setAuditedDepth(1);
            AuditRequestContext.set(context);
            try {
                UserDetail userDetail = mock(UserDetail.class);
                realUserLogService.addUserLog(Modular.SYSTEM, Operation.LOGOUT, userDetail, "");

                verify(auditEventService, never()).record(any(AuditEvent.class), any());
                verify(repository, never()).insert(any(UserLogs.class), any());
            } finally {
                AuditRequestContext.clear();
            }
        }
    }
}
