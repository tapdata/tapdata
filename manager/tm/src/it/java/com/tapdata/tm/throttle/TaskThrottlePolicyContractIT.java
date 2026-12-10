package com.tapdata.tm.throttle;

import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.accessToken.entity.AccessTokenEntity;
import com.tapdata.tm.accessToken.service.AccessTokenService;
import com.tapdata.tm.base.handler.ExceptionHandler;
import com.tapdata.tm.base.security.LoginUserResolver;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.logCollector.LogCollectorNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.AgentThrottleSignature;
import com.tapdata.tm.commons.throttle.LogPositionStatus;
import com.tapdata.tm.commons.throttle.SampleQuality;
import com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto;
import com.tapdata.tm.commons.throttle.TaskThrottleTelemetrySample;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import com.tapdata.tm.commons.throttle.ThrottleDimension;
import com.tapdata.tm.commons.throttle.ThrottleDirection;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.TimeQuality;
import com.tapdata.tm.commons.throttle.WaitReason;
import com.tapdata.tm.config.LocaleConfig;
import com.tapdata.tm.config.component.ProductComponent;
import com.tapdata.tm.config.security.LoginUserInterceptor;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.service.ModuleAccess;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.throttle.controller.AgentThrottleController;
import com.tapdata.tm.throttle.controller.TaskThrottleController;
import com.tapdata.tm.throttle.entity.TaskThrottleChangeLogEntity;
import com.tapdata.tm.throttle.service.LogCollectorThrottleOverviewService;
import com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService;
import com.tapdata.tm.throttle.service.TaskThrottlePolicyService;
import com.tapdata.tm.throttle.service.TaskThrottleSampleConfigService;
import com.tapdata.tm.throttle.service.TaskThrottleTelemetryAndRankingService;
import com.tapdata.tm.utils.MongoUtils;
import org.bson.types.ObjectId;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.http.MediaType;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 任务限速控制面 REST 契约集成验证（L1）。
 *
 * <p>通过 MockMvc 走真实 {@link TaskThrottleController}、生产 {@link LocaleConfig} 注册的
 * {@link LoginUserInterceptor} 与 {@link ExceptionHandler}，联动真实策略/守护/采样配置/遥测服务及
 * {@link ModuleAccess} 权限拦截，验证认证、CAS 409 冲突、路径校验、停止证据、系统设置边界及脱敏视图。</p>
 */
@Timeout(15)
class TaskThrottlePolicyContractIT {

    private static final String ADMIN_ID = "throttle-admin";
    private static final String READONLY_ID = "throttle-readonly";
    private static final ObjectId ADMIN_OID = MongoUtils.toObjectId("66f000000000000000000001");
    private static final ObjectId READONLY_OID = MongoUtils.toObjectId("66f000000000000000000002");
    private static final String AGENT_TOKEN_ADMIN = "agent-access-code-token-admin";
    private static final String AGENT_TOKEN_OTHER = "agent-access-code-token-other";
    private static final long FIXED_NOW_MS = 1_790_000_000_000L;

    private MockMvc mvc;
    private UserDetail adminUser;
    private UserDetail readonlyUser;
    private TaskServiceImpl taskService;
    private TaskThrottleExecutionGuardService guardService;
    private TaskThrottleTelemetryAndRankingService telemetryService;

    private ObjectId syncTaskOid;
    private ObjectId migrateTaskOid;
    private ObjectId collectorTaskOid;
    private ObjectId crossJvmTaskOid;
    private ObjectId testRunTaskOid;
    private ObjectId initialOnlyOid;
    private ObjectId cdcOnlyOid;

    @BeforeEach
    void setUp() {
        Clock clock = Clock.fixed(Instant.ofEpochMilli(FIXED_NOW_MS), ZoneOffset.UTC);
        InMemoryMongoOperations mongo = new InMemoryMongoOperations();

        adminUser = new UserDetail(ADMIN_ID, "tenant-a", "admin-op", "pwd", List.of());
        readonlyUser = new UserDetail(READONLY_ID, "tenant-b", "readonly-op", "pwd", List.of());

        UserServiceStubHolder holder = new UserServiceStubHolder(adminUser, readonlyUser);

        ProductComponent productComponent = mock(ProductComponent.class);
        when(productComponent.isDAAS()).thenReturn(false);

        LoginUserResolver resolver = new LoginUserResolver();
        AccessTokenService accessTokenService = mock(AccessTokenService.class);
        when(accessTokenService.validateEntity(eq(AGENT_TOKEN_ADMIN), org.mockito.ArgumentMatchers.anyBoolean()))
                .thenReturn(new AccessTokenEntity(AGENT_TOKEN_ADMIN, 3600L, new java.util.Date(FIXED_NOW_MS), ADMIN_OID,
                        new java.util.Date(FIXED_NOW_MS), AuthType.ACCESS_CODE.getValue()));
        when(accessTokenService.validateEntity(eq(AGENT_TOKEN_OTHER), org.mockito.ArgumentMatchers.anyBoolean()))
                .thenReturn(new AccessTokenEntity(AGENT_TOKEN_OTHER, 3600L, new java.util.Date(FIXED_NOW_MS), READONLY_OID,
                        new java.util.Date(FIXED_NOW_MS), AuthType.ACCESS_CODE.getValue()));
        ReflectionTestUtils.setField(resolver, "userService", holder.userService);
        ReflectionTestUtils.setField(resolver, "accessTokenService", accessTokenService);
        ReflectionTestUtils.setField(resolver, "productComponent", productComponent);

        taskService = mock(TaskServiceImpl.class);
        TaskThrottlePolicyService policyService = new TaskThrottlePolicyService(mongo.ops(), clock);
        guardService = new TaskThrottleExecutionGuardService(mongo.ops(), clock);
        guardService.setTaskService(taskService);
        TaskThrottleSampleConfigService sampleConfigService = new TaskThrottleSampleConfigService(mongo.ops(), clock);
        telemetryService = new TaskThrottleTelemetryAndRankingService(mongo.ops(), sampleConfigService, clock);
        LogCollectorThrottleOverviewService overviewService =
                new LogCollectorThrottleOverviewService(mongo.ops(), policyService, telemetryService, clock);

        policyService.setTaskService(taskService);
        policyService.setExecutionGuardService(guardService);
        policyService.setTelemetryAndRankingService(telemetryService);
        overviewService.setTaskService(taskService);

        PermissionService permissionService = mock(PermissionService.class);
        SettingsService settingsService = mock(SettingsService.class);
        when(settingsService.isCloud()).thenReturn(false);
        when(permissionService.checkCurrentUserHasPermission(TaskThrottleController.SETTINGS_PERMISSION, ADMIN_ID))
                .thenReturn(true);
        when(permissionService.checkCurrentUserHasPermission(TaskThrottleController.SETTINGS_PERMISSION, READONLY_ID))
                .thenReturn(false);
        ModuleAccess moduleAccess = new ModuleAccess(permissionService, settingsService);

        TaskThrottleController controller = new TaskThrottleController(
                policyService, guardService, telemetryService, sampleConfigService);
        controller.setLogCollectorOverviewService(overviewService);
        controller.setModuleAccess(moduleAccess);
        ReflectionTestUtils.setField(controller, "loginUserResolver", resolver);

        AgentThrottleController agentThrottleController = new AgentThrottleController(guardService, telemetryService);
        ReflectionTestUtils.setField(agentThrottleController, "loginUserResolver", resolver);

        syncTaskOid = MongoUtils.toObjectId("66f000000000000000000101");
        migrateTaskOid = MongoUtils.toObjectId("66f000000000000000000102");
        collectorTaskOid = MongoUtils.toObjectId("66f000000000000000000103");
        crossJvmTaskOid = MongoUtils.toObjectId("66f000000000000000000104");
        testRunTaskOid = MongoUtils.toObjectId("66f000000000000000000105");
        initialOnlyOid = MongoUtils.toObjectId("66f000000000000000000106");
        cdcOnlyOid = MongoUtils.toObjectId("66f000000000000000000107");

        when(taskService.checkExistById(eq(syncTaskOid), eq(adminUser)))
                .thenReturn(task(syncTaskOid, "sync-task", "sync", "initial_sync+cdc", null));
        when(taskService.checkExistById(eq(migrateTaskOid), eq(adminUser)))
                .thenReturn(task(migrateTaskOid, "migrate-task", "migrate", "initial_sync+cdc", null));

        LogCollectorNode lcNode = new LogCollectorNode();
        lcNode.setConnectionIds(List.of("conn-shared-it"));
        lcNode.setStorageTime(7);
        DAG lcDag = mock(DAG.class);
        when(lcDag.getSources()).thenReturn(List.of(lcNode));
        TaskDto collectorDto = task(collectorTaskOid, "share-collector", "logCollector", "cdc", null);
        collectorDto.setStatus(TaskDto.STATUS_RUNNING);
        collectorDto.setDag(lcDag);
        when(taskService.checkExistById(eq(collectorTaskOid), eq(adminUser))).thenReturn(collectorDto);

        when(taskService.checkExistById(eq(crossJvmTaskOid), eq(adminUser)))
                .thenReturn(task(crossJvmTaskOid, "cross-jvm-task", "sync", "initial_sync+cdc", Map.of("crossJvm", true)));
        when(taskService.checkExistById(eq(testRunTaskOid), eq(adminUser)))
                .thenReturn(task(testRunTaskOid, "test-run-task", "testRun", "initial_sync", null));
        when(taskService.checkExistById(eq(initialOnlyOid), eq(adminUser)))
                .thenReturn(task(initialOnlyOid, "initial-only", "sync", "initial_sync", null));
        when(taskService.checkExistById(eq(cdcOnlyOid), eq(adminUser)))
                .thenReturn(task(cdcOnlyOid, "cdc-only", "sync", "cdc", null));

        // 复用生产 LocaleConfig 注册真实 LoginUserInterceptor
        LocaleConfig localeConfig = new LocaleConfig();
        ReflectionTestUtils.setField(localeConfig, "loginUserInterceptor", new LoginUserInterceptor(resolver));
        List<HandlerInterceptor> registered = new ArrayList<>();
        InterceptorRegistry registry = new InterceptorRegistry() {
            @Override
            public org.springframework.web.servlet.config.annotation.InterceptorRegistration addInterceptor(
                    HandlerInterceptor interceptor) {
                registered.add(interceptor);
                return super.addInterceptor(interceptor);
            }
        };
        localeConfig.addInterceptors(registry);
        assertThat(registered).anyMatch(LoginUserInterceptor.class::isInstance);

        mvc = MockMvcBuilders.standaloneSetup(controller, agentThrottleController)
                .setControllerAdvice(new ExceptionHandler())
                .addInterceptors(registered.toArray(new HandlerInterceptor[0]))
                .build();
    }

    @AfterEach
    void tearDown() {
        RequestContextHolder.resetRequestAttributes();
    }

    @Test
    @DisplayName("未认证访问限速策略、采样设置与排行接口均返回 401")
    void should_reject_anonymous_requests_with_401() throws Exception {
        mvc.perform(get("/api/task-throttle/sync/" + syncTaskOid.toHexString()))
                .andExpect(status().isUnauthorized());
        mvc.perform(get("/api/task-throttle/sample-config"))
                .andExpect(status().isUnauthorized());
        mvc.perform(get("/api/task-throttle/ranking"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    @DisplayName("支持三类任务限速策略并拒绝不支持的任务类型、跨JVM路径及非法速率配置")
    void should_support_three_task_kinds_and_reject_unsupported_kind_or_path() throws Exception {
        mvc.perform(asAdmin(put("/api/task-throttle/sync/" + syncTaskOid.toHexString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"expectedVersion\":0,\"phases\":{\"FULL\":{\"enabled\":true,\"bytesPerSec\":2000000,\"eventsPerSec\":500}}}")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.taskKind").value("sync"))
                .andExpect(jsonPath("$.data.desiredVersion").value(1));

        mvc.perform(asAdmin(put("/api/task-throttle/migrate/" + migrateTaskOid.toHexString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"expectedVersion\":0,\"phases\":{\"CDC\":{\"enabled\":true,\"eventsPerSec\":300}}}")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.taskKind").value("migrate"))
                .andExpect(jsonPath("$.data.desiredVersion").value(1));

        mvc.perform(asAdmin(put("/api/task-throttle/logCollector/" + collectorTaskOid.toHexString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"expectedVersion\":0,\"phases\":{\"CDC\":{\"enabled\":true,\"bytesPerSec\":10000000}}}")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.taskKind").value("logCollector"))
                .andExpect(jsonPath("$.data.desiredVersion").value(1));

        // 非首期支持类型返回 UNSUPPORTED_TASK_KIND
        mvc.perform(asAdmin(get("/api/task-throttle/testRun/" + testRunTaskOid.toHexString())))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_UNSUPPORTED_TASK_KIND));
        mvc.perform(asAdmin(get("/api/task-throttle/shareCache/" + testRunTaskOid.toHexString())))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_UNSUPPORTED_TASK_KIND));

        // 跨 JVM 不受支持执行路径返回 UNSUPPORTED_PATH
        mvc.perform(asAdmin(get("/api/task-throttle/sync/" + crossJvmTaskOid.toHexString())))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_UNSUPPORTED_PATH));

        // 任务运行模式与限速阶段不匹配、过小速率及空限速值返回 INVALID_RATE
        mvc.perform(asAdmin(put("/api/task-throttle/sync/" + initialOnlyOid.toHexString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"expectedVersion\":0,\"phases\":{\"CDC\":{\"enabled\":true,\"eventsPerSec\":100}}}")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_INVALID_RATE));

        mvc.perform(asAdmin(put("/api/task-throttle/sync/" + cdcOnlyOid.toHexString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"expectedVersion\":0,\"phases\":{\"FULL\":{\"enabled\":true,\"bytesPerSec\":5000}}}")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_INVALID_RATE));

        mvc.perform(asAdmin(put("/api/task-throttle/sync/" + syncTaskOid.toHexString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"expectedVersion\":1,\"phases\":{\"FULL\":{\"enabled\":true,\"bytesPerSec\":999}}}")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_INVALID_RATE));

        mvc.perform(asAdmin(put("/api/task-throttle/sync/" + syncTaskOid.toHexString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"expectedVersion\":1,\"phases\":{\"FULL\":{\"enabled\":true}}}")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_INVALID_RATE));
    }

    @Test
    @DisplayName("策略 CAS 版本冲突返回 HTTP 409 与最新视图，保留不可变变更历史并拦截越权任务访问")
    void should_enforce_cas_409_conflict_and_persist_change_log_audit() throws Exception {
        String id = syncTaskOid.toHexString();
        mvc.perform(asAdmin(put("/api/task-throttle/sync/" + id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"expectedVersion\":0,\"phases\":{\"FULL\":{\"enabled\":true,\"bytesPerSec\":5000000,\"eventsPerSec\":2000}}}")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.desiredVersion").value(1))
                .andExpect(jsonPath("$.data.appliedVersion").value(0))
                .andExpect(jsonPath("$.data.appliedPhases").value(Matchers.nullValue()));

        mvc.perform(asAdmin(get("/api/task-throttle/sync/" + id + "/changes")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.length()").value(1))
                .andExpect(jsonPath("$.data[0].eventType").value(TaskThrottleChangeLogEntity.EVENT_POLICY_CHANGE))
                .andExpect(jsonPath("$.data[0].policyVersion").value(1));

        // 使用过期 expectedVersion=0 触发 HTTP 409 Conflict
        mvc.perform(asAdmin(put("/api/task-throttle/sync/" + id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"expectedVersion\":0,\"phases\":{\"FULL\":{\"enabled\":true,\"bytesPerSec\":1000000}}}")))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_VERSION_CONFLICT))
                .andExpect(jsonPath("$.data.latestVersion").value(1))
                .andExpect(jsonPath("$.data.latestView.desiredVersion").value(1));

        // 无该任务访问权限的另一租户用户应被拒绝
        mvc.perform(asReadonly(get("/api/task-throttle/sync/" + id)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("Task.NotFound"));
    }

    @Test
    @DisplayName("人工停止证据接口强制校验证据字段并在有效提交后记录审计")
    void should_validate_manual_stop_evidence_endpoint() throws Exception {
        java.security.KeyPair oldKp = AgentThrottleSignature.generateKeyPair();
        String oldPub = AgentThrottleSignature.encodePublicKey(oldKp.getPublic());
        guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId("agent-old")
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate", "logCollector"))
                .reportedAt(FIXED_NOW_MS)
                .publicKey(oldPub)
                .registrationSignature(AgentThrottleSignature.sign(
                        oldKp.getPrivate(),
                        AgentThrottleSignature.capabilityPayload("agent-old", FIXED_NOW_MS, oldPub)))
                .build());
        String id = syncTaskOid.toHexString();
        mvc.perform(asAdmin(put("/api/task-throttle/sync/" + id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"expectedVersion\":0,\"phases\":{\"FULL\":{\"enabled\":true,\"eventsPerSec\":1000}}}")))
                .andExpect(status().isOk());

        TaskDto syncDto = task(syncTaskOid, "sync-task", "sync", "initial_sync+cdc", null);
        assertThat(guardService.authorizeStartOrTakeover(syncDto, "agent-old").runEpoch()).isEqualTo(1L);

        // 缺少 processExited=true 被拒绝
        mvc.perform(asAdmin(post("/api/task-throttle/sync/" + id + "/stop-evidence")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"oldAgentId\":\"agent-old\",\"oldRunEpoch\":1,\"evidenceRef\":\"ref-missing-exit\",\"processExited\":false,\"writeSettled\":true}")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED));

        // 缺少 writeSettled=true 被拒绝
        mvc.perform(asAdmin(post("/api/task-throttle/sync/" + id + "/stop-evidence")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"oldAgentId\":\"agent-old\",\"oldRunEpoch\":1,\"evidenceRef\":\"ref-missing-write\",\"processExited\":true,\"writeSettled\":false}")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED));

        // 完整人工停止证据成功保存并写入变更日志
        mvc.perform(asAdmin(post("/api/task-throttle/sync/" + id + "/stop-evidence")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"oldAgentId\":\"agent-old\",\"oldRunEpoch\":1,\"evidenceRef\":\"ref-verified-1\",\"processExited\":true,\"writeSettled\":true,\"note\":\"pid exited on host\"}")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.source").value("OPERATOR_MANUAL"))
                .andExpect(jsonPath("$.data.consumed").value(false));

        mvc.perform(asAdmin(get("/api/task-throttle/sync/" + id + "/changes")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data[?(@.eventType=='STOP_EVIDENCE')].outcome").value(Matchers.hasItem("OPERATOR_MANUAL")));
    }

    @Test
    @DisplayName("增量采样间隔接口校验权限与 5-300 秒整数边界")
    void should_enforce_sample_config_range_and_permission() throws Exception {
        mvc.perform(asAdmin(get("/api/task-throttle/sample-config")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.intervalSeconds").value(30))
                .andExpect(jsonPath("$.data.configVersion").value(1));

        // 无系统设置权限用户读写均被拦截
        mvc.perform(asReadonly(get("/api/task-throttle/sample-config")))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("NotAuthorized"));

        mvc.perform(asReadonly(put("/api/task-throttle/sample-config")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"intervalSeconds\":60}")))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("NotAuthorized"));

        mvc.perform(asAdmin(get("/api/task-throttle/sample-config")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.intervalSeconds").value(30))
                .andExpect(jsonPath("$.data.configVersion").value(1));

        // 越界、小数、非数字均返回 INVALID_RATE
        for (String invalidPayload : List.of(
                "{\"intervalSeconds\":4}",
                "{\"intervalSeconds\":301}",
                "{\"intervalSeconds\":12.5}",
                "{\"intervalSeconds\":\"abc\"}")) {
            mvc.perform(asAdmin(put("/api/task-throttle/sample-config")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(invalidPayload)))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_INVALID_RATE));
        }

        // 上下边界 5 与 300 合法并单调递增版本号
        mvc.perform(asAdmin(put("/api/task-throttle/sample-config")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"intervalSeconds\":5}")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.intervalSeconds").value(5))
                .andExpect(jsonPath("$.data.configVersion").value(2));

        mvc.perform(asAdmin(put("/api/task-throttle/sample-config")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"intervalSeconds\":300}")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.intervalSeconds").value(300))
                .andExpect(jsonPath("$.data.configVersion").value(3));
    }

    @Test
    @DisplayName("批量 live-status 准确返回配置阶段，共享挖掘总览严格区分可见消费者与跨权限脱敏计数")
    void should_return_live_status_with_configured_phases_and_masked_log_collector_overview() throws Exception {
        String syncId = syncTaskOid.toHexString();
        String unconfiguredId = migrateTaskOid.toHexString();
        mvc.perform(asAdmin(put("/api/task-throttle/sync/" + syncId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"expectedVersion\":0,\"phases\":{\"FULL\":{\"enabled\":true,\"bytesPerSec\":3000000}}}")))
                .andExpect(status().isOk());

        mvc.perform(asAdmin(get("/api/task-throttle/live-status?taskIds=" + syncId + "," + unconfiguredId)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data." + syncId + ".policyConfigured").value(true))
                .andExpect(jsonPath("$.data." + syncId + ".configuredPhases[0]").value("FULL"))
                .andExpect(jsonPath("$.data." + syncId + ".throttlingActive").value(false))
                .andExpect(jsonPath("$.data." + unconfiguredId + ".policyConfigured").value(false));

        // 无权限用户查询其他人的 taskIds 时，过滤掉无权任务返回空映射，不泄露配置或运行态
        mvc.perform(asReadonly(get("/api/task-throttle/live-status?taskIds=" + syncId + "," + unconfiguredId)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data").isEmpty());

        String lcId = collectorTaskOid.toHexString();
        mvc.perform(asAdmin(put("/api/task-throttle/logCollector/" + lcId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"expectedVersion\":0,\"phases\":{\"CDC\":{\"enabled\":true,\"eventsPerSec\":4000}}}")))
                .andExpect(status().isOk());

        telemetryService.ingestTelemetry("agent-lc", Map.of(lcId, List.of(
                TaskThrottleTelemetrySample.builder()
                        .runEpoch(1L)
                        .sampleSeq(1L)
                        .meterVersion(ThrottleConstants.METER_VERSION)
                        .phase(ThrottlePhase.CDC)
                        .direction(ThrottleDirection.INPUT)
                        .windowStartUtc(FIXED_NOW_MS - 5_000L)
                        .windowEndUtc(FIXED_NOW_MS)
                        .durationNanos(5_000_000_000L)
                        .timeQuality(TimeQuality.ALIGNED)
                        .sampleQuality(SampleQuality.VALID)
                        .admittedEvents(1_000L)
                        .estimatedAdmittedBytes(5_000_000L)
                        .waitReason(WaitReason.NONE)
                        .logPositionStatus(LogPositionStatus.NORMAL)
                        .build(),
                TaskThrottleTelemetrySample.builder()
                        .runEpoch(1L)
                        .sampleSeq(2L)
                        .meterVersion(ThrottleConstants.METER_VERSION)
                        .phase(ThrottlePhase.CDC)
                        .direction(ThrottleDirection.OUTPUT)
                        .windowStartUtc(FIXED_NOW_MS - 5_000L)
                        .windowEndUtc(FIXED_NOW_MS)
                        .durationNanos(5_000_000_000L)
                        .timeQuality(TimeQuality.ALIGNED)
                        .sampleQuality(SampleQuality.VALID)
                        .admittedEvents(800L)
                        .estimatedAdmittedBytes(4_000_000L)
                        .waitReason(WaitReason.RATE_WAIT)
                        .waitingDimensions(EnumSet.of(ThrottleDimension.QPS))
                        .logPositionStatus(LogPositionStatus.WARN_70)
                        .build()
        )));

        TaskDto visibleConsumer = task(syncTaskOid, "visible-consumer", "sync", "cdc",
                Map.of("syncProgress", Map.of("edge", "{\"eventTime\":" + (FIXED_NOW_MS - 10_000L) + "}")));
        when(taskService.count(any(Query.class))).thenReturn(3L);
        when(taskService.findAllDto(any(Query.class), eq(adminUser))).thenReturn(List.of(visibleConsumer));

        mvc.perform(asAdmin(get("/api/task-throttle/logCollector/" + lcId + "/overview")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.collectorTaskId").value(lcId))
                .andExpect(jsonPath("$.data.storageTimeDays").value(7))
                .andExpect(jsonPath("$.data.totalConsumerCount").value(3))
                .andExpect(jsonPath("$.data.hiddenConsumerCount").value(2))
                .andExpect(jsonPath("$.data.visibleConsumers.length()").value(1))
                .andExpect(jsonPath("$.data.visibleConsumers[0].taskName").value("visible-consumer"))
                .andExpect(jsonPath("$.data.sourceCapture.waitReason").value("NONE"))
                .andExpect(jsonPath("$.data.logWrite.waitReason").value("RATE_WAIT"))
                .andExpect(jsonPath("$.data.logWrite.logPositionStatus").value("WARN_70"));
    }

    @Test
    @DisplayName("Agent 停止证据接口拒绝匿名、浏览器会话、跨租户及无签名伪造请求，仅放行已认证且 Ed25519 验签通过的执行 Agent")
    void should_enforce_agent_auth_and_signature_on_agent_stop_evidence_endpoint() throws Exception {
        String id = syncTaskOid.toHexString();
        java.security.KeyPair agentKp = AgentThrottleSignature.generateKeyPair();
        String agentPub = AgentThrottleSignature.encodePublicKey(agentKp.getPublic());
        String regSig = AgentThrottleSignature.sign(
                agentKp.getPrivate(),
                AgentThrottleSignature.capabilityPayload("agent-signed-1", FIXED_NOW_MS, agentPub));

        // 合法 Agent 通过 ACCESS_CODE token 注册能力与 Ed25519 公钥
        mvc.perform(post("/api/agent-throttle/capabilities")
                        .header("Authorization", "Bearer " + AGENT_TOKEN_ADMIN)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"agentId\":\"agent-signed-1\",\"throttleSupported\":true,\"meterVersion\":\""
                                + ThrottleConstants.METER_VERSION + "\",\"supportedTaskKinds\":[\"sync\"],\"reportedAt\":"
                                + FIXED_NOW_MS + ",\"publicKey\":\"" + agentPub + "\",\"registrationSignature\":\"" + regSig + "\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));

        mvc.perform(asAdmin(put("/api/task-throttle/sync/" + id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"expectedVersion\":0,\"phases\":{\"FULL\":{\"enabled\":true,\"eventsPerSec\":500}}}")))
                .andExpect(status().isOk());

        TaskDto syncDto = task(syncTaskOid, "sync-task", "sync", "initial_sync+cdc", null);
        assertThat(guardService.authorizeStartOrTakeover(syncDto, "agent-signed-1").runEpoch()).isEqualTo(1L);

        TaskThrottleStopEvidenceDto signedEv = TaskThrottleStopEvidenceDto.builder()
                .taskId(id)
                .oldAgentId("agent-signed-1")
                .oldRunEpoch(1L)
                .evidenceRef("agent-graceful-1")
                .observedAt(FIXED_NOW_MS)
                .processExited(false)
                .writeSettled(true)
                .build();
        String validSig = AgentThrottleSignature.sign(
                agentKp.getPrivate(), AgentThrottleSignature.stopEvidencePayload(signedEv));
        String unsignedBody = "{\"taskId\":\"" + id + "\",\"oldAgentId\":\"agent-signed-1\",\"oldRunEpoch\":1,"
                + "\"evidenceRef\":\"forged-1\",\"observedAt\":" + FIXED_NOW_MS + ",\"writeSettled\":true}";
        String signedBody = "{\"taskId\":\"" + id + "\",\"oldAgentId\":\"agent-signed-1\",\"oldRunEpoch\":1,"
                + "\"evidenceRef\":\"agent-graceful-1\",\"observedAt\":" + FIXED_NOW_MS
                + ",\"processExited\":false,\"writeSettled\":true,\"agentSignature\":\"" + validSig + "\"}";

        // 1. 匿名请求被 401 拦截
        mvc.perform(post("/api/agent-throttle/stop-evidence")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(signedBody))
                .andExpect(status().isUnauthorized());

        // 2. 浏览器登录态 (USERNAME_LOGIN) 不可调用 agent stop-evidence 端点
        mvc.perform(asAdmin(post("/api/agent-throttle/stop-evidence")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(signedBody)))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("NotAuthorized"));

        // 3. 跨租户 ACCESS_CODE token 不可提交目标任务的 stop-evidence
        mvc.perform(post("/api/agent-throttle/stop-evidence")
                        .header("Authorization", "Bearer " + AGENT_TOKEN_OTHER)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(signedBody))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("NotAuthorized"));

        // 4. 同租户 ACCESS_CODE API token 伪造无签名 payload 被 STOP_EVIDENCE_UNAUTHORIZED 拒绝
        mvc.perform(post("/api/agent-throttle/stop-evidence")
                        .header("Authorization", "Bearer " + AGENT_TOKEN_ADMIN)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(unsignedBody))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED));

        // 5. 同租户 ACCESS_CODE 且携带正确 Ed25519 签名的授权 Agent 成功提交并允许后续接管
        mvc.perform(post("/api/agent-throttle/stop-evidence")
                        .header("Authorization", "Bearer " + AGENT_TOKEN_ADMIN)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(signedBody))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data.source").value(TaskThrottleStopEvidenceDto.SOURCE_AGENT_GRACEFUL_STOP))
                .andExpect(jsonPath("$.data.submittedBy").value("agent:agent-signed-1"));

        // 6. /delta, /receipts, /telemetry 同样强制校验登录态、拒绝浏览器会话、拒绝跨租户 Agent/Task 访问并放行归属 Agent
        mvc.perform(get("/api/agent-throttle/delta").param("agentId", "agent-signed-1"))
                .andExpect(status().isUnauthorized());
        mvc.perform(asAdmin(get("/api/agent-throttle/delta").param("agentId", "agent-signed-1")))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(get("/api/agent-throttle/delta")
                        .header("Authorization", "Bearer " + AGENT_TOKEN_OTHER)
                        .param("agentId", "agent-signed-1"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(get("/api/agent-throttle/delta")
                        .header("Authorization", "Bearer " + AGENT_TOKEN_ADMIN)
                        .param("agentId", "agent-signed-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));

        String receiptsBody = "{\"agentId\":\"agent-signed-1\",\"receipts\":[{\"taskKey\":\"tenant-a:sync:" + id
                + "\",\"runEpoch\":1,\"policyVersion\":1,\"outcome\":\"APPLIED\",\"appliedAt\":" + FIXED_NOW_MS + "}]}";
        mvc.perform(post("/api/agent-throttle/receipts")
                        .header("Authorization", "Bearer " + AGENT_TOKEN_OTHER)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(receiptsBody))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(post("/api/agent-throttle/receipts")
                        .header("Authorization", "Bearer " + AGENT_TOKEN_ADMIN)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(receiptsBody))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));

        String telemetryBody = "{\"agentId\":\"agent-signed-1\",\"samplesByTask\":{\"" + id
                + "\":[{\"runEpoch\":1,\"sampleSeq\":1,\"phase\":\"CDC\",\"direction\":\"OUTPUT\","
                + "\"windowStartUtc\":" + (FIXED_NOW_MS - 5000L) + ",\"windowEndUtc\":" + FIXED_NOW_MS
                + ",\"admittedEvents\":10,\"estimatedAdmittedBytes\":1024}]}}";
        mvc.perform(post("/api/agent-throttle/telemetry")
                        .header("Authorization", "Bearer " + AGENT_TOKEN_OTHER)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(telemetryBody))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(post("/api/agent-throttle/telemetry")
                        .header("Authorization", "Bearer " + AGENT_TOKEN_ADMIN)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(telemetryBody))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));
    }

    private MockHttpServletRequestBuilder asAdmin(MockHttpServletRequestBuilder builder) {
        return builder.header("user_id", ADMIN_ID);
    }

    private MockHttpServletRequestBuilder asReadonly(MockHttpServletRequestBuilder builder) {
        return builder.header("user_id", READONLY_ID);
    }

    private static TaskDto task(
            ObjectId oid, String name, String syncType, String type, Map<String, Object> attrs) {
        TaskDto dto = new TaskDto();
        dto.setId(oid);
        dto.setName(name);
        dto.setSyncType(syncType);
        dto.setType(type);
        dto.setCustomId("tenant-a");
        dto.setUserId(ADMIN_ID);
        dto.setAttrs(attrs);
        return dto;
    }

    private static final class UserServiceStubHolder {
        private final com.tapdata.tm.user.service.UserService userService;

        UserServiceStubHolder(UserDetail adminUser, UserDetail readonlyUser) {
            this.userService = mock(com.tapdata.tm.user.service.UserService.class);
            when(this.userService.loadUserByExternalId(ADMIN_ID)).thenReturn(adminUser);
            when(this.userService.loadUserByExternalId(READONLY_ID)).thenReturn(readonlyUser);
            when(this.userService.loadUserById(ADMIN_OID)).thenReturn(adminUser);
            when(this.userService.loadUserById(READONLY_OID)).thenReturn(readonlyUser);
        }
    }
}
