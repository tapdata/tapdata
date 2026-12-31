package com.tapdata.tm.cluster.controller;

import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.accessToken.service.AccessTokenService;
import com.tapdata.tm.agent.controller.AgentGroupController;
import com.tapdata.tm.agent.dto.AgentGroupDto;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.handler.ExceptionHandler;
import com.tapdata.tm.base.security.LoginUserResolver;
import com.tapdata.tm.cluster.service.ClusterStateService;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.LocaleConfig;
import com.tapdata.tm.config.component.ProductComponent;
import com.tapdata.tm.config.security.LoginUserInterceptor;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.controller.DataSourceController;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.monitor.controller.MeasureController;
import com.tapdata.tm.monitor.service.MeasurementServiceV2;
import com.tapdata.tm.monitoringlogs.controller.MonitoringLogsController;
import com.tapdata.tm.monitoringlogs.service.MonitoringLogsService;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.permissions.service.ModuleAccess;
import com.tapdata.tm.permissions.service.ObjectAccessGuard;
import com.tapdata.tm.task.controller.TaskController;
import com.tapdata.tm.task.service.TaskRecordService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.taskrebalance.controller.TaskRebalanceController;
import com.tapdata.tm.taskrebalance.repository.TaskRebalanceRepository;
import com.tapdata.tm.taskrebalance.service.TaskRebalanceJobService;
import com.tapdata.tm.taskrebalance.service.TaskRebalanceService;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.userLog.service.UserLogService;
import com.tapdata.tm.v2.api.monitor.controller.ApiServerMonitorController;
import com.tapdata.tm.v2.api.monitor.main.dto.ApiItem;
import com.tapdata.tm.v2.api.monitor.service.ApiMetricsChartQuery;
import com.tapdata.tm.v2.api.monitor.service.ApiMetricsRawMergeService;
import com.tapdata.tm.worker.controller.ApiWorkerController;
import com.tapdata.tm.worker.controller.WorkerController;
import com.tapdata.tm.worker.service.ApiWorkerServer;
import com.tapdata.tm.worker.service.WorkerService;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.http.MediaType;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.hasSize;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * L1: TAP-13390 集群管理读写权限分离、任务调度均衡鉴权修复、节点任务列表 nodeTotal、单 _id 越权拦截及明细接口鉴权。
 */
class ClusterAndNodeTaskAccessIT {

    private static final String VIEWER = "cluster-viewer";
    private static final String OPERATOR = "cluster-operator";
    private static final String NO_PERM = "no-perm-user";
    private static final String OTHER_OWNER = new ObjectId().toHexString();

    private MockMvc mvc;
    private ClusterStateService clusterStateService;
    private WorkerService workerService;
    private ApiWorkerServer apiWorkerServer;
    private AgentGroupService agentGroupService;
    private TaskService taskService;
    private UserService userService;
    private DataSourceService dataSourceService;
    private MonitoringLogsService monitoringLogsService;
    private MeasurementServiceV2 measurementServiceV2;
    private com.tapdata.tm.monitor.service.BatchService batchService;
    private org.springframework.data.mongodb.core.MongoTemplate apiCallMongoTemplate;
    private TaskRecordService taskRecordService;
    private ApiMetricsRawMergeService apiMetricsRawMergeService;
    private ApiMetricsChartQuery apiMetricsChartQuery;
    private ObjectId secretTaskId;
    private ObjectId secretMigrateTaskId;
    private ObjectId allowedTaskId;
    private ObjectId visibleModuleId;
    private ObjectId secretModuleId;
    private ObjectId secretConnId;
    private com.tapdata.tm.permissions.IDataPermissionHelper previousDataPermissionHelper;

    @BeforeEach
    void setUp() {
        previousDataPermissionHelper = (com.tapdata.tm.permissions.IDataPermissionHelper) ReflectionTestUtils.getField(
                com.tapdata.tm.permissions.DataPermissionHelper.class, "iDataPermissionHelper");
        com.tapdata.tm.permissions.IDataPermissionHelper dpHelper = mock(com.tapdata.tm.permissions.IDataPermissionHelper.class);
        when(dpHelper.check(any(), any(), any(), any(), any(), any(), any()))
                .thenAnswer(inv -> ((java.util.function.Supplier<?>) inv.getArgument(5)).get());
        when(dpHelper.checkOfQuery(any(), any(), any(), any(), any(), any(), any())).thenAnswer(inv -> {
            org.springframework.web.context.request.RequestAttributes attrs = RequestContextHolder.getRequestAttributes();
            if (attrs instanceof org.springframework.web.context.request.ServletRequestAttributes sra) {
                String ua = sra.getRequest().getHeader("user-agent");
                if (ua != null && (ua.contains("Java") || ua.contains("Node") || ua.contains("FlowEngine"))) {
                    return ((java.util.function.Supplier<?>) inv.getArgument(5)).get();
                }
            }
            UserDetail ud = inv.getArgument(0);
            @SuppressWarnings("unchecked")
            java.util.function.Supplier<TaskDto> sup = inv.getArgument(3);
            TaskDto dto = sup.get();
            @SuppressWarnings("unchecked")
            java.util.function.Supplier<Boolean> okSup = inv.getArgument(5);
            @SuppressWarnings("unchecked")
            java.util.function.Supplier<Boolean> failSup = inv.getArgument(6);
            boolean canView = dto != null && (java.util.Objects.equals(ud.getUserId(), dto.getUserId())
                    || (dto.getPermissionActions() != null && dto.getPermissionActions().contains("View")));
            return canView ? okSup.get() : failSup.get();
        });
        new com.tapdata.tm.permissions.DataPermissionHelper(dpHelper);

        UserDetail viewer = new UserDetail(VIEWER, "cust-1", VIEWER, "pwd", List.of());
        UserDetail operator = new UserDetail(OPERATOR, "cust-1", OPERATOR, "pwd", List.of());
        UserDetail noPerm = new UserDetail(NO_PERM, "cust-1", NO_PERM, "pwd", List.of());

        userService = mock(UserService.class);
        when(userService.loadUserByExternalId(VIEWER)).thenReturn(viewer);
        when(userService.loadUserByExternalId(OPERATOR)).thenReturn(operator);
        when(userService.loadUserByExternalId(NO_PERM)).thenReturn(noPerm);

        ProductComponent productComponent = mock(ProductComponent.class);
        when(productComponent.isDAAS()).thenReturn(true);

        LoginUserResolver resolver = new LoginUserResolver();
        ReflectionTestUtils.setField(resolver, "userService", userService);
        ReflectionTestUtils.setField(resolver, "accessTokenService", mock(AccessTokenService.class));
        ReflectionTestUtils.setField(resolver, "productComponent", productComponent);

        SettingsService settingsService = mock(SettingsService.class);
        when(settingsService.isCloud()).thenReturn(false);

        PermissionService permissionService = mock(PermissionService.class);
        when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT, VIEWER)).thenReturn(true);
        when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_TASK_REBALANCE, VIEWER)).thenReturn(true);
        when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_API_MONITOR, VIEWER)).thenReturn(true);

        when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT, OPERATOR)).thenReturn(true);
        when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT_OPERATION, OPERATOR)).thenReturn(true);
        when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_TASK_REBALANCE, OPERATOR)).thenReturn(true);
        when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_TASK_REBALANCE_EDIT, OPERATOR)).thenReturn(true);

        ModuleAccess moduleAccess = new ModuleAccess(permissionService, settingsService);

        secretTaskId = new ObjectId();
        secretMigrateTaskId = new ObjectId();
        allowedTaskId = new ObjectId();
        visibleModuleId = new ObjectId();
        secretModuleId = new ObjectId();
        secretConnId = new ObjectId();
        taskService = mock(TaskService.class);
        TaskDto secretTask = new TaskDto();
        secretTask.setId(secretTaskId);
        secretTask.setUserId(OTHER_OWNER);
        secretTask.setCustomId("cust-1");
        secretTask.setSyncType("unknown_type");
        when(taskService.dataPermissionFindById(eq(secretTaskId), any(Field.class))).thenReturn(() -> secretTask);
        TaskDto secretMigrateTask = new TaskDto();
        secretMigrateTask.setId(secretMigrateTaskId);
        secretMigrateTask.setUserId(OTHER_OWNER);
        secretMigrateTask.setCustomId("cust-1");
        secretMigrateTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        when(taskService.dataPermissionFindById(eq(secretMigrateTaskId), any(Field.class))).thenReturn(() -> secretMigrateTask);
        TaskDto allowedTask = new TaskDto();
        allowedTask.setId(allowedTaskId);
        allowedTask.setUserId(OTHER_OWNER);
        allowedTask.setCustomId("cust-1");
        allowedTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        allowedTask.setPermissionActions(Set.of("View"));
        when(taskService.dataPermissionFindById(eq(allowedTaskId), any(Field.class))).thenReturn(() -> allowedTask);
        when(taskService.findOne(any(Query.class))).thenAnswer(inv -> {
            Query q = inv.getArgument(0);
            Object recId = q.getQueryObject().get("taskRecordId");
            if ("rec-allowed".equals(recId)) {
                return allowedTask;
            }
            if ("rec-secret".equals(recId)) {
                return secretTask;
            }
            return null;
        });
        when(taskService.find(any(Filter.class), eq(viewer))).thenReturn(Page.page(List.of(new TaskDto()), 1));
        when(taskService.find(any(Filter.class), eq(noPerm))).thenReturn(Page.empty());
        when(taskService.count(any(com.tapdata.tm.base.dto.Where.class), any(UserDetail.class))).thenReturn(4L);
        when(taskService.findOne(any(Filter.class), any(UserDetail.class))).thenReturn(allowedTask);
        when(taskService.count(any(Query.class))).thenAnswer(inv -> {
            Query q = inv.getArgument(0);
            org.bson.Document queryObj = q.getQueryObject();
            if (queryObj.containsKey("_id")) {
                Object agentId = queryObj.get("agentId");
                Object idCond = queryObj.get("_id");
                boolean matchesAllowed = idCond instanceof org.bson.Document doc
                        && doc.get("$in") instanceof java.util.Collection<?> ids
                        && ids.contains(allowedTaskId);
                return (matchesAllowed && "engine-bound".equals(agentId)) ? 1L : 0L;
            }
            return 12L;
        });

        com.tapdata.tm.modules.service.ModulesService modulesService = mock(com.tapdata.tm.modules.service.ModulesService.class);
        com.tapdata.tm.module.dto.ModulesDto visibleModule = new com.tapdata.tm.module.dto.ModulesDto();
        visibleModule.setId(visibleModuleId);
        visibleModule.setName("Orders List API");
        visibleModule.setApiVersion("v1");
        visibleModule.setBasePath("orders");
        visibleModule.setPrefix("list");
        when(modulesService.findAllDto(any(Query.class), eq(viewer))).thenReturn(List.of(visibleModule));
        when(modulesService.findAllDto(any(Query.class), eq(noPerm))).thenReturn(List.of());
        when(modulesService.findById(visibleModuleId)).thenReturn(visibleModule);
        when(modulesService.findById(visibleModuleId, viewer)).thenReturn(visibleModule);
        com.tapdata.tm.module.dto.ModulesDto secretModule = new com.tapdata.tm.module.dto.ModulesDto();
        secretModule.setId(secretModuleId);
        secretModule.setName("Secret API");
        when(modulesService.findById(secretModuleId)).thenReturn(secretModule);
        when(modulesService.findById(secretModuleId, viewer)).thenReturn(null);

        ObjectAccessGuard guard = new ObjectAccessGuard();
        guard.setModuleAccess(moduleAccess);
        guard.setSettingsService(settingsService);
        guard.setTaskService(taskService);
        guard.setModulesService(modulesService);

        clusterStateService = mock(ClusterStateService.class);
        when(clusterStateService.getAll(any(Filter.class))).thenReturn(Page.empty());
        when(clusterStateService.findAccessNodeInfo(any())).thenReturn(List.of());
        when(clusterStateService.deleteCluster(any(), any())).thenReturn(true);
        when(clusterStateService.updateStatus(any(), any())).thenReturn(1L);

        ClusterStateController clusterController = new ClusterStateController();
        ReflectionTestUtils.setField(clusterController, "clusterStateService", clusterStateService);
        ReflectionTestUtils.setField(clusterController, "permissionService", permissionService);
        ReflectionTestUtils.setField(clusterController, "settingsService", settingsService);
        ReflectionTestUtils.setField(clusterController, "loginUserResolver", resolver);

        workerService = mock(WorkerService.class);
        when(workerService.find(any(Filter.class), any())).thenReturn(Page.empty());
        when(workerService.unbindByProcessId("p1")).thenReturn(true);
        WorkerController workerController = new WorkerController(workerService, mock(UserLogService.class), settingsService);
        ReflectionTestUtils.setField(workerController, "permissionService", permissionService);
        ReflectionTestUtils.setField(workerController, "objectAccessGuard", guard);
        ReflectionTestUtils.setField(workerController, "loginUserResolver", resolver);

        apiWorkerServer = mock(ApiWorkerServer.class);
        ApiWorkerController apiWorkerController = new ApiWorkerController();
        ReflectionTestUtils.setField(apiWorkerController, "apiWorkerServer", apiWorkerServer);
        ReflectionTestUtils.setField(apiWorkerController, "moduleAccess", moduleAccess);
        ReflectionTestUtils.setField(apiWorkerController, "loginUserResolver", resolver);

        agentGroupService = mock(AgentGroupService.class);
        when(agentGroupService.createGroup(any(), any())).thenReturn(new AgentGroupDto());
        AgentGroupController agentGroupController = new AgentGroupController();
        ReflectionTestUtils.setField(agentGroupController, "agentGroupService", agentGroupService);
        ReflectionTestUtils.setField(agentGroupController, "permissionService", permissionService);
        ReflectionTestUtils.setField(agentGroupController, "settingsService", settingsService);
        ReflectionTestUtils.setField(agentGroupController, "loginUserResolver", resolver);

        TaskRebalanceService rebalanceService = new TaskRebalanceService(
                mock(TaskRebalanceRepository.class),
                mock(TaskRebalanceJobService.class),
                taskService,
                workerService,
                userService,
                settingsService,
                null,
                null,
                agentGroupService
        );
        ReflectionTestUtils.setField(rebalanceService, "moduleAccess", moduleAccess);
        ReflectionTestUtils.setField(rebalanceService, "permissionService", permissionService);
        TaskRebalanceController rebalanceController = new TaskRebalanceController(rebalanceService);
        ReflectionTestUtils.setField(rebalanceController, "loginUserResolver", resolver);

        taskRecordService = mock(TaskRecordService.class);
        TaskController taskController = new TaskController();
        ReflectionTestUtils.setField(taskController, "taskService", taskService);
        ReflectionTestUtils.setField(taskController, "userService", userService);
        ReflectionTestUtils.setField(taskController, "taskRecordService", taskRecordService);
        ReflectionTestUtils.setField(taskController, "objectAccessGuard", guard);
        ReflectionTestUtils.setField(taskController, "loginUserResolver", resolver);

        dataSourceService = mock(DataSourceService.class);
        when(dataSourceService.list(any(), anyBoolean(), any())).thenReturn(Page.empty());
        DataSourceController dsController = new DataSourceController();
        dsController.setDataSourceService(dataSourceService);
        ReflectionTestUtils.setField(dsController, "userService", userService);
        ReflectionTestUtils.setField(dsController, "loginUserResolver", resolver);

        monitoringLogsService = mock(MonitoringLogsService.class);
        MonitoringLogsController logsController = new MonitoringLogsController();
        ReflectionTestUtils.setField(logsController, "monitoringLogsService", monitoringLogsService);
        ReflectionTestUtils.setField(logsController, "objectAccessGuard", guard);
        ReflectionTestUtils.setField(logsController, "loginUserResolver", resolver);

        measurementServiceV2 = mock(MeasurementServiceV2.class);
        batchService = mock(com.tapdata.tm.monitor.service.BatchService.class);
        MeasureController measureController = new MeasureController();
        ReflectionTestUtils.setField(measureController, "measurementServiceV2", measurementServiceV2);
        ReflectionTestUtils.setField(measureController, "batchService", batchService);
        ReflectionTestUtils.setField(measureController, "objectAccessGuard", guard);
        ReflectionTestUtils.setField(measureController, "moduleAccess", moduleAccess);
        ReflectionTestUtils.setField(measureController, "loginUserResolver", resolver);

        apiMetricsRawMergeService = mock(ApiMetricsRawMergeService.class);
        apiMetricsChartQuery = mock(ApiMetricsChartQuery.class);
        ApiItem visibleApi = ApiItem.create();
        visibleApi.setApiId("/api/v1/orders/list");
        visibleApi.setApiPath("/api/v1/orders/list");
        visibleApi.setApiName("orders-list");
        ApiItem secretApi = ApiItem.create();
        secretApi.setApiId("/api/v1/secret/list");
        secretApi.setApiPath("/api/v1/secret/list");
        secretApi.setApiName("secret");
        when(apiMetricsRawMergeService.apiOverviewList(any()))
                .thenReturn(Page.page(List.of(visibleApi, secretApi), 2));
        when(apiMetricsChartQuery.apiOverviewDetail(any())).thenReturn(new com.tapdata.tm.v2.api.monitor.main.dto.ApiDetail());

        ApiServerMonitorController apiMonitorController = new ApiServerMonitorController();
        ReflectionTestUtils.setField(apiMonitorController, "apiMetricsRawMergeService", apiMetricsRawMergeService);
        ReflectionTestUtils.setField(apiMonitorController, "apiMetricsChartQuery", apiMetricsChartQuery);
        ReflectionTestUtils.setField(apiMonitorController, "moduleAccess", moduleAccess);
        ReflectionTestUtils.setField(apiMonitorController, "objectAccessGuard", guard);
        ReflectionTestUtils.setField(apiMonitorController, "loginUserResolver", resolver);

        apiCallMongoTemplate = mock(org.springframework.data.mongodb.core.MongoTemplate.class);
        com.tapdata.tm.apiCalls.entity.ApiCallEntity sharedCall = new com.tapdata.tm.apiCalls.entity.ApiCallEntity();
        sharedCall.setId(new ObjectId());
        sharedCall.setAllPathId(visibleModuleId.toHexString());
        sharedCall.setReq_path("/api/v1/orders/list");
        sharedCall.setSucceed(true);
        com.tapdata.tm.apiCalls.entity.ApiCallEntity secretCall = new com.tapdata.tm.apiCalls.entity.ApiCallEntity();
        secretCall.setId(new ObjectId());
        secretCall.setAllPathId(secretModuleId.toHexString());
        secretCall.setReq_path("/api/v1/secret/list");
        secretCall.setSucceed(true);
        when(apiCallMongoTemplate.findById("call-visible", com.tapdata.tm.apiCalls.entity.ApiCallEntity.class)).thenReturn(sharedCall);
        when(apiCallMongoTemplate.findById("call-secret", com.tapdata.tm.apiCalls.entity.ApiCallEntity.class)).thenReturn(secretCall);
        when(apiCallMongoTemplate.aggregate(any(org.springframework.data.mongodb.core.aggregation.Aggregation.class), any(String.class), any(Class.class)))
                .thenReturn(new org.springframework.data.mongodb.core.aggregation.AggregationResults<>(List.of(java.util.Map.of("total", 0L)), new org.bson.Document()));
        com.tapdata.tm.apiCalls.service.ApiCallService apiCallService = new com.tapdata.tm.apiCalls.service.ApiCallService();
        ReflectionTestUtils.setField(apiCallService, "mongoOperations", apiCallMongoTemplate);
        ReflectionTestUtils.setField(apiCallService, "modulesService", modulesService);
        ReflectionTestUtils.setField(apiCallService, "ruleService", mock(com.tapdata.tm.system.api.service.TextEncryptionRuleService.class));
        com.tapdata.tm.apiCalls.controller.ApiCallController apiCallController = new com.tapdata.tm.apiCalls.controller.ApiCallController();
        ReflectionTestUtils.setField(apiCallController, "apiCallService", apiCallService);
        ReflectionTestUtils.setField(apiCallController, "objectAccessGuard", guard);
        ReflectionTestUtils.setField(apiCallController, "loginUserResolver", resolver);

        when(measurementServiceV2.querySyncStatic(any(), eq(viewer)))
                .thenReturn(new Page<>(1L, List.of()));

        LocaleConfig localeConfig = new LocaleConfig();
        ReflectionTestUtils.setField(localeConfig, "loginUserInterceptor", new LoginUserInterceptor(resolver));
        List<HandlerInterceptor> interceptors = new ArrayList<>();
        localeConfig.addInterceptors(new InterceptorRegistry() {
            @Override
            public org.springframework.web.servlet.config.annotation.InterceptorRegistration addInterceptor(HandlerInterceptor interceptor) {
                interceptors.add(interceptor);
                return super.addInterceptor(interceptor);
            }
        });

        mvc = MockMvcBuilders.standaloneSetup(
                        clusterController, workerController, apiWorkerController, agentGroupController,
                        rebalanceController, taskController, dsController, logsController,
                        measureController, apiMonitorController, apiCallController)
                .setControllerAdvice(new ExceptionHandler())
                .addInterceptors(interceptors.toArray(new HandlerInterceptor[0]))
                .build();
    }

    @AfterEach
    void tearDown() {
        ReflectionTestUtils.setField(
                com.tapdata.tm.permissions.DataPermissionHelper.class,
                "iDataPermissionHelper",
                previousDataPermissionHelper);
        RequestContextHolder.resetRequestAttributes();
    }

    @Test
    @DisplayName("TAP-13390 AC3：仅查看权限可查集群状态，直调重启/删除/配置/解绑/分组/调度均衡被拒绝且不触发副作用")
    void should_separate_cluster_view_from_cluster_and_rebalance_operations() throws Exception {
        String id = new ObjectId().toHexString();
        mvc.perform(get("/api/clusterStates").header("user_id", VIEWER))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));
        mvc.perform(get("/api/Workers").header("user_id", VIEWER))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));

        mvc.perform(post("/api/clusterStates/updataStatus")
                        .header("user_id", VIEWER)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"uuid\":\"u1\",\"server\":\"engine\",\"operation\":\"restart\"}"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(delete("/api/clusterStates/" + id).header("user_id", VIEWER))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(patch("/api/clusterStates/" + id)
                        .header("user_id", VIEWER)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"agentName\":\"hacked\"}"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(post("/api/Workers/unbindByProcessId").header("user_id", VIEWER).param("processId", "p1"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(post("/api/agent-group/create-group")
                        .header("user_id", VIEWER)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"g1\"}"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(delete("/api/api-server-worker/delete").header("user_id", VIEWER).param("processId", "api-1"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));

        // 任务调度均衡：修复 id=null 导致 isUnAuth 恒 false 的缺陷
        mvc.perform(post("/api/task/rebalance/preview").header("user_id", VIEWER))
                .andExpect(jsonPath("$.code").value("insufficient.permissions"));
        mvc.perform(post("/api/task/rebalance/" + id + "/cancel").header("user_id", VIEWER))
                .andExpect(jsonPath("$.code").value("insufficient.permissions"));

        verify(clusterStateService, never()).updateStatus(any(), any());
        verify(clusterStateService, never()).deleteCluster(any(), any());
        verify(workerService, never()).unbindByProcessId(any());
        verify(agentGroupService, never()).createGroup(any(), any());
        verify(apiWorkerServer, never()).delete(any(), any());

        // 拥有操作权放行
        mvc.perform(delete("/api/clusterStates/" + id).header("user_id", OPERATOR))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));
        mvc.perform(post("/api/Workers/unbindByProcessId").header("user_id", OPERATOR).param("processId", "p1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));
        mvc.perform(post("/api/task/rebalance/preview").header("user_id", OPERATOR))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));
    }

    @Test
    @DisplayName("TAP-13390 AC3：无页面查看权拒绝集群/API 监控读接口，但保留 findAccessNodeInfo 供非集群下拉使用")
    void should_reject_cluster_and_api_monitor_reads_without_page_permission() throws Exception {
        mvc.perform(get("/api/clusterStates").header("user_id", NO_PERM))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(get("/api/Workers").header("user_id", NO_PERM))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(get("/api/Workers/getProcessInfo").header("user_id", NO_PERM).param("process_id", "[\"p1\"]"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(get("/api/api-server-worker/cpu-mem").header("user_id", NO_PERM))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(get("/api/monitor/api/list").header("user_id", NO_PERM))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));

        mvc.perform(get("/api/clusterStates/findAccessNodeInfo").header("user_id", NO_PERM))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));
        org.junit.jupiter.api.Assertions.assertFalse(LoginUserResolver.isFreeAuth("/api/Workers/getProcessInfo", "GET"));
    }

    @Test
    @DisplayName("TAP-13390 AC2：节点任务列表返回 nodeTotal，拦截单 _id 冒充创建者绕过与未授权明细接口")
    void should_return_node_total_and_block_unauthorized_details() throws Exception {
        org.mockito.ArgumentCaptor<Query> countQueryCaptor = org.mockito.ArgumentCaptor.forClass(Query.class);
        mvc.perform(get("/api/Task")
                        .header("user_id", VIEWER)
                        .param("filter", "{\"where\":{\"agentId\":\"p1\",\"syncType\":\"migrate\",\"status\":\"running\"}}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.total").value(1))
                .andExpect(jsonPath("$.data.nodeTotal").value(12));
        verify(taskService).count(countQueryCaptor.capture());
        org.bson.Document shareCacheCond = (org.bson.Document) countQueryCaptor.getValue().getQueryObject().get("shareCache");
        org.junit.jupiter.api.Assertions.assertNotNull(shareCacheCond);
        org.junit.jupiter.api.Assertions.assertEquals(Boolean.TRUE, shareCacheCond.get("$ne"));

        // 单 _id 查询不得替换为任务或连接创建者
        mvc.perform(get("/api/Task")
                        .header("user_id", NO_PERM)
                        .param("filter", "{\"where\":{\"_id\":\"" + secretTaskId.toHexString() + "\"}}"))
                .andExpect(status().isOk());
        mvc.perform(get("/api/Connections")
                        .header("user_id", NO_PERM)
                        .param("filter", "{\"where\":{\"_id\":\"" + secretConnId.toHexString() + "\"}}"))
                .andExpect(status().isOk());
        verify(userService, never()).loadUserById(any());

        // 未授权任务日志 / 指标 / 运行记录拒绝
        mvc.perform(post("/api/MonitoringLogs/query")
                        .header("user_id", VIEWER)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"taskId\":\"" + secretTaskId.toHexString() + "\"}"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(post("/api/measurement/query/v2")
                        .header("user_id", VIEWER)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"startAt\":1,\"endAt\":2,\"samples\":{\"s1\":{\"tags\":{\"taskId\":\"" + secretTaskId.toHexString() + "\"}}}}"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(post("/api/measurement/batch")
                        .header("user_id", VIEWER)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"verify\":{\"uri\":\"/api/task/auto-inspect-results-group-by-table\",\"param\":{\"id\":\"" + secretTaskId.toHexString() + "\"}}}"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(post("/api/measurement/batch")
                        .header("user_id", VIEWER)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"ok\":{\"uri\":\"/api/alarm/list_task\",\"param\":{\"taskId\":\"" + allowedTaskId.toHexString() + "\"}},\"bad\":{\"uri\":\"/api/task/auto-inspect-totals\",\"param\":{\"id\":\"" + secretTaskId.toHexString() + "\"}}}"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(get("/api/Task/records/" + secretTaskId.toHexString()).header("user_id", VIEWER))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        verify(monitoringLogsService, never()).query(any());
        verify(measurementServiceV2, never()).getSamples(any());
        verify(batchService, never()).batch(any(), any());
        verify(taskRecordService, never()).queryRecords(any());

        // API 监控列表仅返回可见 API（按 ApiPathUtil.apiPath 派生路径匹配），有权详情放行、无权详情拒绝
        mvc.perform(get("/api/monitor/api/list").header("user_id", VIEWER))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.total").value(1))
                .andExpect(jsonPath("$.data.items", hasSize(1)))
                .andExpect(jsonPath("$.data.items[0].apiPath").value("/api/v1/orders/list"));
        mvc.perform(get("/api/monitor/api/detail").header("user_id", VIEWER).param("apiId", "/api/v1/orders/list"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));
        mvc.perform(get("/api/monitor/api/detail").header("user_id", VIEWER).param("apiId", "/api/v1/secret/list"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));

        // ApiCalls 列表必须向聚合 $match 下推可见 allPathId，详情对共享/可见模块放行、无权拒绝
        org.mockito.ArgumentCaptor<org.springframework.data.mongodb.core.aggregation.Aggregation> aggCaptor =
                org.mockito.ArgumentCaptor.forClass(org.springframework.data.mongodb.core.aggregation.Aggregation.class);
        mvc.perform(get("/api/ApiCalls").header("user_id", VIEWER).param("filter", "{}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));
        verify(apiCallMongoTemplate).aggregate(aggCaptor.capture(), any(String.class), any(Class.class));
        org.junit.jupiter.api.Assertions.assertTrue(aggCaptor.getValue().toString().contains(visibleModuleId.toHexString()));

        mvc.perform(get("/api/ApiCalls/call-visible").header("user_id", VIEWER))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data.name").value("Orders List API"))
                .andExpect(jsonPath("$.data.apiId").value(visibleModuleId.toHexString()));
        mvc.perform(get("/api/ApiCalls/call-secret").header("user_id", VIEWER))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));

        // full_statistics 对有权任务放行（支持共享 View 用户），对无权 taskRecordId 拒绝
        mvc.perform(get("/api/measurement/full_statistics").header("user_id", VIEWER).param("taskRecordId", "rec-allowed"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data.total").value(1));
        mvc.perform(get("/api/measurement/full_statistics").header("user_id", VIEWER).param("taskRecordId", "rec-secret"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
    }

    @Test
    @DisplayName("TAP-13390：支持任务监控页最小权限角色查询绑定引擎指标，且 count/findOne 兼容非字符串 syncType 操作符")
    void should_allow_bound_engine_metrics_for_minimal_task_viewer_and_handle_operator_sync_type() throws Exception {
        // 1. Task/count 和 Task/findOne 传入操作符对象 syncType（$in / $ne）不得抛出 ClassCastException(500)
        mvc.perform(get("/api/Task/count")
                        .header("user_id", NO_PERM)
                        .param("where", "{\"syncType\":{\"$in\":[\"migrate\",\"sync\"]}}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data.count").value(4));
        mvc.perform(get("/api/Task/findOne")
                        .header("user_id", NO_PERM)
                        .param("filter", "{\"where\":{\"syncType\":{\"$ne\":\"logCollector\"}}}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));

        // 2. 最小权限任务查看者（NO_PERM，无 v2_dashboard/v2_cluster-management_menu）对有权任务 + 绑定引擎 agentData 放行（即使 agentData 在前）
        when(batchService.batch(any(), any())).thenReturn(java.util.Map.of("samples", java.util.Map.of("code", "ok")));
        when(measurementServiceV2.getSamples(any())).thenReturn(java.util.Map.of("ok", true));

        mvc.perform(post("/api/measurement/batch")
                        .header("user_id", NO_PERM)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"samples\":{\"uri\":\"/api/measurement/query/v2\",\"param\":{\"samples\":{\"agentData\":{\"tags\":{\"type\":\"engine\",\"engineId\":\"engine-bound\"}},\"totalData\":{\"tags\":{\"type\":\"task\",\"taskId\":\"" + allowedTaskId.toHexString() + "\"}}}}}}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));
        mvc.perform(post("/api/measurement/query/v2")
                        .header("user_id", NO_PERM)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"startAt\":1,\"endAt\":2,\"samples\":{\"agentData\":{\"tags\":{\"type\":\"engine\",\"engineId\":\"engine-bound\"}},\"totalData\":{\"tags\":{\"type\":\"task\",\"taskId\":\"" + allowedTaskId.toHexString() + "\"}}}}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));

        // 3. 同一最小权限用户探测未绑定引擎或单独查询 engineId 仍被严格拒绝
        mvc.perform(post("/api/measurement/batch")
                        .header("user_id", NO_PERM)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"samples\":{\"uri\":\"/api/measurement/query/v2\",\"param\":{\"samples\":{\"agentData\":{\"tags\":{\"type\":\"engine\",\"engineId\":\"engine-other\"}},\"totalData\":{\"tags\":{\"type\":\"task\",\"taskId\":\"" + allowedTaskId.toHexString() + "\"}}}}}}"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(post("/api/measurement/batch")
                        .header("user_id", NO_PERM)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"samples\":{\"uri\":\"/api/measurement/query/v2\",\"param\":{\"samples\":{\"agentData\":{\"tags\":{\"type\":\"engine\",\"engineId\":\"engine-bound\"}}}}}}"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(post("/api/measurement/query/v2")
                        .header("user_id", NO_PERM)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"startAt\":1,\"endAt\":2,\"samples\":{\"agentData\":{\"tags\":{\"type\":\"engine\",\"engineId\":\"engine-bound\"}}}}"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));

        // 4. 未启动任务（agentData 仅含 {type: "engine"} 无 engineId）：同批有授权任务时放行并将 engineId 锁死为占位符，单独请求仍拒绝
        mvc.perform(post("/api/measurement/batch")
                        .header("user_id", NO_PERM)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"samples\":{\"uri\":\"/api/measurement/query/v2\",\"param\":{\"samples\":{\"agentData\":{\"tags\":{\"type\":\"engine\"}},\"totalData\":{\"tags\":{\"type\":\"task\",\"taskId\":\"" + allowedTaskId.toHexString() + "\"}}}}}}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));
        mvc.perform(post("/api/measurement/query/v2")
                        .header("user_id", NO_PERM)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"startAt\":1,\"endAt\":2,\"samples\":{\"agentData\":{\"tags\":{\"type\":\"engine\"}},\"totalData\":{\"tags\":{\"type\":\"task\",\"taskId\":\"" + allowedTaskId.toHexString() + "\"}}}}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));
        mvc.perform(post("/api/measurement/batch")
                        .header("user_id", NO_PERM)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"samples\":{\"uri\":\"/api/measurement/query/v2\",\"param\":{\"samples\":{\"agentData\":{\"tags\":{\"type\":\"engine\"}}}}}}"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));

        // 5. 伪造 User-Agent: Java/FlowEngine 不得绕过 ObjectAccessGuard.requireTaskView（走 checkOfQuery 路径的 migrate 任务同样拒绝）
        mvc.perform(post("/api/MonitoringLogs/query")
                        .header("user_id", VIEWER)
                        .header("User-Agent", "Java/17 FlowEngine")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"taskId\":\"" + secretMigrateTaskId.toHexString() + "\"}"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
        mvc.perform(get("/api/Task/records/" + secretMigrateTaskId.toHexString())
                        .header("user_id", VIEWER)
                        .header("User-Agent", "Node/20"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
    }
}
