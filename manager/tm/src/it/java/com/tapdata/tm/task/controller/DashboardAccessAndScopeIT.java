package com.tapdata.tm.task.controller;

import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.accessToken.service.AccessTokenService;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.handler.ExceptionHandler;
import com.tapdata.tm.base.security.LoginUserResolver;
import com.tapdata.tm.cluster.dto.ClusterStateDto;
import com.tapdata.tm.cluster.dto.Component;
import com.tapdata.tm.cluster.dto.SystemInfo;
import com.tapdata.tm.cluster.service.ClusterStateService;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.LocaleConfig;
import com.tapdata.tm.config.component.ProductComponent;
import com.tapdata.tm.config.security.LoginUserInterceptor;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.monitor.service.MeasurementServiceV2;
import com.tapdata.tm.monitor.vo.TaskMetricsTrendVo;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.permissions.service.ModuleAccess;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.task.service.chart.ChartViewService;
import com.tapdata.tm.task.service.dashboard.TaskDashboardService;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.v2.api.monitor.main.dto.ApiRequestTrend;
import com.tapdata.tm.v2.api.monitor.main.dto.ServerTopOnHomepage;
import com.tapdata.tm.v2.api.monitor.service.ApiMetricsChartQuery;
import io.tapdata.common.sample.request.Sample;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * L1: TAP-13390 Dashboard 统计口径一致性、Top N 受限脱敏、connectedDbs 总量/明细分离与页面入口鉴权。
 */
class DashboardAccessAndScopeIT {

    private static final long NOW_SECONDS = 1_790_000_000L;
    private static final String USER_A = "user-a";
    private static final String USER_B = "user-b";
    private static final String USER_NO_PERM = "user-no-perm";

    private MockMvc mvc;
    private ClusterStateService clusterStateService;
    private TaskDto task1;
    private TaskDto task2;
    private TaskDto taskError;
    private DataSourceConnectionDto conn1;
    private com.tapdata.tm.permissions.IDataPermissionHelper previousDataPermissionHelper;

    @BeforeEach
    void setUp() {
        previousDataPermissionHelper = (com.tapdata.tm.permissions.IDataPermissionHelper) ReflectionTestUtils.getField(
                com.tapdata.tm.permissions.DataPermissionHelper.class, "iDataPermissionHelper");
        com.tapdata.tm.permissions.IDataPermissionHelper dpHelper = mock(com.tapdata.tm.permissions.IDataPermissionHelper.class);
        when(dpHelper.check(any(), any(), any(), any(), any(), any(), any()))
                .thenAnswer(inv -> ((java.util.function.Supplier<?>) inv.getArgument(5)).get());
        new com.tapdata.tm.permissions.DataPermissionHelper(dpHelper);

        UserDetail detailA = new UserDetail(USER_A, "cust-1", USER_A, "pwd", List.of());
        UserDetail detailB = new UserDetail(USER_B, "cust-1", USER_B, "pwd", List.of());
        UserDetail detailNoPerm = new UserDetail(USER_NO_PERM, "cust-1", USER_NO_PERM, "pwd", List.of());

        UserService userService = mock(UserService.class);
        when(userService.loadUserByExternalId(USER_A)).thenReturn(detailA);
        when(userService.loadUserByExternalId(USER_B)).thenReturn(detailB);
        when(userService.loadUserByExternalId(USER_NO_PERM)).thenReturn(detailNoPerm);

        ProductComponent productComponent = mock(ProductComponent.class);
        when(productComponent.isDAAS()).thenReturn(true);

        LoginUserResolver resolver = new LoginUserResolver();
        ReflectionTestUtils.setField(resolver, "userService", userService);
        ReflectionTestUtils.setField(resolver, "accessTokenService", mock(AccessTokenService.class));
        ReflectionTestUtils.setField(resolver, "productComponent", productComponent);

        PermissionService permissionService = mock(PermissionService.class);
        when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_DASHBOARD, USER_A)).thenReturn(true);
        when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_DASHBOARD, USER_B)).thenReturn(true);
        when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_DASHBOARD, USER_NO_PERM)).thenReturn(false);

        SettingsService settingsService = mock(SettingsService.class);
        when(settingsService.isCloud()).thenReturn(false);
        ModuleAccess moduleAccess = new ModuleAccess(permissionService, settingsService);

        task1 = makeTask("visible-migrate", TaskDto.SYNC_TYPE_MIGRATE, TaskDto.STATUS_RUNNING);
        task2 = makeTask("secret-sync", TaskDto.SYNC_TYPE_SYNC, TaskDto.STATUS_RUNNING);
        taskError = makeTask("broken-sync", TaskDto.SYNC_TYPE_SYNC, TaskDto.STATUS_ERROR);

        ChartViewService chartViewService = mock(ChartViewService.class);
        when(chartViewService.getAllDashboardTaskDtos()).thenReturn(List.of(task1, task2, taskError));
        when(chartViewService.getAllDashboardTaskDtosWithoutDag()).thenReturn(List.of(task1, task2, taskError));
        when(chartViewService.getViewTaskDtoByUser(detailA)).thenReturn(List.of(task1));
        when(chartViewService.getViewTaskDtoByUser(detailB)).thenReturn(List.of());

        Map<String, Sample> latestSamples = new HashMap<>();
        latestSamples.put(task1.getId().toHexString(), sample(500L, 120.0));
        latestSamples.put(task2.getId().toHexString(), sample(9000L, 880.0));

        MeasurementServiceV2 measurementServiceV2 = mock(MeasurementServiceV2.class);
        when(measurementServiceV2.findLastMinuteSamplesByTaskIds(anyList())).thenReturn(latestSamples);
        List<Long> trendTs = List.of(NOW_SECONDS - 10, NOW_SECONDS - 5);
        TaskMetricsTrendVo trendVo = new TaskMetricsTrendVo();
        trendVo.setTs(trendTs);
        trendVo.setOutputQps(List.of(1000.0, 1000.0));
        trendVo.setOutputSizeQps(List.of(4096.0, 4096.0));
        trendVo.setHasSelectedNodeData(true);
        trendVo.setStatus("ok");
        when(measurementServiceV2.aggregateTaskMetricsByTaskIdsV2(anyList(), anyLong(), anyLong(), eq("node-online")))
                .thenReturn(trendVo);
        when(measurementServiceV2.aggregateTaskMetricsByTaskIdsV2(anyList(), anyLong(), anyLong(), eq("node-25")))
                .thenReturn(trendVo);

        conn1 = new DataSourceConnectionDto();
        conn1.setId(new ObjectId());
        conn1.setName("mysql-visible");
        conn1.setTableCount(42L);

        DataSourceService dataSourceService = mock(DataSourceService.class);
        when(dataSourceService.findAll(any(Query.class))).thenReturn(List.of());
        when(dataSourceService.count(any(Query.class))).thenReturn(5L);
        when(dataSourceService.findAllDto(any(Query.class), eq(detailA))).thenReturn(List.of(conn1));
        when(dataSourceService.findAllDto(any(Query.class), eq(detailB))).thenReturn(List.of());

        clusterStateService = mock(ClusterStateService.class);
        ClusterStateDto onlineApiOnly = clusterState("node-online", "api-host", "stopped", null, "running");
        ClusterStateDto staleStopped = clusterState("node-offline", "stale-host", "running", "stopped", null);
        when(clusterStateService.getAll(any(Filter.class)))
                .thenReturn(Page.page(List.of(onlineApiOnly, staleStopped), 2));

        ApiMetricsChartQuery apiMetricsChartQuery = mock(ApiMetricsChartQuery.class);
        ServerTopOnHomepage top = ServerTopOnHomepage.create();
        top.setTotalRequestCount(320L);
        when(apiMetricsChartQuery.serverTopOnHomepage(any())).thenReturn(top);
        ApiRequestTrend apiTrend = new ApiRequestTrend();
        apiTrend.setTs(trendTs);
        apiTrend.setValues(List.of(12.5, 15.0));
        apiTrend.setStatus("ok");
        when(apiMetricsChartQuery.homepageRequestTrendV2(any(), nullable(String.class))).thenReturn(apiTrend);

        TaskDashboardService dashboardService = new TaskDashboardService();
        ReflectionTestUtils.setField(dashboardService, "moduleAccess", moduleAccess);
        ReflectionTestUtils.setField(dashboardService, "chartViewService", chartViewService);
        ReflectionTestUtils.setField(dashboardService, "measurementServiceV2", measurementServiceV2);
        ReflectionTestUtils.setField(dashboardService, "dataSourceService", dataSourceService);
        ReflectionTestUtils.setField(dashboardService, "clusterStateService", clusterStateService);
        ReflectionTestUtils.setField(dashboardService, "apiMetricsChartQuery", apiMetricsChartQuery);
        ReflectionTestUtils.setField(dashboardService, "clock", Clock.fixed(Instant.ofEpochSecond(NOW_SECONDS), ZoneOffset.UTC));

        TaskService taskService = mock(TaskService.class);
        when(taskService.dashboard(any(), nullable(String.class), nullable(Long.class), nullable(String.class),
                nullable(Integer.class), nullable(String.class), nullable(Long.class), nullable(Long.class),
                nullable(Integer.class)))
                .thenAnswer(inv -> dashboardService.dashboard(
                        inv.getArgument(0), inv.getArgument(1), inv.getArgument(2), inv.getArgument(3),
                        inv.getArgument(4), inv.getArgument(5), inv.getArgument(6), inv.getArgument(7),
                        inv.getArgument(8)));
        when(taskService.dashboardNodes(any())).thenAnswer(inv -> dashboardService.dashboardNodes(inv.getArgument(0)));

        TaskController controller = new TaskController();
        ReflectionTestUtils.setField(controller, "taskService", taskService);
        ReflectionTestUtils.setField(controller, "loginUserResolver", resolver);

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

        mvc = MockMvcBuilders.standaloneSetup(controller)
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
    @DisplayName("TAP-13390 AC1/AC2：双账号汇总与单节点趋势一致，0 可见任务仍显示真实总量，connectedDbs 明细按权限过滤")
    void should_return_identical_aggregates_and_filter_connection_items() throws Exception {
        for (String userId : List.of(USER_A, USER_B)) {
            mvc.perform(get("/api/Task/dashboard").header("user_id", userId).param("dashboardType", "activeTasks"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code").value("ok"))
                    .andExpect(jsonPath("$.data.summary.activeTasks.total").value(3))
                    .andExpect(jsonPath("$.data.summary.activeTasks.running").value(2))
                    .andExpect(jsonPath("$.data.summary.activeTasks.error").value(1))
                    .andExpect(jsonPath("$.data.summary.activeTasks.maxLag").value(9000))
                    .andExpect(jsonPath("$.data.summary.activeTasks.minLag").value(500));

            mvc.perform(get("/api/Task/dashboard")
                            .header("user_id", userId)
                            .param("dashboardType", "trends")
                            .param("trendSchemaVersion", "2")
                            .param("type", "range")
                            .param("startAt", String.valueOf(NOW_SECONDS - 10))
                            .param("endAt", String.valueOf(NOW_SECONDS))
                            .param("physicalNodeId", "node-online"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code").value("ok"))
                    .andExpect(jsonPath("$.data.trends.throughput.values[0]").value(1000.0))
                    .andExpect(jsonPath("$.data.trends.apiRequests.values[0]").value(12.5));
        }

        mvc.perform(get("/api/Task/dashboard").header("user_id", USER_A).param("dashboardType", "connectedDbs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.summary.connectedDbs.total").value(5))
                .andExpect(jsonPath("$.data.summary.connectedDbs.items", hasSize(1)))
                .andExpect(jsonPath("$.data.summary.connectedDbs.items[0].name").value("mysql-visible"));

        mvc.perform(get("/api/Task/dashboard").header("user_id", USER_B).param("dashboardType", "connectedDbs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.summary.connectedDbs.total").value(5))
                .andExpect(jsonPath("$.data.summary.connectedDbs.items", hasSize(0)));
    }

    @Test
    @DisplayName("TAP-13390 AC2：Top N 按完整范围排名，无权任务保留名次和指标并脱敏为受限任务、taskId=null")
    void should_mask_restricted_tasks_in_top_n_without_backfilling() throws Exception {
        mvc.perform(get("/api/Task/dashboard").header("user_id", USER_A).param("dashboardType", "tops").param("top", "5"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.tops.topLaggingTasks", hasSize(2)))
                .andExpect(jsonPath("$.data.tops.topLaggingTasks[0].restricted").value(true))
                .andExpect(jsonPath("$.data.tops.topLaggingTasks[0].taskId").value(nullValue()))
                .andExpect(jsonPath("$.data.tops.topLaggingTasks[0].syncType").value(nullValue()))
                .andExpect(jsonPath("$.data.tops.topLaggingTasks[0].taskName").value(TaskDashboardService.RESTRICTED_TASK_NAME))
                .andExpect(jsonPath("$.data.tops.topLaggingTasks[0].latency").value(9000))
                .andExpect(jsonPath("$.data.tops.topLaggingTasks[1].restricted").value(false))
                .andExpect(jsonPath("$.data.tops.topLaggingTasks[1].taskId").value(task1.getId().toHexString()))
                .andExpect(jsonPath("$.data.tops.topLaggingTasks[1].taskName").value("visible-migrate"))
                .andExpect(jsonPath("$.data.tops.topLaggingTasks[1].syncType").value(TaskDto.SYNC_TYPE_MIGRATE));

        mvc.perform(get("/api/Task/dashboard").header("user_id", USER_B).param("dashboardType", "tops").param("top", "5"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.tops.topLaggingTasks", hasSize(2)))
                .andExpect(jsonPath("$.data.tops.topLaggingTasks[0].restricted").value(true))
                .andExpect(jsonPath("$.data.tops.topLaggingTasks[0].latency").value(9000))
                .andExpect(jsonPath("$.data.tops.topLaggingTasks[1].restricted").value(true))
                .andExpect(jsonPath("$.data.tops.topLaggingTasks[1].latency").value(500));
    }

    @Test
    @DisplayName("TAP-13390 节点下拉对齐 ClusterStateService.getAll 双信号并保留纯 API Server 节点")
    void should_align_dashboard_nodes_with_cluster_service_status() throws Exception {
        mvc.perform(get("/api/Task/dashboard/nodes").header("user_id", USER_B))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data", hasSize(2)))
                .andExpect(jsonPath("$.data[0].physicalNodeId").value("node-online"))
                .andExpect(jsonPath("$.data[0].status").value("running"))
                .andExpect(jsonPath("$.data[0].apiServerDeployed").value(true))
                .andExpect(jsonPath("$.data[1].physicalNodeId").value("node-offline"))
                .andExpect(jsonPath("$.data[1].status").value("offline"));
    }

    @Test
    @DisplayName("TAP-13390 超过 20 个节点时 dashboard/nodes 与单节点校验不被默认分页截断")
    void should_load_more_than_20_nodes_and_validate_25th_node() throws Exception {
        List<ClusterStateDto> states = new ArrayList<>();
        for (int i = 1; i <= 25; i++) {
            states.add(clusterState(String.format("node-%02d", i), String.format("host-%02d", i), "running", "running", null));
        }
        when(clusterStateService.getAll(any(Filter.class))).thenAnswer(inv -> {
            Filter filter = inv.getArgument(0);
            int limit = filter.getLimit();
            List<ClusterStateDto> slice = limit > 0 ? states.subList(0, Math.min(limit, states.size())) : states;
            return Page.page(slice, states.size());
        });

        mvc.perform(get("/api/Task/dashboard/nodes").header("user_id", USER_B))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data", hasSize(25)))
                .andExpect(jsonPath("$.data[24].physicalNodeId").value("node-25"));

        mvc.perform(get("/api/Task/dashboard")
                        .header("user_id", USER_B)
                        .param("dashboardType", "trends")
                        .param("trendSchemaVersion", "2")
                        .param("type", "range")
                        .param("startAt", String.valueOf(NOW_SECONDS - 10))
                        .param("endAt", String.valueOf(NOW_SECONDS))
                        .param("physicalNodeId", "node-25"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data.trends.throughput.values[0]").value(1000.0));
    }

    @Test
    @DisplayName("TAP-13390 AC3：无 v2_dashboard 页面权限直调看板与节点接口被拒绝")
    void should_reject_user_without_dashboard_permission() throws Exception {
        mvc.perform(get("/api/Task/dashboard").header("user_id", USER_NO_PERM).param("dashboardType", "activeTasks"))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));

        mvc.perform(get("/api/Task/dashboard/nodes").header("user_id", USER_NO_PERM))
                .andExpect(jsonPath("$.code").value("NotAuthorized"));
    }

    private static TaskDto makeTask(String name, String syncType, String status) {
        TaskDto dto = new TaskDto();
        dto.setId(new ObjectId());
        dto.setName(name);
        dto.setSyncType(syncType);
        dto.setStatus(status);
        return dto;
    }

    private static Sample sample(long lag, double qps) {
        Sample s = new Sample();
        Map<String, Number> vs = new HashMap<>();
        vs.put("replicateLag", lag);
        vs.put("outputQps", qps);
        s.setVs(vs);
        return s;
    }

    private static ClusterStateDto clusterState(String uuid, String name, String status,
                                                String engineServiceStatus, String apiServiceStatus) {
        ClusterStateDto dto = new ClusterStateDto();
        dto.setUuid(uuid);
        dto.setAgentName(name);
        dto.setStatus(status);
        SystemInfo info = mock(SystemInfo.class);
        when(info.getUuid()).thenReturn(uuid);
        when(info.getHostname()).thenReturn(name);
        dto.setSystemInfo(info);
        if (engineServiceStatus != null) {
            Component eng = new Component();
            eng.setStatus("running");
            eng.setServiceStatus(engineServiceStatus);
            dto.setEngine(eng);
        }
        if (apiServiceStatus != null) {
            Component api = new Component();
            api.setStatus("running");
            api.setServiceStatus(apiServiceStatus);
            dto.setApiServer(api);
        }
        return dto;
    }
}
