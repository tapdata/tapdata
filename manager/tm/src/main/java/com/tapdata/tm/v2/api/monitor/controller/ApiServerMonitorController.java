package com.tapdata.tm.v2.api.monitor.controller;

import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.permissions.service.ModuleAccess;
import com.tapdata.tm.permissions.service.ObjectAccessGuard;
import org.springframework.beans.factory.annotation.Autowired;
import com.tapdata.tm.v2.api.monitor.main.dto.ApiDetail;
import com.tapdata.tm.v2.api.monitor.main.dto.ApiItem;
import com.tapdata.tm.v2.api.monitor.main.dto.ApiOfEachServer;
import com.tapdata.tm.v2.api.monitor.main.dto.ChartAndDelayOfApi;
import com.tapdata.tm.v2.api.monitor.main.dto.ServerChart;
import com.tapdata.tm.v2.api.monitor.main.dto.ServerItem;
import com.tapdata.tm.v2.api.monitor.main.dto.ServerOverviewDetail;
import com.tapdata.tm.v2.api.monitor.main.dto.ServerTopOnHomepage;
import com.tapdata.tm.v2.api.monitor.main.dto.TopApiInServer;
import com.tapdata.tm.v2.api.monitor.main.param.ApiChart;
import com.tapdata.tm.v2.api.monitor.main.param.ApiDetailParam;
import com.tapdata.tm.v2.api.monitor.main.param.ApiListParam;
import com.tapdata.tm.v2.api.monitor.main.param.ApiWithServerDetail;
import com.tapdata.tm.v2.api.monitor.main.param.QueryBase;
import com.tapdata.tm.v2.api.monitor.main.param.ServerChartParam;
import com.tapdata.tm.v2.api.monitor.main.param.ServerDetail;
import com.tapdata.tm.v2.api.monitor.main.param.ServerListParam;
import com.tapdata.tm.v2.api.monitor.main.param.TopApiInServerParam;
import com.tapdata.tm.v2.api.monitor.service.ApiMetricsChartQuery;
import com.tapdata.tm.v2.api.monitor.service.ApiMetricsRawMergeService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.annotation.Resource;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * @author <a href="2749984520@qq.com">Gavin'Xiao</a>
 * @author <a href="https://github.com/11000100111010101100111">Gavin'Xiao</a>
 * @version v1.0 2025/12/26 10:15 Create
 * @description
 */
@RequiredArgsConstructor
@RestController
@RequestMapping("/api/monitor")
@Slf4j
@Tag(name = "Api Server Monitor", description = "API Server Monitor related interfaces")
@ApiResponses(value = {@ApiResponse(description = "successful operation", responseCode = "200")})
public class ApiServerMonitorController extends BaseController {

    @Resource(name = "apiMetricsChartQuery")
    ApiMetricsChartQuery apiMetricsChartQuery;
    @Resource(name = "apiMetricsRawMergeService")
    ApiMetricsRawMergeService apiMetricsRawMergeService;
    @Autowired
    private ModuleAccess moduleAccess;
    @Autowired
    private ObjectAccessGuard objectAccessGuard;

    private UserDetail requireApiMonitorAccess(boolean allowDashboard) {
        UserDetail user = getLoginUser();
        if (moduleAccess == null) {
            throw new BizException("NotAuthorized");
        }
        if (allowDashboard) {
            moduleAccess.requireAny(user, DataPermissionEnumsName.V2_API_MONITOR, DataPermissionEnumsName.V2_DASHBOARD);
        } else {
            moduleAccess.require(user, DataPermissionEnumsName.V2_API_MONITOR);
        }
        return user;
    }

    /**
     * Server Top column on the homepage
     */
    @Operation(summary = "Server Top column on the homepage")
    @GetMapping("/server")
    public ResponseMessage<ServerTopOnHomepage> serverTopOnHomepage(@RequestParam(required = false, name = "startAt") Long startAt,
                                                                    @RequestParam(required = false, name = "endAt") Long endAt,
                                                                    @RequestParam(required = false, name = "type") String type,
                                                                    @RequestParam(required = false, name = "step") Long step) {
        requireApiMonitorAccess(true);
        QueryBase param = new QueryBase();
        param.setStartAt(startAt);
        param.setEndAt(endAt);
        param.setType(type);
        param.setStep(step);
        return success(apiMetricsChartQuery.serverTopOnHomepage(param));
    }

    /**
     * Server Overview List
     */
    @Operation(summary = "Server Overview List")
    @GetMapping("/server/list")
    public ResponseMessage<List<ServerItem>> serverOverviewList(@RequestParam(required = false) String serverName,
                                                                @RequestParam(required = false) Long startAt,
                                                                @RequestParam(required = false) Long endAt,
                                                                @RequestParam(required = false, name = "type") String type,
                                                                @RequestParam(required = false, name = "step") Long step) {
        requireApiMonitorAccess(false);
        ServerListParam param = new ServerListParam();
        param.setServerName(serverName);
        param.setStartAt(startAt);
        param.setEndAt(endAt);
        param.setType(type);
        param.setStep(step);
        return success(apiMetricsChartQuery.serverOverviewList(param));
    }

    /**
     * Server Overview Detail
     */
    @Operation(summary = "Server Overview Detail")
    @GetMapping("/server/detail")
    public ResponseMessage<ServerOverviewDetail> serverOverviewDetail(@RequestParam(required = true) String serverId,
                                                                      @RequestParam(required = false) Long startAt,
                                                                      @RequestParam(required = false) Long endAt,
                                                                      @RequestParam(required = false, name = "type") String type,
                                                                      @RequestParam(required = false, name = "step") Long step) {
        requireApiMonitorAccess(false);
        ServerDetail param = new ServerDetail();
        param.setServerId(serverId);
        param.setStartAt(startAt);
        param.setEndAt(endAt);
        param.setType(type);
        param.setStep(step);
        return success(apiMetricsChartQuery.serverOverviewDetail(param));
    }


    /**
     * Server Chart
     */
    @Operation(summary = "Server Chart")
    @GetMapping("/server/chart")
    public ResponseMessage<ServerChart> serverChart(@RequestParam(required = true) String serverId,
                                                    @RequestParam(required = false) String connectionId,
                                                    @RequestParam(required = false) Long startAt,
                                                    @RequestParam(required = false) Long endAt,
                                                    @RequestParam(required = false, name = "type") String type,
                                                    @RequestParam(required = false, name = "step") Long step) {
        requireApiMonitorAccess(false);
        ServerChartParam param = new ServerChartParam();
        param.setServerId(serverId);
        param.setStartAt(startAt);
        param.setEndAt(endAt);
        param.setType(type);
        param.setStep(step);
        param.setConnectionId(connectionId);
        return success(apiMetricsChartQuery.serverChart(param));
    }


    /**
     * Top api in server
     */
    @Operation(summary = "Top api in server")
    @GetMapping("/server/api")
    public ResponseMessage<Page<TopApiInServer>> topApiInServer(@RequestParam(required = true) String serverId,
                                                                @RequestParam(required = false) String orderBy,
                                                                @RequestParam(required = false) Long startAt,
                                                                @RequestParam(required = false) Long endAt,
                                                                @RequestParam(required = false, name = "type") String type,
                                                                @RequestParam(required = false, name = "step") Long step,
                                                                @RequestParam(required = false, defaultValue = "0") Integer skip,
                                                                @RequestParam(required = false, defaultValue = "10") Integer limit) {
        UserDetail user = requireApiMonitorAccess(false);
        int safeSkip = skip == null || skip < 0 ? 0 : skip;
        int safeLimit = limit == null || limit < 0 ? 10 : limit;
        TopApiInServerParam param = new TopApiInServerParam();
        param.setServerId(serverId);
        param.setSortInfo(QueryBase.SortInfo.parse(orderBy));
        param.setStartAt(startAt);
        param.setEndAt(endAt);
        param.setType(type);
        param.setStep(step);
        if (user.isRoot()) {
            param.setSkip(safeSkip);
            param.setLimit(safeLimit);
            return success(apiMetricsRawMergeService.topApiInServer(param));
        }
        if (objectAccessGuard == null) {
            throw new BizException("NotAuthorized");
        }
        java.util.Set<String> visible = objectAccessGuard.findAllVisibleApiIdentifiers(user);
        if (visible.isEmpty()) {
            return success(Page.empty());
        }
        param.setSkip(0);
        param.setLimit(Integer.MAX_VALUE);
        Page<TopApiInServer> all = apiMetricsRawMergeService.topApiInServer(param);
        List<TopApiInServer> filtered = (all == null || all.getItems() == null) ? List.of() : all.getItems().stream()
                .filter(item -> item != null && objectAccessGuard.matchesVisibleApi(item.getApiId(), item.getApiPath(), visible))
                .toList();
        return success(Page.page(filtered.stream().skip(safeSkip).limit(safeLimit).toList(), filtered.size()));
    }


    /**
     * Api Overview List
     */
    @Operation(summary = "Api Overview List")
    @GetMapping("/api/list")
    public ResponseMessage<Page<ApiItem>> apiOverviewList(@RequestParam(required = false) String orderBy,
                                                          @RequestParam(required = false) Long startAt,
                                                          @RequestParam(required = false) Long endAt,
                                                          @RequestParam(required = false, name = "type") String type,
                                                          @RequestParam(required = false, name = "step") Long step,
                                                          @RequestParam(required = false, defaultValue = "0") Integer skip,
                                                          @RequestParam(required = false, defaultValue = "10") Integer limit) {
        UserDetail user = requireApiMonitorAccess(false);
        int safeSkip = skip == null || skip < 0 ? 0 : skip;
        int safeLimit = limit == null || limit < 0 ? 10 : limit;
        ApiListParam param = new ApiListParam();
        param.setOrderBy(QueryBase.SortInfo.parse(orderBy));
        param.setStartAt(startAt);
        param.setSortInfo(QueryBase.SortInfo.parse(orderBy));
        param.setEndAt(endAt);
        param.setType(type);
        param.setStep(step);
        if (user.isRoot()) {
            param.setSkip(safeSkip);
            param.setLimit(safeLimit);
            return success(apiMetricsRawMergeService.apiOverviewList(param));
        }
        if (objectAccessGuard == null) {
            throw new BizException("NotAuthorized");
        }
        java.util.Set<String> visible = objectAccessGuard.findAllVisibleApiIdentifiers(user);
        if (visible.isEmpty()) {
            return success(Page.empty());
        }
        param.setSkip(0);
        param.setLimit(Integer.MAX_VALUE);
        Page<ApiItem> all = apiMetricsRawMergeService.apiOverviewList(param);
        List<ApiItem> filtered = (all == null || all.getItems() == null) ? List.of() : all.getItems().stream()
                .filter(item -> item != null && objectAccessGuard.matchesVisibleApi(item.getApiId(), item.getApiPath(), visible))
                .toList();
        return success(Page.page(filtered.stream().skip(safeSkip).limit(safeLimit).toList(), filtered.size()));
    }

    /**
     * Api Overview Detail
     */
    @Operation(summary = "Api Overview Detail")
    @GetMapping("/api/detail")
    public ResponseMessage<ApiDetail> apiOverviewDetail(@RequestParam(required = true) String apiId,
                                                        @RequestParam(required = false) Long startAt,
                                                        @RequestParam(required = false) Long endAt,
                                                        @RequestParam(required = false, name = "type") String type,
                                                        @RequestParam(required = false, name = "step") Long step) {
        UserDetail user = requireApiMonitorAccess(false);
        if (!user.isRoot()) {
            if (objectAccessGuard == null) {
                throw new BizException("NotAuthorized");
            }
            objectAccessGuard.requireApiMonitorView(user, apiId);
        }
        ApiDetailParam param = new ApiDetailParam();
        param.setReqPath(apiId);
        param.setStartAt(startAt);
        param.setEndAt(endAt);
        param.setType(type);
        param.setStep(step);
        return success(apiMetricsChartQuery.apiOverviewDetail(param));
    }

    /**
     * Distribution of API performance across servers
     */
    @Operation(summary = "Distribution of API performance across servers")
    @GetMapping("/api/server")
    public ResponseMessage<List<ApiOfEachServer>> apiOfEachServer(@RequestParam(required = true) String apiId,
                                                                  @RequestParam(required = false) Long startAt,
                                                                  @RequestParam(required = false) Long endAt,
                                                                  @RequestParam(required = false, name = "type") String type,
                                                                  @RequestParam(required = false, name = "step") Long step) {
        UserDetail user = requireApiMonitorAccess(false);
        if (!user.isRoot()) {
            if (objectAccessGuard == null) {
                throw new BizException("NotAuthorized");
            }
            objectAccessGuard.requireApiMonitorView(user, apiId);
        }
        ApiWithServerDetail param = new ApiWithServerDetail();
        param.setReqPath(apiId);
        param.setStartAt(startAt);
        param.setEndAt(endAt);
        param.setType(type);
        param.setStep(step);
        return success(apiMetricsChartQuery.apiOfEachServer(param));
    }

    /**
     * Throughput and latency trends
     */
    @Operation(summary = "Throughput and latency trends")
    @GetMapping("/api/chart")
    public ResponseMessage<ChartAndDelayOfApi> delayOfApi(@RequestParam(required = true) String apiId,
                                                          @RequestParam(required = false) Long startAt,
                                                          @RequestParam(required = false) Long endAt,
                                                          @RequestParam(required = false, name = "type") String type,
                                                          @RequestParam(required = false, name = "step") Long step) {
        UserDetail user = requireApiMonitorAccess(false);
        if (!user.isRoot()) {
            if (objectAccessGuard == null) {
                throw new BizException("NotAuthorized");
            }
            objectAccessGuard.requireApiMonitorView(user, apiId);
        }
        ApiChart param = new ApiChart();
        param.setReqPath(apiId);
        param.setStartAt(startAt);
        param.setEndAt(endAt);
        param.setType(type);
        param.setStep(step);
        return success(apiMetricsChartQuery.delayOfApi(param));
    }
}
