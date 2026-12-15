package com.tapdata.tm.monitor.controller;

import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.permissions.service.ModuleAccess;
import com.tapdata.tm.permissions.service.ObjectAccessGuard;
import org.apache.commons.lang3.StringUtils;
import com.tapdata.tm.monitor.constant.BatchServiceEnum;
import com.tapdata.tm.monitor.dto.BatchRequestDto;
import com.tapdata.tm.monitor.dto.TableSyncStaticDto;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import com.tapdata.tm.monitor.param.AggregateMeasurementParam;
import com.tapdata.tm.monitor.param.MeasurementQueryParam;
import com.tapdata.tm.monitor.param.SyncStatusStatisticsParam;
import com.tapdata.tm.monitor.service.BatchService;
import com.tapdata.tm.monitor.service.MeasurementServiceV2;
import com.tapdata.tm.monitor.vo.SyncStatusStatisticsVo;
import com.tapdata.tm.monitor.vo.TableSyncStaticVo;
import com.tapdata.tm.utils.WebUtils;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.tags.Tag;
import io.tapdata.common.sample.request.BulkRequest;
import io.tapdata.common.sample.request.SampleRequest;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import jakarta.servlet.http.HttpServletRequest;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;

@RestController
@RequestMapping({"/api/measurement","/api/AgentMeasurementV2"})
@Slf4j
@Tag(name = "可观测性")
@Setter(onMethod_ = {@Autowired})
public class MeasureController extends BaseController {
    static final String UNBOUND_ENGINE_PLACEHOLDER = "__TAPDATA_UNASSIGNED_ENGINE__";
    private static final String NOT_AUTHORIZED = "NotAuthorized";

    private MeasurementServiceV2 measurementServiceV2;
    private BatchService batchService;
    private ObjectAccessGuard objectAccessGuard;
    private ModuleAccess moduleAccess;

    private void requireMeasurementQueryAccess(UserDetail user, MeasurementQueryParam param) {
        if (user == null) {
            throw new BizException(NOT_AUTHORIZED);
        }
        if (user.isRoot()) {
            return;
        }
        if (param == null || param.getSamples() == null || param.getSamples().isEmpty()) {
            requireOverviewOrClusterView(user);
            return;
        }
        Set<String> authorizedTaskIds = new HashSet<>();
        Set<String> pendingEngineIds = new HashSet<>();
        List<Runnable> blankEngineSanitizers = new ArrayList<>();
        for (MeasurementQueryParam.MeasurementQuerySample sample : param.getSamples().values()) {
            Map<String, String> tags = sample == null ? null : sample.getTags();
            if (tags == null || tags.isEmpty()) {
                requireOverviewOrClusterView(user);
                continue;
            }
            String taskId = tags.get("taskId");
            String engineId = tags.get("engineId");
            boolean checked = false;
            if (StringUtils.isNotBlank(taskId)) {
                requireTaskView(user, taskId);
                authorizedTaskIds.add(taskId);
                checked = true;
            }
            if (StringUtils.isNotBlank(engineId)) {
                pendingEngineIds.add(engineId);
                checked = true;
            }
            if (!checked && isBlankEngineTags(tags)) {
                blankEngineSanitizers.add(() -> sanitizeQuerySampleBlankEngine(sample));
                checked = true;
            }
            if (!checked) {
                requireOverviewOrClusterView(user);
            }
        }
        requireEngineMetricsAccess(user, pendingEngineIds, blankEngineSanitizers, authorizedTaskIds);
    }

    private void requireBatchRequestAccess(UserDetail user, BatchRequestDto batchRequestDto) {
        if (batchRequestDto == null || batchRequestDto.isEmpty()) {
            requireOverviewOrClusterView(user);
            return;
        }
        Set<String> authorizedTaskIds = new HashSet<>();
        Set<String> pendingEngineIds = new HashSet<>();
        List<Runnable> blankEngineSanitizers = new ArrayList<>();
        for (Object entry : batchRequestDto.values()) {
            requireBatchEntryAccess(user, entry, authorizedTaskIds, pendingEngineIds, blankEngineSanitizers);
        }
        requireEngineMetricsAccess(user, pendingEngineIds, blankEngineSanitizers, authorizedTaskIds);
    }

    private void requireBatchEntryAccess(UserDetail user, Object entry,
                                         Set<String> authorizedTaskIds,
                                         Set<String> pendingEngineIds,
                                         List<Runnable> blankEngineSanitizers) {
        if (entry instanceof Map<?, ?> entryMap && entryMap.get("uri") instanceof String uri && StringUtils.isNotBlank(uri)) {
            Object param = entryMap.get("param");
            BatchServiceEnum serviceEnum = BatchServiceEnum.getEnumByServiceAndMethod(uri);
            if (serviceEnum != null) {
                requireBatchServiceAccess(user, serviceEnum, param, authorizedTaskIds, pendingEngineIds, blankEngineSanitizers);
                return;
            }
        }
        java.util.concurrent.atomic.AtomicBoolean checkedAny = new java.util.concurrent.atomic.AtomicBoolean(false);
        requireBatchAccess(user, entry, checkedAny, authorizedTaskIds, pendingEngineIds);
        if (!checkedAny.get()) {
            requireOverviewOrClusterView(user);
        }
    }

    private void requireBatchServiceAccess(UserDetail user, BatchServiceEnum serviceEnum, Object param,
                                           Set<String> authorizedTaskIds,
                                           Set<String> pendingEngineIds,
                                           List<Runnable> blankEngineSanitizers) {
        switch (serviceEnum) {
            case TASK_AUTO_INSPECT_RESULTS_TOTAL, TASK_AUTO_INSPECT_RESULTS_GROUP_BY_TABLE -> {
                String taskId = extractStringField(param, "id", "taskId", "dataFlowId");
                requireTaskView(user, taskId);
                authorizedTaskIds.add(taskId);
            }
            case TASKCONSOLE, TASK_MONITORING_LOG_QUERY, TASK_MONITORING_LOG_COUNT,
                    TASK_ALARM_LIST, TASK_RELATION, TASK_RECORD, TABLE_SYNC_STATUS_STATISTICS -> {
                String taskId = extractStringField(param, "taskId", "dataFlowId");
                requireTaskView(user, taskId);
                authorizedTaskIds.add(taskId);
            }
            case MEASUREMENTQUERY -> requireBatchMeasurementAccess(
                    user, param, authorizedTaskIds, pendingEngineIds, blankEngineSanitizers);
            default -> throw new BizException(NOT_AUTHORIZED);
        }
    }

    private void requireBatchMeasurementAccess(UserDetail user, Object param,
                                               Set<String> authorizedTaskIds,
                                               Set<String> pendingEngineIds,
                                               List<Runnable> blankEngineSanitizers) {
        if (param instanceof Map<?, ?> paramMap && paramMap.get("samples") instanceof Map<?, ?> samplesMap && !samplesMap.isEmpty()) {
            for (Map.Entry<?, ?> sampleEntry : samplesMap.entrySet()) {
                Object sample = sampleEntry.getValue();
                java.util.concurrent.atomic.AtomicBoolean sampleChecked = new java.util.concurrent.atomic.AtomicBoolean(false);
                requireBatchAccess(user, sample, sampleChecked, authorizedTaskIds, pendingEngineIds);
                if (!sampleChecked.get()) {
                    if (sample instanceof Map<?, ?> sampleMap && isBlankEngineSampleMap(sampleMap)) {
                        Object sampleKey = sampleEntry.getKey();
                        blankEngineSanitizers.add(() -> sanitizeBatchSampleBlankEngine(samplesMap, sampleKey, sampleMap));
                    } else {
                        requireOverviewOrClusterView(user);
                    }
                }
            }
            return;
        }
        java.util.concurrent.atomic.AtomicBoolean checkedAny = new java.util.concurrent.atomic.AtomicBoolean(false);
        requireBatchAccess(user, param, checkedAny, authorizedTaskIds, pendingEngineIds);
        if (!checkedAny.get()) {
            requireOverviewOrClusterView(user);
        }
    }

    private String extractStringField(Object param, String... keys) {
        if (!(param instanceof Map<?, ?> map)) {
            return null;
        }
        for (String key : keys) {
            Object val = map.get(key);
            if (val instanceof String s && StringUtils.isNotBlank(s)) {
                return s;
            }
        }
        return null;
    }

    private void requireBatchAccess(UserDetail user, Object node,
                                    java.util.concurrent.atomic.AtomicBoolean checkedAny,
                                    Set<String> authorizedTaskIds,
                                    Set<String> pendingEngineIds) {
        if (node instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                String key = String.valueOf(entry.getKey());
                Object val = entry.getValue();
                if (("taskId".equals(key) || "dataFlowId".equals(key)) && val instanceof String s && StringUtils.isNotBlank(s)) {
                    requireTaskView(user, s);
                    authorizedTaskIds.add(s);
                    checkedAny.set(true);
                } else if ("engineId".equals(key) && val instanceof String s && StringUtils.isNotBlank(s)) {
                    pendingEngineIds.add(s);
                    checkedAny.set(true);
                } else if ("connectionId".equals(key) && val instanceof String s && StringUtils.isNotBlank(s)) {
                    if (objectAccessGuard == null) {
                        throw new BizException(NOT_AUTHORIZED);
                    }
                    objectAccessGuard.requireConnectionView(user, s);
                    checkedAny.set(true);
                } else {
                    requireBatchAccess(user, val, checkedAny, authorizedTaskIds, pendingEngineIds);
                }
            }
        } else if (node instanceof Collection<?> col) {
            for (Object item : col) {
                requireBatchAccess(user, item, checkedAny, authorizedTaskIds, pendingEngineIds);
            }
        }
    }

    private void requireEngineMetricsAccess(UserDetail user,
                                            Collection<String> pendingEngineIds,
                                            Collection<Runnable> blankEngineSanitizers,
                                            Collection<String> authorizedTaskIds) {
        if (CollectionUtils.isEmpty(pendingEngineIds) && CollectionUtils.isEmpty(blankEngineSanitizers)) {
            return;
        }
        if (hasOverviewOrClusterView(user)) {
            return;
        }
        for (String engineId : pendingEngineIds) {
            if (objectAccessGuard == null
                    || !objectAccessGuard.canViewEngineViaTasks(user, engineId, authorizedTaskIds)) {
                throw new BizException(NOT_AUTHORIZED);
            }
        }
        if (CollectionUtils.isNotEmpty(blankEngineSanitizers)) {
            if (CollectionUtils.isEmpty(authorizedTaskIds)) {
                throw new BizException(NOT_AUTHORIZED);
            }
            blankEngineSanitizers.forEach(Runnable::run);
        }
    }

    private static boolean isBlankEngineTags(Map<?, ?> tags) {
        if (tags == null || !"engine".equals(tags.get("type"))) {
            return false;
        }
        Object engineId = tags.get("engineId");
        return engineId == null || (engineId instanceof String s && StringUtils.isBlank(s));
    }

    private static boolean isBlankEngineSampleMap(Map<?, ?> sampleMap) {
        Object tagsObj = sampleMap.get("tags");
        return tagsObj instanceof Map<?, ?> tags && isBlankEngineTags(tags);
    }

    private static void sanitizeQuerySampleBlankEngine(MeasurementQueryParam.MeasurementQuerySample sample) {
        if (sample == null) {
            return;
        }
        Map<String, String> tags = sample.getTags();
        Map<String, String> copy = tags == null ? new HashMap<>() : new HashMap<>(tags);
        copy.put("engineId", UNBOUND_ENGINE_PLACEHOLDER);
        sample.setTags(copy);
    }

    @SuppressWarnings("unchecked")
    private static void sanitizeBatchSampleBlankEngine(Map<?, ?> samplesMap, Object sampleKey, Map<?, ?> sampleMap) {
        Object tagsObj = sampleMap.get("tags");
        if (!(tagsObj instanceof Map<?, ?> tags)) {
            return;
        }
        try {
            ((Map<Object, Object>) tags).put("engineId", UNBOUND_ENGINE_PLACEHOLDER);
        } catch (UnsupportedOperationException ex) {
            Map<Object, Object> tagsCopy = new HashMap<>(tags);
            tagsCopy.put("engineId", UNBOUND_ENGINE_PLACEHOLDER);
            try {
                ((Map<Object, Object>) sampleMap).put("tags", tagsCopy);
            } catch (UnsupportedOperationException outerEx) {
                Map<Object, Object> sampleCopy = new HashMap<>(sampleMap);
                sampleCopy.put("tags", tagsCopy);
                ((Map<Object, Object>) samplesMap).put(sampleKey, sampleCopy);
            }
        }
    }

    private boolean hasOverviewOrClusterView(UserDetail user) {
        return moduleAccess != null && moduleAccess.allowedAny(user,
                DataPermissionEnumsName.V2_DASHBOARD,
                DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT);
    }

    private void requireTaskView(UserDetail user, String taskId) {
        if (user == null) {
            throw new BizException("NotAuthorized");
        }
        if (user.isRoot()) {
            return;
        }
        if (objectAccessGuard == null || StringUtils.isBlank(taskId)) {
            throw new BizException("NotAuthorized");
        }
        objectAccessGuard.requireTaskView(user, taskId);
    }

    private void requireOverviewOrClusterView(UserDetail user) {
        if (moduleAccess == null) {
            throw new BizException("NotAuthorized");
        }
        moduleAccess.requireAny(user,
                DataPermissionEnumsName.V2_DASHBOARD,
                DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT);
    }

    @PostMapping("points/v2")
    public ResponseMessage<Void> pointsV2(@RequestBody BulkRequest bulkRequest) {
//        log.info("MeasureController-- {}", JsonUtil.toJson(bulkRequest));
        List<SampleRequest> samples = bulkRequest.getSamples();
        //List statistics = bulkRequest.getStatistics();
        if (CollectionUtils.isNotEmpty(samples)) {
            measurementServiceV2.addAgentMeasurement(samples);
        }
        return success();
    }

    @PostMapping("points/aggregate")
    public ResponseMessage<Void> pointsAggregate(@RequestBody AggregateMeasurementParam aggregateMeasurementParam) {
        measurementServiceV2.aggregateMeasurement(aggregateMeasurementParam);
        return success();
    }

    @PostMapping("query/v2")
    public ResponseMessage<Object> queryV2(@RequestBody MeasurementQueryParam measurementQueryParam,
                                           @RequestParam(value = "taskCounterRecovery", required = false) Boolean taskCounterRecovery) {
        requireMeasurementQueryAccess(getLoginUser(), measurementQueryParam);
        Object data = Boolean.TRUE.equals(taskCounterRecovery)
                ? measurementServiceV2.getSamples(measurementQueryParam, true)
                : measurementServiceV2.getSamples(measurementQueryParam);
        return success(data);
    }

    @Operation(summary = "可观测性并行请求接口", description = "一个接口返回任务事件统计、任务日志和校验数据")
    @PostMapping("/batch")
    public ResponseMessage<Map<String, Object>> batch(@Parameter(description = "多个请求的参数集合", required = true,
                                                         content = @Content(schema = @Schema(implementation = BatchRequestDto.class)))
                                                 @RequestBody BatchRequestDto batchRequestDto,
                                                      HttpServletRequest request) throws ExecutionException, InterruptedException {
        UserDetail user = getLoginUser();
        if (user == null) {
            throw new BizException("NotAuthorized");
        }
        if (!user.isRoot()) {
            requireBatchRequestAccess(user, batchRequestDto);
        }
        Locale locale = WebUtils.getLocale(request);
        Map<String, Object> data = batchService.batch(batchRequestDto, locale);
        return success(data);
    }

    @Operation(summary = "全量信息接口")
    @GetMapping("/full_statistics")
    public ResponseMessage<Page<TableSyncStaticVo>> querySyncStatic (@RequestParam String taskRecordId,
                                                                     @RequestParam(required = false) String tableName,
                                                                     @RequestParam(required = false) Boolean skipErrorTable,
                                                                     @RequestParam(defaultValue = "1") Integer page,
                                                                     @RequestParam(defaultValue = "20") Integer size) {
        UserDetail userDetail = getLoginUser();
        if (userDetail == null) {
            throw new BizException("NotAuthorized");
        }
        if (!userDetail.isRoot()) {
            if (objectAccessGuard == null) {
                throw new BizException("NotAuthorized");
            }
            if (!objectAccessGuard.requireTaskViewByRecordId(userDetail, taskRecordId)) {
                return success(new Page<>(0, java.util.Collections.emptyList()));
            }
        }
        boolean wasFreeAuth = userDetail.isFreeAuth();
        userDetail.setFreeAuth();
        try {
            return success(measurementServiceV2.querySyncStatic(new TableSyncStaticDto(taskRecordId, page, size, tableName, skipErrorTable), userDetail));
        } finally {
            if (!wasFreeAuth) {
                userDetail.setAuth();
            }
        }
    }

    @Operation(summary = "表同步状态统计")
    @GetMapping("/table_sync_status_statistics")
    public ResponseMessage<List<SyncStatusStatisticsVo>> queryTableSyncStatusStatistics(
			@RequestParam String taskId,
			@RequestParam String taskRecordId
		) {
			requireTaskView(getLoginUser(), taskId);
			return success(measurementServiceV2.queryTableSyncStatusStatistics(new SyncStatusStatisticsParam(taskId, taskRecordId)));
		}


    @Operation(summary = "任务分钟级延迟查询")
    @GetMapping()
    public ResponseMessage<MeasurementEntity> findLastMinuteByTaskId(@RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);

        Where where = filter.getWhere();
        String taskId = where.get("taskId").toString();
        requireTaskView(getLoginUser(), taskId);
        return success(measurementServiceV2.findLastMinuteByTaskId(taskId));
    }
}
