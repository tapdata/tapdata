package com.tapdata.tm.task.controller;

import com.tapdata.tm.audit.Audited;

import com.tapdata.tm.audit.AuditAction;

import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.task.bean.*;
import com.tapdata.tm.task.param.ShareCdcEnsureTablesParam;
import com.tapdata.tm.task.param.TableLogCollectorParam;
import com.tapdata.tm.task.service.LogCollectorExtendService;
import com.tapdata.tm.task.service.LogCollectorService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.task.vo.LogCollectorRelateTaskVo;
import com.tapdata.tm.utils.Lists;
import com.tapdata.tm.utils.MongoUtils;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.bson.Document;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * @Author: Zed
 * @Date: 2022/2/18
 * @Description:
 */
@Tag(name = "LogCollector", description = "Task相关接口")
@RestController
@RequestMapping("/api/logcollector")
@Setter(onMethod_ = {@Autowired})
public class LogCollectorController extends BaseController {
    private LogCollectorService logCollectorService;
    private LogCollectorExtendService logCollectorExtendService;
    private TaskService taskService;
    @Autowired(required = false)
    private com.tapdata.tm.permissions.service.ObjectAccessGuard objectAccessGuard;
    @lombok.Setter(lombok.AccessLevel.NONE)
    @Autowired(required = false)
    private com.tapdata.tm.throttle.service.TaskThrottleTelemetryAndRankingService taskThrottleTelemetryAndRankingService;
    @lombok.Setter(lombok.AccessLevel.NONE)
    @Autowired(required = false)
    private com.tapdata.tm.ds.service.impl.DataSourceService dataSourceService;

    public void setTaskThrottleTelemetryAndRankingService(
            com.tapdata.tm.throttle.service.TaskThrottleTelemetryAndRankingService taskThrottleTelemetryAndRankingService) {
        this.taskThrottleTelemetryAndRankingService = taskThrottleTelemetryAndRankingService;
    }

    public void setDataSourceService(
            com.tapdata.tm.ds.service.impl.DataSourceService dataSourceService) {
        this.dataSourceService = dataSourceService;
    }

    /**
     *  查询挖掘任务列表
     * @param filterJson 可选参数名称 支持模糊查询
     * @return 挖掘任务列表
     */
    @GetMapping()
    @Operation(summary = "查询挖掘任务列表")
    public ResponseMessage<Page<LogCollectorVo>> find(
            @Parameter(in = ParameterIn.QUERY,
                    description = "Filter defining fields, where, sort, skip, and limit - must be a JSON-encoded string (`{\"where\":{\"something\":\"value\"},\"fields\":{\"something\":true|false},\"sort\": [\"name desc\"],\"page\":1,\"size\":20}`)."
            )
            @RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);
        if (filter == null) {
            filter = new Filter();
        }
        Where where = filter.getWhere();
        if (where == null) {
            where = new Where();
            filter.setWhere(where);
        }
        String taskName = (String) where.get("taskName");
        String connectionName = (String) where.get("connectionName");
        Object rawThrottleStatus = where.get("throttleStatus");
        String throttleFilterMode = rawThrottleStatus == null ? null
                : com.tapdata.tm.throttle.service.TaskThrottleTelemetryAndRankingService.normalizeThrottleStatusFilter(
                String.valueOf(rawThrottleStatus));
        if (taskThrottleTelemetryAndRankingService != null
                && !taskThrottleTelemetryAndRankingService.applyThrottleStatusWhere(where)) {
            return success(new Page<>());
        }


        if (where.get("status") == null) {
            Document statusCondition = new Document();
            statusCondition.put("$nin", Lists.of(TaskDto.STATUS_DELETE_FAILED, TaskDto.STATUS_DELETING));
            where.put("status", statusCondition);
        }

        if (where.get("is_deleted") == null) {
            Document deleteCondition = new Document();
            deleteCondition.put("$ne", true);
            where.put("is_deleted", deleteCondition);
        }
        where.put("syncType", "logCollector");

        Filter taskFilter = filter;
        Where taskWhere = where;
        UserDetail userDetail = getLoginUser();
        Page<LogCollectorVo> page = DataPermissionMenuEnums.LogCollectorTack.checkAndSetFilter(
                userDetail,
                DataPermissionActionEnums.View,
                () -> {
                    if (StringUtils.isBlank(connectionName)) {
                        if (StringUtils.isNotBlank(taskName)) {
                            taskWhere.remove("taskName");
                            taskWhere.put("name", taskName);
                        }
                        return logCollectorService.find(taskFilter, userDetail);
                    }
                    if (throttleFilterMode != null && taskThrottleTelemetryAndRankingService != null) {
                        if (dataSourceService != null) {
                            org.springframework.data.mongodb.core.query.Query nameQuery =
                                    new org.springframework.data.mongodb.core.query.Query(
                                            org.springframework.data.mongodb.core.query.Criteria.where("name")
                                                    .regex(java.util.regex.Pattern.quote(connectionName)));
                            nameQuery.fields().include("_id");
                            List<com.tapdata.tm.commons.schema.DataSourceConnectionDto> connectionDtos = dataSourceService.findAll(nameQuery);
                            List<String> connectionIds = connectionDtos == null ? List.of() : connectionDtos.stream()
                                    .filter(d -> d != null && d.getId() != null)
                                    .map(d -> d.getId().toHexString())
                                    .collect(java.util.stream.Collectors.toList());
                            if (connectionIds.isEmpty()) {
                                return new Page<>(0L, List.of());
                            }
                            taskWhere.remove("connectionName");
                            if (StringUtils.isNotBlank(taskName)) {
                                taskWhere.remove("taskName");
                                if (!taskWhere.containsKey("name")) {
                                    taskWhere.put("name", new Document("$regex", java.util.regex.Pattern.quote(taskName)));
                                }
                            }
                            Document dagNodeMatch = new Document("type", "logCollector")
                                    .append("connectionIds", new Document("$elemMatch", new Document("$in", connectionIds)));
                            taskWhere.put("dag.nodes", new Document("$elemMatch", dagNodeMatch));
                            return logCollectorService.find(taskFilter, userDetail);
                        }
                        java.util.Set<String> matchedIds = taskThrottleTelemetryAndRankingService.findTaskIdsForThrottleFilter(throttleFilterMode);
                        List<LogCollectorVo> filtered = new java.util.ArrayList<>();
                        boolean invert = "disabled".equals(throttleFilterMode);
                        final int batchSize = 1000;
                        int offset = 0;
                        long backendTotal = Long.MAX_VALUE;
                        while (offset < backendTotal) {
                            Page<LogCollectorVo> batch = logCollectorService.findByConnectionName(
                                    taskName, connectionName, userDetail, offset, batchSize, taskFilter.getSort());
                            if (batch == null || batch.getItems() == null || batch.getItems().isEmpty()) {
                                break;
                            }
                            for (LogCollectorVo vo : batch.getItems()) {
                                String id = vo == null ? null : vo.getId();
                                boolean contains = id != null && matchedIds.contains(id);
                                if (invert ? !contains : contains) {
                                    filtered.add(vo);
                                }
                            }
                            offset += batch.getItems().size();
                            backendTotal = batch.getTotal() > 0 ? batch.getTotal() : offset;
                            if (batch.getItems().size() < batchSize) {
                                break;
                            }
                        }
                        long total = filtered.size();
                        int skip = Math.max(0, taskFilter.getSkip());
                        int from = Math.min(skip, filtered.size());
                        int remaining = filtered.size() - from;
                        int limit = taskFilter.getLimit() > 0 ? taskFilter.getLimit() : remaining;
                        int to = from + Math.min(limit, remaining);
                        return new Page<>(total, filtered.subList(from, to));
                    }
                    return logCollectorService.findByConnectionName(taskName, connectionName, userDetail, taskFilter.getSkip(), taskFilter.getLimit(), taskFilter.getSort());
                }
        );
        if (page != null && objectAccessGuard != null && StringUtils.isBlank(connectionName)) {
            page.setNodeTotal(objectAccessGuard.countNodeTasksIfAuthorized(userDetail, taskWhere, "logCollector", null));
        }
        return success(page);
    }

    @PatchMapping("{id}")
    @Operation(summary = "更新挖掘任务")
    @Audited(value = AuditAction.LOG_CACHE_UPDATE, objectId = "#id")
    public ResponseMessage<Void> update(@PathVariable("id") String id, @RequestBody LogCollectorEditVo logCollectorEditVo) {
        logCollectorEditVo.setId(id);
        UserDetail userDetail = getLoginUser();
        dataPermissionCheckOfId(userDetail, id, DataPermissionActionEnums.Edit,
                () -> {
                    logCollectorService.update(logCollectorEditVo, userDetail);
                    return null;
                });
        return success();
    }

    /**
     *  查询挖掘任务详情
     * @param logCollectorId 挖掘任务id
     * @return 挖掘任务详情
     */
    @GetMapping("/detail/{id}")
    @Operation(summary = "查询挖掘任务详情")
    public ResponseMessage<LogCollectorDetailVo> findDetail(@PathVariable("id") String logCollectorId) {
        UserDetail userDetail = getLoginUser();
        return success(dataPermissionCheckOfId(userDetail, logCollectorId, DataPermissionActionEnums.View,
                () -> logCollectorService.findDetail(logCollectorId, userDetail)));
    }

    /**
     *  通过同步任务查询被用到的挖掘任务列表
     * @param taskId 任务id
     * @return 挖掘任务列表
     */
    @GetMapping("/byTaskId/{taskId}")
    @Operation(summary = "通过同步任务查询被用到的挖掘任务列表")
    public ResponseMessage<List<LogCollectorVo>> findByTaskId(@PathVariable("taskId")String taskId) {
        UserDetail userDetail = getLoginUser();
        return success(DataPermissionMenuEnums.LogCollectorTack.checkAndSetFilter(
                userDetail,
                DataPermissionActionEnums.View,
                () -> logCollectorService.findByTaskId(taskId, userDetail)
        ));
    }

    @GetMapping("/system/config")
    public ResponseMessage<LogSystemConfigDto> findSystemConfig() {
        return success(logCollectorService.findSystemConfig(getLoginUser()));
    }


    @PatchMapping("/system/config")
    @Audited(AuditAction.LOG_CACHE_UPDATE_CONFIG)
    public ResponseMessage<Void> updateSystemConfig(@RequestBody LogSystemConfigDto logSystemConfigDto) {
        logCollectorService.updateSystemConfig(logSystemConfigDto, getLoginUser());
        return success();
    }


    @GetMapping("/check/system/config")
    public ResponseMessage<Map<String, Boolean>> checkUpdateConfig() {
        Map<String, Boolean> data = new HashMap<>();
        data.put("data", logCollectorService.checkUpdateConfig(getLoginUser()));
        return  success(data);
    }

    @GetMapping("/tableNames/{taskId}")
    public ResponseMessage<Page<Map<String, String>>> findTableNames(@PathVariable("taskId") String taskId,
                                                                     @RequestParam(value = "skip", required = false, defaultValue = "0") int skip,
                                                                     @RequestParam(value = "limit", required = false, defaultValue = "20") int limit)  {
        return  success(logCollectorService.findTableNames(taskId, skip, limit, getLoginUser()));
    }

    @GetMapping("/tableNames/{taskId}/{callSubId}")
    public ResponseMessage<Page<Map<String, String>>> findTableNames(@PathVariable("taskId") String taskId,@PathVariable("callSubId") String callSubId,
                                                                     @RequestParam(value = "skip", required = false, defaultValue = "0") int skip,
                                                                     @RequestParam(value = "limit", required = false, defaultValue = "20") int limit)  {
        return  success(logCollectorService.findCallTableNames(taskId, callSubId, skip, limit, getLoginUser()));
    }

    @GetMapping("/relate_tasks")
    @Operation(summary = "共享挖掘关联的数据复制/开发任务列表")
    public ResponseMessage<Page<LogCollectorRelateTaskVo>> getRelateTasks(@RequestParam String taskId,
                                                                          @RequestParam String type,
                                                                          @RequestParam(defaultValue = "1") Integer page,
                                                                          @RequestParam(defaultValue = "20") Integer size) {
        UserDetail userDetail = getLoginUser();
        if (objectAccessGuard != null) {
            objectAccessGuard.requireTaskView(userDetail, taskId);
        } else {
            dataPermissionCheckOfId(userDetail, taskId, DataPermissionActionEnums.View, () -> Boolean.TRUE);
        }
        return success(logCollectorExtendService.getRelationTask(taskId, type, page, size));
    }



    @GetMapping("tableInfos")
    @Operation(summary = "正在挖掘的表")
    public ResponseMessage<Page<ShareCdcTableInfo>> tableInfos(@RequestParam("taskId") String taskId, @RequestParam(value = "connectionId", required = false) String connectionId,
                                                                  @RequestParam(value = "keyword", required = false) String keyword,
                                                                  @RequestParam(value = "page", defaultValue = "1") Integer page,
                                                                  @RequestParam(value = "size", defaultValue = "20") Integer size,
                                                                  @RequestParam(value = "order", defaultValue = "") String order) {
        Page<ShareCdcTableInfo> connectionInfos = logCollectorService.tableInfos(taskId, connectionId, keyword, page, size, order, getLoginUser());
        return success(connectionInfos);
    }


    @GetMapping("excludeTableInfos")
    @Operation(summary = "已停止挖掘的表")
    public ResponseMessage<Page<ShareCdcTableInfo>> excludeTableInfos(@RequestParam("taskId") String taskId, @RequestParam(value = "connectionId", required = false) String connectionId,
                                                                      @RequestParam(value = "keyword", required = false) String keyword,
                                                                      @RequestParam(value = "page", defaultValue = "1") Integer page,
                                                                      @RequestParam(value = "size", defaultValue = "20") Integer size,
                                                                      @RequestParam(value = "order", defaultValue = "") String order) {
        Page<ShareCdcTableInfo> connectionInfos = logCollectorService.excludeTableInfos(taskId, connectionId, keyword, page, size, order, getLoginUser());
        return success(connectionInfos);
    }


    @PostMapping("cancel/merge")
    @Operation(summary = "取消当前连接的合并")
    @Audited(value = AuditAction.LOG_CACHE_CANCEL_MERGE, objectId = "#taskId")
    public ResponseMessage<Void> cancelMerge(@RequestParam("taskId") String taskId, @RequestParam("connectionId") String connectionId) {

        logCollectorService.cancelMerge(taskId, connectionId, getLoginUser());

        return success();
    }

    @PostMapping("exclusionTables/{taskId}")
    @Operation(summary = "排除表挖掘")
    @Audited(value = AuditAction.LOG_CACHE_STOP_TABLES, objectId = "#taskId", summary = "'tables: ' + #params.size()")
    public ResponseMessage<Void> exclusionTables(@PathVariable("taskId") String taskId, @RequestBody List<TableLogCollectorParam> params) {
        logCollectorService.configTables(taskId, params, "exclusion",  getLoginUser());
        return success();
    }

	@PostMapping("addTables/{taskId}")
	@Operation(summary = "增加表挖掘")
	@Audited(value = AuditAction.LOG_CACHE_RESUME_TABLES, objectId = "#taskId", summary = "'tables: ' + #params.size()")
	public ResponseMessage<Void> addTables(@PathVariable("taskId") String taskId, @RequestBody List<TableLogCollectorParam> params) {
		logCollectorService.configTables(taskId, params, "add", getLoginUser());
		return success();
	}

	@PostMapping("ensureTables")
	@Operation(summary = "运行中确保同步任务新增表已纳入共享挖掘并生成 mapping")
	public ResponseMessage<Void> ensureTables(@RequestBody ShareCdcEnsureTablesParam param) {
		logCollectorService.ensureShareCdcTables(param, getLoginUser());
		return success();
	}

    @GetMapping("connectionIds/{taskId}")
    @Operation(summary = "查询挖掘任务涉及到的连接信息")
    public ResponseMessage<List<ShareCdcConnectionInfo>> connections(@PathVariable("taskId") String taskId) {
        List<ShareCdcConnectionInfo> connectionInfos = logCollectorService.getConnectionIds(taskId, getLoginUser());
        return success(connectionInfos);
    }

    @PostMapping
    @Operation(summary = "手动创建共享挖掘任务，若数据源已存在挖掘任务则合并")
    @Audited(AuditAction.LOG_CACHE_CREATE)
    public ResponseMessage<Map<String, String>> createShareCdcTask(@RequestBody TableLogCollectorParam param) {
        return success(logCollectorService.createShareCdcTask(param, getLoginUser()));
    }

    @PostMapping("/start-and-wait")
    @Operation(summary = "手动创建共享挖掘任务，若数据源已存在挖掘任务则合并")
    @Audited(AuditAction.LOG_CACHE_CREATE)
    public ResponseMessage<Map<String, String>> createShareCdcTaskAndWait(@RequestBody TableLogCollectorParam param) {
        return success(logCollectorService.createShareCdcTaskAndWait(param, getLoginUser()));
    }

    private <T> T dataPermissionCheckOfId(UserDetail userDetail, String id, DataPermissionActionEnums action,
                                          Supplier<T> supplier) {
        return DataPermissionHelper.checkOfQuery(
                userDetail,
                DataPermissionDataTypeEnums.Task,
                action,
                taskService.dataPermissionFindById(MongoUtils.toObjectId(id), new Field()),
                dto -> DataPermissionMenuEnums.LogCollectorTack,
                supplier,
                () -> dataPermissionUnAuth(action, Lists.newArrayList(action))
        );
    }

    private <T> T dataPermissionUnAuth(DataPermissionActionEnums action, List<DataPermissionActionEnums> need) {
        throw new BizException("insufficient.permissions",
                needAction(DataPermissionDataTypeEnums.Task, Lists.newArrayList(action)),
                needAction(DataPermissionDataTypeEnums.Task, need));
    }
}
