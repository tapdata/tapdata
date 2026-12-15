package com.tapdata.tm.permissions.service;

import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.module.dto.ModulesDto;
import com.tapdata.tm.module.dto.PathSetting;
import com.tapdata.tm.module.entity.Path;
import com.tapdata.tm.modules.service.ModulesService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.utils.MongoUtils;
import com.tapdata.tm.v2.api.monitor.utils.ApiPathUtil;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.bson.types.ObjectId;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Component;
import org.springframework.web.context.request.RequestAttributes;
import org.springframework.web.context.request.RequestContextHolder;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 统一对象级查看权限校验与节点全量任务计数辅助组件（TAP-13390）。
 */
@Component
public class ObjectAccessGuard {
    private static final String NOT_AUTHORIZED = "NotAuthorized";

    private ModuleAccess moduleAccess;
    private SettingsService settingsService;
    private TaskService taskService;
    private DataSourceService dataSourceService;
    private ModulesService modulesService;

    @Autowired(required = false)
    public void setModuleAccess(ModuleAccess moduleAccess) {
        this.moduleAccess = moduleAccess;
    }

    @Autowired(required = false)
    public void setSettingsService(SettingsService settingsService) {
        this.settingsService = settingsService;
    }

    @Autowired(required = false)
    @Lazy
    public void setTaskService(TaskService taskService) {
        this.taskService = taskService;
    }

    @Autowired(required = false)
    @Lazy
    public void setDataSourceService(DataSourceService dataSourceService) {
        this.dataSourceService = dataSourceService;
    }

    @Autowired(required = false)
    @Lazy
    public void setModulesService(ModulesService modulesService) {
        this.modulesService = modulesService;
    }

    public boolean isCloud() {
        return settingsService != null && settingsService.isCloud();
    }

    public void requireTaskView(UserDetail user, String taskId) {
        if (user == null) {
            throw new BizException(NOT_AUTHORIZED);
        }
        if (user.isRoot() || StringUtils.isBlank(taskId)) {
            return;
        }
        ObjectId objectId = MongoUtils.toObjectId(taskId);
        if (objectId == null || taskService == null) {
            throw new BizException(NOT_AUTHORIZED);
        }
        Field field = new Field();
        field.put("syncType", 1);
        field.put("user_id", 1);
        field.put("customId", 1);
        field.put("permissions", 1);
        field.put("shareCache", 1);
        java.util.function.Supplier<TaskDto> taskSupplier = taskService.dataPermissionFindById(objectId, field);
        TaskDto task = taskSupplier == null ? null : taskSupplier.get();
        if (task == null) {
            return;
        }
        if (!sameCustomer(user, task.getCustomId())) {
            throw new BizException(NOT_AUTHORIZED);
        }
        DataPermissionMenuEnums menu = resolveTaskMenu(task);
        if (menu == null) {
            if (!Objects.equals(user.getUserId(), task.getUserId())) {
                throw new BizException(NOT_AUTHORIZED);
            }
            return;
        }
        Boolean allowed = runWithoutFreeAuth(user, () -> DataPermissionHelper.checkOfQuery(
                user,
                DataPermissionDataTypeEnums.Task,
                DataPermissionActionEnums.View,
                taskSupplier,
                dto -> menu,
                () -> Boolean.TRUE,
                () -> Boolean.FALSE
        ));
        if (!Boolean.TRUE.equals(allowed)) {
            throw new BizException(NOT_AUTHORIZED);
        }
    }

    public void requireTasksView(UserDetail user, Collection<String> taskIds) {
        if (user == null) {
            throw new BizException(NOT_AUTHORIZED);
        }
        if (user.isRoot() || CollectionUtils.isEmpty(taskIds)) {
            return;
        }
        for (String taskId : taskIds) {
            if (StringUtils.isNotBlank(taskId)) {
                requireTaskView(user, taskId);
            }
        }
    }

    public Set<ObjectId> filterVisibleTaskIds(UserDetail user, List<TaskDto> tasks) {
        if (CollectionUtils.isEmpty(tasks)) {
            return Collections.emptySet();
        }
        if (user == null) {
            return Collections.emptySet();
        }
        if (user.isRoot()) {
            return tasks.stream().map(TaskDto::getId).filter(Objects::nonNull).collect(Collectors.toSet());
        }
        if (taskService == null) {
            return Collections.emptySet();
        }
        Map<DataPermissionMenuEnums, List<ObjectId>> grouped = new HashMap<>();
        List<TaskDto> unknownMenuTasks = new ArrayList<>();
        for (TaskDto task : tasks) {
            if (task == null || task.getId() == null) {
                continue;
            }
            DataPermissionMenuEnums menu = resolveTaskMenu(task);
            if (menu == null) {
                unknownMenuTasks.add(task);
            } else {
                grouped.computeIfAbsent(menu, k -> new ArrayList<>()).add(task.getId());
            }
        }
        Set<ObjectId> visible = new HashSet<>();
        runWithoutFreeAuth(user, () -> {
            for (Map.Entry<DataPermissionMenuEnums, List<ObjectId>> entry : grouped.entrySet()) {
                Query q = Query.query(Criteria.where("_id").in(entry.getValue()));
                q.fields().include("_id");
                List<TaskDto> found = entry.getKey().checkAndSetFilter(
                        user,
                        DataPermissionActionEnums.View,
                        () -> taskService.findAllDto(q, user)
                );
                if (CollectionUtils.isNotEmpty(found)) {
                    found.stream().map(TaskDto::getId).filter(Objects::nonNull).forEach(visible::add);
                }
            }
            return visible;
        });
        for (TaskDto task : unknownMenuTasks) {
            if (sameCustomer(user, task.getCustomId()) && Objects.equals(user.getUserId(), task.getUserId())) {
                visible.add(task.getId());
            }
        }
        return visible;
    }

    /**
     * 按 taskRecordId 定位任务并校验查看权限（兼容 owner 与角色共享 View 权用户）。
     * 若 taskRecordId 对应任务不存在则返回 false，由调用方按空结果处理；无权则抛 NotAuthorized。
     */
    public boolean requireTaskViewByRecordId(UserDetail user, String taskRecordId) {
        if (user == null) {
            throw new BizException(NOT_AUTHORIZED);
        }
        if (user.isRoot() || StringUtils.isBlank(taskRecordId)) {
            return true;
        }
        if (taskService == null) {
            throw new BizException(NOT_AUTHORIZED);
        }
        Query q = Query.query(Criteria.where("taskRecordId").is(taskRecordId));
        q.fields().include("_id");
        TaskDto task = taskService.findOne(q);
        if (task == null || task.getId() == null) {
            return false;
        }
        requireTaskView(user, task.getId().toHexString());
        return true;
    }

    /**
     * 校验指定 engineId 是否绑定在同一请求中已通过 View 鉴权的任一未删除任务上，
     * 供任务监控页对无 Dashboard/集群菜单权的最小权限角色放行绑定引擎指标。
     */
    public boolean canViewEngineViaTasks(UserDetail user, String engineId, Collection<String> authorizedTaskIds) {
        if (user == null || StringUtils.isBlank(engineId) || CollectionUtils.isEmpty(authorizedTaskIds) || taskService == null) {
            return false;
        }
        if (user.isRoot()) {
            return true;
        }
        List<ObjectId> taskObjectIds = authorizedTaskIds.stream()
                .filter(StringUtils::isNotBlank)
                .map(MongoUtils::toObjectId)
                .filter(Objects::nonNull)
                .distinct()
                .collect(Collectors.toList());
        if (taskObjectIds.isEmpty()) {
            return false;
        }
        Criteria criteria = Criteria.where("_id").in(taskObjectIds)
                .and("agentId").is(engineId)
                .and("is_deleted").ne(true);
        return taskService.count(Query.query(criteria)) > 0;
    }

    public void requireConnectionView(UserDetail user, String connectionId) {
        if (user == null) {
            throw new BizException(NOT_AUTHORIZED);
        }
        if (user.isRoot() || StringUtils.isBlank(connectionId)) {
            return;
        }
        ObjectId objectId = MongoUtils.toObjectId(connectionId);
        if (objectId == null || dataSourceService == null) {
            throw new BizException(NOT_AUTHORIZED);
        }
        DataSourceConnectionDto exists = dataSourceService.findById(objectId, "userId", "customId");
        if (exists == null) {
            return;
        }
        Query q = Query.query(Criteria.where("_id").is(objectId));
        q.fields().include("_id");
        List<DataSourceConnectionDto> found = runWithoutFreeAuth(user, () -> DataPermissionMenuEnums.Connections.checkAndSetFilter(
                user,
                DataPermissionActionEnums.View,
                () -> dataSourceService.findAllDto(q, user)
        ));
        if (CollectionUtils.isEmpty(found)) {
            throw new BizException(NOT_AUTHORIZED);
        }
    }

    public void requireModuleView(UserDetail user, String moduleId) {
        if (user == null) {
            throw new BizException(NOT_AUTHORIZED);
        }
        if (user.isRoot() || StringUtils.isBlank(moduleId)) {
            return;
        }
        ObjectId objectId = MongoUtils.toObjectId(moduleId);
        if (objectId == null || modulesService == null) {
            throw new BizException(NOT_AUTHORIZED);
        }
        ModulesDto exists = modulesService.findById(objectId);
        if (exists == null) {
            return;
        }
        if (!canViewModuleIds(user, List.of(moduleId)).contains(moduleId)) {
            throw new BizException(NOT_AUTHORIZED);
        }
    }

    public Set<String> canViewModuleIds(UserDetail user, Collection<String> moduleIds) {
        if (user == null || CollectionUtils.isEmpty(moduleIds)) {
            return Collections.emptySet();
        }
        if (user.isRoot()) {
            return moduleIds.stream().filter(StringUtils::isNotBlank).collect(Collectors.toSet());
        }
        if (modulesService == null) {
            return Collections.emptySet();
        }
        List<ObjectId> objectIds = moduleIds.stream()
                .filter(StringUtils::isNotBlank)
                .map(MongoUtils::toObjectId)
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
        if (objectIds.isEmpty()) {
            return Collections.emptySet();
        }
        Query q = Query.query(Criteria.where("_id").in(objectIds));
        q.fields().include("_id");
        List<ModulesDto> visible = runWithoutFreeAuth(user, () -> DataPermissionMenuEnums.Modules.checkAndSetFilter(
                user,
                DataPermissionActionEnums.View,
                () -> modulesService.findAllDto(q, user)
        ));
        if (CollectionUtils.isEmpty(visible)) {
            return Collections.emptySet();
        }
        return visible.stream()
                .map(ModulesDto::getId)
                .filter(Objects::nonNull)
                .map(ObjectId::toHexString)
                .collect(Collectors.toSet());
    }

    public List<String> findAllVisibleModuleIds(UserDetail user) {
        if (user == null || modulesService == null) {
            return Collections.emptyList();
        }
        Query q = Query.query(Criteria.where("is_deleted").ne(true));
        q.fields().include("_id");
        List<ModulesDto> visible = runWithoutFreeAuth(user, () -> DataPermissionMenuEnums.Modules.checkAndSetFilter(
                user,
                DataPermissionActionEnums.View,
                () -> modulesService.findAllDto(q, user)
        ));
        if (CollectionUtils.isEmpty(visible)) {
            return Collections.emptyList();
        }
        return visible.stream()
                .map(ModulesDto::getId)
                .filter(Objects::nonNull)
                .map(ObjectId::toHexString)
                .collect(Collectors.toList());
    }

    public Set<String> findAllVisibleApiIdentifiers(UserDetail user) {
        if (user == null || modulesService == null) {
            return Collections.emptySet();
        }
        Query q = Query.query(Criteria.where("is_deleted").ne(true));
        q.fields().include("_id", "path", "basePath", "prefix", "apiVersion", "paths", "pathSetting");
        List<ModulesDto> visible = runWithoutFreeAuth(user, () -> DataPermissionMenuEnums.Modules.checkAndSetFilter(
                user,
                DataPermissionActionEnums.View,
                () -> modulesService.findAllDto(q, user)
        ));
        if (CollectionUtils.isEmpty(visible)) {
            return Collections.emptySet();
        }
        Set<String> identifiers = new HashSet<>();
        for (ModulesDto dto : visible) {
            collectApiIdentifiers(dto, identifiers);
        }
        return identifiers;
    }

    public void requireApiMonitorView(UserDetail user, String apiIdOrPath) {
        if (user == null) {
            throw new BizException(NOT_AUTHORIZED);
        }
        if (user.isRoot() || StringUtils.isBlank(apiIdOrPath)) {
            return;
        }
        if (modulesService == null) {
            throw new BizException(NOT_AUTHORIZED);
        }
        ObjectId oid = MongoUtils.toObjectId(apiIdOrPath);
        if (oid != null) {
            requireModuleView(user, apiIdOrPath);
            return;
        }
        String normalized = normalizeApiPath(apiIdOrPath);
        Set<String> visible = findAllVisibleApiIdentifiers(user);
        if (visible.contains(apiIdOrPath) || (normalized != null && visible.contains(normalized))) {
            return;
        }
        throw new BizException(NOT_AUTHORIZED);
    }

    public boolean matchesVisibleApi(String apiId, String apiPath, Set<String> visibleIdentifiers) {
        if (CollectionUtils.isEmpty(visibleIdentifiers)) {
            return false;
        }
        if (StringUtils.isNotBlank(apiId) && visibleIdentifiers.contains(apiId)) {
            return true;
        }
        if (StringUtils.isNotBlank(apiPath)) {
            if (visibleIdentifiers.contains(apiPath)) {
                return true;
            }
            String normalized = normalizeApiPath(apiPath);
            return normalized != null && visibleIdentifiers.contains(normalized);
        }
        return false;
    }

    private static void collectApiIdentifiers(ModulesDto dto, Set<String> out) {
        if (dto == null) {
            return;
        }
        if (dto.getId() != null) {
            out.add(dto.getId().toHexString());
        }
        addNormalizedPath(dto.getPath(), out);
        addNormalizedPath(dto.getBasePath(), out);
        if (CollectionUtils.isNotEmpty(dto.getPaths())) {
            for (Path path : dto.getPaths()) {
                if (path != null) {
                    addNormalizedPath(path.getPath(), out);
                }
            }
        }
        if (StringUtils.isNotBlank(dto.getBasePath())
                || StringUtils.isNotBlank(dto.getPrefix())
                || StringUtils.isNotBlank(dto.getApiVersion())) {
            addNormalizedPath(ApiPathUtil.apiPath(dto.getApiVersion(), dto.getBasePath(), dto.getPrefix(), null), out);
            Set<String> pathEnds = collectApiPathEnds(dto.getPathSetting());
            for (String pathEnd : pathEnds) {
                addNormalizedPath(ApiPathUtil.apiPath(dto.getApiVersion(), dto.getBasePath(), dto.getPrefix(), pathEnd), out);
            }
        }
    }

    private static Set<String> collectApiPathEnds(List<PathSetting> pathSettings) {
        Set<String> ends = new HashSet<>();
        Map<String, String> byMethod = new HashMap<>();
        if (CollectionUtils.isNotEmpty(pathSettings)) {
            for (PathSetting setting : pathSettings) {
                if (setting == null) {
                    continue;
                }
                if (StringUtils.isNotBlank(setting.getPath())) {
                    ends.add(setting.getPath());
                }
                if (setting.getMethod() != null && setting.getPath() != null) {
                    byMethod.put(setting.getMethod(), setting.getPath());
                }
            }
        }
        for (PathSetting.PathSettingType type : PathSetting.PathSettingType.values()) {
            String configured = byMethod.get(type.getMethod());
            if (configured != null) {
                ends.add(configured);
            } else {
                ends.add(type.getDefaultPath());
                ends.add(type.getMethod());
            }
        }
        return ends;
    }

    private static void addNormalizedPath(String path, Set<String> out) {
        if (StringUtils.isBlank(path)) {
            return;
        }
        out.add(path);
        String normalized = normalizeApiPath(path);
        if (normalized != null) {
            out.add(normalized);
        }
    }

    private static String normalizeApiPath(String path) {
        if (StringUtils.isBlank(path)) {
            return null;
        }
        String collapsed = path.trim().replaceAll("/+", "/");
        String stripped = stripSlashes(collapsed);
        return "/" + stripped;
    }

    private static String stripSlashes(String value) {
        int start = 0;
        int end = value.length();
        while (start < end && value.charAt(start) == '/') {
            start++;
        }
        while (end > start && value.charAt(end - 1) == '/') {
            end--;
        }
        return value.substring(start, end);
    }

    /**
     * 当任务列表按单个 agentId 查询且当前用户在 DAAS 拥有概览或集群查看权限时，
     * 返回该节点在相同 syncType / shareCache / status 条件下的全平台任务总数。
     */
    public Long countNodeTasksIfAuthorized(UserDetail user, Where where, String forcedSyncType, Boolean shareCache) {
        if (user == null || where == null || taskService == null || moduleAccess == null) {
            return null;
        }
        Object agentIdObj = where.get("agentId");
        if (!(agentIdObj instanceof String agentId) || StringUtils.isBlank(agentId)) {
            return null;
        }
        if (!moduleAccess.allDataAny(user,
                DataPermissionEnumsName.V2_DASHBOARD,
                DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT)) {
            return null;
        }
        Criteria criteria = Criteria.where("agentId").is(agentId).and("is_deleted").ne(true);
        if (StringUtils.isNotBlank(forcedSyncType)) {
            criteria.and("syncType").is(forcedSyncType);
        } else if (where.get("syncType") instanceof String syncType && StringUtils.isNotBlank(syncType)) {
            criteria.and("syncType").is(syncType);
        } else if (where.get("syncType") instanceof Map<?, ?> syncTypeMap) {
            applyMapOperator(criteria, "syncType", syncTypeMap);
        }
        if (shareCache != null) {
            if (shareCache) {
                criteria.and("shareCache").is(true);
            } else {
                criteria.and("shareCache").ne(true);
            }
        } else {
            Object shareCacheObj = where.get("shareCache");
            if (shareCacheObj instanceof Boolean shareCacheFlag) {
                if (shareCacheFlag) {
                    criteria.and("shareCache").is(true);
                } else {
                    criteria.and("shareCache").ne(true);
                }
            } else if (shareCacheObj instanceof Map<?, ?> shareCacheMap) {
                applyMapOperator(criteria, "shareCache", shareCacheMap);
            }
        }
        Object statusObj = where.get("status");
        if (statusObj instanceof String status && StringUtils.isNotBlank(status)) {
            criteria.and("status").is(status);
        } else if (statusObj instanceof Map<?, ?> statusMap) {
            applyMapOperator(criteria, "status", statusMap);
        } else {
            criteria.and("status").nin(TaskDto.STATUS_DELETE_FAILED, TaskDto.STATUS_DELETING);
        }
        return taskService.count(Query.query(criteria));
    }

    private void applyMapOperator(Criteria criteria, String field, Map<?, ?> map) {
        if (map.isEmpty()) {
            return;
        }
        Criteria fieldCriteria = criteria.and(field);
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            String op = String.valueOf(entry.getKey());
            Object val = entry.getValue();
            if ("$ne".equals(op)) {
                fieldCriteria.ne(val);
            } else if ("$in".equals(op) && val instanceof Collection<?> col) {
                fieldCriteria.in(col);
            } else if ("$nin".equals(op) && val instanceof Collection<?> col) {
                fieldCriteria.nin(col);
            } else if ("inq".equals(op) && val instanceof Collection<?> col) {
                fieldCriteria.in(col);
            }
        }
    }

    public static DataPermissionMenuEnums resolveTaskMenu(TaskDto task) {
        if (task == null) {
            return null;
        }
        if (Boolean.TRUE.equals(task.getShareCache())) {
            return DataPermissionMenuEnums.MemCacheTack;
        }
        return DataPermissionMenuEnums.ofTaskSyncType(task.getSyncType());
    }

    private static boolean sameCustomer(UserDetail user, String entityCustomId) {
        if (StringUtils.isBlank(entityCustomId) || StringUtils.isBlank(user.getCustomerId())) {
            return true;
        }
        return Objects.equals(user.getCustomerId(), entityCustomId);
    }

    /**
     * Temporarily clears request-level freeAuth and HTTP RequestAttributes so neither freeAuth nor
     * User-Agent based agent shortcuts (e.g. enterprise DataPermissionHelperImpl.isAgentReq) can bypass
     * object-level data permissions.
     */
    private static <T> T runWithoutFreeAuth(UserDetail user, java.util.function.Supplier<T> action) {
        boolean clearedFreeAuth = user != null && user.isFreeAuth();
        RequestAttributes previousAttributes = RequestContextHolder.getRequestAttributes();
        if (!clearedFreeAuth && previousAttributes == null) {
            return action.get();
        }
        if (clearedFreeAuth) {
            user.setAuth();
        }
        if (previousAttributes != null) {
            RequestContextHolder.resetRequestAttributes();
        }
        try {
            return action.get();
        } finally {
            if (previousAttributes != null) {
                RequestContextHolder.setRequestAttributes(previousAttributes);
            }
            if (clearedFreeAuth) {
                user.setFreeAuth();
            }
        }
    }
}
