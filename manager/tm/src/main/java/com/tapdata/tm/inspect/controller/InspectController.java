package com.tapdata.tm.inspect.controller;

import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.audit.Audited;
import com.tapdata.tm.commons.inspect.CustomQueryConfig;
import com.tapdata.tm.commons.inspect.CustomQueryRequest;
import com.tapdata.tm.inspect.service.CustomQueryInspectSupport;
import com.tapdata.tm.inspect.service.CustomQueryPreviewRpc;
import org.springframework.web.context.request.RequestAttributes;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.async.DeferredResult;

import com.tapdata.tm.audit.AuditAction;

import com.alibaba.fastjson.JSON;
import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.schema.bean.PlatformInfo;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.alarm.service.AlarmReceiverAccess;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiver;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiverScope;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiverType;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.inspect.bean.Task;
import com.tapdata.tm.inspect.constant.InspectStatusEnum;
import com.tapdata.tm.inspect.dto.InspectDto;
import com.tapdata.tm.inspect.dto.InspectResultDto;
import com.tapdata.tm.inspect.service.InspectResultService;
import com.tapdata.tm.inspect.service.InspectService;
import com.tapdata.tm.inspect.service.InspectTaskService;
import com.tapdata.tm.inspect.vo.InspectRecoveryStartVerifyVo;
import com.tapdata.tm.inspect.vo.InspectTaskVo;
import com.tapdata.tm.task.param.BatchApplyListTagsParam;
import com.tapdata.tm.metadatadefinition.service.MetadataDefinitionService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.utils.Lists;
import com.tapdata.tm.utils.MongoUtils;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.tags.Tag;
import io.tapdata.modules.api.net.data.FileMeta;
import jakarta.servlet.http.HttpServletResponse;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.bson.types.ObjectId;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.web.multipart.MultipartFile;
import java.util.Date;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;


/**
 * @Date: 2021/09/14
 * @Description:
 */
@Tag(name = "Inspect", description = "校验任务相关接口")
@Slf4j
@RestController
@RequestMapping("/api/Inspects")
@Setter(onMethod_ = {@Autowired})
public class InspectController extends BaseController {
    private final InspectResultService inspectResultService;
    private InspectService inspectService;
    private CustomQueryInspectSupport customQueryInspectSupport;
    private CustomQueryPreviewRpc customQueryPreviewRpc;

    @Audited(value = AuditAction.INSPECT_TEST_QUERY, objectId = "#query.connectionId")
    @PostMapping("/custom-query/test")
    public DeferredResult<ResponseMessage<CustomQueryConfig.Snapshot>> testCustomQuery(
            @RequestBody CustomQueryRequest query) {
        UserDetail user = getLoginUser();
        customQueryInspectSupport.authorize(query, user);
        DeferredResult<ResponseMessage<CustomQueryConfig.Snapshot>> response =
                new DeferredResult<>((query.getTimeoutSeconds() + 35L) * 1000);
        customQueryPreviewRpc.testAsync(query, user.getUserId()).whenComplete((snapshot, failure) -> {
            if (failure != null) response.setErrorResult(failure);
            else response.setResult(success(snapshot));
        });
        return response;
    }
    private AlarmReceiverAccess alarmReceiverAccess;
    private InspectTaskService inspectTaskService;
    private TaskService taskService;
    private MetadataDefinitionService metadataDefinitionService;

    public InspectController(InspectResultService inspectResultService) {
        super();
        this.inspectResultService = inspectResultService;
    }

    private <T> T dataPermissionUnAuth(DataPermissionActionEnums action, List<DataPermissionActionEnums> need) {
        throw new BizException("insufficient.permissions",
                needAction(DataPermissionDataTypeEnums.INSPECT, Lists.newArrayList(action)),
                needAction(DataPermissionDataTypeEnums.INSPECT, need)
                );
    }

    private <T> T dataPermissionCheckOfMenu(UserDetail userDetail,
                                            DataPermissionActionEnums actionEnums,
                                            List<DataPermissionActionEnums> need,
                                            Supplier<T> supplier) {
        return DataPermissionHelper.check(userDetail,
                DataPermissionMenuEnums.INSPECT_TACK,
                actionEnums,
                DataPermissionDataTypeEnums.INSPECT,
                null,
                supplier,
                () -> dataPermissionUnAuth(actionEnums, need));
    }

    private <T> T dataPermissionCheckOfId(HttpServletRequest request,
                                          UserDetail userDetail,
                                          ObjectId id,
                                          DataPermissionActionEnums actionEnums,
                                          List<DataPermissionActionEnums> need,
                                          Supplier<T> supplier) {
        id = Optional.ofNullable(DataPermissionHelper.signDecode(request, id.toHexString())).map(MongoUtils::toObjectId).orElse(id);
        return DataPermissionHelper.checkOfQuery(
                userDetail,
                DataPermissionDataTypeEnums.INSPECT,
                actionEnums,
                inspectService.dataPermissionFindById(id, new Field()),
                (dto) -> DataPermissionMenuEnums.INSPECT_TACK,
                supplier,
                () -> dataPermissionUnAuth(actionEnums, need)
        );
    }

    @Operation(summary = "校验任务导入")
    @PostMapping(path = "/batch/import", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    @Audited(value = AuditAction.INSPECT_IMPORT, objectId = "#taskId", summary = "#file.originalFilename")
    public ResponseMessage<Void> importTask(@RequestParam(value = "file") MultipartFile file, @RequestParam(value = "taskId") String taskId) {
        inspectService.importTask(file,taskId,getLoginUser());
        return success();
    }

    @GetMapping("/{currentId}/parent-task-sign")
    public ResponseMessage<String> dataPermissionTaskSign(@PathVariable String currentId, @RequestParam String parentId) {
        return success(DataPermissionHelper.signEncode(currentId, parentId));
    }

    /**
     * Create a new instance of the model and persist it into the data source
     *
     * @param inspect
     * @return
     */
    @Operation(summary = "Create a new instance of the model and persist it into the data source")
    @PostMapping
    @Audited(value = AuditAction.INSPECT_CREATE, objectId = "#result?.id", objectName = "#inspect.name")
    public ResponseMessage<InspectDto> save(@RequestBody InspectDto inspect) {
        List<Task> task = inspect.getTasks();
        PlatformInfo platformInfo = inspect.getPlatformInfo();
        if (CollectionUtils.isEmpty(task)) {
            throw new BizException("Inspect.task.null");
        }

        if (null == platformInfo || StringUtils.isEmpty(platformInfo.getAgentType())) {
            throw new BizException("Inspect.agentTag.null");
        }

        if (inspectService.findByName(inspect.getName()).size() > 0) {
            throw new BizException("Inspect.Name.Exist");
        }

        UserDetail user = getLoginUser();
        if (inspect.getAlarmReceivers() != null ||
                (StringUtils.isNotBlank(inspect.getFlowId()) && !Boolean.TRUE.equals(inspect.getUseSystemDefaultReceivers()))) {
            List<AlarmReceiver> existingReceivers = null;
            if (StringUtils.isNotBlank(inspect.getFlowId())) {
                ObjectId linkedId = MongoUtils.toObjectId(inspect.getFlowId());
                TaskDto linkedTask = linkedId == null ? null : DataPermissionHelper.checkOfQuery(
                        user, DataPermissionDataTypeEnums.Task, DataPermissionActionEnums.View,
                        taskService.dataPermissionFindById(linkedId, new Field()),
                        dto -> DataPermissionMenuEnums.ofTaskSyncType(dto.getSyncType()),
                        () -> taskService.findByTaskId(linkedId, "alarmReceivers", "emailReceivers"),
                        () -> null);
                if (linkedTask != null && inspect.getAlarmReceivers() == null) {
                    List<AlarmReceiver> inherited = linkedTask.getAlarmReceivers();
                    if (inherited == null && linkedTask.getEmailReceivers() != null) {
                        inherited = linkedTask.getEmailReceivers().stream()
                                .filter(StringUtils::isNotBlank)
                                .map(email -> new AlarmReceiver(AlarmReceiverType.EMAIL, null, email))
                                .toList();
                    }
                    inspect.setAlarmReceivers(inherited == null ? null : new ArrayList<>(inherited));
                }
                // Only an unchanged selection from a task the caller may view can be inherited.
                // A subset or modified selection is a new Inspect reference and needs its own scope check.
                if (linkedTask != null && AlarmReceiverScope.sameSelection(inspect.getAlarmReceivers(), linkedTask.getAlarmReceivers())) {
                    existingReceivers = linkedTask.getAlarmReceivers();
                }
            }
            if (inspect.getAlarmReceivers() != null) {
                alarmReceiverAccess.checkNewReferences(user, inspect.getAlarmReceivers(), existingReceivers);
            }
        }

        Date date=new Date();
        inspect.setPing_time(date.getTime());
        return success(inspectService.save(inspect, user));
    }


    /**
     * 编辑inspect属性的时候调用
     *
     * @param inspect
     * @return
     */
    @PatchMapping()
    @Audited(value = AuditAction.INSPECT_UPDATE, objectId = "#inspect.id", objectName = "#inspect.name")
    public ResponseMessage<InspectDto> updateById(HttpServletRequest request, @RequestBody InspectDto inspect) {
        UserDetail user = getLoginUser();
        InspectDto resultTask = dataPermissionCheckOfId(request,
                user,
                inspect.getId(),
                DataPermissionActionEnums.Edit,
                Lists.newArrayList(DataPermissionActionEnums.Edit),
                () -> {
                    if (inspect.getAlarmReceivers() != null) {
                        InspectDto current = inspectService.findById(inspect.getId(), Field.includes("alarmReceivers"));
                        List<AlarmReceiver> currentReceivers = current == null ? null : current.getAlarmReceivers();
                        alarmReceiverAccess.checkNewReferences(user, inspect.getAlarmReceivers(), currentReceivers);
                    }
                    return inspectService.updateById(inspect.getId(), inspect, user);
                }
        );
        return success(resultTask);
    }


    /**
     * @param filterJson Get inspect task list
     * @return
     */
    @GetMapping
    public ResponseMessage<Page<InspectDto>> find(@RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);
        if (filter == null) {
            filter = new Filter();
        }
        Filter finalFilter = filter;
        Supplier<Page<InspectDto>> supplier = () -> inspectService.list(finalFilter, getLoginUser());
        Page<InspectDto> result = Optional.ofNullable(
                DataPermissionHelper.check(getLoginUser(),
                        DataPermissionMenuEnums.INSPECT_TACK,
                        DataPermissionActionEnums.View,
                        DataPermissionDataTypeEnums.INSPECT,
                        null,
                        supplier,
                        () -> dataPermissionUnAuth(DataPermissionActionEnums.View, Lists.newArrayList(DataPermissionActionEnums.View)))
        )
                .orElseGet(() -> inspectService.list(finalFilter, getLoginUser()));
        return success(result);
    }

    /**
     * Get inspect task details
     *
     * @return
     */
    @Operation(summary = "Find a model instance by {{id}} from the data source")
    @GetMapping("find/{id}")
    public ResponseMessage<InspectDto> findOneById(HttpServletRequest request, @PathVariable("id") String id) {
        InspectDto inspectDto = dataPermissionCheckOfId(
                request,
                getLoginUser(),
                MongoUtils.toObjectId(id),
                DataPermissionActionEnums.View,
                Lists.newArrayList(DataPermissionActionEnums.View),
                () -> inspectService.findOne(Query.query(Criteria.where("_id").is(MongoUtils.toObjectId(id))))
        );
        inspectDto.setTaskDto(findTaskDto(inspectDto.getFlowId()));
        return success(inspectDto);
    }

    /**
     * 获取校验详情
     *
     * @return
     */
    @Operation(summary = "Find a model instance by {{id}} from the data source")
    @GetMapping("findById")
    public ResponseMessage<InspectDto> findById(@RequestParam("filter") String filterStr) {
        Filter filter = parseFilter(filterStr);
        InspectDto inspectDto = dataPermissionCheckOfMenu(
                getLoginUser(),
                DataPermissionActionEnums.View,
                Lists.newArrayList(DataPermissionActionEnums.View),
                () -> inspectService.findById(filter, getLoginUser())
        );
        inspectDto.setTaskDto(findTaskDto(inspectDto.getFlowId()));
        return success(inspectDto);
    }


    /**
     * Delete a model instance by {{id}} from the data source
     *
     * @param id
     * @return
     */
    @Operation(summary = "Delete a model instance by {{id}} from the data source")
    @DeleteMapping("{id}")
    @Audited(value = AuditAction.INSPECT_DELETE, objectId = "#id")
    public ResponseMessage<Map<String, Long>> delete(HttpServletRequest request, @PathVariable("id") String id) {
        Map<String, Long> deleteResult = dataPermissionCheckOfId(
                request,
                getLoginUser(),
                MongoUtils.toObjectId(id),
                DataPermissionActionEnums.Delete,
                Lists.newArrayList(DataPermissionActionEnums.Delete),
                () -> inspectService.delete(id, getLoginUser())
        );
        return success(deleteResult);
    }


    /**
     * Find first instance of the model matched by filter from the data source.
     *
     * @param filterJson
     * @return
     */
    @Operation(summary = "Find first instance of the model matched by filter from the data source.")
    @GetMapping("findOne")
    public ResponseMessage<InspectDto> findOne(
            @Parameter(in = ParameterIn.QUERY,
                    description = "Filter defining fields, where, sort, skip, and limit - must be a JSON-encoded string (`{\"where\":{\"something\":\"value\"},\"field\":{\"something\":true|false},\"sort\": [\"name desc\"],\"page\":1,\"size\":20}`)."
            )
            @RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);
        if (filter == null) {
            filter = new Filter();
        }
        Filter finalFilter = filter;
        InspectDto inspectDto = dataPermissionCheckOfMenu(
                getLoginUser(),
                DataPermissionActionEnums.View,
                Lists.newArrayList(DataPermissionActionEnums.View),
                () -> inspectService.findOne(finalFilter, getLoginUser())
        );
        inspectDto.setTaskDto(findTaskDto(inspectDto.getFlowId()));
        return success(inspectDto);
    }

    protected InspectTaskVo findTaskDto(String taskId) {
        ObjectId id = MongoUtils.toObjectId(taskId);
        InspectTaskVo vo = new InspectTaskVo();
        if (null != id) {
            Query query = Query.query(Criteria.where("_id").is(id));
            query.fields().include("id", "name", "syncType", "dag");
            TaskDto dto = Optional.ofNullable(taskService.findOne(query)).orElse(new TaskDto());
            vo.setDag(dto.getDag());
            vo.setId(dto.getId());
            vo.setName(dto.getName());
            vo.setSyncType(dto.getSyncType());
        }
        return vo;
    }


    /**
     * 页面点击 更新inspect的时候，会调用这个方法
     *
     * @param whereJson
     * @param inspect
     * @return
     */
    @Operation(summary = "页面点击 更新inspect的时候，会调用这个方法")
    @PostMapping("execute")
    @Audited(value = AuditAction.INSPECT_START, objectId = "T(com.tapdata.tm.audit.AuditSpel).idFromWhere(#whereJson)", alternateWhen = "#inspect.status == 'stopping'", alternate = AuditAction.INSPECT_STOP)
    public ResponseMessage<InspectDto> updateByWhere(HttpServletRequest request, @RequestParam("where") String whereJson, @RequestBody InspectDto inspect) {
        log.info("Inspect Controller -- do execute -  where json：{}, inspect：{} ", whereJson, JSON.toJSONString(inspect));
        whereJson = whereJson.replace("\"_id\"", "\"id\"");
        Where where = parseWhere(whereJson);
        ObjectId id = Optional.ofNullable(inspect.getId()).orElse(MongoUtils.toObjectId(String.valueOf(where.get("id"))));
        String status = inspect.getStatus();
        DataPermissionActionEnums verifyAction = null;
        List<DataPermissionActionEnums> needActionEnums = Lists.newArrayList(DataPermissionActionEnums.Edit);
        //按照操作类型来确认需要校验的权限
        if (InspectStatusEnum.SCHEDULING.getValue().equals(status)) {
            verifyAction = DataPermissionActionEnums.Start;
            needActionEnums.add(verifyAction);
        } else if (InspectStatusEnum.STOPPING.getValue().equals(status)) {
            verifyAction = DataPermissionActionEnums.Stop;
            needActionEnums.add(verifyAction);
        }
        //检查是否有编辑权限
        dataPermissionCheckOfId(
                request,
                getLoginUser(),
                id,
                DataPermissionActionEnums.Edit,
                needActionEnums,
                () -> inspect);

        InspectDto inspectDto;
        if (null != verifyAction) {
            inspectDto = dataPermissionCheckOfId(
                    request,
                    getLoginUser(),
                    id,
                    verifyAction,
                    needActionEnums,
                    () -> inspectService.doExecuteInspect(where, inspect, getLoginUser())
            );
        } else {
            inspectDto = inspectService.doExecuteInspect(where, inspect, getLoginUser());
        }
        return success(inspectDto);
    }


    private static final Set<String> ALLOWED_CALLBACK_WHERE_FIELDS = Set.of(
            "auditRunOperationId",
            "_auditStopOperationId",
            "_auditCompletion"
    );

    private <T> T authorizeInternalCallback(Where where,
                                            List<DataPermissionActionEnums> actions,
                                            boolean normalizeToIdKey,
                                            Function<UserDetail, T> action) {
        UserDetail user = getLoginUser();
        if (user == null) {
            throw new BizException("NotLogin");
        }
        if (!AuthType.ACCESS_CODE.getValue().equals(user.getAuthType())) {
            return dataPermissionUnAuth(actions.get(0), actions);
        }
        String targetId = extractSingleInspectId(where);
        if (targetId == null) {
            return dataPermissionUnAuth(actions.get(0), actions);
        }
        if (normalizeToIdKey) {
            where.remove("_id");
            where.put("id", targetId);
        } else {
            if (where.containsKey("id")) {
                where.put("id", targetId);
            }
            if (where.containsKey("_id")) {
                where.put("_id", targetId);
            }
        }
        boolean clearedFreeAuth = user.isFreeAuth();
        RequestAttributes previousAttributes = RequestContextHolder.getRequestAttributes();
        if (clearedFreeAuth) {
            user.setAuth();
        }
        if (previousAttributes != null) {
            RequestContextHolder.resetRequestAttributes();
        }
        AtomicBoolean restored = new AtomicBoolean(false);
        try {
            return checkActionsThenRun(user, targetId, actions, 0, actions, clearedFreeAuth, previousAttributes, restored, action);
        } finally {
            restoreContext(user, clearedFreeAuth, previousAttributes, restored);
        }
    }

    private <T> T checkActionsThenRun(UserDetail user,
                                      String targetId,
                                      List<DataPermissionActionEnums> actions,
                                      int index,
                                      List<DataPermissionActionEnums> need,
                                      boolean clearedFreeAuth,
                                      RequestAttributes previousAttributes,
                                      AtomicBoolean restored,
                                      Function<UserDetail, T> action) {
        if (index >= actions.size()) {
            restoreContext(user, clearedFreeAuth, previousAttributes, restored);
            return action.apply(user);
        }
        DataPermissionActionEnums current = actions.get(index);
        return DataPermissionHelper.check(
                user,
                DataPermissionMenuEnums.INSPECT_TACK,
                current,
                DataPermissionDataTypeEnums.INSPECT,
                targetId,
                () -> checkActionsThenRun(user, targetId, actions, index + 1, need, clearedFreeAuth, previousAttributes, restored, action),
                () -> dataPermissionUnAuth(current, need)
        );
    }

    private static String extractSingleInspectId(Where where) {
        if (where == null || where.isEmpty()) {
            return null;
        }
        for (Map.Entry<String, Object> entry : where.entrySet()) {
            String key = entry.getKey();
            if ("id".equals(key) || "_id".equals(key)) {
                continue;
            }
            if (key == null || !ALLOWED_CALLBACK_WHERE_FIELDS.contains(key)) {
                return null;
            }
            Object val = entry.getValue();
            if (val != null && !(val instanceof String)) {
                return null;
            }
        }
        boolean hasId = where.containsKey("id");
        boolean hasUnderscoreId = where.containsKey("_id");
        String idHex = hasId ? parseObjectIdHex(where.get("id")) : null;
        String underscoreIdHex = hasUnderscoreId ? parseObjectIdHex(where.get("_id")) : null;
        if ((hasId && idHex == null) || (hasUnderscoreId && underscoreIdHex == null)) {
            return null;
        }
        if (idHex != null && underscoreIdHex != null && !idHex.equals(underscoreIdHex)) {
            return null;
        }
        return idHex != null ? idHex : underscoreIdHex;
    }

    private static String parseObjectIdHex(Object value) {
        if (value instanceof ObjectId oid) {
            return oid.toHexString();
        }
        if (value instanceof String s && ObjectId.isValid(s)) {
            return new ObjectId(s).toHexString();
        }
        if (value instanceof Map<?, ?> map && map.size() == 1 && map.containsKey("$oid")) {
            Object oidVal = map.get("$oid");
            if (oidVal instanceof String s && ObjectId.isValid(s)) {
                return new ObjectId(s).toHexString();
            }
        }
        return null;
    }

    private static void restoreContext(UserDetail user,
                                       boolean clearedFreeAuth,
                                       RequestAttributes previousAttributes,
                                       AtomicBoolean restored) {
        if (!restored.compareAndSet(false, true)) {
            return;
        }
        if (previousAttributes != null) {
            RequestContextHolder.setRequestAttributes(previousAttributes);
        }
        if (clearedFreeAuth) {
            user.setFreeAuth();
        }
    }

    @Operation(summary = "engine 更新inspect的时候，都会调用这个方法")
    @PostMapping("update")
    public ResponseMessage<InspectDto> updateByWhere(@RequestParam("where") String whereJson, @RequestBody InspectDto inspect) {
        log.info("engine 调用了 updateByWhere.  where :{}  InspectDto:{} ", whereJson, JsonUtil.toJson(inspect));
        Where where = parseWhere(whereJson);
        List<DataPermissionActionEnums> requiredActions = new ArrayList<>();
        requiredActions.add(DataPermissionActionEnums.Edit);
        String status = inspect.getStatus();
        if (InspectStatusEnum.SCHEDULING.getValue().equals(status)) {
            requiredActions.add(DataPermissionActionEnums.Start);
        } else if (InspectStatusEnum.STOPPING.getValue().equals(status)) {
            requiredActions.add(DataPermissionActionEnums.Stop);
        }
        return authorizeInternalCallback(where, requiredActions, true,
                user -> success(inspectService.doExecuteInspect(where, inspect, user)));
    }

    @Operation(summary = "详情页查询任务列表的时候，都会调用这个方法")
    @GetMapping("task-list")
    public ResponseMessage<List<TaskDto>> getTaskDtoList() {
        return success(inspectTaskService.findTaskList(getLoginUser()));
    }

    /**
     * 给engin调用，更新inspect状态的
     * engin  调用该方法，result  总是返回空ss字符串，导致inspect表更新总是不正确，因此需要另作调整
     *
     * @param whereJson
     * @param inspect
     * @return
     */
    @Operation(summary = "给engin调用，更新inspect状态的")
    @PostMapping("upsertWithWhere")
    public ResponseMessage<InspectDto> upsertByWhere(@RequestParam("where") String whereJson, @RequestBody InspectDto inspect) {
        log.info("engin upsertWithWhere whereJson:{}, inspect:{} ", whereJson, JSON.toJSONString(inspect));
        Where where = parseWhere(whereJson);
        return authorizeInternalCallback(where, Lists.newArrayList(DataPermissionActionEnums.Edit), false, user -> {
            inspectService.updateByWhere(where, inspect, user);
            return success(inspect);
        });
    }


    @Operation(summary = "启动差异修复")
    @PutMapping("/{id}/recovery/start")
    @Audited(value = AuditAction.INSPECT_REPAIR, objectId = "#id")
    public ResponseMessage<InspectRecoveryStartVerifyVo> recoveryStart(HttpServletRequest request, @PathVariable String id) {
        InspectDto inspectDto = dataPermissionCheckOfId(
            request,
            getLoginUser(),
            MongoUtils.toObjectId(id),
            DataPermissionActionEnums.Start,
            Lists.newArrayList(DataPermissionActionEnums.Start),
            () -> inspectService.findOne(Query.query(Criteria.where("_id").is(MongoUtils.toObjectId(id))))
        );

        if (null == inspectDto) {
            throw new BizException("Inspect.NotFound");
        }

        UserDetail userDetail = getLoginUser();
        InspectRecoveryStartVerifyVo startVerifyVo = inspectService.recoveryStart(inspectDto, userDetail,null);
        return success(startVerifyVo);
    }

    @Operation(summary = "差异修复-验证信息")
    @GetMapping("/{id}/recovery/start-verify")
    public ResponseMessage<InspectRecoveryStartVerifyVo> recoveryStartVerify(HttpServletRequest request, @PathVariable String id) {
        InspectDto inspectDto = dataPermissionCheckOfId(
            request,
            getLoginUser(),
            MongoUtils.toObjectId(id),
            DataPermissionActionEnums.Start,
            Lists.newArrayList(DataPermissionActionEnums.Start),
            () -> inspectService.findOne(Query.query(Criteria.where("_id").is(MongoUtils.toObjectId(id))))
        );

        if (null == inspectDto) {
            throw new BizException("Inspect.NotFound");
        }

        InspectRecoveryStartVerifyVo startVerifyVo = inspectService.recoveryStartVerity(inspectDto);
        return success(startVerifyVo);
    }

    @Operation(summary = "批量修改标签")
    @PatchMapping("batchUpdateListtags")
    @Audited(value = AuditAction.INSPECT_UPDATE, objectId = "#batchApplyListTagsParam.ids", summary = "'update tags'")
    public ResponseMessage<List<String>> batchUpdateListTags(@RequestBody BatchApplyListTagsParam batchApplyListTagsParam) {
        return success(metadataDefinitionService.batchApplyListTags("Inspect", batchApplyListTagsParam, getLoginUser()));
    }

    @Operation(summary = "导出修复事件SQL")
    @PutMapping("/{inspectId}/recover-sql/{inspectResultId}/export")
    @Audited(value = AuditAction.INSPECT_EXPORT_RESULT, objectId = "#inspectId", summary = "'recover sql'")
    public ResponseMessage<InspectRecoveryStartVerifyVo> exportRecoverySql(HttpServletRequest request
        , @PathVariable(name = "inspectId") String inspectId
        , @PathVariable(name = "inspectResultId") String inspectResultId) {
        InspectDto inspectDto = dataPermissionCheckOfId(
            request,
            getLoginUser(),
            MongoUtils.toObjectId(inspectId),
            DataPermissionActionEnums.Start,
            Lists.newArrayList(DataPermissionActionEnums.Start),
            () -> inspectService.findOne(Query.query(Criteria.where("_id").is(MongoUtils.toObjectId(inspectId))))
        );

        if (null == inspectDto) {
            throw new BizException("Inspect.NotFound");
        }

        UserDetail userDetail = getLoginUser();
        InspectRecoveryStartVerifyVo startVerifyVo = inspectService.exportRecoveryEventSql(inspectDto, userDetail, inspectResultId);
        return success(startVerifyVo);
    }

    @GetMapping("/{inspectId}/recover-sql/{inspectResultId}/download")
    @Operation(summary = "Manual check or recover or exportRecoverSql")
    @Audited(value = AuditAction.INSPECT_EXPORT_RESULT, objectId = "#inspectId", summary = "'recover sql download'")
    public void downloadRecoverSql(HttpServletRequest request, HttpServletResponse response
        , @PathVariable(name = "inspectId") String inspectId
        , @PathVariable(name = "inspectResultId") String inspectResultId) {
        InspectDto inspectDto = dataPermissionCheckOfId(
            request,
            getLoginUser(),
            MongoUtils.toObjectId(inspectId),
            DataPermissionActionEnums.Start,
            Lists.newArrayList(DataPermissionActionEnums.Start),
            () -> {
                Query query = Query.query(Criteria.where("_id").is(MongoUtils.toObjectId(inspectId)));
                query.fields().include("agentId", "flowId");
                return inspectService.findOne(query);
            }
        );

        if (null == inspectDto) {
            throw new BizException("Inspect.RecoverSql.Notfound");
        }

        // 将操作发送到 FE
        String taskId = inspectDto.getFlowId();
        String agentId = inspectDto.getAgentId();

        try {
            taskService.downloadEngineRpc(response, o -> {
                FileMeta fileMeta = (FileMeta) o;
                switch (fileMeta.getCode()) {
                    case "FileNotFound" -> {
                        // 文件不存在，更新状态为通过，重新生成
                        inspectResultService.update(
                            Query.query(Criteria.where("_id").is(MongoUtils.toObjectId(inspectResultId)))
                            , Update.update("status", InspectResultDto.RESULT_PASSED)
                        );
                        throw new BizException("TaskInspect.RecoverSql.Notfound");
                    }
                    default -> throw new BizException(fileMeta.getCode());
                }
            }, agentId, "VfsDownloadRemoteService", "downloadInspectRecoverSql", taskId, inspectResultId);
        } catch (BizException e) {
            throw e;
        } catch (Throwable e) {
            throw new BizException("TaskInspect.ManualError", e);
        }
    }
}
