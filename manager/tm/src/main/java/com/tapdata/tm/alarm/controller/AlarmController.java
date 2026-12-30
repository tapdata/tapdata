package com.tapdata.tm.alarm.controller;

import com.tapdata.tm.audit.Audited;

import com.tapdata.tm.audit.AuditAction;

import com.alibaba.fastjson.JSON;
import com.tapdata.tm.alarm.dto.AlarmChannelDto;
import com.tapdata.tm.alarm.dto.InspectReceiverPreviewRequest;
import com.tapdata.tm.alarm.dto.AlarmListInfoVo;
import com.tapdata.tm.alarm.dto.AlarmListReqDto;
import com.tapdata.tm.alarm.dto.SystemNotificationStatusDto;
import com.tapdata.tm.alarm.dto.SystemNotificationStatusItemDto;
import com.tapdata.tm.alarm.dto.TaskAlarmInfoVo;
import com.tapdata.tm.alarm.entity.AlarmInfo;
import com.tapdata.tm.alarm.service.AlarmEventQueryService;
import com.tapdata.tm.alarm.service.AlarmReceiverAccess;
import com.tapdata.tm.alarm.service.AlarmService;
import com.tapdata.tm.Settings.service.AlarmSettingService;
import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.base.dto.MutiResponseMessage;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.task.dto.alarm.AlarmDatasourceDto;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiver;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiverCandidates;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiverPreview;
import com.tapdata.tm.commons.task.dto.alarm.AlarmSettingDto;
import com.tapdata.tm.commons.task.dto.alarm.AlarmVO;
import com.tapdata.tm.commons.task.dto.alarm.LegacyEmailReceivers;
import com.tapdata.tm.commons.task.dto.alarm.PreviewEmailMask;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.alarm.TaskAlertRequest;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.ds.utils.DataSourceServiceUtil;
import com.tapdata.tm.inspect.dto.InspectDto;
import com.tapdata.tm.inspect.service.InspectService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.permissions.service.ModuleAccess;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.utils.MongoUtils;
import jakarta.servlet.http.HttpServletResponse;
import org.bson.types.ObjectId;
import com.tapdata.tm.message.dto.MessageDto;
import com.tapdata.tm.utils.WebUtils;
import com.tapdata.tm.userLog.constant.Modular;
import com.tapdata.tm.userLog.service.UserLogService;
import io.swagger.v3.oas.annotations.Operation;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.bson.Document;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.beans.BeanUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.apache.commons.lang3.StringUtils;

import jakarta.servlet.http.HttpServletRequest;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * @author jiuyetx
 * @date 2022/9/7
 */
@RestController
@RequestMapping("/api/alarm")
@Setter(onMethod_ = {@Autowired})
@Slf4j
public class AlarmController extends BaseController {
    private AlarmService alarmService;
    private TaskService taskService;
    private DataSourceService dataSourceService;
    private AlarmReceiverAccess alarmReceiverAccess;
    private AlarmSettingService alarmSettingService;
    private InspectService inspectService;
    private UserService userService;
    private UserLogService userLogService;
    private PermissionService permissionService;
    private ModuleAccess moduleAccess;
    private AlarmEventQueryService alarmEventQueryService;

    private boolean canConfigureInspect(UserDetail user) {
        return user != null && permissionService != null && (
                permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_DATA_CHECK_CREATE, user.getUserId())
                        || permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_DATA_CHECK_EDIT, user.getUserId()));
    }

    @Operation(summary = "find all alarm")
    @GetMapping("list")
    public ResponseMessage<Page<AlarmListInfoVo>> list(@RequestParam(required = false)String status,
                                                       @RequestParam(required = false)Long start,
                                                       @RequestParam(required = false)Long end,
                                                       @RequestParam(required = false)String keyword,
                                                       @RequestParam(defaultValue = "1")Integer page,
                                                       @RequestParam(defaultValue = "20")Integer size,
                                                       HttpServletRequest request) {
        Locale locale = WebUtils.getLocale(request);
        return success(alarmService.list(status, start, end, keyword, page, size, getLoginUser(), locale));
    }

    @Operation(summary = "find all alarm by task")
    @PostMapping("list_task")
    public ResponseMessage<TaskAlarmInfoVo> findListByTask(@RequestBody AlarmListReqDto dto, HttpServletRequest request) {
        Locale locale = WebUtils.getLocale(request);
        dto.setLocale(locale);
        return success(alarmService.listByTask(dto));
    }

    @Operation(summary = "close alarm")
    @PostMapping("close")
    @Audited(value = AuditAction.ALARM_CLOSE, objectId = "#ids")
    public ResponseMessage<List<MutiResponseMessage>> close(@RequestParam String[] ids) {
        UserDetail user = getLoginUser();
        // 与新接口 /api/alarms/close 一致：关闭需要告警关闭权限
        moduleAccess.require(user, DataPermissionEnumsName.V2_ALARM_EVENT_ACK_CLOSE);
        // 按请求顺序去重；非法、不存在或不在当前用户可见范围的 ID 不关闭
        Map<String, ObjectId> requested = new LinkedHashMap<>();
        if (ids != null) {
            Arrays.stream(ids).filter(StringUtils::isNotBlank).map(String::trim)
                    .forEach(id -> requested.putIfAbsent(id, MongoUtils.toObjectId(id)));
        }
        List<ObjectId> objectIds = requested.values().stream().filter(Objects::nonNull).distinct().collect(Collectors.toList());
        Criteria scope = objectIds.isEmpty() ? null : alarmEventQueryService.visibility(user);
        Set<String> closed = Collections.emptySet();
        if (scope != null) {
            Query query = Query.query(new Criteria().andOperator(Criteria.where("_id").in(objectIds), scope));
            query.fields().include("_id");
            closed = alarmService.query(query).stream().map(a -> a.getId().toHexString()).collect(Collectors.toSet());
        }
        if (!closed.isEmpty()) {
            alarmService.close(closed.toArray(String[]::new), user);
            // 关闭只表示结束跟踪，不代表问题恢复；写入操作审计便于追溯
            for (String id : closed) {
                userLogService.addUserLog(Modular.ALARM, com.tapdata.tm.userLog.constant.Operation.CLOSE, user, id, id);
            }
        }
        // 逐项返回实际结果：@Audited 据此只把真正关闭的告警记为成功，其余记为失败
        Set<String> closedIds = closed;
        List<MutiResponseMessage> results = requested.entrySet().stream().map(entry -> {
            MutiResponseMessage item = new MutiResponseMessage();
            item.setId(entry.getKey());
            if (entry.getValue() == null || !closedIds.contains(entry.getValue().toHexString())) {
                item.setCode("Alarm.NotFound");
                item.setMessage("告警不存在或不在当前用户可见范围");
            }
            return item;
        }).collect(Collectors.toList());
        return success(results);
    }

    /**
     * 目前只有agent的状态变动的时候，tcm调用该方法
     * @param messageDto
     * @return
     */
    @Operation(summary = "新增消息")
    @PostMapping("addMsg")
    public ResponseMessage<MessageDto> addMsg(@RequestBody MessageDto messageDto) {
        log.info("接收到新增信息请求  ,  messageDto:{}", JSON.toJSONString(messageDto));
        MessageDto messageDtoRet = alarmService.add(messageDto,getLoginUser());
        return success(messageDtoRet);
    }

    @Operation(summary = "新增数据源监控消息")
    @PostMapping("addDatasourceMsg")
    public ResponseMessage<MessageDto> addMsg(@RequestBody AlarmDatasourceDto alarmDatasourceDto, HttpServletResponse response) {
        UserDetail user = getLoginUser();
        if (user == null) {
            response.setStatus(HttpServletResponse.SC_FORBIDDEN);
            return failed("NotAuthorized");
        }
        String authoritativeOwnerId = null;
        if (!user.isRoot()) {
            authoritativeOwnerId = resolveAuthorizedAlarmOwner(
                    user,
                    alarmDatasourceDto != null ? alarmDatasourceDto.getTaskId() : null,
                    alarmDatasourceDto != null ? alarmDatasourceDto.getConnectionId() : null,
                    alarmDatasourceDto != null ? alarmDatasourceDto.getUserId() : null);
            if (authoritativeOwnerId == null) {
                response.setStatus(HttpServletResponse.SC_FORBIDDEN);
                return failed("NotAuthorized");
            }
        }
        log.info("接收到新增信息请求  ,  alarmDatasourceDto:{}", JSON.toJSONString(alarmDatasourceDto));
        AlarmInfo alarmInfo = new AlarmInfo();
        BeanUtils.copyProperties(alarmDatasourceDto, alarmInfo, "id");
        if (!user.isRoot()) {
            alarmInfo.setUserId(authoritativeOwnerId);
            alarmInfo.setCustomId(user.getCustomerId());
        }
        alarmService.save(alarmInfo);
        return success();
    }

    @Operation(summary = "Ingest structured task alert from engine")
    @PostMapping("task-alerts")
    public ResponseMessage<Void> ingestTaskAlert(@RequestBody TaskAlertRequest request) {
        alarmService.ingestTaskAlert(request);
        return success();
    }

    @Operation(summary = "Get available notification channels")
    @GetMapping("channels")
    public ResponseMessage<List<AlarmChannelDto>> alarmChannel (){
        return success(alarmService.getAvailableChannels());
    }

    @Operation(summary = "Get system notification status for task alert settings")
    @GetMapping("system-notification-status")
    public ResponseMessage<SystemNotificationStatusDto> systemNotificationStatus(
            HttpServletRequest request,
            @RequestParam(required = false) String taskId,
            @RequestParam(required = false) String inspectId) {
        boolean hasTaskId = StringUtils.isNotBlank(taskId);
        boolean hasInspectId = StringUtils.isNotBlank(inspectId);
        if (hasTaskId && hasInspectId) {
            throw new BizException("IllegalArgument", "taskId/inspectId");
        }

        UserDetail user = getLoginUser();
        if (hasTaskId) {
            ObjectId id = MongoUtils.toObjectId(taskId);
            if (id == null) {
                throw new BizException("IllegalArgument", "taskId");
            }
            return checkTask(request, user, id, DataPermissionActionEnums.View, () -> {
                if (!alarmSettingService.isSystemNotificationStatusSupported()) {
                    return success(SystemNotificationStatusDto.unsupported());
                }
                TaskDto task = taskService.findByTaskId(id, "userId");
                return success(systemNotificationStatusForOwner(task, user));
            });
        }

        if (hasInspectId) {
            ObjectId id = MongoUtils.toObjectId(inspectId);
            if (id == null) {
                throw new BizException("IllegalArgument", "inspectId");
            }
            if (!alarmSettingService.isSystemNotificationStatusSupported()) {
                return success(SystemNotificationStatusDto.unsupported());
            }
            return checkInspect(request, user, id, () -> {
                InspectDto inspect = inspectService.findById(id, Field.includes("userId"));
                return success(systemNotificationStatusForOwner(inspect, user));
            });
        }

        if (!alarmSettingService.isSystemNotificationStatusSupported()) {
            return success(SystemNotificationStatusDto.unsupported());
        }
        return success(systemNotificationStatus(alarmSettingService.findAllAlarmSetting(user)));
    }

    private SystemNotificationStatusDto systemNotificationStatusForOwner(
            com.tapdata.tm.commons.base.dto.BaseDto entity,
            UserDetail currentUser) {
        if (entity == null || StringUtils.isBlank(entity.getUserId())) {
            throw new BizException("IllegalArgument", "owner");
        }
        UserDetail owner = Objects.equals(entity.getUserId(), currentUser.getUserId())
                ? currentUser
                : userService.getUserByIdList(Collections.singletonList(entity.getUserId()))
                        .stream()
                        .findFirst()
                        .orElseThrow(() -> new BizException("IllegalArgument", "owner"));
        return systemNotificationStatus(alarmSettingService.findAllAlarmSetting(owner));
    }

    private SystemNotificationStatusDto systemNotificationStatus(List<AlarmSettingDto> settings) {
        List<SystemNotificationStatusItemDto> items = new java.util.ArrayList<>();
        if (settings != null) {
            for (AlarmSettingDto setting : settings) {
                if (setting == null || setting.getKey() == null) {
                    continue;
                }
                items.add(new SystemNotificationStatusItemDto(
                        setting.getKey().name(),
                        setting.isOpen(),
                        Optional.ofNullable(setting.getNotify()).orElse(Collections.emptyList())));
            }
        }
        return new SystemNotificationStatusDto(true, items);
    }

    private <T> T checkInspect(HttpServletRequest request, UserDetail user, ObjectId id, Supplier<T> supplier) {
        return checkInspect(request, user, id, DataPermissionActionEnums.View, supplier);
    }

    private <T> T checkInspect(HttpServletRequest request, UserDetail user, ObjectId id,
                               DataPermissionActionEnums action, Supplier<T> supplier) {
        ObjectId decoded = Optional.ofNullable(DataPermissionHelper.signDecode(request, id.toHexString()))
                .map(MongoUtils::toObjectId).orElse(id);
        return checkInspectPermission(user, inspectService.dataPermissionFindById(decoded, new Field()),
                action, supplier, () -> { throw insufficientInspectPermissions(action); });
    }

    private boolean canAccessInspect(UserDetail user, InspectDto inspect, DataPermissionActionEnums action) {
        return Boolean.TRUE.equals(checkInspectPermission(user, () -> inspect, action,
                () -> true, () -> false));
    }

    private <T> T checkInspectPermission(UserDetail user, Supplier<InspectDto> inspect,
                                         DataPermissionActionEnums action, Supplier<T> authorized,
                                         Supplier<T> unauthorized) {
        return DataPermissionHelper.checkOfQuery(user, DataPermissionDataTypeEnums.INSPECT, action,
                inspect, dto -> DataPermissionMenuEnums.INSPECT_TACK, authorized, unauthorized);
    }

    @PostMapping("/updateTaskAlarm")
    @Audited(value = AuditAction.ALARM_RECEIVER_UPDATE, objectId = "#alarm.taskId")
    public ResponseMessage<Void> updateTaskAlarm(HttpServletRequest request, @RequestBody AlarmVO alarm){
        UserDetail user = getLoginUser();
        ObjectId taskId = MongoUtils.toObjectId(alarm.getTaskId());
        if (taskId == null) {
            throw new BizException("IllegalArgument", "taskId");
        }
        checkTask(request, user, taskId, DataPermissionActionEnums.Edit, () -> {
            TaskDto current = taskService.findByTaskId(taskId, "alarmReceivers", "emailReceivers");
            if (LegacyEmailReceivers.needsNormalize(alarm)) {
                LegacyEmailReceivers.normalize(alarm, current == null ? null : current.getEmailReceivers());
            }
            // 不复刻 service 的写入判定：只要请求带了相对任务当前列表新增的 USER / USER_GROUP 就校验（未改动的条目零开销放行）
            alarmReceiverAccess.checkNewReferences(user, alarm.getAlarmReceivers(), current == null ? null : current.getAlarmReceivers());
            alarmService.updateTaskAlarm(alarm, user);
            return null;
        });
        return success();
    }

    @GetMapping("/receiverPreview")
    public ResponseMessage<AlarmReceiverPreview> receiverPreview(HttpServletRequest request, @RequestParam String taskId) {
        UserDetail user = getLoginUser();
        ObjectId id = MongoUtils.toObjectId(taskId);
        if (id == null) {
            throw new BizException("IllegalArgument", "taskId");
        }
        AlarmReceiverPreview preview = checkTask(request, user, id, DataPermissionActionEnums.View,
                () -> alarmService.previewReceivers(taskId, user == null ? null : user.getUserId()));
        // 只有任务查看权限时，不能借预览拿到组成员、系统默认收件人的地址
        if (preview != null && !alarmReceiverAccess.canViewUserDirectory(user)) {
            TaskDto task = taskService.findByTaskId(id, "alarmReceivers", "emailReceivers");
            PreviewEmailMask.mask(preview, task == null ? java.util.Set.of()
                    : PreviewEmailMask.explicitEmails(task.getAlarmReceivers(), task.getEmailReceivers()));
        }
        return success(preview);
    }

    /** Preview the receiver values currently shown in the Inspect editor, including an unsaved draft. */
    @PostMapping("/receiverPreview/inspect")
    public ResponseMessage<AlarmReceiverPreview> inspectReceiverPreview(
            HttpServletRequest request, @RequestBody InspectReceiverPreviewRequest previewRequest) {
        UserDetail user = getLoginUser();
        if (user == null) {
            throw insufficientInspectPermissions(DataPermissionActionEnums.Edit);
        }

        List<AlarmReceiver> currentReceivers = null;
        java.util.Set<String> visibleEmails = java.util.Set.of();
        List<AlarmReceiver> previewReceivers = previewRequest.getAlarmReceivers();
        List<String> previewEmails = previewRequest.getEmailReceivers();
        String ownerUserId = user.getUserId();
        if (StringUtils.isNotBlank(previewRequest.getInspectId())) {
            ObjectId inspectId = MongoUtils.toObjectId(previewRequest.getInspectId());
            if (inspectId == null) {
                throw new BizException("IllegalArgument", "inspectId");
            }
            ObjectId decoded = Optional.ofNullable(DataPermissionHelper.signDecode(request, inspectId.toHexString()))
                    .map(MongoUtils::toObjectId).orElse(inspectId);
            InspectDto inspect = inspectService.findById(decoded,
                    Field.includes("userId", "alarmReceivers", "emailReceivers", DataPermissionHelper.FIELD_NAME));
            if (inspect == null) {
                throw new BizException("IllegalArgument", "inspectId");
            }
            if (!canAccessInspect(user, inspect, DataPermissionActionEnums.View)) {
                throw insufficientInspectPermissions(DataPermissionActionEnums.View);
            }
            currentReceivers = inspect.getAlarmReceivers();
            visibleEmails = PreviewEmailMask.explicitEmails(inspect.getAlarmReceivers(), inspect.getEmailReceivers());
            if (!canAccessInspect(user, inspect, DataPermissionActionEnums.Edit)) {
                previewReceivers = inspect.getAlarmReceivers();
                previewEmails = inspect.getEmailReceivers();
            } else {
                alarmReceiverAccess.checkNewReferences(user, previewReceivers, currentReceivers);
            }
            if (StringUtils.isNotBlank(inspect.getUserId())) {
                ownerUserId = inspect.getUserId();
            }
        } else {
            boolean canCreate = canConfigureInspect(user);
            if (!canCreate) {
                throw insufficientInspectPermissions(DataPermissionActionEnums.Edit);
            }
            if (StringUtils.isNotBlank(previewRequest.getFlowId())) {
                ObjectId flowId = MongoUtils.toObjectId(previewRequest.getFlowId());
                if (flowId == null) {
                    throw new BizException("IllegalArgument", "flowId");
                }
                TaskDto flow = checkTask(request, user, flowId, DataPermissionActionEnums.View,
                        () -> taskService.findByTaskId(flowId, "alarmReceivers", "emailReceivers"));
                if (flow != null && com.tapdata.tm.commons.task.dto.alarm.AlarmReceiverScope.sameSelection(
                        previewReceivers, flow.getAlarmReceivers())) {
                    currentReceivers = flow.getAlarmReceivers();
                }
            }
            alarmReceiverAccess.checkNewReferences(user, previewReceivers, currentReceivers);
        }

        boolean fullDirectory = alarmReceiverAccess.canViewUserDirectory(user);
        if (!fullDirectory) {
            // A guessed explicit address must not reveal whether it belongs to a selected group
            // through deduplication or the source list. Existing saved addresses are safe to reuse.
            if (com.tapdata.tm.commons.task.dto.alarm.AlarmReceiverScope.hasDirectoryReference(previewReceivers)
                    && !visibleEmails.containsAll(PreviewEmailMask.explicitEmails(previewReceivers, previewEmails))) {
                throw insufficientInspectPermissions(DataPermissionActionEnums.View);
            }
        }
        AlarmReceiverPreview preview = alarmService.previewInspectReceivers(
                previewReceivers, previewEmails, ownerUserId);
        if (preview != null && !fullDirectory) {
            PreviewEmailMask.mask(preview, visibleEmails);
        }
        return success(preview);
    }

    @GetMapping("/receiverCandidates")
    public ResponseMessage<AlarmReceiverCandidates> receiverCandidates(HttpServletRequest request,
                                                                        @RequestParam(required = false) String taskId,
                                                                        @RequestParam(required = false) List<String> taskIds,
                                                                        @RequestParam(required = false) Boolean inspectScope) {
        UserDetail user = getLoginUser();
        boolean inspect = Boolean.TRUE.equals(inspectScope);
        if (inspect && !canConfigureInspect(user)) {
            throw insufficientInspectPermissions(DataPermissionActionEnums.Edit);
        }
        java.util.Set<String> ids = new java.util.LinkedHashSet<>();
        if (taskId != null && !taskId.isBlank()) {
            ids.add(taskId);
        }
        if (taskIds != null) {
            ids.addAll(taskIds);
        }
        List<String> editableTaskIds = new java.util.ArrayList<>();
        for (String id : ids) {
            ObjectId objectId = MongoUtils.toObjectId(id);
            if (objectId != null && Boolean.TRUE.equals(
                    checkTask(request, user, objectId,
                            DataPermissionActionEnums.Edit,
                            () -> true, () -> false))) {
                editableTaskIds.add(objectId.toHexString());
            }
        }
        boolean fullDirectory = alarmReceiverAccess.canViewUserDirectory(user);
        if (editableTaskIds.isEmpty() && ids.isEmpty() && inspect) {
            // A new arbitrary-table inspect has no task ID yet. Limit its picker to the
            // caller's own directory scope; privileged directory viewers keep full access.
            AlarmReceiverCandidates candidates = alarmService.receiverCandidates(
                    fullDirectory ? null : user.getUserId(), Collections.emptyList());
            if (!fullDirectory && candidates != null && candidates.getUsers() != null) {
                for (AlarmReceiverCandidates.CandidateUser candidateUser : candidates.getUsers()) {
                    if (candidateUser != null) candidateUser.setEmail(null);
                }
            }
            return success(candidates);
        }
        if (editableTaskIds.isEmpty()) {
            throw inspect ? insufficientInspectPermissions(DataPermissionActionEnums.Edit)
                    : insufficientPermissions(DataPermissionActionEnums.Edit);
        }
        // 没有用户管理权限时只给本人所在组（含子组）的成员和组，外加这些任务已引用的接收人；邮箱一律不返回
        AlarmReceiverCandidates candidates = alarmService.receiverCandidates(
                fullDirectory ? null : user.getUserId(), editableTaskIds);
        if (!fullDirectory && candidates != null && candidates.getUsers() != null) {
            for (AlarmReceiverCandidates.CandidateUser candidateUser : candidates.getUsers()) {
                if (candidateUser != null) {
                    candidateUser.setEmail(null);
                }
            }
        }
        return success(candidates);
    }

    private <T> T checkTask(HttpServletRequest request, UserDetail user, ObjectId id, DataPermissionActionEnums action, java.util.function.Supplier<T> supplier) {
        return checkTask(request, user, id, action, supplier, () -> {
            throw insufficientPermissions(action);
        });
    }

    private <T> T checkTask(HttpServletRequest request, UserDetail user, ObjectId id, DataPermissionActionEnums action,
                            java.util.function.Supplier<T> supplier, java.util.function.Supplier<T> unAuthSupplier) {
        // 子任务带 parent_task_sign 时按父任务校验
        ObjectId decoded = java.util.Optional.ofNullable(DataPermissionHelper.signDecode(request, id.toHexString()))
                .map(MongoUtils::toObjectId).orElse(id);
        return DataPermissionHelper.checkOfQuery(
                user,
                DataPermissionDataTypeEnums.Task,
                action,
                taskService.dataPermissionFindById(decoded, new Field()),
                dto -> DataPermissionMenuEnums.ofTaskSyncType(dto.getSyncType()),
                supplier,
                unAuthSupplier);
    }

    private BizException insufficientPermissions(DataPermissionActionEnums action) {
        return new BizException("insufficient.permissions",
                needAction(DataPermissionDataTypeEnums.Task, java.util.List.of(action)),
                needAction(DataPermissionDataTypeEnums.Task, java.util.List.of(action)));
    }

    private BizException insufficientInspectPermissions(DataPermissionActionEnums action) {
        return new BizException("insufficient.permissions",
                needAction(DataPermissionDataTypeEnums.INSPECT, java.util.List.of(action)),
                needAction(DataPermissionDataTypeEnums.INSPECT, java.util.List.of(action)));
    }

    @Operation(summary = "add Task Retry Message")
    @PostMapping("update")
    public ResponseMessage<Void> updateByWhere(@RequestParam("where") String whereJson, @RequestBody String reqBody, HttpServletResponse response) {
        UserDetail user = getLoginUser();
        if (user == null || (!DataSourceServiceUtil.isAccessCodeSession(user) && !user.isRoot())) {
            response.setStatus(HttpServletResponse.SC_FORBIDDEN);
            return failed("NotAuthorized");
        }
        Where where = parseWhere(whereJson);
        String taskId = where != null && where.get("taskId") instanceof String s && StringUtils.isNotBlank(s) ? s : null;
        if (!user.isRoot() && resolveAuthorizedAlarmOwner(user, taskId, null, null) == null) {
            response.setStatus(HttpServletResponse.SC_FORBIDDEN);
            return failed("NotAuthorized");
        }
        if (StringUtils.isBlank(reqBody)) {
            return success();
        }
        Document update = Document.parse(reqBody);
        Document setDoc = update != null ? update.get("$set", Document.class) : null;
        if (taskId != null && setDoc != null) {
            alarmService.taskRetryAlarm(taskId, setDoc);
        }
        return success();
    }

    private String resolveAuthorizedAlarmOwner(UserDetail user, String taskId, String connectionId, String requestedUserId) {
        if (!DataSourceServiceUtil.isAccessCodeSession(user)) {
            return null;
        }
        boolean hasTaskId = StringUtils.isNotBlank(taskId);
        boolean hasConnectionId = StringUtils.isNotBlank(connectionId);
        if (!hasTaskId && !hasConnectionId) {
            return null;
        }
        String taskOwner = null;
        if (hasTaskId) {
            ObjectId oid = MongoUtils.toObjectId(taskId);
            TaskDto task = oid != null ? taskService.findById(oid, user) : null;
            if (task == null) {
                return null;
            }
            taskOwner = task.getUserId();
        }
        String connOwner = null;
        if (hasConnectionId) {
            ObjectId oid = MongoUtils.toObjectId(connectionId);
            DataSourceConnectionDto conn = oid != null ? dataSourceService.findById(oid, user) : null;
            if (conn == null) {
                return null;
            }
            connOwner = conn.getUserId();
        }
        String ownerUserId = StringUtils.isNotBlank(taskOwner) ? taskOwner
                : (StringUtils.isNotBlank(connOwner) ? connOwner : user.getUserId());
        if (StringUtils.isNotBlank(requestedUserId)
                && !Objects.equals(requestedUserId, user.getUserId())
                && !Objects.equals(requestedUserId, taskOwner)
                && !Objects.equals(requestedUserId, connOwner)) {
            return null;
        }
        return ownerUserId;
    }
}
