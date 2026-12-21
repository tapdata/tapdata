package com.tapdata.tm.task.controller;

import com.tapdata.tm.audit.Audited;

import com.tapdata.tm.audit.AuditAction;

import cn.hutool.core.lang.Assert;
import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.tapdata.tm.alarm.service.AlarmReceiverAccess;
import com.tapdata.tm.alarm.service.AlarmService;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.task.dto.*;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiver;
import com.tapdata.tm.commons.task.dto.alarm.BatchAlarmDetail;
import com.tapdata.tm.commons.task.dto.alarm.BatchAlarmResult;
import com.tapdata.tm.commons.task.dto.alarm.BatchUpdateAlarmParam;
import com.tapdata.tm.commons.task.dto.alarm.LegacyEmailReceivers;
import com.tapdata.tm.commons.task.dto.alarm.ReceiverBatchMode;
import com.tapdata.tm.task.constant.SyncType;
import io.swagger.annotations.ApiParam;
import org.springframework.core.io.InputStreamResource;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;

import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.base.dto.*;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.SchemaTransformerResult;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.vo.FieldProcess;
import com.tapdata.tm.commons.dag.vo.TestRunDto;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.commons.schema.MetadataTransformerItemDto;
import com.tapdata.tm.commons.schema.TransformerWsMessageDto;
import com.tapdata.tm.commons.schema.TransformerWsMessageResult;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.commons.util.ProcessorNodeType;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.dataflowinsight.dto.DataFlowInsightStatisticsDto;
import com.tapdata.tm.ds.service.impl.DataSourceDefinitionService;
import com.tapdata.tm.commons.alarm.Level;
import com.tapdata.tm.message.constant.MsgTypeEnum;
import com.tapdata.tm.message.service.MessageService;
import com.tapdata.tm.metadatadefinition.param.BatchUpdateParam;
import com.tapdata.tm.metadatadefinition.service.MetadataDefinitionService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.task.bean.*;
import com.tapdata.tm.task.param.BatchApplyListTagsParam;
import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.param.LogSettingParam;
import com.tapdata.tm.task.service.*;
import com.tapdata.tm.task.vo.*;
import com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.utils.*;
import com.tapdata.tm.worker.service.WorkerService;
import com.tapdata.tm.group.service.GroupInfoService;
import io.github.openlg.graphlib.Graph;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.tags.Tag;
import io.tapdata.pdk.apis.entity.QueryOperator;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.http.HttpStatus;
import org.springframework.web.context.request.async.WebAsyncTask;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;
import com.tapdata.tm.task.res.CpuMemoryService;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;


/**
 * @Date: 2021/11/03
 * @Description:
 */
@Tag(name = "Task", description = "Task相关接口")
@RestController
@Slf4j
@RequestMapping({"/api/Task", "/api/task"})
@Setter(onMethod_ = {@Autowired})
public class TaskController extends BaseController {
    private TaskService taskService;
    private FileSchemaRefreshService fileSchemaRefreshService;
    @Setter(onMethod_ = @Autowired, onParam_ = @Qualifier("FileSchemaReloadExecutor"))
    private AsyncTaskExecutor fileSchemaReloadExecutor;
    private MessageService messageService;
    private TransformSchemaAsyncService transformSchemaAsyncService;
    private TransformSchemaService transformSchemaService;
    private MetadataDefinitionService metadataDefinitionService;
    private DataSourceDefinitionService definitionService;
    private TaskCheckInspectService taskCheckInspectService;
    private TaskNodeService taskNodeService;
    private TaskSaveService taskSaveService;
    private SnapshotEdgeProgressService snapshotEdgeProgressService;
    @lombok.Setter(lombok.AccessLevel.NONE)
    @Autowired(required = false)
    private TaskThrottleExecutionGuardService taskThrottleExecutionGuardService;
    @lombok.Setter(lombok.AccessLevel.NONE)
    @Autowired(required = false)
    private com.tapdata.tm.throttle.service.TaskThrottleTelemetryAndRankingService taskThrottleTelemetryAndRankingService;

    public void setTaskThrottleTelemetryAndRankingService(
            com.tapdata.tm.throttle.service.TaskThrottleTelemetryAndRankingService taskThrottleTelemetryAndRankingService) {
        this.taskThrottleTelemetryAndRankingService = taskThrottleTelemetryAndRankingService;
    }
    private TaskRecordService taskRecordService;
    private WorkerService workerService;
    private UserService userService;
    private TaskErrorEventService taskErrorEventService;
    private CpuMemoryService cpuMemoryService;
    private GroupInfoService groupInfoService;
    private AlarmService alarmService;
    private AlarmReceiverAccess alarmReceiverAccess;
    @Autowired(required = false)
    private com.tapdata.tm.permissions.service.ObjectAccessGuard objectAccessGuard;

		private <T> T dataPermissionUnAuth(DataPermissionActionEnums actionEnums, List<DataPermissionActionEnums> need) {
			throw dataPermissionException(actionEnums, need);
		}

		private BizException dataPermissionException(
			DataPermissionActionEnums actionEnums,
			List<DataPermissionActionEnums> need
		) {
			return new BizException("insufficient.permissions",
				needAction(DataPermissionDataTypeEnums.Task, Collections.singletonList(actionEnums)),
				needAction(DataPermissionDataTypeEnums.Task, need));
		}

		private <T> T dataPermissionCheckOfMenu(UserDetail userDetail, String syncType, DataPermissionActionEnums actionEnums, Supplier<T> supplier) {
			DataPermissionMenuEnums menuEnums = DataPermissionMenuEnums.ofTaskSyncType(syncType);
			return DataPermissionHelper.check(userDetail, menuEnums, actionEnums, DataPermissionDataTypeEnums.Task, null, supplier,
				() -> dataPermissionUnAuth(actionEnums, Collections.singletonList(actionEnums)));
		}

		private <T> T dataPermissionCheckOfId(HttpServletRequest request, UserDetail userDetail, ObjectId id, DataPermissionActionEnums actionEnums, Supplier<T> supplier) {
			return dataPermissionCheckOfId(
				request,
				userDetail,
				id,
				actionEnums,
				supplier,
				() -> dataPermissionUnAuth(actionEnums, Collections.singletonList(actionEnums))
			);
		}

		private <T> T dataPermissionCheckOfId(
			HttpServletRequest request,
			UserDetail userDetail,
			ObjectId id,
			DataPermissionActionEnums actionEnums,
			Supplier<T> supplier,
			Supplier<T> unAuthSupplier
		) {
			return dataPermissionCheckOfId(userDetail, resolvePermissionTaskId(request, id), actionEnums, supplier, unAuthSupplier);
		}

		private ObjectId resolvePermissionTaskId(HttpServletRequest request, ObjectId id) {
			if (request == null) return id;
			return Optional.ofNullable(DataPermissionHelper.signDecode(request, id.toHexString()))
				.map(MongoUtils::toObjectId).orElse(id);
		}

		private <T> T dataPermissionCheckOfId(UserDetail userDetail, ObjectId id, DataPermissionActionEnums actionEnums,
				Supplier<T> supplier, Supplier<T> unAuthSupplier) {
			return DataPermissionHelper.checkOfQuery(
				userDetail,
				DataPermissionDataTypeEnums.Task,
				actionEnums,
				taskService.dataPermissionFindById(id, new Field()),
				(dto) -> DataPermissionMenuEnums.ofTaskSyncType(dto.getSyncType()),
				supplier,
				unAuthSupplier
			);
		}

		private List<MutiResponseMessage> dataPermissionCheckOfIds(
			HttpServletRequest request,
			UserDetail userDetail,
			List<ObjectId> ids,
			DataPermissionActionEnums actionEnums,
			Function<List<ObjectId>, List<MutiResponseMessage>> supplier
		) {
			List<MutiResponseMessage> responseMessages = new ArrayList<>();
			for (ObjectId id : ids) {
				responseMessages.addAll(dataPermissionCheckOfId(
					request,
					userDetail,
					id,
					actionEnums,
					() -> supplier.apply(Collections.singletonList(id)),
					() -> Collections.singletonList(batchError(
						id,
						dataPermissionException(actionEnums, Collections.singletonList(actionEnums))
					))
				));
			}
			return responseMessages;
		}

		private MutiResponseMessage batchError(ObjectId id, BizException e) {
			MutiResponseMessage responseMessage = new MutiResponseMessage();
			responseMessage.setId(id.toHexString());
			responseMessage.setCode(e.getErrorCode());
			responseMessage.setMessage(MessageUtil.getMessage(e.getErrorCode(), e.getArgs()));
			return responseMessage;
		}

	@GetMapping("/{currentId}/parent-task-sign")
	public ResponseMessage<String> dataPermissionTaskSign(@PathVariable String currentId, @RequestParam String parentId) {
			return success(DataPermissionHelper.signEncode(currentId, parentId));
	}

    /**
     * Create a new instance of the model and persist it into the data source
     *
     * @param task task
     * @return TaskDto
     */
    @Operation(summary = "Create a new instance of the model and persist it into the data source")
    @PostMapping
    @Audited(value = AuditAction.TASK_CREATE, objectId = "#result?.id", objectName = "#task.name")
    public ResponseMessage<TaskDto> save(@RequestBody TaskDto task) {
        UserDetail user = getLoginUser();

        task.setId(null);
        taskSaveService.supplementAlarm(task, user);
        return success(taskService.create(task, user));
    }

    /**
     * Patch an existing model instance or insert a new one into the data source
     *
     * @param task task
     * @return TaskDto
     */
    @Operation(summary = "Patch an existing model instance or insert a new one into the data source")
    @PatchMapping()
    @Audited(value = AuditAction.TASK_UPDATE, objectId = "#task.id", objectName = "#task.name")
    public ResponseMessage<TaskDto> update(HttpServletRequest request, @RequestBody TaskDto task) {
			UserDetail user = getLoginUser();
			TaskDto resultTask = dataPermissionCheckOfId(request, user, task.getId(), DataPermissionActionEnums.Edit, () -> {
				taskCheckInspectService.getInspectFlagDefaultFlag(task, user);
                // patch 仅修改 DAG，无需再次补全 Alarm
				// taskSaveService.supplementAlarm(task, user);
				task.setStatus(null);

				return taskService.updateById(task, user);
			});
			return success(resultTask);
		}

    /**
     * 获取数据开发列表
     * 同步任务类型
     * sync 同步任务 (即数据开发 )
     * migrate迁移  （ 即数据复制）
     * logCollector 挖掘任务
     *
     * @param filterJson filterJson
     * @return TaskDto
     */
    @Operation(summary = "获取数据开发列表")
    @GetMapping
    public ResponseMessage<Page<TaskDto>> find(@RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);

        if (filter == null) {
            filter = new Filter();
        }
        if ((null == filterJson || !filterJson.contains("limit")) && isAgentReq()) {
            filter.setLimit(10000);
        }

        UserDetail userDetail = getLoginUser();
        Where where = filter.getWhere();
        if (where == null) {
            where = new Where();
            filter.setWhere(where);
        }
        if (taskThrottleTelemetryAndRankingService != null
                && !taskThrottleTelemetryAndRankingService.applyThrottleStatusWhere(where)) {
            return success(new Page<>());
        }

        final Filter finalFilter = filter;
        Page<TaskDto> result = DataPermissionMenuEnums.checkAndSetFilter(
            userDetail, filter, DataPermissionActionEnums.View, () -> taskService.find(finalFilter, userDetail)
        );
        if (result != null) {
            if (objectAccessGuard != null) {
                result.setNodeTotal(objectAccessGuard.countNodeTasksIfAuthorized(userDetail, filter.getWhere(), null, false));
            }
            taskService.appendHeartbeatTaskRunning(result.getItems());
            // 接收人摘要要逐组解析，列表轮询和引擎拉取都很频繁，只在显式请求这两个字段时计算
            if (!isAgentReq() && requestsAlarmReceiverSummary(filter.getFields())) {
                alarmService.fillAlarmReceiverSummary(result.getItems());
            }
        }
        return success(result);
    }

    static boolean requestsAlarmReceiverSummary(Field fields) {
        if (fields == null) {
            return false;
        }
        for (String name : List.of("alarmReceiverStatus", "effectiveEmailCount")) {
            Object value = fields.get(name);
            if (Boolean.TRUE.equals(value) || "true".equals(String.valueOf(value))
                    || (value instanceof Number number && number.intValue() == 1)) {
                return true;
            }
        }
        return false;
    }


    @Operation(summary = "获取数据开发列表")
    @GetMapping("scanTask")
    public ResponseMessage<Page<TaskDto>> scanTask(@RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);

        if (filter == null) {
            filter = new Filter();
        }

        Page<TaskDto> taskDtoPage = taskService.scanTask(filter, getLoginUser());
        return success(taskDtoPage);
    }

    /**
     * Replace an existing model instance or insert a new one into the data source
     *
     * @param task task
     * @return TaskDto
     */
    @Operation(summary = "Replace an existing model instance or insert a new one into the data source")
    @PutMapping
    public ResponseMessage<TaskDto> put(@RequestBody TaskDto task) {
        return success(taskService.replaceOrInsert(task, getLoginUser()));
    }

    /**
     * Check whether a model instance exists in the data source
     *
     * @return map
     */
    @Operation(summary = "Check whether a model instance exists in the data source")
    @RequestMapping(value = "{id}", method = RequestMethod.HEAD)
    public ResponseMessage<HashMap<String, Boolean>> checkById(@PathVariable("id") String id) {
        long count = taskService.count(Where.where("_id", MongoUtils.toObjectId(id)), getLoginUser());
        HashMap<String, Boolean> existsValue = new HashMap<>();
        existsValue.put("exists", count > 0);
        return success(existsValue);
    }

    /**
     *web调用，修改任务属性
     * @param task task
     * @return TaskDto
     */
    @Operation(summary = "Patch attributes for a model instance and persist it into the data source")
    @PatchMapping("{id}")
    @Audited(value = AuditAction.TASK_UPDATE, objectId = "#id")
    public ResponseMessage<TaskDto> updateById(HttpServletRequest request, @PathVariable("id") String id, @RequestBody TaskDto task) {
			task.setId(MongoUtils.toObjectId(id));
			UserDetail user = getLoginUser();
			TaskDto taskDto = dataPermissionCheckOfId(request, user, task.getId(), DataPermissionActionEnums.Edit, () -> {
				taskCheckInspectService.getInspectFlagDefaultFlag(task, user);
				taskSaveService.supplementAlarm(task, user);
				task.setStatus(null);
				return taskService.updateById(task, user);
			});
			return success(taskDto);
		}


    /**
     *  编辑以一个已经存在的任务
     * @param task task
     * @return TaskDto
     */
    @Operation(summary = "编辑以一个已经存在的任务")
    @PatchMapping("confirm/{id}")
    @Audited(value = AuditAction.TASK_UPDATE, objectId = "#id")
    public ResponseMessage<TaskDto> confirmById(
			HttpServletRequest request,
			@PathVariable("id") String id,
			@RequestParam(value = "confirm", required = false, defaultValue = "false") Boolean confirm,
			@RequestBody TaskDto task
		) {
			task.setId(MongoUtils.toObjectId(id));
			UserDetail user = getLoginUser();

			TaskDto resultTask = dataPermissionCheckOfId(request, user, task.getId(), DataPermissionActionEnums.Edit, () -> {
				taskCheckInspectService.getInspectFlagDefaultFlag(task, user);
				taskSaveService.supplementAlarm(task, user);
				return taskService.confirmById(task, user, confirm);
			});
			return success(resultTask);
		}

    /**
     * 新增一个任务
     *
     * @param task task
     * @return TaskDto
     */
    @Operation(summary = "新增一个任务")
    @PatchMapping("confirm")
    @Audited(value = AuditAction.TASK_UPDATE, objectId = "#task.id", objectName = "#task.name")
    public ResponseMessage<TaskDto> confirmById(@RequestParam(value = "confirm", required = false, defaultValue = "false") Boolean confirm,
                                                @RequestBody TaskDto task) {
        UserDetail user = getLoginUser();
        taskSaveService.supplementAlarm(task, user);
        return success(taskService.confirmById(task, user, confirm));
    }

    /**
     * auto Patch attributes for a model instance and persist it into the data source
     *
     * @param task task
     * @return TaskDto
     */
    @Operation(summary = "Patch attributes for a model instance and persist it into the data source")
    @PatchMapping("confirmStart/{id}")
    @Audited(value = AuditAction.TASK_START, objectId = "#id")
    public ResponseMessage<TaskDto> confirmStart(@PathVariable("id") String id, @RequestParam(value = "confirm", required = false, defaultValue = "false") Boolean confirm,
                                                 @RequestBody TaskDto task) {
        task.setId(MongoUtils.toObjectId(id));
        UserDetail user = getLoginUser();

        TaskDto taskDto = taskService.confirmStart(task, user, confirm);

        return success(taskDto);
    }

    /**
     * collect task info to do performance analyze
     *
     * @param taskId taskId
     * @return tar file
     */
    @Operation(summary = "collect task info to do performance analyze")
    @PostMapping("analyze/{id}")
    public ResponseEntity<InputStreamResource> analyzeTask(
            HttpServletRequest request,
            @PathVariable("id") String taskId,
            HttpServletResponse response) throws IOException {
        return taskService.analyzeTask(request, response, taskId, getLoginUser());
    }

    /**
     * Find a model instance by {{id}} from the data source
     *
     * @param fieldsJson fieldsJson
     * @return TaskDto
     */
    @Operation(summary = "Find a model instance by {{id}} from the data source")
    @GetMapping("{id}")
    public ResponseMessage<TaskDto> findById(
			HttpServletRequest request,
			@PathVariable("id") String id,
			@RequestParam(value = "fields", required = false) String fieldsJson,
			@RequestParam(value = "taskRecordId", required = false) String taskRecordId
		) {
			Field fields = parseField(fieldsJson);
			UserDetail user = getLoginUser();
            ObjectId oid = MongoUtils.toObjectId(id);
            Field finalFields;
            if(null == fields){
                finalFields = new Field();
            }else{
                finalFields = fields;
            }
            finalFields.put("errorEvents.stacks",false);
            finalFields.put("attrs.SNAPSHOT_ORDER_LIST",false);
			TaskDto taskDto = dataPermissionCheckOfId(request, user, oid, DataPermissionActionEnums.View,
				() -> taskService.findById(oid, finalFields, user)
			);
			if (taskDto != null) {
				if (StringUtils.isNotBlank(taskRecordId) && !taskRecordId.equals(taskDto.getTaskRecordId())) {
					taskDto = taskRecordService.queryTask(taskRecordId, user.getUserId());
				}

				taskDto.setCreator(StringUtils.isNotBlank(user.getUsername()) ? user.getUsername() : user.getEmail());
				taskCheckInspectService.getInspectFlagDefaultFlag(taskDto, user);

				taskNodeService.checkFieldNode(taskDto, user);

				// set hostName;
				taskDto = workerService.setHostName(taskDto);

				// supplement startTime
				if (Objects.isNull(taskDto.getStartTime())) {
					TaskDto taskRecord = taskRecordService.queryTask(taskDto.getTaskRecordId(), user.getUserId());
					if (Objects.nonNull(taskRecord)) {
						taskDto.setStartTime(taskRecord.getStartTime());
					}
				}

				if (StringUtils.isNotBlank(taskDto.getCrontabScheduleMsg())) {
					taskDto.setCrontabScheduleMsg(MessageUtil.getMessage(taskDto.getCrontabScheduleMsg()));
				}
                taskService.checkSourceTimeDifference(taskDto,user);
                taskDto.setHeartbeatTaskRunning(taskService.getHeartbeatTaskRunningByTaskId(oid.toHexString()));
			}
			return success(taskDto);
		}

    /**
     * 获取任务详情
     *
     * @param fieldsJson fieldsJson
     * @return TaskDetailVo
     */
    @Operation(summary = "获取任务详情")
    @GetMapping("findTaskDetailById/{id}")
    public ResponseMessage<TaskDetailVo> findTaskDetailById(
        @PathVariable("id") String id,
        @RequestParam(value = "fields", required = false) String fieldsJson
    ) {
        Field fields = parseField(fieldsJson);
        UserDetail userDetail = getLoginUser();
        if (objectAccessGuard != null) {
            objectAccessGuard.requireTaskView(userDetail, id);
        }
        TaskDetailVo taskDetailVo = dataPermissionCheckOfId(null, userDetail, MongoUtils.toObjectId(id), DataPermissionActionEnums.View,
                () -> taskService.findTaskDetailById(id, fields, userDetail));
        if (taskDetailVo != null) {
            taskDetailVo.setHeartbeatTaskRunning(taskService.getHeartbeatTaskRunningByTaskId(id));
        }
        return success(taskDetailVo);
    }

    /**
     * 查询编辑的任务版本，如果temp存在则返回temp的信息
     *
     * @param fieldsJson fieldsJson
     * @return TaskDto
     */
    @Operation(summary = "查询编辑的任务版本，如果temp存在则返回temp的信息")
    @GetMapping("edit/{id}")
    public ResponseMessage<TaskDto> findEditDataById(@PathVariable("id") String id,
                                                     @RequestParam(value = "fields", required = false) String fieldsJson) {
        Field fields = parseField(fieldsJson);
        UserDetail userDetail = getLoginUser();
        TaskDto taskDto = dataPermissionCheckOfId(null, userDetail, MongoUtils.toObjectId(id), DataPermissionActionEnums.View,
                () -> taskService.findById(MongoUtils.toObjectId(id), fields, userDetail));
//        if (taskDto != null) {
//            if (taskDto.getTemp() != null) {
//                taskDto.setDag(taskDto.getTemp());
//                taskDto.setTemp(null);
//            }
//        }
        return success(taskDto);
    }

    /**
     * Replace attributes for a model instance and persist it into the data source.
     *
     * @param task task
     * @return TaskDto
     */
    @Operation(summary = "Replace attributes for a model instance and persist it into the data source.")
    @PutMapping("{id}")
    @Audited(value = AuditAction.TASK_UPDATE, objectId = "#id")
    public ResponseMessage<TaskDto> replceById(HttpServletRequest request, @PathVariable("id") String id,
            @RequestBody TaskDto task) {
        return replaceTaskWithEditPermission(id, task);
    }

    /**
     * Replace attributes for a model instance and persist it into the data source.
     *
     * @param task task
     * @return TaskDto
     */
    @Operation(summary = "Replace attributes for a model instance and persist it into the data source.")
    @PostMapping("{id}/replace")
    @Audited(value = AuditAction.TASK_UPDATE, objectId = "#id")
    public ResponseMessage<TaskDto> replaceById2(HttpServletRequest request, @PathVariable("id") String id,
            @RequestBody TaskDto task) {
        return replaceTaskWithEditPermission(id, task);
    }


    private ResponseMessage<TaskDto> replaceTaskWithEditPermission(String id, TaskDto task) {
        UserDetail user = getLoginUser();
        // A parent signature must never redirect a replacement or authorize a different task.
        ObjectId taskId = MongoUtils.toObjectId(id);
        var action = DataPermissionActionEnums.Edit;
        return success(dataPermissionCheckOfId(user, taskId, action, () -> taskService.replaceById(taskId, task, user),
                () -> dataPermissionUnAuth(action, Collections.singletonList(action))));
    }

    /**
     * Delete a model instance by {{id}} from the data source
     *
     * @param id id
     * @return TaskDto
     */
    @Operation(summary = "Delete a model instance by {{id}} from the data source")
    @DeleteMapping("{id}")
    @Audited(value = AuditAction.TASK_DELETE, objectId = "#id")
    public ResponseMessage<Void> delete(HttpServletRequest request, @PathVariable("id") String id) {
        UserDetail userDetail = getLoginUser();
        ObjectId objectId = MongoUtils.toObjectId(id);
        dataPermissionCheckOfId(request, userDetail, objectId, DataPermissionActionEnums.Delete, () -> {
            taskService.remove(objectId, userDetail);
            groupInfoService.removeResourceReferences(Collections.singletonList(id), userDetail);
            return null;
        });
        return success();
    }

    /**
     * Check whether a model instance exists in the data source
     *
     * @param id id
     * @return TaskDto
     */
    @Operation(summary = "Check whether a model instance exists in the data source")
    @GetMapping("{id}/exists")
    public ResponseMessage<HashMap<String, Boolean>> checkById1(@PathVariable("id") String id) {
        long count = taskService.count(Where.where("_id", MongoUtils.toObjectId(id)), getLoginUser());
        HashMap<String, Boolean> existsValue = new HashMap<>();
        existsValue.put("exists", count > 0);
        return success(existsValue);
    }

    /**
     * Count instances of the model matched by where from the data source
     *
     * @param whereJson whereJson
     * @return map
     */
    @Operation(summary = "Count instances of the model matched by where from the data source")
    @GetMapping("count")
    public ResponseMessage<HashMap<String, Long>> count(@RequestParam("where") String whereJson) {
        Where where = parseWhere(whereJson);
        if (where == null) {
            where = new Where();
        }
        UserDetail userDetail = getLoginUser();
        Filter filter = new Filter(where);
        Where finalWhere = where;
        long count = DataPermissionMenuEnums.checkAndSetFilter(
                userDetail, filter, DataPermissionActionEnums.View, () -> taskService.count(finalWhere, userDetail));
        HashMap<String, Long> countValue = new HashMap<>();
        countValue.put("count", count);
        return success(countValue);
    }

    /**
     * Find first instance of the model matched by filter from the data source.
     *
     * @param filterJson filterJson
     * @return TaskDto
     */
    @Operation(summary = "Find first instance of the model matched by filter from the data source.")
    @GetMapping("findOne")
    public ResponseMessage<TaskDto> findOne(
            @Parameter(in = ParameterIn.QUERY,
                    description = "Filter defining fields, where, sort, skip, and limit - must be a JSON-encoded string (`{\"where\":{\"something\":\"value\"},\"field\":{\"something\":true|false},\"sort\": [\"name desc\"],\"page\":1,\"size\":20}`)."
            )
            @RequestParam(value = "filter", required = false) String filterJson) {
        Filter filter = parseFilter(filterJson);
        if (filter == null) {
            filter = new Filter();
        }
        Where where = filter.getWhere();
        Boolean deleted = (Boolean) where.get("is_deleted");
        if (deleted == null) {
            where.put("is_deleted", false);
        }
        UserDetail userDetail = getLoginUser();
        Filter finalFilter = filter;
        return success(DataPermissionMenuEnums.checkAndSetFilter(
                userDetail, finalFilter, DataPermissionActionEnums.View, () -> taskService.findOne(finalFilter, userDetail)));
    }

    /**
     * Update instances of the model matched by {{where}} from the data source.
     *
     * @param whereJson whereJson
     * @return map
     */
    @Operation(summary = "Update instances of the model matched by {{where}} from the data source")
    @PostMapping("update")
    public ResponseMessage<Map<String, Long>> updateByWhere(@RequestParam("where") String whereJson, @RequestBody String reqBody) {
//        log.info("subTask updateByWhere, whereJson:{},reqBody:{}",whereJson,reqBody);
        Where where = parseWhere(whereJson);
        Document update = Document.parse(reqBody);
        boolean contains$ = update.keySet().stream().anyMatch(s -> s.startsWith("$"));
        if (!contains$) {
            Document _body = new Document();
            _body.put("$set", update);
            update = _body;
        } else if (update.containsKey("$set")) {
           Document ping = (Document) update.get("$set");
           if (ping.containsKey("pingTime")) {
               ping.put("pingTime", System.currentTimeMillis());
           }
        }

        UserDetail userDetail;
        TaskDto existingTask = null;
        String resolvedTaskId = null;
        if (where.containsKey("_id") || where.containsKey("id")) {
            Object objectId = where.containsKey("_id") ? where.get("_id") : where.get("id");
            resolvedTaskId = objectId instanceof Map
                    ? ((Map) objectId).get("$oid").toString()
                    : objectId.toString();
            existingTask = taskService.findByTaskId(new ObjectId(resolvedTaskId), "_id", "user_id", "name");
            Assert.notNull(existingTask, "task not found");
            userDetail = userService.loadUserById(new ObjectId(existingTask.getUserId()));
        } else {
            userDetail = getLoginUser();
        }


        long count = taskService.updateByWhere(where, update, userDetail);
        HashMap<String, Long> countValue = new HashMap<>();
        countValue.put("count", count);

        Object id = where.get("_id");

        //更新完任务，addMessage
        try {
            String status = update.getString("status");
            if (StringUtils.isNotEmpty(status) && null != id) {
                String idString = resolvedTaskId != null ? resolvedTaskId : id.toString();
                TaskDto taskDto = existingTask != null ? existingTask : taskService.findByTaskId(MongoUtils.toObjectId(idString), "_id", "name");
                String name = taskDto.getName();
                log.info("subtask addMessage ,id :{},name :{},status:{}  ", idString, name, status);
                if ("error".equals(status)) {

                    messageService.addMigration(name, idString, MsgTypeEnum.STOPPED_BY_ERROR, Level.ERROR, userDetail);
                } else if ("running".equals(status)) {
                    messageService.addMigration(name, idString, MsgTypeEnum.CONNECTED, Level.INFO, userDetail);
                }
            }
        } catch (Exception e) {
            log.error("任务状态添加 message 异常",e);
        }
        return success(countValue);
    }

    /**
     * Update an existing model instance or insert a new one into the data source based on the where criteria.
     *
     * @param whereJson whereJson
     * @return TaskDto
     */
    @Operation(summary = "Update an existing model instance or insert a new one into the data source based on the where criteria.")
    @PostMapping("upsertWithWhere")
    public ResponseMessage<TaskDto> upsertByWhere(@RequestParam("where") String whereJson, @RequestBody TaskDto task) {
        Where where = parseWhere(whereJson);
        return success(taskService.upsertByWhere(where, task, getLoginUser()));
    }


    @Operation(summary = "运行时信息接口")
    @GetMapping("runtimeInfo/{taskId}")
    public ResponseMessage<RunTimeInfo> runtimeInfo(@PathVariable("taskId") String taskId
            , @RequestParam(value = "endTime", required = false) Long endTime) {
        return success(taskService.runtimeInfo(MongoUtils.toObjectId(taskId), endTime, getLoginUser()));

    }


    @GetMapping("view/sync/overview/{taskId}")
    public ResponseMessage<FullSyncVO> syncOverview(@PathVariable("taskId") String taskId) {
        requireTaskDetailView(taskId);
        return success(snapshotEdgeProgressService.syncOverview(taskId));
    }

    @GetMapping("view/sync/table/{taskId}")
    public ResponseMessage<Page<TableStatus>> syncTableView(@PathVariable("taskId") String subTaskId,
                                                            @RequestParam(value = "skip", required = false, defaultValue = "0") Long skip,
                                                            @RequestParam(value = "limit", required = false, defaultValue = "20") Integer limit) {
        requireTaskDetailView(subTaskId);
        return success(snapshotEdgeProgressService.syncTableView(subTaskId, skip, limit));
    }

    private void requireTaskDetailView(String taskId) {
        UserDetail userDetail = getLoginUser();
        if (objectAccessGuard != null) {
            objectAccessGuard.requireTaskView(userDetail, taskId);
        } else if (userDetail == null || !userDetail.isRoot()) {
            dataPermissionCheckOfId(null, userDetail, MongoUtils.toObjectId(taskId), DataPermissionActionEnums.View, () -> Boolean.TRUE);
        }
    }

//    @GetMapping("view/increase/{taskId}")
//    public ResponseMessage<List<IncreaseSyncVO>> increaseView(@PathVariable("taskId") String taskId,
//                                                              @RequestParam(value = "skip", required = false, defaultValue = "0") Long skip,
//                                                              @RequestParam(value = "limit", required = false, defaultValue = "20") Integer limit) {
//        return success(taskService.increaseView(taskId, getLoginUser()));
//    }

    @PostMapping("increase/clear/{taskId}")
    @Audited(value = AuditAction.TASK_UPDATE, objectId = "#taskId", summary = "'increase clear'")
    public ResponseMessage<List<IncreaseSyncVO>> increaseClear(@PathVariable("taskId") String taskId,
                                                               @RequestParam("srcNode") String srcNode,
                                                               @RequestParam("tgtNode") String tgtNode) {
        taskService.increaseClear(MongoUtils.toObjectId(taskId), srcNode, tgtNode, getLoginUser());
        return success();
    }

    @PostMapping("increase/backtracking/{taskId}")
    @Audited(value = AuditAction.TASK_UPDATE, objectId = "#taskId", summary = "'increase backtracking'")
    public ResponseMessage<List<IncreaseSyncVO>> increaseBacktracking(@PathVariable("taskId") String taskId,
                                                                      @RequestParam("srcNode") String srcNode,
                                                                      @RequestParam("tgtNode") String tgtNode,
                                                                      @RequestBody TaskDto.SyncPoint point) {
        taskService.increaseBacktracking(MongoUtils.toObjectId(taskId), srcNode, tgtNode, point, getLoginUser());
        return success();

    }

    @Operation(summary = "复制同步任务")
    @PutMapping("copy/{id}")
    @Audited(value = AuditAction.TASK_COPY, objectId = "#id")
    public ResponseMessage<TaskDto> copy(HttpServletRequest request, @PathVariable("id") String id) {
			UserDetail userDetail = getLoginUser();
			ObjectId objectId = MongoUtils.toObjectId(id);
			TaskDto taskDto = dataPermissionCheckOfId(request, userDetail, objectId, DataPermissionActionEnums.View, () -> {
				return taskService.copy(objectId, userDetail);
			});
			return success(taskDto);
    }


    @Operation(summary = "启动同步任务")
    @PutMapping("start/{id}")
    @Audited(value = AuditAction.TASK_START, objectId = "#id")
    public ResponseMessage<Void> start(HttpServletRequest request, @PathVariable("id") String id) {
			UserDetail userDetail = getLoginUser();
			ObjectId objectId = MongoUtils.toObjectId(id);
			dataPermissionCheckOfId(request, userDetail, objectId, DataPermissionActionEnums.Start, () -> {
				taskService.clearAgentAffinityForManualStart(objectId, userDetail);
				taskService.start(objectId, userDetail);
				return null;
			});
			return success();
		}

    @Operation(summary = "暂停同步任务")
    //@PutMapping("pause/{id}")
    @Audited(value = AuditAction.TASK_STOP, objectId = "#id", alternateWhen = "#force", alternate = AuditAction.TASK_FORCE_STOP)
    public ResponseMessage<Void> pause(
			HttpServletRequest request,
			@PathVariable("id") String id,
			@RequestParam(value = "force", defaultValue = "false") Boolean force
		) {
			UserDetail userDetail = getLoginUser();
			ObjectId objectId = MongoUtils.toObjectId(id);
			dataPermissionCheckOfId(request, userDetail, objectId, DataPermissionActionEnums.Stop, () -> {
				taskService.pause(objectId, userDetail, force);
				return null;
			});
			return success();
		}

    @Operation(summary = "重置同步任务")
    @PutMapping("renew/{id}")
    @Audited(value = AuditAction.TASK_RESET, objectId = "#id")
    public ResponseMessage<Void> renew(HttpServletRequest request, @PathVariable("id") String id) {
			UserDetail userDetail = getLoginUser();
			ObjectId objectId = MongoUtils.toObjectId(id);
			dataPermissionCheckOfId(request, userDetail, objectId, DataPermissionActionEnums.Reset, () -> {
				taskService.renew(objectId, userDetail);
				return null;
			});
			return success();
		}

    @Operation(summary = "停止同步任务")
    @PutMapping("stop/{id}")
    @Audited(value = AuditAction.TASK_STOP, objectId = "#id", alternateWhen = "#force", alternate = AuditAction.TASK_FORCE_STOP)
    public ResponseMessage<TaskDto> stop(
			HttpServletRequest request,
			@PathVariable("id") String id,
			@RequestParam(value = "force", defaultValue = "false") Boolean force
		) {
			UserDetail userDetail = getLoginUser();
			ObjectId objectId = MongoUtils.toObjectId(id);
			dataPermissionCheckOfId(request, userDetail, objectId, DataPermissionActionEnums.Stop, () -> {
				taskService.pause(objectId, userDetail, force);
				return null;
			});
			return success();
		}

    @Operation(summary = "系统后台停止同步任务")
    @PostMapping("systemStop/{id}")
    public ResponseMessage<TaskDto> systemStop(
            HttpServletRequest request,
            @PathVariable("id") String id,
            @RequestParam(value = "force", defaultValue = "false") Boolean force
    ) {
        UserDetail userDetail = getLoginUser();
        ObjectId objectId = MongoUtils.toObjectId(id);
        dataPermissionCheckOfId(request, userDetail, objectId, DataPermissionActionEnums.Stop, () -> {
            taskService.pause(objectId, userDetail, force);
            return null;
        });
        return success();
    }

    @Operation(summary = "子任务已经成功运行回调接口")
    @PostMapping("running/{id}")
    public ResponseMessage<TaskOpResp> running(@PathVariable("id") String id,
                                               @RequestParam(value = "agentId", required = false) String agentId,
                                               @RequestParam(value = "taskRecordId", required = false) String taskRecordId) {
        log.info("subTask running status report by http, id = {}, agentId = {}, taskRecordId = {}", id, agentId, taskRecordId);
        TaskDto taskDto = taskService.findById(MongoUtils.toObjectId(id));
        Assert.notNull(taskDto, "task is empty");
        UserDetail userDetail = userService.loadUserById(new ObjectId(taskDto.getUserId()));

        String successId = taskService.running(MongoUtils.toObjectId(id), userDetail, agentId, taskRecordId);
        TaskOpResp taskOpResp = new TaskOpResp();
        if (StringUtils.isNotBlank(successId)) {
            taskOpResp = new TaskOpResp(successId);
        }

        return success(taskOpResp);
    }

    /**
     * 收到任务运行失败的消息
     * @param id
     */
    @Operation(summary = "任务运行失败回调接口")
    @PostMapping("runError/{id}")
    public ResponseMessage<TaskOpResp> runError(@PathVariable("id") String id, @RequestParam(value = "errMsg", required = false) String errMsg,
                                                @RequestParam(value = "errStack", required = false) String errStack,
                                                @RequestParam(value = "agentId", required = false) String agentId,
                                                @RequestParam(value = "taskRecordId", required = false) String taskRecordId) {
        log.info("subTask error status report by http, id = {}, agentId = {}, taskRecordId = {}", id, agentId, taskRecordId);
        TaskDto taskDto = taskService.findById(MongoUtils.toObjectId(id));
        Assert.notNull(taskDto, "task is empty");
        UserDetail userDetail = userService.loadUserById(new ObjectId(taskDto.getUserId()));

        String successId = taskService.runError(MongoUtils.toObjectId(id), userDetail, errMsg, errStack, agentId, taskRecordId);
        TaskOpResp taskOpResp = new TaskOpResp();
        if (StringUtils.isNotBlank(successId)) {
            taskOpResp = new TaskOpResp(successId);
        }

        return success(taskOpResp);
    }


    /**
     * 收到任务运行完成的消息
     * @param id
     */
    @Operation(summary = "任务执行完成回调接口")
    @PostMapping("complete/{id}")
    public ResponseMessage<TaskOpResp> complete(@PathVariable("id") String id,
                                                @RequestParam(value = "agentId", required = false) String agentId,
                                                @RequestParam(value = "taskRecordId", required = false) String taskRecordId) {
        log.info("subTask complete status report by http, id = {}, agentId = {}, taskRecordId = {}", id, agentId, taskRecordId);
        TaskDto taskDto = taskService.findById(MongoUtils.toObjectId(id));
        Assert.notNull(taskDto, "task is empty");
        UserDetail userDetail = userService.loadUserById(new ObjectId(taskDto.getUserId()));

        String successId = taskService.complete(MongoUtils.toObjectId(id), userDetail, agentId, taskRecordId);
        TaskOpResp taskOpResp = new TaskOpResp();
        if (StringUtils.isNotBlank(successId)) {
            taskOpResp = new TaskOpResp(successId);
        }

        return success(taskOpResp);
    }


    /**
     * 收到任务已经停止的消息
     * @param id
     */
    @Operation(summary = "停止成功回调接口")
    @PostMapping("stopped/{id}")
    public ResponseMessage<TaskOpResp> stopped(@PathVariable("id") String id,
                                               @RequestParam(value = "agentId", required = false) String agentId,
                                               @RequestParam(value = "taskRecordId", required = false) String taskRecordId) {
        log.info("subTask stopped status report by http, id = {}, agentId = {}, taskRecordId = {}", id, agentId, taskRecordId);
        TaskDto taskDto = taskService.findById(MongoUtils.toObjectId(id));
        Assert.notNull(taskDto, "task is empty");
        UserDetail userDetail = userService.loadUserById(new ObjectId(taskDto.getUserId()));

        String successId = taskService.stopped(MongoUtils.toObjectId(id), userDetail, agentId, taskRecordId);
        TaskOpResp taskOpResp = new TaskOpResp();
        if (StringUtils.isNotBlank(successId)) {
            taskOpResp = new TaskOpResp(successId);
        }

        return success(taskOpResp);
    }


    /**
     * 重置任务接口
     * @param id
     */
    @Operation(summary = "重置任务接口")
    @PostMapping("renew/{id}")
    @Audited(value = AuditAction.TASK_RESET, objectId = "#id")
    public ResponseMessage<Void> renew(
			HttpServletRequest request,
			@PathVariable("id") String id,
			@RequestParam(value = "force", defaultValue = "false") Boolean force
		) {
			UserDetail userDetail = getLoginUser();
			ObjectId objectId = MongoUtils.toObjectId(id);
			dataPermissionCheckOfId(request, userDetail, objectId, DataPermissionActionEnums.Reset, () -> {
				taskService.renew(objectId, userDetail);
				return null;
			});
			return success();
		}


    /**
     * 更新子任务的node跟任务中的node
     * @param taskId 子任务id
     * @param nodeId nodeId
     * @param reqBody 更新的参数
     * @return
     */
    @Operation(summary = "更新子任务的node跟任务中的node")
    @PostMapping("node/{taskId}/{nodeId}")
    public ResponseMessage<Void> updateNode(@PathVariable("taskId") String taskId, @PathVariable("nodeId") String nodeId, @RequestBody String reqBody) {
        Document update = Document.parse(reqBody);
        if (!update.containsKey("$set") && !update.containsKey("$setOnInsert") && !update.containsKey("$unset")) {
            Document _body = new Document();
            _body.put("$set", update);
            update = _body;
        }
        UserDetail user = getLoginUser();
        ObjectId id = MongoUtils.toObjectId(taskId);
        Document nodeUpdate = update;
        return withTaskEditPermission(user, id, () -> taskService.updateNode(id, nodeId, nodeUpdate, user));
    }




    @GetMapping("byCacheName/{cacheName}")
    public ResponseMessage<TaskDto> findByCacheName(@PathVariable("cacheName") String cacheName) {
        return success(taskService.findByCacheName(cacheName, getLoginUser()));
    }


    @GetMapping("history")
    public ResponseMessage<TaskDto> queryHistory(@RequestParam("id") String id, @RequestParam("time") Long time) {
        TaskDto taskDto  = taskService.findByVersionTime(id, time);
        return success(taskDto);
    }

    @DeleteMapping("history")
    @Audited(value = AuditAction.TASK_UPDATE, objectId = "#id", summary = "'clean history'")
    public ResponseMessage<TaskDto> cleanHistory(@RequestParam("id") String id, @RequestParam("time") Long time) {
        taskService.clean(id, time);
        return success();
    }

    @PutMapping("batchStart")
    @Audited(value = AuditAction.TASK_START, objectId = "#taskIds")
    public ResponseMessage<List<MutiResponseMessage>> batchStart(@RequestParam("taskIds") List<String> taskIds,
																																 @RequestParam(value = "syncType", required = false) String syncType,
                                                                 HttpServletRequest request,
                                                                 HttpServletResponse response) {
			UserDetail userDetail = getLoginUser();
			List<ObjectId> taskObjectIds = taskIds.stream().map(MongoUtils::toObjectId).collect(Collectors.toList());
            syncType = resolveSyncType(syncType, taskObjectIds);
			List<MutiResponseMessage> responseMessages = dataPermissionCheckOfMenu(userDetail, syncType, DataPermissionActionEnums.Start,
				() -> {
					taskService.clearAgentAffinityForManualStart(taskObjectIds, userDetail);
					return taskService.batchStart(taskObjectIds, userDetail, request, response);
				}
			);
			return success(responseMessages);
		}

    @PutMapping("batchStop")
    @Audited(value = AuditAction.TASK_STOP, objectId = "#taskIds")
    public ResponseMessage<List<MutiResponseMessage>> batchStop(@RequestParam("taskIds") List<String> taskIds,
																																@RequestParam(value = "syncType", required = false) String syncType,
                                                                HttpServletRequest request,
                                                                HttpServletResponse response) {
			UserDetail userDetail = getLoginUser();
			List<ObjectId> taskObjectIds = taskIds.stream().map(MongoUtils::toObjectId).collect(Collectors.toList());
			List<MutiResponseMessage> responseMessages = dataPermissionCheckOfIds(request, userDetail, taskObjectIds, DataPermissionActionEnums.Stop,
				ids -> taskService.batchStop(ids, userDetail, request, response)
			);

			//add message
			List<ObjectId> stoppedTaskIds = responseMessages.stream()
				.filter(message -> ResponseMessage.OK.equals(message.getCode()))
				.map(MutiResponseMessage::getId)
				.filter(StringUtils::isNotBlank)
				.map(MongoUtils::toObjectId)
				.collect(Collectors.toList());
			List<TaskEntity> taskEntityList = taskService.findByIds(stoppedTaskIds);
			try {
				if (CollectionUtils.isNotEmpty(taskEntityList)) {
					for (TaskEntity task : taskEntityList) {
                        if (SyncType.MIGRATE.getValue().equals(task.getSyncType())) {
                            messageService.addMigration(task.getName(), task.getId().toString(), MsgTypeEnum.PAUSED, Level.INFO, getLoginUser());
                        } else if (SyncType.SYNC.getValue().equals(task.getSyncType())) {
                            messageService.addSync(task.getName(), task.getId().toString(), MsgTypeEnum.PAUSED, "",Level.INFO, getLoginUser());
                        }
					}
				}
			} catch (Exception e) {
				log.warn("add migration message error");
			}
			return success(responseMessages);
		}

    @DeleteMapping("batchDelete")
    @Audited(value = AuditAction.TASK_DELETE, objectId = "#taskIds")
    public ResponseMessage<List<MutiResponseMessage>> batchDelete(@RequestParam("taskIds") List<String> taskIds,
																																	@RequestParam(value = "syncType", required = false) String syncType,
																																	HttpServletRequest request,
																																	HttpServletResponse response) {
			UserDetail userDetail = getLoginUser();
			List<ObjectId> taskObjectIds = taskIds.stream().map(MongoUtils::toObjectId).collect(Collectors.toList());
			List<MutiResponseMessage> responseMessages = dataPermissionCheckOfIds(request, userDetail, taskObjectIds, DataPermissionActionEnums.Delete,
				ids -> taskService.batchDelete(ids, userDetail, request, response)
			);
			List<String> removedTaskIds = responseMessages.stream()
				.filter(message -> ResponseMessage.OK.equals(message.getCode()))
				.map(MutiResponseMessage::getId)
				.filter(StringUtils::isNotBlank)
				.collect(Collectors.toList());
			if (CollectionUtils.isNotEmpty(removedTaskIds)) {
				groupInfoService.removeResourceReferences(removedTaskIds, userDetail);
			}
			return success(responseMessages);
		}

    @Operation(summary = "重置任务接口")
    @PatchMapping("batchRenew")
    @Audited(value = AuditAction.TASK_RESET, objectId = "#taskIds")
    public ResponseMessage<List<MutiResponseMessage>> batchRenew(@RequestParam("taskIds") List<String> taskIds,
																																 @RequestParam(value = "syncType", required = false) String syncType,
																																 HttpServletRequest request,
																																 HttpServletResponse response) {
			UserDetail userDetail = getLoginUser();
			List<ObjectId> taskObjectIds = taskIds.stream().map(MongoUtils::toObjectId).collect(Collectors.toList());
			List<MutiResponseMessage> responseMessages = dataPermissionCheckOfIds(request, userDetail, taskObjectIds, DataPermissionActionEnums.Reset,
					ids -> taskService.batchRenew(ids, userDetail, request, response)
				);

			return success(responseMessages);
		}

    @GetMapping("search/logCollector")
    public ResponseMessage<LogCollectorResult> searchLogCollector(@RequestParam("key") String key) {
        return success(taskService.searchLogCollector(key));
    }

    /**
     * 模型推演
     */
    @PostMapping("/metadata")
    public ResponseMessage<List<SchemaTransformerResult>> transformSchema(@RequestBody TaskDto taskDto) {

        if (taskDto.getDag() == null || taskDto.getDag().getSources() == null || taskDto.getDag().getSources().size() == 0) {
            return success(Collections.emptyList());
        }

        ObjectId taskDtoId = taskDto.getId();
        TaskDto saved = null;
        if (Objects.nonNull(taskDtoId)) {
            saved = taskService.findById(taskDtoId);
            if (saved != null) {
                taskDto.setSyncType(saved.getSyncType());
                taskDto.setType(saved.getType());
            }
        }

        DAG dag = taskDto.getDag();
        if (dag != null) {
            List<Node> nodes = dag.getNodes();
            if (CollectionUtils.isNotEmpty(nodes)) {
                for (Node node : nodes) {
                    if (node instanceof DatabaseNode) {
                        DatabaseNode databaseNode = ((DatabaseNode) node);

                        if ("all".equals(taskDto.getRollback())) {
                            databaseNode.setFieldProcess(null);
                        } else if (StringUtils.isNotBlank(taskDto.getRollbackTable())) {
                            List<FieldProcess> fieldProcess = databaseNode.getFieldProcess();
                            for (FieldProcess process : fieldProcess) {
                                if (process.getTableName().equals(taskDto.getRollbackTable())) {
                                    fieldProcess.remove(process);
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }

        UserDetail user = getLoginUser();
        if (TransformSchemaService.hasFileSource(dag)) {
            return success(transformSchemaService.previewFileTask(taskDto, user, saved == null ? null : saved.getDag()));
        }
        if (TaskDto.SYNC_TYPE_MIGRATE.equals(taskDto.getSyncType())) {
            transformSchemaAsyncService.transformSchema(taskDto, user, taskDtoId);
        } else {
            transformSchemaService.transformSchema(taskDto, user);
        }
        return success();

    }


    @PostMapping("/tranModelVersionControl")
    public ResponseMessage<Map<String, Boolean>> tranModelVersionControl(@RequestBody TranModelReqDto reqDto) {

        List<DatabaseNode> nodes = reqDto.getNodes();

        Graph<DatabaseNode, String> graph = new Graph<>();
        for (DatabaseNode node : nodes) {
            graph.setNode(node.getId(), node);
            if (node.getInputLanes() != null && node.getInputLanes().size() > 0) {
                for (String inputLane : node.getInputLanes()) {
                    graph.setEdge(inputLane, node.getId());
                }
            }
            if (node.getOutputLanes() != null && node.getOutputLanes().size() > 0) {
                for (String output : node.getOutputLanes()) {
                    graph.setEdge(node.getId(), output);
                }
            }
        }

        //a -> b -> c
        //d -> g

        Stream<Graph<DatabaseNode, String>> graphList;
        if (reqDto.getNodeId() != null) {
            graphList = graph.components().stream().filter(g -> g.hasNode(reqDto.getNodeId()));
        } else {
            graphList = graph.components().stream();
        }

        Map<String, Boolean> result = new HashMap<>();
        graphList.forEach(subGraph -> {
            AtomicBoolean subDagSupportMapping = new AtomicBoolean(true);
            for (String nodeId : subGraph.getNodes()) {
                DatabaseNode node = subGraph.getNode(nodeId);
                if (node.getDatabaseType() != null) {
                    DataSourceDefinitionDto definitionDto = definitionService.getByDataSourceType(node.getDatabaseType(), getLoginUser());

                    if (definitionDto == null) {
                        subDagSupportMapping.set(false);
                        break;
                    }
                }
            }
            subGraph.getSinks().forEach(id -> result.put(id, subDagSupportMapping.get()));
        });

        return success(result);
    }


    @Operation(summary = "Task Dashboard")
    @GetMapping("/dashboard")
    public ResponseMessage<TaskDashboardVo> dashboard(@RequestParam(required = false) String type,
                                                      @RequestParam(required = false) Long step,
                                                      @RequestParam(required = false) String dashboardType,
                                                      @RequestParam(required = false) Integer top,
                                                      @RequestParam(required = false) String physicalNodeId,
                                                      @RequestParam(required = false) Long startAt,
                                                      @RequestParam(required = false) Long endAt,
                                                      @RequestParam(required = false) Integer trendSchemaVersion) {
        return success(taskService.dashboard(getLoginUser(), type, step, dashboardType, top,
                physicalNodeId, startAt, endAt, trendSchemaVersion));
    }

    @Operation(summary = "Task Dashboard trend nodes")
    @GetMapping("/dashboard/nodes")
    public ResponseMessage<List<TaskDashboardVo.NodeOption>> dashboardNodes() {
        return success(taskService.dashboardNodes(getLoginUser()));
    }


    /**
     * @return true 重复名称， false 不重复
     */
    @Operation(summary = "check task repeat name")
    @PostMapping("checkName")
    public ResponseMessage<Boolean> checkName(@RequestBody CheckNameReq req) {

        if (StringUtils.isBlank(req.getName())) {
            return success(true);
        }

        ObjectId objectId = null;
        if (StringUtils.isNotBlank(req.getId())) {
            objectId = MongoUtils.toObjectId(req.getId());
        }
        return success(taskService.checkTaskNameNotError(req.getName(), getLoginUser(), objectId));
    }

    @Operation(summary = "任务导出")
    @GetMapping("batch/load")
    @Audited(value = AuditAction.TASK_EXPORT, objectId = "#taskId")
    public void batchLoadTasks(@RequestParam("taskId") List<String> taskId, HttpServletResponse response) {
        taskService.batchLoadTask(response, taskId, getLoginUser());
    }

    @Operation(summary = "任务导入")
    @PostMapping(path = "batch/import", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    @Audited(value = AuditAction.TASK_IMPORT, summary = "#file.originalFilename")
    public ResponseMessage<Void> upload(@RequestParam(value = "file") MultipartFile file,
                                        @RequestParam(value = "cover", required = false, defaultValue = "false") boolean cover,
                                        @RequestParam(value = "importMode", required = false, defaultValue = "import_as_copy") String importMode,
                                        @RequestParam(value = "listtags", required = false) String listtags,
                                        @RequestParam(value = "source", required = false, defaultValue = "") String source,
                                        @RequestParam(value = "sink", required = false, defaultValue = "") String sink) throws IOException {
        List<String> tags = Lists.newArrayList();
        if (StringUtils.isNoneBlank(listtags)) {
            tags = JSON.parseArray(listtags, String.class);
        }

        ImportModeEnum importModeEnum = ImportModeEnum.fromValue(importMode);

        if (Objects.requireNonNull(file.getOriginalFilename()).endsWith("json.gz")) {
            taskService.batchUpTask(file, getLoginUser(), cover, importModeEnum, tags);
        }
        if (Objects.requireNonNull(file.getOriginalFilename()).endsWith("relmig")) {
            taskService.importRmProject(file, getLoginUser(), importModeEnum, tags, source, sink);
        }
        return success();
    }


    @Operation(summary = "校验任务是否从来没有跑过，或者重置过")
    @GetMapping("checkRun/{id}")
    public ResponseMessage<Map<String, Boolean>> checkRun(@PathVariable("id") String taskId) {
        Map<String, Boolean> returnMap = new HashMap<>();
        returnMap.put("neverRun", taskService.checkRun(taskId, getLoginUser()));
        return success(returnMap);

    }

    /**
     *
     */
    @Operation(summary = " 批量修改所属类别")
    @PatchMapping("batchUpdateListtags")
    @Audited(value = AuditAction.TASK_UPDATE_TAGS, objectId = "#batchUpdateParam.id")
    public ResponseMessage<List<String>> batchUpdateListTags(@RequestBody BatchUpdateParam batchUpdateParam) {
        return success(metadataDefinitionService.batchUpdateListTags("Task", batchUpdateParam, getLoginUser()));
    }

    @Operation(summary = "批量增删任务标签")
    @PatchMapping("batchApplyListtags")
    @Audited(value = AuditAction.TASK_UPDATE_TAGS, objectId = "#batchApplyListTagsParam.ids")
    public ResponseMessage<List<String>> batchApplyListTags(@RequestBody BatchApplyListTagsParam batchApplyListTagsParam) {
        return success(metadataDefinitionService.batchApplyListTags("Task", batchApplyListTagsParam, getLoginUser()));
    }

    @Operation(summary = "获取建表语句")
    @GetMapping("getTableDDL")
    public ResponseMessage<Void> getTableDDL(@RequestBody TaskDto taskDto) {
        taskService.getTableDDL(taskDto);
        return success();
    }

    @Operation(summary = "模型推演结果推送")
    @PostMapping("transformer/result")
    public ResponseMessage<Void> transformerResult(@RequestBody TransformerWsMessageResult result) {
        transformSchemaService.transformerResult(getLoginUser(), result, false);
        return success();
    }
    @Operation(summary = "模型推演结果推送")
    @PostMapping("transformer/resultWithHistory")
    public ResponseMessage<Void> transformerResultHistory(@RequestBody TransformerWsMessageResult result) {
        return saveTransformerHistory(result, false);
    }

    @Operation(summary = "模型推演结果推送")
    @PostMapping("transformer/resultV2")
    public ResponseMessage<Void> transformerResult(@RequestBody String result) {
        result = JsonUtil.parseJson(result, String.class);
        byte[] resultByte = GZIPUtil.unGzip(Base64.getDecoder().decode(result));
        String json = new String(resultByte, StandardCharsets.UTF_8);
        TransformerWsMessageResult transformerWsMessageResult = JsonUtil.parseJsonUseJackson(json, TransformerWsMessageResult.class);
        transformSchemaService.transformerResult(getLoginUser(), transformerWsMessageResult, false);
        return success();
    }
    @Operation(summary = "模型推演结果推送")
    @PostMapping("transformer/resultWithHistoryV2")
    public ResponseMessage<Void> transformerResultHistory(@RequestBody String result) {
        result = JsonUtil.parseJson(result, String.class);
        byte[] resultByte = GZIPUtil.unGzip(Base64.getDecoder().decode(result));
        String json = new String(resultByte, StandardCharsets.UTF_8);
        TransformerWsMessageResult transformerWsMessageResult = JsonUtil.parseJsonUseJackson(json, TransformerWsMessageResult.class);
        return saveTransformerHistory(transformerWsMessageResult, true);
    }

    private ResponseMessage<Void> saveTransformerHistory(TransformerWsMessageResult result, boolean saveDagHistory) {
        UserDetail user = getLoginUser();
        return withTaskEditPermission(user, MongoUtils.toObjectId(result.getTaskId()),
                () -> taskService.saveTransformerHistory(result, user, saveDagHistory));
    }

    @Operation(summary = "复制任务节点表字段数据")
    @GetMapping("getNodeTableInfo")
    public ResponseMessage<Page<MetadataTransformerItemDto>> getNodeTableInfo(
            @RequestParam("taskId") String taskId,
            @RequestParam(value = "taskRecordId", required = false) String taskRecordId,
            @RequestParam("nodeId") String nodeId,
            @RequestParam(value = "searchTable", required = false) String searchTableName,
            @RequestParam(value = "page", defaultValue = "1") Integer page,
            @RequestParam(value = "pageSize", defaultValue = "10") Integer pageSize) {
        return success(taskNodeService.getNodeTableInfo(taskId, taskRecordId, nodeId, searchTableName, page, pageSize, getLoginUser()));
    }


    @GetMapping("transformParam/{taskId}")
    public ResponseMessage<TransformerWsMessageDto> findTransformParam(@PathVariable("taskId") String taskId) {
        TaskDto taskDto = taskService.findById(MongoUtils.toObjectId(taskId));
        Assert.notNull(taskDto, "task is empty");
        UserDetail userDetail = userService.loadUserById(new ObjectId(taskDto.getUserId()));

        TransformerWsMessageDto dto = taskService.findTransformParam(taskId, userDetail);
        return success(dto);
    }

    @GetMapping("transformAllParam/{taskId}")
    public ResponseMessage<TransformerWsMessageDto> findTransformAllParam(@PathVariable("taskId") String taskId) {
        TaskDto taskDto = taskService.findById(MongoUtils.toObjectId(taskId));
        Assert.notNull(taskDto, "task is empty");
        UserDetail userDetail = userService.loadUserById(new ObjectId(taskDto.getUserId()));

        TransformerWsMessageDto dto = taskService.findTransformAllParam(taskId, userDetail);
        return success(dto);
    }


    @PostMapping("dag")
    public ResponseMessage<Void> updateDagAndHistory(@RequestBody TaskDto taskDto) {
        UserDetail user = getLoginUser();
        return withTaskEditPermission(user, taskDto.getId(), () -> taskService.updateDag(taskDto, user, true));
    }

    @PostMapping("dagNotHistory")
    public ResponseMessage<Void> updateDag(@RequestBody TaskDto taskDto) {
        UserDetail user = getLoginUser();
        return withTaskEditPermission(user, taskDto.getId(), () -> taskService.updateDag(taskDto, user, false));
    }

    private ResponseMessage<Void> withTaskEditPermission(UserDetail user, ObjectId taskId, Runnable change) {
        return dataPermissionCheckOfId(user, taskId, DataPermissionActionEnums.Edit, () -> {
            change.run();
            return success();
        }, () -> dataPermissionUnAuth(DataPermissionActionEnums.Edit, Collections.singletonList(DataPermissionActionEnums.Edit)));
    }

    @PostMapping("migrate-js/test-run")
    @Operation(description = "js节点试运行, 执行试运行后即可获取到试运行结果和试运行日志")
    @Audited(value = AuditAction.TASK_TEST_RUN, objectId = "#dto.taskId")
    public ResponseMessage<Void> testRun(@RequestBody TestRunDto dto) {
        taskNodeService.testRunJsNode(dto, getLoginUser());
        return success();
    }

    @PostMapping("migrate-js/mock-data")
    @Operation(description = "js节点试运行, 执行试运行后即可获取到试运行结果和试运行日志")
    @Audited(value = AuditAction.TASK_TEST_RUN, objectId = "#dto.taskId")
    public ResponseMessage<Map<String,Object>> mockDate(@RequestBody TestRunDto dto) {
        return success(taskNodeService.mockDateRPC(dto,getLoginUser()));
    }


    @PostMapping("migrate-js/test-run-rpc")
    @Operation(description = "js节点试运行, 执行试运行后即可获取到试运行结果和试运行日志")
    @Audited(value = AuditAction.TASK_TEST_RUN, objectId = "#dto.taskId")
    public ResponseMessage<Map<String, Object>> testRunJsRPC(@RequestBody TestRunDto dto) {
        return testRunRPC(dto, ProcessorNodeType.Standard_JS.type());
    }

    @PostMapping("migrate-python/test-run-rpc")
    @Operation(description = "js节点试运行, 执行试运行后即可获取到试运行结果和试运行日志")
    @Audited(value = AuditAction.TASK_TEST_RUN, objectId = "#dto.taskId")
    public ResponseMessage<Map<String, Object>> testRunPythonRPC(@RequestBody TestRunDto dto) {
        return testRunRPC(dto, ProcessorNodeType.PYTHON.type());
    }

    private ResponseMessage<Map<String, Object>> testRunRPC(TestRunDto dto, int jsType){
        Map<String, Object> data = null;
        ResponseMessage<Map<String, Object>> responseMessage = new ResponseMessage<>();
        Map<String, Object> result = null;
        try {
            data = taskNodeService.testRunJsNodeRPC(dto, getLoginUser(), jsType);
            result = (Map<String, Object>)Optional.ofNullable(data.get("data")).orElse(data);
        }catch (Exception e){
            responseMessage.setCode("error");
            responseMessage.setMessage(e.getMessage());
            responseMessage.setTs(System.currentTimeMillis());
            return responseMessage;
        }
        JSONArray filteredLogs = buildFilteredLogs(dto, result);
        result.put("logs",filteredLogs);
        responseMessage.setCode((String) Optional.ofNullable(result.get("code")).orElse("ok"));
        responseMessage.setData(result);
        responseMessage.setMessage((String) Optional.ofNullable(result.get("message")).orElse("ok"));
        responseMessage.setTs((Long) Optional.ofNullable(result.get("ts")).orElse(System.currentTimeMillis()));
        return responseMessage;
    }

    public JSONArray buildFilteredLogs(TestRunDto dto, Map<String, Object> result){
        JSONArray filteredLogs = new JSONArray();
        String jsNodeId = null;
        if (null != dto){
            jsNodeId = dto.getJsNodeId();
        }
        if (null == result) return filteredLogs;
        Object logs = result.get("logs");
        if (!(logs instanceof JSONArray)) {
            return filteredLogs;
        }
        for (Object o : ((JSONArray) logs)) {
            if (!(o instanceof JSONObject)) continue;
            if (null == ((JSONObject) o).get("level")) continue;
            if (null == ((JSONObject) o).get("nodeId")) continue;
            String level = ((JSONObject) o).get("level").toString();
            String nodeId = ((JSONObject) o).get("nodeId").toString();
            if ("WARN".equals(level) || "ERROR".equals(level) || (null != jsNodeId && jsNodeId.equals(nodeId))){
                filteredLogs.add(o);
            }
        }
        return filteredLogs;
    }

    @PostMapping("migrate-js/save-result")
    @Operation(description = "js节点运行结果保存")
    public ResponseMessage<Void> saveResult(@RequestBody JsResultDto jsResultDto) {
        taskNodeService.saveResult(jsResultDto);
        return success();
    }

    @GetMapping("migrate-js/get-result")
    @Operation(description = "js节点试运行结果获取, 执行试运行后即可获取到试运行结果和试运行日志，无需使用此获取结果，不久的将来会移除这个function", deprecated = true)
    public ResponseMessage<JsResultVo> getRun(@RequestParam String taskId,
                                         @RequestParam String jsNodeId, @RequestParam Long version) {
        return taskNodeService.getRun(taskId, jsNodeId, version);
    }

    	@Operation(summary = "更新子任务断点信息")
	@PostMapping("syncProgress/{taskId}")
	public ResponseMessage<Void> updateSyncProgress(@PathVariable("taskId") String taskId,
			@RequestParam(value = "runEpoch", required = false) Long runEpoch,
			@RequestParam(value = "agentId", required = false) String agentId,
			@RequestBody String body) {
		if (StringUtils.isBlank(body)) {
			return success();
		}
		boolean protectedRun = taskThrottleExecutionGuardService != null
				&& taskThrottleExecutionGuardService.validateCheckpointWrite(taskId, runEpoch, agentId);
		Document document = Document.parse(body);
		if (protectedRun && runEpoch != null) {
			taskService.updateSyncProgress(MongoUtils.toObjectId(taskId), document, runEpoch);
		} else {
			taskService.updateSyncProgress(MongoUtils.toObjectId(taskId), document);
		}
		return success();
	}

    @PostMapping("errorEvents/{taskId}")
    public ResponseMessage<Void> updateErrorEvents(@PathVariable("taskId") String taskId, @RequestBody List<ErrorEvent> errorEvents) {
        Criteria criteria = Criteria.where("_id").is(taskId);
        Update update = new Update().set("errorEvents",errorEvents);
        taskService.update(new Query(criteria),update);
        return success();
    }

    @GetMapping("errors/{taskId}")
    public ResponseMessage<List<ErrorEvent>> getErrorEventByTaskId(@PathVariable("taskId") String taskId) {
        return success(taskErrorEventService.getErrorEventByTaskId(taskId, getLoginUser()));
    }

    @PostMapping("skipErrorEvents/{taskId}")
    public ResponseMessage<Void> skipErrorEvents(@PathVariable("taskId") String taskId,@RequestBody List<String> ids) {
        taskErrorEventService.signSkipErrorEvents(taskId, ids);
        return success();
    }

    @Operation(summary = "任务运行记录")
    @GetMapping("/records/{id}")
    public ResponseMessage<Page<TaskRecordListVo>> records(@PathVariable(value = "id") String taskId,
                                                           @RequestParam(defaultValue = "1") Integer page,
                                                           @RequestParam(defaultValue = "20") Integer size) {
        requireTaskDetailView(taskId);
        return success(taskRecordService.queryRecords(new TaskRecordDto(taskId, page, size)));
    }

    @Operation(summary = "任务日志设置")
    @PutMapping("/logSetting/{taskId}")
    @Audited(value = AuditAction.TASK_UPDATE, objectId = "#taskId", summary = "'log setting'")
    public ResponseMessage<Void> logSetting (@PathVariable("taskId") String taskId,
                                             @RequestBody LogSettingParam logSettingParam) {
        taskService.updateTaskLogSetting(taskId, logSettingParam, getLoginUser());
        return success();
    }

    @Operation(summary = "任务日志设置")
    @PostMapping("/logSetting/{level}/{taskId}")
    @Audited(value = AuditAction.TASK_UPDATE, objectId = "#taskId", summary = "'log level ' + #level")
    public ResponseMessage<Void> logSettingPost (@PathVariable("taskId") String taskId,
                                                 @PathVariable("level") String level) {
        LogSettingParam logSettingParam = new LogSettingParam();
        logSettingParam.setLevel(level);
        taskService.updateTaskLogSetting(taskId, logSettingParam, getLoginUser());
        return success();
    }

    @Operation(summary = "任务统计数据接口")
    @GetMapping("/stats")
    public ResponseMessage<TaskStatsDto> stats() {
        return success(taskService.stats(getLoginUser()));
    }


    @Operation(summary = "任务数据量统计")
    @GetMapping("/stats/transport")
    public ResponseMessage<DataFlowInsightStatisticsDto> statsTransport(@RequestParam("granularity") String granularity) {
        return success(taskService.statsTransport(getLoginUser()));
    }


//    @Operation(summary = "任务数据量统计")
//    @GetMapping("/stats/transport1")
//    public ResponseMessage<DataFlowInsightStatisticsDto> statsTransport1(@RequestParam("userId") String userId) {
//        return success(taskService.statsTransport(userService.loadUserById(new ObjectId(userId))));
//    }



    @PatchMapping("rename/{taskId}")
    @Audited(value = AuditAction.TASK_RENAME, objectId = "#taskId", summary = "#newName")
    public ResponseMessage<Void> rename(@PathVariable("taskId") String taskId, @RequestParam("newName") String newName) {
        taskService.rename(taskId, newName, getLoginUser());
        return success();
    }

    @Operation(summary = "修改任务信息（名称和描述）")
    @PatchMapping("updateInfo/{taskId}")
    @Audited(value = AuditAction.TASK_UPDATE, objectId = "#taskId", summary = "#newName")
    public ResponseMessage<Void> updateTaskInfo(@PathVariable("taskId") String taskId,
                                               @RequestParam("newName") String newName,
                                               @RequestParam(value = "desc", required = false) String desc) {
        taskService.updateTaskInfo(taskId, newName, desc, getLoginUser());
        return success();
    }

    @PostMapping("/stopTaskByAgentId/{agentId}")
    public ResponseMessage<Void> stopTaskByAgentId(@PathVariable("agentId") String agentId) {
        taskService.stopTaskIfNeedByAgentId(agentId, getLoginUser());
        return success();
    }

    @GetMapping("/targetNode/connectionIds")
    public ResponseMessage<Map<String, List<TaskDto>>> getByConIdOfTargetNode(@RequestParam("connectionIds") List<String> connectionIds
            , @RequestParam(value = "status", required = false) String status
            , @RequestParam(value = "position", required = false, defaultValue = "target") String position
            , @RequestParam(value = "page", defaultValue = "1") Integer page
            , @RequestParam(value = "pageSize", defaultValue = "10") Integer pageSize) {
        Map<String, List<TaskDto>> taskMap = taskService.getByConIdOfTargetNode(connectionIds, status, position, getLoginUser(), page, pageSize);
        return success(taskMap);
    }

    @GetMapping("/stats/task")
    public ResponseMessage<List<TaskDto>> getTaskStatsByTableNameOrConnectionId(@RequestParam("connectionId") String connectionId,
                                                                                @RequestParam("tableName") String tableName) {
        return success(taskService.getTaskStatsByTableNameOrConnectionId(connectionId, tableName, getLoginUser()));
    }

    @GetMapping("/table/status")
    public ResponseMessage<TableStatusInfoDto> getTableStatus(@RequestParam("connectionId") String connectionId,
                                                              @RequestParam("tableName") String tableName) {
        return success(taskService.getTableStatus(connectionId, tableName,  getLoginUser()));
    }

    @GetMapping("byConnection")
    public ResponseMessage<List<SampleTaskVo>> findByConId(@RequestParam(value = "sourceConnectionId", required = false) String sourceConnectionId,
                                                @RequestParam(value = "targetConnectionId", required = false) String targetConnectionId,
                                                @RequestParam(value = "syncType", required = false) String syncType,
                                                @RequestParam(value = "status", required = false) String status,
                                                @RequestParam(value = "where", required = false) String whereJson) {
        Where where = parseWhere(whereJson);
        return success(taskService.findByConId(sourceConnectionId, targetConnectionId, syncType, status, where, getLoginUser()));
    }

    @GetMapping("checkCloudTaskLimit/{taskId}")
    public ResponseMessage<Boolean> checkCloudTaskLimit(@PathVariable(value = "taskId") String taskId){
        return success(taskService.checkCloudTaskLimit(MongoUtils.toObjectId(taskId),getLoginUser(),true));
    }


    @GetMapping("/getCurrentEngineTime")
    public ResponseMessage<String> getCurrentEngineTime(){
        UserDetail userDetail = getLoginUser();
        String workerDate = workerService.getWorkerCurrentTime(userDetail);
        return success(workerDate);
    }

    @GetMapping("/calculatedTimeRange")
    public ResponseMessage<List<String>> calculatedTimeRange(@RequestBody QueryOperator queryOperator,
                                                       @RequestParam(required = false)Long offsetHours){
        UserDetail userDetail = getLoginUser();
        String workerDate = workerService.getWorkerCurrentTime(userDetail);
        LocalDateTime workerLocalTime = TimeTransFormationUtil.formatDateTime(workerDate);
        List<String> range = TimeTransFormationUtil.calculatedTimeRange(workerLocalTime,queryOperator,offsetHours);
        return success(range);
    }

    @ExceptionHandler(FileSchemaRefreshService.RefreshRequestException.class)
    public ResponseEntity<ResponseMessage<Void>> fileSchemaRefreshRequestError(
            FileSchemaRefreshService.RefreshRequestException error) {
        return ResponseEntity.status(error.getStatusCode()).body(failed(error.getReason(), error.getReason()));
    }

    @Audited(value = AuditAction.TASK_UPDATE, objectId = "#id", summary = "'refresh file schema'")
    @PostMapping("/{id}/nodes/{nodeId}/file-schema-refresh")
    public ResponseEntity<ResponseMessage<FileSchemaRefreshService.Result>> startFileSchemaRefresh(
            HttpServletRequest request, @PathVariable String id, @PathVariable String nodeId,
            @RequestBody FileSchemaRefreshService.Request body) {
        UserDetail user = getLoginUser();
        ObjectId taskId = MongoUtils.toObjectId(id);
        TaskDto task = dataPermissionCheckOfId(request, user, taskId, DataPermissionActionEnums.Edit,
                () -> taskService.findById(taskId, new Field()));
        return ResponseEntity.accepted().body(success(fileSchemaRefreshService.start(task, nodeId, body, user)));
    }

    @GetMapping("/{id}/nodes/{nodeId}/file-schema-refresh/{operationId}")
    public ResponseEntity<ResponseMessage<FileSchemaRefreshService.Result>> fileSchemaRefreshStatus(
            HttpServletRequest request, @PathVariable String id, @PathVariable String nodeId,
            @PathVariable String operationId) {
        UserDetail user = getLoginUser();
        ObjectId taskId = MongoUtils.toObjectId(id);
        TaskDto task = dataPermissionCheckOfId(request, user, taskId, DataPermissionActionEnums.View,
                () -> taskService.findById(taskId, new Field()));
        return ResponseEntity.ok().cacheControl(CacheControl.noStore())
                .body(success(fileSchemaRefreshService.status(task, nodeId, operationId)));
    }

    @GetMapping("/{id}/nodes/{nodeId}/file-schema-refresh/{operationId}/model")
    public ResponseEntity<ResponseMessage<FileSchemaRefreshService.PublishedModel>> fileSchemaRefreshModel(
            HttpServletRequest request, @PathVariable String id, @PathVariable String nodeId,
            @PathVariable String operationId) {
        UserDetail user = getLoginUser();
        ObjectId taskId = MongoUtils.toObjectId(id);
        TaskDto task = dataPermissionCheckOfId(request, user, taskId, DataPermissionActionEnums.View,
                () -> taskService.findById(taskId, new Field()));
        return ResponseEntity.ok().cacheControl(CacheControl.noStore())
                .body(success(fileSchemaRefreshService.publishedModel(task, nodeId, operationId)));
    }

    @Operation(summary = "Refresh task schemas", responses = @ApiResponse(responseCode = "200",
            content = @Content(schema = @Schema(implementation = ResponseMessage.class))))
    @PutMapping("/{id}/re-schemas")
    public Object refreshSchemas(HttpServletRequest request
        , @PathVariable String id
        , @ApiParam(name = "nodeIds", value = "Refresh the specified node schemas when present, split multiple using ','"
    ) @RequestParam(required = false) String nodeIds
        , @ApiParam(name = "keys", value = "Refresh the specified table schemas when present, split multiple using ','"
    ) @RequestParam(required = false) String keys) {
        UserDetail user = getLoginUser();
        ObjectId objectId = MongoUtils.toObjectId(id);
        TaskDto resultTask = dataPermissionCheckOfId(request, user, objectId, DataPermissionActionEnums.Edit,
            () -> taskService.findById(objectId, new Field())
        );

        if (!TransformSchemaService.hasFileSource(resultTask.getDag())) {
            taskService.refreshSchemas(resultTask, nodeIds, keys, user);
            return success();
        }

        // Allow for connection loading, autosave, bounded discovery waves, preparation and publication.
        int fileSources = TransformSchemaService.reloadFileSourceCount(resultTask.getDag(), nodeIds);
        long timeout = FileSchemaRefreshService.reloadRequestTimeout(fileSources);
        ResponseMessage<Object> response = success();
        var reload = new WebAsyncTask<>(timeout, fileSchemaReloadExecutor, () -> {
            taskService.refreshSchemas(resultTask, nodeIds, keys, user);
            return response;
        });
        reload.onTimeout(() -> {
            throw new FileSchemaRefreshService.RefreshRequestException(
                    HttpStatus.GATEWAY_TIMEOUT, "FILE_SCHEMA_LOAD_TIMEOUT");
        });
        return reload;
    }

    @Operation(summary = "Refresh task memory and cpu usage(for engine, @see io.tapdata.flow.engine.V2.schedule.CpuMemoryScheduler#reportOnce)")
    @PostMapping("/update-cpu-memory")
    public ResponseMessage<Object> refreshSchemas(@RequestBody Map<String, Map<String, Number>> usageMap) {
        cpuMemoryService.updateTaskCpuMemory(usageMap);
        return success();
    }

    @GetMapping("/getMergeTaskCacheManager")
    public ResponseMessage<List<MergeTablePropertiesInfo>> getMergeTaskCacheManager(@RequestParam("taskId") String taskId,
                                                                                    @RequestParam("nodeId") String nodeId,
                                                                                    @RequestParam(name = "check") Boolean check){
        return success(taskService.getMergeTaskCacheManager(taskId, nodeId, getLoginUser(),check));
    }
    @Operation(summary = "主从合并任务缓存状态更新")
    @PostMapping("/mergeTablePropertiesRebuildStatus/update")
    public ResponseMessage<Void> updateMergeTablePropertiesRebuildStatus(@RequestParam("where") String whereJson, @RequestBody String reqBody) {
        Where where = parseWhere(whereJson);
        String taskId = (String)where.get("taskId");
        String nodeId = (String)where.get("nodeId");
        String mergeTablePropertiesId = (String)where.get("mergeTablePropertiesId");
        Document update = Document.parse(reqBody);
        Document set = (Document)update.get("$set");
        taskService.updateMergeTablePropertiesRebuildStatus(taskId, nodeId, mergeTablePropertiesId, getLoginUser(),(String)set.get("status"));
        return success();
    }

    @Operation(summary = "主从合并任务合并缓存信息保存")
    @PostMapping("/saveMergeTableCacheInfo/{id}")
    public ResponseMessage<Void> saveMergeTableCacheInfo(@PathVariable("id") String id) {
        taskService.saveMergeTableCacheInfo(id);
        return success();
    }

    @Operation(summary = "任务启动检查内存")
    @GetMapping("/checkTaskMemoryHeap/{id}")
    public ResponseMessage<CheckTaskMemoryResult> checkTaskMemoryHeap(@PathVariable("id") String id) {
        TaskDto taskDto = taskService.findByTaskId(MongoUtils.toObjectId(id));
        if(taskDto == null){
            throw new BizException("Task.NotFound");
        }
        return success(taskService.checkTaskMemoryHeap(taskDto,true,getLoginUser()));
    }

    @Operation(summary = "Batch modify task alarm information")
    @PostMapping("/alarm/batch-update")
    @Audited(value = AuditAction.TASK_UPDATE_ALARM, objectId = "#alarm.taskIds")
    public ResponseMessage<BatchAlarmResult> batchUpdateTaskAlarm(HttpServletRequest request, @RequestBody BatchUpdateAlarmParam alarm){
        UserDetail userDetail = getLoginUser();
        BatchAlarmResult result = new BatchAlarmResult();
        if (alarm == null || CollectionUtils.isEmpty(alarm.getTaskIds())) {
            return success(result);
        }
        LegacyEmailReceivers.normalize(alarm);
        java.util.Set<String> taskIds = new java.util.LinkedHashSet<>(alarm.getTaskIds());
        // REMOVE 不新增引用；其余模式按每个任务自己的当前列表算新增引用，越界整批拒绝、不做部分写入
        if (alarm.getReceiverMode() != ReceiverBatchMode.REMOVE) {
            alarmReceiverAccess.checkNewReferences(userDetail, alarm.getAlarmReceivers(), currentAlarmReceivers(taskIds));
        }
        alarmService.runWithReceiverCache(() -> {
            for (String taskId : taskIds) {
                ObjectId taskObjectId = MongoUtils.toObjectId(taskId);
                if (taskObjectId == null) {
                    result.add(BatchAlarmDetail.of(taskId, null, "IllegalArgument", "非法任务 ID"));
                    continue;
                }
                try {
                    // 写入必须在权限检查的回调里执行（checkOfQuery 会设置本线程的数据权限上下文），所以每个任务只在这里检查一次
                    BatchAlarmDetail detail = dataPermissionCheckOfId(request, userDetail, taskObjectId, DataPermissionActionEnums.Edit,
                            () -> alarmService.applyAuthorizedTaskAlarm(taskId, alarm, userDetail));
                    result.add(detail);
                } catch (BizException exception) {
                    String code = exception.getErrorCode();
                    result.add(BatchAlarmDetail.of(taskId, null, code, exception.getMessage()));
                } catch (RuntimeException exception) {
                    result.add(BatchAlarmDetail.of(taskId, null, "SystemError", exception.getMessage()));
                }
            }
        });
        return success(result);
    }

    /**
     * 一次查询读出每个目标任务当前的 alarmReceivers，供按任务计算新增引用。
     * 这里不做权限检查：当前列表只用来和同一个任务自己的请求做差，不会把一个任务的引用借给另一个任务；
     * 查不到的任务按空列表处理（请求里的引用全部视为新增，更严格）。
     */
    private List<List<AlarmReceiver>> currentAlarmReceivers(java.util.Set<String> taskIds) {
        List<ObjectId> ids = taskIds.stream().map(MongoUtils::toObjectId).filter(Objects::nonNull).collect(Collectors.toList());
        Map<ObjectId, List<AlarmReceiver>> found = new HashMap<>();
        if (!ids.isEmpty()) {
            Query query = Query.query(Criteria.where("_id").in(ids));
            query.fields().include("_id", "alarmReceivers");
            for (TaskDto task : taskService.findAll(query)) {
                if (task != null && task.getId() != null) {
                    found.put(task.getId(), task.getAlarmReceivers());
                }
            }
        }
        List<List<AlarmReceiver>> currents = new ArrayList<>();
        for (ObjectId id : ids) {
            currents.add(found.get(id));
        }
        return currents;
    }

    private String resolveSyncType(String syncType, List<ObjectId> taskObjectIds) {
        if (StringUtils.isBlank(syncType) && CollectionUtils.isNotEmpty(taskObjectIds)) {
            TaskDto taskDto = taskService.findByTaskId(taskObjectIds.get(0), "syncType");
            if (taskDto != null) {
                return taskDto.getSyncType();
            }
        }
        return syncType;
    }
}
