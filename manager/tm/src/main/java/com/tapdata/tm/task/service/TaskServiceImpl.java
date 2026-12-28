package com.tapdata.tm.task.service;

import com.tapdata.tm.audit.AuditAction;
import com.tapdata.tm.audit.AuditFinalizer;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.date.DateTime;
import cn.hutool.core.date.DateUnit;
import cn.hutool.core.date.DateUtil;
import cn.hutool.core.lang.Assert;
import cn.hutool.core.map.MapUtil;
import cn.hutool.extra.cglib.CglibUtil;
import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Maps;
import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.Settings.constant.CategoryEnum;
import com.tapdata.tm.Settings.constant.KeyEnum;
import com.tapdata.tm.Settings.constant.SettingsEnum;
import com.tapdata.tm.Settings.entity.Settings;
import com.tapdata.tm.Settings.service.SettingsServiceImpl;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.async.AsyncContextManager;
import com.tapdata.tm.autoinspect.constants.AutoInspectConstants;
import com.tapdata.tm.autoinspect.entity.AutoInspectProgress;
import com.tapdata.tm.autoinspect.service.TaskAutoInspectResultsService;
import com.tapdata.tm.autoinspect.utils.AutoInspectUtil;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.MutiResponseMessage;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.dto.TmPageable;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.reporitory.BaseRepository;
import com.tapdata.tm.commons.function.ThrowableConsumer;
import com.tapdata.tm.commons.task.dto.*;
import com.tapdata.tm.commons.metrics.MetricCons;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import com.tapdata.tm.ds.entity.DataSourceEntity;
import com.tapdata.tm.lineage.analyzer.AnalyzerService;
import com.tapdata.tm.lineage.analyzer.entity.LineageTask;
import com.tapdata.tm.lineage.entity.LineageType;
import com.tapdata.tm.metadataInstancesCompare.service.MetadataInstancesCompareService;
import com.tapdata.tm.monitor.service.BatchService;
import com.tapdata.tm.proxy.utils.RemoteCallerUtil;
import com.tapdata.tm.shareCdcTableMapping.service.ShareCdcTableMappingService;
import com.tapdata.tm.task.bean.*;
import com.tapdata.tm.task.res.CpuMemoryService;
import com.tapdata.tm.task.utils.TaskConfigCompareUtil;
import com.tapdata.tm.task.utils.TaskDeletionState;
import com.tapdata.tm.task.vo.*;
import com.tapdata.tm.userLog.constant.Operation;
import io.github.openlg.graphlib.Graph;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.entity.utils.ObjectSerializable;
import io.tapdata.pdk.core.api.PDKIntegration;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.http.entity.ContentType;
import org.mockito.Mockito;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.base.handler.ExceptionHandler;
import com.tapdata.tm.commons.base.dto.BaseDto;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.DmlPolicyEnum;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.UnknownNode;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.DataNode;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.CustomProcessorNode;
import com.tapdata.tm.commons.dag.process.JoinProcessorNode;
import com.tapdata.tm.commons.dag.process.JsProcessorNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.dag.process.MigrateFieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateJsProcessorNode;
import com.tapdata.tm.commons.dag.process.UnwindProcessNode;
import com.tapdata.tm.commons.dag.process.script.ScriptProcessNode;
import com.tapdata.tm.commons.dag.process.script.py.MigratePyProcessNode;
import com.tapdata.tm.commons.dag.process.script.py.PyProcessNode;
import com.tapdata.tm.commons.dag.vo.SyncObjects;
import com.tapdata.tm.commons.dag.vo.TestRunDto;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.commons.externalStorage.ExternalStorageType;
import com.tapdata.tm.commons.schema.*;
import com.tapdata.tm.commons.task.constant.NotifyEnum;
import com.tapdata.tm.alarm.service.AlarmReceiverAccess;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiver;
import com.tapdata.tm.commons.task.dto.alarm.AlarmSettingVO;
import com.tapdata.tm.commons.task.dto.migrate.MigrateTableDto;
import com.tapdata.tm.commons.task.dto.progress.TaskSnapshotProgress;
import com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog;
import com.tapdata.tm.commons.util.ConnHeartbeatUtils;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.commons.util.MetaDataBuilderUtils;
import com.tapdata.tm.commons.util.ThrowableUtils;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.customNode.dto.CustomNodeDto;
import com.tapdata.tm.customNode.service.CustomNodeService;
import com.tapdata.tm.dataflowinsight.dto.DataFlowInsightStatisticsDto;
import com.tapdata.tm.disruptor.constants.DisruptorTopicEnum;
import com.tapdata.tm.disruptor.service.DisruptorService;
import com.tapdata.tm.ds.service.impl.DataSourceDefinitionService;
import com.tapdata.tm.ds.service.impl.DataSourceServiceImpl;
import com.tapdata.tm.externalStorage.service.ExternalStorageService;
import com.tapdata.tm.file.service.FileService;
import com.tapdata.tm.inspect.bean.Source;
import com.tapdata.tm.inspect.bean.Stats;
import com.tapdata.tm.inspect.constant.InspectResultEnum;
import com.tapdata.tm.inspect.dto.InspectDto;
import com.tapdata.tm.inspect.dto.InspectResultDto;
import com.tapdata.tm.inspect.service.InspectResultService;
import com.tapdata.tm.inspect.service.InspectService;
import com.tapdata.tm.lock.service.LockControlService;
import com.tapdata.tm.commons.alarm.Level;
import com.tapdata.tm.message.constant.MsgTypeEnum;
import com.tapdata.tm.message.service.MessageServiceImpl;
import com.tapdata.tm.messagequeue.dto.MessageQueueDto;
import com.tapdata.tm.messagequeue.service.MessageQueueServiceImpl;
import com.tapdata.tm.metadatadefinition.dto.MetadataDefinitionDto;
import com.tapdata.tm.metadatadefinition.service.MetadataDefinitionService;
import com.tapdata.tm.metadatainstance.service.MetaDataHistoryService;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesServiceImpl;
import com.tapdata.tm.monitor.dto.BatchRequestDto;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import com.tapdata.tm.monitor.param.IdParam;
import com.tapdata.tm.monitor.service.MeasurementServiceV2;
import com.tapdata.tm.monitoringlogs.param.MonitoringLogQueryParam;
import com.tapdata.tm.monitoringlogs.service.MonitoringLogsService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.report.dto.TasksNumBatch;
import com.tapdata.tm.report.service.UserDataReportService;
import com.tapdata.tm.schedule.service.ScheduleService;
import com.tapdata.tm.statemachine.enums.DataFlowEvent;
import com.tapdata.tm.statemachine.enums.TaskState;
import com.tapdata.tm.statemachine.model.StateMachineResult;
import com.tapdata.tm.statemachine.service.StateMachineService;
import com.tapdata.tm.task.constant.InputNumCache;
import com.tapdata.tm.task.constant.SyncStatus;
import com.tapdata.tm.task.constant.SyncType;
import com.tapdata.tm.task.constant.TableStatusEnum;
import com.tapdata.tm.task.constant.TaskEnum;
import com.tapdata.tm.task.constant.TaskOpStatusEnum;
import com.tapdata.tm.task.constant.TaskStatusEnum;
import com.tapdata.tm.task.dto.CheckEchoOneNodeParam;
import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.entity.TaskRecord;
import com.tapdata.tm.task.param.LogSettingParam;
import com.tapdata.tm.task.param.SaveShareCacheParam;
import com.tapdata.tm.task.repository.TaskRepository;
import com.tapdata.tm.task.service.batchin.ParseRelMig;
import com.tapdata.tm.task.service.batchin.entity.ParseParam;
import com.tapdata.tm.task.service.batchup.BatchUpChecker;
import com.tapdata.tm.task.service.chart.ChartViewService;
import com.tapdata.tm.task.service.dashboard.TaskDashboardService;
import com.tapdata.tm.task.service.utils.TaskServiceUtil;
import com.tapdata.tm.taskrebalance.service.TaskRebalanceJobService;
import com.tapdata.tm.transform.service.MetadataTransformerItemService;
import com.tapdata.tm.transform.service.MetadataTransformerService;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.userLog.constant.Modular;
import com.tapdata.tm.userLog.service.UserLogService;
import com.tapdata.tm.throttle.service.TaskThrottlePolicyService;
import com.tapdata.tm.utils.*;
import com.tapdata.tm.commons.util.MetaType;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.service.WorkerService;
import com.tapdata.tm.worker.vo.CalculationEngineVo;
import com.tapdata.tm.ws.enums.MessageType;
import io.tapdata.common.sample.request.Sample;
import io.tapdata.entity.error.CoreException;

import java.io.*;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.exception.TapCodeException;
import io.tapdata.modules.api.net.service.EngineMessageExecutionService;
import io.tapdata.pdk.apis.entity.message.ServiceCaller;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.NonNull;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveOutputStream;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.poi.util.IOUtils;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.jetbrains.annotations.NotNull;
import org.quartz.CronScheduleBuilder;
import org.springframework.beans.BeanUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.io.InputStreamResource;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.aggregation.AggregationResults;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

import jakarta.servlet.AsyncContext;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.text.MessageFormat;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static com.tapdata.tm.inspect.constant.InspectStatusEnum.DONE;
import static com.tapdata.tm.inspect.constant.InspectStatusEnum.ERROR;
import static com.tapdata.tm.inspect.constant.InspectStatusEnum.FAILED;
import static com.tapdata.tm.inspect.constant.InspectStatusEnum.PASSED;
import static com.tapdata.tm.inspect.constant.InspectStatusEnum.RUNNING;
import static com.tapdata.tm.inspect.constant.InspectStatusEnum.SCHEDULING;
import static com.tapdata.tm.inspect.constant.InspectStatusEnum.STOPPING;
import static com.tapdata.tm.inspect.constant.InspectStatusEnum.WAITING;
import static io.tapdata.entity.simplify.TapSimplify.fromJson;
import static io.tapdata.entity.simplify.TapSimplify.toJson;
import static org.springframework.data.mongodb.core.aggregation.Aggregation.group;
import static org.springframework.data.mongodb.core.aggregation.Aggregation.match;

/**
 * @Author:
 * @Date: 2021/11/03
 * @Description:
 */
@Service
@Slf4j
@Setter(onMethod_ = {@Autowired})
public class TaskServiceImpl extends TaskService{
    private static final long DEFAULT_TASK_REBALANCE_GUARD_TIMEOUT_MS = 5 * 60 * 1000L;

    public static final String USER_ID = "user_id";
    public static final String COLLECTION_ID = "collectionId";
    public static final List<String> MASK_PROPERTIES = Arrays.asList("host", "uri", "database", "schema", "sid", "masterSlaveAddress", "sentinelAddress",
            "mqQueueString", "mqTopicString", "brokerURL", "mqUsername", "mqPassword", "nameSrvAddr", "ftpHost", "ftpUsername", "ftpPassword",
            "rawLogServerHost", "databaseName", "username", "user", "password", "sslPass",
            // Standardized connection keys used by group export/vault flows.
            "database_host", "database_port", "database_username", "database_password", "database_uri");
    protected static final String PROCESSOR_THREAD_NUM="processorThreadNum";
    protected static final String CATALOG="catalog";
    @Autowired(required = false)
    private com.tapdata.tm.permissions.service.ObjectAccessGuard objectAccessGuard;
    protected static final String ELEMENT_TYEP="elementType";
    protected static final String PROCESSOR="processor";
    public static final String RM_ID_KEY = "rm_id";
    public static final String SYNC_TYPE = "syncType";
    public static final String ILLEGAL_ARGUMENT = "IllegalArgument";
    public static final String INITIAL_SYNC_CDC = "initial_sync+cdc";
    public static final String QUALIFIED_NAME = "qualified_name";
    public static final String FIELDS = "fields";
    public static final String IS_DELETED = "is_deleted";
    public static final String THE_COPIED_TASK_DOES_NOT_EXIST = "The copied task does not exist";
    public static final String CRONTAB_EXPRESSION_FLAG = "crontabExpressionFlag";
    public static final String CONNECTION_ID = "connectionId";
    public static final String TM_CURRENT_TIME = "tmCurrentTime";
    public static final String PLAN_START_DATE_FLAG = "planStartDateFlag";
    public static final String IS_PRIMARY_KEY = "isPrimaryKey";
    public static final String INITIAL_SYNC = "initial_sync";
    public static final String CURRENT_EVENT_TIMESTAMP = "currentEventTimestamp";
    public static final String ATTRS = "attrs";
    public static final String SYNC_POINTS = "syncPoints";
    public static final String DAG_NODES = "dag.nodes";
    public static final String REGEX = "$regex";
    public static final String DELETE_TASK_HANDLE_EXCEPTION_ERROR_TASK_ID = "delete task, handle exception error, task id = {}";
    public static final String TOTAL = "total";
    public static final String CONNECTION_NAME = "connectionName";
    public static final String TABLE = "table";
    public static final String TASK_LIST_WARN_MESSAGE = "Task.ListWarnMessage";
    public static final String EDGE_MILESTONES = "edgeMilestones";
    public static final String SYNC_PROGRESS = "syncProgress";
    public static final String TASK_NOT_FOUND = "Task.NotFound";
    public static final String EX_TASK_NOT_FOUND_DS = "Task.NotfoundDatasource";
    public static final String STATUS = "status";
    public static final String CREATE_TIME = "createTime";
    public static final String DAG_NODES_CONNECTION_ID = "dag.nodes.connectionId";
    public static final String TABLE_NAME = "tableName";
    public static final String COUNT = "count";
    public static final String DATETIME_PATTERN = "yyyyMMdd";
    public static final String METADATA_INSTANCES = "MetadataInstances";
    public static final String CHILDREN = "children";
    public static final String TARGET_PATH = "targetPath";
    public static final String FIELD = "field";
    public static final String COLLECTIONS = "collections";
    public static final String RELATIONSHIPS = "relationships";
    public static final String TASK_IMPORT_FORMAT_ERROR = "Task.ImportFormatError";
    public static final String START_TIME = "startTime";
    public static final String STOP_RETRY_TIMES = "stopRetryTimes";
    public static final String SCHEDULE_DATE = "scheduleDate";
    public static final String FUNCTION_RETRY_STATUS = "functionRetryStatus";
    public static final String TASK_RETRY_START_TIME = "taskRetryStartTime";
    public static final String TASK_ID = "taskId";
    public static final String MAPPINGS = "mappings";
    public static final String TASK_RECORD_ID = "taskRecordId";
    public static final String RESTART_FLAG = "restartFlag";
    public static final String AGENT_ID = "agentId";
    public static final String SOURCE = "source";
    public static final String EMBEDDED_PATH = "embeddedPath";
    public static final String COLUMN = "column";
    public static final String STOPED_DATE = "stopedDate";
    public static final String TARGET = "target";
    public static final String ENCODE_PREFIX = "_tap_encode_";
    public static final String TASK_INCREMENT_DELAY = "taskIncrementDelay";
    public static final String TASK_INCREMENT_DELAY_THRESHOLD = "taskIncrementDelayThreshold";
    public static final String AGENT_NOT_FOUND = "Agent.Not.Found";

    @NotNull
    private static String getTableName() {
        return TABLE_NAME;
    }
    protected static final String SHARE_CDC_STOP = "shareCdcStop";
    protected static final String SHARE_CDC_STOP_MESSAGE = "shareCdcStopMessage";
    private MessageServiceImpl messageService;
    private SnapshotEdgeProgressService snapshotEdgeProgressService;
    private InspectService inspectService;
    private TaskRunHistoryService taskRunHistoryService;
    private TransformSchemaAsyncService transformSchemaAsyncService;
    private TransformSchemaService transformSchemaService;
    private FileSchemaRefreshStore fileSchemaRefreshStore;
    private DataSourceServiceImpl dataSourceService;
    private MetadataTransformerService transformerService;
    private MetadataInstancesServiceImpl metadataInstancesService;
    private MetadataTransformerItemService metadataTransformerItemService;
    private MetaDataHistoryService historyService;
    private WorkerService workerService;
    private FileService fileService1;
    private TaskRecordService taskRecordService;
    private UserLogService userLogService;
    private MessageQueueServiceImpl messageQueueService;
    private UserService userService;
    private AlarmReceiverTransfer alarmReceiverTransfer;
    private AlarmReceiverAccess alarmReceiverAccess;
    private DisruptorService disruptorService;
    private MonitoringLogsService monitoringLogsService;
    private TaskAutoInspectResultsService taskAutoInspectResultsService;
    private TaskSaveService taskSaveService;
    private MeasurementServiceV2 measurementServiceV2;

    private LogCollectorService logCollectorService;

    private TaskResetLogService taskResetLogService;

    private TaskCollectionObjService taskCollectionObjService;

    private ExceptionHandler exceptionHandler;

    private StateMachineService stateMachineService;
    private TaskScheduleService taskScheduleService;

    private ScheduleService scheduleService;

    private MetadataDefinitionService metadataDefinitionService;

    private InspectResultService inspectResultService;

    private CustomNodeService customNodeService;

    private ExternalStorageService externalStorageService;




    private LockControlService lockControlService;

    private TaskUpdateDagService taskUpdateDagService;

    private DateNodeService dateNodeService;

    private final Map<String, ReentrantLock> scheduleLockMap = new ConcurrentHashMap<>();

    private SettingsServiceImpl settingsService;
    private CpuMemoryService cpuMemoryService;

    private TaskNodeService taskNodeService;
    private final AsyncContextManager asyncContextManager = new AsyncContextManager();

    private AgentGroupService agentGroupService;
    private DataSourceDefinitionService dataSourceDefinitionService;
    private BatchUpChecker batchUpChecker;
    @lombok.Setter(lombok.AccessLevel.NONE)
    @Autowired(required = false)
    private TaskThrottlePolicyService taskThrottlePolicyService;
    @lombok.Setter(lombok.AccessLevel.NONE)
    @Autowired(required = false)
    private com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService taskThrottleExecutionGuardService;

    public void setTaskThrottleExecutionGuardService(
            com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService taskThrottleExecutionGuardService) {
        this.taskThrottleExecutionGuardService = taskThrottleExecutionGuardService;
    }
    private ChartViewService chartViewService;
    private TaskDashboardService taskDashboardService;
    private UserDataReportService userDataReportService;
    private BatchService batchService;
    private ShareCdcTableMappingService shareCdcTableMappingService;
    private ILicenseService iLicenseService;
    private MetadataInstancesCompareService metadataInstancesCompareService;
    private AnalyzerService analyzerService;
    private TaskRebalanceJobService taskRebalanceJobService;

    public TaskServiceImpl(@NonNull TaskRepository repository) {
        super(repository);
    }

    private void assertTaskNotRebalancing(ObjectId taskId, UserDetail user) {
        if (taskId == null || taskRebalanceJobService == null || taskRebalanceJobService.isCheckBypassed()) {
            return;
        }
        if (taskRebalanceJobService.hasBlockingActiveJob(taskId.toHexString(), getTaskRebalanceGuardTimeoutMs(), user)) {
            throw new BizException("task.rebalance.taskRebalancing");
        }
    }

    private long getTaskRebalanceGuardTimeoutMs() {
        try {
            return Long.parseLong(SettingsEnum.JOB_HEART_TIMEOUT.getValue(String.valueOf(DEFAULT_TASK_REBALANCE_GUARD_TIMEOUT_MS)));
        } catch (Exception e) {
            log.warn("TaskRebalance read jobHeartTimeout failed, using default {}ms", DEFAULT_TASK_REBALANCE_GUARD_TIMEOUT_MS, e);
            return DEFAULT_TASK_REBALANCE_GUARD_TIMEOUT_MS;
        }
    }

	public Supplier<TaskDto> dataPermissionFindById(ObjectId taskId, Field fields) {
		return () -> {
			if (null != fields) {
				fields.put(USER_ID, true);
				fields.put(SYNC_TYPE, true);
				fields.put(DataPermissionHelper.FIELD_NAME, true);
				fields.put(ConnHeartbeatUtils.TASK_RELATION_FIELD, true);
			}
			return findById(taskId, fields);
		};
	}

    /**
     * 添加任务， 这里需要拆分子任务，入库需要保证原子性
     *
     * @param taskDto
     * @param user
     * @return
     */
    //@Transactional
    public TaskDto create(TaskDto taskDto, UserDetail user) {
        clearIncomingCacheKeyRevisions(taskDto);
        //新增任务校验
        taskDto.setStatus(TaskDto.STATUS_EDIT);
        restrictNewTaskAlarmReceivers(taskDto, user);
        log.debug("The save task is complete and the task will be processed, task name = {}", taskDto.getName());
        DAG dag = taskDto.getDag();

        if (StringUtils.isNotEmpty(taskDto.getCrontabExpression()) && taskDto.getCrontabExpressionFlag() != null && taskDto.getCrontabExpressionFlag()) {
            try {
                CronScheduleBuilder.cronSchedule(taskDto.getCrontabExpression());
            } catch (Exception e) {
                throw new BizException("Task.CronError");
            }
        }

        if (dag != null && CollectionUtils.isNotEmpty(dag.getNodes())) {
            List<Node> nodes = dag.getNodes();
            for (Node node : nodes) {
                if (node instanceof DatabaseNode) {
                    taskDto.setSyncType("migrate");
                    break;
                }
            }
        }

        checkTaskName(taskDto.getName(), user, taskDto.getId());

        dateNodeService.checkTaskDateNode(taskDto, user);

        boolean rename = false;
        if (taskDto.getId() != null) {
            Criteria criteria = Criteria.where("_id").is(taskDto.getId().toHexString());
            Query query = new Query(criteria);
            query.fields().include("name");
            TaskDto old = findOne(query, user);
            if (old != null) {
                String name = old.getName();
                if (StringUtils.isNotBlank(name) && StringUtils.isNotBlank(taskDto.getName()) && !name.equals(taskDto.getName())) {
                    rename = true;
                }
            }
        }

        String editVersion = buildEditVersion(taskDto);
        taskDto.setEditVersion(editVersion);
        taskDto.setTestTaskId(new ObjectId().toHexString());
        taskDto.setTransformTaskId(new ObjectId().toHexString());

        //模型推演
        setDefault(taskDto);
        validateConnectionAgentPolicy(taskDto, user);
        taskDto.setOldVersionTimezone(false);
        taskDto = save(taskDto, user);
        if (dag != null) {
            dag.setTaskId(taskDto.getId());
            //为了防止上传的json中字段值为null, 导致默认值不生效，二次补上默认值
            if (TaskDto.SYNC_TYPE_MIGRATE.equals(taskDto.getSyncType())) {
                transformSchemaAsyncService.transformSchema(dag, user, taskDto.getId());
            } else {
                transformSchemaService.transformSchemaAndUpdateTask(taskDto, user);
            }
        }

        //新增任务成功，新增校验任务
        //inspectService.saveInspect(taskDto, user);
        return taskDto;
    }

    public <T> AggregationResults<T> aggregate(org.springframework.data.mongodb.core.aggregation.Aggregation aggregation, Class<T> outputType) {
        return repository.aggregate(aggregation, outputType);
    }

    private boolean getBoolValue(Boolean v, boolean defaultValue) {
        if (v == null) {
            return defaultValue;
        }
        return v;
    }

    private int getIntValue(Integer v, int defaultValue) {
        if (v == null) {
            return defaultValue;
        }
        return v;
    }

    private String getStringValue(String v, String defaultValue) {
        if (v == null) {
            return defaultValue;
        }
        return v;
    }

    private void setDefault(TaskDto taskDto) {
        //增量滞后判断时间设置
        taskDto.setIncreHysteresis(getBoolValue(taskDto.getIncreHysteresis(), false));

        //增量数据处理模式，支持批量false  跟逐行true
        taskDto.setIncreOperationMode(getBoolValue(taskDto.getIncreOperationMode(), false));
        // 增量同步并发写入 默认关闭
        taskDto.setIncreSyncConcurrency(getBoolValue(taskDto.getIncreSyncConcurrency(), false));
        // 处理器线程数
        taskDto.setProcessorThreadNum(getIntValue(taskDto.getProcessorThreadNum(), 8));

        // 增量读取条数
        taskDto.setIncreaseReadSize(getIntValue(taskDto.getIncreaseReadSize(), 1));
        // 全量一批读取条数
        taskDto.setReadBatchSize(getIntValue(taskDto.getReadBatchSize(), 500));

        // 自动创建索引
        taskDto.setIsAutoCreateIndex(getBoolValue(taskDto.getIsAutoCreateIndex(), true));

        // 过滤设置
        taskDto.setIsFilter(getBoolValue(taskDto.getIsFilter(), false));

        // 定时调度任务
        taskDto.setIsSchedule(getBoolValue(taskDto.getIsSchedule(), false));

        // 遇到错误时停止
        taskDto.setIsStopOnError(getBoolValue(taskDto.getIsStopOnError(), true));

        // 共享挖掘
        taskDto.setShareCdcEnable(getBoolValue(taskDto.getShareCdcEnable(), false));

        // 类型 [{label: '全量+增量', value: 'initial_sync+cdc'}, {label: '全量', value: 'initial_sync'}, {label: '增量', value: 'cdc'} ]
        taskDto.setType(getStringValue(taskDto.getType(), INITIAL_SYNC_CDC));

        // 目标写入线程数
        taskDto.setWriteThreadSize(getIntValue(taskDto.getWriteThreadSize(), 8));
        taskDto.setSyncType(getStringValue(taskDto.getSyncType(), "sync"));
        taskDto.setDeduplicWriteMode(getStringValue(taskDto.getDeduplicWriteMode(), "intelligent"));

        // 删除标记
        taskDto.set_deleted(false);
        taskDto.setStatuses(new ArrayList<>());
    }

    protected void beforeSave(TaskDto task, UserDetail user) {
        //setDefault(task);

        if (null != task.getId()) {
            TaskDto existsTask = findByTaskId(task.getId(), "oldVersionTimezone");
            if (null != existsTask) {
                task.setOldVersionTimezone(existsTask.getOldVersionTimezone());
            }
        }

        DAG dag = task.getDag();
        if (dag == null) {
            return;
        }
        List<Node> nodes = dag.getNodes();
        if (CollectionUtils.isEmpty(nodes)) {
            return;
        }

        for (Node node : nodes) {
            node.setSchema(null);
            node.setOutputSchema(null);

            //设置主从合并节点的isarray属性，引擎需要用到
            if (node instanceof MergeTableNode) {
                List<MergeTableProperties> mergeProperties = ((MergeTableNode) node).getMergeProperties();
                if (CollectionUtils.isNotEmpty(mergeProperties)) {
                    for (MergeTableProperties mergeProperty : mergeProperties) {
                        MergeTableProperties.autoFillingArray(mergeProperty, false);
                    }
                }
            } else if (node instanceof CacheNode cacheNode) {
                task.setType(cacheNode.getCacheKeyRevision() != null
                        || ParentTaskDto.TYPE_INITIAL_SYNC_CDC.equals(task.getType())
                        ? ParentTaskDto.TYPE_INITIAL_SYNC_CDC : ParentTaskDto.TYPE_CDC);
                TaskDto.SyncPoint syncPoint = new TaskDto.SyncPoint();
                syncPoint.setPointType("current");
                List<Node> sources = dag.getSources();
                if (CollectionUtils.isNotEmpty(sources)) {
                    Node node1 = sources.get(0);
                    TableNode tableNode = (TableNode) node1;
                    syncPoint.setNodeId(tableNode.getId());
                    syncPoint.setNodeName(tableNode.getName());
                    syncPoint.setConnectionId(tableNode.getConnectionId());
                }

                task.setSyncPoints(Lists.of(syncPoint));
            }
        }
    }


    private record OptimisticLockGuard(String expectedEditVersion) {
    }

    /**
     * 根据id修改任务。
     *
     * @param taskDto 任务
     * @param user    用户
     * @return TaskDto
     */
    //@Transactional
    public UpdateResult updateById(TaskDto taskDto, UserDetail user, Boolean importTask) {
        AtomicReference<OptimisticLockGuard> lockGuardRef = new AtomicReference<>();
        AtomicReference<DAG> pendingDbTransformDag = new AtomicReference<>();
        TaskDto result = checkTask(taskDto, user, importTask, lockGuardRef, pendingDbTransformDag);
        if (result != null) {
            return null;
        }
        OptimisticLockGuard lockGuard = lockGuardRef.get();
        String committedEditVersion = taskDto.getEditVersion();
        String pendingEdit = pendingTransformEdit(taskDto);
        UpdateResult updateResult = lockGuard != null
                ? saveGetUpdateResultWithOptimisticLock(taskDto, user, lockGuard.expectedEditVersion())
                : saveGetUpdateResult(taskDto, user);
        if (updateResult != null && updateResult.getMatchedCount() == 1) {
            transformAfterSave(taskDto, committedEditVersion, pendingEdit, pendingDbTransformDag.get(), user);
        }
        return updateResult;
    }

    private static String pendingTransformEdit(TaskDto task) {
        // Capture the decision before save() copies the persisted task back into the request.
        return Boolean.FALSE.equals(task.getTransformed()) ? task.getEditVersion() : null;
    }

    private static boolean willRunDatabaseTransform(TaskDto task) {
        DAG dag = task == null ? null : task.getDag();
        if (dag == null) {
            return false;
        }
        return !TaskDto.SYNC_TYPE_MIGRATE.equals(task.getSyncType())
                || CollectionUtils.isNotEmpty(dag.getSourceNode());
    }

    private void transformAfterSave(TaskDto task, String committedEditVersion, String pendingEdit,
                                    DAG pendingDbTransformDag, UserDetail user) {
        if (pendingEdit != null) {
            if (pendingEdit.equals(task.getEditVersion())) {
                if (TransformSchemaService.hasFileSource(task.getDag())) {
                    transformSchemaAsyncService.transformSavedFileTask(task.getId(), pendingEdit, user);
                } else {
                    transformDatabaseTask(task, pendingDbTransformDag, committedEditVersion, user);
                }
            }
            return;
        }
        if (pendingDbTransformDag != null) {
            transformDatabaseTask(task, pendingDbTransformDag, committedEditVersion, user);
        }
    }

    private void transformDatabaseTask(TaskDto task, DAG dagOverride, String expectedEditVersion, UserDetail user) {
        DAG dag = dagOverride != null ? dagOverride : task.getDag();
        if (dag == null) {
            return;
        }
        if (TaskDto.SYNC_TYPE_MIGRATE.equals(task.getSyncType())) {
            if (CollectionUtils.isNotEmpty(dag.getSourceNode())) {
                if (expectedEditVersion != null) {
                    transformSchemaAsyncService.transformSchema(dag, user, task.getId(), expectedEditVersion);
                } else {
                    transformSchemaAsyncService.transformSchema(dag, user, task.getId());
                }
            }
        } else if (workerService.checkEngineVersion(user)) {
            if (expectedEditVersion != null) {
                transformSchemaAsyncService.transformSchema(dag, user, task.getId(), expectedEditVersion);
            } else {
                transformSchemaAsyncService.transformSchema(dag, user, task.getId());
            }
        } else {
            if (expectedEditVersion != null) {
                transformSchemaService.transformSchema(dag, user, task.getId(), expectedEditVersion);
            } else {
                transformSchemaService.transformSchema(dag, user, task.getId());
            }
        }
    }

    protected TaskDto checkTask(TaskDto taskDto, UserDetail user, Boolean importTask) {
        return checkTask(taskDto, user, importTask, null, null);
    }

    private TaskDto checkTask(TaskDto taskDto, UserDetail user, Boolean importTask,
                              AtomicReference<OptimisticLockGuard> optimisticLockRef,
                              AtomicReference<DAG> pendingDbTransformDag) {
        checkTaskInspectFlag(taskDto);
        //根据id校验当前需要更新到任务是否存在
        TaskDto oldTaskDto = null;

        if (StringUtils.isNotEmpty(taskDto.getCrontabExpression()) && taskDto.getCrontabExpressionFlag() != null && taskDto.getCrontabExpressionFlag()) {
            try {
                CronScheduleBuilder.cronSchedule(taskDto.getCrontabExpression());
            } catch (Exception e) {
                throw new BizException("Task.CronError");
            }
        }

        if (taskDto.getId() != null) {
            oldTaskDto = findById(taskDto.getId());
            if (oldTaskDto != null) {
                taskDto.setSyncType(oldTaskDto.getSyncType());
                taskDto.setTestTaskId(oldTaskDto.getTestTaskId());
                taskDto.setTransformTaskId(oldTaskDto.getTransformTaskId());

                TaskServiceUtil.copyAccessNodeInfo(oldTaskDto, taskDto);
                log.debug("old task = {}", oldTaskDto);
            }
        }

        if (oldTaskDto == null) {
            log.debug("task not found, need create new task, task id = {}", taskDto.getId());
            taskDto.setId(null);
            return create(taskDto, user);
        }

        validateConnectionAgentPolicyBeforeSave(taskDto, oldTaskDto, user);


        dateNodeService.checkTaskDateNode(taskDto, user);

        boolean agentReq = isAgentReq();
        String reqEditVersion = taskDto.getEditVersion();
        String oldEditVersion = oldTaskDto.getEditVersion();
        String reqPageVersion = taskDto.getPageVersion();
        if (!agentReq && !Boolean.TRUE.equals(importTask)) {
            if (reqEditVersion != null && !Objects.equals(oldEditVersion, reqEditVersion)) {
                if (reqPageVersion != null && oldTaskDto.getPageVersion() != null && !oldTaskDto.getPageVersion().equals(reqPageVersion)) {
                    throw new BizException("Task.OldVersion");
                }
            }
            if (optimisticLockRef != null && reqEditVersion != null) {
                optimisticLockRef.set(new OptimisticLockGuard(oldEditVersion));
            }
        }

        updateShareCacheKeyRevision(taskDto, oldTaskDto);

        //改名不能重复
        if (StringUtils.isNotBlank(taskDto.getName()) && !taskDto.getName().equals(oldTaskDto.getName())) {
            checkTaskName(taskDto.getName(), user, taskDto.getId());
        }

        // supplement migrate_field_rename_processor fieldMapping data
        //supplementMigrateFieldMapping(taskDto, user);
        taskSaveService.syncTaskSetting(taskDto, user);
        // 正则选表的最新匹配表由 syncTaskSetting 写回 tableNames，新增表必须在其之后计算
        buildLdpNewTables(taskDto, oldTaskDto);

        //校验dag
        DAG dag = taskDto.getDag();
        boolean hasFileSource = TransformSchemaService.hasFileSource(dag);
        // Even an immediate database callback must see the removal of the last file source.
        boolean transformAfterSave = dag != null && (hasFileSource || TransformSchemaService.hasFileSource(oldTaskDto.getDag()));
        boolean deferDbTransform = false;
        boolean rotateEditVersion = (!agentReq && !Boolean.TRUE.equals(importTask)) || transformAfterSave;
        if (dag != null && !transformAfterSave) {
            if (pendingDbTransformDag != null) {
                if (willRunDatabaseTransform(taskDto)) {
                    pendingDbTransformDag.set(dag);
                    deferDbTransform = true;
                    rotateEditVersion = true;
                }
            } else {
                transformDatabaseTask(taskDto, null, null, user);
            }
        } else if (dag == null && rotateEditVersion && pendingDbTransformDag != null
                && Boolean.FALSE.equals(oldTaskDto.getTransformed())
                && oldTaskDto.getDag() != null
                && !TransformSchemaService.hasFileSource(oldTaskDto.getDag())
                && willRunDatabaseTransform(oldTaskDto)) {
            pendingDbTransformDag.set(oldTaskDto.getDag());
        }
        log.debug("check task dag complete, task id =- {}", taskDto.getId());

        if (rotateEditVersion) {
            taskDto.setEditVersion(nextEditVersion(taskDto, oldEditVersion));
        }
        checkUnwindProcess(dag);


        //更新任务
        log.debug("update task, task dto = {}", taskDto);
        // Persist readiness with the new edit. Pre-save transforms own their readiness independently.
        taskDto.setTransformed((transformAfterSave || deferDbTransform) ? Boolean.FALSE : null);
        taskDto.setTransformUuid(null);
        taskDto.setTransformDagHash(0);

        taskDto.setWriteBatchSize(null);
        taskDto.setWriteBatchWaitMs(null);

        if (StringUtils.isEmpty(taskDto.getTestTaskId())) {
            taskDto.setTestTaskId(new ObjectId().toHexString());
        }
        if (StringUtils.isEmpty(taskDto.getTransformTaskId())) {
            taskDto.setTransformTaskId(new ObjectId().toHexString());
        }
        if(CollectionUtils.isEmpty(taskDto.getLdpNewTables())){
            taskDto.setLdpNewTables(null);
        }
        if (!Boolean.TRUE.equals(importTask) && oldTaskDto != null) {
            taskDto.setAlarmReceivers(oldTaskDto.getAlarmReceivers());
            taskDto.setEmailReceivers(oldTaskDto.getEmailReceivers());
        } else if (!Boolean.TRUE.equals(importTask)) {
            restrictNewTaskAlarmReceivers(taskDto, user);
        }
        if (hasFileSource) {
            transformSchemaService.preserveLegacyFileModelInputs(oldTaskDto, dag);
        }
        return null;
    }

    private void validateConnectionAgentPolicyBeforeSave(TaskDto taskDto, TaskDto oldTaskDto, UserDetail user) {
        TaskDto validationTask = taskDto;
        if (taskDto.getDag() == null && oldTaskDto != null) {
            validationTask = new TaskDto();
            BeanUtils.copyProperties(oldTaskDto, validationTask);
            if (StringUtils.isNotBlank(taskDto.getAccessNodeType())) {
                validationTask.setAccessNodeType(taskDto.getAccessNodeType());
            }
            if (taskDto.getAccessNodeProcessId() != null) {
                validationTask.setAccessNodeProcessId(taskDto.getAccessNodeProcessId());
            }
            if (taskDto.getPriorityProcessId() != null) {
                validationTask.setPriorityProcessId(taskDto.getPriorityProcessId());
            }
            if (taskDto.getAttrs() != null) {
                validationTask.setAttrs(taskDto.getAttrs());
            }
        } else if (oldTaskDto != null) {
            validationTask = new TaskDto();
            BeanUtils.copyProperties(taskDto, validationTask);
        }
        if (oldTaskDto != null) {
            // The request may omit or spoof user_id. Resolve task groups as the stored owner.
            validationTask.setUserId(oldTaskDto.getUserId());
        }
        validateConnectionAgentPolicy(validationTask, user);
    }

    /**
     * 项目导入其余配置一致时仍写入告警字段，不改变任务状态。
     */
    public void patchImportedAlarm(TaskDto imported, UserDetail user) {
        if (imported == null || imported.getId() == null) {
            return;
        }
        TaskDto existing = findById(imported.getId());
        if (existing == null || TaskConfigCompareUtil.isAlarmConfigEqual(imported, existing)) {
            return;
        }
        Update update = new Update();
        copyAlarmField(update, "alarmSettings", imported.getAlarmSettings());
        copyAlarmField(update, "alarmRules", imported.getAlarmRules());
        copyAlarmField(update, "emailReceivers", imported.getEmailReceivers());
        copyAlarmField(update, "alarmReceivers", imported.getAlarmReceivers());
        update(Query.query(Criteria.where("_id").is(imported.getId())), update);
        writeImportedAlarmReceiverAudit(existing, imported, user);
    }

    /**
     * 项目导入前把接收人映射到当前环境。映射不到的条目丢弃并返回警告，不中断整批导入。
     */
    public List<String> prepareImportedAlarmReceivers(TaskDto imported) {
        return alarmReceiverTransfer.remapForImport(imported);
    }

    /**
     * 导入映射完以后，USER / USER_GROUP 也要过范围校验：相对<b>实际写入目标</b>当前列表新增、且不在导入者范围内的条目丢弃并返回警告。
     * 基准必须就是这次导入要覆盖的任务，不能按包里的 _id 去查：import_as_copy 命中 _id 时会换新 id 写成导入者自己的新任务，
     * replace 写入的是同名任务，按 _id 做差就能借到别人任务上的引用。
     */
    public List<String> restrictImportedAlarmReceivers(TaskDto imported, UserDetail user, ImportModeEnum importMode) {
        if (alarmReceiverAccess == null || imported == null || CollectionUtils.isEmpty(imported.getAlarmReceivers())) {
            return new ArrayList<>();
        }
        TaskDto target = findImportOverwriteTarget(imported, user, importMode);
        return describeDroppedReceivers(alarmReceiverAccess.retainInScope(user, imported,
                target == null ? null : target.getAlarmReceivers()));
    }

    /**
     * 这次导入会覆盖的已有任务，查询条件与 batchImport 各模式选择覆盖目标时一致（同样按调用者可见范围 findOne）：
     * GROUP_IMPORT 按 _id，REPLACE / REUSE_EXISTING 按名称；其余模式以及没命中时都是新任务，返回 null。
     */
    protected TaskDto findImportOverwriteTarget(TaskDto imported, UserDetail user, ImportModeEnum importMode) {
        Criteria criteria;
        if (ImportModeEnum.GROUP_IMPORT.equals(importMode)) {
            if (imported.getId() == null) {
                return null;
            }
            criteria = Criteria.where("_id").is(imported.getId());
        } else if (ImportModeEnum.REPLACE.equals(importMode) || ImportModeEnum.REUSE_EXISTING.equals(importMode)) {
            criteria = Criteria.where("name").is(imported.getName());
        } else {
            return null;
        }
        Query query = new Query(criteria.and(IS_DELETED).ne(true));
        query.fields().include("_id", "alarmReceivers");
        return findOne(query, user);
    }

    /**
     * 新建任务（POST、confirm 新建、复制）不回填旧值，请求体里的 USER / USER_GROUP 必须在调用者范围内，越界的直接去掉。
     */
    protected void restrictNewTaskAlarmReceivers(TaskDto taskDto, UserDetail user) {
        if (alarmReceiverAccess == null || taskDto == null || CollectionUtils.isEmpty(taskDto.getAlarmReceivers())) {
            return;
        }
        List<String> dropped = describeDroppedReceivers(alarmReceiverAccess.retainInScope(user, taskDto, null));
        if (!dropped.isEmpty()) {
            log.warn("Alarm receivers out of caller scope dropped on new task, name={}, dropped={}", taskDto.getName(), dropped);
        }
    }

    private static List<String> describeDroppedReceivers(List<AlarmReceiver> dropped) {
        List<String> warnings = new ArrayList<>();
        if (dropped != null) {
            for (AlarmReceiver receiver : dropped) {
                warnings.add("Alarm receiver " + receiver.getType() + ":" + receiver.getId() + " is out of your directory scope, dropped");
            }
        }
        return warnings;
    }
    @Autowired(required = false)
    private AuditFinalizer auditFinalizer;


    @Autowired
    @Lazy
    public void setAlarmReceiverAccess(AlarmReceiverAccess alarmReceiverAccess) {
        this.alarmReceiverAccess = alarmReceiverAccess;
    }

    /** 整条覆盖前读出旧接收人，覆盖后才能写出 before/after 审计 */
    protected TaskDto findAlarmReceiversForAudit(ObjectId taskId) {
        return taskId == null ? null : findByTaskId(taskId, "name", "alarmReceivers", "emailReceivers");
    }

    protected void writeImportedAlarmReceiverAudit(TaskDto existing, TaskDto imported, UserDetail user) {
        if (userLogService == null || user == null || existing == null || imported == null || imported.getId() == null) {
            return;
        }
        if (TaskConfigCompareUtil.isAlarmReceiverEqual(existing, imported)) {
            return;
        }
        try {
            Map<String, Object> diff = new LinkedHashMap<>();
            diff.put("before", existing.getAlarmReceivers() != null ? existing.getAlarmReceivers() : existing.getEmailReceivers());
            diff.put("after", imported.getAlarmReceivers() != null ? imported.getAlarmReceivers() : imported.getEmailReceivers());
            userLogService.addUserLog(Modular.ALARM_RECEIVER, Operation.UPDATE, user, imported.getId().toHexString(),
                    imported.getName() != null ? imported.getName() : existing.getName(), "import", JSON.toJSONString(diff));
        } catch (Exception ex) {
            log.warn("failed to write imported alarm receiver audit, taskId={}", imported.getId(), ex);
        }
    }

    private void copyAlarmField(Update update, String field, Object value) {
        if (value == null) {
            update.unset(field);
        } else {
            update.set(field, value);
        }
    }

    public TaskDto updateById(TaskDto taskDto, UserDetail user) {
        AtomicReference<OptimisticLockGuard> lockGuardRef = new AtomicReference<>();
        AtomicReference<DAG> pendingDbTransformDag = new AtomicReference<>();
        TaskDto result = checkTask(taskDto, user, false, lockGuardRef, pendingDbTransformDag);
        if (result != null) {
            return result;
        }
        OptimisticLockGuard lockGuard = lockGuardRef.get();
        String committedEditVersion = taskDto.getEditVersion();
        String pendingEdit = pendingTransformEdit(taskDto);
        TaskDto saved = lockGuard != null
                ? saveWithOptimisticLock(taskDto, user, lockGuard.expectedEditVersion())
                : save(taskDto, user);
        transformAfterSave(taskDto, committedEditVersion, pendingEdit, pendingDbTransformDag.get(), user);
        return saved;
    }

    private static String nextEditVersion(TaskDto taskDto, String oldEditVersion) {
        String editVersion = buildEditVersion(taskDto);
        if (oldEditVersion != null) {
            try {
                long oldVer = Long.parseLong(oldEditVersion);
                long newVer = Long.parseLong(editVersion);
                if (newVer <= oldVer) {
                    return String.valueOf(oldVer + 1L);
                }
            } catch (NumberFormatException ignored) {
                if (Objects.equals(editVersion, oldEditVersion)) {
                    return editVersion + "-1";
                }
            }
        }
        return editVersion;
    }

    private TaskDto saveWithOptimisticLock(TaskDto dto, UserDetail userDetail, String expectedEditVersion) {
        Assert.notNull(dto, "Dto must not be null!");
        beforeSave(dto, userDetail);
        TaskEntity entity = convertToEntity(TaskEntity.class, dto);
        TaskEntity persisted = repository.saveWithOptimisticLock(entity, userDetail, expectedEditVersion);
        if (persisted == null) {
            throw new BizException("Task.OldVersion");
        }
        BeanUtils.copyProperties(persisted, dto);
        return dto;
    }

    private UpdateResult saveGetUpdateResultWithOptimisticLock(TaskDto dto, UserDetail userDetail, String expectedEditVersion) {
        Assert.notNull(dto, "Dto must not be null!");
        beforeSave(dto, userDetail);
        TaskEntity entity = convertToEntity(TaskEntity.class, dto);
        UpdateResult result = repository.saveGetUpdateResultWithOptimisticLock(entity, userDetail, expectedEditVersion);
        if (result == null || result.getMatchedCount() == 0) {
            throw new BizException("Task.OldVersion");
        }
        return result;
    }

    protected void buildLdpNewTables(TaskDto taskDto, TaskDto oldTaskDto) {
        if (!TaskDto.SYNC_TYPE_MIGRATE.equals(taskDto.getSyncType()) || ParentTaskDto.TYPE_CDC.equals(taskDto.getType())) {
            return;
        }
        DAG newDag = taskDto.getDag();
        if (newDag == null) {
            return;
        }
        List<String> runTables = measurementServiceV2.findRunTable(taskDto.getId().toHexString(), oldTaskDto.getTaskRecordId());
        if (CollectionUtils.isNotEmpty(runTables)) {
            LinkedList<DatabaseNode> newSourceNode = newDag.getSourceNode();
            if (CollectionUtils.isNotEmpty(newSourceNode)) {
                DatabaseNode newFirst = newSourceNode.getFirst();
                if (newFirst.getTableNames() != null) {
                    List<String> newTableNames = new ArrayList<>(newFirst.getTableNames());
                    newTableNames.removeAll(runTables);
                    taskDto.setLdpNewTables(newTableNames);
                }
            }
        } else if (null != taskDto.getAttrs() && taskDto.getAttrs().get("syncProgress") instanceof Map) {
            buildLdpNewTablesFromBatchOffset(taskDto, newDag);
        } else if (CollectionUtils.isNotEmpty(taskDto.getLdpNewTables())) {
            taskDto.setLdpNewTables(null);
        }
    }

    protected void buildLdpNewTablesFromBatchOffset(TaskDto taskDto, DAG newDag) {
        Map<?, ?> syncProgress = (Map<?, ?>) taskDto.getAttrs().get("syncProgress");
        if (syncProgress == null || syncProgress.isEmpty()) {
            return;
        }
        ObjectMapper objectMapper = new ObjectMapper();
        Set<String> syncedTables = new HashSet<>();
        for (Object v : syncProgress.values()) {
            Map<String, Object> resultMap;
            try {
                resultMap = objectMapper.readValue(v.toString(), new TypeReference<Map<String, Object>>() {});
            } catch (Exception e) {
                throw new BizException("Task.nodeRefresh", e);
            }
            Object rawBatchOffset = resultMap == null ? null : resultMap.get("batchOffset");
            if (!(rawBatchOffset instanceof String batchOffset) || StringUtils.isBlank(batchOffset)) {
                continue;
            }
            if (batchOffset.startsWith(ENCODE_PREFIX)) {
                batchOffset = StringUtils.removeStart(batchOffset, ENCODE_PREFIX);
            }
            byte[] bytes = java.util.Base64.getDecoder().decode(batchOffset.replace("\r\n", ""));
            Object decoded = InstanceFactory.instance(ObjectSerializable.class).toObject(bytes);
            if (decoded instanceof Map<?, ?> tablesMap) {
                for (Object key : tablesMap.keySet()) {
                    if (key != null) {
                        syncedTables.add(key.toString());
                    }
                }
            }
        }
        LinkedList<DatabaseNode> newSourceNode = newDag.getSourceNode();
        if (CollectionUtils.isNotEmpty(newSourceNode)) {
            DatabaseNode newFirst = newSourceNode.getFirst();
            if (newFirst.getTableNames() != null) {
                List<String> newTableNames = new ArrayList<>(newFirst.getTableNames());
                newTableNames.removeAll(syncedTables);
                taskDto.setLdpNewTables(newTableNames);
            }
        }
    }

    public TaskDto updateAfter(TaskDto taskDto, UserDetail user) {
        taskSaveService.syncTaskSetting(taskDto, user);
        return save(taskDto, user);
    }


    @Override
    public TaskDto replaceById(ObjectId id, TaskDto task, UserDetail user) {
        rejectGenericShareCacheDagWrite(task, Query.query(Criteria.where("_id").is(id)), user);
        return super.replaceById(id, task, user);
    }

    @Override
    public TaskDto replaceOrInsert(TaskDto task, UserDetail user) {
        Query query = Query.query(Criteria.where("_id").is(task.getId()));
        rejectGenericShareCacheDagWrite(task, query, user);
        return super.replaceOrInsert(task, user);
    }

    @Override
    public TaskDto upsertByWhere(Where where, TaskDto task, UserDetail user) {
        if (task.getDag() != null) {
            rejectGenericShareCacheDagWrite(task, repository.filterToQuery(new Filter(where)), user);
        }
        return super.upsertByWhere(where, task, user);
    }

    @Override
    public long updateByWhere(Where where, TaskDto task, UserDetail user) {
        if (task.getDag() != null) {
            rejectGenericShareCacheDagWrite(task, repository.filterToQuery(new Filter(where)), user);
        }
        return super.updateByWhere(where, task, user);
    }

    @Override
    public long updateByWhere(Where where, Document update, UserDetail user) {
        boolean editsDag = false;
        for (Map.Entry<String, Object> operator : update.entrySet()) {
            if (!(operator.getValue() instanceof Document fields)) continue;
            for (Map.Entry<String, Object> field : fields.entrySet()) {
                String path = field.getKey();
                Object value = field.getValue();
                if ("$set".equals(operator.getKey()) && "dag.nodes.$.needCreateIndex".equals(path)
                        && value instanceof List<?> indexes && indexes.stream().allMatch(String.class::isInstance)) {
                    continue;
                }
                if (isDagPath(path) || ("$rename".equals(operator.getKey())
                        && value instanceof String destination && isDagPath(destination))) {
                    editsDag = true;
                    if (changesCacheNodeTypeOrRevision(path, value)) {
                        throw new BizException("Task.ShareCacheUseDedicatedUpdate");
                    }
                }
            }
        }
        if (editsDag) {
            rejectGenericShareCacheDagWrite(null, repository.filterToQuery(new Filter(where)), user);
        }
        return super.updateByWhere(where, update, user);
    }

    private static boolean isDagPath(String path) {
        return "dag".equals(path) || path.startsWith("dag.");
    }

    private static boolean changesCacheNodeTypeOrRevision(String path, Object value) {
        return path.endsWith(".cacheKeyRevision") || containsRawCacheNode(value)
                || (path.endsWith(".catalog") && "memCache".equals(value))
                || (path.endsWith(".type") && "mem_cache".equals(value));
    }

    private static boolean containsRawCacheNode(Object value) {
        if (value instanceof Map<?, ?> map) {
            return "memCache".equals(map.get(CATALOG)) || "mem_cache".equals(map.get("type"))
                    || map.values().stream().anyMatch(TaskServiceImpl::containsRawCacheNode);
        }
        if (value instanceof Collection<?> values) {
            return values.stream().anyMatch(TaskServiceImpl::containsRawCacheNode);
        }
        return false;
    }

    private void rejectGenericShareCacheDagWrite(TaskDto incoming, Query query, UserDetail user) {
        boolean incomingCache = incoming != null && incoming.getDag() != null
                && CollectionUtils.isNotEmpty(incoming.getDag().getNodes())
                && incoming.getDag().getNodes().stream().anyMatch(CacheNode.class::isInstance);
        var cacheFilter = Criteria.where(DAG_NODES).elemMatch(new Criteria().orOperator(
                Criteria.where(CATALOG).is("memCache"), Criteria.where("type").is("mem_cache"))).getCriteriaObject();
        Query existingCache = new org.springframework.data.mongodb.core.query.BasicQuery(
                new Document("$and", List.of(query.getQueryObject(), cacheFilter)));
        if (incomingCache || repository.count(existingCache, user) > 0) {
            throw new BizException("Task.ShareCacheUseDedicatedUpdate");
        }
    }

    private static void clearIncomingCacheKeyRevisions(TaskDto task) {
        DAG dag = task.getDag();
        if (dag != null && CollectionUtils.isNotEmpty(dag.getNodes())) {
            for (Node node : dag.getNodes()) {
                if (node instanceof CacheNode cacheNode) {
                    cacheNode.setCacheKeyRevision(null);
                }
            }
        }
    }

    void updateShareCacheKeyRevision(TaskDto task, TaskDto previousTask) {
        task.setResetShareCacheTimestamps(false);
        clearIncomingCacheKeyRevisions(task);
        if (!(getCacheNode(task) instanceof CacheNode current)
                || !(getCacheNode(previousTask) instanceof CacheNode previous)) {
            return;
        }
        task.setShareCache(true);
        boolean sameKeySpace = Objects.equals(current.getCacheKeys(), previous.getCacheKeys())
                && new HashSet<>(CollectionUtils.emptyIfNull(current.getFields()))
                        .equals(new HashSet<>(CollectionUtils.emptyIfNull(previous.getFields())))
                && Objects.equals(current.getCacheName(), previous.getCacheName())
                && sameShareCacheSource(task, previousTask);
        if (sameKeySpace && Objects.equals(current.getExternalStorageId(), previous.getExternalStorageId())) {
            current.setCacheKeyRevision(previous.getCacheKeyRevision());
            task.setType(previousTask.getType());
            return;
        }

        ExternalStorageDto storage = resolveShareCacheStorage(current.getExternalStorageId());
        if (storage == null) {
            throw new BizException("Task.ShareCacheStorageUnavailable");
        }
        if (sameKeySpace) {
            ExternalStorageDto previousStorage = resolveShareCacheStorage(previous.getExternalStorageId());
            if (previousStorage != null && storage.getId() != null && storage.getId().equals(previousStorage.getId())) {
                current.setCacheKeyRevision(previous.getCacheKeyRevision());
                task.setType(previousTask.getType());
                return;
            }
        }
        if (previousTask.getStatus() != null
                && !TaskOpStatusEnum.to_start_status.v().contains(previousTask.getStatus())) {
            throw new BizException("Task.StartStatusInvalid");
        }
        if (!ExternalStorageType.mongodb.name().equals(storage.getType())) {
            throw new BizException("Task.ShareCacheStorageUnsupported");
        }
        String revision = nextCacheKeyRevision(previous.getCacheKeyRevision(), new ObjectId().toHexString());
        // MongoDB and Hazelcast generations are tracked by cache name, even across task replacements.
        current.setCacheKeyRevision(nextCacheKeyRevision(
                repository.findPublishedCacheKeyRevision(current.getCacheName()), revision));
        // A new physical key space must start from a snapshot rather than resume an old CDC offset.
        clearShareCacheProgress(task);
        task.setResetShareCacheTimestamps(true);
        task.setSnapshotDoneAt(null);
        task.setCurrentEventTimestamp(null);
        task.setNodeCurrentEventTimestamp(null);
    }

    static String nextCacheKeyRevision(String previous, String candidate) {
        if (previous == null || !ObjectId.isValid(previous) || candidate.compareTo(previous) > 0) {
            return candidate;
        }
        var successor = new java.math.BigInteger(previous, 16).add(java.math.BigInteger.ONE);
        if (successor.bitLength() > 96) {
            throw new IllegalStateException("Cache key revision space exhausted");
        }
        return String.format("%024x", successor);
    }

    private static void clearShareCacheProgress(TaskDto task) {
        task.setMilestones(null);
        Map<String, Object> attrs = new HashMap<>(Optional.ofNullable(task.getAttrs()).orElseGet(Collections::emptyMap));
        attrs.remove(SYNC_PROGRESS);
        attrs.remove("SNAPSHOT_ORDER_LIST");
        attrs.remove(EDGE_MILESTONES);
        attrs.remove("milestone");
        attrs.remove("nodeMilestones");
        AutoInspectUtil.removeProgress(attrs);
        attrs.remove(HeartbeatWatchdog.CONFIG);
        attrs.remove(HeartbeatWatchdog.HEALTH);
        attrs.remove(HeartbeatWatchdog.RECOVERY);
        task.setAttrs(attrs);
    }

    private static boolean sameShareCacheSource(TaskDto current, TaskDto previous) {
        List<Node> currentSources = shareCacheSources(current);
        List<Node> previousSources = shareCacheSources(previous);
        if (currentSources.size() != previousSources.size()) {
            return false;
        }
        for (int index = 0; index < currentSources.size(); index++) {
            if (!(currentSources.get(index) instanceof TableNode currentSource)
                    || !(previousSources.get(index) instanceof TableNode previousSource)
                    || !Objects.equals(currentSource.getConnectionId(), previousSource.getConnectionId())
                    || !Objects.equals(currentSource.getTableName(), previousSource.getTableName())) {
                return false;
            }
        }
        return true;
    }

    private static List<Node> shareCacheSources(TaskDto task) {
        DAG dag = task.getDag();
        return dag == null ? Collections.emptyList() : dag.getSources();
    }

    private static void resetCopiedCache(TaskDto task) {
        DAG dag = task.getDag();
        if (dag == null || CollectionUtils.isEmpty(dag.getNodes())) {
            return;
        }
        boolean hasCache = false;
        for (Node node : dag.getNodes()) {
            if (node instanceof CacheNode cacheNode) {
                cacheNode.setCacheName(task.getName());
                cacheNode.setName(task.getName());
                cacheNode.setCacheKeyRevision(null);
                hasCache = true;
            }
        }
        if (hasCache) {
            task.setResetShareCacheTimestamps(true);
            task.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            clearShareCacheProgress(task);
            task.setSnapshotDoneAt(null);
            task.setCurrentEventTimestamp(null);
            task.setNodeCurrentEventTimestamp(null);
        }
    }

    private ExternalStorageDto resolveShareCacheStorage(String storageId) {
        ExternalStorageDto storage = storageId != null && ObjectId.isValid(storageId)
                ? externalStorageService.findNotCheckById(storageId) : null;
        if (storage == null) {
            storage = externalStorageService.findOne(Query.query(Criteria.where("defaultStorage").is(true)));
        }
        if (storage == null) {
            storage = externalStorageService.findOne(
                    Query.query(Criteria.where("name").is("Tapdata MongoDB External Storage")));
        }
        return storage;
    }

    public TaskDto updateShareCacheTask(
            String id,
            SaveShareCacheParam saveShareCacheParam,
            UserDetail user,
            boolean canStart
    ) {
        TaskDto taskDto = findById(MongoUtils.toObjectId(id));
        parseCacheToTaskDto(saveShareCacheParam, taskDto);

        updateById(taskDto, user);
        if (canStart) {
            start(taskDto.getId(), user);
        }
        return taskDto;

    }


    private void checkTaskName(String newName, UserDetail user) {
        checkTaskName(newName, user, null);
    }

    public void checkTaskName(String newName, UserDetail user, ObjectId id) {
        if (StringUtils.isBlank(newName)) {
            throw new BizException("Task.NameIsNull");
        }
        if (checkTaskNameNotError(newName, user, id)) {
            throw new BizException("Task.RepeatName");
        }
    }

    public boolean checkTaskNameNotError(String newName, UserDetail user, ObjectId id) {

        Criteria criteria = Criteria.where("name").is(newName).and(IS_DELETED).ne(true);
        if (id != null) {
            criteria.and("_id").ne(id);
        }
        Query query = new Query(criteria);
        long count = count(query, user);
        return count > 0;
    }


    /**
     * 确认保存并启动。
     *
     * @param taskDto 任务
     * @param user    用户
     * @return
     */
    public TaskDto confirmStart(TaskDto taskDto, UserDetail user, boolean confirm) {
        taskDto = confirmById(taskDto, user, confirm);
        try {
            if (taskScheduleService != null && taskDto.usesConnectionAgentPolicy()) {
                startWithValidatedConnectionPolicy(taskDto, user, "11");
            } else {
                start(taskDto, user, "11");
            }
        } catch (Exception e) {
            monitoringLogsService.startTaskErrorLog(taskDto, user, e, Level.ERROR);
            throw e;
        }
        return findById(taskDto.getId(), user);
    }

    /**
     * 编辑和新增都是调用的这个方法
     *
     * @param taskDto 任务
     * @param user    用户
     * @return
     */
    public TaskDto confirmById(TaskDto taskDto, UserDetail user, boolean confirm) {
        if (Objects.nonNull(taskDto.getId())) {
            TaskDto temp = findById(taskDto.getId());
            TaskServiceUtil.copyAccessNodeInfo(temp, taskDto);
        }
        // check task inspect flag
        checkTaskInspectFlag(taskDto);

        if (taskScheduleService == null || !taskDto.usesConnectionAgentPolicy()) {
            checkDagAgentConflict(taskDto, user, true);
        }

        checkDDLConflict(taskDto);

        //saveInspect(existedTask, taskDto, user);

        checkShareCdcStatus(taskDto, user);


        return confirmById(taskDto, user, confirm, false);
    }



    protected void checkShareCdcStatus(TaskDto taskDto,UserDetail user){
        if( null != taskDto.getShareCdcEnable() && !taskDto.getShareCdcEnable() &&  null != taskDto.getShareCdcStop() && StringUtils.isNotBlank(taskDto.getShareCdcStopMessage())){
            Update set = new Update();
            set.unset(SHARE_CDC_STOP).unset(SHARE_CDC_STOP_MESSAGE);
            Criteria criteriaTask = Criteria.where("_id").is(taskDto.getId());
            update(new Query(criteriaTask), set,user);
        }
    }

    protected void checkDDLConflict(TaskDto taskDto) {
        LinkedList<DatabaseNode> sourceNode = taskDto.getDag().getSourceNode();
        if (CollectionUtils.isNotEmpty(sourceNode)) {
            return;
        }
        boolean enableDDL = sourceNode.stream().anyMatch(DataParentNode::getEnableDDL);
        if (!enableDDL) {
            return;
        }

        FunctionUtils.isTureOrFalse(TaskDto.SYNC_TYPE_MIGRATE.equals(taskDto.getSyncType())).trueOrFalseHandle(
                () -> {
                    boolean anyMatch = taskDto.getDag().getNodes().stream().anyMatch(n -> n instanceof MigrateJsProcessorNode || n instanceof MigratePyProcessNode);
                    FunctionUtils.isTure(anyMatch).throwMessage("Task.DDL.Conflict.Migrate");
                },
                () -> {
                    boolean anyMatch = taskDto.getDag().getNodes().stream().anyMatch(n -> n instanceof JsProcessorNode || n instanceof PyProcessNode);
                    FunctionUtils.isTure(anyMatch).throwMessage("Task.DDL.Conflict.Sync");
                }
        );
    }

    public void checkTaskInspectFlag (TaskDto taskDto) {
//        if (taskDto.isAutoInspect() && !taskDto.isCanOpenInspect()) {
//            throw new BizException("Task.CanNotSupportInspect");
//        }
    }


    //编辑一个复制，要根据属性判断是否删除原来的inspect
    //源数据库或者目标数据库变动，要删除
    //源表或者目标秒变动，要删除
    protected Boolean isInspectPropertyChanged(TaskDto existedTask, TaskDto newTask) {
        Boolean changed = false;

        DatabaseNode existedSourceDataNode = (DatabaseNode) getSourceNode(existedTask);
        DatabaseNode existedTargetDataNode = (DatabaseNode) getTargetNode(existedTask);


        DatabaseNode newSourceDataNode = (DatabaseNode) getSourceNode(newTask);
        DatabaseNode newTargetDataNode = (DatabaseNode) getTargetNode(newTask);

        if (null == existedSourceDataNode || null == existedTargetDataNode ||
                null == newSourceDataNode || null == newTargetDataNode){
            throw new BizException(ILLEGAL_ARGUMENT,"dataNode");
        }
        if (!existedSourceDataNode.getName().equals(newSourceDataNode.getName()) ||
                !existedTargetDataNode.getName().equals(newTargetDataNode.getName())
        ) {
            changed = true;
        } else {
            List<SyncObjects> newSyncObjects = newTargetDataNode.getSyncObjects();
            List<SyncObjects> existedSyncObjects = existedTargetDataNode.getSyncObjects();
            Optional<SyncObjects> newTableSyncObject = newSyncObjects.stream().filter(e -> TABLE.equals(e.getType())).findFirst();
            Optional<SyncObjects> existedTableSyncObject = existedSyncObjects.stream().filter(e -> TABLE.equals(e.getType())).findFirst();

            if (existedTableSyncObject.isPresent() && newTableSyncObject.isPresent()) {
                List<String> existedSourceTableNames = existedTableSyncObject.get().getObjectNames();
                List<String> newSourceTableNames = newTableSyncObject.get().getObjectNames();
                if (!existedSourceTableNames.equals(newSourceTableNames)) {
                    changed = true;
                }
            }
        /*    SyncObjects existedTopicSyncObject = existedSyncObjects.stream().filter(e -> "topic".equals(e.getType())).findFirst().get();
            SyncObjects existedQueueSyncObject = existedSyncObjects.stream().filter(e -> "queue".equals(e.getType())).findFirst().get();
            if (!existedTopicSyncObject.getObjectNames().equals(newTopicSyncObject.getObjectNames()) ||
                    !existedQueueSyncObject.getObjectNames().equals(newQueueSyncObject.getObjectNames())) {
                changed = true;
            }*/
        }

        return changed;
    }

    /**
     * @see DataFlowEvent#CONFIRM
     * @param taskDto
     * @param user
     * @param confirm
     * @param importTask
     * @return
     */
    public TaskDto confirmById(TaskDto taskDto, UserDetail user, boolean confirm, boolean importTask) {
        DAG dag = taskDto.getDag();

        if (!taskDto.getShareCache()) {
            if (!importTask) {
                Map<String, List<Message>> validateMessage = dag.validate();
                if (!validateMessage.isEmpty()) {
                    throw new BizException(TASK_LIST_WARN_MESSAGE, validateMessage);
                }
            }
        }

        updateById(taskDto, user,importTask);

        StateMachineResult stateMachineResult = stateMachineService.executeAboutTask(taskDto, DataFlowEvent.CONFIRM, user);

        return taskDto;
    }

    public void checkEngineStatus(TaskDto taskDto, UserDetail user) {
        String accessNodeType = taskDto.getAccessNodeType();
        List<String> taskProcessIdList = agentGroupService.getProcessNodeListWithGroup(taskDto, user);
        if (AccessNodeTypeEnum.isGroupManually(accessNodeType) && taskProcessIdList.isEmpty()) {
            throw new BizException(AGENT_NOT_FOUND);
        }
        List<Worker> availableAgentByAccessNode = workerService.findAvailableAgentByAccessNode(user, taskProcessIdList);
        if (CollectionUtils.isEmpty(availableAgentByAccessNode)) {
            throw new BizException(AGENT_NOT_FOUND);
        }
    }

    public void checkDagAgentConflict(TaskDto taskDto, UserDetail user, boolean showListMsg) {
        if (Boolean.TRUE.equals(taskDto.getShareCache())) {
            return;
        }
        if (taskScheduleService != null && taskDto.usesConnectionAgentPolicy()) {
            validateConnectionAgentPolicy(taskDto, user);
            return;
        }

        DAG dag = taskDto.getDag();
        List<String> connectionIdList = new ArrayList<>();
        dag.getNodes().forEach(node -> {
            if (node instanceof DataParentNode) {
                connectionIdList.add(((DataParentNode<?>) node).getConnectionId());
            }
        });
        List<String> taskProcessIdList = taskDto.getAccessNodeProcessIdList();
        List<DataSourceConnectionDto> dataSourceConnectionList = dataSourceService.findInfoByConnectionIdList(connectionIdList);
        Map<String, List<Message>> validateMessage = Maps.newHashMap();
        if (CollectionUtils.isNotEmpty(dataSourceConnectionList)) {
            Map<String, DataSourceConnectionDto> collect = dataSourceConnectionList.stream().collect(Collectors.toMap(s -> s.getId().toHexString(), a -> a, (k1, k2) -> k1));
            String code = "Task.AgentConflict";
            Message message = new Message(code, MessageUtil.getMessage(code), null, null);
            AtomicReference<String> nodeType = new AtomicReference<>();
            AtomicReference<String> nodeId = new AtomicReference<>();
            dag.getNodes().forEach(node -> {
                if (node instanceof DataParentNode) {
                    DataParentNode<?> dataParentNode = (DataParentNode<?>) node;
                    DataSourceConnectionDto connectionDto = collect.get(dataParentNode.getConnectionId());
                    Assert.notNull(connectionDto, "task connectionDto is null id:" + dataParentNode.getConnectionId());

                    checkEchoOneNode(taskDto, new CheckEchoOneNodeParam(connectionDto, dataParentNode, taskProcessIdList, validateMessage, message, nodeType, nodeId), user);
                }
            });
        }
        if (!validateMessage.isEmpty()) {
            if (showListMsg) {
                throw new BizException(TASK_LIST_WARN_MESSAGE, validateMessage);
            } else {
                Message message = validateMessage.values().iterator().next().get(0);
                throw new BizException(message.getCode(), message.getMsg());
            }
        }
    }

    @Override
    public void validateConnectionAgentPolicy(TaskDto taskDto, UserDetail user) {
        if (taskScheduleService != null && !Boolean.TRUE.equals(taskDto.getShareCache())) {
            taskScheduleService.validateConnectionAgentPolicy(taskDto, user);
        }
    }

    protected boolean checkEchoOneNode(TaskDto taskDto, CheckEchoOneNodeParam param, UserDetail user) {
        DataSourceConnectionDto connectionDto = param.getConnectionDto();
        DataParentNode<?> dataParentNode = param.getDataParentNode();
        List<String> taskProcessIdList = param.getTaskProcessIdList();
        Map<String, List<Message>> validateMessage = param.getValidateMessage();
        Message message = param.getMessage();
        AtomicReference<String> nodeType = param.getNodeType();
        AtomicReference<String> nodeId = param.getNodeId();
        String accessNodeType = connectionDto.getAccessNodeType();
        if (!AccessNodeTypeEnum.isManually(accessNodeType)) {
            return true;
        }
        String parentNodeId = dataParentNode.getId();
        if (contrast(nodeType, parentNodeId, accessNodeType, validateMessage, message)) {
            return true;
        }
        if (AccessNodeTypeEnum.isUserManually(accessNodeType)) {
            List<String> connectionProcessIds = agentGroupService.getProcessNodeListWithGroup(connectionDto, user);
            connectionProcessIds.removeAll(taskProcessIdList);
            if (!StringUtils.equalsIgnoreCase(taskDto.getAccessNodeType(), accessNodeType)
                    || !connectionProcessIds.isEmpty()) {
                validateMessage.put(parentNodeId, Lists.newArrayList(message));
            }
        } else {
            contrast(nodeId, parentNodeId, connectionDto.getAccessNodeProcessId(), validateMessage, message);
        }
        return false;
    }

    protected boolean contrast(AtomicReference<String> ato,
                               String nodeId,
                               String atoValue,
                               Map<String, List<Message>> validateMessage,
                               Message message) {
        if (null == ato.get()) {
            ato.set(atoValue);
            return false;
        }
        if (!ato.get().equalsIgnoreCase(atoValue)) {
            validateMessage.put(nodeId, Lists.newArrayList(message));
            return true;
        }
        return false;
    }

    /**
     * 删除任务
     * @see DataFlowEvent#DELETE
     * @param id   任务id
     * @param user 用户
     */
    public TaskDto remove(ObjectId id, UserDetail user) {
        //查询任务是否存在。
        //查询任务状态是否为停止状态。
        TaskDto taskDto = checkExistById(id, user);

        StateMachineResult stateMachineResult = stateMachineService.executeAboutTask(taskDto, DataFlowEvent.DELETE, user);

        if (stateMachineResult.isOk()) {
            taskResetLogService.clearLogByTaskId(id.toHexString());
            boolean noAgent = findAgent(taskDto, user);

            Update update = resetUpdate();
            String nameSuffix = RandomStringUtils.randomAlphanumeric(6);
            update.set("name", taskDto.getName() + "_" + nameSuffix);
            update.set("deleteName", taskDto.getName());
            this.update(new Query(Criteria.where("id").is(taskDto.getId())), update);

            if (noAgent) {
                afterRemove(taskDto, user);
                String connectionName = judgePostgreClearSlot(taskDto, DataSyncMq.OP_TYPE_DELETE);
                if(StringUtils.isNotEmpty(connectionName)){
                    throw new BizException("Clear.Slot",connectionName);
                }
            } else {
                sendRenewMq(taskDto, user, DataSyncMq.OP_TYPE_DELETE);
            }

        }

        if(null != taskDto.getDag() && CollectionUtils.isNotEmpty(taskDto.getDag().getTargetNodes())) {
            taskDto.getDag().getTargetNodes().forEach(node -> {
                metadataInstancesCompareService.deleteAll(Query.query(Criteria.where("nodeId").is(node.getId())));
            });
        }

        return taskDto;
    }

    public void afterRemove(TaskDto taskDto, UserDetail user) {
        //将任务删除标识改成true
        ObjectId id = taskDto.getId();
        Update update = resetUpdate();
        update.set(IS_DELETED, true);
        update(new Query(Criteria.where("_id").is(id)), update);

        //delete AutoInspectResults
        taskAutoInspectResultsService.cleanResultsByTask(taskDto);

        //add message
        Modular modular = Modular.ofTaskSyncType(taskDto.getSyncType());
        if (SyncType.MIGRATE.getValue().equals(taskDto.getSyncType())) {
            messageService.addMigration(taskDto.getDeleteName(), taskDto.getId().toString(), MsgTypeEnum.DELETED, Level.WARN, user);
        } else if (SyncType.SYNC.getValue().equals(taskDto.getSyncType())) {
            messageService.addSync(taskDto.getDeleteName(), taskDto.getId().toString(), MsgTypeEnum.DELETED, "", Level.WARN, user);
        }
        if (auditFinalizer != null) {
            boolean liveCache = TaskDto.SYNC_TYPE_MEM_CACHE.equals(taskDto.getSyncType());
            auditFinalizer.finishOrRecord(liveCache ? "live_cache" : "task", id.toHexString(), taskDto.getName(),
                    liveCache ? AuditAction.LIVE_CACHE_DELETE : AuditAction.TASK_DELETE, user);
        } else {
            userLogService.addUserLog(modular, Operation.DELETE, user, id.toString(), taskDto.getName());
        }

        try {
            metadataInstancesService.deleteTaskMetadata(id.toHexString(), user);
            historyService.deleteTaskMetaHistory(id.toHexString(), user);
        } catch (Exception e) {
            log.warn("remove task, but remove schema error, task name = {}", taskDto.getName());
        }

        //删除收集的对象
        taskCollectionObjService.deleteById(taskDto.getId());
        taskRecordService.cleanTaskRecord(taskDto.getId().toHexString());
        if (taskThrottlePolicyService != null && taskDto.getId() != null) {
            taskThrottlePolicyService.onTaskDeleted(taskDto.getId().toHexString());
        }
    }

    /**
     * 删除共享缓存
     *
     * @param id   任务id
     * @param user 用户
     */
    public void deleteShareCache(ObjectId id, UserDetail user) {
        //按照产品的意思，不管停止有没有成功，都把这条缓存任务删除调
        try {
            pause(id, user, true);
        } catch (Exception e) {
            log.error("停止异常，但是共享缓存仍然删除 {}", e.getMessage());
        }
        //将任务删除标识改成true
        update(new Query(Criteria.where("_id").is(id)), Update.update(IS_DELETED, true));
//        remove(id, user);
    }



    /**
     * 拷贝任务
     *
     * @param id   任务id
     * @param user 用户
     * @return
     */
    public TaskDto copy(ObjectId id, UserDetail user) {

        TaskDto taskDto = checkExistById(id, user);
        DAG dag = taskDto.getDag();
        if (dag != null) {
            // Node references inside the kept properties of such nodes (e.g. a join's leftNodeId) cannot be told
            // apart from other values, so they cannot be remapped to the new node ids: refuse rather than guess.
            Set<String> unknownTypes = UnknownNode.typesOf(dag.getNodes());
            if (!unknownTypes.isEmpty()) {
                throw new BizException("Task.CopyUnknownNodeType", String.join(", ", unknownTypes));
            }
        }

        log.debug("old task = {}", taskDto);
        //将所有的node id置为空
        Map<String, String> oldnewNodeIdMap = new HashMap<>();
        if (dag != null) {
            List<Node> nodes = dag.getNodes();
            for (Node node : nodes) {
                if (node == null) {
                    continue;
                }
                String newNodeId = UUID.randomUUID().toString();
                oldnewNodeIdMap.put(node.getId(), newNodeId);
                node.setId(newNodeId);
            }


            for (Node node : nodes) {
                //需要特殊处理一下主从合并节点
                if (node instanceof MergeTableNode) {
                    List<MergeTableProperties> mergeProperties = ((MergeTableNode) node).getMergeProperties();
                    String json = JsonUtil.toJsonUseJackson(mergeProperties);
                    if (json == null) {
                        continue;
                    }

                    for (Map.Entry<String, String> entry: oldnewNodeIdMap.entrySet()) {
                        json = json.replace(entry.getKey(), entry.getValue());
                    }

                    List<MergeTableProperties> mergeTableProperties = JsonUtil.parseJsonUseJackson(json, new TypeReference<List<MergeTableProperties>>() {
                    });

                    ((MergeTableNode) node).setMergeProperties(mergeTableProperties);
                } else if (node instanceof MigrateFieldRenameProcessorNode) {

                }
            }

            // 更新增量同步时间配置
            if (null != taskDto.getSyncPoints()) {
                for (TaskDto.SyncPoint sp : taskDto.getSyncPoints()) {
                    if (null == sp.getNodeId()) continue;
                    sp.setNodeId(oldnewNodeIdMap.get(sp.getNodeId()));
                }
            }

            List<Edge> edges = dag.getEdges();
            for (Edge edge : edges) {
                edge.setId(UUID.randomUUID().toString());
                edge.setSource(oldnewNodeIdMap.get(edge.getSource()));
                edge.setTarget(oldnewNodeIdMap.get(edge.getTarget()));
            }

            nodes.stream().filter(n -> n instanceof JoinProcessorNode).forEach(n -> {
                JoinProcessorNode n1 = (JoinProcessorNode) n;
                n1.setLeftNodeId(oldnewNodeIdMap.get(n1.getLeftNodeId()));
                n1.setRightNodeId(oldnewNodeIdMap.get(n1.getRightNodeId()));
            });

            Dag dag1 = new Dag();
            dag1.setNodes(nodes);
            dag1.setEdges(edges);
            DAG build = DAG.build(dag1);
            taskDto.setDag(build);
        }

        String originalName = taskDto.getName();

        //将任务id设置为null,状态改为编辑中
        taskDto.setId(null);
        taskDto.setTaskRecordId(null);
        taskDto.setAgentId(null);

        //设置复制名称
        String copyName = taskDto.getName() + " - Copy";
        while (true) {
            try {
                //插入复制的数据源
                checkTaskName(copyName, user);
                break;
            } catch (BizException e) {
                if ("Task.RepeatName".equals(e.getErrorCode())) {
                    copyName = copyName + " - Copy";
                } else {
                    throw e;
                }
            }
        }

        log.debug("copy task success, task name = {}", copyName);

        taskDto.setName(copyName);
        resetCopiedCache(taskDto);
        taskDto.setStatus(TaskDto.STATUS_EDIT);
        taskDto.setSyncStatus(SyncStatus.NORMAL);
        taskDto.setStatuses(new ArrayList<>());
        taskDto.setStartTime(null);
        taskDto.setStopTime(null);
        taskDto.setErrorTime(null);
        taskDto.setCrontabScheduleMsg(null);
        taskDto.setErrorEvents(null);
        if (taskDto.getAttrs() != null) {
            taskDto.getAttrs().remove("SNAPSHOT_ORDER_LIST");
        }
        Map<String, Object> attrs = taskDto.getAttrs();
        if (null != attrs) {
            attrs.remove(EDGE_MILESTONES);
            attrs.remove(SYNC_PROGRESS);
            // A copied DAG must explicitly opt in with its new edge IDs.
            attrs.remove(HeartbeatWatchdog.CONFIG);
            attrs.remove(HeartbeatWatchdog.HEALTH);
            attrs.remove(HeartbeatWatchdog.RECOVERY);
            attrs.remove("throttleRunEpoch");
            attrs.remove("throttleProtected");
            attrs.remove("throttlePolicy");
        }
        //taskDto.setTemp(null);
        if(!checkCloudTaskLimit(id,user,false)){
            taskDto.setCrontabExpressionFlag(false);
            taskDto.setCrontabExpression(null);
        }
        //创建新任务， 直接调用事务不会生效
        TaskServiceImpl taskService = SpringContextHelper.getBean(TaskServiceImpl.class);

        log.info("create new task, task = {}", taskDto);
        taskDto = taskService.confirmById(taskDto, user, true);
        //taskService.flushStatus(taskDto, user);
        if (taskThrottlePolicyService != null) {
            taskThrottlePolicyService.copyPolicy(id.toHexString(), taskDto, user);
        }

        try {
            Modular modular = Modular.ofTaskSyncType(taskDto.getSyncType());
            userLogService.addUserLog(modular, com.tapdata.tm.userLog.constant.Operation.COPY, user, id.toHexString(), originalName, taskDto.getName(), false);
        } catch (Exception e) {
            log.error("Logging to copy task fail", e);
        }


        // after copy could deduce model
        //transformSchemaAsyncService.transformSchema(dag, user, taskDto.getId());

        return taskDto;
    }

    /**
     * 查询任务运行历史记录
     *
     * @param filter filter
     * @param user   用户
     * @return
     */
    public Page<TaskRunHistoryDto> queryTaskRunHistory(Filter filter, UserDetail user) {
        return taskRunHistoryService.find(filter, user);
    }


    private static String buildEditVersion(TaskDto taskDto) {
        return String.valueOf(System.currentTimeMillis());
    }



    /**
     * 重置任务
     * @see DataFlowEvent#RENEW
     * @param id   任务id
     * @param user 用户
     */
    public void renew(ObjectId id, UserDetail user) {
        renew(id, user, false);
    }

    public void renew(ObjectId id, UserDetail user, boolean system) {
        TaskDto taskDto = checkExistById(id, user);
        assertTaskNotRebalancing(id, user);
        boolean needCreateRecord = !Lists.of(TaskDto.STATUS_DELETE_FAILED, TaskDto.STATUS_RENEW_FAILED, TaskDto.STATUS_WAIT_START).contains(taskDto.getStatus());
        //boolean needCreateRecord = !TaskDto.STATUS_WAIT_START.equals(taskDto.getStatus());
        TaskEntity taskSnapshot = null;
        taskDto.setSyncStatus(SyncStatus.NORMAL);
        if (needCreateRecord) {
            taskSnapshot = new TaskEntity();
            BeanUtil.copyProperties(taskDto, taskSnapshot);
        }
//        String status = taskDto.getStatus();
//        if (TaskDto.STATUS_WAIT_START.equals(status)) {
//            return;
//        }

//        //只有暂停或者停止状态可以重置
//        if (!TaskOpStatusEnum.to_renew_status.v().contains(status)) {
//            //需要停止的时候才可以操作
//            log.info("The current status of the task does not allow resetting, task name = {}, status = {}", taskDto.getName(), status);
//
//            if (TaskDto.STATUS_DELETING.equals(status) || TaskDto.STATUS_DELETE_FAILED.equals(status)) {
//                throw new BizException("Task.Deleted");
//            }
//            throw new BizException("Task.statusIsNotStop");
//        } else

        boolean noAgent = findAgent(taskDto, user);
        if (noAgent) {
            throw new BizException("Task.ResetAgentNotFound");
        }
        StateMachineResult stateMachineResult = stateMachineService.executeAboutTask(taskDto, DataFlowEvent.RENEW, user);
        if (stateMachineResult.isOk()) {
            log.debug("check task status complete, task name = {}", taskDto.getName());
            taskResetLogService.clearLogByTaskId(id.toHexString());


            sendRenewMq(taskDto, user, DataSyncMq.OP_TYPE_RESET);

            if (needCreateRecord) {
                String lastTaskRecordId = new ObjectId().toHexString();
                Update update = Update.update(TaskDto.LASTTASKRECORDID, lastTaskRecordId);
                updateById(id.toHexString(), update, user);

                if (null != taskSnapshot){
                    taskSnapshot.setTaskRecordId(lastTaskRecordId);
                }
                disruptorService.sendMessage(DisruptorTopicEnum.CREATE_RECORD,
                        new TaskRecord(lastTaskRecordId, taskDto.getId().toHexString(), taskSnapshot, system ? "system" : user.getUserId(), new Date()));
            }
        } else {
            //如果状态机修改重置中失败，应该提醒用户重置操作重复了，或者任务当前状态被刷新了。
            log.info("Reset task, but the task status has been refreshed, task name = {}", taskDto.getName());
            throw new BizException("Task.ResetStatusInvalid");
        }
        //afterRenew(taskDto, user);
    }


    public void afterRenew(TaskDto taskDto, UserDetail user) {

        UpdateResult updateResult = renewNotSendMq(taskDto, user);

        if (updateResult.getMatchedCount() > 0) {

            //这个指标不应该清理，原因：性能太慢  查看历史记录的时候需要看到这些指标信息 新的任务已经用了新的runId 回规避页面上的显示问题 -- Berry
            //renewAgentMeasurement(taskDto.getId().toString());
            log.debug("renew task complete, task name = {}", taskDto.getName());

            //清除校验结果
            FunctionUtils.ignoreAnyError(() -> taskAutoInspectResultsService.cleanResultsByTask(taskDto));
            //由于清理的逻辑可能比较慢，导致任务已经是待启动状态，但是清理没有完成，任务重新启动会存在问题，所以这里需要先清理再改状态。 -- Berry
            StateMachineResult stateMachineResult = stateMachineService.executeAboutTask(taskDto, DataFlowEvent.RENEW_DEL_SUCCESS, user);
            if (stateMachineResult.isFail()) {
                log.warn("Modify renew success failed, task name = {}", taskDto.getName());
            }
        }



    }


    /**
     * 根据id校验任务是否存在
     *
     * @param id   id
     * @param user 用户
     * @return
     */
    public TaskDto checkExistById(ObjectId id, UserDetail user) {
        TaskDto taskDto = findById(id, user);
        if (taskDto == null) {
            throw new BizException(TASK_NOT_FOUND, THE_COPIED_TASK_DOES_NOT_EXIST);
        }

        return taskDto;
    }

    /**
     * 根据id校验任务是否存在
     *
     * @param id   id
     * @param user 用户
     * @return
     */
    public TaskDto checkExistById(ObjectId id, UserDetail user, String... fields) {
        Query query = new Query(Criteria.where("_id").is(id));
        if (fields != null && fields.length > 0) {
            query.fields().include(fields);
        }
        TaskDto taskDto = findOne(query, user);
        if (taskDto == null) {
            throw new BizException(TASK_NOT_FOUND, THE_COPIED_TASK_DOES_NOT_EXIST);
        }

        return taskDto;
    }

    /**
     * 根据id校验任务是否存在
     *
     * @param id   id
     * @return
     */
    public TaskDto checkExistById(ObjectId id, String... fields) {
        Query query = new Query(Criteria.where("_id").is(id));
        if (fields != null && fields.length > 0) {
            query.fields().include(fields);
        }
        TaskDto taskDto = findOne(query);
        if (taskDto == null) {
            throw new BizException(TASK_NOT_FOUND, THE_COPIED_TASK_DOES_NOT_EXIST);
        }

        return taskDto;
    }


    public List<MutiResponseMessage> batchStart(List<ObjectId> taskIds, UserDetail user,
                                                HttpServletRequest request, HttpServletResponse response) {
        List<MutiResponseMessage> responseMessages = new ArrayList<>();
        List<TaskDto> taskDtos = findAllTasksByIds(taskIds.stream().map(ObjectId::toHexString).collect(Collectors.toList()));
        int index = 1;
        List<TaskDto> orderTaskDtos = metadataDefinitionService.orderTaskByTagPriority(taskDtos);
        for (TaskDto task : orderTaskDtos) {
            MutiResponseMessage mutiResponseMessage = new MutiResponseMessage();
            mutiResponseMessage.setId(task.getId().toHexString());
            try {
                if (settingsService.isCloud()) {
                    CalculationEngineVo calculationEngineVo = taskScheduleService.cloudTaskLimitNum(task, user, true);
                    int runningNum = subCronOrPlanNum(task, calculationEngineVo.getRunningNum());
                    if (runningNum >= calculationEngineVo.getTaskLimit() ||
                            index > calculationEngineVo.getTotalLimit()) {
                        throw new BizException("Task.ScheduleLimit");
                    }
                }
                start(task, user, "11");
            } catch (Exception e) {
                if (e instanceof BizException) {
                    if (("License.NodeInstanceIdInvalid".equals(((BizException)e).getErrorCode()))
                            || "Task.LicenseScheduleLimit".equals(((BizException)e).getErrorCode())) {
                        throw e;
                    }
                }
                log.warn("start task exception, task id = {}, e = {}", task.getId(), ThrowableUtils.getStackTraceByPn(e));
                monitoringLogsService.startTaskErrorLog(task, user, e, Level.ERROR);
                if (e instanceof BizException) {
                    mutiResponseMessage.setCode(((BizException) e).getErrorCode());
                    mutiResponseMessage.setMessage(MessageUtil.getMessage(((BizException) e).getErrorCode(), ((BizException) e).getArgs()));
                } else {
                    try {
                        ResponseMessage<?> responseMessage = exceptionHandler.handlerException(e, request, response);
                        mutiResponseMessage.setCode(responseMessage.getCode());
                        mutiResponseMessage.setMessage(responseMessage.getMessage());
                    } catch (Throwable ex) {
                        log.warn(DELETE_TASK_HANDLE_EXCEPTION_ERROR_TASK_ID, task.getId().toHexString());
                    }
                }
            }
            index++;
            responseMessages.add(mutiResponseMessage);
        }
        return responseMessages;
    }

    public int subCronOrPlanNum(TaskDto task, int runningNum) {
        TaskDto taskScheduleFlag = findByTaskId(task.getId(), PLAN_START_DATE_FLAG, CRONTAB_EXPRESSION_FLAG);
        if (checkIsCronOrPlanTask(taskScheduleFlag) && runningNum > 0) {
            runningNum -= 1;
        }
        return runningNum;
    }

    public boolean checkIsCronOrPlanTask(TaskDto task) {
        if(null == task) throw new IllegalArgumentException("Task can not be null");
        if ((task.getCrontabExpressionFlag() != null && task.getCrontabExpressionFlag()) || task.isPlanStartDateFlag()) {
            return true;
        } else {
            return false;
        }
    }

    public List<MutiResponseMessage> batchStop(List<ObjectId> taskIds, UserDetail user,
                                               HttpServletRequest request,
                                               HttpServletResponse response) {
        List<MutiResponseMessage> responseMessages = new ArrayList<>();
        for (ObjectId taskId : taskIds) {
            MutiResponseMessage mutiResponseMessage = new MutiResponseMessage();
            mutiResponseMessage.setId(taskId.toHexString());
            try {
                pause(taskId, user, false);
            } catch (Exception e) {
                log.warn("stop task exception, task id = {}, e = {}", taskId, e);
                if (e instanceof BizException) {
                    mutiResponseMessage.setCode(((BizException) e).getErrorCode());
                    mutiResponseMessage.setMessage(MessageUtil.getMessage(((BizException) e).getErrorCode(), ((BizException) e).getArgs()));
                } else {
                    try {
                        ResponseMessage<?> responseMessage = exceptionHandler.handlerException(e, request, response);
                        mutiResponseMessage.setCode(responseMessage.getCode());
                        mutiResponseMessage.setMessage(responseMessage.getMessage());
                    } catch (Throwable ex) {
                        log.warn(DELETE_TASK_HANDLE_EXCEPTION_ERROR_TASK_ID,  taskId.toHexString());
                    }
                }
            }
            responseMessages.add(mutiResponseMessage);
        }
        return responseMessages;
    }

    public List<MutiResponseMessage> batchDelete(List<ObjectId> taskIds, UserDetail user,
                                                 HttpServletRequest request,
                                                 HttpServletResponse response) {

        List<MutiResponseMessage> responseMessages = new ArrayList<>();
        for (ObjectId taskId : taskIds) {
            MutiResponseMessage mutiResponseMessage = new MutiResponseMessage();
            mutiResponseMessage.setId(taskId.toHexString());
            try {
                TaskDto taskDto = remove(taskId, user);
                //todo  需不需要手动删除
                inspectService.deleteByTaskId(taskId.toString());

                mutiResponseMessage.setCode(ResponseMessage.OK);
                mutiResponseMessage.setMessage(ResponseMessage.OK);
            } catch (Exception e) {
                log.warn("delete task exception, task id = {}, e = {}", taskId, ThrowableUtils.getStackTraceByPn(e));
                if (e instanceof BizException) {
                    mutiResponseMessage.setCode(((BizException) e).getErrorCode());
                    if("Clear.Slot".equals((((BizException) e).getErrorCode()))){
                        mutiResponseMessage.setMessage(e.getMessage());
                    }else{
                        mutiResponseMessage.setMessage(MessageUtil.getMessage(((BizException) e).getErrorCode(), ((BizException) e).getArgs()));
                    }
                } else {
                    try {
                        ResponseMessage<?> responseMessage = exceptionHandler.handlerException(e, request, response);
                        mutiResponseMessage.setCode(responseMessage.getCode());
                        mutiResponseMessage.setMessage(responseMessage.getMessage());
                    } catch (Throwable ex) {
                        log.warn(DELETE_TASK_HANDLE_EXCEPTION_ERROR_TASK_ID,  taskId.toHexString());
                    }
                }
            }
            responseMessages.add(mutiResponseMessage);
        }
        return responseMessages;
    }


    public List<MutiResponseMessage> batchRenew(List<ObjectId> taskIds, UserDetail user,
                                                HttpServletRequest request, HttpServletResponse response) {
        List<MutiResponseMessage> responseMessages = new ArrayList<>();
        for (ObjectId taskId : taskIds) {
            MutiResponseMessage mutiResponseMessage = new MutiResponseMessage();
            mutiResponseMessage.setId(taskId.toHexString());
            try {
                renew(taskId, user);
                mutiResponseMessage.setCode(ResponseMessage.OK);
                mutiResponseMessage.setMessage(ResponseMessage.OK);
            } catch (Exception e) {
                log.warn("renew task exception, task id = {}, e = {}", taskId, e);
                if (e instanceof BizException) {
                    mutiResponseMessage.setCode(((BizException) e).getErrorCode());
                    mutiResponseMessage.setMessage(MessageUtil.getMessage(((BizException) e).getErrorCode(), ((BizException) e).getArgs()));
                } else {
                    try {
                        ResponseMessage<?> responseMessage = exceptionHandler.handlerException(e, request, response);
                        mutiResponseMessage.setCode(responseMessage.getCode());
                        mutiResponseMessage.setMessage(responseMessage.getMessage());
                    } catch (Throwable ex) {
                        log.warn(DELETE_TASK_HANDLE_EXCEPTION_ERROR_TASK_ID,  taskId.toHexString());
                    }
                }
            }
            responseMessages.add(mutiResponseMessage);
        }
        return responseMessages;
    }

    /**
     * 任务的状态就通过 statues 来判断，statues 为空的时候，任务是编辑中
     *
     * @param filter     optional, page query parameters
     * @param userDetail
     * @return
     */
    public Page<TaskDto> scanTask(Filter filter, UserDetail userDetail) {
        return super.find(filter, userDetail);
    }
    public Page<TaskDto> find(Filter filter, UserDetail userDetail) {
        if (isAgentReq()) {
            Page<TaskDto>  page = super.find(filter, userDetail);
            deleteNotifyEnumData(page.getItems());
            log.debug("page{}", JSON.toJSONString(page));
            return page;
        }
        Where where = filter.getWhere();
        if (where == null) {
            where = new Where();
            filter.setWhere(where);
        }
        TaskFilter.filter(where);

        if (where.get(IS_DELETED) == null) {
            Document document = new Document();
            document.put("$ne", true);
            where.put(IS_DELETED, document);
        }

        Page<TaskDto> taskDtoPage = new Page<>();
        List<TaskDto> items = new ArrayList<>();
        if (where.get(SYNC_TYPE) != null && (where.get(SYNC_TYPE) instanceof String)) {
            String synType = (String) where.get(SYNC_TYPE);
            if (SyncType.MIGRATE.getValue().equals(synType)) {
                taskDtoPage = findDataCopyList(filter, userDetail);
            } else if (SyncType.SYNC.getValue().equals(synType)) {
                taskDtoPage = findDataDevList(filter, userDetail);
            } else if (SyncType.CONN_HEARTBEAT.getValue().equals(synType)) {
                taskDtoPage = findDataDevList(filter, userDetail);
            } else if (SyncType.LOG_COLLECTOR.getValue().equals(synType)) {
                taskDtoPage = super.find(filter, userDetail);
            }
            items = taskDtoPage.getItems();
        } else {
            taskDtoPage = super.find(filter, userDetail);
        }


        if (CollectionUtils.isNotEmpty(items)) {
            //添加上推演进度情况
            List<String> taskIds = items.stream().map(b -> b.getId().toHexString()).collect(Collectors.toList());
            Criteria criteria = Criteria.where("dataFlowId").in(taskIds);
            Query query = new Query(criteria);
            List<MetadataTransformerDto> transformerDtos = transformerService.findAll(query);
            if (CollectionUtils.isNotEmpty(transformerDtos)) {
                Map<String, List<MetadataTransformerDto>> transformMap = transformerDtos.stream().collect(Collectors.groupingBy(m -> m.getDataFlowId()));

                for (TaskDto item : items) {
                    List<MetadataTransformerDto> metadataTransformerDtos = transformMap.get(item.getId().toString());
                    if (CollectionUtils.isEmpty(metadataTransformerDtos)) {
                        item.setTransformProcess(0);
                        item.setTransformStatus(MetadataTransformerDto.StatusEnum.running.name());
                    } else {
                        String status = MetadataTransformerDto.StatusEnum.done.name();
                        for (MetadataTransformerDto dto : metadataTransformerDtos) {
                            if (MetadataTransformerDto.StatusEnum.error.name().equals(dto.getStatus())) {
                                status = MetadataTransformerDto.StatusEnum.error.name();
                                break;
                            }
                            if (MetadataTransformerDto.StatusEnum.running.name().equals(dto.getStatus())) {
                                status = MetadataTransformerDto.StatusEnum.running.name();
                            }
                        }

                        item.setTransformStatus(status);

                        int total = 0;
                        int finished = 0;
                        for (MetadataTransformerDto dto : metadataTransformerDtos) {
                            total += dto.getTotal();
                            finished += dto.getFinished();
                        }
                        double process;
                        if (total == 0){
                            process = 0;
                        }else {
                            process = finished / (total * 1d);
                        }
                        if (process > 1) {
                            process = 1;
                        }
                        item.setTransformProcess(((int) (process * 100)) / 100d);
                    }
                    //产品认为不把STATUS_SCHEDULE_FAILED  展现到页面上，STATUS_SCHEDULE_FAILED就直接转为error状态
                    item.setStatus(TaskStatusEnum.getMapStatus(item.getStatus()));

                    if (StringUtils.isNotBlank(item.getCrontabScheduleMsg())) {
                        item.setCrontabScheduleMsg(MessageUtil.getMessage(item.getCrontabScheduleMsg()));
                    }
                }
            } else {
                for (TaskDto item : items) {
                    item.setTransformProcess(0);
                    item.setTransformStatus(MetadataTransformerDto.StatusEnum.running.name());

                    if (StringUtils.isNotBlank(item.getCrontabScheduleMsg())) {
                        item.setCrontabScheduleMsg(MessageUtil.getMessage(item.getCrontabScheduleMsg()));
                    }
                }
            }

            // Historical transformer rows can describe an older edit, including during a
            // whole-file refresh. Read only the current receipts for this authorized page.
            var reloads = fileSchemaRefreshStore.currentReloads(items.stream().map(TaskDto::getId).toList());
            for (TaskDto item : items) {
                var reload = reloads.get(item.getId());
                if (reload != null) {
                    item.setTransformStatus(reload.status().name());
                    item.setTransformProcess(reload == FileSchemaRefreshStore.ReloadResult.PUBLISHED ? 1d : 0d);
                }
                if (StringUtils.isNotBlank(item.getShareCdcStopMessage())) {
                    item.setShareCdcStopMessage(MessageUtil.getMessage(item.getShareCdcStopMessage()));
                }
            }

        }
        ignoreMetricInfoIfNeed(taskDtoPage.getItems());
        return taskDtoPage;
    }

    protected void ignoreMetricInfoIfNeed(List<TaskDto> taskInfos) {
        if (CollectionUtils.isEmpty(taskInfos)) {
            return;
        }
        boolean switchOpen = cpuMemoryService.hasOpenCpuMemory();
        if (switchOpen) {
            return;
        }
        taskInfos.forEach(info -> info.setMetricInfo(null));
    }

    public Page<TaskDto> superFind(Filter filter, UserDetail userDetail) {
        return super.find(filter, userDetail);
    }


    public void deleteNotifyEnumData(List<TaskDto> taskDtoList) {
//        log.info("deleteNotifyEnumData");
        if (CollectionUtils.isEmpty(taskDtoList)) {
            return;
        }
        for (TaskDto taskDto : taskDtoList) {
            List<AlarmSettingVO> alarmSettings = taskDto.getAlarmSettings();
            if (CollectionUtils.isNotEmpty(alarmSettings)) {
                for (AlarmSettingVO alarmSettingDto : alarmSettings) {
//                    log.info("alarmSettingDto{}", JSONObject.toJSONString(alarmSettingDto));
                    alarmSettingDto.getNotify().remove(NotifyEnum.SMS);
                    alarmSettingDto.getNotify().remove(NotifyEnum.WECHAT);
//                    log.info("alarmSettingDto after{}", JSONObject.toJSONString(alarmSettingDto));

                }
            }
            if (taskDto.getDag().getNodes() != null) {
                for (Node node : taskDto.getDag().getNodes()) {
                    if (CollectionUtils.isNotEmpty(node.getAlarmSettings())) {
                        List<AlarmSettingVO> alarmSetting = node.getAlarmSettings();
                        for (AlarmSettingVO alarmSettingVO : alarmSetting) {
//                            log.info("alarmSettingDto Node{}", JSONObject.toJSONString(alarmSettingVO));
                            if (CollectionUtils.isNotEmpty(alarmSettingVO.getNotify())) {
                                alarmSettingVO.getNotify().remove(NotifyEnum.SMS);
                                alarmSettingVO.getNotify().remove(NotifyEnum.WECHAT);
//                                log.info("alarmSettingDto  Node after{}", JSONObject.toJSONString(alarmSettingVO));

                            }
                        }
                    }
                }
            }
        }
    }
    /**
     * 查询数据复制任务，直接用status查
     * 列表的筛选需要增加一个逻辑
     * 1、当搜索status为 edit 的任务时   需要过滤掉有子任务的任务
     * 2、当搜索status为 ready 的任务是，需要返回status为edit且有子任务的任务
     *
     * 补充数据校验状态，搜索不一致后显示不一致的任务并在任务状态旁显示提示图标,用户可点击运行监控查看校验结果
     *
     * @param userDetail
     * @return
     */
    protected Page<TaskDto> findDataCopyList(Filter filter, UserDetail userDetail) {
        if (userDetail == null) {
            return Page.empty();
        }
        Where where = filter.getWhere();
        if (where == null) {
            where = new Where();
        }

        List<Criteria> andCriteriaList = new ArrayList<>();
        Criteria orToCriteria = parseOrToCriteria(where);
        if (orToCriteria != null
                && orToCriteria.getCriteriaObject() != null
                && !orToCriteria.getCriteriaObject().isEmpty()) {
            andCriteriaList.add(orToCriteria);
        }

        collectAndClausesFromWhere(where, "$and", andCriteriaList);
        collectAndClausesFromWhere(where, "and", andCriteriaList);

        // Supplementary data verification status
        Object inspectResult = where.get("inspectResult");
        if (Objects.nonNull(inspectResult)) {
            where.remove("inspectResult");

            boolean passed = inspectResult instanceof String && (inspectResult.toString().equals("agreement"));
            List<InspectDto> inspectDtoList = inspectService.findByResult(passed);

            List<String> taskIdList = inspectDtoList.stream().map(InspectDto::getFlowId).filter(StringUtils::isNotBlank).distinct().collect(Collectors.toList());
            List<ObjectId> inspectObjectIds = taskIdList.stream().map(ObjectId::new).collect(Collectors.toList());
            andCriteriaList.add(Criteria.where("_id").in(inspectObjectIds));
        }

        Query query = new Query();
        where.remove("customId");
        parseWhereCondition(where, query);
        parseFieldCondition(filter, query);

        if (!andCriteriaList.isEmpty()) {
            query.addCriteria(new Criteria().andOperator(andCriteriaList.toArray(new Criteria[0])));
        }
        if (StringUtils.isNotBlank(userDetail.getCustomerId())) {
            query.addCriteria(Criteria.where("customId").is(userDetail.getCustomerId()));
        }
        if (!userDetail.isRoot() && !DataPermissionHelper.setFilterConditions(true, query, userDetail)) {
            BaseRepository.removeFilter(USER_ID, query);
            query.addCriteria(Criteria.where(USER_ID).is(userDetail.getUserId()));
        }

        TmPageable tmPageable = new TmPageable();
        Integer page = (filter.getSkip() / filter.getLimit()) + 1;
        tmPageable.setPage(page);
        tmPageable.setSize(filter.getLimit());

        tmPageable.setSort(Optional
            .ofNullable(filter.getOrder())
            .map(String::valueOf)
            .map(QueryUtil::parseOrder)
            .orElse(Sort.by(CREATE_TIME).descending())
        );

        long total = repository.getMongoOperations().count(query, TaskEntity.class);
        List<TaskEntity> taskEntityList = repository.getMongoOperations().find(query.with(tmPageable), TaskEntity.class);
        List<TaskDto> taskDtoList = com.tapdata.tm.utils.BeanUtil.deepCloneList(taskEntityList, TaskDto.class, DataPermissionHelper::convert);

        // Supplementary data verification status
        if (CollectionUtils.isNotEmpty(taskDtoList)) {
            List<String> taskIdList = taskDtoList.stream().map(t -> t.getId().toHexString()).collect(Collectors.toList());
            List<InspectDto> inspectDtoList = inspectService.findByTaskIdList(taskIdList);
            Map<String, List<InspectDto>> inspectDtoMap = inspectDtoList.stream().collect(Collectors.groupingBy(InspectDto::getFlowId));

            for (TaskDto taskDto : taskDtoList) {
                if (inspectDtoMap.containsKey(taskDto.getId().toHexString())) {
                    InspectDto inspectDto = inspectDtoMap.get(taskDto.getId().toHexString()).get(0);
                    taskDto.setInspectId(inspectDto.getId().toHexString());
                    taskDto.setShowInspectTips(StringUtils.equals(InspectResultEnum.FAILED.getValue(), inspectDto.getResult()));
                }
            }
        }

        Page<TaskDto> result = new Page<>();
        result.setItems(taskDtoList);
        result.setTotal(total);

        return result;
    }

    /**
     * 查询数据开发任务，用statuses查
     *
     * @param userDetail
     * @return
     */
    protected Page<TaskDto> findDataDevList(Filter filter, UserDetail userDetail) {
        Query query = repository.filterToQuery(filter);
        query.limit(100000);
        query.skip(0);
        long count = repository.count(query, userDetail);
        query = repository.filterToQuery(filter);
        query.skip(filter.getSkip());
        query.limit(filter.getLimit());
        List<TaskEntity> taskEntityList = repository.findAll(query, userDetail);
        List<TaskDto> taskDtoList = com.tapdata.tm.utils.BeanUtil.deepCloneList(taskEntityList, TaskDto.class, DataPermissionHelper::convert);
        Page<TaskDto> taskDtoPage = new Page<>();
        taskDtoPage.setTotal(count);
        taskDtoPage.setItems(taskDtoList);
        return taskDtoPage;
    }

    public Node getSourceNode(TaskDto taskDto) {
        return Optional.ofNullable(taskDto.getDag())
            .map(DAG::getSourceDataParentNode)
            .map(nodes -> {
                if (nodes.isEmpty()) {
                    return null;
                }
                return nodes.getFirst();
            })
            .orElse(null);
    }

    public Node getTargetNode(TaskDto taskDto) {
        return Optional.ofNullable(taskDto.getDag())
            .map(DAG::getTargetDataParentNode)
            .map(nodes -> {
                if (nodes.isEmpty()) {
                    return null;
                }
                return nodes.getFirst();
            })
            .orElse(null);
    }

    public Node getCacheNode(TaskDto taskDto) {
        return Optional.ofNullable(taskDto.getDag())
                .map(DAG::getCacheNode)
                .map(nodes -> {
                    if (nodes.isEmpty()) {
                        return null;
                    }
                    return nodes.getFirst();
                })
                .orElse(null);
    }

    public static String printInfos(DAG dag) {
        try {
            StringBuilder sb = new StringBuilder();
            List<Edge> edges = dag.getEdges();
            for (Edge edge : edges) {
                sb.append(dag.getNode(edge.getSource()).getName()).append(" -> ").append(dag.getNode(edge.getTarget()).getName()).append("\r\n");
            }
            return sb.toString();
        } catch (Exception e) {
            return "";
        }
    }

    /**
     * 根据key查询是否存在一个共享缓存，
     *
     * @param key key可以是一个数据源，可以是一个表名，index,topic, collection
     * @return 返回共享缓存任务的id, 起止时间
     */
    public LogCollectorResult searchLogCollector(String key) {
        return new LogCollectorResult();
    }


    /**
     * 创建共享缓存
     *
     * @param user
     * @return
     */
    public TaskDto createShareCacheTask(SaveShareCacheParam saveShareCacheParam, UserDetail user,
                                        HttpServletRequest request,
                                        HttpServletResponse response) {
        TaskDto taskDto = new TaskDto();
        taskDto.setSyncType(TaskDto.SYNC_TYPE_MEM_CACHE);

        parseCacheToTaskDto(saveShareCacheParam, taskDto);
        taskDto = confirmById(taskDto, user, true);
        //新建完成马上调度
        List<ObjectId> taskIds = Arrays.asList(taskDto.getId());
        batchStart(taskIds, user, request, response);
        return taskDto;
    }

    /**
     * 获取共享缓存列表
     *
     * @param filter
     * @param userDetail
     * @return
     */
    public Page<ShareCacheVo> findShareCache(Filter filter, UserDetail userDetail) {
        Where where = filter.getWhere();
        List<String> connectionIds = new ArrayList();
        if (null != where.get(CONNECTION_NAME)) {
            Map connectionName = (Map) where.remove(CONNECTION_NAME);
            String conectionNameStr = (String) connectionName.remove(REGEX);
            connectionIds = dataSourceService.findIdByName(conectionNameStr);
            Map<String, Object> connectioIdMap = new HashMap<>();
            connectioIdMap.put("$in", connectionIds);
            where.put(DAG_NODES_CONNECTION_ID, connectioIdMap);
        }


        Page page = super.find(filter, userDetail);
        List<TaskDto> taskDtos = page.getItems();
        List<ShareCacheVo> shareCacheVos = new ArrayList<>();
        if (CollectionUtils.isNotEmpty(taskDtos)) {
            for (TaskDto taskDto : taskDtos) {
                ShareCacheVo shareCacheVo = new ShareCacheVo();
                shareCacheVo.setStatus(taskDto.getStatus());
                shareCacheVo.setSyncStatus(taskDto.getSyncStatus());
                Node sourceNode = getSourceNode(taskDto);
                if (null != sourceNode) {
                    String connectionId = ((DataParentNode) sourceNode).getConnectionId();
                    DataSourceConnectionDto dataSourceConnectionDto = dataSourceService.findOne(Query.query(Criteria.where("id").is(connectionId)));
                    if (null != dataSourceConnectionDto) {
                        shareCacheVo.setConnectionId(connectionId);
                        shareCacheVo.setConnectionName(dataSourceConnectionDto.getName());
                    }
                    String tableName = ((TableNode) sourceNode).getTableName();
                    shareCacheVo.setTableName(tableName);
                    shareCacheVo.setCreateTime(taskDto.getCreateAt());
                    if (null != sourceNode.getAttrs()) {
                        shareCacheVo.setFields((List<String>) sourceNode.getAttrs().get(FIELDS));
                    }

                    if (taskDto.getCurrentEventTimestamp() != null) {
                        shareCacheVo.setCacheTimeAt(new Date(taskDto.getCurrentEventTimestamp()));
                    }
                }

                CacheNode cacheNode = (CacheNode) getCacheNode(taskDto);
                if (null != cacheNode) {
                    BeanUtil.copyProperties(cacheNode, shareCacheVo);
                    String externalStorageId = cacheNode.getExternalStorageId();
                    if (StringUtils.isNotEmpty(externalStorageId)) {
                        ExternalStorageDto externalStorageDto = externalStorageService.findById(MongoUtils.toObjectId(externalStorageId));
                        if (externalStorageDto != null) {
                            shareCacheVo.setExternalStorageName(externalStorageDto.getName());
                        }
                    }
                }

                shareCacheVo.setName(taskDto.getName());
                shareCacheVo.setCreateUser(taskDto.getCreateUser());
                shareCacheVo.setStatus(taskDto.getStatus());
                shareCacheVo.setSyncStatus(taskDto.getSyncStatus());
                shareCacheVo.setStatuses(taskDto.getStatuses());
                shareCacheVo.setId(taskDto.getId().toString());
                shareCacheVo.setPermissionActions(taskDto.getPermissionActions());
                shareCacheVos.add(shareCacheVo);
            }
        }
        page.setItems(shareCacheVos);
        return page;
    }

    public ShareCacheDetailVo findShareCacheById(String id) {
        TaskDto taskDto = findById(MongoUtils.toObjectId(id));
        Node sourceNode = getSourceNode(taskDto);
        CacheNode targetNode = (CacheNode) getCacheNode(taskDto);
        ShareCacheDetailVo shareCacheDetailVo = new ShareCacheDetailVo();
        shareCacheDetailVo.setId(id);
        shareCacheDetailVo.setName(taskDto.getName());
        shareCacheDetailVo.setStatus(taskDto.getStatus());
        shareCacheDetailVo.setSyncStatus(taskDto.getSyncStatus());
        if (null == sourceNode || null == targetNode){
            throw new BizException(ILLEGAL_ARGUMENT,"sourceNode");
        }
        String connectionId = ((DataNode) sourceNode).getConnectionId();
        DataSourceConnectionDto connectionDto = dataSourceService.findOne(Query.query(Criteria.where("id").is(connectionId)));
        if (null != connectionDto) {
            shareCacheDetailVo.setConnectionId(connectionDto.getId().toString());
            shareCacheDetailVo.setConnectionName(connectionDto.getName());
        }
        shareCacheDetailVo.setTableName(((TableNode) sourceNode).getTableName());
        shareCacheDetailVo.setCacheKeys(targetNode.getCacheKeys());
        shareCacheDetailVo.setAutoCreateIndex(targetNode.getAutoCreateIndex());
        shareCacheDetailVo.setCreateTime(taskDto.getCreateAt());
        shareCacheDetailVo.setCreateUser(taskDto.getCreateUser());
        shareCacheDetailVo.setPermissionActions(taskDto.getPermissionActions());
        if (null != sourceNode.getAttrs()) {
            shareCacheDetailVo.setFields((List<String>) sourceNode.getAttrs().get(FIELDS));
        }

        if (taskDto.getCurrentEventTimestamp() != null) {
            shareCacheDetailVo.setCacheTimeAt(new Date(taskDto.getCurrentEventTimestamp()));
        }
        shareCacheDetailVo.setMaxRows(targetNode.getMaxRows());
        shareCacheDetailVo.setMaxMemory(targetNode.getMaxMemory());
        shareCacheDetailVo.setTtl(TimeUtil.parseSecondsToDay(targetNode.getTtl()));
        shareCacheDetailVo.setExternalStorageId(targetNode.getExternalStorageId());
        shareCacheDetailVo.setShareCdcEnable(taskDto.getShareCdcEnable());
        shareCacheDetailVo.setEnforceShareCdc(taskDto.getEnforceShareCdc());

        return shareCacheDetailVo;
    }

    protected TaskDto parseCacheToTaskDto(SaveShareCacheParam saveShareCacheParam, TaskDto taskDto) {
        taskDto.setStatus(TaskDto.STATUS_EDIT);
        taskDto.setSyncStatus(SyncStatus.NORMAL);
        taskDto.setType(ParentTaskDto.TYPE_CDC);
        taskDto.setShareCache(true);
        taskDto.setLastUpdAt(new Date());
        taskDto.setName(saveShareCacheParam.getName());
        taskDto.setShareCdcEnable(saveShareCacheParam.getShareCdcEnable());
        taskDto.setEnforceShareCdc(saveShareCacheParam.getEnforceShareCdc());

        DAG dag = taskDto.getDag();
        String sourceId;
        if (dag != null && CollectionUtils.isNotEmpty(dag.getSources())) {
            sourceId = dag.getSources().get(0).getId();
        } else {
            sourceId = UUIDUtil.get64UUID();
        }

        String targetId;
        if (dag != null && CollectionUtils.isNotEmpty(dag.getTargets())) {
            targetId = dag.getTargets().get(0).getId();
        } else {
            targetId = UUIDUtil.get64UUID();
        }


        List<Edge> edges = saveShareCacheParam.getEdges();
        List<Map> nodeList = (List<Map>) saveShareCacheParam.getDag().get("nodes");
        if (CollectionUtils.isEmpty(edges) && CollectionUtils.isNotEmpty(nodeList)) {
            edges = new ArrayList<>();
            Edge edge = new Edge();

            Map sourceNodeMap = nodeList.get(0);
            TableNode tableNode = new TableNode();
            tableNode.setTableName((String) sourceNodeMap.get(TABLE_NAME));
            tableNode.setType(TABLE);
            tableNode.setDatabaseType((String) sourceNodeMap.get("databaseType"));
            tableNode.setConnectionId((String) sourceNodeMap.get(CONNECTION_ID));

            Field field = new Field();
            field.put("name", true);
            String connectionName = Optional.ofNullable(tableNode.getConnectionId())
                    .map(ObjectId::new)
                    .map(connId -> {
                        return dataSourceService.findById(connId, field);
                    }).map(DataSourceConnectionDto::getName).orElse(null);
            if (null == connectionName) {
                throw new BizException("Datasource.NotFound");
            }
            tableNode.setName(connectionName + "-" + tableNode.getTableName());

            Map<String, Object> attrs = new HashMap();
            if (null != sourceNodeMap.get(ATTRS)) {
                attrs = (Map<String, Object>) sourceNodeMap.get(ATTRS);
                tableNode.setAttrs(attrs);
            }

            Map targetNodeMap = nodeList.get(1);
            CacheNode cacheNode = new CacheNode();
            cacheNode.setCacheKeys((String) targetNodeMap.get("cacheKeys"));
            cacheNode.setNeedCreateIndex((List<String>) targetNodeMap.get("needCreateIndex"));
            cacheNode.setAutoCreateIndex((Boolean) targetNodeMap.get("autoCreateIndex"));
            Integer maxRows = MapUtil.getInt(targetNodeMap, "maxRows");
            Integer maxMemory = MapUtil.getInt(targetNodeMap, "maxMemory");
            cacheNode.setMaxRows(maxRows == null ? Integer.MAX_VALUE : maxRows.longValue());
            cacheNode.setMaxMemory(maxMemory == null ? 500 : maxMemory.intValue());
            Integer ttl = MapUtil.getInt(targetNodeMap, "ttl");
            cacheNode.setTtl(ttl == null ? Integer.MAX_VALUE : TimeUtil.parseDayToSeconds(ttl));
            String externalStorageId = MapUtil.getStr(targetNodeMap, "externalStorageId");
            cacheNode.setExternalStorageId(externalStorageId);

            edge.setSource(sourceId);
            edge.setTarget(targetId);
            edges.add(edge);
            tableNode.setId(sourceId);
            cacheNode.setId(targetId);
            cacheNode.setFields((List<String>) attrs.get(FIELDS));
            cacheNode.setCacheName(saveShareCacheParam.getName());
            cacheNode.setName(cacheNode.getCacheName());

            List<Node> nodes = new ArrayList<>();
            nodes.add(tableNode);
            nodes.add(cacheNode);
            Dag dag1 = new Dag(edges, nodes);
            DAG build = DAG.build(dag1);
            taskDto.setDag(build);
        }
        return taskDto;
    }


    @Override
    public TaskDashboardVo dashboard(UserDetail user, String type, Long step, String dashboardType, Integer top) {
        return taskDashboardService.dashboard(user, type, step, dashboardType, top);
    }

    @Override
    public TaskDashboardVo dashboard(UserDetail user, String type, Long step, String dashboardType, Integer top,
                                     String physicalNodeId, Long startAt, Long endAt, Integer trendSchemaVersion) {
        return taskDashboardService.dashboard(user, type, step, dashboardType, top, physicalNodeId, startAt, endAt, trendSchemaVersion);
    }

    @Override
    public List<TaskDashboardVo.NodeOption> dashboardNodes(UserDetail user) {
        return taskDashboardService.dashboardNodes(user);
    }

    protected List<InspectDto> inspectTaskList(Filter filter, UserDetail user) {
        return DataPermissionHelper.check(
                user,
                DataPermissionMenuEnums.INSPECT_TACK,
                DataPermissionActionEnums.View,
                DataPermissionDataTypeEnums.INSPECT,
                null,
                () -> inspectService.list(filter, user).getItems(),
                ArrayList::new);

    }

    public Map<String, Integer> inspectChart(UserDetail user) {
        int error = 0;
        int running = 0;
        int done = 0;
        int waiting = 0;
        int scheduling = 0;
        int stopping = 0;
        int total = 0;
        List<InspectDto> inspectDtoList = inspectTaskList(new Filter(), user);
        if (CollectionUtils.isNotEmpty(inspectDtoList)) {
            total = inspectDtoList.size();
            for (InspectDto taskDto : inspectDtoList) {
                String status = String.valueOf(taskDto.getStatus()).toLowerCase();
                if (ERROR.getValue().equals(status)) {
                    error++;
                } else if(RUNNING.getValue().equals(status)) {
                    running++;
                } else if (DONE.getValue().equals(status)) {
                    done++;
                } else if (WAITING.getValue().equals(status)) {
                    waiting++;
                }else if (SCHEDULING.getValue().equals(status)) {
                    scheduling++;
                }else if (STOPPING.getValue().equals(status)) {
                    stopping++;
                }
            }
        }

        Map<String, Integer> chart5 = new HashMap<>();
        chart5.put(TOTAL, total);
        chart5.put("error", error);
        chart5.put("running", running);
        chart5.put("done", done);
        chart5.put("waiting", waiting);
        chart5.put("scheduling", scheduling);
        chart5.put("stopping", stopping);
        return chart5;
    }


    /**
     * 获取chart1 复制任务概览
     * 获取数据复制列表条件如下
     * {
     * "is_deleted": false,
     * "shareCache": {
     * "$ne": true
     * },
     * "syncType": "migrate",
     * "user_id": "62172cfc49b865ee5379d3ed"
     * }
     *
     * @return
     */
    protected Map<String, Object> getDataCopyChart(List<TaskDto> migrateList) {
        Map<String, Object> dataCopyPreview = new HashMap();


        Map<String, List<TaskDto>> statusToDataCopyTaskMap = migrateList.stream().filter(t -> t.getStatus() != null).collect(Collectors.groupingBy(TaskDto::getStatus));
        //和数据复制列表保持一致   pause归为停止，  schduler_fail 归为 error  调度中schdulering  归为启动中
        List<TaskDto> pauseTaskList = statusToDataCopyTaskMap.remove(TaskStatusEnum.STATUS_PAUSED.getValue());
        List<TaskDto> schdulingTaskList = statusToDataCopyTaskMap.remove(TaskStatusEnum.STATUS_SCHEDULING.getValue());

        if (CollectionUtils.isNotEmpty(pauseTaskList)) {
            statusToDataCopyTaskMap.getOrDefault(TaskStatusEnum.STATUS_STOP.getValue(), new ArrayList<TaskDto>()).addAll(pauseTaskList);
        }

        if (CollectionUtils.isNotEmpty(schdulingTaskList)) {
            statusToDataCopyTaskMap.getOrDefault(TaskStatusEnum.STATUS_WAIT_RUN.getValue(), new ArrayList<TaskDto>()).addAll(schdulingTaskList);
        }

        List<TaskDto> schduleFailTaskList = statusToDataCopyTaskMap.remove(TaskStatusEnum.STATUS_SCHEDULE_FAILED.getValue());
        if (CollectionUtils.isNotEmpty(schduleFailTaskList)) {
            statusToDataCopyTaskMap.getOrDefault(TaskStatusEnum.STATUS_ERROR.getValue(), new ArrayList<TaskDto>()).addAll(schduleFailTaskList);
        }


        //数据复制概览
        List<Map> dataCopyPreviewItems = new ArrayList();
        List<String> allStatus = TaskStatusEnum.getAllStatus();
        for (String taskStatus : allStatus) {

            Map<String, Object> singleMap = new HashMap();
            singleMap.put("_id", taskStatus);
            singleMap.put(COUNT, statusToDataCopyTaskMap.getOrDefault(taskStatus, Collections.emptyList()).size());
            dataCopyPreviewItems.add(singleMap);
        }
        dataCopyPreview.put(TOTAL, migrateList.size());
        dataCopyPreview.put("items", dataCopyPreviewItems);
        return dataCopyPreview;
    }

    /**
     * 统计的是Task中的statuses
     *
     * @return
     */
    protected Map<String, Object> getDataDevChart(List<TaskDto> synList) {
        Map<String, Object> dataCopyPreview = new HashMap();

        Map<String, Long> statusToCount = new HashMap<>();
        if (CollectionUtils.isNotEmpty(synList)) {
            for (TaskDto taskDto : synList) {
                MapUtils.increase(statusToCount, taskDto.getStatus());
            }
        }

        //数据复制概览
        List<Map> dataCopyPreviewItems = new ArrayList();
        List<String> allStatus = TaskEnum.getAllStatus();
        for (String taskStatus : allStatus) {
            Map<String, Object> singleMap = new HashMap();
            singleMap.put("_id", taskStatus);
            singleMap.put(COUNT, statusToCount.getOrDefault(taskStatus, 0L));
            dataCopyPreviewItems.add(singleMap);
        }
        dataCopyPreview.put(TOTAL, synList.size());
        dataCopyPreview.put("items", dataCopyPreviewItems);
        return dataCopyPreview;
    }

    public List<TaskEntity> findByIds(List<ObjectId> idList) {
        List<TaskEntity> taskEntityList = new ArrayList<>();
        Query query = Query.query(Criteria.where("id").in(idList));
        query.fields().exclude("dag");
        taskEntityList = repository.getMongoOperations().find(query, TaskEntity.class);
        return taskEntityList;
    }

    /**
     * 获取数据复制任务详情
     * 增量所处时间点，参考 IncreaseSyncVO 的 cdcTime   其实就是 AgentStatistics 表的cdcTime
     * 全量开始时间，参考 Task 的milestone  code 是 READ_SNAPSHOT 的start
     * 增量开始时间，参考 Task 的milestone  code 是 READ_CDC_EVENT 的start
     * 任务完成时间  取 ParentTaskDto 的 finishTime
     * 增量最大滞后时间:  AgentStatistics  replicateLag
     * 任务开始时间： Task startTime
     * 总时长 参考   FullSyncVO 的结束结束 - 开始时间
     * 失败总次数:  暂时获取不到
     *
     * @param id
     * @param field
     * @param userDetail
     * @return
     */
    public TaskDetailVo findTaskDetailById(String id, Field field, UserDetail userDetail) {
        TaskDto taskDto = super.findById(MongoUtils.toObjectId(id), field, userDetail);
        if (taskDto == null) {
            return null;
        }
        TaskDetailVo taskDetailVo = BeanUtil.copyProperties(taskDto, TaskDetailVo.class);

        if (StringUtils.isNotEmpty(userDetail.getUsername())) {
            taskDetailVo.setCreateUser(userDetail.getUsername());
        } else {
            taskDetailVo.setCreateUser(userDetail.getEmail());
        }

        if (taskDto != null) {
            String taskId = taskDto.getId().toString();

            String type = taskDto.getType();
            if (INITIAL_SYNC.equals(type)) {
                //设置全量开始时间
                Date initStartTime = getMillstoneTime(taskDto, "READ_SNAPSHOT", INITIAL_SYNC);
                taskDetailVo.setInitStartTime(initStartTime);
            } else if ("cdc".equals(type)) {
                //增量开始时间
                Date cdcStartTime = getMillstoneTime(taskDto, "READ_CDC_EVENT", "cdc");
                taskDetailVo.setCdcStartTime(cdcStartTime);

//                // 增量所处时间点
//                Date eventTime = getEventTime(taskId);
//                taskDetailVo.setEventTime(eventTime);
//
//                //增量最大滞后时间
//                taskDetailVo.setCdcDelayTime(getCdcDelayTime(taskId));

            } else if (INITIAL_SYNC_CDC.equals(type)) {
                //全量开始时间
                Date initStartTime = getMillstoneTime(taskDto, "READ_SNAPSHOT", INITIAL_SYNC);
                taskDetailVo.setInitStartTime(initStartTime);

                //增量开始时间
                Date cdcStartTime = getMillstoneTime(taskDto, "READ_CDC_EVENT", "cdc");
                taskDetailVo.setCdcStartTime(cdcStartTime);

//                // 增量所处时间点
//                Date eventTime = getEventTime(taskId);
//                taskDetailVo.setEventTime(eventTime);
//
//                //增量最大滞后时间
//                taskDetailVo.setCdcDelayTime(getCdcDelayTime(taskId));
            }

            // 总时长  开始时间和结束时间都有才行
            taskDetailVo.setTaskLastHour(getLastHour(taskId));
            taskDetailVo.setStartTime(taskDto.getStartTime());
            //任务完成时间
            taskDetailVo.setTaskFinishTime(taskDto.getFinishTime());
            taskDetailVo.setType(taskDto.getType());
        }
        return taskDetailVo;
    }

    /**
     * 获取任务总时长
     *
     * @param taskId
     * @return
     */
    protected Long getLastHour(String taskId) {
        Long taskLastHour = null;
        try {
            FullSyncVO fullSyncVO = snapshotEdgeProgressService.syncOverview(taskId);
            if (null != fullSyncVO) {
                if (null != fullSyncVO.getStartTs() && null != fullSyncVO.getEndTs()) {
                    taskLastHour = DateUtil.between(fullSyncVO.getStartTs(), fullSyncVO.getEndTs(), DateUnit.MS);
                }
            }
        } catch (Exception e) {
            log.error("获取 fullSyncVO 出错， taskId：{}", taskId);
        }
        return taskLastHour;
    }


    /**
     * 获取增量开始时间
     *
     * @param TaskDto
     * @return
     */
    protected Date getMillstoneTime(TaskDto TaskDto, String code, String group) {
        Date millstoneTime = null;
        Optional<Milestone> optionalMilestone = Optional.empty();
        List<Milestone> milestones = TaskDto.getMilestones();
        if (null != milestones) {
            optionalMilestone = milestones.stream().filter(s -> (code.equals(s.getCode()) && (group).equals(s.getGroup()))).findFirst();
            if (optionalMilestone.isPresent() && null != optionalMilestone.get().getStart() && optionalMilestone.get().getStart() > 0) {
                millstoneTime = new Date(optionalMilestone.get().getStart());
            }

        }
        return millstoneTime;
    }

    public Boolean checkRun(String taskId, UserDetail user) {
        TaskDto taskDto = checkExistById(MongoUtils.toObjectId(taskId), user, STATUS);
        return TaskDto.STATUS_EDIT.equals(taskDto.getStatus()) || TaskDto.STATUS_WAIT_START.equals(taskDto.getStatus());
    }

    public TransformerWsMessageDto findTransformParam(String taskId, UserDetail user) {
        TaskDto taskDto = checkExistById(MongoUtils.toObjectId(taskId), user);
        if (isAgentReq()) {
            List<TaskDto> list = new ArrayList<>();
            list.add(taskDto);
            deleteNotifyEnumData(list);

        }
        return transformSchemaService.getTransformParam(taskDto, user);
    }

    public TransformerWsMessageDto findTransformAllParam(String taskId, UserDetail user) {
        TaskDto taskDto = checkExistById(MongoUtils.toObjectId(taskId), user);
        if (isAgentReq()) {
            List<TaskDto> list = new ArrayList<>();
            list.add(taskDto);
            deleteNotifyEnumData(list);

        }
        return transformSchemaService.getTransformParam(taskDto, user, true);
    }

    public TaskDto findByTaskId(ObjectId id, String... fields) {
        Query query = new Query(Criteria.where("_id").is(id));
        query.fields().include(fields);
        return findOne(query);
    }

    public void rename(String taskId, String newName, UserDetail user) {
        ObjectId objectId = MongoUtils.toObjectId(taskId);
        TaskDto taskDto = checkExistById(MongoUtils.toObjectId(taskId), user, "name");
        if (newName.equals(taskDto.getName())) {
            return;
        }

        checkTaskName(newName, user, objectId);

        Update update = Update.update("name", newName);

        updateById(objectId, update, user);

    }

    public void updateTaskInfo(String taskId, String newName, String desc, UserDetail user) {
        ObjectId objectId = MongoUtils.toObjectId(taskId);
        TaskDto taskDto = checkExistById(objectId, user, "name", "desc");

        boolean nameChanged = newName != null && !newName.equals(taskDto.getName());
        boolean descChanged = desc != null && !desc.equals(taskDto.getDesc());

        if (!nameChanged && !descChanged) {
            return;
        }

        if (nameChanged) {
            checkTaskName(newName, user, objectId);
        }

        var update = new Update();

        if (nameChanged) {
            update.set("name", newName);
        }
        if (descChanged) {
            update.set("desc", desc);
        }

        updateById(objectId, update, user);
    }

    public TaskStatsDto stats(UserDetail userDetail) {

        Map<String, Long> taskTypeStats = typeTaskStats(userDetail);

        TaskStatsDto taskStatsDto = new TaskStatsDto();
        taskStatsDto.setTaskTypeStats(taskTypeStats);
        return taskStatsDto;
    }

    protected Map<String, Long> typeTaskStats(UserDetail userDetail) {
        org.springframework.data.mongodb.core.aggregation.Aggregation aggregation =
                org.springframework.data.mongodb.core.aggregation.Aggregation.newAggregation(
                        match(Criteria.where(USER_ID).is(userDetail.getUserId())
                                .and("customId").is(userDetail.getCustomerId())
                                .and(IS_DELETED).ne(true)
                                .and(STATUS).nin(TaskDto.STATUS_DELETING, TaskDto.STATUS_DELETE_FAILED)
                                .and(SYNC_TYPE).in(TaskDto.SYNC_TYPE_MIGRATE,TaskDto.SYNC_TYPE_SYNC)),
                        group("type").count().as(COUNT)
                );

        Map<String, Long> taskTypeStats = new HashMap<>();

        AggregationResults<Char1Group> result = repository.aggregate(aggregation, Char1Group.class);
        for (Char1Group part : result) {
            taskTypeStats.put(part.get_id(), part.getCount());
        }
        if (!taskTypeStats.containsKey(ParentTaskDto.TYPE_CDC)) {
            taskTypeStats.put(ParentTaskDto.TYPE_CDC, 0L);
        }
        if (!taskTypeStats.containsKey(ParentTaskDto.TYPE_INITIAL_SYNC)) {
            taskTypeStats.put(ParentTaskDto.TYPE_INITIAL_SYNC, 0L);
        }
        if (!taskTypeStats.containsKey(ParentTaskDto.TYPE_INITIAL_SYNC_CDC)) {
            taskTypeStats.put(ParentTaskDto.TYPE_INITIAL_SYNC_CDC, 0L);
        }
        Long total = taskTypeStats.values().stream().reduce(Long::sum).orElse(0L);
        taskTypeStats.put(TOTAL, total);
        return taskTypeStats;
    }

    protected DataFlowInsightStatisticsDto mergerStatistics(List<LocalDate> localDates, DataFlowInsightStatisticsDto oldStatistics, DataFlowInsightStatisticsDto newStatistics) {
        Map<String, DataFlowInsightStatisticsDto.DataStatisticInfo> oldMap = new HashMap<>();
        if (oldStatistics != null && CollectionUtils.isNotEmpty(oldStatistics.getInputDataStatistics())) {
            oldMap = oldStatistics.getInputDataStatistics().stream().collect(Collectors.toMap(DataFlowInsightStatisticsDto.DataStatisticInfo::getTime, v -> v, (k1, k2) -> k2));
        }

        Map<String, DataFlowInsightStatisticsDto.DataStatisticInfo> newMap = new HashMap<>();
        if (newStatistics != null && CollectionUtils.isNotEmpty(newStatistics.getInputDataStatistics())) {
            newMap = newStatistics.getInputDataStatistics().stream().collect(Collectors.toMap(DataFlowInsightStatisticsDto.DataStatisticInfo::getTime, v -> v, (k1, k2) -> k2));
        }

        List<DataFlowInsightStatisticsDto.DataStatisticInfo> inputDataStatistics = new ArrayList<>();

        final DateTimeFormatter format = DateTimeFormatter.ofPattern(DATETIME_PATTERN);
        for (LocalDate localDate : localDates) {
            String time = localDate.format(format);
            if (newMap.get(time) != null) {
                inputDataStatistics.add(newMap.get(time));
            } else if (oldMap.get(time) != null) {
                inputDataStatistics.add(oldMap.get(time));
            }
        }

        inputDataStatistics.sort(Comparator.comparing(DataFlowInsightStatisticsDto.DataStatisticInfo::getTime));
        DataFlowInsightStatisticsDto dataFlowInsightStatisticsDto = new DataFlowInsightStatisticsDto();
        dataFlowInsightStatisticsDto.setInputDataStatistics(inputDataStatistics);
        BigInteger count = inputDataStatistics.stream().map(DataFlowInsightStatisticsDto.DataStatisticInfo::getCount).reduce(BigInteger.ZERO, BigInteger::add);
        dataFlowInsightStatisticsDto.setTotalInputDataCount(count);
        dataFlowInsightStatisticsDto.setGranularity("month");
        return dataFlowInsightStatisticsDto;
    }

    protected List<LocalDate> getNewLocalDate(List<LocalDate> localDates, DataFlowInsightStatisticsDto oldStatistics) {
        List<DataFlowInsightStatisticsDto.DataStatisticInfo> inputDataStatistics = oldStatistics.getInputDataStatistics();
        if (CollectionUtils.isEmpty(inputDataStatistics)) {
            return localDates;
        }
        final DateTimeFormatter format = DateTimeFormatter.ofPattern(DATETIME_PATTERN);
        List<LocalDate> newLocalDates = new ArrayList<>();
        inputDataStatistics.remove(inputDataStatistics.size()-1);
        List<LocalDate> oldLocalDate = inputDataStatistics.stream().map(s -> LocalDate.parse(s.getTime(), format)).collect(Collectors.toList());
        for (LocalDate localDate : localDates) {
            if (!oldLocalDate.contains(localDate)) {
                newLocalDates.add(localDate);
            }
        }

        return newLocalDates;
    }

    public DataFlowInsightStatisticsDto statsTransport(UserDetail userDetail) {
        List<LocalDate> localDates = new ArrayList<>();
        LocalDate now = LocalDate.now();
        LocalDate lastMonthDay = now.minusMonths(1);
        while (!now.equals(lastMonthDay)) {
            localDates.add(now);
            now = now.minusDays(1);
        }

        DataFlowInsightStatisticsDto oldStatistics = InputNumCache.USER_INPUT_NUM_CACHE.get(userDetail.getUserId());
        if (oldStatistics == null) {
            DataFlowInsightStatisticsDto dataFlowInsightStatisticsDto = statsTransport(userDetail, localDates);
            InputNumCache.USER_INPUT_NUM_CACHE.put(userDetail.getUserId(), dataFlowInsightStatisticsDto);
            return dataFlowInsightStatisticsDto;
        }
        List<LocalDate> newLocalDates = getNewLocalDate(localDates, oldStatistics);
        DataFlowInsightStatisticsDto newStatistics = statsTransport(userDetail, newLocalDates);
        DataFlowInsightStatisticsDto dataFlowInsightStatisticsDto = mergerStatistics(localDates, oldStatistics, newStatistics);
        InputNumCache.USER_INPUT_NUM_CACHE.put(userDetail.getUserId(), dataFlowInsightStatisticsDto);
        return dataFlowInsightStatisticsDto;
    }



    public DataFlowInsightStatisticsDto statsTransport(UserDetail userDetail, List<LocalDate> localDates) {

        Criteria criteria = Criteria.where(IS_DELETED).ne(true);
        Query query = new Query(criteria);
        query.fields().include("_id");
        List<TaskDto> allDto = findAllDto(query, userDetail);
        List<String> ids = allDto.stream().map(a->a.getId().toHexString()).collect(Collectors.toList());

        Map<LocalDate, BigInteger> allInputNumMap = new HashMap<>();
        for (LocalDate date : localDates) {
            allInputNumMap.put(date, BigInteger.ZERO);
        }
        List<Date> localDateTimes = new ArrayList<>();
        for (LocalDate localDate : localDates) {
            for (int i = 0; i < 24; i++) {
                LocalDateTime localDateTime = LocalDateTime.of(localDate.getYear(), localDate.getMonthValue(), localDate.getDayOfMonth(), i, 0, 0);
                Date date = Date.from(localDateTime.atZone(ZoneId.systemDefault()).toInstant());
                localDateTimes.add(date);
            }
        }


        Criteria in = Criteria.where("tags.taskId").in(ids)
                .and("date").in(localDateTimes)
                .and("grnty").is("hour")
                .and("tags.type").is("task");
        Query query1 = new Query(in);
        query1.fields().include("ss", "tags");
        DateTimeFormatter format = DateTimeFormatter.ofPattern(DATETIME_PATTERN);
        List<MeasurementEntity> measurementEntities = measurementServiceV2.find(query1);

        Map<String, List<MeasurementEntity>> taskMap = measurementEntities.stream().collect(Collectors.groupingBy(m -> m.getTags().get(TASK_ID)));




        taskMap.forEach((k1, v1) -> {
            Map<LocalDate, BigInteger> inputNumMap = new HashMap<>();
            Map<LocalDate, List<Sample>> sampleMap = v1.stream().flatMap(m -> m.getSamples().stream()).collect(Collectors.groupingBy(s -> {
                Date date = s.getDate();
                return date.toInstant().atZone(ZoneId.systemDefault()).toLocalDate();
            }));
            List<LocalDate> collect = sampleMap.keySet().stream().sorted().collect(Collectors.toList());
            for (LocalDate k : collect) {
                List<Sample> v = sampleMap.get(k);
                BigInteger value = BigInteger.ZERO;
                Optional<Sample> max = v.stream().max(Comparator.comparing(Sample::getDate));
                if (max.isPresent()) {
                    Sample sample = max.get();
                    Map<String, Number> vs = sample.getVs();
                    value = value.add(NumberUtil.parseDataTotal(vs.get(MetricCons.SS.VS.F_INPUT_DDL_TOTAL)));
                    value = value.add(NumberUtil.parseDataTotal(vs.get(MetricCons.SS.VS.F_INPUT_INSERT_TOTAL)));
                    value = value.add(NumberUtil.parseDataTotal(vs.get(MetricCons.SS.VS.F_INPUT_UPDATE_TOTAL)));
                    value = value.add(NumberUtil.parseDataTotal(vs.get(MetricCons.SS.VS.F_INPUT_DELETE_TOTAL)));
                    value = value.add(NumberUtil.parseDataTotal(vs.get(MetricCons.SS.VS.F_INPUT_OTHERS_TOTAL)));
                }
                LocalDate localDate = k.minusDays(1L);
                BigInteger lastNum = inputNumMap.get(localDate);
                if (lastNum != null) {
                    value = value.subtract(lastNum);
                }
                inputNumMap.put(k, value);
            }

            inputNumMap.forEach((k2, v2) -> {
                BigInteger allNum = allInputNumMap.get(k2);
                if (allNum != null) {
                    v2 = v2.add(allNum);
                }

                allInputNumMap.put(k2, v2);

            });

        });

        List<DataFlowInsightStatisticsDto.DataStatisticInfo> inputDataStatistics = new ArrayList<>();
        AtomicReference<BigInteger> totalInputDataCount = new AtomicReference<>(BigInteger.ZERO);
        allInputNumMap.forEach((k, v) -> {
            inputDataStatistics.add(new DataFlowInsightStatisticsDto.DataStatisticInfo(k.format(format), v));
            totalInputDataCount.set(totalInputDataCount.get().add(v));
        });

        DataFlowInsightStatisticsDto dataFlowInsightStatisticsDto = new DataFlowInsightStatisticsDto();
        inputDataStatistics.sort(Comparator.comparing(DataFlowInsightStatisticsDto.DataStatisticInfo::getTime));
        dataFlowInsightStatisticsDto.setInputDataStatistics(inputDataStatistics);
        dataFlowInsightStatisticsDto.setTotalInputDataCount(totalInputDataCount.get());
        dataFlowInsightStatisticsDto.setGranularity("month");
        return dataFlowInsightStatisticsDto;
    }

    /**
     * 根据连接目标节点的连接id获取任务
     * @param connectionIds
     * @param user
     */
    public Map<String, List<TaskDto>> getByConIdOfTargetNode(List<String> connectionIds, String status, String position, UserDetail user, int page, int pageSize) {


        Map<String, List<TaskDto>> taskMap = new HashMap<>();
        for (String connectionId : connectionIds) {
            Criteria criteria = Criteria.where(DAG_NODES_CONNECTION_ID).is(connectionId)
                    .and(IS_DELETED).ne(true);
            if (StringUtils.isNotBlank(status)) {
                criteria.and(STATUS).is(status);
            } else {
                criteria.and(STATUS).nin(Lists.of(TaskDto.STATUS_DELETING, TaskDto.STATUS_DELETE_FAILED));
            }
            Query query = new Query(criteria);
            query.fields().include("dag");
            List<TaskDto> allTasks = findAllDto(query, user);

            List<ObjectId> containsTaskIds = new ArrayList<>();

            be:
            for (TaskDto task : allTasks) {
                DAG dag = task.getDag();
                if (position.equals(SOURCE)) {
                    List<Node> sources = dag.getSources();
                    if (CollectionUtils.isNotEmpty(sources)) {
                        for (Node source : sources) {
                            if (source instanceof DataParentNode) {
                                String connectionId1 = ((DataParentNode<?>) source).getConnectionId();
                                if (connectionId.equals(connectionId1)) {
                                    containsTaskIds.add(task.getId());
                                    continue be;
                                }
                            }
                        }
                    }
                } else {
                    List<Node> targets = dag.getTargets();
                    if (CollectionUtils.isNotEmpty(targets)) {
                        for (Node target : targets) {
                            if (target instanceof DataParentNode) {
                                String connectionId1 = ((DataParentNode<?>) target).getConnectionId();
                                if (connectionId.equals(connectionId1)) {
                                    containsTaskIds.add(task.getId());
                                    continue be;
                                }
                            }
                        }
                    }
                }
            }

            Criteria criteria1 = Criteria.where("_id").in(containsTaskIds);
            Query query1 = new Query(criteria1);
            query1.with(Sort.by(CREATE_TIME).descending());
            List<TaskDto> taskDtos = findAllDto(new Query(criteria1), user);
            taskMap.put(connectionId, taskDtos);
        }
        return taskMap;


    }

    public long countTaskNumber(UserDetail user) {
        return count(new Query(Criteria.where(IS_DELETED).is(false).and(STATUS).nin(TaskDto.STATUS_DELETE_FAILED, TaskDto.STATUS_DELETING)), user);
    }

    public List<SampleTaskVo> findByConId(String sourceConnectionId, String targetConnectionId, String syncType, String status, Where where, UserDetail user) {

        Criteria criteria = repository.whereToCriteria(where);
        criteria.and(IS_DELETED).ne(true);
        List<String> conIds = new ArrayList<>();
        if (StringUtils.isNotBlank(sourceConnectionId)) {
            conIds.add(sourceConnectionId);
        }

        if (StringUtils.isNotBlank(targetConnectionId)) {
            conIds.add(targetConnectionId);
        }

        if (CollectionUtils.isNotEmpty(conIds)) {
            criteria.and(DAG_NODES_CONNECTION_ID).in(conIds);
        }

        if (StringUtils.isNotBlank(syncType)) {
            criteria.and(SYNC_TYPE).is(syncType);
        } else {
            criteria.and(SYNC_TYPE).in(TaskDto.SYNC_TYPE_MIGRATE, TaskDto.SYNC_TYPE_SYNC);
        }

        if (StringUtils.isNotBlank(status)) {
            criteria.and(STATUS).is(status);
        } else {
            criteria.and(STATUS).nin(TaskDto.STATUS_DELETING, TaskDto.STATUS_DELETE_FAILED);
        }

        Query query = new Query(criteria);
        List<TaskDto> tasks = findAllDto(query, user);

        List<SampleTaskVo> sampleTaskVos = tasks.stream().map(
                t -> {
                    List<String> sourceIds = new ArrayList<>();
                    List<Node> sources = t.getDag().getSources();
                    if (CollectionUtils.isNotEmpty(sources)) {
                        for (Node source : sources) {
                            if (source instanceof DataParentNode ) {
                                sourceIds.add(((DataParentNode<?>) source).getConnectionId());
                            }
                        }
                    }

                    List<String> tgtIds = new ArrayList<>();
                    List<Node> targets = t.getDag().getTargets();
                    if (CollectionUtils.isNotEmpty(targets)) {
                        for (Node tgt : targets) {
                            if (tgt instanceof DataParentNode ) {
                                tgtIds.add(((DataParentNode<?>) tgt).getConnectionId());
                            }
                        }
                    }

                    SampleTaskVo sampleTaskVo = null;
                    if (StringUtils.isNotBlank(sourceConnectionId)) {
                        if (sourceIds.contains(sourceConnectionId)) {
                            sampleTaskVo = new SampleTaskVo();
                        }
                    } else {
                        sampleTaskVo = new SampleTaskVo();
                    }

                    if (StringUtils.isNotBlank(targetConnectionId)) {
                        if (tgtIds.contains(targetConnectionId)) {
                            sampleTaskVo = new SampleTaskVo();
                        }
                    } else {
                        sampleTaskVo = new SampleTaskVo();
                    }



                    if (sampleTaskVo != null) {
                        sampleTaskVo.setId(t.getId().toHexString());
                        sampleTaskVo.setName(t.getName());
                        sampleTaskVo.setCreateTime(t.getCreateAt());
                        sampleTaskVo.setLastUpdated(t.getLastUpdAt());
                        sampleTaskVo.setStatus(t.getStatus());
                        sampleTaskVo.setSyncStatus(t.getSyncStatus());
                        sampleTaskVo.setSyncType(t.getSyncType());
                        sampleTaskVo.setSourceConnectionIds(sourceIds);
                        sampleTaskVo.setTargetConnectionId(tgtIds);
                        sampleTaskVo.setCurrentEventTimestamp(t.getCurrentEventTimestamp());
                        sampleTaskVo.setCreateUser(t.getCreateUser());
                        sampleTaskVo.setStartTime(t.getStartTime());

                        DAG dag = t.getDag();
                        Date currentEventTimestamp = new Date();
                        Long delay = 0L;
                        if (dag != null) {
                            LinkedList<Edge> edges = dag.getEdges();
                            for (Edge edge : edges) {
                                Date eventTime = LogCollectorService.getAttrsValues(edge.getSource(), edge.getTarget(), "eventTime", t.getAttrs());
                                Date sourceTime = LogCollectorService.getAttrsValues(edge.getSource(), edge.getTarget(), "sourceTime", t.getAttrs());
                                if (null != eventTime && null != sourceTime) {
                                    long delayTime = sourceTime.getTime() - eventTime.getTime();
                                    delayTime = delayTime > 0 ? delayTime : 0;
                                    if (delayTime > delay) {
                                        delay = delayTime;
                                    }
                                }

                                if (eventTime != null) {
                                    if (eventTime.getTime() < currentEventTimestamp.getTime()) {
                                        currentEventTimestamp = eventTime;
                                    }
                                }

                            }
                        }

                        sampleTaskVo.setDelayTime(delay);
                        if (sampleTaskVo.getCurrentEventTimestamp() == null) {
                            sampleTaskVo.setCurrentEventTimestamp(currentEventTimestamp.getTime());
                        }
                    }
                    return sampleTaskVo;
                }
        ).filter(Objects::nonNull).collect(Collectors.toList());

        return sampleTaskVos;
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class Char1Group {
        private String _id;
        private long count;
    }

    public String exportTask(List<String> taskIds, UserDetail user) {
        List<TaskUpAndLoadDto> jsonList = new ArrayList<>();
        List<TaskDto> tasks = findAllTasksByIds(taskIds);
        Map<String, TaskDto> taskDtoMap = tasks.stream().collect(Collectors.toMap(t -> t.getId().toHexString(), Function.identity(), (e1, e2) -> e1));
        for (String taskId : taskIds) {
            TaskDto taskDto = taskDtoMap.get(taskId);
            if (taskDto != null) {
                taskDto.setCreateUser(null);
                taskDto.setCustomId(null);
                taskDto.setLastUpdBy(null);
                taskDto.setUserId(null);
                taskDto.setAgentId(null);
                taskDto.setListtags(null);
                agentGroupService.uploadAgentInfo(taskDto, user);

                taskDto.setStatus(TaskDto.STATUS_EDIT);
                taskDto.setSyncStatus(SyncStatus.NORMAL);
                taskDto.setStatuses(new ArrayList<>());
                taskDto.setAttrs(new HashMap<>()); // 导出任务不保留运行时信息
                jsonList.add(new TaskUpAndLoadDto("Task", JsonUtil.toJsonUseJackson(taskDto)));
                DAG dag = taskDto.getDag();
                List<Node> nodes = dag.getNodes();
                if (CollectionUtils.isNotEmpty(nodes)) {
                    try {
                        for (Node node : nodes) {
                            List<MetadataInstancesDto> metadataInstancesDtos = metadataInstancesService.findByNodeId(node.getId(), null, user, taskDto);
                            if (CollectionUtils.isNotEmpty(metadataInstancesDtos)) {
                                for (MetadataInstancesDto metadataInstancesDto : metadataInstancesDtos) {
                                    metadataInstancesDto.setCreateUser(null);
                                    metadataInstancesDto.setCustomId(null);
                                    metadataInstancesDto.setLastUpdBy(null);
                                    metadataInstancesDto.setUserId(null);
                                    maskExportMetadata(metadataInstancesDto);
                                    jsonList.add(new TaskUpAndLoadDto(METADATA_INSTANCES, JsonUtil.toJsonUseJackson(metadataInstancesDto)));
                                }
                            }

                            if (node instanceof DataParentNode) {
                                String connectionId = ((DataParentNode<?>) node).getConnectionId();
                                DataSourceConnectionDto dataSourceConnectionDto = dataSourceService.findById(MongoUtils.toObjectId(connectionId), user);
                                maskExportConnection(dataSourceConnectionDto);
                                dataSourceConnectionDto.setConnectionString(null);
                                dataSourceConnectionDto.setCreateUser(null);
                                dataSourceConnectionDto.setCustomId(null);
                                dataSourceConnectionDto.setLastUpdBy(null);
                                dataSourceConnectionDto.setUserId(null);
                                dataSourceConnectionDto.setListtags(null);
                                DataSourceDefinitionDto byPdkHash = dataSourceDefinitionService.findByPdkHash(dataSourceConnectionDto.getPdkHash(), Integer.MAX_VALUE, user);
                                dataSourceConnectionDto.setDefinitionPdkAPIVersion(byPdkHash.getPdkAPIVersion());
                                String databaseQualifiedName = MetaDataBuilderUtils.generateQualifiedName("database", dataSourceConnectionDto, null);
                                MetadataInstancesDto dataSourceMetadataInstance = metadataInstancesService.findOne(
                                        Query.query(Criteria.where(QUALIFIED_NAME).is(databaseQualifiedName).and(IS_DELETED).ne(true)), user);
                                maskExportMetadata(dataSourceMetadataInstance);
                                jsonList.add(new TaskUpAndLoadDto(METADATA_INSTANCES, JsonUtil.toJsonUseJackson(dataSourceMetadataInstance)));
                                jsonList.add(new TaskUpAndLoadDto("Connections", JsonUtil.toJsonUseJackson(dataSourceConnectionDto)));
                            }

                            if (node instanceof CustomProcessorNode) {
                                String customNodeId = ((CustomProcessorNode) node).getCustomNodeId();
                                CustomNodeDto customNodeDto = customNodeService.findById(MongoUtils.toObjectId(customNodeId), user);
                                jsonList.add(new TaskUpAndLoadDto("CustomNodeTemps", JsonUtil.toJsonUseJackson(customNodeDto)));
                            }
                        }
                    } catch (Exception e) {
                        log.error("node data error", e);
                    }
                }
            }
        }
        return JsonUtil.toJsonUseJackson(jsonList);
    }

    private void maskExportConnection(DataSourceConnectionDto connection) {
        if (connection == null) {
            return;
        }
        Map<String, Object> config = connection.getConfig();
        if (config != null) {
            config.forEach((k, v) -> {
                if (MASK_PROPERTIES.contains(k)) {
                    config.put(k, "");
                }
            });
        }
        connection.setDatabase_host("");
        connection.setDatabase_port(null);
        connection.setDatabase_username("");
        connection.setDatabase_password("");
        connection.setDatabase_uri("");
        connection.setDatasourceInstanceTag("");
    }

    private void maskExportMetadata(MetadataInstancesDto metadata) {
        if (metadata == null || metadata.getSource() == null) {
            return;
        }
        metadata.getSource().setDatabase_host("");
        metadata.getSource().setDatabase_port(null);
        metadata.getSource().setDatabase_username("");
        metadata.getSource().setDatabase_password("");
        metadata.getSource().setDatabase_uri("");
    }

    private void addContentToTar(TarArchiveOutputStream taos, Map<String, byte[]> contents) throws IOException {
        for (Map.Entry<String, byte[]> entry : contents.entrySet()) {
            byte[] contentBytes = entry.getValue();
            TarArchiveEntry entry1 = new TarArchiveEntry(entry.getKey());
            entry1.setSize(contentBytes.length);
            taos.putArchiveEntry(entry1);
            try (ByteArrayInputStream bais = new ByteArrayInputStream(contentBytes)) {
                IOUtils.copy(bais, taos);
            }
            taos.closeArchiveEntry();
        }
    }

    public byte[] callEngineRpc(String engineId, String cls, String method, Object[] args) {
        HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
        Mockito.when(request.isAsyncSupported()).thenReturn(true);
        // 模拟 AsyncContext
        AsyncContext asyncContext = Mockito.mock(AsyncContext.class);
        Mockito.when(request.startAsync()).thenReturn(asyncContext);
        ServiceCaller serviceCaller = new ServiceCaller()
                .className(cls)
                .method(method)
                .args(args);
        if (engineId != null) {
            serviceCaller.subscribeIds("processId_" + engineId);
        }
        serviceCaller.setReturnClass(Object.class.getName());
        String callId = UUID.randomUUID().toString().replace("-", "");
        serviceCaller.setId(callId);
        final Map<String, Object> response = new HashMap<>();
        CountDownLatch latch = new CountDownLatch(1);
        asyncContextManager.registerAsyncJob(callId, request, (result, error) -> {
            if (error != null) {
                if (error instanceof CoreException) {
                    response.put("code", ((CoreException) error).getCode());
                    response.put("data", error.getMessage());
                }
            } else {
                response.put("code", 0);
                response.put("data", result);
            }
            latch.countDown();
        });
        EngineMessageExecutionService engineMessageExecutionService = InstanceFactory.instance(EngineMessageExecutionService.class, true);
        try {
            engineMessageExecutionService.call(serviceCaller, (result, throwable) -> {
                asyncContextManager.applyAsyncJobResult(callId, result, throwable);
            });
        } catch(Throwable throwable) {
            asyncContextManager.applyAsyncJobResult(callId, null, throwable);
        }
        try {
            if (!latch.await(30, TimeUnit.SECONDS)) {
                response.put("code", 1);
                response.put("data", "call timeout");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        if (!response.get("code").equals(0)) {
            return response.get("data").toString().getBytes();
        }

        String data = response.get("data").toString();
        Map<String, Object> map = fromJson(data, Map.class);
        return Base64.getDecoder().decode(map.get("content").toString());
    }

    public <T> T callEngineRpc(String engineId, Class<T> returnClz, String className, String method, Object... args) throws Throwable {
        String callId = UUID.randomUUID().toString().replace("-", "");
        ServiceCaller serviceCaller = ServiceCaller.create(callId).className(className).method(method);
        Optional.ofNullable(engineId).ifPresent(id -> serviceCaller.subscribeIds("processId_" + id));
        Optional.ofNullable(args).ifPresent(serviceCaller::args);
        Optional.ofNullable(returnClz).ifPresent(clz -> serviceCaller.setReturnClass(clz.getName()));

        long beginTime = System.currentTimeMillis();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<T> result = new AtomicReference<>(null);
        AtomicReference<Throwable> error = new AtomicReference<>(null);
        EngineMessageExecutionService engineMessageExecutionService = InstanceFactory.instance(EngineMessageExecutionService.class, true);
        if (null == engineMessageExecutionService) {
            throw new RuntimeException("not found engine execution service instance");
        }
        engineMessageExecutionService.call(serviceCaller, (data, ex) -> {
            result.set((T) data);
            error.set(ex);
            latch.countDown();
        });
        if (!latch.await(30, TimeUnit.SECONDS)) {
            throw new TimeoutException("call " + className + "." + method + " over " + (System.currentTimeMillis() - beginTime) + "ms");
        }

        if (null == error.get()) {
            return result.get();
        }
        throw error.get();
    }

    @Override
    public void downloadEngineRpc(HttpServletResponse response, ThrowableConsumer<Object, Throwable> errorConsumer, String engineId, String className, String method, Object... args) throws Throwable {
        io.tapdata.modules.api.net.data.FileMeta fileMeta = callEngineRpc(engineId, io.tapdata.modules.api.net.data.FileMeta.class, className, method, args);

        if (fileMeta.isTransferFile()) {
            RemoteCallerUtil.responseForFileMeta(fileMeta, response, log);
            return;
        }

        errorConsumer.accept(fileMeta);
    }

    public ResponseEntity<InputStreamResource> analyzeTask(HttpServletRequest request, HttpServletResponse response, String taskId, UserDetail user) throws IOException {
        String tarFileName = "analyze-" + taskId + "-" + System.currentTimeMillis() + ".tar";
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        TarArchiveOutputStream taos = new TarArchiveOutputStream(baos);

        Map<String, byte[]> contents = new HashMap<>();

        TaskDto taskDto = findByTaskId(new ObjectId(taskId), AGENT_ID);
        String agentId = taskDto.getAgentId();

        // 导出任务信息与表结构信息
        String taskFileName = "task.json.gz";
        try {
            List<String> taskIds = new ArrayList<>();
            taskIds.add(taskId);
            String taskJson = exportTask(taskIds, user);
            byte[] gzipFile = GZIPUtil.gzip(taskJson.getBytes(StandardCharsets.UTF_8));
            contents.put(taskFileName, gzipFile);
        } catch (Exception e) {
            contents.put(taskFileName, e.toString().getBytes(StandardCharsets.UTF_8));
        }

        // 导出任务运行历史记录
        String runId = null;
        String taskRecordFileName = "task_records.txt";
        try {
            Page<TaskRecordListVo> recordsPage = taskRecordService.queryRecords(new TaskRecordDto(taskId, 1, 100));
            List<TaskRecordListVo> records = recordsPage.getItems();
            if (recordsPage.getTotal() > 0) {
                runId = records.get(0).getTaskRecordId();
            }
            contents.put(taskRecordFileName, toJson(records).toString().getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            contents.put(taskRecordFileName, e.toString().getBytes(StandardCharsets.UTF_8));
        }


        // 导出任务日志信息
        String logFileName = "log.txt";
        try {
            MonitoringLogQueryParam queryParam = new MonitoringLogQueryParam();
            queryParam.setTaskId(taskId);
            queryParam.setPageSize(100000L);
            queryParam.setPage(1L);
            if (runId != null) {
                queryParam.setTaskRecordId(runId);
                queryParam.setOrder("desc");
                queryParam.setLevels(Lists.of("ERROR", "WARN", "INFO", "DEBUG"));
                queryParam.setStart(0L);
                queryParam.setEnd(System.currentTimeMillis());
                try {
                    Page<MonitoringLogsDto> logsDtoPage = monitoringLogsService.query(queryParam);
                    contents.put(logFileName, JsonUtil.toJsonUseJackson(logsDtoPage).getBytes(StandardCharsets.UTF_8));
                } catch (Exception e) {
                    contents.put(logFileName, e.toString().getBytes(StandardCharsets.UTF_8));
                }
            } else {
                contents.put(logFileName, "[]".getBytes(StandardCharsets.UTF_8));
            }
        } catch (Exception e) {
            contents.put(logFileName, e.toString().getBytes(StandardCharsets.UTF_8));
        }

        // 导出任务指标信息
        String metricFileName = "metric.txt";
        try {
            String metricContent = "{\n" +
                    "  \"verifyTotals\": {\n" +
                    "    \"uri\": \"/api/task/auto-inspect-totals\",\n" +
                    "    \"param\": {\n" +
                    "      \"id\": \"" + taskId + "\"\n" +
                    "    }\n" +
                    "  },\n" +
                    "  \"alarmData\": {\n" +
                    "    \"uri\": \"/api/alarm/list_task\",\n" +
                    "    \"param\": {\n" +
                    "      \"taskId\": \"" + taskId + "\"\n" +
                    "    }\n" +
                    "  },\n" +
                    "  \"logTotals\": {\n" +
                    "    \"uri\": \"/api/MonitoringLogs/count\",\n" +
                    "    \"param\": {\n" +
                    "      \"taskId\": \"" + taskId + "\",\n" +
                    "      \"taskRecordId\": \"" + runId + "\"\n" +
                    "    }\n" +
                    "  },\n" +
                    "  \"totalData\": {\n" +
                    "    \"uri\": \"/api/measurement/query/v2\",\n" +
                    "    \"param\": {\n" +
                    "      \"startAt\": " + (System.currentTimeMillis() - 6 * 86400 * 1000) + ",\n" +
                    "      \"endAt\": " + System.currentTimeMillis() + ",\n" +
                    "      \"samples\": {\n" +
                    "        \"data\": {\n" +
                    "          \"tags\": {\n" +
                    "            \"type\": \"task\",\n" +
                    "            \"taskId\": \"" + taskId + "\",\n" +
                    "            \"taskRecordId\": \"" + runId + "\"\n" +
                    "          },\n" +
                    "          \"endAt\": " + System.currentTimeMillis() + ",\n" +
                    "          \"fields\": [\n" +
                    "            \"inputInsertTotal\",\n" +
                    "            \"inputUpdateTotal\",\n" +
                    "            \"inputDeleteTotal\",\n" +
                    "            \"inputDdlTotal\",\n" +
                    "            \"inputOthersTotal\",\n" +
                    "            \"outputInsertTotal\",\n" +
                    "            \"outputUpdateTotal\",\n" +
                    "            \"outputDeleteTotal\",\n" +
                    "            \"outputDdlTotal\",\n" +
                    "            \"outputOthersTotal\",\n" +
                    "            \"tableTotal\",\n" +
                    "            \"createTableTotal\",\n" +
                    "            \"snapshotTableTotal\",\n" +
                    "            \"initialCompleteTime\",\n" +
                    "            \"sourceConnection\",\n" +
                    "            \"targetConnection\",\n" +
                    "            \"snapshotDoneAt\",\n" +
                    "            \"snapshotRowTotal\",\n" +
                    "            \"snapshotInsertRowTotal\",\n" +
                    "            \"outputQps\",\n" +
                    "            \"currentSnapshotTableRowTotal\",\n" +
                    "            \"currentSnapshotTableInsertRowTotal\",\n" +
                    "            \"replicateLag\",\n" +
                    "            \"snapshotStartAt\",\n" +
                    "            \"currentEventTimestamp\",\n" +
                    "            \"snapshotDoneCost\",\n" +
                    "            \"outputQpsMax\",\n" +
                    "            \"outputQpsAvg\"\n" +
                    "          ],\n" +
                    "          \"type\": \"instant\"\n" +
                    "        }\n" +
                    "      }\n" +
                    "    }\n" +
                    "  },\n" +
                    "  \"barChartData\": {\n" +
                    "    \"uri\": \"/api/measurement/query/v2\",\n" +
                    "    \"param\": {\n" +
                    "      \"startAt\": " + (System.currentTimeMillis() - 6 * 86400 * 1000) + ",\n" +
                    "       \"endAt\": " + System.currentTimeMillis() + ",\n" +
                    "      \"samples\": {\n" +
                    "        \"data\": {\n" +
                    "          \"tags\": {\n" +
                    "            \"type\": \"task\",\n" +
                    "            \"taskId\": \"" + taskId + "\",\n" +
                    "            \"taskRecordId\": \"" + runId + "\"\n" +
                    "          },\n" +
                    "          \"fields\": [\n" +
                    "            \"inputInsertTotal\",\n" +
                    "            \"inputUpdateTotal\",\n" +
                    "            \"inputDeleteTotal\",\n" +
                    "            \"inputDdlTotal\",\n" +
                    "            \"inputOthersTotal\",\n" +
                    "            \"outputInsertTotal\",\n" +
                    "            \"outputUpdateTotal\",\n" +
                    "            \"outputDeleteTotal\",\n" +
                    "            \"outputDdlTotal\",\n" +
                    "            \"outputOthersTotal\"\n" +
                    "          ],\n" +
                    "          \"type\": \"difference\"\n" +
                    "        }\n" +
                    "      }\n" +
                    "    }\n" +
                    "  },\n" +
                    "  \"lineChartData\": {\n" +
                    "    \"uri\": \"/api/measurement/query/v2\",\n" +
                    "    \"param\": {\n" +
                    "      \"startAt\": " + (System.currentTimeMillis() - 6 * 86400 * 1000) + ",\n" +
                    "       \"endAt\": " + System.currentTimeMillis() + ",\n" +
                    "      \"samples\": {\n" +
                    "        \"data\": {\n" +
                    "          \"tags\": {\n" +
                    "            \"type\": \"task\",\n" +
                    "            \"taskId\": \"" + taskId + "\",\n" +
                    "            \"taskRecordId\": \"" + runId + "\"\n" +
                    "          },\n" +
                    "          \"fields\": [\n" +
                    "            \"inputQps\",\n" +
                    "            \"outputQps\",\n" +
                    "            \"timeCostAvg\",\n" +
                    "            \"replicateLag\",\n" +
                    "            \"inputSizeQps\",\n" +
                    "            \"outputSizeQps\",\n" +
                    "            \"qpsType\"\n" +
                    "          ],\n" +
                    "          \"type\": \"continuous\"\n" +
                    "        }\n" +
                    "      }\n" +
                    "    }\n" +
                    "  },\n" +
                    "  \"dagData\": {\n" +
                    "    \"uri\": \"/api/measurement/query/v2\",\n" +
                    "    \"param\": {\n" +
                    "      \"startAt\": " + (System.currentTimeMillis() - 6 * 86400 * 1000) + ",\n" +
                    "       \"endAt\": " + System.currentTimeMillis() + ",\n" +
                    "      \"samples\": {\n" +
                    "        \"data\": {\n" +
                    "          \"tags\": {\n" +
                    "            \"type\": \"node\",\n" +
                    "            \"taskId\": \"" + taskId + "\",\n" +
                    "            \"taskRecordId\": \"" + runId + "\"\n" +
                    "          },\n" +
                    "          \"fields\": [\n" +
                    "            \"inputInsertTotal\",\n" +
                    "            \"inputUpdateTotal\",\n" +
                    "            \"inputDeleteTotal\",\n" +
                    "            \"inputDdlTotal\",\n" +
                    "            \"inputOthersTotal\",\n" +
                    "            \"outputInsertTotal\",\n" +
                    "            \"outputUpdateTotal\",\n" +
                    "            \"outputDeleteTotal\",\n" +
                    "            \"outputDdlTotal\",\n" +
                    "            \"outputOthersTotal\",\n" +
                    "            \"qps\",\n" +
                    "            \"timeCostAvg\",\n" +
                    "            \"currentEventTimestamp\",\n" +
                    "            \"tcpPing\",\n" +
                    "            \"connectPing\",\n" +
                    "            \"inputTotal\",\n" +
                    "            \"outputTotal\",\n" +
                    "            \"inputQps\",\n" +
                    "            \"outputQps\",\n" +
                    "            \"snapshotRowTotal\",\n" +
                    "            \"snapshotInsertRowTotal\",\n" +
                    "            \"snapshotTableTotal\",\n" +
                    "            \"tableTotal\",\n" +
                    "            \"snapshotSourceReadTimeCostAvg\",\n" +
                    "            \"incrementalSourceReadTimeCostAvg\",\n" +
                    "            \"targetWriteTimeCostAvg\",\n" +
                    "            \"snapshotStartAt\",\n" +
                    "            \"snapshotDoneAt\",\n" +
                    "            \"replicateLag\"\n" +
                    "          ],\n" +
                    "          \"type\": \"instant\"\n" +
                    "        }\n" +
                    "      }\n" +
                    "    }\n" +
                    "  },\n" +
                    "  \"agentData\": {\n" +
                    "    \"uri\": \"/api/measurement/query/v2\",\n" +
                    "    \"param\": {\n" +
                    "     \"startAt\": " + (System.currentTimeMillis() - 6 * 86400 * 1000) + ",\n" +
                    "       \"endAt\": " + System.currentTimeMillis() + ",\n" +
                    "      \"samples\": {\n" +
                    "        \"data\": {\n" +
                    "          \"tags\": {\n" +
                    "            \"type\": \"engine\",\n" +
                    "            \"engineId\": \"" + agentId + "\"\n" +
                    "          },\n" +
                    "         \"endAt\": " + System.currentTimeMillis() + ",\n" +
                    "          \"fields\": [\n" +
                    "            \"memoryRate\",\n" +
                    "            \"cpuUsage\",\n" +
                    "            \"gcRate\"\n" +
                    "          ],\n" +
                    "          \"type\": \"instant\"\n" +
                    "        }\n" +
                    "      }\n" +
                    "    }\n" +
                    "  },\n" +
                    "  \"taskRecord\": {\n" +
                    "    \"uri\": \"/api/task/records\",\n" +
                    "    \"param\": {\n" +
                    "      \"taskId\": \"" + taskId + "\",\n" +
                    "      \"size\": 200,\n" +
                    "      \"page\": 1\n" +
                    "    }\n" +
                    "  }\n" +
                    "}";
            BatchRequestDto batchRequestDto = fromJson(metricContent, BatchRequestDto.class);
            Map<String, Object> data = batchService.batch(batchRequestDto, request.getLocale());
            contents.put(metricFileName, toJson(data).toString().getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            contents.put(metricFileName, e.toString().getBytes(StandardCharsets.UTF_8));
        }

        // 导出引擎的 cpu 火焰图
        String cpuFlameGraphFileName = "engine_cpu.html";
        try {
            byte[] cpuFlameGraph = callEngineRpc(agentId, "FlameGraphService", "cpu", new Object[]{});
            contents.put(cpuFlameGraphFileName, cpuFlameGraph);
        } catch (Exception e) {
            contents.put(cpuFlameGraphFileName, e.toString().getBytes(StandardCharsets.UTF_8));
        }

        // 寻找 async-profiler 路径, 可能在当前路径, 也可能在父路径
        String asyncProfilerPath = "./async-profiler";
        if (!new File(asyncProfilerPath).exists()) {
            asyncProfilerPath = "../async-profiler";
        }

        // 导出管理端的 cpu 火焰图
        String tmCpuFlameGraphFileName = "tm_cpu.html";
        try {
            FileUtils.deleteQuietly(new File("tm_cpu.html"));
            String name = ManagementFactory.getRuntimeMXBean().getName();
            // 提取 PID
            String pid = name.split("@")[0];
            // 1. 执行命令:
            String command = asyncProfilerPath + "/bin/asprof -e cpu -d " + 15 + " -f ./tm_cpu.html " + pid;
            Process process = Runtime.getRuntime().exec(command);

            byte[] content = null;
            process.waitFor(20, TimeUnit.SECONDS);
            content = FileUtils.readFileToByteArray(new File("tm_cpu.html"));
            contents.put(tmCpuFlameGraphFileName, content);
        } catch (Exception e) {
            contents.put(tmCpuFlameGraphFileName, e.toString().getBytes(StandardCharsets.UTF_8));
        }

        // 导出引擎的 内存分配 火焰图
        String memoryFlameGraphFileName = "engine_memory.html";
        try {
            byte[] memoryFlameGraph = callEngineRpc(agentId, "FlameGraphService", "memory", new Object[]{});
            contents.put(memoryFlameGraphFileName, memoryFlameGraph);
        } catch (Exception e) {
            contents.put(memoryFlameGraphFileName, e.toString().getBytes(StandardCharsets.UTF_8));
        }

        // 导出管理端的 内存分配 火焰图
        String tmMemoryFlameGraphFileName = "tm_memory.html";
        try {
            FileUtils.deleteQuietly(new File("tm_memory.html"));
            String name = ManagementFactory.getRuntimeMXBean().getName();
            // 提取 PID
            String pid = name.split("@")[0];
            // 1. 执行命令:
            String command = asyncProfilerPath + "/bin/asprof -e alloc -d " + 15 + " -f ./tm_memory.html " + pid;
            Process process = Runtime.getRuntime().exec(command);

            byte[] content = null;
            process.waitFor(20, TimeUnit.SECONDS);
            content = FileUtils.readFileToByteArray(new File("tm_memory.html"));
            contents.put(tmMemoryFlameGraphFileName, content);
        } catch (Exception e) {
            contents.put(tmMemoryFlameGraphFileName, e.toString().getBytes(StandardCharsets.UTF_8));
        }

        // 导出引擎的 jstack 信息
        String threadFileName = "engine_jstack.txt";
        try {
            byte[] threadDump = callEngineRpc(agentId, "FlameGraphService", "jstack", new Object[]{});
            contents.put(threadFileName, threadDump);
        } catch (Exception e) {
            contents.put(threadFileName, e.toString().getBytes(StandardCharsets.UTF_8));
        }

        // 导出管理端的 jstack 信息
        String tmThreadFileName = "tm_jstack.txt";
        try {
            ThreadMXBean threadMXBean = ManagementFactory.getThreadMXBean();
            boolean lockedMonitors = false;
            boolean lockedSynchronizers = false;
            ThreadInfo[] threadInfos = threadMXBean.dumpAllThreads(lockedMonitors, lockedSynchronizers);
            String threadDump = "";
            for (ThreadInfo threadInfo : threadInfos) {
                threadDump += threadInfo.toString();
                threadDump += "\n";
            }
            contents.put(tmThreadFileName, threadDump.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            contents.put(tmThreadFileName, e.toString().getBytes(StandardCharsets.UTF_8));
        }

        // 导出引擎的一些内存信息
        String engineMemoryFileName = "engine_memory.txt";
        try {
            byte[] engineMemory = callEngineRpc(agentId, "MemoryService", "memory", new Object[]{});
            contents.put(engineMemoryFileName, engineMemory);
        } catch (Exception e) {
            contents.put(engineMemoryFileName, e.toString().getBytes(StandardCharsets.UTF_8));
        }

        // 导出管理端的一些内存信息
        String tmMemoryFileName = "tm_memory.txt";
        try {
            byte[] tmMemory = PDKIntegration.outputMemoryFetchers(null, null, "Detail").getBytes(StandardCharsets.UTF_8);
            contents.put(tmMemoryFileName, tmMemory);
        } catch (Exception e) {
            contents.put(tmMemoryFileName, e.toString().getBytes(StandardCharsets.UTF_8));
        }

        addContentToTar(taos, contents);

        InputStream inputStream = new ByteArrayInputStream(baos.toByteArray());
        InputStreamResource resource = new  InputStreamResource(inputStream);
        HttpHeaders headers = new HttpHeaders();
        headers.add(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=" + tarFileName);
        headers.add(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_OCTET_STREAM_VALUE);

        return ResponseEntity.ok()
                .headers(headers)
                .body(resource);
    }


    public void batchLoadTask(HttpServletResponse response, List<String> taskIds, UserDetail user) {
        List<TaskUpAndLoadDto> jsonList = new ArrayList<>();
        List<TaskDto> tasks = findAllTasksByIds(taskIds);
        Map<String, TaskDto> taskDtoMap = tasks.stream().collect(Collectors.toMap(t -> t.getId().toHexString(), Function.identity(), (e1, e2) -> e1));
        String json = exportTask(taskIds, user);

        AtomicReference<String> fileName = new AtomicReference<>("");
        String yyyymmdd = DateUtil.today().replace("-", "");
        FunctionUtils.isTureOrFalse(taskIds.size() > 1).trueOrFalseHandle(
                () -> fileName.set("task_batch" + "-" + yyyymmdd),
                () -> fileName.set(taskDtoMap.get(taskIds.get(0)).getName() + "-" + yyyymmdd)
        );
        fileService1.viewImg1(json, response, fileName.get() + ".json.gz");
    }

    @Override
    public void importRmProject(MultipartFile multipartFile, UserDetail user, com.tapdata.tm.commons.task.dto.ImportModeEnum importMode, List<String> tags, String source, String sink) throws IOException {
        ParseParam param = new ParseParam()
                .withMultipartFile(multipartFile)
                .withSink(sink)
                .withSource(source)
                .withUser(user);
        ParseRelMig<TaskDto> redirect = (ParseRelMig<TaskDto>)ParseRelMig.redirect(param);
        List<TaskDto> tpTasks = redirect.parse();
        batchImport(tpTasks, user, importMode, tags, new HashMap<>(), new HashMap<>(), new HashMap<>(),
                Collections.emptyList());
        checkJsProcessorTestRun(user, tpTasks);
    }

    public void checkJsProcessorTestRun(UserDetail user, List<TaskDto> tpTasks) {
        for (TaskDto task: tpTasks) {
            DAG dag = task.getDag();
            List<Node> nodes = dag.getNodes();
            for (Node node : nodes) {
                // A js_processor kept as UnknownNode (properties this version cannot read) cannot be test run.
                if (!"js_processor".equals(node.getType()) || !(node instanceof ScriptProcessNode)) {
                    continue;
                }
                TestRunDto testRunDto = new TestRunDto();
                testRunDto.setTaskId(task.getId().toHexString());
                testRunDto.setRows(1);
                testRunDto.setJsNodeId(node.getId());
                testRunDto.setScript(((ScriptProcessNode)node).getScript());
                testRunDto.setVersion(3L);
                testRunDto.setTableName(node.getName());
                taskNodeService.testRunJsNodeRPC(testRunDto, user, 1);
            }
        }
    }

    /**
     * 优化的批量导入任务方法，支持基于名称的冲突检测和三种导入模式
     *
     * @param multipartFile 导入文件
     * @param user 用户信息
     * @param cover 是否覆盖（保持向后兼容）
     * @param importMode 导入模式
     * @param tags 标签列表
     */
    public void batchUpTask(MultipartFile multipartFile, UserDetail user, boolean cover, ImportModeEnum importMode, List<String> tags) {
        byte[] bytes;
        List<TaskUpAndLoadDto> taskUpAndLoadDtos;

        if (!Objects.requireNonNull(multipartFile.getOriginalFilename()).endsWith("json.gz")) {
            //不支持其他的格式文件
            throw new BizException(TASK_IMPORT_FORMAT_ERROR);
        }

        try {
            bytes = GZIPUtil.unGzip(multipartFile.getBytes());

            String json = new String(bytes, StandardCharsets.UTF_8);

            taskUpAndLoadDtos = JsonUtil.parseJsonUseJackson(json, new TypeReference<List<TaskUpAndLoadDto>>() {
            });
        } catch (Exception e) {
            //e.printStackTrace();
            //不支持其他的格式文件
            throw new BizException(TASK_IMPORT_FORMAT_ERROR);
        }

        if (taskUpAndLoadDtos == null) {
            //不支持其他的格式文件
            throw new BizException(TASK_IMPORT_FORMAT_ERROR);
        }

        List<MetadataInstancesDto> metadataInstancess = new ArrayList<>();
        List<TaskDto> tasks = new ArrayList<>();
        List<DataSourceConnectionDto> connections = new ArrayList<>();
        Set<ObjectId> connectionIds = new HashSet<>();
        List<CustomNodeDto> customNodeDtos = new ArrayList<>();
        for (TaskUpAndLoadDto taskUpAndLoadDto : taskUpAndLoadDtos) {
            try {
                String dtoJson = taskUpAndLoadDto.getJson();
                if (StringUtils.isBlank(taskUpAndLoadDto.getJson())) {
                    continue;
                }
                if (METADATA_INSTANCES.equals(taskUpAndLoadDto.getCollectionName())) {
                    metadataInstancess.add(JsonUtil.parseJsonUseJackson(dtoJson, MetadataInstancesDto.class));
                } else if ("Task".equals(taskUpAndLoadDto.getCollectionName())) {
                    tasks.add(JsonUtil.parseJsonUseJackson(dtoJson, TaskDto.class));
                } else if ("Connections".equals(taskUpAndLoadDto.getCollectionName())) {
                    DataSourceConnectionDto connectionDto = JsonUtil.parseJsonUseJackson(dtoJson, DataSourceConnectionDto.class);
                    if (connectionDto != null && !connectionIds.contains(connectionDto.getId())) {
                        connections.add(connectionDto);
                        if (connectionDto.getId() != null) {
                            connectionIds.add(connectionDto.getId());
                        }
                    }
                } else if ("CustomNodeTemps".equals(taskUpAndLoadDto.getCollectionName())) {
                    customNodeDtos.add(JsonUtil.parseJsonUseJackson(dtoJson, CustomNodeDto.class));
                }
            } catch (Exception e) {
                log.error("error", e);
            }
        }
        batchUpChecker.checkDataSourceConnection(connections, user);
        Map<String, CustomNodeDto> customNodeMap = new HashMap<>();
        Map<String, DataSourceConnectionDto> conMap = new HashMap<>();
        Map<String, MetadataInstancesDto> metaMap = new HashMap<>();
        try {
            agentGroupService.importAgentInfo(tasks, user);
            customNodeMap = customNodeService.batchImport(customNodeDtos, user, importMode == ImportModeEnum.REPLACE);
            conMap = dataSourceService.batchImport(connections, user, importMode);
        } catch (Exception e) {
            if (e instanceof BizException) {
                throw (BizException) e;
            }
            log.error("metadataInstancesService.batchImport error", e);
        }

        try {
            Map<String, String> taskMap = new HashMap<>();
            Map<String, String> nodeMap = new HashMap<>();
            batchImport(tasks, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());
            metadataInstancesService.batchImport(metadataInstancess, user, conMap,taskMap,nodeMap);
        } catch (Exception e) {
            if (e instanceof BizException) {
                throw (BizException) e;
            }
            log.error("tasks.batchImport error", e);
        }
    }

    /**
     * 优化的批量导入方法，支持基于名称的匹配和三种导入模式
     *
     * @param taskDtos 任务列表
     * @param user 用户信息
     * @param importMode 导入模式
     * @param tags 标签列表
     * @param conMap 连接映射
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> batchImport(List<TaskDto> taskDtos, UserDetail user, ImportModeEnum importMode, List<String> tags,
                           Map<String, DataSourceConnectionDto> conMap, Map<String, String> taskMap,
                           Map<String, String> nodeMap, List<String> resetTaskList) {
        Map<String, Object> importResult = new HashMap<>();
        List<Tag> tagList = new ArrayList<>();
        if (CollectionUtils.isNotEmpty(tags)) {
            Criteria criteriaTags = Criteria.where("_id").in(tags);
            Query query = new Query(criteriaTags);
            query.fields().include("_id", "value");
            List<MetadataDefinitionDto> allDto = metadataDefinitionService.findAllDto(query, user);
            if (CollectionUtils.isNotEmpty(allDto)) {
                tagList = allDto.stream().map(m -> new Tag(m.getId().toHexString(), m.getValue())).collect(Collectors.toList());
            }
        }
        Map<String,String> externalStorageMap = new HashMap<>();
        for (TaskDto taskDto : taskDtos) {
           try{
               taskDto.setTaskRecordId(new ObjectId().toHexString());
               // 所有导入路径（patch 与整条覆盖）都先映射接收人；映射不到的只记警告，不中断本批
               List<String> alarmWarnings = new ArrayList<>(prepareImportedAlarmReceivers(taskDto));
               alarmWarnings.addAll(restrictImportedAlarmReceivers(taskDto, user, importMode));
               if (CollectionUtils.isNotEmpty(alarmWarnings) && taskDto.getId() != null) {
                   log.warn("Imported task alarm receivers partially mapped, taskId={}, warnings={}", taskDto.getId(), alarmWarnings);
                   ((Map<String, List<String>>) importResult.computeIfAbsent(IMPORT_WARNINGS_KEY, k -> new HashMap<String, List<String>>()))
                           .put(taskDto.getId().toHexString(), alarmWarnings);
               }

               // 目标环境该任务已被删除时，删除本身就是一种变更：必须导入并把记录从删除态拉回来，
               // 否则误删的任务再导入也恢复不了。其余运行状态差异（如 stop → running）仍按无变化处理。
               // 只对「按 _id 覆盖」的模式恢复；导入副本 / 冲突即取消两种模式的语义不是恢复，保持原样。
               boolean restoreDeleted = RESTORE_DELETED_IMPORT_MODES.contains(importMode)
                       && isDeletedTask(taskDto.getId(), user);

               if(ImportModeEnum.GROUP_IMPORT.equals(importMode)
                       && checkTaskConfig(taskDto, user, importMode, resetTaskList,externalStorageMap, restoreDeleted)){
                   patchImportedAlarm(taskDto, user);
                   importResult.put(taskDto.getId().toHexString(),0L);
                   continue;
               }

               if (restoreDeleted) {
                   // 先清掉删除标记，后面的查重才能命中这条记录，按「已存在 → 覆盖更新」正常走完
                   reviveDeletedTask(taskDto.getId());
               }

               // 根据导入模式处理
               switch (importMode) {
                   case REPLACE,REUSE_EXISTING: {
                       // 按名称查找现有任务
                       Query nameQuery = new Query(Criteria.where("name").is(taskDto.getName()).and(IS_DELETED).ne(true));
                       nameQuery.fields().include("_id", USER_ID, "name");
                       TaskDto existingTaskByName = findOne(nameQuery, user);
                       handleReplaceMode(taskDto, existingTaskByName, user, tagList, conMap, nodeMap, taskMap, importResult);
                       break;
                   }
                   case GROUP_IMPORT: {
                       // 按 _id 查找现有任务
                       TaskDto existingTaskById = null;
                       if (taskDto.getId() != null) {
                           Query idQuery = new Query(Criteria.where("_id").is(taskDto.getId()).and(IS_DELETED).ne(true));
                           idQuery.fields().include("_id", USER_ID, "name");
                           existingTaskById = findOne(idQuery, user);
                       }
                       handleGroupImportTaskMode(taskDto, existingTaskById, user, tagList, nodeMap, taskMap, importResult);
                       break;
                   }
                   case IMPORT_AS_COPY:
                       handleImportAsCopyMode(taskDto, user, tagList, conMap,nodeMap,taskMap);
                       break;
                   case CANCEL_IMPORT: {
                       Query nameQuery = new Query(Criteria.where("name").is(taskDto.getName()).and(IS_DELETED).ne(true));
                       nameQuery.fields().include("_id", USER_ID, "name");
                       TaskDto existingTaskByName = findOne(nameQuery, user);
                       if(null != existingTaskByName){
                           throw new BizException("Task.RepeatName");
                       }else{
                           if(checkConnectionIdDuplicate(taskDto, conMap)){
                               throw new BizException("Datasource.RepeatName");
                           }else{
                               handleImportAsCopyMode(taskDto, user, tagList, conMap,nodeMap,taskMap);
                           }
                       }
                       break;
                   }
                   default:
                       // 默认使用复制导入
                       handleImportAsCopyMode(taskDto, user, tagList, conMap,nodeMap,taskMap);
                       break;
               }
           }catch (Exception e) {
               if(null != taskDto.getId()){
                   importResult.put(taskDto.getId().toHexString(), ExceptionUtils.getStackTrace(e));
               }
               // TAP-11891: 所有导入模式统一 fail-fast，单任务失败立即抛出、中断本批后续任务，
               // 避免 group_import 静默吞错导致部分导入却整体报成功
               throw e;
           }
        }
        return importResult;
    }

    /** 按 _id 覆盖目标记录的导入模式——只有这些模式下「目标已删除」才意味着要恢复它 */
    private static final Set<ImportModeEnum> RESTORE_DELETED_IMPORT_MODES = EnumSet.of(
            ImportModeEnum.GROUP_IMPORT, ImportModeEnum.REPLACE, ImportModeEnum.REUSE_EXISTING);

    /**
     * 目标环境该任务是否处于删除态：is_deleted 已置位，或仍停在 deleting / delete_failed。
     * 两种状态下任务都已从列表消失（列表按 status $nin [deleting, delete_failed] 过滤），
     * 对导入而言都必须算作「有变更、需要恢复」。
     */
    protected boolean isDeletedTask(ObjectId taskId, UserDetail user) {
        if (taskId == null) {
            return false;
        }
        return CollectionUtils.isNotEmpty(
                findAll(TaskDeletionState.deletedQuery(Collections.singletonList(taskId)), user));
    }

    /**
     * 把一条处于删除态的任务记录拉回可用状态。
     *
     * <p>只能走原生 update：{@code is_deleted} 与 {@code deleteName} 不在 TaskDto 上，
     * {@code buildUpdateSet} 覆盖不到；{@code status} 又被 {@link com.tapdata.tm.task.repository.TaskRepository}
     * 的 buildUpdateSet / filterStatus 显式拦掉。
     */
    protected void reviveDeletedTask(ObjectId taskId) {
        Update update = new Update()
                .set(IS_DELETED, false)
                .set(STATUS, TaskDto.STATUS_EDIT)
                .unset("deleteName");
        repository.getMongoOperations().updateFirst(
                new Query(Criteria.where("_id").is(taskId)), update, TaskEntity.class);
        log.info("Restore deleted task on import, task id = {}", taskId);
    }

    /**
     * 校验任务配置是否一致
     * 如果配置一致则返回 true，不需要停止任务
     * 如果配置不一致则需要停止任务，返回 false
     *
     * @param taskDto        导入的任务
     * @param user           用户信息
     * @param importMode     导入模式
     * @param resetTaskList  需要重置的任务列表
     * @param restoreDeleted 目标环境该任务已处于删除态，本次导入是一次恢复
     * @return true 表示配置一致，false 表示配置不一致
     */
    protected boolean checkTaskConfig(TaskDto taskDto, UserDetail user, ImportModeEnum importMode, List<String> resetTaskList,Map<String,String> externalStorageMap, boolean restoreDeleted){
        boolean enableStatusPreserve = importMode == ImportModeEnum.GROUP_IMPORT && resetTaskList != null;
        // 恢复被删除的任务时必须重置状态：既不能因为「配置一致」跳过导入，
        // 也不能把 deleting / delete_failed 抄回导入的任务上（抄回去列表里依然看不到）
        boolean shouldReset = restoreDeleted
                || (enableStatusPreserve
                && taskDto.getId() != null
                && resetTaskList.contains(taskDto.getId().toHexString()));

        // GROUP_IMPORT 按 _id 查，其他模式按 name 查
        Query existingQuery;
        if (importMode == ImportModeEnum.GROUP_IMPORT && taskDto.getId() != null) {
            existingQuery = new Query(Criteria.where("_id").is(taskDto.getId()).and(IS_DELETED).ne(true));
        } else {
            existingQuery = new Query(Criteria.where("name").is(taskDto.getName()).and(IS_DELETED).ne(true));
        }
        existingQuery.fields().exclude("user_id","create_user","pingTime","taskRecordId","last_updated");

        // 使用工具类比较任务配置是否一致
        DAG dag = taskDto.getDag();
        if (dag != null && CollectionUtils.isNotEmpty(dag.getNodes())) {
            dag.setOwnerId(null);
            dag.getNodes().forEach(node -> {
                if(StringUtils.isNotBlank(node.getExternalStorageId())){
                    if(externalStorageMap.containsKey(node.getExternalStorageId())){
                        node.setExternalStorageId(externalStorageMap.get(node.getExternalStorageId()));
                    }else{
                        String externalStorageId = getExternalStorageId(node.getExternalStorageId(), node.getExternalStorageName());
                        node.setExternalStorageId(externalStorageId);
                        externalStorageMap.put(node.getExternalStorageId(), externalStorageId);
                    }
                    node.setExternalStorageName(null);
                }
            });
        }
        TaskDto existingTask = findOne(existingQuery, user);
        if (existingTask == null) {
            return false;
        }

        boolean configEqual = TaskConfigCompareUtil.isConfigEqual(taskDto, existingTask);

        if (configEqual && !shouldReset) {
            // 配置一致，保留现有任务状态，不需要停止任务
            log.info("Task config is equal, no need to stop task. Task name: {}", taskDto.getName());
            return true;
        }

        if (importMode == ImportModeEnum.GROUP_IMPORT && TaskDto.STATUS_RUNNING.equals(existingTask.getStatus())) {
            try {
                pause(existingTask.getId(), user, false);
            } catch (Exception e) {
                log.warn("stop task exception, task id = {}, e = {}", existingTask.getId(), e);
            }
            long timeoutInMillis = 60 * 1000;
            long startTime = System.currentTimeMillis();
            while (!TaskDto.STATUS_STOP.equals(existingTask.getStatus())) {
                if (System.currentTimeMillis() - startTime > timeoutInMillis) {
                    log.error("Task stop timeout after {} ms, task id = {}", timeoutInMillis, existingTask.getId());
                    pause(existingTask.getId(), user, true);
                    break;
                }
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException e) {
                    log.warn("stop task exception, task id = {}", existingTask.getId());
                    Thread.currentThread().interrupt();
                    break;
                }
                existingTask = findOne(existingQuery, user);
            }
        }

        if(!configEqual){
            log.info("Task config is not equal, need to stop task. Task name: {}, different fields: {}",
                    taskDto.getName(), TaskConfigCompareUtil.getDifferentFields(taskDto, existingTask));
        }

        if (enableStatusPreserve && !shouldReset) {
            taskDto.setStatus(existingTask.getStatus());
            taskDto.setSyncStatus(existingTask.getSyncStatus());
            taskDto.setIsEdit(existingTask.getIsEdit());
            taskDto.setTaskRecordId(existingTask.getTaskRecordId());
            taskDto.setAttrs(existingTask.getAttrs());
            taskDto.setListtags(existingTask.getListtags());
        } else {
            taskDto.setStatus(TaskDto.STATUS_EDIT);
            taskDto.setSyncStatus(SyncStatus.NORMAL);
            Map<String, Object> attrs = taskDto.getAttrs();
            if (attrs != null) {
                attrs.remove(EDGE_MILESTONES);
                attrs.remove(SYNC_PROGRESS);
                attrs.remove(HeartbeatWatchdog.CONFIG);
                attrs.remove(HeartbeatWatchdog.HEALTH);
                attrs.remove(HeartbeatWatchdog.RECOVERY);
            }
        }
        return false;
    }

    /**
     * GROUP_IMPORT 模式的任务导入处理：按 _id 查重，找到则覆盖更新，未找到则以原 _id 插入。
     * Connection._id 已在导入时保留，无需更新 connectionId 映射。
     */
    protected void handleGroupImportTaskMode(TaskDto taskDto, TaskDto existingTask, UserDetail user, List<Tag> tagList,
                                             Map<String, String> nodeMap, Map<String, String> taskMap,
                                             Map<String, Object> importResult) {
        if (existingTask != null) {
            // 已存在相同 _id，覆盖更新
            String taskId = taskDto.getId().toHexString();
            taskMap.put(taskId, taskId);

            if (CollectionUtils.isNotEmpty(tagList)) {
                taskDto.setListtags(tagList);
            }

            DAG dag = taskDto.getDag();
            if (dag != null) {
                Map<String, List<Message>> validate = dag.validate();
                if (validate != null && validate.size() != 0) {
                    updateById(taskDto, user);
                    return;
                }
            }
            if (taskDto.getStatus().equals(TaskDto.STATUS_EDIT)) {
                repository.getMongoOperations().updateFirst(
                        new Query(Criteria.where("_id").is(taskDto.getId())),
                        Update.update(STATUS, TaskDto.STATUS_EDIT),
                        TaskEntity.class
                );
            }
            TaskDto alarmBefore = findAlarmReceiversForAudit(taskDto.getId());
            UpdateResult updateResult = updateById(taskDto, user, true);
            writeImportedAlarmReceiverAudit(alarmBefore, taskDto, user);
            if (taskDto.getStatus().equals(TaskDto.STATUS_EDIT)) {
                stateMachineService.executeAboutTask(taskDto, DataFlowEvent.CONFIRM, user);
            }
            importResult.put(taskId, updateResult.getModifiedCount());
        } else {
            // 不存在，以原 _id 插入
            String taskId = taskDto.getId() != null ? taskDto.getId().toHexString() : null;
            if (taskId != null) {
                taskMap.put(taskId, taskId);
            }
            if (CollectionUtils.isNotEmpty(tagList)) {
                taskDto.setListtags(tagList);
            }

            resetCopiedCache(taskDto);
            TaskEntity taskEntity = repository.importEntity(convertToEntity(TaskEntity.class, taskDto), user);
            taskDto = convertToDto(taskEntity, TaskDto.class);

            DAG dag = taskDto.getDag();
            if (dag != null) {
                Map<String, List<Message>> validate = dag.validate();
                if (validate != null && validate.size() != 0) {
                    updateById(taskDto, user);
                    return;
                }
            }
            repository.getMongoOperations().updateFirst(
                new Query(Criteria.where("_id").is(taskDto.getId())),
                Update.update(STATUS, TaskDto.STATUS_EDIT),
                TaskEntity.class
            );
            taskDto.setStatus(TaskDto.STATUS_EDIT);
            confirmById(taskDto, user, true, true);
        }
    }

    /**
     * 处理替换模式
     */
    protected void handleReplaceMode(TaskDto taskDto, TaskDto existingTask, UserDetail user, List<Tag> tagList,
                                  Map<String, DataSourceConnectionDto> conMap,Map<String, String> nodeMap,
                                     Map<String, String> taskMap,Map<String, Object> importResult) {
        if (existingTask != null) {
            // 保留现有任务的ID，使用导入数据覆盖
            ObjectId existingId = existingTask.getId();
            taskMap.put(taskDto.getId().toHexString(),existingId.toHexString());
            taskDto.setId(existingId);

            // 更新连接ID映射
            updateConnectionIds(taskDto, conMap);

            if (CollectionUtils.isNotEmpty(tagList)) {
                taskDto.setListtags(tagList);
            }

            // 验证DAG并更新
            DAG dag = taskDto.getDag();
            if (dag != null) {
                Map<String, List<Message>> validate = dag.validate();
                if (validate != null && validate.size() != 0) {
                    updateById(taskDto, user);
                    return ;
                }
            }
            if(taskDto.getStatus().equals(TaskDto.STATUS_EDIT)){
                repository.getMongoOperations().updateFirst(
                        new Query(Criteria.where("_id").is(taskDto.getId())),
                        Update.update(STATUS, TaskDto.STATUS_EDIT),
                        TaskEntity.class
                );
            }
            TaskDto alarmBefore = findAlarmReceiversForAudit(existingId);
            UpdateResult updateResult = updateById(taskDto, user,true);
            writeImportedAlarmReceiverAudit(alarmBefore, taskDto, user);
            if(taskDto.getStatus().equals(TaskDto.STATUS_EDIT)){
                stateMachineService.executeAboutTask(taskDto, DataFlowEvent.CONFIRM, user);
            }
            importResult.put(existingId.toHexString(),updateResult.getModifiedCount());
        } else {
            // 不存在同名任务，直接导入
            handleImportAsCopyMode(taskDto, user, tagList, conMap,nodeMap,taskMap);
        }
    }

    /**
     * 处理复制模式
     */
    protected void handleImportAsCopyMode(TaskDto taskDto, UserDetail user, List<Tag> tagList,
                                       Map<String, DataSourceConnectionDto> conMap,Map<String, String> nodeMap,Map<String, String> taskMap) {
        Query idQuery = new Query(Criteria.where("_id").is(taskDto.getId()).and(IS_DELETED).ne(true));
        idQuery.fields().include("_id", USER_ID, "name");
        TaskDto existingTaskByID= findOne(idQuery);
        while (checkTaskNameNotError(taskDto.getName(), user, null)) {
            taskDto.setName(taskDto.getName() + "_import");
        }

        if(null != existingTaskByID){
            // 分配新ID
            ObjectId existingId = existingTaskByID.getId();
            ObjectId newId = new ObjectId();
            taskDto.setId(newId);
            taskMap.put(existingId.toHexString(), newId.toHexString());
            taskDto.getDag().getNodes().forEach(node -> {
                String newNodeId = UUID.randomUUID().toString();
                nodeMap.put(node.getId(), newNodeId);
                node.setId(newNodeId);
            });
            taskDto.getDag().getEdges().forEach(edge -> {
                edge.setSource(nodeMap.get(edge.getSource()));
                edge.setTarget(nodeMap.get(edge.getTarget()));
            });
            taskDto.getDag().getNodes().forEach(node -> {
                if (node instanceof MergeTableNode mergeTableNode) {
                    List<MergeTableProperties> mergeProperties = mergeTableNode.getMergeProperties();
                    if(CollectionUtils.isNotEmpty(mergeProperties)){
                        for(MergeTableProperties mergeProperty : mergeProperties){
                            MergeTablePropertiesUtil.recursiveGetLookupList(mergeProperty).forEach(mergeTableProperties -> {
                                if(nodeMap.containsKey(mergeTableProperties.getId())){
                                    mergeTableProperties.setId(nodeMap.get(mergeTableProperties.getId()));
                                }
                            });
                        }
                    }
                }
                if(node instanceof JoinProcessorNode joinProcessorNode){
                    if(nodeMap.containsKey(joinProcessorNode.getLeftNodeId())){
                        joinProcessorNode.setLeftNodeId(nodeMap.get(joinProcessorNode.getLeftNodeId()));
                    }
                    if(nodeMap.containsKey(joinProcessorNode.getRightNodeId())){
                        joinProcessorNode.setRightNodeId(nodeMap.get(joinProcessorNode.getRightNodeId()));
                    }
                }
            });
            Optional.ofNullable(taskDto.getAttrs()).ifPresent(attrs -> {
                if(attrs.containsKey("syncProgress") && attrs.get("syncProgress") instanceof Map){
                    Map<String, Object> sp = (Map<String, Object>) attrs.get("syncProgress");
                    Map<String, Object> newSp = new LinkedHashMap<>();
                    List<String> toRemove = new ArrayList<>();
                    for (Map.Entry<String, Object> entry : sp.entrySet()) {
                        String key = entry.getKey();
                        List<String> nodeIds = JsonUtil.parseJson(key, List.class);
                        String newKey = JsonUtil.toJsonUseJackson(
                                nodeIds.stream().map(nodeMap::get).collect(Collectors.toList())
                        );
                        if (!newKey.equals(key)) {
                            newSp.put(newKey, entry.getValue());
                            toRemove.add(key);
                        }
                    }
                    toRemove.forEach(sp::remove);
                    sp.putAll(newSp);
                }
            });
        }
        // 更新连接ID映射
        updateConnectionIds(taskDto, conMap);

        if (CollectionUtils.isNotEmpty(tagList)) {
            taskDto.setListtags(tagList);
        }

        // 导入为新任务
        resetCopiedCache(taskDto);
        TaskEntity taskEntity = repository.importEntity(convertToEntity(TaskEntity.class, taskDto), user);
        taskDto = convertToDto(taskEntity, TaskDto.class);

        // 验证DAG并确认
        DAG dag = taskDto.getDag();
        if (dag != null) {
            Map<String, List<Message>> validate = dag.validate();
            if (validate != null && validate.size() != 0) {
                updateById(taskDto, user);
                return ;
            }
        }

        repository.getMongoOperations().updateFirst(
            new Query(Criteria.where("_id").is(taskDto.getId())),
            Update.update(STATUS, TaskDto.STATUS_EDIT),
            TaskEntity.class
        );
        taskDto.setStatus(TaskDto.STATUS_EDIT);
        confirmById(taskDto, user, true, true);
    }

    /**
     * 更新任务中的连接ID映射
     */
    protected void updateConnectionIds(TaskDto taskDto, Map<String, DataSourceConnectionDto> conMap) {
        if (taskDto.getDag() != null && taskDto.getDag().getNodes() != null) {
            taskDto.getDag().getNodes().forEach(node -> {
                if (node instanceof DataParentNode dataParentNode) {
                    if (conMap.containsKey(dataParentNode.getConnectionId())) {
                        DataSourceConnectionDto dataSourceCon = conMap.get(dataParentNode.getConnectionId());
                        dataParentNode.setConnectionId(dataSourceCon.getId().toString());
                    }
                }
            });
        }
    }

    protected String getExternalStorageId(String externalStorageId,String externalStorageName) {
        long count = externalStorageService.count(Query.query(Criteria.where("_id").is(externalStorageId)));
        if(count == 0 && StringUtils.isNotBlank(externalStorageName)){
            count = externalStorageService.count(Query.query(Criteria.where("name").is(externalStorageName)));
            if(count > 0){
                ExternalStorageDto externalStorageDto = externalStorageService.findOne(Query.query(Criteria.where("name").is(externalStorageName)));
                return externalStorageDto.getId().toHexString();
            }
        }
        if(count == 0){
            Query defaultQuery = new Query(Criteria.where("defaultStorage").is(true));
            defaultQuery.fields().include("_id");
            ExternalStorageDto externalStorageDtos = externalStorageService.findOne(defaultQuery);
            return externalStorageDtos.getId().toHexString();
        }
        return externalStorageId;
    }

    protected boolean checkConnectionIdDuplicate(TaskDto taskDto, Map<String, DataSourceConnectionDto> conMap) {
        AtomicBoolean result = new AtomicBoolean(false);
        if (taskDto.getDag() != null && taskDto.getDag().getNodes() != null) {
            taskDto.getDag().getNodes().forEach(node -> {
                if (node instanceof DataParentNode dataParentNode) {
                    if(conMap.get(dataParentNode.getConnectionId()) == null){
                        result.set(true);
                    }
                }
            });
        }
        return result.get();
    }

    /**
     * 处理filter里面的or 请求，传话成Criteria
     *
     * @param where
     * @return
     */
    public Criteria parseOrToCriteria(Where where) {
        //处理关键字搜索
        Criteria nameCriteria = new Criteria();
        if (null != where.get("or")) {
            List<Criteria> criteriaList = new ArrayList<>();
            List<Map<String, Map<String, Object>>> orList = (List) where.remove("or");
            for (Map<String, Map<String, Object>> orMap : orList) {
                orMap.forEach((key, value) -> {
                    if (value.containsKey(REGEX)) {
                        Object queryStr = value.get(REGEX);
                        Criteria orCriteria = Criteria.where(key).regex(queryStr.toString());
                        criteriaList.add(orCriteria);
                    } else if (value.containsKey("$eq")) {
                        Object queryStr = value.get("$eq");
                        Criteria orCriteria = Criteria.where(key).is(queryStr);
                        criteriaList.add(orCriteria);
                    }
                });
            }
            nameCriteria = new Criteria().orOperator(criteriaList);
        }
        return nameCriteria;
    }

    private void collectAndClausesFromWhere(Where where, String key, List<Criteria> target) {
        Object rawAnd = where.remove(key);
        if (!(rawAnd instanceof List<?> clauses)) {
            return;
        }
        for (Object item : clauses) {
            if (item instanceof Criteria c) {
                if (c.getCriteriaObject() != null && !c.getCriteriaObject().isEmpty()) {
                    target.add(c);
                }
            } else if (item instanceof Map<?, ?> map && !map.isEmpty()) {
                Criteria c = null;
                for (Map.Entry<?, ?> entry : map.entrySet()) {
                    if (entry.getKey() == null) {
                        continue;
                    }
                    String field = String.valueOf(entry.getKey());
                    c = c == null ? Criteria.where(field).is(entry.getValue()) : c.and(field).is(entry.getValue());
                }
                if (c != null) {
                    target.add(c);
                }
            }
        }
    }

    /**
     * 处理 where 第一层过滤条件
     *
     * @param where
     */
    private void parseWhereCondition(Where where, Query query) {
        where.forEach((prop, value) -> {
            if (!query.getQueryObject().containsKey(prop)) {
                query.addCriteria(Criteria.where(prop).is(value));
            }
        });
    }

    private void parseFieldCondition(Filter filter, Query query) {
        Field fields = filter.getFields();
        if (null != fields) {
            fields.forEach((filedName, get) -> {
                if ((Boolean) get) {
                    query.fields().include(filedName);
                }
            });
        }
    }

    //todo  待优化
    private void parseOrderBy(Object orderBy, Query query, Class clazz) {
        String orderByStr = "";
        if (null == orderBy) {
            orderByStr = "createTime DESC";
        } else {
            orderByStr = (String) orderBy;
        }
        java.lang.reflect.Field[] fields = clazz.getFields();
        for (java.lang.reflect.Field field : fields) {
            String fieldName = field.getName();
            if (orderByStr.contains(fieldName)) {
                if (orderByStr.contains("ASC")) {
                    query.with(Sort.by(fieldName).ascending());
                } else {
                    query.with(Sort.by(fieldName).descending());
                }
            }
        }
    }

    /**
     * 1 检查是否有模型推演 有 直接从meta instance拿数据（目标数据源类型 复制表名称以及表字段，需要考虑表改名、字段改名）
     * 2 没有推演模型从taskDto获取数据（目标数据源类型 复制表名称以及表字段，需要考虑表改名、字段改名）
     * 3 发websocket给flow engine
     * @param taskDto migrate task
     */
    public void getTableDDL (TaskDto taskDto) {
        DAG dag = taskDto.getDag();
        DatabaseNode target = (DatabaseNode) dag.getTargets().get(0);

        Query transformerQuery = new Query();
        transformerQuery.addCriteria(Criteria.where("dataFlowId").is(taskDto.getId()).and("sinkNodeId").is(target.getId()));
        List<MetadataTransformerItemDto> transformerItemList = metadataTransformerItemService.findAll(transformerQuery);

        List<MigrateTableDto> migrateTableList = Lists.newArrayList();
        List<MetadataInstancesDto> metadataInstancesList;
        if (CollectionUtils.isEmpty(transformerItemList)) {
            DatabaseNode source = (DatabaseNode) dag.getSources().get(0);
            String connectionId = source.getConnectionId();

            Query instanceQuery = new Query();
            instanceQuery.addCriteria(Criteria.where("source._id").is(connectionId).and("meta_type").is(TABLE).and(IS_DELETED).ne("true"));
            metadataInstancesList = metadataInstancesService.findAll(instanceQuery);

        } else {
            List<String> qualifiedNameList = transformerItemList.stream().map(MetadataTransformerItemDto::getSinkQulifiedName).distinct().collect(Collectors.toList());
            Query instantiatedQuery = new Query();
            instantiatedQuery.addCriteria(Criteria.where(QUALIFIED_NAME).in(qualifiedNameList));

            metadataInstancesList = metadataInstancesService.findAll(instantiatedQuery);
        }

        if (CollectionUtils.isNotEmpty(metadataInstancesList)) {
            metadataInstancesList.forEach(t -> {
                String databaseType = t.getSource().getDatabase_type();
                String originalName = t.getOriginalName();
                List<com.tapdata.tm.commons.schema.Field> fieldList = t.getFields();

                List<com.tapdata.tm.commons.schema.Field> list = new ArrayList<>();
                BeanUtil.copyProperties(fieldList, list);
                migrateTableList.add(new MigrateTableDto(databaseType, originalName, list));
            });
        }
    }

    public List<TaskDto> findAllTasksByIds(List<String> list) {
        List<ObjectId> ids = list.stream().filter(Objects::nonNull).map(ObjectId::new).collect(Collectors.toList());
        Query query = new Query(Criteria.where("_id").in(ids));
        List<TaskEntity> entityList = findAllEntity(query);
        return CglibUtil.copyList(entityList, TaskDto::new);
//        return findAll(query);
    }

    /**
     * 重置子任务之后，情况指标观察数据
     * @param taskId
     */
    public void renewAgentMeasurement(String taskId) {
        //所有的任务重置操作，都会进这里
        //根据TaskId 把指标数据都删掉
//        measurementService.deleteTaskMeasurement(taskId);
        measurementServiceV2.deleteTaskMeasurement(taskId);
    }
    public UpdateResult renewNotSendMq(TaskDto taskDto, UserDetail user) {
        log.info("renew task, task name = {}, username = {}", taskDto.getName(), user.getUsername());


        Update set = resetUpdate();
        set.unset("temp")
                .unset("milestones")
                .unset("delayTime")
                .unset(TASK_INCREMENT_DELAY)
                .unset(TASK_INCREMENT_DELAY_THRESHOLD)
                .unset(TM_CURRENT_TIME)
                .set("agentTags", null)
                .set("syncStatus", SyncStatus.NORMAL)
                .set("scheduleTimes", null)
                .set("scheduleTime", null)
                .set("messages", null)
                .set("errorEvents", null)
                .unset(SHARE_CDC_STOP)
                .unset(SHARE_CDC_STOP_MESSAGE);


        if (taskDto.getAttrs() != null) {
            taskDto.getAttrs().remove(SYNC_PROGRESS);
            taskDto.getAttrs().remove(HeartbeatWatchdog.HEALTH);
            taskDto.getAttrs().remove(HeartbeatWatchdog.RECOVERY);
            taskDto.getAttrs().remove(EDGE_MILESTONES);
            taskDto.getAttrs().remove("milestone");
            taskDto.getAttrs().remove("nodeMilestones");
            taskDto.getAttrs().remove(TaskDto.ATTRS_USED_SHARE_CACHE);
            taskDto.getAttrs().remove(TaskDto.ATTRS_SKIP_ERROR_EVENT);
            taskDto.getAttrs().remove("SNAPSHOT_ORDER_LIST");
            AutoInspectUtil.removeProgress(taskDto.getAttrs());

            set.set(ATTRS, taskDto.getAttrs());
        }


        //清空当前子任务的所有的node运行信息TaskRuntimeInfo
        List<Node> nodes = taskDto.getDag().getNodes();

        beforeSave(taskDto, user);
        set.unset("tempDag").set("isEdit", true);
        Criteria criteriaTask = Criteria.where("_id").is(taskDto.getId()).and(STATUS).is(TaskDto.STATUS_RENEWING);
        UpdateResult updateResult = update(new Query(criteriaTask), set, user);

        if (updateResult.getMatchedCount() > 0) {
            if (nodes != null) {

                List<String> nodeIds = nodes.stream().map(Node::getId).collect(Collectors.toList());
                Criteria criteria = Criteria.where(TASK_ID).is(taskDto.getId().toHexString())
                        .and("type").is(TaskSnapshotProgress.ProgressType.EDGE_PROGRESS.name())
                        .orOperator(Criteria.where("srcNodeId").in(nodeIds),
                                Criteria.where("tgtNodeId").in(nodeIds));
                Query query = new Query(criteria);

                snapshotEdgeProgressService.deleteAll(query);

                Criteria criteria1 = Criteria.where(TASK_ID).is(taskDto.getId().toHexString())
                        .and("type").is(TaskSnapshotProgress.ProgressType.TASK_PROGRESS.name());
                Query query1 = new Query(criteria1);

                snapshotEdgeProgressService.deleteAll(query1);
            }
        }
        return updateResult;
    }

    protected void sendRenewMq(TaskDto taskDto, UserDetail user, String opType) {
        DataSyncMq mq = new DataSyncMq();
        mq.setTaskId(taskDto.getId().toHexString());
        mq.setOpType(opType);
        mq.setType(MessageType.DATA_SYNC.getType());
        Map<String, Object> data;
        String json = JsonUtil.toJsonUseJackson(mq);
        data = JsonUtil.parseJsonUseJackson(json, Map.class);
        MessageQueueDto queueDto = new MessageQueueDto();
        queueDto.setReceiver(taskDto.getAgentId());
        queueDto.setData(data);
        queueDto.setType("pipe");

        log.debug("build stop task websocket context, processId = {}, userId = {}, queueDto = {}", taskDto.getAgentId(), user.getUserId(), queueDto);
        messageQueueService.sendMessage(queueDto);

    }

    @NotNull
    private static Update resetUpdate() {
        return new Update()
                .unset(START_TIME)
                .unset("stopTime")
                .unset(STOP_RETRY_TIMES)
                .unset(CURRENT_EVENT_TIMESTAMP)
                .unset("nodeCurrentEventTimestamp")
                .unset("snapshotDoneAt")
                .unset(SCHEDULE_DATE)
                .unset(STOPED_DATE)
                .unset("functionRetryEx")
                .unset("taskRetryStatus")
                .unset(FUNCTION_RETRY_STATUS);
    }

    protected boolean findProcessNodeListWithGroup(TaskDto taskDto, List<String> accessNodeProcessIdList, UserDetail user) {
        try {
            List<String> list = agentGroupService.getProcessNodeListWithGroup(taskDto, user);
            if (CollectionUtils.isNotEmpty(list)) {
                accessNodeProcessIdList.addAll(list);
            }
        } catch (BizException e) {
            if ("group.agent.not.available".equals(e.getErrorCode())) {
                return true;
            }
            throw e;
        }
        return false;
    }

    public boolean findAgent(TaskDto taskDto, UserDetail user) {
        boolean noAgent = false;
        List<Worker> availableAgent = workerService.findAvailableAgent(user);
        List<String> accessNodeProcessIdList = Lists.newArrayList();
        if (findProcessNodeListWithGroup(taskDto, accessNodeProcessIdList, user)) {
            return true;
        }
        if (AccessNodeTypeEnum.isManually(taskDto.getAccessNodeType())
                && CollectionUtils.isNotEmpty(accessNodeProcessIdList)) {

            List<String> processIds = availableAgent.stream().map(Worker::getProcessId).collect(Collectors.toList());
            String agentId = null;
            if(StringUtils.isNotEmpty(taskDto.getPriorityProcessId()) && processIds.contains(taskDto.getPriorityProcessId())){
                agentId = taskDto.getPriorityProcessId();
            }else{
                for (String p : accessNodeProcessIdList) {
                    if (processIds.contains(p)) {
                        agentId = p;
                        break;
                    }
                }
            }
            if (StringUtils.isBlank(agentId)) {
                noAgent = true;
                //任务指定的agent已经停用，当前操作不给用。
                // throw new BizException("Agent.DesignatedAgentNotAvailable");
            }

            taskDto.setAgentId(agentId);

        } else {
            if (CollectionUtils.isNotEmpty(availableAgent)) {
                Worker worker = availableAgent.get(0);
                taskDto.setAgentId(worker.getProcessId());
            } else {
                noAgent = true;
                taskDto.setAgentId(null);
            }
        }
        return noAgent;
    }

    @Override
    public void clearAgentAffinityForManualStart(ObjectId taskId, UserDetail user) {
        if (Objects.isNull(taskId)) {
            return;
        }
        clearAgentAffinityForManualStart(Collections.singletonList(taskId), user);
    }

    @Override
    public void clearAgentAffinityForManualStart(List<ObjectId> taskIds, UserDetail user) {
        if (CollectionUtils.isEmpty(taskIds)) {
            return;
        }
        Query query = Query.query(Criteria.where("_id").in(taskIds)
                .and(STATUS).in(TaskOpStatusEnum.to_start_status.v())
                .and(AGENT_ID).exists(true).ne(null));
        Update update = new Update().unset(AGENT_ID)
                .set("lastUpdBy", user.getUserId())
                .set("last_updated", new Date());
        update(query, update, user);
    }

    private String judgePostgreClearSlot(TaskDto taskDto, String opType) {
        Node node = getSourceNode(taskDto);
        Map<String, Object> attrs = null;
        String databaseType = null;
        if (node instanceof DatabaseNode) {
            attrs = node.getAttrs();
            databaseType = ((DatabaseNode) node).getDatabaseType();
        } else if (node instanceof TableNode) {
            attrs = node.getAttrs();
            databaseType = ((TableNode) node).getDatabaseType();
        }

        if ("PostgreSQL".equalsIgnoreCase(databaseType) &&
                DataSyncMq.OP_TYPE_DELETE.equals(opType) && MapUtils.isNotEmpty(taskDto.getAttrs())) {
            if (null == attrs){
                attrs = new HashMap<>();
            }
            return (String) attrs.get(CONNECTION_NAME);
        }
        return null;
    }


    /**
     * 启动任务
     *
     * @param id
     */
    public void start(ObjectId id, UserDetail user) {
        TaskDto taskDto = checkExistById(id, user);
        try {
            start(taskDto, user, "11");
        } catch (Exception e) {
            monitoringLogsService.startTaskErrorLog(taskDto, user, e, Level.ERROR);
            throw e;
        }
    }

    public void start(ObjectId id, UserDetail user, boolean system) {
        start(id, user);
    }

    public void start(TaskDto taskDto, UserDetail user, String startFlag, boolean system) {
        start(taskDto, user, startFlag);
    }

    /**
     * Reject tasks whose DAG contains node types not registered in this version (kept as {@link UnknownNode}),
     * otherwise the engine would run such nodes as blank pass-through nodes.
     */
    protected void validateUnknownNodes(TaskDto taskDto) {
        if (taskDto.getDag() == null) {
            return;
        }
        Set<String> types = UnknownNode.typesOf(taskDto.getDag().getNodes());
        if (!types.isEmpty()) {
            throw new BizException("Task.UnknownNodeType", String.join(", ", types));
        }
    }

    protected void validateViewCdc(TaskDto taskDto, UserDetail user) {
        if ((!TaskDto.SYNC_TYPE_MIGRATE.equals(taskDto.getSyncType())
                && !TaskDto.SYNC_TYPE_SYNC.equals(taskDto.getSyncType()))
                || taskDto.getType() == null || !taskDto.getType().contains("cdc")
                || taskDto.getDag() == null) {
            return;
        }
        Map<String, List<Node<?>>> sourcesByConnection = new LinkedHashMap<>();
        for (Node<?> source : taskDto.getDag().getSources()) {
            if (source instanceof DatabaseNode node) {
                if (MetadataInstancesFilterUtil.isExpressionSelection(node)) {
                    validateTableExpression(node);
                }
                if (MetadataInstancesFilterUtil.isExpressionSelection(node) || CollectionUtils.isNotEmpty(node.getTableNames())) {
                    sourcesByConnection.computeIfAbsent(node.getConnectionId(), key -> new ArrayList<>()).add(node);
                }
            } else if (source instanceof TableNode node && !"polling".equals(node.getCdcMode())
                    && StringUtils.isNotBlank(node.getTableName())) {
                sourcesByConnection.computeIfAbsent(node.getConnectionId(), key -> new ArrayList<>()).add(node);
            }
        }
        Set<String> views = new TreeSet<>();
        sourcesByConnection.forEach((connection, sources) -> collectLogCdcViews(connection, sources, user, views));
        if (!views.isEmpty()) {
            throw new BizException("Task.ViewCdcNotSupported", String.join(", ", views));
        }
    }

    private void validateTableExpression(DatabaseNode node) {
        try {
            java.util.regex.Pattern.compile(StringUtils.defaultString(node.getTableExpression()));
        } catch (java.util.regex.PatternSyntaxException e) {
            throw new BizException("Task.TableExpressionInvalid");
        }
    }

    private void collectLogCdcViews(String connection, List<Node<?>> sources, UserDetail user, Set<String> views) {
        Set<String> names = new HashSet<>();
        boolean expression = false;
        for (Node<?> source : sources) {
            if (source instanceof DatabaseNode node) {
                expression |= MetadataInstancesFilterUtil.isExpressionSelection(node);
                if (CollectionUtils.isNotEmpty(node.getTableNames())) {
                    names.addAll(node.getTableNames());
                }
            } else if (source instanceof TableNode node) {
                names.add(node.getTableName());
            }
        }
        List<MetadataInstancesDto> schemas = metadataInstancesService.findSourceSchemasForStart(
                connection, expression ? null : new ArrayList<>(names), user);
        if (CollectionUtils.isEmpty(schemas)) {
            return;
        }
        Set<String> selected = new HashSet<>();
        for (Node<?> source : sources) {
            if (source instanceof DatabaseNode node) {
                List<String> nodeNames = MetadataInstancesFilterUtil.getSelectedOriginalNames(schemas, node);
                if (nodeNames != null) {
                    selected.addAll(nodeNames);
                }
            } else if (source instanceof TableNode node) {
                selected.add(node.getTableName());
            }
        }
        for (MetadataInstancesDto schema : schemas) {
            if (selected.contains(schema.getOriginalName()) && MetaType.isView(schema.getMetaType())) {
                views.add(schema.getOriginalName());
            }
        }
    }

    /**
     * 状态机启动子任务之前执行
     *
     * @param taskDto
     * @param user 字符串开关，
     *                  第一位 是否需要共享挖掘处理， 1 是   0 否
     *                  第二位 是否开启打点任务      1 是   0 否
     */
    public void start(TaskDto taskDto, UserDetail user, String startFlag) {
        startInternal(taskDto, user, startFlag, false);
    }

    protected void startWithValidatedConnectionPolicy(TaskDto taskDto, UserDetail user, String startFlag) {
        startInternal(taskDto, user, startFlag, true);
    }

    private void startInternal(TaskDto taskDto, UserDetail user, String startFlag, boolean connectionPolicyValidated) {
        assertTaskNotRebalancing(taskDto.getId(), user);
        //filter heartbeat task when status is renew failed for automatic test
        if (TaskDto.SYNC_TYPE_CONN_HEARTBEAT.equals(taskDto.getSyncType()) && TaskDto.STATUS_RENEW_FAILED.equals(taskDto.getStatus())) {
            log.warn("heartbeat task current status not allow to start, task = {}, status = {}, please restore the task manually.", taskDto.getName(), taskDto.getStatus());
            return;
        }
        //校验当前状态是否允许启动。放在轮换 lastStartDate（CAS fencing token）与取消心跳恢复之前，
        //避免被拒绝的启动请求（例如批量启动误含运行中任务）静默致盲正在运行任务的引擎侧 watchdog。
        if (!TaskOpStatusEnum.to_start_status.v().contains(taskDto.getStatus())) {
            log.warn("task current status not allow to start, task = {}, status = {}", taskDto.getName(), taskDto.getStatus());
            if (TaskDto.STATUS_DELETING.equals(taskDto.getStatus()) || TaskDto.STATUS_DELETE_FAILED.equals(taskDto.getStatus())) {
                throw new BizException("Task.Deleted");
            }
            throw new BizException("Task.StartStatusInvalid");
        }

        validateUnknownNodes(taskDto);
        validateViewCdc(taskDto, user);
        cleanRemovedTableMeasurementAndIfNeed(taskDto);
        boolean canStart = iLicenseService.checkTaskPipelineLimit(taskDto, user);
        if (!canStart) throw new BizException("Task.LicenseScheduleLimit");
        if (TaskDto.TYPE_INITIAL_SYNC.equals(taskDto.getType()) && TaskDto.STATUS_COMPLETE.equals(taskDto.getStatus()) && !taskDto.getCrontabExpressionFlag()) {
            scheduleService.createTaskRecordForInitial(taskDto);
            update(new Query(Criteria.where("_id").is(taskDto.getId())), taskDto);
        }
        String taskType = taskDto.getSyncType();
        TasksNumBatch tasksNumBatch = new TasksNumBatch();
        tasksNumBatch.setTaskType(taskType);
        userDataReportService.produceData(tasksNumBatch);

        if (Boolean.TRUE.equals(taskDto.getShareCdcEnable()) && !TaskDto.SYNC_TYPE_LOG_COLLECTOR.equals(taskDto.getSyncType())) {
            //如果是共享挖掘任务给一个队列，避免混乱
            lockControlService.logCollectorStartQueue(user);
        }


//        if (TaskDto.LDP_TYPE_FDM.equals(taskDto.getLdpType())) {
//            //如果是共享挖掘任务给一个队列，避免混乱
//            lockControlService.fdmStartQueue(user);
//        }


        long lastStartDate = System.currentTimeMillis();
        Update update = Update.update("lastStartDate", lastStartDate);
        taskDto.setLastStartDate(lastStartDate);
        warnHeartbeatWatchdogUnits(taskDto);
        if (taskDto.getAttrs() != null) {
            taskDto.getAttrs().remove(HeartbeatWatchdog.HEALTH);
            update.unset("attrs." + HeartbeatWatchdog.HEALTH);
        }
        if (taskDto.getAttrs() != null && taskDto.getAttrs().containsKey(HeartbeatWatchdog.RECOVERY)) {
            // An explicit start changes lastStartDate in the same Mongo update. That fences
            // writers for the previous run, so this intentional field-level cancellation
            // cannot race with an old engine/TM CAS owner.
            update.set(HeartbeatWatchdog.RECOVERY_PATH + ".state", "CANCELLED");
            Object recovery = taskDto.getAttrs().get(HeartbeatWatchdog.RECOVERY);
            if (recovery instanceof Map) {
                Map<String, Object> nextRecovery = new HashMap<>((Map<String, Object>) recovery);
                nextRecovery.put("state", "CANCELLED");
                taskDto.getAttrs().put(HeartbeatWatchdog.RECOVERY, nextRecovery);
            }
        }
        if (StringUtils.isBlank(taskDto.getTaskRecordId())) {
            String taskRecordId = new ObjectId().toHexString();
            update.set(TASK_RECORD_ID, taskRecordId);
            taskDto.setTaskRecordId(taskRecordId);

            TaskEntity taskSnapshot = new TaskEntity();
            BeanUtil.copyProperties(taskDto, taskSnapshot);
            disruptorService.sendMessage(DisruptorTopicEnum.CREATE_RECORD, new TaskRecord(taskDto.getTaskRecordId(), taskDto.getId().toHexString(), taskSnapshot, user.getUserId(), DateUtil.date()));
        }
        if (Objects.isNull(taskDto.getStartTime())) {
            DateTime date = DateUtil.date();
            update.set(START_TIME, date);
            taskDto.setStartTime(date);
        }
        update(Query.query(Criteria.where("_id").is(taskDto.getId().toHexString())), update);

        if (!connectionPolicyValidated || !taskDto.usesConnectionAgentPolicy()) {
            checkDagAgentConflict(taskDto, user, false);
        }
        checkEngineStatus(taskDto, user);
        if (!taskDto.getShareCache()) {
                Map<String, List<Message>> validateMessage = taskDto.getDag().validate();
                if (!validateMessage.isEmpty()) {
                    throw new BizException(TASK_LIST_WARN_MESSAGE, validateMessage);
            }
        }
        //日志挖掘
        if (startFlag.charAt(0) == '1') {
            logCollectorService.logCollector(user, taskDto);
        }

        //打点任务，这个标识主要是防止任务跟子任务重复执行的
        if (startFlag.charAt(1) == '1') {
            logCollectorService.startConnHeartbeat(user, taskDto);
        }

        //模型推演,如果模型已经存在，则需要推演
//        DAG dag = taskDto.getDag();

        if(null != taskDto.getDag() && CollectionUtils.isNotEmpty(taskDto.getDag().getTargetNodes())) {
            metadataInstancesCompareService.compareAndGetMetadataInstancesCompareResult(taskDto.getDag().getTargetNodes().get(0).getId(), taskDto.getId().toHexString(), user,false);
        }
        if (TaskDto.SYNC_TYPE_MIGRATE.equals(taskDto.getSyncType()) || TaskDto.SYNC_TYPE_SYNC.equals(taskDto.getSyncType())) {
            boolean fileTask = TransformSchemaService.hasFileSource(taskDto.getDag());
            boolean recoveryStarted = false;
            long waitMillis = getStartTransformWaitSeconds() * 1000L;
            long startedAt = System.currentTimeMillis();
            TransformWait wait = new TransformWait(startedAt, 0, waitMillis);
            int i = 1;
            while (true) {
                TaskDto transformedCheck = findByTaskId(taskDto.getId(), "transformed");
                if (transformedCheck.getTransformed() != null && transformedCheck.getTransformed()) {
                    run(taskDto, user);
                    return;
                }
                if (System.currentTimeMillis() >= wait.deadline()) {
                    break;
                }
                if (!recoveryStarted && fileTask) {
                    if (transformSchemaService.recoverFileTransformOnStart(taskDto, user)) {
                        recoveryStarted = true;
                        long latest = startedAt + FileSchemaRefreshStore.ORDINARY_LEASE_MILLIS;
                        wait = new TransformWait(Math.min(System.currentTimeMillis(), latest), 0, waitMillis);
                        i = 1;
                        continue;
                    }
                    // Read the winning autosave's lease only after the first failed recovery claim.
                    if (i == 1) {
                        long leaseEnd = transformSchemaService.ordinaryFileLeaseEnd(taskDto);
                        wait = new TransformWait(startedAt, leaseEnd, waitMillis);
                    }
                }
                try {
                    long delay = wait.nextDelay(System.currentTimeMillis(), (1L << i) * 1000L);
                    Thread.sleep(Math.max(0, delay));
                } catch (InterruptedException e) {
                    throw new BizException("SystemError", "Wait transformed schema timeout");
                }
                i++;
            }
            throw new BizException("Task.StartCheckModelFailed");
        } else {
            run(taskDto, user);
        }
    }

    private void warnHeartbeatWatchdogUnits(TaskDto taskDto) {
        if (!HeartbeatWatchdog.enabled(taskDto)) return;
        Map<String, Object> progress = HeartbeatWatchdog.attr(taskDto, SYNC_PROGRESS);
        Set<String> invalidUnits = HeartbeatWatchdog.invalidUnits(taskDto, progress);
        if (!invalidUnits.isEmpty()) {
            log.warn("TaskHeartbeat taskId={} watchdog configured with unknown syncProgress units={}; detection will remain disabled",
                    taskDto.getId(), invalidUnits);
        }
    }

    // Budget the existing lease once. Wake at expiry even when exponential backoff would skip it.
    record TransformWait(long startedAt, long leaseEnd, long waitMillis) {
        long deadline() {
            long latest = startedAt + FileSchemaRefreshStore.ORDINARY_LEASE_MILLIS;
            return Math.min(Math.max(startedAt, leaseEnd), latest) + waitMillis;
        }

        long nextDelay(long now, long backoff) {
            long next = now < leaseEnd ? Math.min(leaseEnd, deadline()) : deadline();
            return Math.min(backoff, next - now);
        }
    }

    private static final int DEFAULT_START_TRANSFORM_WAIT_SECONDS = 62;

    private int getStartTransformWaitSeconds() {
        try {
            Settings settings = settingsService.getByCategoryAndKey(
                    CategoryEnum.JOB, KeyEnum.TASK_START_TRANSFORM_WAIT_SECONDS);
            if (settings != null) {
                Object v = settings.getValue() != null ? settings.getValue() : settings.getDefault_value();
                if (v != null) {
                    return Math.max(2, Integer.parseInt(v.toString().trim()));
                }
            }
        } catch (Exception e) {
            log.warn("Read setting {} failed, fallback to default {}s",
                    KeyEnum.TASK_START_TRANSFORM_WAIT_SECONDS.getValue(),
                    DEFAULT_START_TRANSFORM_WAIT_SECONDS, e);
        }
        return DEFAULT_START_TRANSFORM_WAIT_SECONDS;
    }

    protected void cleanRemovedTableMeasurementAndIfNeed(TaskDto taskDto) {
        DAG dag = taskDto.getDag();
        if (null == dag || CollectionUtils.isEmpty(dag.getSourceNode()) || StringUtils.isBlank(taskDto.getTaskRecordId())) {
            return;
        }
        DatabaseNode newFirst = dag.getSourceNode().getFirst();
        if (newFirst.getTableNames() != null) {
            List<String> runTables = measurementServiceV2.findRunTable(taskDto.getId().toHexString(), taskDto.getTaskRecordId());
            List<String> tables = new ArrayList<>(newFirst.getTableNames());
            runTables.forEach(tableName -> {
                if (!tables.contains(tableName)) {
                    measurementServiceV2.cleanRemovedTableMeasurement(taskDto.getId().toHexString(), taskDto.getTaskRecordId(), tableName);
                }
            });
            cleanRemoveTableBatchOffset(taskDto, tables);
        }
    }

    protected void cleanRemoveTableBatchOffset(TaskDto taskDto, List<String> tables) {
        if (null != taskDto.getAttrs() && taskDto.getAttrs().get("syncProgress") instanceof Map) {
            LinkedHashMap<String, String> syncProgress = (LinkedHashMap) taskDto.getAttrs().get("syncProgress");
            AtomicBoolean needUpdate = new AtomicBoolean(false);
            syncProgress.forEach((k, v) -> {
                ObjectMapper objectMapper = new ObjectMapper();
                Map<String, Object> resultMap = null;
                try {
                    resultMap = objectMapper.readValue(v.toString(), new TypeReference<Map<String, Object>>() {
                    });
                } catch (Exception e) {
                    throw new BizException(e);
                }
                String batchOffset = (String) resultMap.get("batchOffset");
                if (StringUtils.isBlank(batchOffset)) return;
                if (batchOffset.startsWith(ENCODE_PREFIX)) {
                    batchOffset = StringUtils.removeStart(batchOffset, ENCODE_PREFIX);
                }
                byte[] bytes = java.util.Base64.getDecoder().decode(batchOffset.replace("\r\n", ""));
                Map<String, HashMap> tablesMap = (Map) InstanceFactory.instance(ObjectSerializable.class).toObject(bytes);
                Iterator<Map.Entry<String, HashMap>> iterator = tablesMap.entrySet().iterator();
                while (iterator.hasNext()) {
                    Map.Entry<String, HashMap> next = iterator.next();
                    if (!tables.contains(next.getKey())) {
                        needUpdate.set(true);
                        iterator.remove();
                    }
                }
                byte[] offsetBytes = InstanceFactory.instance(ObjectSerializable.class).fromObject(tablesMap);
                if (offsetBytes == null) {
                    return;
                }
                resultMap.put("batchOffset", org.apache.commons.net.util.Base64.encodeBase64String(offsetBytes));
                try {
                    String jsonString = objectMapper.writeValueAsString(resultMap);
                    syncProgress.put(k, jsonString);
                } catch (JsonProcessingException e) {
                    throw new BizException(e);
                }
            });
            if (Boolean.TRUE.equals(needUpdate.get())) {
                Update update = Update.update("attrs.syncProgress", syncProgress);
                Query query = Query.query(Criteria.where("_id").is(taskDto.getId().toHexString()));
                update(query, update);
            }
        }
    }

    /**
     * @see com.tapdata.tm.statemachine.enums.DataFlowEvent#START
     * @param taskDto
     * @param user
     */
    public void run(TaskDto taskDto, UserDetail user) {
        ReentrantLock lock = scheduleLockMap.computeIfAbsent(user.getUserId(), k -> new ReentrantLock());
        lock.lock();

        try {
            if (settingsService.isCloud()) {
                CalculationEngineVo calculationEngineVo = taskScheduleService.cloudTaskLimitNum(taskDto, user, true);
                int runningNum = subCronOrPlanNum(taskDto, calculationEngineVo.getRunningNum());
                if (runningNum >= calculationEngineVo.getTaskLimit()) {
                    throw new BizException("Task.ScheduleLimit");
                }
            }
            StateMachineResult stateMachineResult = stateMachineService.executeAboutTask(taskDto, DataFlowEvent.START, user);
            if (stateMachineResult.isFail()) {
                //如果更新失败，则表示可能为并发启动操作，本次不做处理
                log.info("concurrent start operations, this operation don‘t effective, task name = {}", taskDto.getName());
                return;
            }
            Query query = new Query(Criteria.where("id").is(taskDto.getId()).and(STATUS).is(taskDto.getStatus()));
            //需要将重启标识清除
            Update set = Update.update("isEdit", false)
                    .set(RESTART_FLAG, false)
                    .unset(FUNCTION_RETRY_STATUS)
                    .set(RESTART_FLAG, false)
                    .set(STOP_RETRY_TIMES, 0);
            update(query, set, user);
            taskScheduleService.scheduling(taskDto, user,false);
        } finally {
            lock.unlock();
            if (!lock.isLocked()) {
                scheduleLockMap.remove(user.getUserId());
            }
        }
    }

    /**
     * @see DataFlowEvent#SCHEDULE_SUCCESS
     * @param dto
     * @param status
     * @param userDetail
     */
    public void updateTaskRecordStatus(TaskDto dto, String status, UserDetail userDetail) {

        //对于重置是异步的，并且在并发情况下可能存在多条运行记录，如果在这里过滤掉重置状态。可以调整创建运行记录的时间点避免
        if (TaskDto.STATUS_RENEWING.equals(status)) {
            return;
        }

        dto.setStatus(status);
        if (StringUtils.isNotBlank(dto.getTaskRecordId())) {
            SyncTaskStatusDto info = SyncTaskStatusDto.builder()
                    .taskId(dto.getId().toHexString())
                    .taskName(dto.getName())
                    .taskRecordId(dto.getTaskRecordId())
                    .taskStatus(status)
                    .updateBy(userDetail.getUserId())
                    .updatorName(userDetail.getUsername())
                    .agentId(dto.getAgentId())
                    .syncType(dto.getSyncType())
                    .userId(dto.getUserId())
                    .taskDto(dto)
                    .userDetail(userDetail)
                    .build();
            disruptorService.sendMessage(DisruptorTopicEnum.TASK_STATUS, info);
        }
    }


    /**
     * 暂停子任务
     *
     * @param id
     */
    public void pause(ObjectId id, UserDetail user, boolean force) {
        TaskDto TaskDto = checkExistById(id, user);
        pause(TaskDto, user, force);
    }

    /**
     * 暂停子任务  将子任务停止，不清空中间状态
     *
     * @param TaskDto 子任务
     * @param user       用户
     * @param force      是否强制停止
     */
    public void pause(TaskDto TaskDto, UserDetail user, boolean force) {
        pause(TaskDto, user, force, false);
    }

    /**
     * 暂停子任务  将子任务停止，不清空中间状态
     *
     * @param id   任务id
     * @param user       用户
     * @param force      是否强制停止
     */
    //@Transactional
    public void pause(ObjectId id, UserDetail user, boolean force, boolean restart) {
        TaskDto taskDto = checkExistById(id, user);
        pause(taskDto, user, force, restart);
    }

    public void pause(ObjectId id, UserDetail user, boolean force, boolean restart, boolean system) {
        pause(id, user, force, restart);
    }


    /**
     * @see DataFlowEvent#STOP
     * @see DataFlowEvent#FORCE_STOP
     * @param taskDto
     * @param user
     * @param force
     * @param restart
     */
    public void pause(TaskDto taskDto, UserDetail user, boolean force, boolean restart) {
        assertTaskNotRebalancing(taskDto.getId(), user);

        //重启的特殊处理，共享挖掘的比较多
        Field field = new Field();
        field.put(STATUS, true);
        field.put(AGENT_ID, true);
        field.put(ATTRS, true);
        TaskDto statusTask = findById(taskDto.getId(), field);
        String previousStatus = statusTask == null ? null : statusTask.getStatus();
        taskDto.setStatus(previousStatus);
        taskDto.setSyncStatus(statusTask == null ? null : statusTask.getSyncStatus());
        if (taskDto.getAgentId() == null && statusTask != null) {
            taskDto.setAgentId(statusTask.getAgentId());
        }
        if (taskDto.getAttrs() == null && statusTask != null) {
            taskDto.setAttrs(statusTask.getAttrs());
        }
        if ((TaskDto.STATUS_STOP.equals(taskDto.getStatus()) || TaskDto.STATUS_STOPPING.equals(taskDto.getStatus())) && restart) {
            Update update = Update.update(RESTART_FLAG, true).set("restartUserId", user.getUserId());
            Query query = new Query(Criteria.where("_id").is(taskDto.getId()));
            update(query, update, user);
            return;
        }

        Update stopUpdate = Update.update(STOPED_DATE, System.currentTimeMillis()).unset(TASK_INCREMENT_DELAY).unset(TASK_INCREMENT_DELAY_THRESHOLD);
        if (CollectionUtils.isNotEmpty(taskDto.getLdpNewTables())) {
            stopUpdate.set("ldpNewTables", taskDto.getLdpNewTables());
        }
        updateById(taskDto.getId(), stopUpdate, user);

        StateMachineResult stateMachineResult;
        if (force) {
            stateMachineResult = stateMachineService.executeAboutTask(taskDto, DataFlowEvent.FORCE_STOP, user);
        } else {
            stateMachineResult = stateMachineService.executeAboutTask(taskDto, DataFlowEvent.STOP, user);
        }

        if (stateMachineResult.isFail()) {
            //没有更新成功，说明可能是并发操作导致
            log.info("concurrent pause operations, this operation don‘t effective, task name = {}", taskDto.getName());
            return;
        }

        if (taskThrottleExecutionGuardService != null) {
            if (TaskDto.STATUS_WAIT_RUN.equals(previousStatus)) {
                taskThrottleExecutionGuardService.releaseUnstartedEpochIfPresent(
                        taskDto, "Paused while in WAIT_RUN before engine start");
            } else {
                taskThrottleExecutionGuardService.releaseUnmaterializedLazyEpochIfPresent(
                        taskDto, "Paused before lazy-activated throttle runtime materialized on Agent");
            }
        }

        //将状态改为暂停中，给flowengin发送暂停消息，在回调的消息中将任务改为已暂停
        if (restart) {
            Update update = new Update();
            update.set(RESTART_FLAG, true).set("restartUserId", user.getUserId());
            Query query1 = new Query(Criteria.where("_id").is(taskDto.getId()));
            update(query1, update, user);
        }

        Update update = Update.update(STOP_RETRY_TIMES, 0);
        updateById(taskDto.getId(), update, user);


        sendStoppingMsg(taskDto.getId().toHexString(), taskDto.getAgentId(), user, force);
    }

    public void sendStoppingMsg(String taskId, String agentId, UserDetail user, boolean force) {
        DataSyncMq dataSyncMq = new DataSyncMq();
        dataSyncMq.setTaskId(taskId);
        dataSyncMq.setForce(force);
        dataSyncMq.setOpType(DataSyncMq.OP_TYPE_STOP);
        dataSyncMq.setType(MessageType.DATA_SYNC.getType());

        Map<String, Object> data;
        String json = JsonUtil.toJsonUseJackson(dataSyncMq);
        data = JsonUtil.parseJsonUseJackson(json, Map.class);
        MessageQueueDto queueDto = new MessageQueueDto();
        queueDto.setReceiver(agentId);
        queueDto.setData(data);
        queueDto.setType("pipe");

        log.debug("build stop task websocket context, processId = {}, userId = {}, queueDto = {}", agentId, user.getUserId(), queueDto);
        messageQueueService.sendMessage(queueDto);
    }


    /**
     * 收到子任务已经运行的消息
     * @see DataFlowEvent#RUNNING
     * @param id
     */
    public String running(ObjectId id, UserDetail user) {
        return runningInternal(id, user, null, null);
    }

    @Override
    public String running(ObjectId id, UserDetail user, String reportAgentId, String reportTaskRecordId) {
        return runningInternal(id, user, reportAgentId, reportTaskRecordId);
    }

    private String runningInternal(ObjectId id, UserDetail user, String reportAgentId, String reportTaskRecordId) {

        //判断子任务是否存在
        TaskDto taskDto = StringUtils.isBlank(reportAgentId) && StringUtils.isBlank(reportTaskRecordId)
                ? checkExistById(id, user, "_id", STATUS, "name", TASK_RECORD_ID, START_TIME, SCHEDULE_DATE)
                : checkExistById(id, user, "_id", STATUS, "name", TASK_RECORD_ID, AGENT_ID, START_TIME, SCHEDULE_DATE);
        if (!isValidTaskStatusReporter(taskDto, reportAgentId, reportTaskRecordId, DataFlowEvent.RUNNING)) {
            return null;
        }
        // 已经运行中，直接返回
        if (TaskDto.STATUS_RUNNING.equals(taskDto.getStatus())) {
            update(Query.query(Criteria.where("_id").is(id)), Update.update(FUNCTION_RETRY_STATUS, TaskDto.RETRY_STATUS_NONE)
                    .set(TASK_RETRY_START_TIME, 0), user);
            return id.toHexString();
        }
        //将子任务状态改成运行中
        if (!TaskDto.STATUS_WAIT_RUN.equals(taskDto.getStatus())) {
            log.info("concurrent runError operations, this operation don‘t effective, task name = {}", taskDto.getName());
            return null;
        }

        FunctionUtils.ignoreAnyError(() -> {
            String template = "Engine takeover task successful, cost {0}ms.";
            String msg = MessageFormat.format(template, System.currentTimeMillis() - taskDto.getScheduleDate());
            monitoringLogsService.startTaskErrorLog(taskDto, user, msg, Level.INFO);
        });

        Query query1 = new Query(Criteria.where("_id").is(taskDto.getId()));
        Update update = Update.update(SCHEDULE_DATE, null)
                .set(FUNCTION_RETRY_STATUS, TaskDto.RETRY_STATUS_NONE)
                .set(TASK_RETRY_START_TIME, 0);

        StateMachineResult stateMachineResult = stateMachineService.executeAboutTask(taskDto, DataFlowEvent.RUNNING, user);
        if (stateMachineResult.isFail()) {
            log.info("concurrent running operations, this operation don‘t effective, task name = {}", taskDto.getName());
            return null;
        }

        update(query1, update, user);
        return id.toHexString();
    }

    /**
     * 收到任务运行失败的消息
     * @see DataFlowEvent#ERROR
     * @param id
     */
    public String runError(ObjectId id, UserDetail user, String errMsg, String errStack) {
        return runErrorInternal(id, user, errMsg, errStack, null, null);
    }

    @Override
    public String runError(ObjectId id, UserDetail user, String errMsg, String errStack, String reportAgentId, String reportTaskRecordId) {
        return runErrorInternal(id, user, errMsg, errStack, reportAgentId, reportTaskRecordId);
    }

    private String runErrorInternal(ObjectId id, UserDetail user, String errMsg, String errStack, String reportAgentId, String reportTaskRecordId) {
        //判断任务是否存在。
        TaskDto taskDto = StringUtils.isBlank(reportAgentId) && StringUtils.isBlank(reportTaskRecordId)
                ? checkExistById(id, user, "_id", STATUS, "name", TASK_RECORD_ID, "dag")
                : checkExistById(id, user, "_id", STATUS, "name", TASK_RECORD_ID, AGENT_ID, "dag");
        if (!isValidTaskStatusReporter(taskDto, reportAgentId, reportTaskRecordId, DataFlowEvent.ERROR)) {
            return null;
        }

        //将子任务状态更新成错误.
        StateMachineResult stateMachineResult = stateMachineService.executeAboutTask(taskDto, DataFlowEvent.ERROR, user);
        if (stateMachineResult.isFail()) {
            log.info("concurrent runError operations, this operation don‘t effective, task name = {}", taskDto.getName());
            return null;
        }
        DAG dag = taskDto.getDag();
        if(null != dag && dag.isMergeTableDag()){
            dag.getNodes().stream().filter(node -> node instanceof MergeTableNode).forEach(node -> {
                updateMergeTablePropertiesRebuildStatus( ((MergeTableNode) node).getMergeProperties(), taskDto.getStatus());
            });
        }
        taskUpdateDagService.updateDag(taskDto.getId(), dag,false);
        return id.toHexString();

    }

    /**
     * 收到子任务运行完成的消息
     * @see DataFlowEvent#COMPLETED
     * @param id
     */
    public String complete(ObjectId id, UserDetail user) {
        return completeInternal(id, user, null, null);
    }

    @Override
    public String complete(ObjectId id, UserDetail user, String reportAgentId, String reportTaskRecordId) {
        return completeInternal(id, user, reportAgentId, reportTaskRecordId);
    }

    private String completeInternal(ObjectId id, UserDetail user, String reportAgentId, String reportTaskRecordId) {
        //判断子任务是否存在
        TaskDto taskDto = StringUtils.isBlank(reportAgentId) && StringUtils.isBlank(reportTaskRecordId)
                ? checkExistById(id, user, "_id", STATUS, "name", TASK_RECORD_ID)
                : checkExistById(id, user, "_id", STATUS, "name", TASK_RECORD_ID, AGENT_ID);
        if (!isValidTaskStatusReporter(taskDto, reportAgentId, reportTaskRecordId, DataFlowEvent.COMPLETED)) {
            return null;
        }

        StateMachineResult stateMachineResult = stateMachineService.executeAboutTask(taskDto, DataFlowEvent.COMPLETED, user);
        if (stateMachineResult.isFail()) {
            log.info("concurrent complete operations, this operation don‘t effective, task name = {}", taskDto.getName());
            return null;
        }

        return id.toHexString();
    }

    /**
     * 收到子任务已经停止的消息
     * @see DataFlowEvent#STOPPED
     * @param id
     */
    public String stopped(ObjectId id, UserDetail user) {
        return stoppedInternal(id, user, null, null);
    }

    @Override
    public String stopped(ObjectId id, UserDetail user, String reportAgentId, String reportTaskRecordId) {
        return stoppedInternal(id, user, reportAgentId, reportTaskRecordId);
    }

    private String stoppedInternal(ObjectId id, UserDetail user, String reportAgentId, String reportTaskRecordId) {
        //判断子任务是否存在。
        TaskDto taskDto = checkExistById(id, user, "dag", "name", STATUS, "_id", TASK_RECORD_ID, AGENT_ID, STOPED_DATE, RESTART_FLAG, "type", "syncType");
        if (!isValidTaskStatusReporter(taskDto, reportAgentId, reportTaskRecordId, DataFlowEvent.STOPPED)) {
            return null;
        }
        if (TaskState.DELETING.getName().equals(taskDto.getStatus())
                || TaskState.DELETE_FAILED.getName().equals(taskDto.getStatus())) {
            log.info("TaskHA event=ignore_status_report reason=task_deleting_or_failed taskId={} taskName={} status={} event={}",
                    id.toHexString(), taskDto.getName(), taskDto.getStatus(), DataFlowEvent.STOPPED);
            return id.toHexString();
        }

        StateMachineResult stateMachineResult = stateMachineService.executeAboutTask(taskDto, DataFlowEvent.STOPPED, user);

        if (stateMachineResult.isFail()) {
            log.info("concurrent stopped operations, this operation don‘t effective, task name = {}", taskDto.getName());
            return null;
        } else {
            FunctionUtils.ignoreAnyError(() -> {
                String template = "Task has been stopped, total cost {0}ms.";
                String msg = MessageFormat.format(template, System.currentTimeMillis() - taskDto.getStopedDate());
                monitoringLogsService.startTaskErrorLog(taskDto, user, msg, Level.INFO);
            });

            Update update = Update.update(STOP_RETRY_TIMES, 0).unset(STOPED_DATE)
                    .unset(TASK_INCREMENT_DELAY)
                    .unset(TASK_INCREMENT_DELAY_THRESHOLD)
                    .unset(FUNCTION_RETRY_STATUS);
            updateById(id, update, user);

            logCollectorService.endConnHeartbeat(user, taskDto); // 尝试停止心跳任务
        }

        DAG dag = taskDto.getDag();
        if(null != dag && dag.isMergeTableDag()){
            dag.getNodes().stream().filter(node -> node instanceof MergeTableNode).forEach(node -> {
                updateMergeTablePropertiesRebuildStatus( ((MergeTableNode) node).getMergeProperties(), taskDto.getStatus());
            });
        }
        taskUpdateDagService.updateDag(taskDto.getId(), dag,false);

        //对于需要重启的任务，直接拉起来。
        FunctionUtils.ignoreAnyError(() -> {
            if (Boolean.TRUE.equals(taskDto.getRestartFlag())) {
                start(id, user);
            }
        });
        return id.toHexString();
    }

    private boolean isValidTaskStatusReporter(TaskDto taskDto, String reportAgentId, String reportTaskRecordId, DataFlowEvent event) {
        if (StringUtils.isNotBlank(reportAgentId) && !Objects.equals(taskDto.getAgentId(), reportAgentId)) {
            log.warn("TaskHA event=ignore_status_report reason=agent_mismatch taskId={} taskName={} status={} event={} currentAgentId={} reportAgentId={}",
                    taskDto.getId().toHexString(), taskDto.getName(), taskDto.getStatus(), event, taskDto.getAgentId(), reportAgentId);
            return false;
        }
        if (StringUtils.isNotBlank(reportTaskRecordId)
                && StringUtils.isNotBlank(taskDto.getTaskRecordId())
                && !Objects.equals(taskDto.getTaskRecordId(), reportTaskRecordId)) {
            log.warn("TaskHA event=ignore_status_report reason=task_record_mismatch taskId={} taskName={} status={} event={} currentTaskRecordId={} reportTaskRecordId={}",
                    taskDto.getId().toHexString(), taskDto.getName(), taskDto.getStatus(), event, taskDto.getTaskRecordId(), reportTaskRecordId);
            return false;
        }
        return true;
    }

    /**
     * 里程碑信息， 结构迁移信息， 全量同步信息，增量同步信息
     * 里程碑信息为子任务表中的里程碑信息， 结构迁移与全量同步保存在节点运行中间状态表中。 增量同步信息保存在
     *
     * @param id   任务id
     * @param endTime 前一次查询到的数据的结束时间， 本次查询应该为查询结束时间之后的数据， 为空则查询全部
     */
    public RunTimeInfo runtimeInfo(ObjectId id, Long endTime, UserDetail user) {
        log.debug("query task runtime info, task id = {}, endTime = {}, user = {}", id, endTime, user);

        //查询子任务是否存在
        TaskDto TaskDto = findById(id, user);
        if (TaskDto == null) {
            return null;
        }
        //查询所有的里程碑信息
        List<Milestone> milestones = new ArrayList<>();
        if (CollectionUtils.isNotEmpty(TaskDto.getMilestones())) {
            milestones.addAll(TaskDto.getMilestones());
        }
        RunTimeInfo runTimeInfo = new RunTimeInfo();
        runTimeInfo.setMilestones(milestones);

        log.debug("runtime info ={}", runTimeInfo);
        return runTimeInfo;
    }

    public void updateNode(ObjectId objectId, String nodeId, Document param, UserDetail user) {
        checkExistById(objectId, user);
        rejectGenericShareCacheDagWrite(null, Query.query(Criteria.where("_id").is(objectId)), user);
        Criteria criteria = Criteria.where("_id").is(objectId).and(DAG_NODES).elemMatch(Criteria.where("id").is(nodeId));
        Document nodeUpdate = new Document();
        param.forEach((operator, changes) -> {
            if (!Set.of("$set", "$setOnInsert", "$unset").contains(operator) || !(changes instanceof Document fields)) {
                throw new IllegalArgumentException("Unsupported task node update operator");
            }
            Document qualified = new Document();
            fields.forEach((field, value) -> {
                String fieldPath = "dag.nodes.$." + field;
                if (changesCacheNodeTypeOrRevision(fieldPath, value)) {
                    throw new BizException("Task.ShareCacheUseDedicatedUpdate");
                }
                qualified.put(fieldPath, value);
            });
            nodeUpdate.put(operator, qualified);
        });
        update(new Query(criteria), Update.fromDocument(nodeUpdate), user);
    }


    public void updateSyncProgress(ObjectId taskId, Document document) {
        if (document == null || document.isEmpty()) {
            return;
        }
        Criteria criteria = Criteria.where("_id").is(taskId);
        Update update = new Update();
        document.forEach((k, v) -> update.set("attrs.syncProgress." + k, v));
        update(new Query(criteria), update);
    }

    @Override
    public void updateSyncProgress(ObjectId taskId, Document document, Long runEpoch) {
        if (runEpoch == null) {
            updateSyncProgress(taskId, document);
            return;
        }
        if (document == null || document.isEmpty()) {
            return;
        }
        Criteria criteria = Criteria.where("_id").is(taskId).and("attrs.throttleRunEpoch").is(runEpoch);
        Update update = new Update();
        document.forEach((k, v) -> update.set("attrs.syncProgress." + k, v));
        UpdateResult result = update(new Query(criteria), update);
        if (result == null || result.getMatchedCount() == 0) {
            throw new BizException(ThrottleConstants.ERR_STALE_RUN_EPOCH,
                    "Stale run epoch " + runEpoch + " for task " + taskId);
        }
    }
    public void updateDelayTime(ObjectId taskId, long delayTime) {
        Criteria criteria = Criteria.where("_id").is(taskId);
        Update update = new Update().set("delayTime", delayTime);
        update(new Query(criteria), update);
    }

    @Override
    public void updateTaskIncrementDelayAlarm(ObjectId taskId, Long taskIncrementDelay, Long taskIncrementDelayThreshold) {
        Criteria criteria = Criteria.where("_id").is(taskId).and(STATUS).is(TaskDto.STATUS_RUNNING);
        Update update = new Update()
                .set(TASK_INCREMENT_DELAY, taskIncrementDelay)
                .set(TASK_INCREMENT_DELAY_THRESHOLD, taskIncrementDelayThreshold);
        update(new Query(criteria), update);
    }

    @Override
    public void checkSourceTimeDifference(TaskDto taskDto,UserDetail userDetail) {
        DAG dag = taskDto.getDag();
        if(null != dag){
           Set<String> connectionIds = dag.getSourceNodes().stream().filter(node -> node instanceof DataParentNode)
                   .map(node -> ((DataParentNode<?>) node).getConnectionId()).collect(Collectors.toSet());
           if(CollectionUtils.isNotEmpty(connectionIds)){
               Query query = new Query(Criteria.where("_id").in(connectionIds));
               query.fields().include("timeDifference");
               List<DataSourceEntity> dataSourceEntities = dataSourceService.findAll(query, userDetail);
               Long timeDifference = dataSourceEntities.stream().map(DataSourceEntity::getTimeDifference).filter(Objects::nonNull).max(Comparator.comparing(x -> x)).orElse(null);
               taskDto.setTimeDifference(timeDifference);
           }

        }
    }


    public void increaseClear(ObjectId taskId, String srcNode, String tgtNode, UserDetail user) {
        //清理只需要清楚syncProgress数据就行
        TaskDto TaskDto = checkExistById(taskId, user, ATTRS);
        clear(srcNode, tgtNode, user, TaskDto);

    }

    protected void clear(String srcNode, String tgtNode, UserDetail user, TaskDto TaskDto) {
        Map<String, Object> attrs = TaskDto.getAttrs();
        Object syncProgress = attrs.get(SYNC_PROGRESS);
        if (syncProgress == null) {
            return;
        }

        Map syncProgressMap = (Map) syncProgress;
        List<String> key = Lists.newArrayList(srcNode, tgtNode);

        syncProgressMap.remove(JsonUtil.toJsonUseJackson(key));

        Update update = Update.update(ATTRS, attrs);
        //不需要刷新主任状态， 所以调用super, 本来中重新的自带刷新主任务状态
        super.updateById(TaskDto.getId(), update, user);
    }

    public void increaseBacktracking(ObjectId taskId, String srcNode, String tgtNode, TaskDto.SyncPoint point, UserDetail user) {
        TaskDto taskDto = checkExistById(taskId, user, "parentId", ATTRS, "dag", SYNC_POINTS);
        clear(srcNode, tgtNode, user, taskDto);


        //更新主任务中的syncPoints时间点
        DAG dag = taskDto.getDag();
        Node node = dag.getNode(tgtNode);
        if (node instanceof DataParentNode) {
            List<TaskDto.SyncPoint> syncPoints = taskDto.getSyncPoints();
            if (CollectionUtils.isEmpty(syncPoints)) {
                syncPoints = new ArrayList<>();
            }

            boolean exist = false;
            TaskDto.SyncPoint syncPoint = new TaskDto.SyncPoint();
            for (TaskDto.SyncPoint item : syncPoints) {
                if (node.getId().equals(item.getNodeId())) {
                    syncPoint = item;
                    exist = true;
                    break;
                }
            }
            syncPoint.setPointType(point.getPointType());
            syncPoint.setDateTime(point.getDateTime());
            syncPoint.setTimeZone(point.getTimeZone());
            syncPoint.setNodeId(node.getId());
            syncPoint.setNodeName(node.getName());
            syncPoint.setConnectionId(((DataParentNode<?>) node).getConnectionId());

            if (exist) {
                Criteria criteriaPoint = Criteria.where("_id").is(taskDto.getId()).and(SYNC_POINTS)
                        .elemMatch(Criteria.where("nodeId").is(node.getId()));
                Update update = Update.update("syncPoints.$", syncPoint);
                //更新内嵌文档
                update(new Query(criteriaPoint), update);
            } else {
                syncPoints.add(syncPoint);
                Criteria criteriaPoint = Criteria.where("_id").is(taskDto.getId());
                Update update = Update.update(SYNC_POINTS, syncPoints);
                update(new Query(criteriaPoint), update);
            }
        }

    }

    public void startPlanMigrateDagTask() {
        Criteria migrateCriteria = Criteria.where(STATUS).is(TaskDto.STATUS_WAIT_START)
                .and(PLAN_START_DATE_FLAG).is(true)
                .and("crontabScheduleMsg").is(null)
                .and("planStartDate").lte(DateUtil.current());
        Query taskQuery = new Query(migrateCriteria);
        List<TaskDto> taskList = findAll(taskQuery);
        if (CollectionUtils.isNotEmpty(taskList)) {
            taskList = taskList.stream().filter(t -> Objects.nonNull(t.getTransformed()) && t.getTransformed())
                    .collect(Collectors.toList());

            List<String> userIdList = taskList.stream().map(TaskDto::getUserId).distinct().collect(Collectors.toList());
            List<UserDetail> userList = userService.getUserByIdList(userIdList);

            Map<String, UserDetail> userMap = new HashMap<>();
            if (CollectionUtils.isNotEmpty(userList)) {
                userMap = userList.stream().collect(Collectors.toMap(UserDetail::getUserId, Function.identity()));
            }

            Map<String, UserDetail> finalUserMap = userMap;
            for (TaskDto taskDto : taskList) {
							UserDetail userDetail = finalUserMap.get(taskDto.getUserId());
							try {
								start(taskDto, userDetail, "11");
								//启动过后，应该更新掉这个自动启动计划
								Update unset = new Update().unset(PLAN_START_DATE_FLAG).unset("planStartDate");
								updateById(taskDto.getId(), unset, finalUserMap.get(taskDto.getUserId()));
							} catch (Exception e) {
								log.warn("Start plan migrate task Failed: {}", e.getMessage(), e);
								stateMachineService.executeAboutTask(taskDto, DataFlowEvent.ERROR, userDetail);
								if (e instanceof TapCodeException) {
									monitoringLogsService.startTaskErrorStackTrace(taskDto, userDetail, e, Level.ERROR);
								} else {
									monitoringLogsService.startTaskErrorStackTrace(taskDto, userDetail, new BizException("Task.PlanStart.Failed", e), Level.ERROR);
								}
							}
						}
        }
    }

    public void startPlanCronTask() {
        Criteria migrateCriteria = Criteria.where(CRONTAB_EXPRESSION_FLAG).is(true)
                .and("type").in(ParentTaskDto.TYPE_INITIAL_SYNC, ParentTaskDto.TYPE_INITIAL_SYNC_CDC)
                .and("crontabExpression").exists(true)
                .and(IS_DELETED).is(false)
                .andOperator(Criteria.where(STATUS).nin(TaskDto.STATUS_EDIT,TaskDto.STATUS_STOPPING,
                        TaskDto.STATUS_RENEWING,TaskDto.STATUS_DELETING,TaskDto.STATUS_SCHEDULING,
                        TaskDto.STATUS_DELETE_FAILED));
        Query taskQuery = new Query(migrateCriteria);
        List<TaskDto> taskList = findAll(taskQuery);
        if (CollectionUtils.isNotEmpty(taskList)) {
            taskList = taskList.stream().filter(t -> Objects.nonNull(t.getTransformed()) && t.getTransformed())
                    .collect(Collectors.toList());
            log.info("Total cron task:{}", taskList.size());
            int error = 0;
            int success = 0;
            for (TaskDto taskDto : taskList) {
                try {
                    scheduleService.executeTask(taskDto);
                    success = success + 1;
                } catch (Exception e) {
                    log.error("Cron task error name:{},id:{}, msg:{}", taskDto.getName(), taskDto.getId(), e.getMessage());
                    error = error + 1;
                }
            }
            log.info("Success sum:{},error sum:{}", success, error);
        }
    }

    public TaskDto findByCacheName(String cacheName, UserDetail user) {
        Criteria taskCriteria = Criteria.where(DAG_NODES).elemMatch(Criteria.where(CATALOG).is("memCache").and("cacheName").is(cacheName)).and(IS_DELETED).is(false);
        Query query = new Query(taskCriteria);

        return findOne(query, user);
    }

    private TaskDto checkDagWrite(TaskDto taskDto, UserDetail user) {
        TaskDto oldTask = checkExistById(taskDto.getId(), user);
        rejectGenericShareCacheDagWrite(taskDto, Query.query(Criteria.where("_id").is(taskDto.getId())), user);
        return oldTask;
    }

    @Override
    public void saveTransformerHistory(TransformerWsMessageResult result, UserDetail user, boolean saveDagHistory) {
        TaskDto task = new TaskDto();
        task.setId(MongoUtils.toObjectId(result.getTaskId()));
        task.setDag(result.getDag());
        // transformerResult itself persists metadata and the DAG. Validate before either write.
        TaskDto oldTask = checkDagWrite(task, user);
        if (saveDagHistory) {
            // File refresh callbacks manage their own publication. Only legacy DAGs use the pre-write snapshot.
            transformSchemaService.transformerResultWithHistoryV2(user, result,
                    () -> taskUpdateDagService.updateDag(task, oldTask, user, true));
        } else {
            transformSchemaService.transformerResult(user, result, true);
        }
    }

    @Override
    public void updateDag(TaskDto taskDto, UserDetail user, boolean saveHistory) {
        TaskDto oldTask = checkDagWrite(taskDto, user);
        taskUpdateDagService.updateDag(taskDto, oldTask, user, saveHistory);
    }

    public TaskDto findByVersionTime(String id, Long time) {
        Criteria criteria = Criteria.where(TASK_ID).is(id);
        criteria.and(TM_CURRENT_TIME).is(time);

        Query query = new Query(criteria);

        TaskDto dDlTaskHistories = repository.getMongoOperations().findOne(query, TaskHistory.class, "DDlTaskHistories");

        if (dDlTaskHistories == null) {
            dDlTaskHistories = findById(MongoUtils.toObjectId(id));
        } else {
            dDlTaskHistories.setId(MongoUtils.toObjectId(id));
        }
        return dDlTaskHistories;
    }

    /**
     *
     * @param time 最近时间戳
     * @return
     */
    public void clean(String taskId, Long time) {
        Criteria criteria = Criteria.where(TASK_ID).is(taskId);
        criteria.and(TM_CURRENT_TIME).gt(time);

        Query query = new Query(criteria);
        repository.getMongoOperations().remove(query, "DDlTaskHistories");

        //清理模型
        //MetaDataHistoryService historyService = SpringContextHelper.getBean(MetaDataHistoryService.class);
        historyService.clean(taskId, time);
    }

    public Map<String, Object> totalAutoInspectResultsDiffTables(IdParam param) {
        String taskId = param.getId();
        Assert.notBlank(taskId, "id not blank");

        Map<String, Object> data = new HashMap<>();

        TaskDto taskDto = findByTaskId(new ObjectId(taskId), AutoInspectConstants.AUTO_INSPECT_PROGRESS_PATH);
        if (null != taskDto) {
            AutoInspectProgress progress = AutoInspectUtil.toAutoInspectProgress(taskDto.getAttrs());
            if (null != progress) {
                data.put("totals", progress.getTableCounts());
                data.put("ignore", progress.getTableIgnore());
                Map<String, Object> map = taskAutoInspectResultsService.totalDiffTables(taskId);
                if (null != map) {
                    data.put("diffTables", map.get("tables"));
                    data.put("diffRecords", map.get("totals"));
                }
            }
        }
        return data;
    }

    public void updateTaskLogSetting(String taskId, LogSettingParam logSettingParam, UserDetail userDetail) {
        ObjectId taskObjectId = new ObjectId(taskId);
        TaskDto task = findById(taskObjectId);
        if (null == task) {
            throw new BizException(TASK_NOT_FOUND, "The task does not exist");
        }

        Map<String, Object> logSetting = task.getLogSetting();
        if (null == logSetting) {
            logSetting = new HashMap<>();
        }

        String level = logSettingParam.getLevel();
        logSetting.put("level", level);
        if (level.equalsIgnoreCase("DEBUG")) {
            logSetting.put("recordCeiling", logSettingParam.getRecordCeiling());
            logSetting.put("intervalCeiling", logSettingParam.getIntervalCeiling());
            logSetting.put("query", logSettingParam.getQuery());
        }

        Update update = new Update();
        update.set("logSetting", logSetting);
        updateById(taskObjectId, update, userDetail);
    }

    public void stopTaskIfNeedByAgentId(String agentId, UserDetail userDetail) {
        Query query = Query.query(Criteria.where(AGENT_ID).is(agentId).and(STATUS).is(TaskDto.STATUS_STOPPING));
        query.fields().include("_id");
        List<TaskDto> needStopTasks = findAllDto(query, userDetail);
        for (TaskDto needStopTask : needStopTasks) {
            stopped(needStopTask.getId(), userDetail);
        }
    }


    public List<TaskDto> getTaskStatsByTableNameOrConnectionId(String connectionId, String tableName, UserDetail userDetail) {
        if (StringUtils.isBlank(connectionId)) {
            throw new BizException(ILLEGAL_ARGUMENT, CONNECTION_ID);
        }
        Criteria criteria = new Criteria();
        // tableName 不为空根据表查询。否则根据连接查询
        criteria.and(DAG_NODES_CONNECTION_ID).is(connectionId).and(IS_DELETED).ne(true);
        if (StringUtils.isNotBlank(tableName)) {
            criteria.orOperator(new Criteria().and("dag.nodes.tableName").is(tableName),
                    new Criteria().and("dag.nodes.tableNames").is(tableName),
                    new Criteria().and("dag.nodes.syncObjects.objectNames").is(tableName)
            );
        }
        Query query = Query.query(criteria);
        List<TaskDto> tasks = findAll(query);
        if (CollectionUtils.isEmpty(tasks) || (userDetail != null && userDetail.isRoot())) {
            return tasks;
        }
        if (userDetail == null) {
            return Collections.emptyList();
        }
        if (objectAccessGuard != null) {
            Set<ObjectId> visibleIds = objectAccessGuard.filterVisibleTaskIds(userDetail, tasks);
            return tasks.stream()
                    .filter(t -> t.getId() != null && visibleIds.contains(t.getId()))
                    .collect(Collectors.toList());
        }
        return tasks.stream()
                .filter(t -> Objects.equals(userDetail.getUserId(), t.getUserId()))
                .collect(Collectors.toList());
    }

    public TableStatusInfoDto getTableStatus(String connectionId, String tableName, UserDetail userDetail) {
        if (StringUtils.isBlank(connectionId)) {
            throw new BizException(ILLEGAL_ARGUMENT, CONNECTION_ID);
        }
        if (StringUtils.isBlank(tableName)) {
            throw new BizException(ILLEGAL_ARGUMENT, TABLE_NAME);
        }
        TableStatusInfoDto tableStatusInfoDto = new TableStatusInfoDto();
        tableStatusInfoDto.setUpstreamTableStatus(new ArrayList<>());
        Criteria criteria = new Criteria();
        // tableName 不为空根据表查询。否则根据连接查询
        criteria.and(DAG_NODES_CONNECTION_ID).is(connectionId).and(IS_DELETED).ne(true);
        criteria.orOperator(new Criteria().and("dag.nodes.tableName").is(tableName),
                new Criteria().and("dag.nodes.tableNames").in(tableName),
                new Criteria().and("dag.nodes.syncObjects.objectNames").in(tableName));
        Query query = Query.query(criteria);
        List<TaskDto> list = findAll(query);
        String taskSuccessStatus = "";
        String taskErrorStatus = "";
        String taskEditStatus = "";
        boolean exist = false;
        String tableStatus="";
        String taskId="";
        for (TaskDto taskDto : list) {
            if (judgeTargetNode(taskDto, tableName)) {
                exist = true;
                if (TaskDto.STATUS_RUNNING.equals(taskDto.getStatus())
                        || TaskDto.STATUS_COMPLETE.equals(taskDto.getStatus())) {
                    taskSuccessStatus =TableStatusEnum.STATUS_NORMAL.getValue();
                    taskId= String.valueOf(taskDto.getId());
                    break;
                } else {
                    if (StringUtils.equalsAny(taskDto.getStatus(), TaskDto.STATUS_EDIT, TaskDto.STATUS_WAIT_START, TaskDto.STATUS_WAIT_RUN,
                            TaskDto.STATUS_SCHEDULING)) {
                        taskEditStatus = TableStatusEnum.STATUS_DRAFT.getValue();
                    } else {
                        taskErrorStatus = TableStatusEnum.STATUS_ERROR.getValue();
                    }
                }
            }
        }
        if (!exist) {
            tableStatus=TableStatusEnum.STATUS_DRAFT.getValue();
            tableStatusInfoDto.setStatus(tableStatus);
            return tableStatusInfoDto;
        }
        List<LinkedList<LineageTask>> lineageTasks = new ArrayList<>();
        try{
            Graph<Node, Edge> graph = analyzerService.analyzeTable(connectionId, tableName, LineageType.UPSTREAM);
            graph.getSources().forEach(source -> {
                dfsEdge(graph, source, new LinkedList<>(), lineageTasks);
            });
        }catch (Exception e){
            log.warn("getTaskStatsByTableNameOrConnectionId error", e);
        }

        if (StringUtils.isNotEmpty(taskSuccessStatus)) {
            if(judgeTargetInspect(connectionId, tableName, userDetail)){
                tableStatus = TableStatusEnum.STATUS_NORMAL.getValue();
                measurementServiceV2.queryTableMeasurement(taskId,tableStatusInfoDto);
                long totalMaxDelay = 0L;
                Map<String,Long> taskDelayMap =  new HashMap<>();
                List<String> maxDelayTaskIds = new ArrayList<>();
                for(LinkedList<LineageTask> linkLineageTask : lineageTasks){
                    long linkDelay = 0L;
                    List<String> linkDelayTaskIds = new ArrayList<>();
                    for (LineageTask lineageTask : linkLineageTask) {
                        TableStatusInfoDto upstreamTableStatusInfoDto = new TableStatusInfoDto();
                        upstreamTableStatusInfoDto.setTaskId(lineageTask.getId());
                        upstreamTableStatusInfoDto.setTaskName(lineageTask.getName());
                        upstreamTableStatusInfoDto.setSyncType(lineageTask.getSyncType());

                        if(TaskDto.STATUS_RUNNING.equals(lineageTask.getStatus())){
                            upstreamTableStatusInfoDto.setStatus(TableStatusEnum.STATUS_NORMAL.getValue());
                            Long cdcDelayTime;
                            if(taskDelayMap.containsKey(lineageTask.getId())){
                                cdcDelayTime = taskDelayMap.get(lineageTask.getId());
                            }else{
                                measurementServiceV2.queryTableMeasurement(lineageTask.getId(), upstreamTableStatusInfoDto);
                                taskDelayMap.put(lineageTask.getId(),upstreamTableStatusInfoDto.getCdcDelayTime());
                                cdcDelayTime = upstreamTableStatusInfoDto.getCdcDelayTime();
                            }
                            if(null != cdcDelayTime){
                                linkDelay = linkDelay + cdcDelayTime;
                                linkDelayTaskIds.add(lineageTask.getId());
                            }
                        } else if(StringUtils.equalsAny(lineageTask.getStatus(), TaskDto.STATUS_EDIT, TaskDto.STATUS_WAIT_START, TaskDto.STATUS_WAIT_RUN,
                                TaskDto.STATUS_SCHEDULING)) {
                            upstreamTableStatusInfoDto.setStatus(TableStatusEnum.STATUS_DRAFT.getValue());
                        } else {
                            upstreamTableStatusInfoDto.setStatus(TableStatusEnum.STATUS_ERROR.getValue());
                        }
                        if(null != upstreamTableStatusInfoDto.getCdcDelayTime()){
                            tableStatusInfoDto.getUpstreamTableStatus().add(upstreamTableStatusInfoDto);
                        }
                    }
                    if(linkDelay > totalMaxDelay){
                        totalMaxDelay = linkDelay;
                        maxDelayTaskIds = linkDelayTaskIds;
                    }
                }
                tableStatusInfoDto.setCdcDelayTime(totalMaxDelay);
                List<String> finalMaxDelayTaskIds = maxDelayTaskIds;
                tableStatusInfoDto.getUpstreamTableStatus().forEach(upstreamTableStatusInfoDto -> {
                    if(finalMaxDelayTaskIds.contains(upstreamTableStatusInfoDto.getTaskId())){
                        upstreamTableStatusInfoDto.setOnDelayPath(true);
                    }
                });
            }else {
                tableStatus = TableStatusEnum.STATUS_ERROR.getValue();
            }
            tableStatusInfoDto.setStatus(tableStatus);
            return tableStatusInfoDto;
        }
        tableStatus =  StringUtils.isNotEmpty(taskErrorStatus) ? taskErrorStatus : taskEditStatus;
        tableStatusInfoDto.setStatus(tableStatus);
        return tableStatusInfoDto;
    }

    public void dfsEdge(
            Graph<Node, Edge> graph,
            String node,
            LinkedList<LineageTask> edgePath,
            List<LinkedList<LineageTask>> result
    ) {
        Collection< io.github.openlg.graphlib.Edge> outEdges = graph.outEdges(node);
        if (outEdges == null || outEdges.isEmpty()) {
            result.add(new LinkedList<>(edgePath));
            return;
        }
        for (io.github.openlg.graphlib.Edge edge : outEdges) {
            Edge finalEdge = graph.getEdge(edge);
            if (MapUtils.isNotEmpty(finalEdge.getAttrs()) && finalEdge.getAttrs().containsKey("tasks")) {
                Map<String,LineageTask> tasks = (Map<String, LineageTask>) finalEdge.getAttrs().get("tasks");
                List<LineageTask> lineageTaskList = tasks.values().stream().toList();
                edgePath.addLast(lineageTaskList.get(0));
            }
            dfsEdge(graph, edge.getTarget(), edgePath, result);
            edgePath.removeLast();
        }
    }

    public boolean judgeTargetInspect(String connectionId, String tableName, UserDetail userDetail) {
        Criteria criteriaInspect = new Criteria();
        // tableName 不为空根据表查询。否则根据连接查询
        criteriaInspect.and("stats.target.connectionId").is(connectionId);
        criteriaInspect.and("stats.target.table").is(tableName);
        Query queryInspect = Query.query(criteriaInspect);
        queryInspect.with(Sort.by(CREATE_TIME).descending());
        InspectResultDto inspectResultDto = inspectResultService.findOne(queryInspect,userDetail);
        if (inspectResultDto == null) {
            return true;
        }
        List<Stats> statsList = inspectResultDto.getStats();
        if (CollectionUtils.isNotEmpty(statsList)) {
            for (Stats stats : statsList) {
                Source target = stats.getTarget();
                if (connectionId.equals(target.getConnectionId()) && tableName.equals(target.getTable())) {
                    if (StringUtils.equalsAny(stats.getStatus(), FAILED.name(),
                            ERROR.name())) {
                        return false;
                    } else if (StringUtils.equalsAny(stats.getStatus(), DONE.name(),
                            PASSED.name())) {
                        return InspectResultEnum.PASSED.name().equals(stats.getResult());
                    } else {
                        return true;
                    }
                }
            }

        }
        return false;
    }


    public boolean judgeTargetNode(TaskDto taskDto, String tableName) {
        List<Edge> edges = taskDto.getDag().getEdges();
        if (CollectionUtils.isNotEmpty(edges)) {
            for (Edge edge : edges) {
                String target = edge.getTarget();
                List<Node> nodeList = taskDto.getDag().getNodes();
                if (CollectionUtils.isNotEmpty(nodeList)) {
                    for (Node node : nodeList) {
                        if (node instanceof DatabaseNode) {
                            boolean tableNameExist = false;
                            DatabaseNode nodeTemp = (DatabaseNode) node;
                            if (nodeTemp.getSyncObjects() != null) {
                                for (SyncObjects syncObjects : nodeTemp.getSyncObjects()) {
                                    if (syncObjects.getObjectNames().contains(tableName)) {
                                        tableNameExist = true;
                                        break;
                                    }
                                }
                            }
                            if (((CollectionUtils.isNotEmpty(nodeTemp.getTableNames()) && nodeTemp.getTableNames().contains(tableName))
                                    || tableNameExist)
                                    && node.getId().equals(target)) {
                                return true;
                            }
                        } else if (node instanceof TableNode) {
                            TableNode tableNode = (TableNode) node;
                            if (StringUtils.isNotEmpty(tableNode.getTableName()) &&
                                    tableNode.getTableName().equals(tableName)
                                    && node.getId().equals(target)) {
                                return true;
                            }
                        }
                    }
                }
            }
        }
        return false;
    }


    public List<TaskDto> findHeartbeatByConnectionId(String connectionId, String... includeFields) {
        Query query = Query.query(Criteria.where(DAG_NODES_CONNECTION_ID).is(connectionId)
                .and(SYNC_TYPE).is(TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                .and(IS_DELETED).is(false)
                .and(STATUS).nin(TaskDto.STATUS_DELETING, TaskDto.STATUS_DELETE_FAILED)
        );
        if (null != includeFields && includeFields.length > 0) {
            query.fields().include(includeFields);
        }

        return findAll(query);
    }

    public TaskDto findHeartbeatByTaskId(String taskId, String... includeFields) {
        Query query = Query.query(Criteria.where(ConnHeartbeatUtils.TASK_RELATION_FIELD).is(taskId)
                .and(SYNC_TYPE).is(TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                .and(IS_DELETED).is(false)
        );
        if (null != includeFields && includeFields.length > 0) {
            query.fields().include(includeFields);
        }

        return findOne(query);
    }

    @Override
    public Boolean getHeartbeatTaskRunningByTaskId(String taskId) {
        if (StringUtils.isBlank(taskId)) {
            return null;
        }
        Map<String, Boolean> result = batchGetHeartbeatTaskRunningByTaskIds(Collections.singletonList(taskId));
        return result.get(taskId);
    }

    @Override
    public Map<String, Boolean> batchGetHeartbeatTaskRunningByTaskIds(List<String> taskIds) {
        if (CollectionUtils.isEmpty(taskIds)) {
            return Collections.emptyMap();
        }
        LinkedHashSet<String> uniqueTaskIds = taskIds.stream()
                .filter(StringUtils::isNotBlank)
                .collect(Collectors.toCollection(LinkedHashSet::new));
        if (CollectionUtils.isEmpty(uniqueTaskIds)) {
            return Collections.emptyMap();
        }
        Map<String, Optional<Boolean>> loadedValues = loadHeartbeatTaskRunning(new ArrayList<>(uniqueTaskIds));
        Map<String, Boolean> result = new LinkedHashMap<>();
        uniqueTaskIds.forEach(taskId -> result.put(taskId, loadedValues.getOrDefault(taskId, Optional.empty()).orElse(null)));
        return result;
    }

    @Override
    public void appendHeartbeatTaskRunning(TaskDto taskDto) {
        if (taskDto == null || taskDto.getId() == null) {
            return;
        }
        taskDto.setHeartbeatTaskRunning(getHeartbeatTaskRunningByTaskId(taskDto.getId().toHexString()));
    }

    @Override
    public void appendHeartbeatTaskRunning(List<TaskDto> taskDtos) {
        if (CollectionUtils.isEmpty(taskDtos)) {
            return;
        }
        List<TaskDto> validTasks = taskDtos.stream()
                .filter(Objects::nonNull)
                .filter(taskDto -> taskDto.getId() != null)
                .collect(Collectors.toList());
        if (CollectionUtils.isEmpty(validTasks)) {
            return;
        }
        Map<String, Boolean> heartbeatTaskRunningMap = batchGetHeartbeatTaskRunningByTaskIds(validTasks.stream()
                .map(taskDto -> taskDto.getId().toHexString())
                .collect(Collectors.toList()));
        validTasks.forEach(taskDto -> taskDto.setHeartbeatTaskRunning(
                heartbeatTaskRunningMap.get(taskDto.getId().toHexString())
        ));
    }

    private Map<String, Optional<Boolean>> loadHeartbeatTaskRunning(List<String> taskIds) {
        Map<String, Optional<Boolean>> result = new LinkedHashMap<>();
        taskIds.forEach(taskId -> result.put(taskId, Optional.empty()));

        Query query = Query.query(Criteria.where(ConnHeartbeatUtils.TASK_RELATION_FIELD).in(taskIds)
                .and(SYNC_TYPE).is(TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                .and(IS_DELETED).is(false));
        query.fields().include(ConnHeartbeatUtils.TASK_RELATION_FIELD, STATUS);

        List<TaskDto> heartbeatTasks = findAll(query);
        if (CollectionUtils.isEmpty(heartbeatTasks)) {
            return result;
        }

        Set<String> taskIdSet = new HashSet<>(taskIds);
        for (TaskDto heartbeatTask : heartbeatTasks) {
            boolean running = isHeartbeatTaskRunning(heartbeatTask.getStatus());
            if (CollectionUtils.isEmpty(heartbeatTask.getHeartbeatTasks())) {
                continue;
            }
            for (String relatedTaskId : heartbeatTask.getHeartbeatTasks()) {
                if (!taskIdSet.contains(relatedTaskId)) {
                    continue;
                }
                if (!running) {
                    result.put(relatedTaskId, Optional.of(false));
                } else if (!result.getOrDefault(relatedTaskId, Optional.empty()).isPresent()) {
                    result.put(relatedTaskId, Optional.of(true));
                }
            }
        }
        return result;
    }

    private boolean isHeartbeatTaskRunning(String status) {
        return ConnHeartbeatUtils.isTaskRunningStatus(status);
    }

    public int deleteHeartbeatByConnId(UserDetail user, String connId) {
        int deleteSize = 0;
        List<TaskDto> heartbeatTasks = findHeartbeatByConnectionId(connId, "_id", STATUS, IS_DELETED);
        if (null != heartbeatTasks) {
            TaskDto statusDto;
            for (TaskDto dto : heartbeatTasks) {
                statusDto = dto;
                do {
                    if (TaskDto.STATUS_RUNNING.equals(statusDto.getStatus())) {
                        pause(statusDto.getId(), user, false);
                    } else if (!TaskDto.STATUS_STOPPING.equals(statusDto.getStatus())) {
                        break;
                    }
                    try {
                        Thread.sleep(500);
                    } catch (InterruptedException e) {
                        throw new RuntimeException("Delete heartbeat task failed");
                    }
                    statusDto = findByTaskId(dto.getId(), STATUS);
                } while (null != statusDto);

                remove(dto.getId(), user);
                deleteSize++;
            }
        }
        return deleteSize;
    }


    public int runningTaskNum(String processId, UserDetail userDetail) {
        long workNum = count(Query.query(Criteria.where(AGENT_ID).is(processId)
                .and(IS_DELETED).ne(true).and(SYNC_TYPE).in(TaskDto.SYNC_TYPE_SYNC, TaskDto.SYNC_TYPE_MIGRATE)
                .and(STATUS).nin(TaskDto.STATUS_DELETE_FAILED,TaskDto.STATUS_DELETING)
                        .orOperator(Criteria.where(STATUS).in(TaskDto.STATUS_RUNNING, TaskDto.STATUS_SCHEDULING, TaskDto.STATUS_WAIT_RUN),
                                Criteria.where(PLAN_START_DATE_FLAG).is(true),
                                Criteria.where(CRONTAB_EXPRESSION_FLAG).is(true)
                        )), userDetail);
        return (int) workNum;
    }

    @Override
    public TaskEntity convertToEntity(Class entityClass, BaseDto dto, String... ignoreProperties) {
        if (entityClass == null || dto == null)
            return null;
        try {
            TaskEntity entity = new TaskEntity();
            BeanUtils.copyProperties(dto, entity, AGENT_ID, START_TIME, "lastStartDate", SHARE_CDC_STOP, SHARE_CDC_STOP_MESSAGE);
            return entity;
        } catch (Exception e) {
            log.error("Convert entity " + entityClass + " failed. {}", ThrowableUtils.getStackTraceByPn(e));
        }
        return null;
    }

    @Override
    public <T extends BaseDto> T convertToDto(TaskEntity entity, Class<T> dtoClass, String... ignoreProperties) {
        T dto = super.convertToDto(entity, dtoClass, SHARE_CDC_STOP_MESSAGE);
        try {
            if (dto instanceof TaskDto) {
                TaskDto taskDto = (TaskDto) dto;
                if (null != entity.getShareCdcStop() && entity.getShareCdcStop() && StringUtils.isNotBlank(entity.getShareCdcStopMessage())) {
                    taskDto.setShareCdcStopMessage(MessageUtil.getMessage(entity.getShareCdcStopMessage()));
                }
            }
        } catch (Exception e) {
            log.error("Convert task entity to dto failed, try to use super method: {}", e.getMessage(), e);
            return super.convertToDto(entity, dtoClass, ignoreProperties);
        }
        return dto;
    }
    public int findRunningTasksByAgentId(String processId){
        if (StringUtils.isBlank(processId.trim())) throw new IllegalArgumentException("process id can not be empty");
        Query query = Query.query(Criteria.where(AGENT_ID).is(processId).and(STATUS).is("running"));
        List<TaskDto> runningTasks = findAll(query);
        return runningTasks.size();
    }

    public int runningTaskNum(UserDetail userDetail) {
        long workNum = count(Query.query(Criteria.where(IS_DELETED).ne(true)
                .and(SYNC_TYPE).in(TaskDto.SYNC_TYPE_SYNC, TaskDto.SYNC_TYPE_MIGRATE)
                .and(STATUS).nin(TaskDto.STATUS_DELETE_FAILED,TaskDto.STATUS_DELETING)
                .orOperator(Criteria.where(STATUS).in(TaskDto.STATUS_RUNNING, TaskDto.STATUS_SCHEDULING, TaskDto.STATUS_WAIT_RUN),
                        Criteria.where(PLAN_START_DATE_FLAG).is(true),
                        Criteria.where(CRONTAB_EXPRESSION_FLAG).is(true)
                )), userDetail);
        return (int) workNum;
    }

    public boolean checkCloudTaskLimit(ObjectId taskId,UserDetail user,boolean checkCurrentTask){
        if (settingsService.isCloud()) {
            TaskDto task = findByTaskId(taskId,"id",AGENT_ID,"agentTags");
            CalculationEngineVo calculationEngineVo = workerService.calculationEngine(task, user, null);
            int runningNum;
            if(checkCurrentTask){
                runningNum  = subCronOrPlanNum(task, calculationEngineVo.getRunningNum());
            }else{
                runningNum = calculationEngineVo.getRunningNum();
            }
            if (runningNum >= calculationEngineVo.getTaskLimit()) {
                return false;
            }
        }
        return true;
    }

    protected void checkUnwindProcess(DAG dag){
        if(null == dag || CollectionUtils.isEmpty(dag.getNodes()))return;
        AtomicBoolean check = new AtomicBoolean(false);
        dag.getNodes().forEach(node -> {
            if(node instanceof UnwindProcessNode) check.set(true);
        });
        if(check.get()){
            dag.getNodes().forEach(node -> {
                if(node instanceof TableNode && ((TableNode)node).getDmlPolicy() != null){
                    ((TableNode)node).getDmlPolicy().setInsertPolicy(DmlPolicyEnum.just_insert);
                }
            });
        }
    }

    @Override
    public void refreshSchemas(TaskDto taskDto, String nodeIds, String keys, UserDetail userDetail) {
        boolean hasFileSource = TransformSchemaService.hasFileSource(taskDto.getDag());
        if (hasFileSource) {
            // Even a targeted reload constructs transform parameters for the entire DAG.
            TransformSchemaService.validateFileSources(taskDto.getDag());
        } else {
            updateById(taskDto.getId(), Update.update(TaskDto.FIELD_TRANSFORM_STATUS,
                    MetadataTransformerDto.StatusEnum.running.name()), userDetail);
        }

        String taskId = taskDto.getId().toHexString();
        boolean isRefreshTaskSchema = false;
        int timeout = FileSchemaRefreshService.RELOAD_PHASE_TIMEOUT_MS;
        long beginTime = System.currentTimeMillis();
        Set<String> connIdList = new LinkedHashSet<>();
        Set<String> nodeIdList = new LinkedHashSet<>();
        if (null == nodeIds) {
            isRefreshTaskSchema = true;
            keys = Optional.ofNullable(taskDto.getDag()).map(dag -> {
                Set<String> tableNames = new LinkedHashSet<>();
                for (Node<?> node : dag.getNodes()) {
                    if (node instanceof DatabaseNode) {
                        DatabaseNode databaseNode = (DatabaseNode) node;
                        connIdList.add(databaseNode.getConnectionId());
                    } else if (node instanceof TableNode) {
                        TableNode tableNode = (TableNode) node;
                        connIdList.add(tableNode.getConnectionId());
                        String tableName = tableNode.getTableName();
                        if (StringUtils.isNotBlank(tableName)) {
                            tableNames.add(tableNode.getTableName());
                        }
                    }
                }
                if (tableNames.isEmpty()) return null;
                return String.join(",", tableNames);
            }).orElse(null);
        } else {
            nodeIdList.addAll(Arrays.asList(nodeIds.split(",")));
            Optional.ofNullable(taskDto.getDag()).ifPresent(dag -> {
                for (String nodeId : nodeIdList) {
                    Node<?> node = dag.getNode(nodeId);
                    if (node instanceof DataParentNode) {
                        connIdList.add(((DataParentNode<?>) node).getConnectionId());
                    }
                }
            });
        }
        if (connIdList.isEmpty()) return; // 没有连接不刷新模型

        // 刷新连接模型
        Map<String, ConnectionLoad> loads = new HashMap<>();
        for (String connId : connIdList) {
            DataSourceConnectionDto connDto = dataSourceService.findById(MongoUtils.toObjectId(connId));
            if (null == connDto) throw new BizException(EX_TASK_NOT_FOUND_DS, connId);
            if (hasFileSource) {
                ConnectionLoad load = new ConnectionLoad(UUID.randomUUID().toString(), beginTime + timeout);
                loads.put(connId, load);
                Map<String, Object> params = new HashMap<>();
                if (connDto.getExtParam() != null) {
                    params.putAll(connDto.getExtParam());
                }
                params.put(DataSourceConnectionDto.FILE_RELOAD_VERSION, load.version());
                connDto.setExtParam(params);
            }
            dataSourceService.sendTestConnection(connDto, true, true, keys, userDetail);
        }

        // 等待连接加载模型完成
        for (String connId : connIdList) {
            if (hasFileSource) {
                awaitFileTaskConnection(MongoUtils.toObjectId(connId), loads.get(connId));
            } else {
                wait2ConnectionsLoadFinished(taskId, MongoUtils.toObjectId(connId), beginTime, timeout, userDetail);
            }
        }

        if (hasFileSource) {
            Set<String> reloadedNodes = isRefreshTaskSchema
                    ? taskDto.getDag().getNodes().stream().map(Node::getId).collect(Collectors.toSet())
                    : nodeIdList;
            // Start the save wait only after all connections are ready.
            transformSchemaService.transformReloadedFileSchema(taskDto, userDetail, reloadedNodes,
                    System.currentTimeMillis() + timeout);
            return;
        }

        if (isRefreshTaskSchema) {
            metadataInstancesService.deleteTaskMetadata(taskId, userDetail);
        } else {
            for (String nodeId : nodeIdList) {
                metadataInstancesService.deleteLogicModel(taskId, nodeId);
            }
        }
        transformSchemaService.transformSchema(taskDto, userDetail);
    }

    record ConnectionLoad(String version, long deadline) {
        boolean finished(DataSourceConnectionDto current, long now) {
            if (now >= deadline) {
                throw new FileSchemaRefreshService.RefreshRequestException(HttpStatus.GATEWAY_TIMEOUT, "FILE_SCHEMA_LOAD_TIMEOUT");
            }
            if (current == null || DataSourceConnectionDto.STATUS_INVALID.equals(current.getStatus())) {
                throw new FileSchemaRefreshService.RefreshRequestException(HttpStatus.BAD_GATEWAY, "FILE_SCHEMA_LOAD_FAILED");
            }
            if (!version.equals(current.getSchemaVersion())) {
                return false;
            }
            if (DataSourceConnectionDto.LOAD_FIELD_STATUS_ERROR.equals(current.getLoadFieldsStatus())) {
                throw new FileSchemaRefreshService.RefreshRequestException(HttpStatus.BAD_GATEWAY, "FILE_SCHEMA_LOAD_FAILED");
            }
            return DataSourceConnectionDto.LOAD_FIELD_STATUS_FINISHED.equals(current.getLoadFieldsStatus());
        }
    }

    private void awaitFileTaskConnection(ObjectId id, ConnectionLoad load) {
        Field fields = new Field();
        fields.put(DataSourceConnectionDto.FIELD_LOAD_FIELDS_STATUS, 1);
        fields.put(DataSourceConnectionDto.FIELD_SCHEMA_VERSION, 1);
        fields.put("status", 1);
        while (!load.finished(dataSourceService.findById(id, fields), System.currentTimeMillis())) {
            try {
                Thread.sleep(Math.min(1_000, FileSchemaRefreshService.remainingReloadTime(load.deadline())));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new FileSchemaRefreshService.RefreshRequestException(HttpStatus.SERVICE_UNAVAILABLE, "FILE_SCHEMA_LOAD_INTERRUPTED");
            }
        }
    }

    @Override
    public void wait2ConnectionsLoadFinished(String taskId, ObjectId connId, long beginTime, int timeout, UserDetail userDetail) {
        wait2ConnectionsLoadFinished(taskId, connId, beginTime, timeout, userDetail,null);
    }

    @Override
    public void wait2ConnectionsLoadFinished(String taskId, ObjectId connId, long beginTime, int timeout, UserDetail userDetail, MetadataInstancesCompareDto metadataInstancesCompareDto) {
        Field fields = new Field();
        fields.put(DataSourceConnectionDto.FIELD_LOAD_FIELDS_STATUS, 1);
        fields.put(DataSourceConnectionDto.FIELD_LAST_UPDATE, 1);
        DataSourceConnectionDto newConn;
        do {
            newConn = dataSourceService.findById(connId, fields);
            if (null == newConn) {
                log.info("Task '{}' connection '{}' refresh failed, not found", taskId, connId);
                return;
            }
            if (null != newConn.getLastUpdate() && beginTime < newConn.getLastUpdate()) {
                if (!DataSourceConnectionDto.LOAD_FIELD_STATUS_LOADING.equals(newConn.getLoadFieldsStatus())) {
                    log.info("Task '{}' connection '{}' refresh failed, status={}", taskId, connId, newConn.getStatus());
                    if(metadataInstancesCompareDto != null && DataSourceConnectionDto.LOAD_FIELD_STATUS_ERROR.equals(newConn.getLoadFieldsStatus())){
                        metadataInstancesCompareDto.setStatus(MetadataInstancesCompareDto.STATUS_ERROR);
                    }
                    return;
                }
            }
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        } while (System.currentTimeMillis() - beginTime < timeout); // 30秒超时
        log.info("Task '{}' connection '{}' refresh timeout", taskId, connId);
        if(metadataInstancesCompareDto != null)metadataInstancesCompareDto.setStatus(MetadataInstancesCompareDto.STATUS_TIMEOUT);

    }

    @Override
    public List<MergeTablePropertiesInfo> getMergeTaskCacheManager(String taskId, String nodeId,UserDetail userDetail,Boolean check){
        Field field = new Field();
        field.put("dag", true);
        field.put("name", true);
        field.put("status", true);
        field.put("agentId",true);
        field.put("attrs",true);
        TaskDto taskDto = findById(MongoUtils.toObjectId(taskId),field,userDetail);
        if(!checkMergeTableTask(taskDto))return new ArrayList<>();
        DAG dag = taskDto.getDag();
        List<MergeTablePropertiesInfo> mergeTablePropertiesInfos = new ArrayList<>();
        if(dag.getNode(nodeId) instanceof MergeTableNode mergeTableNode){
            if(StringUtils.isBlank(mergeTableNode.getExternalStorageId()))return new ArrayList<>();
            ExternalStorageDto externalStorageDto = externalStorageService.findNotCheckById(mergeTableNode.getExternalStorageId());
            if(null == externalStorageDto)return new ArrayList<>();
            Map<String, List<MergeTableProperties>> lookupMap = new HashMap<>();
            MergeTablePropertiesUtil.initLookupMergeProperties(mergeTableNode.getMergeProperties(),lookupMap);
            Map<String, String> needCacheIdListMap = new HashMap<>();
            for (List<MergeTableProperties> lookupList : lookupMap.values()) {
                needCacheIdListMap.putAll(lookupList.stream().collect(Collectors.toMap(MergeTableProperties::getId, MergeTableProperties::getTableName)));
            }
            String memoyName = "HazelcastMergeNode_" + taskDto.getName() +"_" + mergeTableNode.getName() + "_CacheStatistics";
            DataMap result;
            try {
                result = callEngineRpc(taskDto.getAgentId(),DataMap.class,"MemoryService","mergeCacheManager",new Object[]{Arrays.asList(memoyName),needCacheIdListMap,taskDto.getStatus().equals(TaskDto.STATUS_RUNNING),externalStorageDto,null,null});
            }catch (Throwable e){
                return new ArrayList<>();
            }
            for(Map.Entry<String, Object> entry : result.entrySet()){
                JSONArray array = (JSONArray) entry.getValue();
                List<CacheStatistics> cacheStatisticsList = JSON.parseArray(array.toJSONString(), CacheStatistics.class);
                MergeTableProperties targetProperty = MergeTablePropertiesUtil.findMergeTablePropertiesById(mergeTableNode.getMergeProperties(), entry.getKey());
                MergeTablePropertiesInfo mergeTablePropertiesInfo = new MergeTablePropertiesInfo();
                mergeTablePropertiesInfo.setCacheStatisticsList(cacheStatisticsList);
                mergeTablePropertiesInfo.setMergeTablePropertiesId(entry.getKey());
                mergeTablePropertiesInfo.setCacheRebuildStatus(targetProperty.getCacheRebuildStatus());
                mergeTablePropertiesInfo.setTableName(targetProperty.getTableName());
                mergeTablePropertiesInfo.setMergeNodeId(nodeId);
                mergeTablePropertiesInfos.add(mergeTablePropertiesInfo);
            }
            if(check && taskDto.hashMergeTableCacheIdList()){
                List<String> rebuildMergeTablePropertiesIdList = new ArrayList<>();
                Map<String,List<Map<String, String>>> cacheIdsMap = (Map<String,List<Map<String, String>>>) taskDto.getAttrs().get("mergeTableCacheIdList");
                Map<String,List<String>> newCacheIdsMap = MergeTablePropertiesUtil.getMergeTablePropertiesIdList(dag);
                if(MapUtils.isNotEmpty(cacheIdsMap) && MapUtils.isNotEmpty(newCacheIdsMap)){
                    List<String> cacheIds = cacheIdsMap.values().stream().map(cacheIdList -> cacheIdList.stream().map(map -> map.get("id")).toList()).flatMap(Collection::stream).toList();
                    for(Map.Entry<String, List<String>> entry : newCacheIdsMap.entrySet()){
                        rebuildMergeTablePropertiesIdList.addAll(entry.getValue().stream().filter(id -> !cacheIds.contains(id)).toList());
                    }
                }
                if((taskDto.isCDCTask() || taskDto.hasSyncProgress()) && CollectionUtils.isNotEmpty(rebuildMergeTablePropertiesIdList) && mergeTablePropertiesInfos.stream().anyMatch(
                        info ->rebuildMergeTablePropertiesIdList.contains(info.getMergeTablePropertiesId()) &&
                                !CacheRebuildStatus.PENDING.equals(info.getCacheRebuildStatus()))){
                    mergeTablePropertiesInfos.stream().filter(
                                    info ->rebuildMergeTablePropertiesIdList.contains(info.getMergeTablePropertiesId()) && !CacheRebuildStatus.PENDING.equals(info.getCacheRebuildStatus()))
                            .forEach(info -> info.setNeedRebuild(true));
                    return mergeTablePropertiesInfos;
                }
            }
            if(check && CollectionUtils.isNotEmpty(mergeTablePropertiesInfos)){
                mergeTablePropertiesInfos.stream()
                        .filter(info -> CacheRebuildStatus.RUNNING.equals(info.getCacheRebuildStatus()) || CacheRebuildStatus.ERROR.equals(info.getCacheRebuildStatus()))
                        .forEach(info -> info.setNeedRebuild(true));
            }

        }
        return mergeTablePropertiesInfos;

    }

    @Override
    public void updateMergeTablePropertiesRebuildStatus(String taskId, String nodeId, String mergeTablePropertiesId,UserDetail userDetail,String status) {
        Field field = new Field();
        field.put("dag", true);
        field.put("status", true);
        TaskDto taskDto = findById(MongoUtils.toObjectId(taskId),field);
        DAG dag = taskDto.getDag();
        if(null == dag)return;
        if(dag.getNode(nodeId) instanceof MergeTableNode mergeTableNode){
           List<MergeTableProperties> mergeProperties = mergeTableNode.getMergeProperties();
           if(CollectionUtils.isEmpty(mergeProperties)){
               return;
           }
           MergeTableProperties targetProperty = MergeTablePropertiesUtil.findMergeTablePropertiesById(mergeProperties, mergeTablePropertiesId);
           if(null == targetProperty){
               return;
           }
           if(StringUtils.isNotBlank(status)){
               CacheRebuildStatus cacheRebuildStatus = CacheRebuildStatus.fromValue(status);
               if(null == cacheRebuildStatus){
                   return;
               }
               targetProperty.setCacheRebuildStatus(cacheRebuildStatus);
               taskUpdateDagService.updateDag(taskDto.getId(), dag,false);
           }
        }
    }

    @Override
    public void saveMergeTableCacheInfo(String taskId) {
        Field field = new Field();
        field.put("dag", true);
        TaskDto taskDto = findById(MongoUtils.toObjectId(taskId),field);
        DAG dag = taskDto.getDag();
        if(null == dag)return;
        if(dag.isMergeTableDag()){
            Map<String,List<Map<String, String>>> cacheIdsMap = MergeTablePropertiesUtil.getMergeTablePropertiesInfoList(dag);
            if(MapUtils.isNotEmpty(cacheIdsMap)){
                update(Query.query(Criteria.where("_id").is(taskDto.getId())), Update.update("attrs.mergeTableCacheIdList", cacheIdsMap));
            }
        }
    }

    @Override
    public List<String> getTargetConnectionIds(String taskId) {
        List<String> targetConnectionIds = new ArrayList<>();
        TaskDto taskDto = findById(MongoUtils.toObjectId(taskId), Field.includes("dag"));
        Optional.ofNullable(taskDto)
            .map(TaskDto::getDag)
            .map(DAG::getTargetDataParentNode)
            .ifPresent(targetNodes -> {
                targetNodes.forEach(node -> {
                    if (null != node.getConnectionId()) {
                        targetConnectionIds.add(node.getConnectionId());
                    }
                });
            });
        return targetConnectionIds;
    }

    protected Boolean checkMergeTableTask(TaskDto taskDto){
        if (taskDto == null || taskDto.getDag() == null || taskDto.getDag().getNodes() == null) {
            return false;
        }
        DAG dag = taskDto.getDag();
        return dag.getNodes().stream().anyMatch(node -> node instanceof MergeTableNode);
    }



    private void updateMergeTablePropertiesRebuildStatus(List<MergeTableProperties> mergeTableProperties, String taskStatus) {
        if (CollectionUtils.isEmpty(mergeTableProperties)) {
            return;
        }
        mergeTableProperties.forEach(properties -> {
            CacheRebuildStatus currentStatus = properties.getCacheRebuildStatus();
            if (TaskDto.STATUS_STOP.equals(taskStatus) && CacheRebuildStatus.RUNNING.equals(currentStatus)) {
                properties.setCacheRebuildStatus(CacheRebuildStatus.PENDING);
            } else if (TaskDto.STATUS_ERROR.equals(taskStatus) && CacheRebuildStatus.RUNNING.equals(currentStatus)) {
                properties.setCacheRebuildStatus(CacheRebuildStatus.ERROR);
            }
            updateMergeTablePropertiesRebuildStatus(properties.getChildren(), taskStatus);
        });

    }

    @Override
    public CheckTaskMemoryResult checkTaskMemoryHeap(TaskDto taskDto, boolean isRedistribute,UserDetail userDetail){
        if( (null != taskDto.getType() && taskDto.getType().equals(TaskDto.TYPE_CDC))
                || (null != taskDto.getAttrs() && taskDto.getAttrs().containsKey("syncProgress"))
                || !StringUtils.equalsAnyIgnoreCase(taskDto.getSyncType(), TaskDto.SYNC_TYPE_MIGRATE, TaskDto.SYNC_TYPE_SYNC))return CheckTaskMemoryResult.safe();
        DAG dag = taskDto.getDag();
        if(null == dag || CollectionUtils.isEmpty(dag.getNodes())){
            return CheckTaskMemoryResult.safe();
        }
        List<Node> nodes = dag.getSources();
        List<CheckTaskMemoryParam> checkTaskMemoryParams = new ArrayList<>();
        AtomicInteger writeBatchSize = new AtomicInteger(0);
        dag.getTargetDataParentNode().forEach(node -> {
            if(null != node.getWriteBatchSize()){
                writeBatchSize.set(node.getWriteBatchSize());
            }else{
                writeBatchSize.set(100);
            }
        });
        nodes.forEach(node -> {
            if(node instanceof DataParentNode<?> dataParentNode){
                Map<String,Long> tableMap = new HashMap<>();
                List<MetadataInstancesDto>  metadataInstancesDtoList = metadataInstancesService.findByNodeId(node.getId(),userDetail);
                if(CollectionUtils.isNotEmpty(metadataInstancesDtoList)){
                    metadataInstancesDtoList.forEach(metadataInstancesDto -> {
                        if(org.apache.commons.collections4.MapUtils.isNotEmpty(metadataInstancesDto.getTableAttr()) && metadataInstancesDto.getTableAttr().containsKey("avgObjSize")){
                            Object avgSizeObj = metadataInstancesDto.getTableAttr().get("avgObjSize");
                            Long avgSize = null;
                            if (avgSizeObj instanceof Number) {
                                avgSize = ((Number) avgSizeObj).longValue();
                            } else if (avgSizeObj instanceof String s && !s.isBlank()) {
                                try {
                                    avgSize = Long.parseLong(s.trim());
                                } catch (NumberFormatException ignored) {
                                }
                            }
                            if (avgSize != null) {
                                tableMap.put(metadataInstancesDto.getOriginalName(), avgSize);
                            }
                        }
                    });
                }
                if(org.apache.commons.collections4.MapUtils.isNotEmpty(tableMap)){
                    CheckTaskMemoryParam checkTaskMemoryParam = CheckTaskMemoryParam.builder()
                            .connectionId(dataParentNode.getConnectionId())
                            .batchSize(dataParentNode.getReadBatchSize())
                            .tableMap(tableMap)
                            .nodeSize(dag.getSuccessorsRecursive(node.getId()).size())
                            .writeBatchSize(writeBatchSize.get())
                            .build();
                    checkTaskMemoryParams.add(checkTaskMemoryParam);
                }
            }
        });
        if(CollectionUtils.isEmpty(checkTaskMemoryParams))return CheckTaskMemoryResult.safe();;
        CheckTaskMemoryResult result;
        if(isRedistribute || !Boolean.TRUE.equals(taskDto.getCheckMemoryHeap())){
            taskScheduleService.cloudTaskLimitNum(taskDto, userDetail, false);
        }
        if(taskDto.getAgentId() == null){
           throw new BizException(AGENT_NOT_FOUND);
        }
        taskDto.setCheckMemoryHeap(true);
        update(Query.query(Criteria.where("_id").is(taskDto.getId())),Update.update("agentId",taskDto.getAgentId()).set("checkMemoryHeap",true));
        try {
            result = callEngineRpc(taskDto.getAgentId(),CheckTaskMemoryResult.class,"CheckTaskMemoryHeapService","checkTaskMemoryHeap",new Object[]{checkTaskMemoryParams});
        } catch (Throwable e) {
            log.error("Check task memory heap failed", e);
            return CheckTaskMemoryResult.safe();
        }
        return result;
    }


}
