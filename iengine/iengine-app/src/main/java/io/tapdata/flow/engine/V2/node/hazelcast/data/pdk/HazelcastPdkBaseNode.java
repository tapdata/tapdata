package io.tapdata.flow.engine.V2.node.hazelcast.data.pdk;

import cn.hutool.core.collection.ConcurrentHashSet;
import com.hazelcast.core.HazelcastInstance;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.constant.DateUtil;
import com.tapdata.constant.Log4jUtil;
import com.tapdata.constant.MapUtil;
import com.tapdata.entity.DatabaseTypeEnum;
import com.tapdata.entity.dataflow.batch.BatchOffsetUtil;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.DmlPolicy;
import com.tapdata.tm.commons.dag.DmlPolicyEnum;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.logCollector.LogCollectorNode;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.PDKNodeInitAspect;
import io.tapdata.aspect.taskmilestones.RetryLifeCycleAspect;
import io.tapdata.aspect.utils.AspectUtils;
import io.tapdata.common.sharecdc.ShareCdcUtil;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.codec.filter.TapCodecsFilterManagerSchemaEnforced;
import io.tapdata.entity.codec.filter.FloatingPointTransformMode;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.logger.TapLogger;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.exception.TapCodeException;
import com.tapdata.entity.TransformToTapValueResult;
import io.tapdata.flow.engine.V2.entity.PdkStateMap;
import io.tapdata.flow.engine.V2.entity.PdkStateMapEx;
import io.tapdata.flow.engine.V2.filter.TapRecordSkipDetector;
import io.tapdata.flow.engine.V2.log.LogFactory;
import io.tapdata.flow.engine.V2.node.hazelcast.data.HazelcastDataBaseNode;
import io.tapdata.flow.engine.V2.entity.PdkStateMemoryHashMap;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryContext;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryService;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.flow.engine.V2.util.TapCodecUtil;
import io.tapdata.flow.engine.V2.util.TapEventUtil;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.ConnectorCapabilities;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.pdk.core.error.TapPdkRunnerUnknownException;
import io.tapdata.pdk.core.monitor.PDKInvocationMonitor;
import io.tapdata.pdk.core.utils.CommonUtils;
import io.tapdata.pdk.core.utils.RetryLifeCycle;
import io.tapdata.pdk.core.utils.SampleRetryLifeCycle;
import io.tapdata.schema.PdkTableMap;
import io.tapdata.schema.TapTableMap;
import io.tapdata.supervisor.TaskNodeInfo;
import io.tapdata.threadgroup.ConnectorOnTaskThreadGroup;
import lombok.Getter;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.time.DateFormatUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.bson.types.ObjectId;
import org.jetbrains.annotations.NotNull;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * @author samuel
 * @Description
 * @create 2022-05-10 16:57
 **/
public abstract class HazelcastPdkBaseNode extends HazelcastDataBaseNode {
	public static final int DEFAULT_READ_BATCH_SIZE = 100;
	public static final int DEFAULT_INCREASE_BATCH_SIZE = 1;
	public static final int DEFAULT_ADJUST_INCREASE_BATCH_SIZE = 50;
	public static final String OLD_VERSION_TIMEZONE = "oldVersionTimezone";
	public static final String OLD_VERSION_TIME_ZONE_PROP_KEY = "OLD_VERSION_TIME_ZONE";
	private final Logger logger = LogManager.getLogger(HazelcastPdkBaseNode.class);
	private static final String TAG = HazelcastPdkBaseNode.class.getSimpleName();
	protected static final String COMPLETED_INITIAL_SYNC_KEY_PREFIX = "COMPLETED-INITIAL-SYNC-";
	/**
	 * taskId -> (invoker -> cleanup). Lets out-of-band fallbacks (e.g. the 1-hour task-retry
	 * timeout in TapdataTaskScheduler) clear the per-invoker retry label without touching
	 * tapdata-common-lib. Each entry self-deregisters via removePdkMethodInvoker().
	 */
	private static final ConcurrentHashMap<String, ConcurrentHashMap<PDKMethodInvoker, Runnable>> TASK_RETRY_CLEANUP_HOOKS = new ConcurrentHashMap<>();
	protected String associateId;
	protected TapLogger.LogListener logListener;
	private final List<PDKMethodInvoker> pdkMethodInvokerList = new CopyOnWriteArrayList<>();

	protected Integer readBatchSize;
	@Getter
    protected Integer increaseReadSize;

    public void setIncreaseReadSize(int increaseReadSize) {
		synchronized (this) {
			this.increaseReadSize = increaseReadSize;
		}
	}

	public static final String FUNCTION_RETRY_STATUS = "functionRetryStatus";
	private static final String DOUBLE_ACTIVE = "doubleActive";
	private static final String DATA_SAVING = "dataSaving";
	private static final String FILE_LOG = "fileLog";
	private static final String DDL_CONFIGURATION = "ddlConfiguration";
	private static final String WRITE_THREAD_SIZE = "writeThreadSize";
	protected TapRecordSkipDetector skipDetector;
	protected PdkStateMap pdkStateMap;
	protected ConnectorCapabilities connectorCapabilities;

	protected TapRecordSkipDetector getSkipDetector() {
		return skipDetector;
	}

	public HazelcastPdkBaseNode(DataProcessorContext dataProcessorContext) {
		super(dataProcessorContext);
	}

	@Override
	protected void doInit(@NotNull Context context) throws TapCodeException {
		super.doInit(context);
		initTapLogger();
		skipDetector = getIsomorphism() ? new TapRecordSkipDetector() : null;
	}

	protected void initTapLogger() {
		logListener = new TapLogger.LogListener() {
			@Override
			public void debug(String log) {
				obsLogger.debug(log);
			}

			@Override
			public void info(String log) {
				obsLogger.trace(log);
			}

			@Override
			public void warn(String log) {
				obsLogger.warn(log);
			}

			@Override
			public void error(String log) {
				obsLogger.error(log);
			}

			@Override
			public void fatal(String log) {
				obsLogger.fatal(log);
			}

			@Override
			public void alert(String log) {
				obsLogger.alert(log);
			}

			@Override
			public void memory(String memoryLog) {
				info(memoryLog);
			}
		};
	}

	public PDKMethodInvoker createPdkMethodInvoker() {
		TaskRetryService taskRetryService = TaskRetryFactory.getInstance().getTaskRetryService(processorBaseContext);
		TaskRetryContext retryContext = (TaskRetryContext) taskRetryService.getRetryContext();
		TaskDto taskDto = retryContext.getTaskDto();
		long retryIntervalSecond = TimeUnit.MILLISECONDS.toSeconds(retryContext.getRetryIntervalMs());
		long methodRetryTimeMintues = taskRetryService.getMethodRetryDurationMinutes();
		PDKMethodInvoker pdkMethodInvoker = PDKMethodInvoker.create()
				.logTag(TAG)
				.retryPeriodSeconds(retryIntervalSecond)
				.maxRetryTimeMinute(methodRetryTimeMintues)
				.logListener(logListener)
				.startRetry(taskRetryService::start)
				.resetRetry(taskRetryService::reset)
				.signFunctionRetry(() -> signFunctionRetry(taskDto.getId().toHexString()))
				.clearFunctionRetry(() -> cleanFunctionRetry(taskDto.getId().toHexString()))
				.retryLifeCycle(createRetryLifeCycle());
		this.pdkMethodInvokerList.add(pdkMethodInvoker);
		String taskIdHex = taskDto.getId().toHexString();
		Runnable cleanupHook = () -> {
			RetryLifeCycle rlc = pdkMethodInvoker.getRetryLifeCycle();
			if (rlc instanceof TaskRetryLifeCycle && ((TaskRetryLifeCycle) rlc).isRetrying()) {
				rlc.success();
			}
			cleanFunctionRetry(taskIdHex);
		};
		ConcurrentHashMap<PDKMethodInvoker, Runnable> taskHooks = TASK_RETRY_CLEANUP_HOOKS
				.computeIfAbsent(taskIdHex, k -> new ConcurrentHashMap<>());
		taskHooks.put(pdkMethodInvoker, cleanupHook);
		// Defensive monitoring: every 50 accumulated hooks per task, emit a WARN so a regression
		// (createPdkMethodInvoker called without a paired removePdkMethodInvoker) shows up in logs
		// before it grows into a real leak. Steady-state size should be small.
		int hookSize = taskHooks.size();
		if (hookSize > 0 && hookSize % 50 == 0) {
			logger.warn("TASK_RETRY_CLEANUP_HOOKS accumulated {} entries for task {} — possible invoker leak (missing removePdkMethodInvoker?)", hookSize, taskIdHex);
		}
		return pdkMethodInvoker;
	}

	public static void triggerTaskRetryCleanupHooks(String taskId) {
		if (null == taskId) return;
		ConcurrentHashMap<PDKMethodInvoker, Runnable> hooks = TASK_RETRY_CLEANUP_HOOKS.get(taskId);
		if (null == hooks) return;
		for (Runnable hook : hooks.values()) {
			try {
				hook.run();
			} catch (Throwable ignored) {
			}
		}
	}

	public void signFunctionRetry(String taskId) {
		CommonUtils.ignoreAnyError(() -> {
			Update update = new Update();
			update.set(FUNCTION_RETRY_STATUS, TaskDto.RETRY_STATUS_RUNNING);
			update.set("taskRetryStartTime", System.currentTimeMillis());
			Criteria functionRetryStatusExists = Criteria.where(FUNCTION_RETRY_STATUS).exists(false);
			Criteria functionRetryStatusNone = Criteria.where(FUNCTION_RETRY_STATUS).is(TaskDto.RETRY_STATUS_NONE);
			Query query = Query.query(Criteria.where("_id").is(new ObjectId(taskId))
					.orOperator(functionRetryStatusExists, functionRetryStatusNone));
			clientMongoOperator.update(query, update, ConnectorConstant.TASK_COLLECTION);
			ConnectorConstant.TASK_STATUS_GAUGE.set(2, taskId, processorBaseContext.getTaskDto().getName(), processorBaseContext.getTaskDto().getSyncType());
		}, "Failed to sign function retry status");
	}

	public void cleanFunctionRetry(String taskId) {
		CommonUtils.ignoreAnyError(() -> {
			Update update = new Update();
			update.set(FUNCTION_RETRY_STATUS, TaskDto.RETRY_STATUS_NONE);
			update.set("taskRetryStartTime", 0);
			clientMongoOperator.update(Query.query(Criteria.where("_id").is(new ObjectId(taskId))), update, ConnectorConstant.TASK_COLLECTION);
			ConnectorConstant.TASK_STATUS_GAUGE.set(0, taskId, processorBaseContext.getTaskDto().getName(), processorBaseContext.getTaskDto().getSyncType());
			ConnectorConstant.TASK_ACTIVE_DB_GAUGE.set(
					0,
					processorBaseContext.getTaskDto().getId().toHexString(),
					processorBaseContext.getTaskDto().getName(),
					processorBaseContext.getTaskDto().getSyncType(),
					getNode().getId(),
					getNode().getName()
			);
		}, "Failed to clean function retry status");
	}



	public void removePdkMethodInvoker(PDKMethodInvoker pdkMethodInvoker) {
		if (null == pdkMethodInvoker) return;
		pdkMethodInvokerList.remove(pdkMethodInvoker);
		String taskIdHex = processorBaseContext.getTaskDto().getId().toHexString();
		TASK_RETRY_CLEANUP_HOOKS.computeIfPresent(taskIdHex, (k, m) -> {
			m.remove(pdkMethodInvoker);
			return m.isEmpty() ? null : m;
		});
	}

	protected void connectorNodeInit(DataProcessorContext dataProcessorContext) {
		try {
			PDKInvocationMonitor.invoke(getConnectorNode(), PDKMethod.INIT, () -> getConnectorNode().connectorInit(), TAG);
		} catch (Exception e) {
			throw new RuntimeException("Failed to init pdk connector, database type: " + dataProcessorContext.getDatabaseType() + ", message: " + e.getMessage(), e);
		}
	}
	protected void createPdkConnectorNode(DataProcessorContext dataProcessorContext, HazelcastInstance hazelcastInstance) {
		TaskDto taskDto = dataProcessorContext.getTaskDto();
		Map<String, Object> connectionConfig = dataProcessorContext.getConnectionConfig();
		DatabaseTypeEnum.DatabaseType databaseType = dataProcessorContext.getDatabaseType();
		PdkTableMap pdkTableMap = new PdkTableMap(dataProcessorContext.getTapTableMap());
		if (taskDto.isPreviewTask()) {
			pdkStateMap = new PdkStateMemoryHashMap();
		} else {
			pdkStateMap = new PdkStateMapEx(hazelcastInstance, getNode());
		}
		PdkStateMap globalStateMap = PdkStateMap.globalStateMap(hazelcastInstance);
		Node<?> node = dataProcessorContext.getNode();
		connectorCapabilities = ConnectorCapabilities.create();
		initDmlPolicy(node, connectorCapabilities);
		Map<String, Object> nodeConfig = generateNodeConfig(node, taskDto);
		Map<String, Map<String, Object>> tableNodeConfig = generateTableNodeConfig(node);
		ConnectorNode connectorNode = PdkUtil.createNode(taskDto.getId().toHexString(),
				databaseType,
				clientMongoOperator,
				generateNodePdkAssociateId(dataProcessorContext),
				connectionConfig,
				nodeConfig,
				tableNodeConfig,
				pdkTableMap,
				pdkStateMap,
				globalStateMap,
				connectorCapabilities,
				() -> Log4jUtil.setThreadContext(taskDto),
				new StopTaskOnErrorLog(InstanceFactory.instance(LogFactory.class).getLog(processorBaseContext), this),
				taskDto
		);
		PdkUtil.populateConnectionInfo(connectorNode.getConnectorContext(), dataProcessorContext.getConnections());
		connectorNode.getConnectorContext().setIsomorphism(dataProcessorContext.getTaskConfig().isomorphism());
		this.associateId = ConnectorNodeService.getInstance().putConnectorNode(connectorNode);
		logger.info(String.format("Create PDK connector on node %s[%s] complete | Associate id: %s", getNode().getName(), getNode().getId(), associateId));
		processorBaseContext.setPdkAssociateId(this.associateId);
		AspectUtils.executeAspect(PDKNodeInitAspect.class, () -> new PDKNodeInitAspect().dataProcessorContext((DataProcessorContext) processorBaseContext));
	}

	protected String generateNodePdkAssociateId(DataProcessorContext dataProcessorContext) {
		return String.join(
				"_",
				this.getClass().getSimpleName(),
				dataProcessorContext.getNode().getId(),
				String.valueOf(System.currentTimeMillis())
		);
	}

	protected Map<String, Object> generateNodeConfig(Node<?> node, TaskDto taskDto) {
		Map<String, Object> nodeConfig = null;
		if (node instanceof TableNode) {
			nodeConfig = ((TableNode) node).getNodeConfig();
		} else if (node instanceof DatabaseNode) {
			nodeConfig = ((DatabaseNode) node).getNodeConfig();
		} else if (node instanceof LogCollectorNode) {
			nodeConfig = ((LogCollectorNode) node).getNodeConfig();
		}
		// Source and target processors can share the same persisted settings.
		nodeConfig = nodeConfig == null ? new HashMap<>() : new HashMap<>(nodeConfig);
        if (node instanceof DataParentNode) {
            if (this instanceof HazelcastSourcePdkBaseNode) {
                // DDLFilter also filters ordinary DDL when legacy tasks have no explicit policy.
                DDLConfiguration ddl = ((DataParentNode<?>) node).getDdlConfiguration();
                nodeConfig.put(DDL_CONFIGURATION, (ddl == null ? DDLConfiguration.FILTER : ddl).name());
            }
            Integer initialConcurrentWriteNum = Optional.ofNullable(((DataParentNode<?>) node).getInitialConcurrentWriteNum()).orElse(1);
			Integer cdcConcurrentWriteNum = Optional.ofNullable(((DataParentNode<?>) node).getCdcConcurrentWriteNum()).orElse(1);
            nodeConfig.put(WRITE_THREAD_SIZE, Math.max(initialConcurrentWriteNum, cdcConcurrentWriteNum));
        }
		nodeConfig.put(DOUBLE_ACTIVE, taskDto.getDoubleActive());
		nodeConfig.put(DATA_SAVING, taskDto.getDataSaving());
		nodeConfig.put(FILE_LOG, taskDto.getFileLog());
		Boolean oldVersionTimezone = taskDto.getOldVersionTimezone();
		oldVersionTimezone = CommonUtils.getPropertyBool(OLD_VERSION_TIME_ZONE_PROP_KEY, oldVersionTimezone);
		nodeConfig.put(OLD_VERSION_TIMEZONE, oldVersionTimezone);
		return nodeConfig;
	}

	protected Map<String, Map<String, Object>> generateTableNodeConfig(Node<?> node) {
		Map<String, Map<String, Object>> tableNodeConfig = null;
		if (node instanceof DatabaseNode) {
			tableNodeConfig = ((DatabaseNode) node).getTableNodeConfig();
		}
		return tableNodeConfig;
	}

	protected void initDmlPolicy(Node<?> node, ConnectorCapabilities connectorCapabilities) {
		if (node instanceof DataParentNode && null != ((DataParentNode<?>) node).getDmlPolicy()) {
			DmlPolicy dmlPolicy = ((DataParentNode<?>) node).getDmlPolicy();
			DmlPolicyEnum insertPolicy = null == dmlPolicy.getInsertPolicy() ? DmlPolicyEnum.update_on_exists : dmlPolicy.getInsertPolicy();
			if (insertPolicy == DmlPolicyEnum.ignore_on_exists) {
				connectorCapabilities.alternative(ConnectionOptions.DML_INSERT_POLICY, ConnectionOptions.DML_INSERT_POLICY_IGNORE_ON_EXISTS);
			} else if (insertPolicy == DmlPolicyEnum.update_on_exists) {
				connectorCapabilities.alternative(ConnectionOptions.DML_INSERT_POLICY, ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS);
			} else {
				connectorCapabilities.alternative(ConnectionOptions.DML_INSERT_POLICY, ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT);
			}
			DmlPolicyEnum updatePolicy = null == dmlPolicy.getUpdatePolicy() ? DmlPolicyEnum.ignore_on_nonexists : dmlPolicy.getUpdatePolicy();
			if (updatePolicy == DmlPolicyEnum.insert_on_nonexists) {
				connectorCapabilities.alternative(ConnectionOptions.DML_UPDATE_POLICY, ConnectionOptions.DML_UPDATE_POLICY_INSERT_ON_NON_EXISTS);
			} else if (updatePolicy == DmlPolicyEnum.ignore_on_nonexists) {
				connectorCapabilities.alternative(ConnectionOptions.DML_UPDATE_POLICY, ConnectionOptions.DML_UPDATE_POLICY_IGNORE_ON_NON_EXISTS);
			} else {
				connectorCapabilities.alternative(ConnectionOptions.DML_UPDATE_POLICY, ConnectionOptions.DML_UPDATE_POLICY_IGNORE_LOG_ON_NON_EXISTS);
			}
			DmlPolicyEnum deletePolicy = null == dmlPolicy.getDeletePolicy() ? DmlPolicyEnum.ignore_on_nonexists : dmlPolicy.getDeletePolicy();
			if (deletePolicy == DmlPolicyEnum.ignore_on_nonexists) {
				connectorCapabilities.alternative(ConnectionOptions.DML_DELETE_POLICY, ConnectionOptions.DML_DELETE_POLICY_IGNORE_ON_NON_EXISTS);
			} else {
				connectorCapabilities.alternative(ConnectionOptions.DML_DELETE_POLICY, ConnectionOptions.DML_DELETE_POLICY_IGNORE_LOG_ON_NON_EXISTS);
			}
		} else {
			// Default
			connectorCapabilities.alternative(ConnectionOptions.DML_INSERT_POLICY, ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS);
			connectorCapabilities.alternative(ConnectionOptions.DML_UPDATE_POLICY, ConnectionOptions.DML_UPDATE_POLICY_IGNORE_ON_NON_EXISTS);
			connectorCapabilities.alternative(ConnectionOptions.DML_DELETE_POLICY, ConnectionOptions.DML_DELETE_POLICY_IGNORE_ON_NON_EXISTS);
			if (node instanceof DataParentNode) {
				DmlPolicy dmlPolicy = new DmlPolicy();
				dmlPolicy.setInsertPolicy(DmlPolicyEnum.update_on_exists);
				dmlPolicy.setUpdatePolicy(DmlPolicyEnum.ignore_on_nonexists);
				dmlPolicy.setDeletePolicy(DmlPolicyEnum.ignore_on_nonexists);
				((DataParentNode<?>) node).setDmlPolicy(dmlPolicy);
			}
		}
	}

	protected Set<String> toTapValue(Map<String, Object> data, String tableName, TapCodecsFilterManager tapCodecsFilterManager) {
		if (MapUtils.isEmpty(data) || null == tapCodecsFilterManager || null == tableName) {
			return null;
		}
		if (tapCodecsFilterManager instanceof TapCodecsFilterManagerSchemaEnforced) {
			return ((TapCodecsFilterManagerSchemaEnforced) tapCodecsFilterManager).transformToTapValueMap(
					FloatingPointTransformMode.RAW,
					data,
					dataProcessorContext.getTapTableMap().get(tableName),
					getSkipDetector());
		} else {
			tapCodecsFilterManager.transformToTapValueMap(
				FloatingPointTransformMode.RAW,
				data,
				getTableFiledMap(tableName),
				getSkipDetector());
		}
		return null;
	}

	protected LinkedHashMap<String, TapField> getTableFiledMap(String tableName) {
		if (null == tableName) return new LinkedHashMap<>();
		DataProcessorContext dataProcessorContext = getDataProcessorContext();
		if (null == dataProcessorContext) return new LinkedHashMap<>();
		TapTableMap<String, TapTable> tapTableMap = dataProcessorContext.getTapTableMap();
		if (null == tapTableMap) return new LinkedHashMap<>();
		TapTable tapTable = tapTableMap.get(tableName);
		if (null == tapTable) return new LinkedHashMap<>();
		return tapTable.getNameFieldMap();
	}

	/**
	 * Return the field metadata used by value codecs for a target write. The task table map is
	 * the logical model and remains the default; target nodes may provide discovered physical
	 * metadata without mutating that model.
	 */
	protected Map<String, TapField> targetFieldMapForFromTapValue(String targetTableName, Map<String, TapField> logicalFieldMap) {
		return logicalFieldMap;
	}

	protected void fromTapValue(Map<String, Object> data, TapCodecsFilterManager tapCodecsFilterManager, String targetTableName) {
		if (MapUtils.isEmpty(data) || null == tapCodecsFilterManager || null == targetTableName) {
			return;
		}
		LinkedHashMap<String, TapField> logicalFields = getTableFiledMap(targetTableName);
		Map<String, TapField> targetFields = targetFieldMapForFromTapValue(targetTableName, logicalFields);
		if (targetFields != logicalFields) TapCodecUtil.convertForPhysicalTarget(data, logicalFields, targetFields,
				tapCodecsFilterManager.getCodecsRegistry());
		tapCodecsFilterManager.transformFromTapValueMap(data, logicalFields, targetFields, getSkipDetector());
	}

	protected void fromTapValue(Map<String, Object> data, TapCodecsFilterManager tapCodecsFilterManager, TapTable tapTable) {
		if (MapUtils.isEmpty(data) || null == tapCodecsFilterManager || null == tapTable) {
			return;
		}
		Map<String, TapField> logicalFields = tapTable.getNameFieldMap();
		Map<String, TapField> targetFields = targetFieldMapForFromTapValue(tapTable.getId(), logicalFields);
		if (targetFields != logicalFields) TapCodecUtil.convertForPhysicalTarget(data, logicalFields, targetFields,
				tapCodecsFilterManager.getCodecsRegistry());
		tapCodecsFilterManager.transformFromTapValueMap(data, logicalFields, targetFields, getSkipDetector());
	}

	protected void fromTapValue(
			Map<String, Object> data,
			TapCodecsFilterManager tapCodecsFilterManager,
			String targetTableName,
			Set<String> transformedToTapValueFieldNames
	) {
		if (MapUtils.isEmpty(data) || null == tapCodecsFilterManager || null == targetTableName) {
			return;
		}
		LinkedHashMap<String, TapField> tableFiledMap = getTableFiledMap(targetTableName);
		Map<String, TapField> targetFields = targetFieldMapForFromTapValue(targetTableName, tableFiledMap);
		if (targetFields != tableFiledMap) TapCodecUtil.convertForPhysicalTarget(data, tableFiledMap, targetFields,
				tapCodecsFilterManager.getCodecsRegistry());
		if (tapCodecsFilterManager instanceof TapCodecsFilterManagerSchemaEnforced) {
			((TapCodecsFilterManagerSchemaEnforced) tapCodecsFilterManager).transformFromTapValueMap(
					data,
					tableFiledMap,
					targetFields,
					transformedToTapValueFieldNames
			);
		} else {
			tapCodecsFilterManager.transformFromTapValueMap(data, tableFiledMap, targetFields, getSkipDetector());
		}
	}

	@Override
	public void doClose() throws TapCodeException {
		final String closingAssociateId = associateId;
		final ConnectorNode closingConnectorNode = ConnectorNodeService.getInstance().getConnectorNode(closingAssociateId);
		try {
			CommonUtils.ignoreAnyError(() -> {
				if (null != pdkMethodInvokerList) {
					// Snapshot first because removePdkMethodInvoker mutates pdkMethodInvokerList.
					List<PDKMethodInvoker> invokersSnapshot = new java.util.ArrayList<>(pdkMethodInvokerList);
					for (PDKMethodInvoker pdkMethodInvoker : invokersSnapshot) {
						if (null == pdkMethodInvoker) continue;
						pdkMethodInvoker.cancelRetry();
					}
					// Deregister every invoker from TASK_RETRY_CLEANUP_HOOKS so that the
					// captured ConnectorNode -> MongodbConnector -> MongoClient chain becomes
					// GC-eligible after this node closes. Without this, leaked invokers
					// accumulate in the static map across the JVM lifetime.
					for (PDKMethodInvoker pdkMethodInvoker : invokersSnapshot) {
						if (null == pdkMethodInvoker) continue;
						try {
							removePdkMethodInvoker(pdkMethodInvoker);
						} catch (Throwable ignore) {
							// keep cleaning the remaining ones
						}
					}
				}
			}, TAG);
			CommonUtils.handleAnyError(() -> {
				Optional.ofNullable(closingConnectorNode)
						.ifPresent(connectorNode -> {
							PDKInvocationMonitor.stop(connectorNode);
							PDKInvocationMonitor.invoke(connectorNode, PDKMethod.STOP, connectorNode::connectorStop, TAG);
						});
				if (null != pdkStateMap) {
					pdkStateMap.reset();
				}
				obsLogger.trace("PDK connector node stopped: " + closingAssociateId);
			}, err -> {
				obsLogger.warn(String.format("Stop PDK connector node failed: %s | Associate id: %s", err.getMessage(), closingAssociateId));
			});
			CommonUtils.handleAnyError(() -> {
				Optional.ofNullable(closingConnectorNode).ifPresent(node -> PDKIntegration.releaseAssociateId(closingAssociateId));
				ConnectorNodeService.getInstance().removeConnectorNode(closingAssociateId);
				obsLogger.trace("PDK connector node released: " + closingAssociateId);
			}, err -> {
				obsLogger.warn(String.format("Release PDK connector node failed: %s | Associate id: %s", err.getMessage(), closingAssociateId));
			});
		} finally {
			super.doClose();
		}
	}

	public ConnectorNode getConnectorNode() {
		return ConnectorNodeService.getInstance().getConnectorNode(associateId);
	}

	protected TransformToTapValueResult tapRecordToTapValue(TapEvent tapEvent, TapCodecsFilterManager codecsFilterManager) {
		TransformToTapValueResult transformToTapValueResult = null;
		if (tapEvent instanceof TapRecordEvent) {
			transformToTapValueResult = TransformToTapValueResult.create();
			TapRecordEvent tapRecordEvent = (TapRecordEvent) tapEvent;
			String tableName = ShareCdcUtil.getTapRecordEventTableNameV2(tapRecordEvent,processorBaseContext.getTaskDto().getSyncType());
			Map<String, Object> after = TapEventUtil.getAfter(tapEvent);
			transformToTapValueResult.afterTransformedToTapValueFieldNames(toTapValue(after, tableName, codecsFilterManager));
			Map<String, Object> before = TapEventUtil.getBefore(tapEvent);
			transformToTapValueResult.beforeTransformedToTapValueFieldNames(toTapValue(before, tableName, codecsFilterManager));
			if (null == transformToTapValueResult.getBeforeTransformedToTapValueFieldNames()
					&& null == transformToTapValueResult.getAfterTransformedToTapValueFieldNames()) {
				transformToTapValueResult = null;
			}
		}
		return transformToTapValueResult;
	}

	protected void throwTapCodeException(Throwable e, TapCodeException tapCodeException) {
		Throwable throwable = CommonUtils.matchThrowable(e, TapCodeException.class);
		if (throwable instanceof TapPdkRunnerUnknownException) {
			throw tapCodeException;
		} else {
			if (null == throwable) {
				throw tapCodeException;
			} else {
				throw (TapCodeException)throwable;
			}
		}
	}

	protected String getCompletedInitialKey() {
		return COMPLETED_INITIAL_SYNC_KEY_PREFIX + dataProcessorContext.getTaskDto().getId().toHexString();
	}

	private PdkStateMap globalMap() {
		return PdkStateMap.globalStateMap(jetContext.hazelcastInstance());
	}

	protected Object getGlobalMap(String key) {
		return globalMap().get(key);
	}

	protected void putInGlobalMap(String key, Object value) {
		globalMap().put(key, value);
	}

	protected void removeGlobalMap(String key) {
		globalMap().remove(key);
	}

	protected void removeNotSupportFields(TapEvent tapEvent, String tableName) {
		removeNotSupportFields(tableName, TapEventUtil.getAfter(tapEvent));
		removeNotSupportFields(tableName, TapEventUtil.getBefore(tapEvent));
	}

	protected void removeNotSupportFields(String tableName, Map<String, Object> data) {
		Map<String, List<String>> notSupportFieldMap = getNode().getNotSupportFieldMap();
		if (StringUtils.isEmpty(tableName) || MapUtils.isEmpty(data) || MapUtils.isEmpty(notSupportFieldMap) || notSupportFieldMap.get(tableName) == null) {
			return;
		}
		List<String> notSupportFieldList = notSupportFieldMap.get(tableName);
		for (String notSupportField : notSupportFieldList) {
			if (obsLogger.isDebugEnabled()) {
				obsLogger.debug("remove not support field [{}] from data [{}]", notSupportField, data);
			}
			MapUtil.removeKey(data, notSupportField);
		}
	}
	protected void readBatchOffset(SyncProgress syncProgress) {
		if (null == syncProgress) {
			return;
		}
		String batchOffset = syncProgress.getBatchOffset();
		if (StringUtils.isNotBlank(batchOffset)) {
			Object batchOffsetObj = PdkUtil.decodeOffset(batchOffset, getConnectorNode());
			if (decodeConnectorOffsetInBatchOffset()) {
				batchOffsetObj = BatchOffsetUtil.decodeConnectorOffset(
						batchOffsetObj,
						offset -> PdkUtil.decodeOffset(offset, getConnectorNode())
				);
			}
			syncProgress.setBatchOffsetObj(BatchOffsetUtil.asConcurrentBatchOffset(batchOffsetObj));
		}
		if (null == syncProgress.getBatchOffsetObj()) {
			syncProgress.setBatchOffsetObj(new ConcurrentHashMap<>());
		}
	}

	/**
	 * Target nodes intentionally keep connector offsets encoded because they only persist the
	 * breakpoint; source nodes override this to decode the connector offset before handing it back
	 * to batchRead.
	 */
	protected boolean decodeConnectorOffsetInBatchOffset() {
		return false;
	}


	protected ThreadGroup getReuseOrNewThreadGroup(ConcurrentHashSet<TaskNodeInfo> taskNodeInfos) {
		String threadGroupName;
		if (this instanceof HazelcastSourcePdkBaseNode && StringUtils.isNotBlank(dataProcessorContext.getSourceThreadGroupName())) {
			threadGroupName = dataProcessorContext.getSourceThreadGroupName();
		} else if (this instanceof HazelcastTargetPdkBaseNode && StringUtils.isNotBlank(dataProcessorContext.getTargetThreadGroupName())) {
			threadGroupName = dataProcessorContext.getTargetThreadGroupName();
		} else {
			threadGroupName = String.join("_", ConnectorOnTaskThreadGroup.class.getSimpleName(), dataProcessorContext.getNode().getId(), dataProcessorContext.getNode().getName());
		}
		String finalThreadGroupName = threadGroupName;
		Optional<TaskNodeInfo> leakTaskNodeInfo = taskNodeInfos.stream().filter(
						(taskNodeInfo) -> getNode().getId().equals(taskNodeInfo.getNode().getId())
								&& taskNodeInfo.isHasLaked() && finalThreadGroupName.equals(taskNodeInfo.getNodeThreadGroup().getName()))
				.findAny();
		AtomicReference<ThreadGroup> connectorOnTaskThreadGroup = new AtomicReference<>();
		leakTaskNodeInfo.ifPresent(taskNodeInfo -> {
			synchronized (taskNodeInfo.getTaskNodeInfoLock()) {
				if (!taskNodeInfo.isHasLaked()) return;
				taskNodeInfo.setHasLeaked(false);
				ThreadGroup nodeThreadGroup = taskNodeInfo.getNodeThreadGroup();
				if (nodeThreadGroup instanceof ConnectorOnTaskThreadGroup && !nodeThreadGroup.isDestroyed()) {
					taskNodeInfo.setNode(getNode());
					((ConnectorOnTaskThreadGroup) nodeThreadGroup).setDataProcessorContext(dataProcessorContext);
					connectorOnTaskThreadGroup.set(nodeThreadGroup);
				}
			}
		});
		if (connectorOnTaskThreadGroup.get() == null) {
			connectorOnTaskThreadGroup.set(new ConnectorOnTaskThreadGroup(dataProcessorContext, threadGroupName));
		}
		return connectorOnTaskThreadGroup.get();
	}

	public RetryLifeCycle createRetryLifeCycle() {
		return new TaskRetryLifeCycle();
	}

	public class TaskRetryLifeCycle extends SampleRetryLifeCycle {
		public boolean isRetrying() {
			return startRetryTs.get() > 0 && success == null;
		}

		@Override
		public void onChange() {
			boolean retrying = startRetryTs.get() > 0 && success == null;
			long retryTimes = this.retryTimes.get();
			long startRetryTs = this.startRetryTs.get();
			Long endRetryTs = this.endRetryTs.get() > 0 ? this.endRetryTs.get() : null;
			Long nextRetryTs = getNextRetryTimestamp();
			Long totalRetries = this.totalRetries.get();
			String retryOp = this.retryOp;
			Boolean success = this.success;

			if (retrying) {
				if (obsLogger != null)
				obsLogger.info("Retry operation {}, retry times {}, first retry time {}{}", retryOp,
						totalRetries != null ? String.format("%s/%s", retryTimes, totalRetries) : retryTimes,
						DateFormatUtils.format(startRetryTs, "yyyy-MM-dd HH:mm:ss"),
						nextRetryTs != null ? String.format(", next retry time %s", DateFormatUtils.format(nextRetryTs, "yyyy-MM-dd HH:mm:ss")) : "");
			} else {
				long endAt = endRetryTs != null ? endRetryTs : System.currentTimeMillis();
				if (obsLogger != null)
				obsLogger.info("Retry operation {} {}, total cost {}", retryOp,
						Boolean.TRUE.equals(success) ? "success" : "failed",
						DateUtil.microseondsToStringTime((endAt - startRetryTs) * 1000));
			}

			AspectUtils.executeDataFuncAspect(RetryLifeCycleAspect.class, () -> {
				RetryLifeCycleAspect aspect = new RetryLifeCycleAspect();

				aspect.setRetrying(retrying);
				aspect.setRetryTimes(retryTimes);
				aspect.setStartRetryTs(startRetryTs);
				aspect.setEndRetryTs(endRetryTs);
				aspect.setNextRetryTs(nextRetryTs);
				aspect.setTotalRetries(totalRetries);
				aspect.setRetryOp(retryOp);
				aspect.setSuccess(success);

				return aspect;
			}, aspect -> {
				if (aspect != null) {
					aspect.dataProcessorContext(getDataProcessorContext());
				}
			});
		}
	}
}
