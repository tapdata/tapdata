package io.tapdata.flow.engine.V2.node.hazelcast.data.pdk;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.collection.ConcurrentHashSet;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.collect.Queues;
import com.hazelcast.jet.core.Inbox;
import com.tapdata.constant.*;
import com.tapdata.entity.*;
import com.tapdata.entity.dataflow.batch.BatchOffsetUtil;
import com.tapdata.entity.dataflow.SyncObjects;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.task.config.TaskGlobalVariable;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.entity.task.context.ProcessorBaseContext;
import com.tapdata.taskinspect.ITaskInspect;
import com.tapdata.taskinspect.TaskInspectHelper;
import com.tapdata.tm.autoinspect.utils.GZIPUtil;
import com.tapdata.tm.commons.base.dto.BaseDto;
import com.tapdata.tm.commons.dag.DAGDataServiceImpl;
import com.tapdata.tm.commons.dag.DmlPolicy;
import com.tapdata.tm.commons.dag.DmlPolicyEnum;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.logCollector.HazelCastImdgNode;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.dag.process.UnwindProcessNode;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.TransformerWsMessageResult;
import com.tapdata.tm.commons.task.dto.CacheRebuildStatus;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntime;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.commons.util.NoPrimaryKeyVirtualField;
import com.tapdata.tm.enums.SettingType;
import com.tapdata.tm.shareCdcTableMetrics.ShareCdcTableMetricsDto;
import com.tapdata.tm.utils.SettingValueUtil;
import io.tapdata.TargetAllInitialCompleteNotify;
import io.tapdata.aspect.*;
import io.tapdata.aspect.supervisor.DataNodeThreadGroupAspect;
import io.tapdata.aspect.taskmilestones.*;
import io.tapdata.aspect.utils.AspectUtils;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.error.CoreException;
import io.tapdata.entity.event.TapBaseEvent;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.ddl.TapDDLEvent;
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.event.ddl.table.TapAlterTableTTLEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.partition.TapSubPartitionTableInfo;
import io.tapdata.entity.schema.value.*;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.error.TapEventException;
import io.tapdata.error.TapdataEventException;
import io.tapdata.error.TaskTargetProcessorExCode_15;
import io.tapdata.exception.NodeException;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.common.StreamReadTag;
import io.tapdata.flow.engine.V2.common.TapdataEventsRunner;
import io.tapdata.flow.engine.V2.monitor.heartbeat.HeartbeatProgressRegistry;
import io.tapdata.flow.engine.V2.exactlyonce.ExactlyOnceUtil;
import io.tapdata.flow.engine.V2.exactlyonce.write.CheckExactlyOnceWriteEnableResult;
import io.tapdata.flow.engine.V2.exactlyonce.write.ExactlyOnceWriteCleaner;
import io.tapdata.flow.engine.V2.exactlyonce.write.ExactlyOnceWriteCleanerEntity;
import io.tapdata.flow.engine.V2.exactlyonce.write.OverflowToRocksDBSet;
import io.tapdata.flow.engine.V2.exception.TapExactlyOnceWriteExCode_22;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderController;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderService;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.concurrent.PartitionConcurrentProcessor;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.concurrent.partitioner.KeysPartitioner;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.concurrent.partitioner.PartitionResult;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.concurrent.partitioner.Partitioner;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.concurrent.selector.PartitionKeySelector;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.concurrent.selector.TapEventPartitionKeySelector;
import io.tapdata.flow.engine.V2.node.hazelcast.dynamicadjustmemory.DynamicAdjustMemoryConstant;
import io.tapdata.flow.engine.V2.node.hazelcast.dynamicadjustmemory.DynamicAdjustMemoryExCode_25;
import io.tapdata.flow.engine.V2.sharecdc.ShareCDCOffset;
import io.tapdata.flow.engine.V2.task.preview.StopBatchReadException;
import io.tapdata.Runnable.LoadSchemaRunner;
import io.tapdata.flow.engine.V2.util.TaskAnalyze;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.functions.connector.source.BatchReadFunction;
import io.tapdata.task.skiperrortable.ISkipErrorTable;
import io.tapdata.threadgroup.CpuMemoryCollector;
import io.tapdata.flow.engine.V2.util.GraphUtil;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.flow.engine.V2.util.TapEventUtil;
import io.tapdata.flow.engine.V2.util.TargetTapEventFilter;
import io.tapdata.inspect.AutoRecovery;
import io.tapdata.metric.collector.ISyncMetricCollector;
import io.tapdata.milestone.MilestoneStage;
import io.tapdata.milestone.MilestoneStatus;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.observable.logging.debug.DataCacheFactory;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.Capability;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.merge.MergeInfo;
import io.tapdata.pdk.apis.entity.merge.MergeLookupResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.apis.functions.connector.target.*;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.async.AsyncUtils;
import io.tapdata.pdk.core.async.ThreadPoolExecutorEx;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.pdk.core.executor.ThreadFactory;
import io.tapdata.pdk.core.monitor.PDKInvocationMonitor;
import io.tapdata.pdk.core.utils.CommonUtils;
import io.tapdata.schema.TapTableMap;
import io.tapdata.supervisor.TaskNodeInfo;
import io.tapdata.supervisor.TaskResourceSupervisorManager;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.ThreadContext;
import org.bson.types.ObjectId;
import org.jetbrains.annotations.NotNull;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static io.tapdata.entity.event.TapCallbackOffset.*;
import static io.tapdata.entity.simplify.TapSimplify.*;
import static io.tapdata.flow.engine.V2.util.PdkUtil.ENCODE_PREFIX;

/**
 * @author samuel
 * @Description
 * @create 2022-05-11 14:58
 **/
@Slf4j
public abstract class HazelcastTargetPdkBaseNode extends HazelcastPdkBaseNode {
    private static final String TAG = HazelcastTargetPdkDataNode.class.getSimpleName();
    public static final long DEFAULT_TARGET_BATCH_INTERVAL_MS = 1000;
    public static final int DEFAULT_TARGET_BATCH = 1000;
    public static final int TARGET_QUEUE_FACTOR = 2;
    public static final int COMPRESS_STREAM_OFFSET_STRING_LENGTH_THRESHOLD = 100;
    protected Map<String, SyncProgress> syncProgressMap = new ConcurrentHashMap<>();
    private final Map<String, Map<String, TapField>> discoveredTargetFieldMaps = new ConcurrentHashMap<>();
    private AtomicBoolean firstBatchEvent = new AtomicBoolean();
    private AtomicBoolean firstStreamEvent = new AtomicBoolean();
    protected Map<String, List<String>> updateConditionFieldsMap = new HashMap<>();
    protected String writeStrategy = "updateOrInsert";
    private AtomicBoolean flushOffset = new AtomicBoolean(false);
    protected AtomicBoolean uploadDagService;
    private List<MetadataInstancesDto> insertMetadata;
    private Map<String, MetadataInstancesDto> updateMetadata;
    private List<String> removeMetadata;
    private boolean initialConcurrent;
    private int initialConcurrentWriteNum;
    private boolean cdcConcurrent;
    private int cdcConcurrentWriteNum;
    protected Map<String, List<String>> concurrentWritePartitionMap;
    private PartitionConcurrentProcessor initialPartitionConcurrentProcessor;
    private PartitionConcurrentProcessor cdcPartitionConcurrentProcessor;
    private LinkedBlockingQueue<TapdataEvent> tapEventQueue;
    private LinkedBlockingQueue<TapdataEvent> tapEventProcessQueue;
    private final Object saveSnapshotLock = new Object();
    private final Object uploadDagLock = new Object();
    private ThreadPoolExecutorEx queueConsumerThreadPool;
    private boolean inCdc = false;
    protected int targetBatch;
    protected long targetBatchIntervalMs;
    private TargetTapEventFilter targetTapEventFilter;
    protected final List<String> exactlyOnceWriteTables = new ArrayList<>();
    protected final ConcurrentHashMap<String, List<String>> exactlyOnceWriteNeedLookupTables = new ConcurrentHashMap<>();
    protected CheckExactlyOnceWriteEnableResult checkExactlyOnceWriteEnableResult;

    private final List<ExactlyOnceWriteCleanerEntity> exactlyOnceWriteCleanerEntities = new ArrayList<>();
    protected int originalWriteQueueCapacity;
    protected int writeQueueCapacity;
    protected final int[] dynamicAdjustQueueLock = new int[0];
    private final ScheduledExecutorService flushOffsetExecutor;
    protected ISyncMetricCollector syncMetricCollector;

    protected Boolean unwindProcess = false;
    protected boolean illegalDateAcceptable = false;
    protected ConcurrentHashMap<String, Boolean> everHandleTapTablePrimaryKeysMap;
    TaskResourceSupervisorManager taskResourceSupervisorManager = InstanceFactory.bean(TaskResourceSupervisorManager.class);
    private TapCodecsFilterManager codecsFilterManagerForBatchRead;
	protected boolean syncTargetPartitionTableEnable;
	protected TargetAllInitialCompleteNotify targetAllInitialCompleteNotify;
	protected Connections sourceConnection;
    private final ITaskInspect taskInspect;
    protected final ISkipErrorTable skipErrorTable;
	protected final Map<String, ConnectorNode> sourceConnectorNodeMap = new ConcurrentHashMap<>();
	protected final Map<String, Boolean> startTransactionMap = new ConcurrentHashMap<>();
	protected boolean offsetCallbackEnable = false;
	protected OverflowToRocksDBSet exactlyOnceCache = new OverflowToRocksDBSet();
	private final Object exactlyOnceLookupLock = new Object();
	// Only tables actually encountered by CDC workers keep the recovery snapshot alive.
	private final Map<String, Set<String>> activeExactlyOnceLookupTables = new HashMap<>();
	private int exactlyOnceLookupsInFlight;
	private final Object exactlyOnceMqLoadLock = new Object();
	protected TapTable exactlyOnceTable;
	private Long earliestTimestamp = Long.MAX_VALUE;
	private final Map<String, Long> firstCDCTimestampMap = new ConcurrentHashMap<>();
	private final Map<String, Long> lastCDCTimestampMap = new ConcurrentHashMap<>();
	protected int sourceNodeCount;
	protected StreamReadTag streamReadTag;

	@Override
	protected Map<String, TapField> targetFieldMapForFromTapValue(String targetTableName, Map<String, TapField> logicalFieldMap) {
		Map<String, TapField> physicalFieldMap = discoveredTargetFieldMaps.get(targetTableName);
		if (MapUtils.isEmpty(physicalFieldMap)) return logicalFieldMap;
		if (MapUtils.isEmpty(logicalFieldMap)) return physicalFieldMap;
		Map<String, TapField> targetFields = new LinkedHashMap<>(logicalFieldMap);
		targetFields.putAll(physicalFieldMap);
		return targetFields;
	}

	protected void cacheDiscoveredTargetFields(TapTable physicalTable) {
		if (null == physicalTable || StringUtils.isBlank(physicalTable.getId())
				|| MapUtils.isEmpty(physicalTable.getNameFieldMap())) {
			return;
		}
		discoveredTargetFieldMaps.put(physicalTable.getId(), physicalTable.getNameFieldMap());
	}

	protected void invalidateDiscoveredTargetFields(String tableId) {
		if (StringUtils.isNotBlank(tableId)) discoveredTargetFieldMaps.remove(tableId);
	}

	protected void invalidateDiscoveredTargetField(String tableId, String fieldName) {
		if (StringUtils.isBlank(tableId) || StringUtils.isBlank(fieldName)) return;
		discoveredTargetFieldMaps.computeIfPresent(tableId, (id, fields) -> {
			Map<String, TapField> retained = new LinkedHashMap<>(fields);
			retained.remove(fieldName);
			return retained.isEmpty() ? null : retained;
		});
	}

	/**
	 * Discover sink physical schema separately from the task's logical model. The logical
	 * TapTableMap remains unchanged, while value codecs can use existing target column types.
	 */
	protected static boolean isExactlyOnceCacheTableName(String tableName, TapTable currentExactlyOnceTable, Node<?> node) {
		if (StringUtils.isBlank(tableName)) {
			return false;
		}
		if (ExactlyOnceUtil.EXACTLY_ONCE_CACHE_TABLE_NAME.equals(tableName)) {
			return true;
		}
		if (currentExactlyOnceTable != null && tableName.equals(currentExactlyOnceTable.getId())) {
			return true;
		}
		return node != null && node.getId() != null
				&& (ExactlyOnceUtil.EXACTLY_ONCE_CACHE_TABLE_NAME + "_" + node.getId().replace("-", "")).equals(tableName);
	}

	protected void discoverTargetPhysicalFields(Collection<String> targetTableNames) {
		if (CollectionUtils.isEmpty(targetTableNames) || null == getConnectorNode()) {
			return;
		}
		try {
			List<String> tableNames = targetTableNames.stream()
					.filter(StringUtils::isNotBlank)
					.filter(name -> !isExactlyOnceCacheTableName(name, exactlyOnceTable, getNode()))
					.distinct()
					.collect(Collectors.toList());
			if (CollectionUtils.isEmpty(tableNames)) {
				return;
			}
			LoadSchemaRunner.pdkDiscoverSchema(getConnectorNode(), tableNames, physicalTable -> {
				cacheDiscoveredTargetFields(physicalTable);
			});
			if (obsLogger != null) {
				obsLogger.info("Discovered physical target fields for {} of {} target tables",
						discoveredTargetFieldMaps.size(), tableNames.size());
			}
		} catch (Exception error) {
			if (obsLogger != null) {
				obsLogger.warn("Could not discover physical target schema; value codecs will fall back to the logical model: {}",
						error.getMessage());
			}
		}
	}

	public HazelcastTargetPdkBaseNode(DataProcessorContext dataProcessorContext) {
        super(dataProcessorContext);
        initQueueConsumerThreadPool();
        //threadPoolExecutorEx = AsyncUtils.createThreadPoolExecutor("Target-" + getNode().getName() + "@task-" + dataProcessorContext.getTaskDto().getName(), 1, new ConnectorOnTaskThreadGroup(dataProcessorContext), TAG);
        flushOffsetExecutor = new ScheduledThreadPoolExecutor(1, r -> {
            Thread thread = new Thread(r);
            thread.setName(String.format("Flush-Offset-Thread-%s(%s)-%s(%s)", dataProcessorContext.getTaskDto().getName(), dataProcessorContext.getTaskDto().getId().toHexString(), getNode().getName(), getNode().getId()));
            return thread;
        });
        skipErrorTable = ISkipErrorTable.get(Optional.ofNullable(dataProcessorContext.getTaskDto()).map(TaskDto::getId).map(ObjectId::toHexString).orElse(null));
        TaskMilestoneFuncAspect.execute(dataProcessorContext, MilestoneStage.INIT_TRANSFORMER, MilestoneStatus.RUNNING);
        String taskId = Optional.ofNullable(dataProcessorContext)
            .map(ProcessorBaseContext::getTaskDto)
            .map(BaseDto::getId)
            .map(ObjectId::toHexString)
            .orElse(null);
        this.taskInspect = TaskInspectHelper.get(taskId);
    }

    @Override
    protected void doInit(@NotNull Context context) throws TapCodeException {
		this.sourceNodeCount = TaskAnalyze.sourceNodeCount(dataProcessorContext.getTaskDto());
        syncMetricCollector = ISyncMetricCollector.init(dataProcessorContext);
		queueConsumerThreadPool.submitSync(() -> {
			super.doInit(context);
			initShareCdcCollectorIfNeed();
			initOffsetCallbackEnable();
			checkUnwindConfiguration();
			createPdkAndInit(context);
			everHandleTapTablePrimaryKeysMap = new ConcurrentHashMap<>();
			initExactlyOnceWriteIfNeed();
			initTargetVariable();
			initTargetQueueConsumer();
			initTargetConcurrentProcessorIfNeed();
			initTapEventFilter();
			initIllegalDateAcceptable();
            initSyncProgressMap();
			flushOffsetExecutor.scheduleWithFixedDelay(this::saveToSnapshot, 10L, 10L, TimeUnit.SECONDS);
			initCodecsFilterManager();
			findReplicationSourceConnection();
		});
		Thread.currentThread().setName(String.format("Target-Process-%s[%s]", getNode().getName(), getNode().getId()));
		initSyncPartitionTableEnable();
	}

	protected void addDatabaseNodeTable(List<String> tables) {
		TapTableMap<String, TapTable> tapTableMap = processorBaseContext.getTapTableMap();
		if (tapTableMap == null) {
			return;
		}
		Set<String> tableNames = tapTableMap.keySet();
		if (tableNames.isEmpty()) {
			return;
		}
		tables.addAll(tableNames);
	}

	protected void initShareCdcCollectorIfNeed() {
		TaskDto taskDto = dataProcessorContext.getTaskDto();
		Boolean shareCache = taskDto.getShareCdcEnable();
		if (null == shareCache || !shareCache) {
			obsLogger.info("The task configuration has not enabled shared mining, and the target node does not need to enable it");
			return;
		}
		settingService.loadSettings(SettingType.SHARE_CDC_ENABLE.getKey());
		Setting setting = settingService.getSetting(SettingType.SHARE_CDC_ENABLE.getKey());
		if (null == setting) {
			obsLogger.info("The system configuration did not find the global configuration item for shared mining, and the target node does not need to enable shared mining");
			return;
		}
		boolean ableShareCdc = SettingValueUtil.getBoolean(setting.getValue(), setting.getDefault_value());
		if (!ableShareCdc) {
			obsLogger.info("System configuration enables shared mining global configuration items, and the target node does not need to enable shared mining");
			return;
		}
		Node<?> node = getNode();
		List<String> tables = new ArrayList<>();
		if (node instanceof TableNode tableNode) {
			tables.add(tableNode.getTableName());
		} else if (node instanceof DatabaseNode) {
			addDatabaseNodeTable(tables);
		} else {
			return;
		}
		if (tables.isEmpty()) {
			return;
		}
		String connectionId = ((DataParentNode<?>) node).getConnectionId();
		streamReadTag = new StreamReadTag(this.sourceNodeCount, () -> {
			long startTime = System.currentTimeMillis();
			Map<String, Object> body = new HashMap<>();
			body.put("connectionId", connectionId);
			body.put("tableNames", tables);
			body.put("nodeConfig", Map.of("enableFillingModifiedData", false, "noCursorTimeout", false, "preImage", true, "writeConcern", "w1"));
			try {
				this.clientMongoOperator.postOne(body, "logcollector/start-and-wait", Map.class);
				long endTime = System.currentTimeMillis();
				obsLogger.info("The system configuration has enabled the shared mining global configuration item, and the task has enabled the shared mining switch. The target table has been added to the mining task, time cost {}ms", endTime - startTime);
			} catch (Exception e) {
				obsLogger.warn("The system configuration has enabled the global configuration item for shared mining, and the task has turned on the shared mining switch. However, the target table has not been properly added to the mining task: {}", e.getMessage());
			}
		});
	}

	protected void initFlushOffsetConsumer() {
		if (!offsetCallbackEnable) {
			return;
		}
		TapConnectionContext connectionContext = getConnectorNode().getConnectorContext();
		connectionContext.setFlushOffsetCallback(callbackOffset -> {
			if (callbackOffset instanceof TapCallbackOffset) {
				TapCallbackOffset tapOffset = (TapCallbackOffset) callbackOffset;

				Object streamOffset = tapOffset.get(KEY_STREAM_OFFSET);
				String tableId = (String) tapOffset.get(KEY_TABLE_ID);
				String syncStage = (String) tapOffset.get(KEY_SYNC_STAGE);
				Long sourceTime = (Long) tapOffset.get(KEY_SOURCE_TIME);
				Long eventTime = (Long) tapOffset.get(KEY_EVENT_TIME);
				Object nodeIds = tapOffset.get(KEY_NODE_IDS);

				// 构建 TapdataEvent
				TapdataEvent tapdataEvent = new TapdataEvent();
				tapdataEvent.setStreamOffset(streamOffset);
				if (syncStage != null) {
					tapdataEvent.setSyncStage(parseSyncStageSafely(syncStage, SyncStage.CDC));
				}
				tapdataEvent.setSourceTime(sourceTime);

				// 创建一个 TapRecordEvent 用于携带 tableId 和 eventTime
				TapInsertRecordEvent tapRecordEvent = new TapInsertRecordEvent();
				tapRecordEvent.setTableId(tableId);
				tapRecordEvent.setReferenceTime(eventTime);
				tapdataEvent.setTapEvent(tapRecordEvent);

				Node<?> node = processorBaseContext.getNode();
				String syncProgressKey = null;
				if (nodeIds instanceof List<?> nodeIdList && !nodeIdList.isEmpty()) {
                    syncProgressKey = nodeIdList.get(0) + "," + node.getId();
				}

				synchronized (saveSnapshotLock) {
					SyncProgress syncProgress = syncProgressKey == null
							? new SyncProgress()
							: syncProgressMap.computeIfAbsent(syncProgressKey, key -> new SyncProgress());
					flushOffsetCallback(tapdataEvent, syncProgress);
				}
				saveToSnapshot();
			}
		});
	}

	/**
	 * Initialization: Whether the target has enabled synchronization of partition tables
	 * */
	protected void initSyncPartitionTableEnable() {
		Node<?> node = getNode();
		this.syncTargetPartitionTableEnable = node instanceof DataParentNode && Boolean.TRUE.equals(((DataParentNode<?>) node).getSyncTargetPartitionTableEnable());
        if (this.syncTargetPartitionTableEnable && obsLogger != null)
            obsLogger.info("Enable partition table support for target database");
	}

    protected void initSyncProgressMap() {
		Map<String, SyncProgress> allSyncProgress = foundAllSyncProgress(dataProcessorContext.getTaskDto().getAttrs());
		String nodeId = getNode().getId();
		for (Map.Entry<String, SyncProgress> entry : allSyncProgress.entrySet()) {
			String key = entry.getKey();
			String[] nodeIds = key.split(",");
			if (nodeId.equals(nodeIds[1])) {
				readBatchOffset(entry.getValue());
				syncProgressMap.put(entry.getKey(), entry.getValue());
			}
		}
	}

	@Override
	protected void readBatchOffset(SyncProgress syncProgress) {
		try {
			super.readBatchOffset(syncProgress);
		} catch (CoreException e) {
			errorHandle(syncProgress, e);
		}
	}

	protected void errorHandle(SyncProgress syncProgress, CoreException e) {
		if (null != e.getMessage() && e.getMessage().contains("ClassNotFoundException")) {
			obsLogger.warn("Decode batch offset failed, as class not found, will ignore, message: {}", e.getMessage());
			syncProgress.setBatchOffsetObj(new ConcurrentHashMap<>());
		} else {
			throw new TapCodeException(e.getMessage(), e);
		}
	}

	protected void initCodecsFilterManager() {
        Optional.ofNullable(getConnectorNode()).ifPresent(connectorNode -> codecsFilterManager = connectorNode.getCodecsFilterManager());
        Optional.ofNullable(getConnectorNode()).ifPresent(connectorNode -> codecsFilterManagerForBatchRead = connectorNode.getCodecsFilterManagerSchemaEnforced());
    }

	protected void findReplicationSourceConnection() {
		Node<?> node = dataProcessorContext.getNode();
		List<Node<?>> sourceDatabaseNodes = GraphUtil.predecessors(node, n -> n instanceof DatabaseNode);
		if (CollectionUtils.isEmpty(sourceDatabaseNodes)) {
			return;
		}
		DatabaseNode sourceDatabase = (DatabaseNode) sourceDatabaseNodes.get(0);
		sourceConnection = ConnectionUtil.getConnection(sourceDatabase.getConnectionId(), null);
	}

    @Override
    protected boolean isRunning() {
        return super.isRunning();
    }

    /**
     * Whether this target node has entered close and must not advance checkpoints
     * for writes that may have been skipped. Subclasses that track a close flag override this.
     */
    protected boolean isClosed() {
        return false;
    }

    @Override
    protected void doInitWithDisableNode(@NotNull Context context) throws TapCodeException {
        queueConsumerThreadPool.submitSync(() -> {
            super.doInitWithDisableNode(context);
            createPdkAndInit(context);
        });
        Thread.currentThread().setName(String.format("Target-Process-%s[%s]", getNode().getName(), getNode().getId()));
        everHandleTapTablePrimaryKeysMap = new ConcurrentHashMap<>();
    }

    protected void initQueueConsumerThreadPool() {
        ConcurrentHashSet<TaskNodeInfo> taskNodeInfos = taskResourceSupervisorManager.getTaskNodeInfos();
        ThreadGroup connectorOnTaskThreadGroup = getReuseOrNewThreadGroup(taskNodeInfos);
        queueConsumerThreadPool = AsyncUtils.createThreadPoolExecutor(String.format("Target-Queue-Consumer-%s[%s]@task-%s", getNode().getName(), getNode().getId(), dataProcessorContext.getTaskDto().getName()), 2, connectorOnTaskThreadGroup, TAG);
		CpuMemoryCollector.registerTask(getNode().getId(), (ThreadFactory) queueConsumerThreadPool.getThreadFactory());
	}

    protected void initExactlyOnceWriteIfNeed() {
        checkExactlyOnceWriteEnableResult = enableExactlyOnceWrite();
		CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode mode = checkExactlyOnceWriteEnableResult.getMode();
		if (!checkExactlyOnceWriteEnableResult.getEnable()) {
            if (StringUtils.isNotBlank(checkExactlyOnceWriteEnableResult.getMessage())) {
                obsLogger.trace("Node({}) exactly once write is disabled, reason: {}", getNode().getName(), checkExactlyOnceWriteEnableResult.getMessage());
            }
            return;
        }
        ConnectorNode connectorNode = getConnectorNode();
        ConnectorFunctions connectorFunctions = connectorNode.getConnectorFunctions();

        exactlyOnceTable = ExactlyOnceUtil.generateExactlyOnceTableForNode(getConnectorNode(), (mode == CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.MQ_MODE ? getNode().getId().replace("-", "") : null));
        if (null != dataProcessorContext.getTapTableMap()) {
            dataProcessorContext.getTapTableMap().putNew(exactlyOnceTable.getId(), exactlyOnceTable, exactlyOnceTable.getId());
        }
        boolean create = createTable(exactlyOnceTable, new AtomicBoolean(), true);
        if (create && mode == CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.SQL_MODE) {
            obsLogger.trace("Create exactly once write cache table: {}", exactlyOnceTable);
            CreateIndexFunction createIndexFunction = connectorFunctions.getCreateIndexFunction();
            TapCreateIndexEvent indexEvent = createIndexEvent(exactlyOnceTable.getId(), exactlyOnceTable.getIndexList());
            PDKInvocationMonitor.invoke(
                    getConnectorNode(), PDKMethod.TARGET_CREATE_INDEX,
                    () -> createIndexFunction.createIndex(getConnectorNode().getConnectorContext(), exactlyOnceTable, indexEvent), TAG, buildErrorConsumer(exactlyOnceTable.getId()));
        }
        Node node = getNode();
        if (node instanceof TableNode) {
            TableNode tableNode = (TableNode) node;
            String tableName = tableNode.getTableName();
            exactlyOnceWriteTables.add(tableName);
			if (mode == CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.MQ_MODE) {
				refreshTableTTL(connectorFunctions, exactlyOnceTable, Duration.ofDays(tableNode.getIncrementExactlyOnceEnableTimeWindowDay()));
			} else {
				ExactlyOnceWriteCleanerEntity exactlyOnceWriteCleanerEntity = new ExactlyOnceWriteCleanerEntity(
						tableName,
						tableNode.getId(),
						tableNode.getIncrementExactlyOnceEnableTimeWindowDay(),
						tableNode.getConnectionId()
				);
				ExactlyOnceWriteCleaner.getInstance().registerCleaner(exactlyOnceWriteCleanerEntity);
				exactlyOnceWriteCleanerEntities.add(exactlyOnceWriteCleanerEntity);
				obsLogger.trace("Registered exactly once write cleaner: {}", exactlyOnceWriteCleanerEntity);
			}
        } else if (node instanceof DatabaseNode) {
			com.tapdata.tm.commons.dag.vo.SyncObjects syncTables = ((DatabaseNode) node).getSyncObjects().stream().filter(o -> o.getType().equals(SyncObjects.TABLE_TYPE)).findFirst().orElse(null);
			if (syncTables != null) {
				if (mode == CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.MQ_MODE) {
					refreshTableTTL(connectorFunctions, exactlyOnceTable, Duration.ofDays(((DatabaseNode) node).getIncrementExactlyOnceEnableTimeWindowDay()));
				}
				List<String> objectNames = syncTables.getObjectNames();
				if (CollectionUtils.isNotEmpty(objectNames)) {
					objectNames.forEach(tableName -> {
						if (mode == CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.SQL_MODE) {
							ExactlyOnceWriteCleanerEntity exactlyOnceWriteCleanerEntity = new ExactlyOnceWriteCleanerEntity(
									tableName,
									node.getId(),
									((DatabaseNode) node).getIncrementExactlyOnceEnableTimeWindowDay(),
									((DatabaseNode) node).getConnectionId()
							);
							ExactlyOnceWriteCleaner.getInstance().registerCleaner(exactlyOnceWriteCleanerEntity);
							exactlyOnceWriteCleanerEntities.add(exactlyOnceWriteCleanerEntity);
							obsLogger.trace("Registered exactly once write cleaner: {}", exactlyOnceWriteCleanerEntity);
						}
						exactlyOnceWriteTables.add(tableName);
					});
				}
			}
		}
        obsLogger.info("Exactly once write has been enabled, and the effective table is: {}", StringUtil.subLongString(Arrays.toString(exactlyOnceWriteTables.toArray()), 100, "..."));
    }

	private void refreshTableTTL(ConnectorFunctions connectorFunctions, TapTable exactlyOnceTable, Duration duration) {
		obsLogger.trace("Exactly once write enabled with MQ mode, refresh table ttl: {}", exactlyOnceTable);
		AlterTableTTLFunction alterTableTTLFunction = connectorFunctions.getAlterTableTTLFunction();
		if (alterTableTTLFunction != null) {
			TapAlterTableTTLEvent alterTableTTLEvent = new TapAlterTableTTLEvent();
			alterTableTTLEvent.setTableId(exactlyOnceTable.getId());
			alterTableTTLEvent.duration(duration);
			PDKInvocationMonitor.invoke(
					getConnectorNode(), PDKMethod.TARGET_ALTER_TABLE,
					() -> alterTableTTLFunction.alterTableTTL(getConnectorNode().getConnectorContext(), alterTableTTLEvent), TAG, buildErrorConsumer(exactlyOnceTable.getId()));
		}
	}

	private void cacheExactlyOnceIds(ConnectorNode connectorNode, String table, Long fromTime) {
		TapTable tapTable = dataProcessorContext.getTapTableMap().get(ExactlyOnceUtil.EXACTLY_ONCE_CACHE_TABLE_NAME);
		Map<String, Object> match = new HashMap<>();
		match.put(ExactlyOnceUtil.NODE_ID_COL_NAME, getNode().getId());
		match.put(ExactlyOnceUtil.TABLE_NAME_COL_NAME, table);
		QueryOperator op = QueryOperator.gte(ExactlyOnceUtil.TIMESTAMP_COL_NAME, fromTime);
		TapAdvanceFilter tapAdvanceFilter = TapAdvanceFilter.create().match(DataMap.create(match)).op(op);
		ConnectorFunctions connectorFunctions = connectorNode.getConnectorFunctions();
		QueryByAdvanceFilterFunction queryByAdvanceFilterFunction = connectorFunctions.getQueryByAdvanceFilterFunction();
		PDKMethodInvoker pdkMethodInvoker = createPdkMethodInvoker();
		try {
			PDKInvocationMonitor.invoke(connectorNode, PDKMethod.SOURCE_QUERY_BY_ADVANCE_FILTER,
					pdkMethodInvoker.runnable(
							() -> {
								try {
									queryByAdvanceFilterFunction.query(connectorNode.getConnectorContext(), tapAdvanceFilter, tapTable, rs -> {
										if (null != rs.getError()) {
											throw new TapCodeException(TapExactlyOnceWriteExCode_22.CHECK_CACHE_FAILED, "Check cache failed by filter: " + tapAdvanceFilter, rs.getError());
										}
										rs.getResults().forEach(result -> {
                                            try {
												String exactlyOnceIds = StringCompression.uncompressV2(String.valueOf(result.get(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME)));
												lastCDCTimestampMap.merge(String.valueOf(result.get(ExactlyOnceUtil.TABLE_NAME_COL_NAME)), Long.parseLong(String.valueOf(result.get(ExactlyOnceUtil.TIMESTAMP_COL_NAME))), Math::max);
												exactlyOnceCache.addAll(Arrays.stream(exactlyOnceIds.split("\\t")).toList());
                                            } catch (IOException e) {
												throw new TapCodeException(TapExactlyOnceWriteExCode_22.WRITE_CACHE_FAILED,
														"Uncompress exactly-once IDs failed for table: " + result.get(ExactlyOnceUtil.TABLE_NAME_COL_NAME), e);
                                            }
										});
									});
								} catch (Exception e) {
									throwTapCodeException(e, new TapCodeException(TapExactlyOnceWriteExCode_22.CHECK_CACHE_FAILED).dynamicDescriptionParameters(tapAdvanceFilter, ExactlyOnceUtil.EXACTLY_ONCE_CACHE_TABLE_NAME));
								}
							}
					));
		} finally {
			removePdkMethodInvoker(pdkMethodInvoker);
		}
	}

	private void cacheExactlyOnceIdsForTask(ConnectorNode connectorNode, TapTable exactlyOnceTable, Long fromTime, Long toTime) {
		if (!isRunning() || Thread.currentThread().isInterrupted()) {
			return;
		}
		BatchReadFunction batchReadFunction = connectorNode.getConnectorFunctions().getBatchReadFunction();
		if (batchReadFunction == null) {
			return;
		}
		PDKMethodInvoker pdkMethodInvoker = createPdkMethodInvoker();
		try {
			PDKInvocationMonitor.invoke(getConnectorNode(), PDKMethod.SOURCE_BATCH_READ,
					pdkMethodInvoker.runnable(() -> {
						try {
							batchReadFunction.batchRead(connectorNode.getConnectorContext(), exactlyOnceTable, fromTime, 100, (events, offset) -> {
								if (!isRunning() || Thread.currentThread().isInterrupted()) {
									throw new StopBatchReadException();
								}
								for (TapEvent tapEvent : events) {
									if (tapEvent instanceof TapInsertRecordEvent insertRecordEvent) {
										long timestamp = Long.parseLong(String.valueOf(insertRecordEvent.getAfter().get(ExactlyOnceUtil.TIMESTAMP_COL_NAME)));
										if (toTime != null && timestamp > toTime) {
											throw new StopBatchReadException();
										}
										try {
											String exactlyOnceIds = StringCompression.uncompressV2(String.valueOf(insertRecordEvent.getAfter().get(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME)));
											lastCDCTimestampMap.merge(String.valueOf(insertRecordEvent.getAfter().get(ExactlyOnceUtil.TABLE_NAME_COL_NAME)), Long.parseLong(String.valueOf(insertRecordEvent.getAfter().get(ExactlyOnceUtil.TIMESTAMP_COL_NAME))), Math::max);
											exactlyOnceCache.addAll(Arrays.stream(exactlyOnceIds.split("\\t")).toList());
										} catch (IOException e) {
											throw new TapCodeException(TapExactlyOnceWriteExCode_22.WRITE_CACHE_FAILED,
													"Uncompress exactly-once IDs failed for table: " + insertRecordEvent.getAfter().get(ExactlyOnceUtil.TABLE_NAME_COL_NAME), e);
										}
									}
								}
							});
						} catch (Exception e) {
							if (null != CommonUtils.matchThrowable(e, StopBatchReadException.class)) {
								return;
							}
							throwTapCodeException(e, new TapCodeException(TapExactlyOnceWriteExCode_22.CHECK_CACHE_FAILED).dynamicDescriptionParameters("", exactlyOnceTable.getId()));
						}
					})
			);
		} finally {
			removePdkMethodInvoker(pdkMethodInvoker);
		}
	}

    protected void checkUnwindConfiguration() {
        TaskDto taskDto = dataProcessorContext.getTaskDto();
        taskDto.getDag().getNodes().forEach(node -> {
            if (node instanceof UnwindProcessNode) this.unwindProcess = true;
        });
        if (this.unwindProcess && getNode() instanceof TableNode) {
            DmlPolicy dmlPolicy = ((TableNode) getNode()).getDmlPolicy();
            if (null != dmlPolicy) {
                DmlPolicyEnum insertPolicy = ((TableNode) getNode()).getDmlPolicy().getInsertPolicy();
                if (null != insertPolicy && !insertPolicy.equals(DmlPolicyEnum.just_insert)) {
                    dmlPolicy.setInsertPolicy(DmlPolicyEnum.just_insert);
                    obsLogger.warn("The node write strategy using Unwind must be just_insert,Will automatically modify the write policy.");
                }
            } else {
                DmlPolicy policy = new DmlPolicy();
                policy.setInsertPolicy(DmlPolicyEnum.just_insert);
                policy.setUpdatePolicy(DmlPolicyEnum.ignore_on_nonexists);
                ((TableNode) getNode()).setDmlPolicy(policy);
                obsLogger.warn("The node write strategy using Unwind must be just_insert,Will automatically modify the write policy.");
            }
        }
    }

    protected void doCreateTable(TapTable tapTable, AtomicReference<TapCreateTableEvent> tapCreateTableEvent, Runnable runnable,AtomicBoolean succeed) {
		TapTable finalTapTable = new TapTable();
		handleTapTablePrimaryKeys(tapTable);
		BeanUtil.copyProperties(tapTable, finalTapTable);
		if(unwindProcess){
			ignorePksAndIndices(finalTapTable, null);
		}
		tapCreateTableEvent.set(createTableEvent(finalTapTable));
		if (null != sourceConnection) {
			tapCreateTableEvent.get().database(sourceConnection.getDatabase_name());
			tapCreateTableEvent.get().schema(sourceConnection.getDatabase_owner());
		}
		masterTableId(tapCreateTableEvent.get(), tapTable);
		runnable.run();
		if(succeed.get()) {
			clientMongoOperator.insertOne(Collections.singletonList(finalTapTable),
					ConnectorConstant.CONNECTION_COLLECTION + "/load/part/tables/" + dataProcessorContext.getTargetConn().getId());
		}else{
			clientMongoOperator.insertOne(Collections.singletonList(finalTapTable.getName()),
					ConnectorConstant.CONNECTION_COLLECTION + "/load/part/tablesByName/" + dataProcessorContext.getTargetConn().getId());
		}
	}

	protected boolean createPartitionTable(CreatePartitionTableFunction createPartitionTableFunction,
										   AtomicBoolean succeed,
										   TapTable tapTable,
										   boolean init,
										   AtomicReference<TapCreateTableEvent> tapCreateTableEvent) {
		doCreateTable(tapTable, tapCreateTableEvent, () -> {
			final ConnectorNode connectorNode = getConnectorNode();
			final TapConnectorContext connectorContext = connectorNode.getConnectorContext();
			final TapCreateTableEvent createTableEvent = tapCreateTableEvent.get();
			executeDataFuncAspect(CreateTableFuncAspect.class, () -> new CreateTableFuncAspect()
					.createTableEvent(createTableEvent)
					.setInit(init)
					.connectorContext(connectorContext)
					.dataProcessorContext(dataProcessorContext)
					.start(), (createTableFuncAspect ->
					PDKInvocationMonitor.invoke(connectorNode, PDKMethod.CREATE_PARTITION_TABLE_FUNCTION, () -> {
						final CreateTableOptions createTableOptions = createPartitionTableFunction.createTable(connectorContext, createTableEvent);
						succeed.set(!createTableOptions.getTableExists());
						Optional.ofNullable(createTableFuncAspect).ifPresent(aspect -> aspect.createTableOptions(createTableOptions));
					}, TAG, buildErrorConsumer(createTableEvent.getTableId()))));
		},succeed);
		return true;
	}

	protected boolean createSubPartitionTable(CreatePartitionSubTableFunction createSubPartitionTableFunction,
										   AtomicBoolean succeed,
										   TapTable tapTable,
										   boolean init,
										   AtomicReference<TapCreateTableEvent> tapCreateTableEvent) {
		final ConnectorNode connectorNode = getConnectorNode();
		final TapConnectorContext connectorContext = connectorNode.getConnectorContext();
		final String subTableId = tapTable.getId();
		doCreateTable(tapTable, tapCreateTableEvent, () -> {
			final TapCreateTableEvent createTableEvent = tapCreateTableEvent.get();
			executeDataFuncAspect(CreateTableFuncAspect.class, () -> new CreateTableFuncAspect()
					.createTableEvent(createTableEvent)
					.setInit(init)
					.connectorContext(connectorContext)
					.dataProcessorContext(dataProcessorContext)
					.start(), (createTableFuncAspect ->
					PDKInvocationMonitor.invoke(connectorNode, PDKMethod.CREATE_PARTITION_SUB_TABLE_FUNCTION, () -> {
						final CreateTableOptions createTableOptions = createSubPartitionTableFunction.createSubPartitionTable(
									connectorContext,
									createTableEvent,
									subTableId
								);
						succeed.set(!Boolean.TRUE.equals(createTableOptions.getTableExists()));
						Optional.ofNullable(createTableFuncAspect).ifPresent(aspect -> aspect.createTableOptions(createTableOptions));
					}, TAG, buildErrorConsumer(createTableEvent.getTableId()))));
		},succeed);
		return true;
	}

	protected boolean createTable(TapTable tapTable, AtomicBoolean succeed,boolean init) {
		if (getNode().disabledNode()) {
			obsLogger.trace("Target node has been disabled, task will skip: create table");
			return false;
		}
		if (!this.syncTargetPartitionTableEnable && tapTable.checkIsSubPartitionTable()) {
			obsLogger.trace("Target node not enable partition, task will skip: create subpartition table {}",
					tapTable.getId());
			return false;
		}
		AtomicReference<TapCreateTableEvent> tapCreateTableEvent = new AtomicReference<>();
		boolean createdTable;
		boolean createPartitionTable;
		boolean createSubPartitionTable;
		try {
			CreateTableFunction createTableFunction = getConnectorNode().getConnectorFunctions().getCreateTableFunction();
			CreateTableV2Function createTableV2Function = getConnectorNode().getConnectorFunctions().getCreateTableV2Function();
			createdTable = createTableV2Function != null || createTableFunction != null;

			CreatePartitionTableFunction createPartitionTableFunction = getConnectorNode().getConnectorFunctions().getCreatePartitionTableFunction();
			CreatePartitionSubTableFunction createPartitionSubTableFunction = getConnectorNode().getConnectorFunctions().getCreatePartitionSubTableFunction();
			createPartitionTable = this.syncTargetPartitionTableEnable
					&& tapTable.checkIsMasterPartitionTable()
					&& Objects.nonNull(createPartitionTableFunction);
			createSubPartitionTable = tapTable.checkIsSubPartitionTable()
					&& Objects.nonNull(createPartitionSubTableFunction);
            if (createSubPartitionTable && !this.syncTargetPartitionTableEnable) {
                obsLogger.warn("Target has be close partition table sync, create sub partition table [{}] be ignore", tapTable.getId());
                return false;
			}
			if (createSubPartitionTable && null != tapTable.getPartitionInfo() && tapTable.getPartitionInfo().isInvalidType()) {
				obsLogger.warn("Target has be not support invalid partition sub table, create sub partition table [{}] be ignore {}", tapTable.getId(), tapTable.getPartitionInfo().getInvalidMsg());
				return false;
			}
			if (createPartitionTable && null != tapTable.getPartitionInfo() && tapTable.getPartitionInfo().isInvalidType()) {
				obsLogger.warn("Target can not support to create invalid partition master table [{}] be ignore {}, may create as a normal table", tapTable.getId(), tapTable.getPartitionInfo().getInvalidMsg());
				createPartitionTable = false;
			}

			if (createPartitionTable) {
				obsLogger.trace("Will create master partition table [{}] to target, init sub partition list: {}",
						tapTable.getId(),
						Optional.ofNullable(tapTable.getPartitionInfo().getSubPartitionTableInfo()).orElse(new ArrayList<>())
								.stream().map(TapSubPartitionTableInfo::getTableName).collect(Collectors.toList()));
				return createPartitionTable(createPartitionTableFunction, succeed, tapTable, init, tapCreateTableEvent);
			} else if (createSubPartitionTable) {
				obsLogger.trace("Will create sub partition table [{}] to target, master table is: {}", tapTable.getId(), tapTable.getPartitionMasterTableId());
				return createSubPartitionTable(createPartitionSubTableFunction, succeed, tapTable, init, tapCreateTableEvent);
			} else if (createdTable) {
				doCreateTable(tapTable, tapCreateTableEvent, () ->
					executeDataFuncAspect(CreateTableFuncAspect.class, () -> new CreateTableFuncAspect()
							.createTableEvent(tapCreateTableEvent.get())
							.setInit(init)
							.connectorContext(getConnectorNode().getConnectorContext())
							.dataProcessorContext(dataProcessorContext)
							.start(), (createTableFuncAspect ->
							PDKInvocationMonitor.invoke(getConnectorNode(), PDKMethod.TARGET_CREATE_TABLE, () -> {
								if (createTableV2Function != null) {
									CreateTableOptions createTableOptions = createTableV2Function.createTable(getConnectorNode().getConnectorContext(), tapCreateTableEvent.get());
									succeed.set(!createTableOptions.getTableExists());
									if (createTableFuncAspect != null)
										createTableFuncAspect.createTableOptions(createTableOptions);
								} else {
									createTableFunction.createTable(getConnectorNode().getConnectorContext(), tapCreateTableEvent.get());
								}
							}, TAG,buildErrorConsumer(tapCreateTableEvent.get().getTableId())))),succeed
                );
			} else {
				// only execute start function aspect so that it would be cheated as input
				AspectUtils.executeAspect(new CreateTableFuncAspect()
						.createTableEvent(tapCreateTableEvent.get())
						.setInit(init)
						.connectorContext(getConnectorNode().getConnectorContext())
						.dataProcessorContext(dataProcessorContext).state(NewFieldFuncAspect.STATE_START));
				clientMongoOperator.insertOne(Collections.singletonList(tapTable),
						ConnectorConstant.CONNECTION_COLLECTION + "/load/part/tables/" + dataProcessorContext.getTargetConn().getId());
			}
        } catch (Throwable throwable) {
            Throwable matched = CommonUtils.matchThrowable(throwable, TapCodeException.class);
            if (null != matched) {
                throw (TapCodeException) matched;
            } else {
                throw new TapEventException(TaskTargetProcessorExCode_15.CREATE_TABLE_FAILED, "Table model: " + tapTable, throwable)
                        .addEvent(tapCreateTableEvent.get())
                        .dynamicDescriptionParameters(tapTable.getId());
            }
        }
        return createdTable;
    }

    protected void initTargetQueueConsumer() {
        this.queueConsumerThreadPool.submit(this::queueConsume);
        this.queueConsumerThreadPool.submit(this::processQueueConsume);
        obsLogger.debug("Initialize target event handler complete");
    }

    protected void initTargetConcurrentProcessorIfNeed() {
        if (getNode() instanceof DataParentNode) {
            DataParentNode<?> dataParentNode = (DataParentNode<?>) getNode();
            final Boolean initialConcurrentInConfig = dataParentNode.getInitialConcurrent();
            this.concurrentWritePartitionMap = dataParentNode.getConcurrentWritePartitionMap();
            if (initialConcurrentInConfig != null) {
                this.initialConcurrentWriteNum = dataParentNode.getInitialConcurrentWriteNum() != null ? dataParentNode.getInitialConcurrentWriteNum() : 8;
                this.initialConcurrent = initialConcurrentInConfig && initialConcurrentWriteNum > 1;
                resumeInitialConcurrentProcessorIfNeed();
            }
            final Boolean cdcConcurrentInConfig = dataParentNode.getCdcConcurrent();
            if (cdcConcurrentInConfig != null) {
                this.cdcConcurrentWriteNum = dataParentNode.getCdcConcurrentWriteNum() != null ? dataParentNode.getCdcConcurrentWriteNum() : 4;
                this.cdcConcurrent = isCDCConcurrent(cdcConcurrentInConfig);
                resumeCDCConcurrentProcessorIfNeed();
            }
		} else if (getNode() instanceof HazelCastImdgNode) {
			HazelCastImdgNode hazelCastImdgNode = (HazelCastImdgNode) getNode();
			this.concurrentWritePartitionMap = hazelCastImdgNode.getConcurrentWritePartitionMap();
			final Boolean cdcConcurrentInConfig = hazelCastImdgNode.getCdcConcurrent();
			if (cdcConcurrentInConfig != null) {
				this.cdcConcurrentWriteNum = hazelCastImdgNode.getCdcConcurrentWriteNum() != null ? hazelCastImdgNode.getCdcConcurrentWriteNum() : 4;
				this.cdcConcurrent = isCDCConcurrent(cdcConcurrentInConfig);
				resumeCDCConcurrentProcessorIfNeed();
			}
		}
    }

    private boolean resumeInitialConcurrentProcessorIfNeed() {
        if (!initialConcurrent || isConcurrentProcessorRunning(SyncStage.INITIAL_SYNC)) return false;
        this.initialPartitionConcurrentProcessor = initInitialConcurrentProcessor(
                initialConcurrentWriteNum,
                new Partitioner<TapdataEvent, List<Object>>() {
                    final Random random = new Random();

                    @Override
                    public PartitionResult<TapdataEvent> partition(int partitionSize, TapdataEvent event, List<Object> partitionValue) {
                        return new PartitionResult<>(random.nextInt(partitionSize), event);
                    }
                }
        );
        this.initialPartitionConcurrentProcessor.start();
        return true;
    }

    private boolean resumeCDCConcurrentProcessorIfNeed() {
        if (!cdcConcurrent || isConcurrentProcessorRunning(SyncStage.CDC)) return false;
        if (getNode() instanceof DataParentNode) {
            this.cdcPartitionConcurrentProcessor = initCDCConcurrentProcessor(
                    cdcConcurrentWriteNum, createCDCPartitionKeyFunction());
        } else if (getNode() instanceof HazelCastImdgNode) {
            this.cdcPartitionConcurrentProcessor = initShareCDCConcurrentProcessor(cdcConcurrentWriteNum);
        } else {
            return false;
        }
        this.cdcPartitionConcurrentProcessor.start();
        return true;
    }

    private Function<TapEvent, List<String>> createCDCPartitionKeyFunction() {
        return new Function<>() {
            private final Set<String> warnTag = new HashSet<>();

            @Override
            public List<String> apply(TapEvent tapEvent) {
                final String tgtTableName = getTgtTableNameFromTapEvent(tapEvent);
                if (null != concurrentWritePartitionMap) {
                    List<String> fields = concurrentWritePartitionMap.get(tgtTableName);
                    if (null != fields && !fields.isEmpty()) {
                        return new ArrayList<>(fields);
                    }
                    if (!warnTag.contains(tgtTableName)) {
                        warnTag.add(tgtTableName);
                        obsLogger.warn("Not found partition fields of table '{}', use logic primary key.", tgtTableName);
                    }
                }
                TapTable tapTable = dataProcessorContext.getTapTableMap().get(tgtTableName);
                handleTapTablePrimaryKeys(tapTable);
                return new ArrayList<>(tapTable.primaryKeys(true));
            }
        };
    }

    protected boolean isCDCConcurrent(Boolean cdcConcurrent) {
        cdcConcurrent = cdcConcurrent && cdcConcurrentWriteNum > 1;
        List<? extends Node<?>> predecessors = getNode().predecessors();
        for (Node<?> predecessor : predecessors) {
            if (predecessor instanceof MergeTableNode || predecessor instanceof UnwindProcessNode) {
                obsLogger.trace("CDC concurrent write is disabled because the node has a merge table node or unwind process node");
                cdcConcurrent = false;
            }
        }
        return cdcConcurrent;
    }

    protected void initTargetVariable() {
        this.uploadDagService = new AtomicBoolean(false);
        this.insertMetadata = new CopyOnWriteArrayList<>();
        this.updateMetadata = new ConcurrentHashMap<>();
        this.removeMetadata = new CopyOnWriteArrayList<>();

        targetBatch = DEFAULT_TARGET_BATCH;
        if (getNode() instanceof DataParentNode) {
            this.targetBatch = Optional.ofNullable(((DataParentNode<?>) getNode()).getWriteBatchSize()).orElse(DEFAULT_TARGET_BATCH);
        }

        targetBatchIntervalMs = DEFAULT_TARGET_BATCH_INTERVAL_MS;
        if (getNode() instanceof DataParentNode) {
            this.targetBatchIntervalMs = Optional.ofNullable(((DataParentNode<?>) getNode()).getWriteBatchWaitMs()).orElse(DEFAULT_TARGET_BATCH_INTERVAL_MS);
        }
        obsLogger.trace("Write batch size: {}, max wait ms per batch: {}", targetBatch, targetBatchIntervalMs);
        writeQueueCapacity = new BigDecimal(targetBatch).multiply(new BigDecimal(TARGET_QUEUE_FACTOR)).setScale(0, RoundingMode.HALF_UP).intValue();
        this.originalWriteQueueCapacity = writeQueueCapacity;
        this.tapEventQueue = new LinkedBlockingQueue<>(writeQueueCapacity);
        this.tapEventProcessQueue = new LinkedBlockingQueue<>(writeQueueCapacity);
        obsLogger.debug("Initialize target write queue complete, capacity: {}", writeQueueCapacity);
    }

    protected void createPdkAndInit(@NotNull Context context) {
        if (getNode() instanceof TableNode || getNode() instanceof DatabaseNode) {
            try {
                createPdkConnectorNode(dataProcessorContext, context.hazelcastInstance());
				initFlushOffsetConsumer();
                connectorNodeInit(dataProcessorContext);
                obsLogger.info("Sink connector({}) initialization completed", getNode().getName());
            } catch (Throwable e) {
                obsLogger.error("Sink connector(" + getNode().getName() + ") initialization error: " + e.getMessage(), e);
                throw new NodeException(e).context(getProcessorBaseContext());
            }
        }
    }

    protected void initTapEventFilter() {
        this.targetTapEventFilter = TargetTapEventFilter.create();
        //this.targetTapEventFilter.addFilter(new DeleteConditionFieldFilter());
    }

    @Override
    final public void process(int ordinal, @NotNull Inbox inbox) {
        if (getNode().disabledNode()) {
            return;
        }
        try {
            if (!inbox.isEmpty()) {
                List<TapdataEvent> tapdataEvents = new ArrayList<>();
                final int count = inbox.drainTo(tapdataEvents, targetBatch);
                if (count > 0) {
                    for (TapdataEvent tapdataEvent : tapdataEvents) {
                        // Filter TapEvent
                        if (null != tapdataEvent.getTapEvent() && this.targetTapEventFilter.test(tapdataEvent)) {
                            if (tapdataEvent.getSyncStage().equals(SyncStage.CDC)) {
                                tapdataEvent = TapdataHeartbeatEvent.create(TapEventUtil.getTimestamp(tapdataEvent.getTapEvent()), tapdataEvent.getStreamOffset(), tapdataEvent.getNodeIds());
                            } else {
                                continue;
                            }
                        }
                        if (obsLogger != null && obsLogger.isDebugEnabled())
                            DataCacheFactory.getInstance().getDataCache(getNode().getTaskId()).processCompleted(tapdataEvent.getEventId());

						TapdataEvent finalTapdataEvent = tapdataEvent;
						Optional.ofNullable(streamReadTag).ifPresent(runner -> runner.accept(finalTapdataEvent));

						enqueue(this.tapEventQueue, tapdataEvent);
                        if (tapdataEvent instanceof TapdataAdjustMemoryEvent) {
                            if (((TapdataAdjustMemoryEvent) tapdataEvent).needAdjust()) {
                                synchronized (this.dynamicAdjustQueueLock) {
                                    obsLogger.trace("{}The target node enters the waiting phase until the queue adjustment is completed", DynamicAdjustMemoryConstant.LOG_PREFIX);
                                    this.dynamicAdjustQueueLock.wait();
                                }
                            }
                        }
                    }
                }
            }
        } catch (Throwable e) {
            RuntimeException runtimeException = new RuntimeException(String.format("Drain from inbox failed: %s", e.getMessage()), e);
            errorHandle(runtimeException);
        } finally {
            ThreadContext.clearAll();
        }
    }

    private void dispatchTapdataEvents(List<TapdataEvent> tapdataEvents, Consumer<List<TapdataEvent>> consumer) {
        if (null == tapdataEvents || null == consumer) return;
        String preClassName = "";
        List<TapdataEvent> consumeTapdataEvents = new ArrayList<>();
        for (TapdataEvent tapdataEvent : tapdataEvents) {
            if (null == tapdataEvent) continue;
            String currClassName = tapdataEvent.getClass().getName();
            if (!preClassName.isEmpty() && !preClassName.equals(currClassName)) {
                consumer.accept(consumeTapdataEvents);
                consumeTapdataEvents.clear();
            }
            preClassName = currClassName;
            consumeTapdataEvents.add(tapdataEvent);
        }
        if (CollectionUtils.isNotEmpty(consumeTapdataEvents)) {
            consumer.accept(consumeTapdataEvents);
            consumeTapdataEvents.clear();
        }
    }

    protected void processTargetEvents(List<TapdataEvent> tapdataEvents) {
        for (TapdataEvent consumeEvent : tapdataEvents) {
            if (consumeEvent.getTapEvent() instanceof TapRecordEvent) {
                TapRecordEvent tapRecordEvent = (TapRecordEvent) consumeEvent.getTapEvent();
                String targetTableName = getTgtTableNameFromTapEvent(tapRecordEvent);
                replaceIllegalDateWithNullIfNeed(tapRecordEvent);
                TransformToTapValueResult transformToTapValueResult = consumeEvent.getTransformToTapValueResult();
                if (null != transformToTapValueResult) {
                    fromTapValue(TapEventUtil.getBefore(tapRecordEvent), codecsFilterManagerForBatchRead, targetTableName, transformToTapValueResult.getBeforeTransformedToTapValueFieldNames());
                    fromTapValue(TapEventUtil.getAfter(tapRecordEvent), codecsFilterManagerForBatchRead, targetTableName, transformToTapValueResult.getAfterTransformedToTapValueFieldNames());
                } else {
                    fromTapValue(TapEventUtil.getBefore(tapRecordEvent), codecsFilterManager, targetTableName);
                    fromTapValue(TapEventUtil.getAfter(tapRecordEvent), codecsFilterManager, targetTableName);
                }
                fromTapValueMergeInfo(consumeEvent);
            } else if (consumeEvent.getTapEvent() instanceof TapDDLEvent) {
                // send count down latch and await
                TapdataCountDownLatchEvent tapdataCountDownLatchEvent = TapdataCountDownLatchEvent.create(1);
                enqueue(this.tapEventProcessQueue, tapdataCountDownLatchEvent);
                obsLogger.trace("The target node received dll event({}). Wait for all previous events to be processed", consumeEvent.getTapEvent());
                while (isRunning()) {
                    try {
                        if (tapdataCountDownLatchEvent.getCountDownLatch().await(1L, TimeUnit.SECONDS)) {
                            break;
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
				boolean skipTargetTableUpdate = consumeEvent.getTapEvent() instanceof TapCreateTableEvent
						&& Boolean.TRUE.equals(consumeEvent.getTapEvent().getInfo(SKIP_TARGET_CREATE_TABLE_INFO_KEY));
				updateMemoryFromDDLInfoMap(consumeEvent, !skipTargetTableUpdate);
				obsLogger.trace("The target node refreshes the memory model according to the ddl event({}), skip target table model: {}",
						consumeEvent.getTapEvent(), skipTargetTableUpdate);
            }
            enqueue(this.tapEventProcessQueue, consumeEvent);
        }
    }

    protected void enqueue(LinkedBlockingQueue<TapdataEvent> tapEventQueue, TapdataEvent event) {
        while (isRunning()) {
            try {
                if (tapEventQueue.offer(event, 1, TimeUnit.SECONDS)) {
                    break;
                }
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    protected void queueConsume() {
        try {
            AspectUtils.executeAspect(DataNodeThreadGroupAspect.class, () ->
                    new DataNodeThreadGroupAspect(this.getNode(), associateId, Thread.currentThread().getThreadGroup())
                            .dataProcessorContext(dataProcessorContext));
            drainAndRun(tapEventQueue, targetBatch, targetBatchIntervalMs, TimeUnit.MILLISECONDS, this::processTargetEvents);
        } catch (Throwable e) {
            if (isStoppedExactlyOnceWrite(e) || isStoppedThrottleWrite(e)) return;
            executeAspect(WriteErrorAspect.class, () -> new WriteErrorAspect().dataProcessorContext(dataProcessorContext).error(e));
            Throwable throwableWrapper;
            Throwable tapCodeEx = CommonUtils.matchThrowable(e, TapCodeException.class);
            if (!(tapCodeEx instanceof TapCodeException)) {
                throwableWrapper = new TapCodeException(TaskTargetProcessorExCode_15.UNKNOWN_ERROR, e);
            } else {
                throwableWrapper = tapCodeEx;
            }
            errorHandle(throwableWrapper, null);
        } finally {
            ThreadContext.clearAll();
        }
    }

    protected void processQueueConsume() {
        try {
            drainAndRun(tapEventProcessQueue, targetBatch, targetBatchIntervalMs, TimeUnit.MILLISECONDS, tapdataEvents -> dispatchTapdataEvents(
					tapdataEvents,
					consumeEvents -> {
						if (consumeEvents.size() == 1 && consumeEvents.get(0) instanceof TapdataAdjustMemoryEvent) {
							handleTapdataEvents(consumeEvents);
							return;
						}
						if (!inCdc) {
							List<TapdataEvent> partialCdcEvents = new ArrayList<>();
							final Iterator<TapdataEvent> iterator = consumeEvents.iterator();
							while (iterator.hasNext()) {
								final TapdataEvent tapdataEvent = iterator.next();
								if (tapdataEvent instanceof TapdataStartingCdcEvent || inCdc) {
									inCdc = true;
									partialCdcEvents.add(tapdataEvent);
									iterator.remove();
								}
							}

							// initial events and cdc events both in the queue
							if (CollectionUtils.isNotEmpty(partialCdcEvents)) {
								initialProcessEvents(consumeEvents, false);
								// process partial cdc event
								if (this.initialPartitionConcurrentProcessor != null) {
									this.initialPartitionConcurrentProcessor.stop();
								}
								cdcProcessEvents(partialCdcEvents);
							} else {
								initialProcessEvents(consumeEvents, true);
							}
						} else {
							cdcProcessEvents(consumeEvents);
						}
					}
			), e -> {
				if (isStoppedExactlyOnceWrite(e) || isStoppedThrottleWrite(e)) return true;
				executeAspect(WriteErrorAspect.class, () -> new WriteErrorAspect().dataProcessorContext(dataProcessorContext).error(e));
				Throwable matchThrowable = CommonUtils.matchThrowable(e, TapCodeException.class);
				if (null == matchThrowable) {
					matchThrowable = new TapCodeException(TaskTargetProcessorExCode_15.UNKNOWN_ERROR, e);
				}
				TapCodeException tapCodeException = errorHandle(matchThrowable);
				return null != tapCodeException;
			});
        } catch (Exception e) {
            if (isStoppedExactlyOnceWrite(e) || isStoppedThrottleWrite(e)) return;
            executeAspect(WriteErrorAspect.class, () -> new WriteErrorAspect().dataProcessorContext(dataProcessorContext).error(e));
            Throwable matchThrowable = CommonUtils.matchThrowable(e, TapCodeException.class);
            if (null == matchThrowable) {
                matchThrowable = new TapCodeException(TaskTargetProcessorExCode_15.UNKNOWN_ERROR, e);
            }
			errorHandle(matchThrowable);
		}
    }

    protected void drainAndRun(BlockingQueue<TapdataEvent> queue, int elementsNum, long timeout, TimeUnit timeUnit, TapdataEventsRunner tapdataEventsRunner) {
        List<TapdataEvent> tapdataEvents = new ArrayList<>();
        while (isRunning()) {
            try {
                int drain = Queues.drain(queue, tapdataEvents, elementsNum, timeout, timeUnit);
                if (drain > 0) {
                    tapdataEventsRunner.run(tapdataEvents);
                    tapdataEvents = new ArrayList<>();
                }
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

	protected void drainAndRun(BlockingQueue<TapdataEvent> queue, int elementsNum, long timeout, TimeUnit timeUnit, TapdataEventsRunner tapdataEventsRunner, Function<Exception, Boolean> errorHandle) {
		List<TapdataEvent> tapdataEvents = new ArrayList<>();
		while (isRunning()) {
			try {
				int drain = Queues.drain(queue, tapdataEvents, elementsNum, timeout, timeUnit);
				if (drain > 0) {
					try {
						tapdataEventsRunner.run(tapdataEvents);
					} catch (Exception e) {
						if (null != errorHandle) {
							Boolean exit = errorHandle.apply(e);
							if(Boolean.TRUE.equals(exit)) {
								break;
							}
						}
					}
					tapdataEvents = new ArrayList<>();
				}
			} catch (InterruptedException ignored) {
				Thread.currentThread().interrupt();
				break;
			}
		}
	}

    private void initialProcessEvents(List<TapdataEvent> initialEvents, boolean async) {
        skipErrorTable.setSyncStage(SyncStage.INITIAL_SYNC);

        if (CollectionUtils.isNotEmpty(initialEvents)) {
            if (isConcurrentProcessorRunning(SyncStage.INITIAL_SYNC)) {
                this.initialPartitionConcurrentProcessor.process(initialEvents, async);
            } else {
                splitCompleteTableSnapshotEvent2NewBatch(initialEvents, this::handleTapdataEvents);
            }
        }
    }

    protected void splitCompleteTableSnapshotEvent2NewBatch(List<TapdataEvent> initialEvents,
                                                              Consumer<List<TapdataEvent>> subListConsumer) {
        int beginIndex = 0;
        int len = initialEvents.size();
        for (int i = 0; i < len; i++) {
            if (initialEvents.get(i) instanceof TapdataCompleteTableSnapshotEvent) {
                if (beginIndex < i) {
                    subListConsumer.accept(initialEvents.subList(beginIndex, i));
                }
                subListConsumer.accept(Collections.singletonList(initialEvents.get(i)));
                beginIndex = i + 1;
            }
        }

        if (beginIndex < len) {
            subListConsumer.accept(initialEvents.subList(beginIndex, len));
        }
    }

    private void cdcProcessEvents(List<TapdataEvent> cdcEvents) {
        skipErrorTable.setSyncStage(SyncStage.CDC);
        if (CollectionUtils.isNotEmpty(cdcEvents)) {
            if (isConcurrentProcessorRunning(SyncStage.CDC)) {
                this.cdcPartitionConcurrentProcessor.process(cdcEvents, true);
            } else {
                splitDDL2NewBatch(cdcEvents, this::handleTapdataEvents);
            }
            Optional.ofNullable(cdcEvents.get(0).getTapEvent())
                .map(tapEvent -> (tapEvent instanceof TapRecordEvent) ? (TapRecordEvent) tapEvent : null)
                .map(TapBaseEvent::getReferenceTime)
                .ifPresent(ts -> {
                    if (ts > 0) {
                        Optional.ofNullable(this.taskInspect).ifPresent(o -> o.setSyncDelay(System.currentTimeMillis() - ts));
                    }
                });
        }
    }

    protected void splitDDL2NewBatch(List<TapdataEvent> cdcEvents, Consumer<List<TapdataEvent>> subListConsumer) {
        int beginIndex = 0;
        int len = cdcEvents.size();
        for (int i = 0; i < len; i++) {
            if (null != cdcEvents.get(i) && cdcEvents.get(i).getTapEvent() instanceof TapDDLEvent) {
                if (beginIndex < i) {
                    subListConsumer.accept(cdcEvents.subList(beginIndex, i));
                }
                beginIndex = i + 1;
                subListConsumer.accept(Collections.singletonList(cdcEvents.get(i)));
            }
        }

        if (0 == beginIndex) {
            subListConsumer.accept(cdcEvents);
        } else if (beginIndex != len) {
            subListConsumer.accept(cdcEvents.subList(beginIndex, len));
        }
    }

    private final ThreadLocal<Boolean> fromConcurrentProcessor = ThreadLocal.withInitial(() -> false);

    private void handleTapdataEvents(List<TapdataEvent> tapdataEvents, boolean fromConcurrent) {
        boolean previous = fromConcurrentProcessor.get();
        fromConcurrentProcessor.set(fromConcurrent);
        try {
            handleTapdataEvents(tapdataEvents);
        } finally {
            if (previous) {
                fromConcurrentProcessor.set(true);
            } else {
                fromConcurrentProcessor.remove();
            }
        }
    }

    protected void handleTapdataEvents(List<TapdataEvent> tapdataEvents) {
        AtomicReference<TapdataEvent> lastTapdataEvent = new AtomicReference<>();
        List<TapEvent> tapEvents = new ArrayList<>();
        List<TapRecordEvent> exactlyOnceWriteCache = new ArrayList<>();
        List<TapdataShareLogEvent> tapdataShareLogEvents = new ArrayList<>();

        AtomicBoolean hasExactlyOnceWriteCache = new AtomicBoolean(false);
        for (TapdataEvent tapdataEvent : tapdataEvents) {
            if (!isRunning()) {
                return;
            }
            handleTapdataEvent(tapEvents, tapdataShareLogEvents, lastTapdataEvent, hasExactlyOnceWriteCache, exactlyOnceWriteCache, tapdataEvent);
        }

        try {
            processTapEvents(tapdataEvents, tapEvents, hasExactlyOnceWriteCache);

            if (CollectionUtils.isNotEmpty(tapdataShareLogEvents)) {
                processShareLog(tapdataShareLogEvents);
            }

            if (!isClosed()) {
                flushOffsetByTapdataEventForNoConcurrent(lastTapdataEvent);
            }
            TaskThrottleRuntime throttleRuntime = resolveThrottleRuntime();
            if (throttleRuntime != null) {
                String targetNodeId = getNode() != null ? getNode().getId() : "";
                throttleRuntime.onTargetEventsCompleted(targetNodeId, tapdataEvents);
            }
        } catch (Throwable throwable) {
            Throwable matched = CommonUtils.matchThrowable(throwable, TapCodeException.class);
            if (null != matched) {
                throw (TapCodeException) matched;
            } else {
                TapdataEventException eventException = new TapdataEventException(TaskTargetProcessorExCode_15.PROCESS_EVENTS_FAILED, throwable);
                if (null != lastTapdataEvent.get() && String.valueOf(lastTapdataEvent.get().getTapEvent()).length() < 1000000L) {
                    eventException.addEvent(lastTapdataEvent.get());
                }
                throw eventException;
            }
        }

        if (firstStreamEvent.get()) {
            executeAspect(new CDCHeartbeatWriteAspect().tapdataEvents(tapdataEvents).dataProcessorContext(dataProcessorContext));
        }
    }

    protected void handleTapdataEvent(List<TapEvent> tapEvents, List<TapdataShareLogEvent> tapdataShareLogEvents,
									  AtomicReference<TapdataEvent> lastTapdataEvent, AtomicBoolean hasExactlyOnceWriteCache,
									  List<TapRecordEvent> exactlyOnceWriteCache, TapdataEvent tapdataEvent) {
        try {
            Optional.ofNullable(tapdataEvent.getSyncStage()).ifPresent(this::handleAspectWithSyncStage);

            if (tapdataEvent instanceof TapdataHeartbeatEvent) {
                handleTapdataHeartbeatEvent(tapdataEvent);
            } else if (tapdataEvent instanceof TapdataCompleteSnapshotEvent) {
                handleTapdataCompleteSnapshotEvent();
            } else if (tapdataEvent instanceof TapdataMergeTableCacheRebuildCompleteEvent) {
				handleTapdataMergeTableCacheRebuildCompleteEvent((TapdataMergeTableCacheRebuildCompleteEvent) tapdataEvent);
			} else if (tapdataEvent instanceof TapdataStartingCdcEvent) {
                handleTapdataStartCdcEvent(tapdataEvent);
            } else if (tapdataEvent instanceof TapdataStartedCdcEvent) {
				buildSourceConnectorNodeMap((TapdataStartedCdcEvent) tapdataEvent);
				flushShareCdcTableMetrics(tapdataEvent);
            } else if (tapdataEvent instanceof TapdataTaskErrorEvent) {
                throw ((TapdataTaskErrorEvent) tapdataEvent).getThrowable();
            } else if (tapdataEvent instanceof TapdataShareLogEvent) {
                handleTapdataShareLogEvent(tapdataShareLogEvents, tapdataEvent, lastTapdataEvent::set);
            } else if (tapdataEvent instanceof TapdataCompleteTableSnapshotEvent) {
                handleTapdataCompleteTableSnapshotEvent((TapdataCompleteTableSnapshotEvent) tapdataEvent);
            } else if (tapdataEvent instanceof TapdataAdjustMemoryEvent) {
                handleTapdataAdjustMemoryEvent((TapdataAdjustMemoryEvent) tapdataEvent);
			} else if (tapdataEvent instanceof TapdataCountDownLatchEvent) {
				Optional.of(tapdataEvent)
						.flatMap(event -> Optional.ofNullable(((TapdataCountDownLatchEvent) event).getCountDownLatch()))
						.ifPresent(CountDownLatch::countDown);
			} else if (tapdataEvent instanceof TapdataSourceBatchSplitEvent) {
				executeAspect(new WriteRecordFuncAspect().state(WriteRecordFuncAspect.BATCH_SPLIT).dataProcessorContext(dataProcessorContext));
            } else if (tapdataEvent instanceof TapdataRecoveryEvent recoveryEvent) {
                if (!handleExportRecoveryEvent(recoveryEvent)) {
                    // 如果不是导出 SQL，需要先写入
                    handleTapdataEvent(tapEvents, hasExactlyOnceWriteCache, exactlyOnceWriteCache, lastTapdataEvent, tapdataEvent);
                }
                AutoRecovery.completed(getNode().getTaskId(), recoveryEvent);
            } else {
                handleTapdataEvent(tapEvents, hasExactlyOnceWriteCache, exactlyOnceWriteCache, lastTapdataEvent, tapdataEvent);
            }
        } catch (Throwable throwable) {
			Throwable matchThrowable = CommonUtils.matchThrowable(throwable, TapCodeException.class);
			if (null != matchThrowable) {
				throw (TapCodeException) matchThrowable;
			}
            throw new TapdataEventException(TaskTargetProcessorExCode_15.HANDLE_EVENTS_FAILED, throwable).addEvent(tapdataEvent);
        }
    }

	protected void buildSourceConnectorNodeMap(TapdataStartedCdcEvent tapdataEvent) {
		String sourceNodeId = tapdataEvent.getSourceNodeId();
		String sourceNodeAssociateId = tapdataEvent.getSourceNodeAssociateId();
		if (null != sourceNodeId && null != sourceNodeAssociateId && null != ConnectorNodeService.getInstance().getConnectorNode(sourceNodeAssociateId)) {
			ConnectorNode connectorNode = ConnectorNodeService.getInstance().getConnectorNode(sourceNodeAssociateId);
			// A source runner restart when handle new tables rebuilds the ConnectorNode under a new
			ConnectorNode previous = sourceConnectorNodeMap.put(sourceNodeId, connectorNode);
			if (null != previous && previous != connectorNode) {
				obsLogger.info("Source connector node of {} refreshed to associateId {} after restart, offset flush will target the active CDC engine", sourceNodeId, sourceNodeAssociateId);
			}
		}
	}

	protected void processTapEvents(List<TapdataEvent> tapdataEvents, List<TapEvent> tapEvents, AtomicBoolean hasExactlyOnceWriteCache) {
        if (CollectionUtils.isEmpty(tapEvents)) return;

        // Group tapEvents by MergeInfo level
        List<TapEvent> level1Events = new ArrayList<>();
        List<TapEvent> otherLevelEvents = new ArrayList<>();
        boolean hasMergeInfo = false;

		TapdataEvent firstRecordEvent = tapdataEvents.stream().filter(event -> event.getTapEvent() instanceof TapRecordEvent).findFirst().orElse(null);
		if (null != firstRecordEvent && !firstRecordEvent.getSyncStage().equals(SyncStage.CDC)) {
			processEvents(tapEvents);
		} else {
			for (TapEvent tapEvent : tapEvents) {
				Object mergeInfoObj = tapEvent.getInfo(MergeInfo.EVENT_INFO_KEY);
				if (mergeInfoObj instanceof MergeInfo mergeInfo) {
					hasMergeInfo = true;
					Integer level = mergeInfo.getLevel();
					if (level != null && level == 1) {
						level1Events.add(tapEvent);
					} else {
						otherLevelEvents.add(tapEvent);
					}
				} else {
					otherLevelEvents.add(tapEvent);
				}
			}

			// If no MergeInfo exists, use original logic
			if (!hasMergeInfo) {
				processEventsWithExactlyOnceCheck(tapdataEvents, tapEvents, hasExactlyOnceWriteCache);
				return;
			}

			// Process level=1 events with exactly once write if enabled
			if (CollectionUtils.isNotEmpty(level1Events)) {
				processEventsWithExactlyOnceCheck(tapdataEvents, level1Events, hasExactlyOnceWriteCache);
			}

			// Process other level events without exactly once write
			if (CollectionUtils.isNotEmpty(otherLevelEvents)) {
				processEvents(otherLevelEvents);
			}
		}
    }

    private void processEventsWithExactlyOnceCheck(List<TapdataEvent> tapdataEvents, List<TapEvent> tapEvents, AtomicBoolean hasExactlyOnceWriteCache) {
        if (checkExactlyOnceWriteEnableResult != null && Boolean.TRUE.equals(checkExactlyOnceWriteEnableResult.getEnable()) && hasExactlyOnceWriteCache.get()) {
            processExactlyOnceWriteCache(tapdataEvents, tapEvents, checkExactlyOnceWriteEnableResult.getMode() == CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.SQL_MODE);
        } else {
            processEvents(tapEvents);
        }
    }

    protected void handleAspectWithSyncStage(SyncStage syncStage) {
        switch (syncStage) {
            case INITIAL_SYNC:
                if (firstBatchEvent.compareAndSet(false, true)) {
                    syncMetricCollector.snapshotBegin();
                    executeAspect(new SnapshotWriteBeginAspect().dataProcessorContext(dataProcessorContext));
                }
                break;
            case CDC:
                if (firstStreamEvent.compareAndSet(false, true)) {
                    syncMetricCollector.cdcBegin();
                    executeAspect(new CDCWriteBeginAspect().dataProcessorContext(dataProcessorContext));
                }
                break;
            default:
                break;
        }
    }

    protected void handleTapdataEvent(List<TapEvent> tapEvents, AtomicBoolean hasExactlyOnceWriteCache, List<TapRecordEvent> exactlyOnceWriteCache, AtomicReference<TapdataEvent> lastTapdataEvent, TapdataEvent tapdataEvent) throws JsonProcessingException {
        if (tapdataEvent.isDML()) {
            handleTapdataEventDML(tapEvents, hasExactlyOnceWriteCache, exactlyOnceWriteCache, lastTapdataEvent, tapdataEvent);
        } else if (tapdataEvent.isDDL()) {
            handleTapdataDDLEvent(tapdataEvent, tapEvents, lastTapdataEvent::set);
        } else {
            if (null != tapdataEvent.getTapEvent()) {
                obsLogger.warn("Tap event type does not supported: " + tapdataEvent.getTapEvent().getClass() + ", will ignore it");
            }
        }
    }

    protected void handleTapdataEventDML(List<TapEvent> tapEvents, AtomicBoolean hasExactlyOnceWriteCache, List<TapRecordEvent> exactlyOnceWriteCache, AtomicReference<TapdataEvent> lastTapdataEvent, TapdataEvent tapdataEvent) throws JsonProcessingException {
        TapRecordEvent tapRecordEvent = handleTapdataRecordEvent(tapdataEvent);
        if (null == tapRecordEvent) {
            return;
        }
		boolean needCheckExactlyOnceWrite = true;
		Object info = tapRecordEvent.getInfo(MergeInfo.EVENT_INFO_KEY);
		if(info instanceof MergeInfo mergeInfo) {
			Integer level = mergeInfo.getLevel();
			if (!Integer.valueOf(1).equals(level)) {
				needCheckExactlyOnceWrite = false;
			}
		}
		if (needCheckExactlyOnceWrite && skipExactlyOnceEvent(tapdataEvent, tapRecordEvent, hasExactlyOnceWriteCache, exactlyOnceWriteCache)) {
			return;
		}

		// Add offset information from TapdataEvent to TapRecordEvent.info
		if (null != tapdataEvent.getStreamOffset()) {
			tapRecordEvent.addInfo("streamOffset", tapdataEvent.getStreamOffset());
		}
		if (null != tapdataEvent.getSyncStage()) {
			tapRecordEvent.addInfo("syncStage", tapdataEvent.getSyncStage().name());
		}
		if (null != tapdataEvent.getSourceTime()) {
			tapRecordEvent.addInfo("sourceTime", tapdataEvent.getSourceTime());
		}
		if (null != tapdataEvent.getNodeIds()) {
			tapRecordEvent.addInfo("nodeIds", tapdataEvent.getNodeIds());
		}

        tapEvents.add(tapRecordEvent);
        if (null != tapdataEvent.getBatchOffset() || null != tapdataEvent.getStreamOffset()) {
            lastTapdataEvent.set(tapdataEvent);
        }
    }

	private boolean skipExactlyOnceEvent(TapdataEvent tapdataEvent, TapRecordEvent tapRecordEvent,
			AtomicBoolean hasExactlyOnceWriteCache, List<TapRecordEvent> exactlyOnceWriteCache) throws JsonProcessingException {
		if (checkExactlyOnceWriteEnableResult == null || !Boolean.TRUE.equals(checkExactlyOnceWriteEnableResult.getEnable())) {
			return false;
		}
		if (handleExactlyOnceWriteCacheIfNeed(tapdataEvent, exactlyOnceWriteCache)) {
			hasExactlyOnceWriteCache.set(true);
		}
		if (!SyncStage.CDC.equals(tapdataEvent.getSyncStage())) {
			return false;
		}
		String worker = Thread.currentThread().getName();
		String table = getTgtTableNameFromTapEvent(tapRecordEvent);
		List<String> lookupTables;
		synchronized (exactlyOnceLookupLock) {
			lookupTables = initAndGetExactlyOnceWriteLookupList();
			if (lookupTables == null || !lookupTables.contains(table)) return false;
			activeExactlyOnceLookupTables.computeIfAbsent(worker, k -> new HashSet<>()).add(table);
			exactlyOnceLookupsInFlight++;
		}
		boolean retireLookup = false;
		try {
			// No global monitor is held across connector I/O or cache reads.
			if (hasExactlyOnceWriteCache.get()) {
				firstCDCTimestampMap.computeIfAbsent(table, k -> {
					long timestamp = TapEventUtil.getTimestamp(tapRecordEvent) - 5 * 60 * 1000L;
					if (checkExactlyOnceWriteEnableResult.getMode() == CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.SQL_MODE) {
						cacheExactlyOnceIds(getConnectorNode(), table, timestamp);
					} else {
						// MQ loads share one task-wide time range; SQL tables load independently.
						synchronized (exactlyOnceMqLoadLock) {
							if (timestamp < earliestTimestamp) {
								cacheExactlyOnceIdsForTask(getConnectorNode(), exactlyOnceTable, timestamp, earliestTimestamp);
								earliestTimestamp = timestamp;
							}
						}
					}
					return timestamp;
				});
				if (eventExactlyOnceWriteCheckExists(tapdataEvent)) {
					tapdataEvent.setExactlyOnceWriteCache(null);
					obsLogger.trace("Event check exactly once write exists, will ignore it: {}", JSONUtil.obj2Json(tapRecordEvent));
					return true;
				}
			}
			Long sourceTime = tapdataEvent.getSourceTime();
			retireLookup = sourceTime != null && sourceTime > lastCDCTimestampMap.getOrDefault(table, 0L);
			return false;
		} finally {
			synchronized (exactlyOnceLookupLock) {
				if (retireLookup) {
					lookupTables.remove(table);
					Set<String> activeTables = activeExactlyOnceLookupTables.get(worker);
					activeTables.remove(table);
					if (activeTables.isEmpty()) activeExactlyOnceLookupTables.remove(worker);
				}
				exactlyOnceLookupsInFlight--;
				clearExactlyOnceSnapshotIfUnused();
			}
		}
	}

	protected void unregisterExactlyOnceLookupWorker() {
		synchronized (exactlyOnceLookupLock) {
			String worker = Thread.currentThread().getName();
			activeExactlyOnceLookupTables.remove(worker);
			exactlyOnceWriteNeedLookupTables.remove(worker);
			clearExactlyOnceSnapshotIfUnused();
		}
	}

	// Caller holds exactlyOnceLookupLock; in-flight lookups protect loads and reads.
	private void clearExactlyOnceSnapshotIfUnused() {
		if (exactlyOnceLookupsInFlight == 0 && activeExactlyOnceLookupTables.isEmpty() && exactlyOnceCache != null) {
			exactlyOnceCache.clear();
			firstCDCTimestampMap.clear();
			lastCDCTimestampMap.clear();
			earliestTimestamp = Long.MAX_VALUE;
		}
	}

	protected boolean isStoppedExactlyOnceWrite(Throwable error) {
		return !isRunning() && ExactlyOnceWriteCancelledException.isCleanCancellation(error);
	}

	protected boolean isTargetStoppingForThrottleCancel() {
		if (!isRunning()) {
			return true;
		}
		if (!Thread.currentThread().isInterrupted()) {
			return false;
		}
		TaskThrottleRuntime rt = TaskThrottleRuntimeRegistry.resolve(dataProcessorContext);
		if (rt != null && (rt.isClosed() || rt.isFenced())) {
			return true;
		}
		TaskDto currentTaskDto = dataProcessorContext != null ? dataProcessorContext.getTaskDto()
				: (processorBaseContext != null ? processorBaseContext.getTaskDto() : null);
		if (currentTaskDto != null) {
			String status = currentTaskDto.getStatus();
			if (TaskDto.STATUS_STOPPING.equals(status) || TaskDto.STATUS_STOP.equals(status)) {
				return true;
			}
			if (currentTaskDto.getId() != null
					&& TaskThrottleRuntimeRegistry.getInstance().isTaskStopping(currentTaskDto.getId().toHexString())) {
				return true;
			}
		}
		if (jetContext != null && jetContext.hazelcastInstance() != null) {
			try {
				var job = jetContext.hazelcastInstance().getJet().getJob(jetContext.jobId());
				if (job != null && job.getStatus() != com.hazelcast.jet.core.JobStatus.RUNNING) {
					return true;
				}
			} catch (Exception ignored) {
				return false;
			}
		}
		return false;
	}

	protected boolean isStoppedThrottleWrite(Throwable error) {
		return isTargetStoppingForThrottleCancel()
				&& TaskThrottleRuntime.ThrottleWriteCancelledException.isCleanCancellation(error);
	}

    protected void handleTapdataAdjustMemoryEvent(TapdataAdjustMemoryEvent tapdataEvent) {
        try {
            int mode = tapdataEvent.getMode();
            double coefficient = tapdataEvent.getCoefficient();
            int newQueueSize = originalWriteQueueCapacity;
            switch (mode) {
                case TapdataAdjustMemoryEvent.INCREASE:
                    if (resumeInitialConcurrentProcessorIfNeed()) {
                        obsLogger.trace("{}Target initial concurrent processor resumed", DynamicAdjustMemoryConstant.LOG_PREFIX);
                    }
                    if (resumeCDCConcurrentProcessorIfNeed()) {
                        obsLogger.trace("{}Target CDC concurrent processor resumed", DynamicAdjustMemoryConstant.LOG_PREFIX);
                    }
                    newQueueSize = this.originalWriteQueueCapacity;
                    break;
                case TapdataAdjustMemoryEvent.DECREASE:
                    if (isConcurrentProcessorRunning(SyncStage.INITIAL_SYNC)) {
                        initialPartitionConcurrentProcessor.stop();
                        initialPartitionConcurrentProcessor = null;
                        obsLogger.trace("{}Target initial concurrent processor stopped", DynamicAdjustMemoryConstant.LOG_PREFIX);
                    }
                    if (isConcurrentProcessorRunning(SyncStage.CDC)) {
                        cdcPartitionConcurrentProcessor.stop();
                        cdcPartitionConcurrentProcessor = null;
                        obsLogger.trace("{}Target CDC concurrent processor stopped", DynamicAdjustMemoryConstant.LOG_PREFIX);
                    }
                    newQueueSize = BigDecimal.valueOf(this.originalWriteQueueCapacity).divide(BigDecimal.valueOf(coefficient).multiply(BigDecimal.valueOf(TARGET_QUEUE_FACTOR)), 0, RoundingMode.HALF_UP).intValue();
                    newQueueSize = Math.max(newQueueSize, 10);
                    newQueueSize = Math.min(newQueueSize, this.originalWriteQueueCapacity);
                    break;
                case TapdataAdjustMemoryEvent.KEEP:
                    break;
            }
            if (this.writeQueueCapacity != newQueueSize) {
                while (isRunning()) {
                    if (tapEventQueue.isEmpty() && tapEventProcessQueue.isEmpty()) {
                        this.tapEventQueue = new LinkedBlockingQueue<>(newQueueSize);
                        this.tapEventProcessQueue = new LinkedBlockingQueue<>(newQueueSize);
                        this.queueConsumerThreadPool.shutdownNow();
                        if (this.queueConsumerThreadPool.isShutdown()) {
                            ThreadGroup connectorOnTaskThreadGroup = Thread.currentThread().getThreadGroup();
                            queueConsumerThreadPool = AsyncUtils.createThreadPoolExecutor(String.format("Target-Queue-Consumer-%s[%s]@task-%s", getNode().getName(), getNode().getId(), dataProcessorContext.getTaskDto().getName()), 2, connectorOnTaskThreadGroup, TAG);
							CpuMemoryCollector.registerTask(getNode().getId(), (ThreadFactory) queueConsumerThreadPool.getThreadFactory());
							initTargetQueueConsumer();
                        }
                        obsLogger.trace("{}Target queue size adjusted, old size: {}, new size: {}", DynamicAdjustMemoryConstant.LOG_PREFIX, this.writeQueueCapacity, newQueueSize);
                        this.writeQueueCapacity = newQueueSize;
                        break;
                    }
                    try {
                        TimeUnit.SECONDS.sleep(1L);
                    } catch (InterruptedException e) {
                        break;
                    }
                }
            }
            if (tapdataEvent.needAdjust()) {
                synchronized (this.dynamicAdjustQueueLock) {
                    this.dynamicAdjustQueueLock.notifyAll();
                    obsLogger.trace("{}Notify target node to process data", DynamicAdjustMemoryConstant.LOG_PREFIX);
                }
            }
        } catch (Exception e) {
            synchronized (this.dynamicAdjustQueueLock) {
                this.dynamicAdjustQueueLock.notifyAll();
            }
            throw new TapCodeException(DynamicAdjustMemoryExCode_25.UNKNOWN_ERROR, e);
        }
    }

    private void handleTapdataCompleteTableSnapshotEvent(TapdataCompleteTableSnapshotEvent tapdataEvent) {
        List<String> nodeIds = tapdataEvent.getNodeIds();
        if (CollectionUtils.isEmpty(nodeIds)) {
            return;
        }
        String srcNodeId = nodeIds.get(0);
        Node srcNode = dataProcessorContext.getNodes().stream().filter(n -> n.getId().equals(srcNodeId)).findFirst().orElse(null);
        if (null == srcNode) {
            return;
        }
        String taskId = dataProcessorContext.getTaskDto().getId().toHexString();
        SnapshotOrderController snapshotOrderController = SnapshotOrderService.getInstance().getController(taskId);
        if (null != snapshotOrderController) {
            snapshotOrderController.finish(srcNode);
            snapshotOrderController.flush();
        }
        if (!isClosed()) {
            flushOffsetByTapdataEventForNoConcurrent(new AtomicReference<>(tapdataEvent));
        }

        String sourceTableName = tapdataEvent.getSourceTableName();
        executeAspect(new SnapshotWriteTableCompleteAspect()
            .sourceNodeId(srcNodeId)
            .sourceTableName(sourceTableName)
            .errorSkipped(skipErrorTable.isSkippedOnCompleted(sourceTableName))
            .dataProcessorContext(dataProcessorContext)
        );
    }

    private void flushOffsetByTapdataEventForNoConcurrent(AtomicReference<TapdataEvent> lastTapdataEvent) {
        if (null != lastTapdataEvent.get()) {
            SyncStage syncStage = lastTapdataEvent.get().getSyncStage();
            if (null != syncStage) {
                switch (syncStage) {
                    case INITIAL_SYNC:
                        if (null != lastTapdataEvent.get().getBatchOffset() && !fromConcurrentProcessor.get()) {
                            flushSyncProgressMap(lastTapdataEvent.get());
                        }
                        break;
                    case CDC:
                        if (null != lastTapdataEvent.get().getStreamOffset() && !fromConcurrentProcessor.get()) {
                            flushSyncProgressMap(lastTapdataEvent.get());
                        }
                        break;
                    default:
                        break;
                }
            }
        }
    }

    private boolean isConcurrentProcessorRunning(SyncStage syncStage) {
        switch (syncStage) {
            case INITIAL_SYNC:
                return initialConcurrent
                        && null != initialPartitionConcurrentProcessor
                        && initialPartitionConcurrentProcessor.isRunning();
            case CDC:
                return cdcConcurrent
                        && null != cdcPartitionConcurrentProcessor
                        && cdcPartitionConcurrentProcessor.isRunning();
            default:
                return false;
        }
    }

    private void flushShareCdcTableMetrics(TapdataEvent tapdataEvent) {
        if (tapdataEvent.getType().equals(SyncProgress.Type.LOG_COLLECTOR)) {
            Object connIdObj = tapdataEvent.getInfo(TapdataEvent.CONNECTION_ID_INFO_KEY);
            String connectionId = "";
            if (connIdObj instanceof String) {
                connectionId = (String) connIdObj;
            }
            Object tableNamesObj = tapdataEvent.getInfo(TapdataEvent.TABLE_NAMES_INFO_KEY);
            List<ShareCdcTableMetricsDto> shareCdcTableMetricsDtoList = new ArrayList<>();
            if (tableNamesObj instanceof List
                    && CollectionUtils.isNotEmpty((List<?>) tableNamesObj)) {
                for (Object tableNameObj : (List<?>) tableNamesObj) {
                    if (!(tableNameObj instanceof String)) {
                        continue;
                    }
                    ShareCdcTableMetricsDto shareCdcTableMetricsDto = new ShareCdcTableMetricsDto();
                    shareCdcTableMetricsDto.setTaskId(dataProcessorContext.getTaskDto().getId().toHexString());
                    shareCdcTableMetricsDto.setNodeId(tapdataEvent.getNodeIds().get(0));
                    shareCdcTableMetricsDto.setConnectionId(connectionId);
                    shareCdcTableMetricsDto.setTableName((String) tableNameObj);
                    shareCdcTableMetricsDto.setStartCdcTime(((TapdataStartedCdcEvent) tapdataEvent).getCdcStartTime());

                    shareCdcTableMetricsDtoList.add(shareCdcTableMetricsDto);
                    if (shareCdcTableMetricsDtoList.size() == 10) {
                        clientMongoOperator.insertMany(shareCdcTableMetricsDtoList, ConnectorConstant.SHARE_CDC_TABLE_METRICS_COLLECTION + "/saveOrUpdateDaily");
                        shareCdcTableMetricsDtoList.clear();
                    }
                }
                if (CollectionUtils.isNotEmpty(shareCdcTableMetricsDtoList)) {
                    clientMongoOperator.insertMany(shareCdcTableMetricsDtoList, ConnectorConstant.SHARE_CDC_TABLE_METRICS_COLLECTION + "/saveOrUpdateDaily");
                    shareCdcTableMetricsDtoList.clear();
                }
            }
        }
    }

    protected void handleTapdataShareLogEvent(List<TapdataShareLogEvent> tapdataShareLogEvents, TapdataEvent tapdataEvent, Consumer<TapdataEvent> consumer) {
        TapEvent tapEvent = tapdataEvent.getTapEvent();
        if (tapEvent instanceof TapRecordEvent) {
            TapRecordEvent tapRecordEvent = (TapRecordEvent) tapEvent;
            String targetTableName = getTgtTableNameFromTapEvent(tapEvent);
            replaceIllegalDateWithNullIfNeed(tapRecordEvent);
            fromTapValue(TapEventUtil.getBefore(tapRecordEvent), codecsFilterManager, targetTableName);
            fromTapValue(TapEventUtil.getAfter(tapRecordEvent), codecsFilterManager, targetTableName);
        }
        tapdataShareLogEvents.add((TapdataShareLogEvent) tapdataEvent);
        if (null != tapdataEvent.getBatchOffset() || null != tapdataEvent.getStreamOffset()) {
            consumer.accept(tapdataEvent);
        }
    }

    private void handleTapdataStartCdcEvent(TapdataEvent tapdataEvent) {
        flushSyncProgressMap(tapdataEvent);
        saveToSnapshot();
		executeAspect(new SnapshotWriteFinishAspect().dataProcessorContext(dataProcessorContext));
    }

    protected void handleTapdataCompleteSnapshotEvent() {
        skipErrorTable.checkOnSnapshotCompleted();
        Map<String, Object> taskGlobalVariable = TaskGlobalVariable.INSTANCE.getTaskGlobalVariable(dataProcessorContext.getTaskDto().getId().toHexString());
		String key = String.join("_", TaskGlobalVariable.SOURCE_INITIAL_COUNTER_KEY, getNode().getId());
        Object obj = taskGlobalVariable.get(key);
		processConnectorAfterSnapshot();
        boolean allSourcesCompletedForTarget = true;
        if (obj instanceof AtomicInteger counter) {
            int remaining = counter.decrementAndGet();
            if (remaining == 0) {
                allInitialCompleteNotify();
            } else if (remaining > 0) {
                allSourcesCompletedForTarget = false;
            }
        }
        if (allSourcesCompletedForTarget) {
            TaskThrottleRuntime throttleRuntime = TaskThrottleRuntimeRegistry.resolve(dataProcessorContext);
            if (throttleRuntime != null) {
                Node<?> currentNode = getNode();
                String targetNodeId = currentNode != null && currentNode.getId() != null ? currentNode.getId() : "";
                throttleRuntime.onTargetInitialSyncCompleted(targetNodeId);
            }
        }
        executeAspect(new SnapshotWriteEndAspect().dataProcessorContext(dataProcessorContext));
        syncMetricCollector.snapshotCompleted();
		if(dataProcessorContext.getTaskDto().getDag().isMergeTableDag()){
			clientMongoOperator.updateById(new Update(), ConnectorConstant.TASK_COLLECTION + "/saveMergeTableCacheInfo", dataProcessorContext.getTaskDto().getId().toHexString(), TaskDto.class);
		}
    }

    private void handleTapdataHeartbeatEvent(TapdataEvent tapdataEvent) {
        // The startup heartbeat has no batch position and acknowledges no target writes.
        if (isInitialOffsetHeartbeat(tapdataEvent)) {
            flushSyncProgressMap(tapdataEvent);
            return;
        }
        flushOffsetByTapdataEventForNoConcurrent(new AtomicReference<>(tapdataEvent));
    }

	protected void handleTapdataMergeTableCacheRebuildCompleteEvent(TapdataMergeTableCacheRebuildCompleteEvent tapdataEvent) {
		clientMongoOperator.update(Query.query(Criteria.where("taskId").is(dataProcessorContext.getTaskDto().getId().toHexString())
				.and("nodeId").is(tapdataEvent.getNodeId())
				.and("mergeTablePropertiesId").is(tapdataEvent.getMergeTablePropertiesId())), new Update().set("status", CacheRebuildStatus.DONE.name()),ConnectorConstant.TASK_COLLECTION + "/mergeTablePropertiesRebuildStatus");
		Map<String, Object> taskGlobalVariable = TaskGlobalVariable.INSTANCE.getTaskGlobalVariable(dataProcessorContext.getTaskDto().getId().toHexString());
		Object mergeRebuildCache = taskGlobalVariable.get(TaskGlobalVariable.MERGE_REBUILD_CACHE);
		if(mergeRebuildCache instanceof AtomicInteger) {
			((AtomicInteger) mergeRebuildCache).decrementAndGet();
		}
	}

    protected TapRecordEvent handleTapdataRecordEvent(TapdataEvent tapdataEvent) {
        TapRecordEvent tapRecordEvent = (TapRecordEvent) tapdataEvent.getTapEvent();
        if (writeStrategy.equals(MergeTableProperties.MergeType.appendWrite.name())) {
            // When append write, update and delete event turn into insert event
            if (tapRecordEvent instanceof TapUpdateRecordEvent) {
                Map<String, Object> after = ((TapUpdateRecordEvent) tapRecordEvent).getAfter();
                TapInsertRecordEvent tapInsertRecordEvent = TapInsertRecordEvent.create();
                tapRecordEvent.clone(tapInsertRecordEvent);
                tapInsertRecordEvent.setAfter(after);
                tapRecordEvent = tapInsertRecordEvent;
            } else if (tapRecordEvent instanceof TapDeleteRecordEvent) {
                Map<String, Object> before = ((TapDeleteRecordEvent) tapRecordEvent).getBefore();
                TapInsertRecordEvent tapInsertRecordEvent = TapInsertRecordEvent.create();
                tapRecordEvent.clone(tapInsertRecordEvent);
                tapInsertRecordEvent.setAfter(before);
                tapRecordEvent = tapInsertRecordEvent;
            }
        }
		SyncStage syncStage = tapdataEvent.getSyncStage();
		tapRecordEvent.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, syncStage.name());
		return tapRecordEvent;
    }

    protected void fromTapValueMergeInfo(TapdataEvent tapdataEvent) {
        TapEvent tapEvent = tapdataEvent.getTapEvent();
        Object mergeInfoObj = tapEvent.getInfo(MergeInfo.EVENT_INFO_KEY);
        if (mergeInfoObj instanceof MergeInfo) {
            MergeInfo mergeInfo = (MergeInfo) mergeInfoObj;
            List<MergeLookupResult> mergeLookupResults = mergeInfo.getMergeLookupResults();
            recursiveMergeInfoTransformFromTapValue(mergeLookupResults);
        }
    }

    protected void recursiveMergeInfoTransformFromTapValue(List<MergeLookupResult> mergeLookupResults) {
        if (CollectionUtils.isEmpty(mergeLookupResults)) return;
        for (MergeLookupResult mergeLookupResult : mergeLookupResults) {
            Map<String, Object> data = mergeLookupResult.getData();
            if (MapUtils.isNotEmpty(data)) {
                fromTapValue(data, codecsFilterManager, mergeLookupResult.getTapTable());
            }
            List<MergeLookupResult> childMergeLookupResults = mergeLookupResult.getMergeLookupResults();
            if (CollectionUtils.isNotEmpty(childMergeLookupResults)) {
                recursiveMergeInfoTransformFromTapValue(childMergeLookupResults);
            }
        }
    }

    protected void initIllegalDateAcceptable() {
        if (null == dataProcessorContext.getConnections()) {
            return;
        }
        List<Capability> capabilities = dataProcessorContext.getConnections().getCapabilities();
        if (CollectionUtils.isNotEmpty(capabilities) && capabilities.stream().anyMatch(cap -> null != cap && ConnectionOptions.DML_ILLEGAL_DATE_ACCEPTABLE.equals(cap.getId()))) {
            illegalDateAcceptable = true;
        }
    }

	protected void initOffsetCallbackEnable() {
		if (null == dataProcessorContext.getConnections()) {
			return;
		}
		List<Capability> capabilities = dataProcessorContext.getConnections().getCapabilities();
		if (CollectionUtils.isNotEmpty(capabilities) && capabilities.stream().anyMatch(cap -> null != cap && ConnectionOptions.FLUSH_OFFSET_CALLBACK.equals(cap.getId()))) {
			offsetCallbackEnable = true;
		}
	}

    protected void replaceIllegalDateWithNullIfNeed(TapRecordEvent event) {
        boolean containsIllegalDate = event.getContainsIllegalDate();
        if (containsIllegalDate && !illegalDateAcceptable) {
			Map<String, List<String>> illegalField = TapEventUtil.getIllegalField(event);
            Map<String, Object> before = Optional.ofNullable(TapEventUtil.getBefore(event)).orElse(new HashMap<>());
            replaceIllegalDate(before);
            Map<String, Object> after = Optional.ofNullable(TapEventUtil.getAfter(event)).orElse(new HashMap<>());
            replaceIllegalDate(after);
			if (MapUtils.isNotEmpty(illegalField)) {
				List<String> beforeIllegalFields = illegalField.get("before");
				if (CollectionUtils.isNotEmpty(beforeIllegalFields)) {
					beforeIllegalFields.forEach(illegalDateFiled -> replaceIllegalDateField2Null(illegalDateFiled, before));
				}
				List<String> afterIllegalFields = illegalField.get("after");
				if (CollectionUtils.isNotEmpty(afterIllegalFields)) {
					afterIllegalFields.forEach(illegalDateFiled -> replaceIllegalDateField2Null(illegalDateFiled, after));
				}
			}
        }
    }

    protected void replaceIllegalDate(Map<String, Object> data) {
        for (Map.Entry<String, Object> entry : data.entrySet()) {
            if (entry.getValue() instanceof TapDateTimeValue) {
                TapDateTimeValue tapDateTimeValue = (TapDateTimeValue) entry.getValue();
                replaceIllegalDateTime2Null(tapDateTimeValue.getValue(), entry);
            } else if (entry.getValue() instanceof TapDateValue) {
                TapDateValue tapDateValue = (TapDateValue) entry.getValue();
                replaceIllegalDateTime2Null(tapDateValue.getValue(), entry);
            } else if (entry.getValue() instanceof TapTimeValue) {
                TapTimeValue tapTimeValue = (TapTimeValue) entry.getValue();
                replaceIllegalDateTime2Null(tapTimeValue.getValue(), entry);
            } else if (entry.getValue() instanceof TapYearValue) {
                TapYearValue tapYearValue = (TapYearValue) entry.getValue();
                replaceIllegalDateTime2Null(tapYearValue.getValue(), entry);
            }
        }
    }

    protected void replaceIllegalDateTime2Null(DateTime tapDateValue, Map.Entry<String, Object> entry) {
        DateTime dateTime = tapDateValue;
        if (dateTime == null || dateTime.isContainsIllegal()) {
            entry.setValue(null);
        }
    }

	protected void replaceIllegalDateField2Null(String illegalDateFiled, Map<String, Object> data) {
		for (Map.Entry<String, Object> entry : data.entrySet()) {
			if (illegalDateFiled.equals(entry.getKey()) && null != entry.getValue()) {
				entry.setValue(null);
			}
		}
	}


    protected boolean handleExactlyOnceWriteCacheIfNeed(TapdataEvent tapdataEvent, List<TapRecordEvent> exactlyOnceWriteCache) {
		String tgtTableNameFromTapEvent = getTgtTableNameFromTapEvent(tapdataEvent.getTapEvent());
		if (!tableEnableExactlyOnceWrite(tapdataEvent.getSyncStage(), tgtTableNameFromTapEvent)) {
            return false;
        }
        if (null == exactlyOnceWriteCache) {
            throw new IllegalArgumentException("Exactly once write cache list is null");
        }
        TapRecordEvent tapEvent = (TapRecordEvent) tapdataEvent.getTapEvent();
        Long timestamp = TapEventUtil.getTimestamp(tapEvent);
        if (null == timestamp) {
            throw new TapCodeException(TapExactlyOnceWriteExCode_22.WRITE_CACHE_FAILED_TIMESTAMP_IS_NULL, String.format("Event from tableId:%s,exactlyOnceId is %s", tapEvent.getTableId(), tapEvent.getExactlyOnceId()))
                    .dynamicDescriptionParameters(tapEvent.getTableId(), tapEvent.getExactlyOnceId());
        }
        Map<String, Object> data = ExactlyOnceUtil.generateExactlyOnceCacheRow(getNode().getId(), tgtTableNameFromTapEvent, tapEvent, timestamp);
        TapInsertRecordEvent tapInsertRecordEvent = TapInsertRecordEvent.create()
                .after(data)
                .referenceTime(System.currentTimeMillis())
                .init();
        tapdataEvent.setExactlyOnceWriteCache(tapInsertRecordEvent);
        return true;
    }

    private void handleTapdataDDLEvent(TapdataEvent tapdataEvent, List<TapEvent> tapEvents, Consumer<TapdataEvent> consumer) {
        TapDDLEvent tapDDLEvent = (TapDDLEvent) tapdataEvent.getTapEvent();
        Object updateMetadata = tapDDLEvent.getInfo(UPDATE_METADATA_INFO_KEY);
        if (updateMetadata instanceof Map && MapUtils.isNotEmpty((Map<?, ?>) updateMetadata)) {
            this.updateMetadata.putAll((Map<? extends String, ? extends MetadataInstancesDto>) updateMetadata);
        }
        if (tapDDLEvent instanceof TapCreateTableEvent) {
			TapCreateTableEvent createTableEvent = (TapCreateTableEvent) tapDDLEvent;
			boolean isSubPartitionTable = createTableEvent.getTable() != null &&
					createTableEvent.getTable().checkIsSubPartitionTable();
			if (isSubPartitionTable) {
				Object dagDataServiceObj = tapdataEvent.getTapEvent().getInfo(DAG_DATA_SERVICE_INFO_KEY);
				DAGDataServiceImpl dagDataService = null;
				if (dagDataServiceObj instanceof DAGDataServiceImpl) {
					dagDataService = (DAGDataServiceImpl) dagDataServiceObj;
				}
				if (dagDataService != null) {
					String partitionMasterTableId = createTableEvent.getPartitionMasterTableId() != null ?
							createTableEvent.getPartitionMasterTableId() : createTableEvent.getTable().getPartitionMasterTableId();
					MetadataInstancesDto metadata = dagDataService.getSchemaByNodeAndTableName(getNode().getId(), partitionMasterTableId);
					if (metadata != null && metadata.getId() != null) {
						this.updateMetadata.put(metadata.getId().toHexString(), metadata);
					}
				}
			}
		}
		Object insertMetadata = tapDDLEvent.getInfo(INSERT_METADATA_INFO_KEY);
		if (insertMetadata instanceof List && CollectionUtils.isNotEmpty((Collection<?>) insertMetadata)) {
			this.insertMetadata.addAll((Collection<? extends MetadataInstancesDto>) insertMetadata);
		}
		Object removeMetadata = tapDDLEvent.getInfo(REMOVE_METADATA_INFO_KEY);
		if (removeMetadata instanceof List && CollectionUtils.isNotEmpty((Collection<?>) removeMetadata)) {
			this.removeMetadata.addAll((Collection<? extends String>) removeMetadata);
		}
		if (tapDDLEvent instanceof TapCreateTableEvent && tapdataEvent.getBatchOffset() != null) {
			flushSyncProgressMap(tapdataEvent);
        }
        tapEvents.add(tapDDLEvent);
        if (null != tapdataEvent.getBatchOffset() || null != tapdataEvent.getStreamOffset()) {
            consumer.accept(tapdataEvent);
        }
    }

    private static boolean isInitialOffsetHeartbeat(TapdataEvent event) {
        return event instanceof TapdataHeartbeatEvent && event.getSyncStage() == SyncStage.INITIAL_SYNC
                && event.getBatchOffset() == null && event.getStreamOffset() != null;
    }

    private void saveInitialStreamOffset(String progressKey, TapdataEvent event) {
        synchronized (saveSnapshotLock) {
            SyncProgress progress = syncProgressMap.computeIfAbsent(progressKey, key -> new SyncProgress());
            if (progress.getStreamOffsetObj() != null || StringUtils.isNotBlank(progress.getStreamOffset())
                    || SyncStage.CDC.name().equals(progress.getSyncStage())) {
                return;
            }
            progress.setStreamOffsetObj(event.getStreamOffset());
            progress.setSyncStage(SyncStage.INITIAL_SYNC.name());
            if (event.getSourceTime() != null) {
                progress.setSourceTime(event.getSourceTime());
                progress.setEventTime(event.getSourceTime());
            }
            if (event.getType() != null) {
                progress.setType(event.getType());
            }
            Long serial = progress.getEventSerialNo();
            progress.setEventSerialNo(serial == null ? 1L : serial + 1L);
            flushOffset.set(true);
        }
        saveToSnapshot();
    }

    protected void flushSyncProgressMap(TapdataEvent tapdataEvent) {
        if (null == tapdataEvent) return;
        Node<?> node = processorBaseContext.getNode();
        if (CollectionUtils.isEmpty(tapdataEvent.getNodeIds())) return;
        if (offsetCallbackEnable && tapdataEvent.isDML() && tapdataEvent.getSyncStage() == SyncStage.CDC
                && tapdataEvent.getSourceTime() != null
                && tapdataEvent.getStreamOffset() instanceof ShareCDCOffset offset && offset.isOrderedDelivery()) {
            // This runs after target intake, or after the concurrent writer watermark crosses all partitions.
            tapdataEvent = TapdataHeartbeatEvent.create(tapdataEvent.getSourceTime(), offset, tapdataEvent.getNodeIds());
        }
        String progressKey = tapdataEvent.getNodeIds().get(0) + "," + node.getId();
        if (isInitialOffsetHeartbeat(tapdataEvent)) {
            saveInitialStreamOffset(progressKey, tapdataEvent);
            return;
        }
        if (tapdataEvent instanceof TapdataHeartbeatEvent && (null == tapdataEvent.getSyncStage() || offsetCallbackEnable)) {
			try {
				ProcessControlFunction processControlFunction = getConnectorNode().getConnectorFunctions().getProcessControlFunction();
				if (null == processControlFunction) {
					return;
				}
				HeartbeatEvent event;
				long now = null == tapdataEvent.getSourceTime() ? System.currentTimeMillis() : tapdataEvent.getSourceTime();
				if (tapdataEvent.getTapEvent() instanceof HeartbeatEvent) {
					event = (HeartbeatEvent) tapdataEvent.getTapEvent();
				} else {
					event = new HeartbeatEvent().init().referenceTime(now);
				}
				event.addInfo("batchOffset", tapdataEvent.getBatchOffset());
				event.addInfo("streamOffset", tapdataEvent.getStreamOffset());
				event.addInfo("syncStage", tapdataEvent.getSyncStage());
				event.addInfo("sourceTime", now);
				event.addInfo("nodeIds", tapdataEvent.getNodeIds());
				processControlFunction.processControl(getConnectorNode().getConnectorContext(), event);
				return;
			} catch (Throwable throwable) {
				errorHandle(throwable);
			}
		}
        synchronized (saveSnapshotLock) {
            SyncProgress syncProgress = this.syncProgressMap.computeIfAbsent(progressKey, k -> new SyncProgress());
            if (tapdataEvent instanceof TapdataStartingCdcEvent) {
                if (null == tapdataEvent.getSyncStage()) return;
                syncProgress.setSyncStage(tapdataEvent.getSyncStage().name());
            } else if (tapdataEvent instanceof TapdataHeartbeatEvent) {
				syncProgress.setSyncStage(tapdataEvent.getSyncStage().name());
				if (null != tapdataEvent.getStreamOffset()) {
					syncProgress.setStreamOffsetObj(tapdataEvent.getStreamOffset());
				}
				if (null != tapdataEvent.getBatchOffset()) {
					syncProgress.setBatchOffsetObj(tapdataEvent.getBatchOffset());
				}
				if (tapdataEvent.getSourceTime() != null) {
					syncProgress.setSourceTime(tapdataEvent.getSourceTime());
					syncProgress.setEventTime(tapdataEvent.getSourceTime());
				}
				if (tapdataEvent.getType() != null) {
					syncProgress.setType(tapdataEvent.getType());
				}
				flushOffset.set(true);
			} else if (tapdataEvent instanceof TapdataCompleteTableSnapshotEvent) {
				if (null != tapdataEvent.getBatchOffset()) {
					Object batchOffsetObj = syncProgress.getBatchOffsetObj();
					Map<String, Object> batchOffsetMap;
					if (batchOffsetObj instanceof Map) {
						batchOffsetMap = (Map<String, Object>) batchOffsetObj;
					} else {
						batchOffsetMap = new ConcurrentHashMap<>();
						syncProgress.setBatchOffsetObj(batchOffsetMap);
					}
					batchOffsetMap.put(((TapdataCompleteTableSnapshotEvent) tapdataEvent).getSourceTableName(), tapdataEvent.getBatchOffset());
					flushOffset.set(true);
				}
			} else {
				if (!offsetCallbackEnable) {
					flushOffsetCallback(tapdataEvent, syncProgress);
				}
			}
			syncProgress.setEventSerialNo(syncProgress.addAndGetSerialNo(1));
        }
	}

	protected boolean flushOffsetCallback(TapdataEvent tapdataEvent, SyncProgress syncProgress) {
		synchronized (saveSnapshotLock) {
			return flushOffsetCallbackLocked(tapdataEvent, syncProgress);
		}
	}

	private boolean flushOffsetCallbackLocked(TapdataEvent tapdataEvent, SyncProgress syncProgress) {
		if (null == tapdataEvent.getSyncStage()) return false;
		if (null == tapdataEvent.getBatchOffset() && null == tapdataEvent.getStreamOffset()) return false;
		if (SyncStage.CDC == tapdataEvent.getSyncStage() && null == tapdataEvent.getSourceTime()) return false;
		if (null != tapdataEvent.getBatchOffset()) {
			if (tapdataEvent.getTapEvent() instanceof TapRecordEvent && syncProgress.getBatchOffsetObj() instanceof Map) {
				((Map<String, Object>) syncProgress.getBatchOffsetObj()).put(((TapRecordEvent) tapdataEvent.getTapEvent()).getTableId(), tapdataEvent.getBatchOffset());
			} else {
				syncProgress.setBatchOffsetObj(tapdataEvent.getBatchOffset());
			}
		}
		if (null != tapdataEvent.getStreamOffset()) {
			syncProgress.setStreamOffsetObj(tapdataEvent.getStreamOffset());
		}
		syncProgress.setSyncStage(tapdataEvent.getSyncStage().name());
		syncProgress.setSourceTime(tapdataEvent.getSourceTime());
		if (tapdataEvent.getTapEvent() instanceof TapRecordEvent) {
			syncProgress.setEventTime(((TapRecordEvent) tapdataEvent.getTapEvent()).getReferenceTime());
		}
		syncProgress.setType(tapdataEvent.getType());
		flushOffset.set(true);
		return false;
	}

    protected void handleTapTablePrimaryKeys(TapTable tapTable) {
        everHandleTapTablePrimaryKeysMap.computeIfAbsent(tapTable.getId(), (value) -> {
            if (writeStrategy.equals(com.tapdata.tm.commons.task.dto.MergeTableProperties.MergeType.updateOrInsert.name())) {
                List<String> updateConditionFields = updateConditionFieldsMap.get(tapTable.getId());
                if (CollectionUtils.isNotEmpty(updateConditionFields)) {
                    Collection<String> pks = tapTable.primaryKeys();
                    if (!usePkAsUpdateConditions(updateConditionFields, pks)) {
                        ignorePksAndIndices(tapTable, updateConditionFields);
                    } else {
                        // 设置逻辑主键
                        tapTable.setLogicPrimaries(updateConditionFields);
                    }
                } else {
                    Collection<String> logicUniqueKey = tapTable.primaryKeys(true);
                    if (CollectionUtils.isEmpty(logicUniqueKey)) {
                        tapTable.setLogicPrimaries(NoPrimaryKeyVirtualField.getVirtualHashFieldNames(tapTable));
                    }
                }
            } else if (writeStrategy.equals(com.tapdata.tm.commons.task.dto.MergeTableProperties.MergeType.appendWrite.name())) {
                if (!(getNode() instanceof DataParentNode<?> dataParentNode && dataParentNode.shouldPreserveKeysOnAppendWrite())) {
                    // 没有关联条件，清空主键信息
                    ignorePksAndIndices(tapTable, null);
                }
            }
            return true;
        });
    }

    protected static void ignorePksAndIndices(TapTable tapTable, List<String> logicPrimaries) {
        // fix: #140674 Bulk write data failed, write model list is empty, received record size: 7
        // The method may be called concurrently, need to clean the 'indexList' and field primaryKey mark after set 'logicPrimaries', because tapTable call the method 'primaryKey(true)' maybe empty
        tapTable.setLogicPrimaries(logicPrimaries);
        tapTable.setIndexList(null);
        tapTable.refreshPrimaryKeys();
        tapTable.getNameFieldMap().values().forEach(v -> {
            v.setPrimaryKeyPos(0);
            v.setPrimaryKey(false);
        });
    }

    @Override
    public boolean saveToSnapshot() {
        try {
			SnapshotPayload snapshotPayload = createSnapshotPayload();
			if (snapshotPayload == null) return true;
			TaskThrottleRuntime throttleRuntime = resolveThrottleRuntime();
			if (throttleRuntime != null && !throttleRuntime.beforeCheckpointPersist()) {
				return false;
			}
			AtomicBoolean needSave = new AtomicBoolean(true);
			snapshotPayload.flushOffsetRequests.forEach(request -> sourceConnectorNodeMap.forEach((nodeId, node) -> {
				if (!request.nodeIds.contains(nodeId)) return;
				FlushOffsetFunction flushOffsetFunction = node.getConnectorFunctions().getFlushOffsetFunction();
				if (null == flushOffsetFunction) return;
				try {
					flushOffsetFunction.flushOffset(node.getConnectorContext(), request.streamOffset);
				} catch (Exception e) {
					needSave.set(false);
					if (obsLogger != null) {
						obsLogger.warn("Flush offset failed for source node {}, skip saving snapshot: {}", nodeId, e.getMessage());
					}
				}
			}));
			TaskDto taskDto = dataProcessorContext.getTaskDto();
			String collection = ConnectorConstant.TASK_COLLECTION + "/syncProgress/" + taskDto.getId();
			if (throttleRuntime != null) {
				if (!throttleRuntime.beforeCheckpointPersist()) {
					return false;
				}
				collection = throttleRuntime.buildSyncProgressResource(collection, throttleRuntime.getAgentId());
			}
			try {
				if (needSave.get()) {
					clientMongoOperator.insertOne(snapshotPayload.syncProgressJsonMap, collection);
					HeartbeatProgressRegistry.persisted(taskDto, snapshotPayload.syncProgressJsonMap);
				} else {
					return false;
				}
			} catch (Exception e) {
				obsLogger.warn("Save to snapshot failed, collection: {}, object: {}, errors: {}", collection, snapshotPayload.syncProgressJsonMap, e.getMessage());
				return false;
			}
			if (uploadDagService.get()) {
				synchronized (this.uploadDagLock) {
                    if (MapUtils.isNotEmpty(updateMetadata) || CollectionUtils.isNotEmpty(insertMetadata) || CollectionUtils.isNotEmpty(removeMetadata)) {
                        // Upload Metadata
                        TransformerWsMessageResult wsMessageResult = new TransformerWsMessageResult();
                        wsMessageResult.setBatchInsertMetaDataList(insertMetadata);
                        wsMessageResult.setBatchMetadataUpdateMap(updateMetadata);
                        wsMessageResult.setBatchRemoveMetaDataList(removeMetadata);
                        wsMessageResult.setTaskId(taskDto.getId().toHexString());
                        wsMessageResult.setTransformSchema(new HashMap<>());

                        if (taskDto.getDag() != null) {
                            List<Node> nodes = taskDto.getDag().getNodes();
                            if (CollectionUtils.isNotEmpty(nodes)) {
                                for (Node node : nodes) {
                                    node.setSchema(null);
                                    node.setOutputSchema(null);
                                }
                            }
                            wsMessageResult.setDag(taskDto.getDag());
                        }

                        String jsonResult = JsonUtil.toJsonUseJackson(wsMessageResult);
                        byte[] gzip = GZIPUtil.gzip(jsonResult.getBytes());
                        byte[] encode = Base64.getEncoder().encode(gzip);
                        String dataString = new String(encode, StandardCharsets.UTF_8);

                        // 返回结果调用接口返回
                        clientMongoOperator.insertOne(dataString, ConnectorConstant.TASK_COLLECTION + "/transformer/resultWithHistoryV2");
                        insertMetadata.clear();
                        updateMetadata.clear();
                        removeMetadata.clear();
                    }
                    uploadDagService.compareAndSet(true, false);
                }
            }
        } catch (Throwable throwable) {
            errorHandle(throwable, null);
            return false;
        } finally {
            ThreadContext.clearAll();
        }
        return true;
    }

	private SnapshotPayload createSnapshotPayload() throws IOException {
		synchronized (saveSnapshotLock) {
			if (!flushOffset.get() || MapUtils.isEmpty(syncProgressMap)) return null;
			Map<String, String> syncProgressJsonMap = new HashMap<>(syncProgressMap.size());
			List<FlushOffsetRequest> flushOffsetRequests = new ArrayList<>();
			for (Map.Entry<String, SyncProgress> entry : syncProgressMap.entrySet()) {
				List<String> nodeIds = Arrays.asList(entry.getKey().split(","));
				SyncProgress syncProgress = copySyncProgress(entry.getValue());
				if (null != syncProgress.getBatchOffsetObj()) {
					syncProgress.setBatchOffset(PdkUtil.encodeOffset(
						BatchOffsetUtil.encodeConnectorOffset(syncProgress.getBatchOffsetObj(), PdkUtil::encodeOffset)
				));
				}
				Object streamOffsetObj = syncProgress.getStreamOffsetObj();
				if (null != streamOffsetObj && (!(streamOffsetObj instanceof String)
						|| (!StringUtils.startsWith((String) streamOffsetObj, STREAM_OFFSET_COMPRESS_PREFIX_V2)
						&& !StringUtils.startsWith((String) streamOffsetObj, ENCODE_PREFIX)))) {
					syncProgress.setStreamOffset(PdkUtil.encodeOffset(streamOffsetObj));
					if (syncProgress.getStreamOffset().length() > COMPRESS_STREAM_OFFSET_STRING_LENGTH_THRESHOLD) {
						String compress = StringCompression.compressV2(syncProgress.getStreamOffset());
						syncProgress.setStreamOffset(STREAM_OFFSET_COMPRESS_PREFIX_V2 + compress);
					}
					flushOffsetRequests.add(new FlushOffsetRequest(nodeIds, streamOffsetObj));
				}
				try {
					syncProgressJsonMap.put(JSONUtil.obj2Json(nodeIds), JSONUtil.obj2Json(syncProgress));
				} catch (JsonProcessingException e) {
					throw new RuntimeException("Convert offset to json failed, errors: " + e.getMessage(), e);
				}
			}
			return new SnapshotPayload(syncProgressJsonMap, flushOffsetRequests);
		}
	}

	private SyncProgress copySyncProgress(SyncProgress source) {
		SyncProgress copy = new SyncProgress();
		copy.setOffset(source.getOffset());
		copy.setEventTime(source.getEventTime());
		copy.setEventSerialNo(source.getEventSerialNo());
		copy.setSourceTime(source.getSourceTime());
		copy.setOffsetStartTime(source.getOffsetStartTime());
		copy.setSyncStage(source.getSyncStage());
		copy.setOffsetObj(source.getOffsetObj());
		copy.setBatchOffset(source.getBatchOffset());
		copy.setStreamOffset(source.getStreamOffset());
		copy.setBatchOffsetObj(source.getBatchOffsetObj());
		copy.setStreamOffsetObj(source.getStreamOffsetObj());
		copy.setType(source.getType());
		return copy;
	}

	private static class SnapshotPayload {
		private final Map<String, String> syncProgressJsonMap;
		private final List<FlushOffsetRequest> flushOffsetRequests;

		private SnapshotPayload(Map<String, String> syncProgressJsonMap, List<FlushOffsetRequest> flushOffsetRequests) {
			this.syncProgressJsonMap = syncProgressJsonMap;
			this.flushOffsetRequests = flushOffsetRequests;
		}
	}

	private static class FlushOffsetRequest {
		private final List<String> nodeIds;
		private final Object streamOffset;

		private FlushOffsetRequest(List<String> nodeIds, Object streamOffset) {
			this.nodeIds = nodeIds;
			this.streamOffset = streamOffset;
		}
	}

    private class DeleteConditionFieldFilter implements TargetTapEventFilter.TapEventPredicate {
        private String tableName;
        private String missingField;
        private Map<String, Object> record;

        /**
         * 处理删除事件更新条件在事件中不存在对应的值
         */
        @Override
        public <E extends TapdataEvent> boolean test(E tapdataEvent) {
            if (null == tapdataEvent || null == tapdataEvent.getTapEvent()) return false;
            if (SyncProgress.Type.LOG_COLLECTOR == tapdataEvent.getType()) return false;
            TapEvent tapEvent = tapdataEvent.getTapEvent();
            if (!(tapEvent instanceof TapDeleteRecordEvent)) return false;
            TapDeleteRecordEvent tapDeleteRecordEvent = (TapDeleteRecordEvent) tapEvent;
            this.tableName = getTgtTableNameFromTapEvent(tapEvent);
            TapTable tapTable = dataProcessorContext.getTapTableMap().get(tableName);
            handleTapTablePrimaryKeys(tapTable);
            Collection<String> updateConditionFields = tapTable.primaryKeys(true);
            this.record = tapDeleteRecordEvent.getBefore();
            for (String field : updateConditionFields) {
                // updateConditionField  may appear  x.x.x
                if (field.contains(".")) {
                    String[] updateField = field.split("\\.");
                    if (!record.containsKey(updateField[0]) || !(record.get(updateField[0]) instanceof Map ||
                            record.get(updateField[0]) instanceof TapMapValue)) {
                        this.missingField = field;
                        return true;
                    }
                    TapMapValue tapMapValue = (TapMapValue) record.get(updateField[0]);
                    for (int index = 1; index < updateField.length; index++) {
                        if (index != updateField.length - 1 && !(tapMapValue.getValue() instanceof Map ||
                                record.get(updateField[0]) instanceof TapMapValue)) {
                            this.missingField = field;
                            return true;
                        }
                        if (!tapMapValue.getValue().containsKey(updateField[index])) {
                            this.missingField = field;
                            return true;
                        } else {
                            if (index == updateField.length - 1) {
                                return true;
                            } else
                                try {
                                    tapMapValue = (TapMapValue) tapMapValue.getValue().get(updateField[index]);
                                } catch (Exception e) {
                                    this.missingField = field;
                                    return true;
                                }
                        }
                    }
                } else {
                    if (!record.containsKey(field)) {
                        this.missingField = field;
                        return true;
                    }
                }
            }
            return false;
        }

        @Override
        public <E extends TapdataEvent> void failHandler(E tapdataEvent) {
            obsLogger.warn("Found {}'s delete event will be ignore. Because there is no association field '{}' in before data: {}", this.tableName, this.missingField, this.record);
        }
    }

    protected PartitionConcurrentProcessor initCDCConcurrentProcessor(int concurrentWriteNum, Function<TapEvent, List<String>> partitionKeyFunction) {
        int batchSize = Math.max(this.targetBatch / concurrentWriteNum, DEFAULT_TARGET_BATCH) * 2;
		return new PartitionConcurrentProcessor(
				concurrentWriteNum,
				batchSize,
				new KeysPartitioner(),
				new TapEventPartitionKeySelector(partitionKeyFunction),
				events -> handleTapdataEvents(events, true),
				this::flushSyncProgressMap,
				this::errorHandle,
				this::isRunning,
				dataProcessorContext
		).setConnectorCapabilities(connectorCapabilities).setInitDmlPolicy(this::initDmlPolicy)
				.setWorkerCleanup(this::unregisterExactlyOnceLookupWorker);
    }

	protected PartitionConcurrentProcessor initShareCDCConcurrentProcessor(int concurrentWriteNum) {
		int batchSize = Math.max(this.targetBatch / concurrentWriteNum, DEFAULT_TARGET_BATCH) * 2;
		return new PartitionConcurrentProcessor(
				concurrentWriteNum,
				batchSize,
				new KeysPartitioner(),
				new PartitionKeySelector<TapEvent, Object, Map<String, Object>>() {
					@Override
					public List<Object> select(TapEvent event, Map<String, Object> row) {
						return Collections.singletonList(TapEventUtil.getTableId(event));
					}

					@Override
					public List<Object> convert2OriginValue(List<Object> values) {
						return values;
					}
				},
				events -> handleTapdataEvents(events, true),
				this::flushSyncProgressMap,
				this::errorHandle,
				this::isRunning,
				dataProcessorContext
		).setConnectorCapabilities(connectorCapabilities).setInitDmlPolicy(this::initDmlPolicy)
				.setWorkerCleanup(this::unregisterExactlyOnceLookupWorker);
	}

    protected PartitionConcurrentProcessor initInitialConcurrentProcessor(
            int concurrentWriteNum,
            Partitioner<TapdataEvent, List<Object>> partitioner
    ) {
        int batchSize = Math.max(this.targetBatch / concurrentWriteNum, DEFAULT_TARGET_BATCH) * 2;
		return new PartitionConcurrentProcessor(
				concurrentWriteNum,
				batchSize,
				partitioner,
				new PartitionKeySelector<TapEvent, Object, Map<String, Object>>() {
					@Override
					public List<Object> select(TapEvent event, Map<String, Object> row) {
						return Collections.emptyList();
					}

					@Override
					public List<Object> convert2OriginValue(List<Object> values) {
						return Collections.emptyList();
					}
				},
				events -> handleTapdataEvents(events, true),
				this::flushSyncProgressMap,
				this::errorHandle,
				this::isRunning,
				dataProcessorContext
		).setConnectorCapabilities(connectorCapabilities).setInitDmlPolicy(this::initDmlPolicy)
				.setWorkerCleanup(this::unregisterExactlyOnceLookupWorker);
    }

    private void stopFlushOffsetExecutorAndSaveSnapshot() {
        try {
            flushOffsetExecutor.shutdownNow();
        } finally {
            saveToSnapshot();
        }
    }

    @Override
    public void doClose() throws TapCodeException {
        try {
            if (CollectionUtils.isNotEmpty(exactlyOnceWriteCleanerEntities)) {
                CommonUtils.ignoreAnyError(() -> {
                    ExactlyOnceWriteCleaner exactlyOnceWriteCleaner = ExactlyOnceWriteCleaner.getInstance();
                    exactlyOnceWriteCleanerEntities.forEach(exactlyOnceWriteCleaner::unregisterCleaner);
                }, TAG);
            }
			CommonUtils.ignoreAnyError(() -> exactlyOnceCache.close(), TAG);
            CommonUtils.ignoreAnyError(() -> Optional.ofNullable(this.initialPartitionConcurrentProcessor).ifPresent(processor -> processor.stopAndAwaitRunningTasks(60L, TimeUnit.SECONDS)), TAG);
            CommonUtils.ignoreAnyError(() -> Optional.ofNullable(this.cdcPartitionConcurrentProcessor).ifPresent(processor -> processor.stopAndAwaitRunningTasks(60L, TimeUnit.SECONDS)), TAG);
            CommonUtils.ignoreAnyError(() -> Optional.ofNullable(this.queueConsumerThreadPool).ifPresent(executorService -> ExecutorUtil.shutdown(executorService, 60L, TimeUnit.SECONDS)), TAG);
            CommonUtils.ignoreAnyError(() -> Optional.ofNullable(this.dynamicAdjustQueueLock).ifPresent(l -> {
                synchronized (l) {
                    l.notifyAll();
                }
            }), TAG);
            CommonUtils.ignoreAnyError(this::stopFlushOffsetExecutorAndSaveSnapshot, TAG);
            CommonUtils.ignoreAnyError(() -> syncMetricCollector.close(obsLogger), TAG);
            CommonUtils.ignoreAnyError(() -> {
                TaskThrottleRuntime throttleRuntime = resolveThrottleRuntime();
                if (throttleRuntime != null) {
                    String targetNodeId = getNode() != null ? getNode().getId() : "";
                    throttleRuntime.getBackpressureSignal().clearTargetWaiting(targetNodeId);
                }
            }, TAG);
        } finally {
            super.doClose();
        }
    }

    protected boolean isInCdc() {
        return inCdc;
    }

    private TaskThrottleRuntime resolveThrottleRuntime() {
        return TaskThrottleRuntimeRegistry.resolve(dataProcessorContext);
    }

    protected boolean usePkAsUpdateConditions(Collection<String> updateConditions, Collection<String> pks) {
        if (pks == null) {
            pks = Collections.emptySet();
        }
        if (pks.size() != updateConditions.size()) {
            return false;
        }
        for (String updateCondition : updateConditions) {
            if (!pks.contains(updateCondition)) {
                return false;
            }
        }
        return true;
    }

    protected CheckExactlyOnceWriteEnableResult enableExactlyOnceWrite() {
        // Check whether the table supports exactly once write
        Node<?> node = getNode();
        if (node instanceof TableNode || node instanceof DatabaseNode) {
            DataParentNode<?> dataParentNode = (DataParentNode<?>) node;
            if (null == dataParentNode.getIncrementExactlyOnceEnable() || !dataParentNode.getIncrementExactlyOnceEnable()) {
                return CheckExactlyOnceWriteEnableResult.createDisable("");
            }
        } else {
            // Other data node type nonsupport exactly once write
            return CheckExactlyOnceWriteEnableResult.createDisable(String.format("Node type %s is not support exactly once write", node.getClass().getSimpleName()));
        }

        // Check whether the connector supports exactly once write functions
        ConnectorNode connectorNode = getConnectorNode();
        ConnectorFunctions connectorFunctions = connectorNode.getConnectorFunctions();
        TransactionBeginFunction transactionBeginFunction = connectorFunctions.getTransactionBeginFunction();
        TransactionCommitFunction transactionCommitFunction = connectorFunctions.getTransactionCommitFunction();
        TransactionRollbackFunction transactionRollbackFunction = connectorFunctions.getTransactionRollbackFunction();
        QueryByAdvanceFilterFunction queryByAdvanceFilterFunction = connectorFunctions.getQueryByAdvanceFilterFunction();
		AlterTableTTLFunction alterTableTTLFunction = connectorFunctions.getAlterTableTTLFunction();
		BatchReadFunction batchReadFunction = connectorFunctions.getBatchReadFunction();
        if (null == transactionBeginFunction || null == transactionCommitFunction || null == transactionRollbackFunction) {
            return CheckExactlyOnceWriteEnableResult.createDisable("The connector is not support exactly once write transaction functions: begin, commit, rollback");
        }
        if (null == queryByAdvanceFilterFunction && (!connectorNode.getConnectorContext().getSpecification().getTags().contains("MessageQueue") || null == alterTableTTLFunction || null == batchReadFunction)) {
            return CheckExactlyOnceWriteEnableResult.createDisable("The connector is not support exactly once write functions: query by advance filter or alter table ttl and batch read functions");
        }

        // Check only have one source node
        List<Node<?>> predecessors = GraphUtil.predecessors(node, Node::isDataNode);
        if (CollectionUtils.isNotEmpty(predecessors)) {
            Node<?> sourceNode = predecessors.get(0);
			String connectionId;
			if (sourceNode instanceof TableNode || sourceNode instanceof DatabaseNode) {
				connectionId = ((DataParentNode<?>) sourceNode).getConnectionId();
			} else {
				return CheckExactlyOnceWriteEnableResult.createDisable(String.format("Exactly once write is not supported, source connector(%s) is not a database/table node", sourceNode.getName()));
			}
			Connections sourceConn = clientMongoOperator.findOne(Query.query(Criteria.where("_id").is(connectionId)), ConnectorConstant.CONNECTION_COLLECTION, Connections.class);
			DatabaseTypeEnum.DatabaseType databaseType = ConnectionUtil.getDatabaseType(clientMongoOperator, sourceConn.getPdkHash());
			List<Capability> capabilities = databaseType.getCapabilities();
			if (null == capabilities
					|| null == capabilities.stream().map(Capability::getId).filter(capabilityId -> capabilityId.equals(ConnectionOptions.CAPABILITY_SOURCE_SUPPORT_EXACTLY_ONCE)).findFirst().orElse(null)) {
				return CheckExactlyOnceWriteEnableResult.createDisable(String.format("Source connector(%s) stream read is not supported exactly once", sourceConn.getName()));
			}
        }
		return CheckExactlyOnceWriteEnableResult.createEnable().mode(connectorNode.getConnectorContext().getSpecification().getTags().contains("MessageQueue") ? CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.MQ_MODE : CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.SQL_MODE);
    }

    protected boolean tableEnableExactlyOnceWrite(SyncStage syncStage, String tableId) {
        return SyncStage.CDC.equals(syncStage) && exactlyOnceWriteTables.contains(tableId);
    }

    protected List<String> initAndGetExactlyOnceWriteLookupList() {
        return exactlyOnceWriteNeedLookupTables.computeIfAbsent(Thread.currentThread().getName(), k -> {
            Node node = getNode();
            if (node instanceof TableNode) {
                TableNode tableNode = (TableNode) node;
                String tableName = tableNode.getTableName();
                List<String> tables = new ArrayList<>();
                if (exactlyOnceWriteTables.contains(tableName)) {
                    tables.add(tableName);
                }
                return tables;
            } else if (node instanceof DatabaseNode dbNode) {
				com.tapdata.tm.commons.dag.vo.SyncObjects syncObjects = dbNode.getSyncObjects().stream().filter(o -> o.getType().equals(SyncObjects.TABLE_TYPE)).findFirst().orElse(null);
				if (null != syncObjects) {
					List<String> objectNames = syncObjects.getObjectNames();
					if (CollectionUtils.isNotEmpty(objectNames)) {
						return objectNames.stream().filter(exactlyOnceWriteTables::contains).collect(Collectors.toList());
					}
				}
			}
            return null;
        });
    }

    abstract void processEvents(List<TapEvent> tapEvents);

    void processShareLog(List<TapdataShareLogEvent> tapdataShareLogEvents) {
        throw new UnsupportedOperationException();
    }

    void transactionBegin() {
		startTransactionMap.put(Thread.currentThread().getName(), true);
    }

    void transactionCommit() {
        startTransactionMap.put(Thread.currentThread().getName(), false);
    }

    void transactionRollback() {
        startTransactionMap.put(Thread.currentThread().getName(), false);
    }

    void processExactlyOnceWriteCache(List<TapdataEvent> tapdataEvents, List<TapEvent> tapEvents, boolean isSQLMode) {
        throw new UnsupportedOperationException();
    }

    boolean eventExactlyOnceWriteCheckExists(TapdataEvent tapdataEvent) {
        throw new UnsupportedOperationException();
    }

    protected void dispatchTapRecordEvents(List<TapEvent> tapEvents, Predicate<DispatchEntity> dispatchClause, Consumer<List<TapEvent>> consumer) {
        DispatchEntity dispatchEntity = new DispatchEntity();
        List<TapEvent> tempList = new ArrayList<>();
        for (TapEvent tapEvent : tapEvents) {
            if (tapEvent instanceof TapRecordEvent) {
                TapRecordEvent tapRecordEvent = (TapRecordEvent) tapEvent;
                if (null == dispatchEntity.getLastTapEvent()) {
                    dispatchEntity.setLastTapEvent(tapRecordEvent);
                }
                dispatchEntity.setCurrentTapEvent(tapRecordEvent);
                if (null != dispatchClause && dispatchClause.test(dispatchEntity)) {
                    if (CollectionUtils.isNotEmpty(tempList)) {
                        consumer.accept(tempList);
                        tempList.clear();
                    }
                    dispatchEntity.setLastTapEvent(tapRecordEvent);
                }
                tempList.add(tapEvent);
            } else if (tapEvent instanceof TapDDLEvent) {
                if (CollectionUtils.isNotEmpty(tempList)) {
                    consumer.accept(tempList);
                    tempList.clear();
                }
                tempList.add(tapEvent);
                consumer.accept(tempList);
                tempList.clear();
            }
        }
        if (CollectionUtils.isNotEmpty(tempList)) {
            consumer.accept(tempList);
            tempList.clear();
        }
    }

    protected static class DispatchEntity {
        private TapEvent lastTapEvent;
        private TapEvent currentTapEvent;

        public TapEvent getLastTapEvent() {
            return lastTapEvent;
        }

        public void setLastTapEvent(TapEvent lastTapEvent) {
            this.lastTapEvent = lastTapEvent;
        }

        public TapEvent getCurrentTapEvent() {
            return currentTapEvent;
        }

        public void setCurrentTapEvent(TapEvent currentTapEvent) {
            this.currentTapEvent = currentTapEvent;
        }
    }

	protected void allInitialCompleteNotify() {
		if (null == this.targetAllInitialCompleteNotify) {
			return;
		}
		targetAllInitialCompleteNotify.execute();
	}

	public void targetAllInitialCompleteNotify(TargetAllInitialCompleteNotify targetAllInitialCompleteNotify) {
		this.targetAllInitialCompleteNotify = targetAllInitialCompleteNotify;
	}

	protected void processConnectorAfterSnapshot() {
		TapTableMap<String, TapTable> tapTableMap = dataProcessorContext.getTapTableMap();
		if (null == tapTableMap) {
			return;
		}
		List<CompletableFuture<Void>> completableFutures = new ArrayList<>();
		Set<String> tableIds = tapTableMap.keySet();
        AtomicInteger skippedTableCounts = new AtomicInteger(0);
		for (String tableId : tableIds) {
			CompletableFuture<Void> completableFuture = CompletableFuture.runAsync(() -> {
				long startMillis = System.currentTimeMillis();
				TapTable tapTable = tapTableMap.get(tableId);
                if (skipErrorTable.isSkipped(tapTable.getAncestorsName())) {
                    skippedTableCounts.incrementAndGet();
                }
				processConnectorAfterSnapshot(tapTable);
				obsLogger.trace("Process after table \"{}\" initial sync finished, cost: {} ms", tableId, (System.currentTimeMillis() - startMillis));
			});
			completableFutures.add(completableFuture);
		}
		CompletableFuture.allOf(completableFutures.toArray(new CompletableFuture[0])).join();
        String message = String.format("Process after all table(s) initial sync are finished，table number: %s", tableIds.size());
        if (skippedTableCounts.get() > 0) {
            message += String.format("，skipped number: %s", skippedTableCounts.get());
            obsLogger.warn(message);
        } else {
            obsLogger.info(message);
        }
	}

	protected void processConnectorAfterSnapshot(TapTable tapTable) {
	}

	protected boolean handleExportRecoveryEvent(TapdataRecoveryEvent tapdataEvent) {
        // 非导出事件返回 false
        if (null == tapdataEvent.getRecoverySqlFile()) return false;

        // 排除 BEGIN 和 END 事件
        if (!tapdataEvent.isDataEvent()) return true;

        // 丰富 exportSql 属性
        String TableName = getTgtTableNameFromTapEvent(tapdataEvent.getTapEvent());
        TapTable tapTable = dataProcessorContext.getTapTableMap().get(TableName);
        ConnectorNode connectorNode = getConnectorNode();
        ConnectorFunctions connectorFunctions = connectorNode.getConnectorFunctions();
        ExportEventSqlFunction exportEventSqlFunction = connectorFunctions.getExportEventSqlFunction();
        if (exportEventSqlFunction != null) {
            PDKMethodInvoker pdkMethodInvoker = createPdkMethodInvoker();
            PDKInvocationMonitor.invoke(connectorNode, PDKMethod.EXPORT_EVENT_SQL,
                pdkMethodInvoker.runnable(() -> {
                        try {
                            String sql = exportEventSqlFunction.exportEventSql(
                                connectorNode.getConnectorContext(),
                                tapdataEvent.getTapEvent(),
                                tapTable);
                            if (StringUtils.isNotBlank(sql)) {
                                tapdataEvent.setRecoverySql(sql);
                            }
                        } catch (Exception e) {
                            obsLogger.warn("Exporting Recovery event sql failed: {}", e.getMessage());
                        }
                    }
                ));
        }
        return true;
    }

	protected SyncStage parseSyncStageSafely(String syncStageStr, SyncStage defaultValue) {
		if (syncStageStr == null) {
			return defaultValue;
		}

		try {
			return SyncStage.valueOf(syncStageStr);
		} catch (IllegalArgumentException e) {
			obsLogger.warn("Invalid syncStage value from connector callback: '{}', will use {} as default. Error: {}",
				syncStageStr, defaultValue, e.getMessage());
			return defaultValue;
		}
	}
}
