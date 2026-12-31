package io.tapdata.flow.engine.V2.node.hazelcast.data.pdk;

import com.tapdata.constant.BeanUtil;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.constant.JSONUtil;
import com.tapdata.entity.*;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.dataflow.TableBatchReadStatus;
import com.tapdata.entity.dataflow.batch.BatchOffsetUtil;
import com.tapdata.entity.task.config.TaskGlobalVariable;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.logCollector.LogCollectorNode;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.CacheRebuildStatus;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntime;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry;
import com.tapdata.tm.utils.TimeTransFormationUtil;
import io.tapdata.Runnable.LoadSchemaRunner;
import io.tapdata.aspect.BatchReadFuncAspect;
import io.tapdata.aspect.CreateIndexFuncAspect;
import io.tapdata.aspect.SourceCDCDelayAspect;
import io.tapdata.aspect.SourceJoinHeartbeatAspect;
import io.tapdata.aspect.SourceStateAspect;
import io.tapdata.aspect.StreamReadFuncAspect;
import io.tapdata.aspect.TableCountFuncAspect;
import io.tapdata.aspect.TaskMilestoneFuncAspect;
import io.tapdata.aspect.taskmilestones.CDCReadBeginAspect;
import io.tapdata.aspect.taskmilestones.CDCReadEndAspect;
import io.tapdata.aspect.taskmilestones.CDCReadErrorAspect;
import io.tapdata.aspect.taskmilestones.CDCReadStartedAspect;
import io.tapdata.aspect.taskmilestones.Snapshot2CDCAspect;
import io.tapdata.aspect.taskmilestones.SnapshotReadBeginAspect;
import io.tapdata.aspect.taskmilestones.SnapshotReadEndAspect;
import io.tapdata.aspect.taskmilestones.SnapshotReadErrorAspect;
import io.tapdata.aspect.taskmilestones.SnapshotReadTableBeginAspect;
import io.tapdata.aspect.taskmilestones.SnapshotReadTableEndAspect;
import io.tapdata.aspect.taskmilestones.SnapshotReadTableErrorAspect;
import io.tapdata.aspect.taskmilestones.SnapshotWriteEndAspect;
import io.tapdata.aspect.utils.AspectUtils;
import io.tapdata.common.sharecdc.ShareCdcUtil;
import io.tapdata.dao.DoSnapshotFunctions;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.TapDDLEvent;
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.partition.TapPartition;
import io.tapdata.entity.schema.partition.TapSubPartitionTableInfo;
import io.tapdata.entity.schema.type.TapType;
import io.tapdata.entity.schema.type.TapDouble;
import io.tapdata.entity.schema.type.TapFloat;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.simplify.TapSimplify;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.entity.utils.cache.Entry;
import io.tapdata.entity.utils.cache.Iterator;
import io.tapdata.error.TaskProcessorExCode_11;
import io.tapdata.exception.NodeException;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderController;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderService;
import io.tapdata.flow.engine.V2.node.hazelcast.data.batch.AdjustBatchSizeFactory;
import io.tapdata.flow.engine.V2.node.hazelcast.data.batch.AdjustStage;
import io.tapdata.flow.engine.V2.node.hazelcast.data.batch.BatchAcceptor;
import io.tapdata.flow.engine.V2.node.hazelcast.dynamic.FunctionProxy;
import io.tapdata.flow.engine.V2.node.hazelcast.dynamic.proxy.StreamReadBaseProxy;
import io.tapdata.flow.engine.V2.node.hazelcast.dynamicadjustmemory.DynamicAdjustMemoryConstant;
import io.tapdata.flow.engine.V2.node.hazelcast.dynamicadjustmemory.DynamicAdjustMemoryExCode_25;
import io.tapdata.flow.engine.V2.node.hazelcast.dynamicadjustmemory.DynamicAdjustResult;
import io.tapdata.flow.engine.V2.progress.SnapshotProgressManager;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.flow.engine.V2.sharecdc.ReaderType;
import io.tapdata.flow.engine.V2.sharecdc.ShareCdcReader;
import io.tapdata.flow.engine.V2.sharecdc.ShareCdcRetentionListener;
import io.tapdata.flow.engine.V2.sharecdc.ShareCdcTaskContext;
import io.tapdata.flow.engine.V2.sharecdc.ShareCdcTaskPdkContext;
import io.tapdata.flow.engine.V2.sharecdc.exception.ShareCdcReaderExCode_13;
import io.tapdata.flow.engine.V2.sharecdc.exception.ShareCdcUnsupportedException;
import io.tapdata.flow.engine.V2.sharecdc.impl.ShareCdcFactory;
import io.tapdata.flow.engine.V2.task.TaskClient;
import io.tapdata.flow.engine.V2.task.TerminalMode;
import io.tapdata.flow.engine.V2.util.GraphUtil;
import io.tapdata.flow.engine.V2.node.hazelcast.data.batch.DynamicLinkedBlockingQueue;
import io.tapdata.flow.engine.V2.util.SyncTypeEnum;
import io.tapdata.milestone.MilestoneStage;
import io.tapdata.milestone.MilestoneStatus;
import io.tapdata.observable.metric.handler.HandlerUtil;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.consumer.StreamReadOneByOneConsumer;
import io.tapdata.pdk.apis.consumer.TapStreamReadConsumer;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.FilterResults;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.apis.entity.SortOn;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.entity.TapExecuteCommand;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.apis.functions.connector.source.BatchCountFunction;
import io.tapdata.pdk.apis.functions.connector.source.BatchReadFunction;
import io.tapdata.pdk.apis.functions.connector.source.ConnectionConfigWithTables;
import io.tapdata.pdk.apis.functions.connector.source.CountByPartitionFilterFunction;
import io.tapdata.pdk.apis.functions.connector.source.ExecuteCommandFunction;
import io.tapdata.pdk.apis.functions.connector.source.RawDataCallbackFilterFunction;
import io.tapdata.pdk.apis.functions.connector.source.RawDataCallbackFilterFunctionV2;
import io.tapdata.pdk.apis.functions.connector.source.StreamReadFunction;
import io.tapdata.pdk.apis.functions.connector.source.StreamReadMultiConnectionFunction;
import io.tapdata.pdk.apis.functions.connector.source.StreamReadMultiConnectionOneByOneFunction;
import io.tapdata.pdk.apis.functions.connector.source.StreamReadOneByOneFunction;
import io.tapdata.pdk.apis.functions.connector.target.CreateIndexFunction;
import io.tapdata.pdk.apis.functions.connector.target.QueryByAdvanceFilterFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.pdk.core.monitor.PDKInvocationMonitor;
import io.tapdata.pdk.core.utils.CommonUtils;
import io.tapdata.pdk.core.utils.LoggerUtils;
import io.tapdata.pdk.core.utils.RetryLifeCycle;
import io.tapdata.pdk.core.utils.RetryUtils;
import io.tapdata.schema.TapTableMap;
import io.tapdata.task.skiperrortable.ISkipErrorTable;
import io.tapdata.task.skiperrortable.SkipErrorTableException;
import io.tapdata.threadgroup.CpuMemoryCollector;
import lombok.SneakyThrows;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.NotNull;
import org.springframework.beans.BeanUtils;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static io.tapdata.entity.simplify.TapSimplify.createIndexEvent;
import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * @author jackin
 * @date 2022/2/22 2:33 PM
 **/
public class HazelcastSourcePdkDataNode extends HazelcastSourcePdkBaseNode implements AdjustStage {
	private static final String TAG = HazelcastSourcePdkDataNode.class.getSimpleName();
	static final String TASK_INCREASE_EVENT_QUEUE_FULL_THRESHOLD = "task_increase_event_queue_full_threshold";
	static final String TASK_INCREASE_EVENT_QUEUE_IDLE_THRESHOLD = "task_increase_event_queue_idle_threshold";
	static final String TASK_INCREASE_EVENT_DELAY_THRESHOLD_MS = "task_increase_event_delay_threshold_ms";
	static final String TASK_INCREASE_MEMORY_THRESHOLD = "task_increase_memory_threshold";

	public static final int DEFAULT_POLLING_CDC_HEART_BEAT_TIME = 2;
	//	private final Logger logger = LogManager.getLogger(HazelcastSourcePdkDataNode.class);
	private final Logger logger = LogManager.getRootLogger();
	private static final int CDC_POLLING_MIN_INTERVAL_MS = 500;
	private static final int CDC_POLLING_MIN_BATCH_SIZE = 1000;
	private static final long BATCH_COUNT_LIMIT = 5000000;
	private static final int EQUAL_VALUE = 5;
	private boolean addLdpNewTables = false;
	private ShareCdcReader shareCdcReader;
	protected final SourceStateAspect sourceStateAspect;
	private List<String> conditionFields;
	private TapStreamReadConsumer<?, Object	> streamReadConsumer;
	private BatchAcceptor streamReadBatchAcceptor;

	private PDKMethodInvoker streamReadMethodInvoker;
	private SyncProgress.Type syncProgressType = SyncProgress.Type.NORMAL;
    private final ISkipErrorTable skipErrorTable;
    protected boolean needAdjustBatchSize;
	private final ReentrantLock eventsLock = new ReentrantLock(true);
	private final ReentrantLock streamReadCallbackLock = new ReentrantLock(true);

    private Consumer<List<TapEvent>> streamReadBatchSizeConsumer;

	public HazelcastSourcePdkDataNode(DataProcessorContext dataProcessorContext) {
		super(dataProcessorContext);
		sourceStateAspect = new SourceStateAspect().dataProcessorContext(dataProcessorContext);
        skipErrorTable = ISkipErrorTable.get(Optional.ofNullable(getNode()).map(Node::getTaskId).orElse(null));
	}

	@Override
	public void needAdjustBatchSize(boolean needAdjustBatchSize) {
		this.needAdjustBatchSize = needAdjustBatchSize;
	}

	protected void registerAdjustStageIfNeed() {
		if (!this.needAdjustBatchSize) {
			return;
		}
		final StreamReadOneByOneFunction function = Optional.ofNullable(getConnectorNode())
				.map(ConnectorNode::getConnectorFunctions)
				.map(ConnectorFunctions::getStreamReadOneByOneFunction)
				.orElse(null);
		if (!needAdjustBatchSize || null == function) {
			return;
		}
		Node<?> node = getNode();
		AdjustBatchSizeFactory.register(node.getTaskId(), this, this.sourceRunner);
		obsLogger.info("The node [{}] supports automatic adjustment of incremental batch times and the automatic adjustment of batch times switch has been turned on. After the current node enters incremental mode, batch times will be adjusted based on real-time data", node.getId());
	}

	@Override
	protected void doInit(@NotNull Context context) throws TapCodeException {
		try {
			super.doInit(context);
			registerAdjustStageIfNeed();
			checkPollingCDCIfNeed();
		} catch (Throwable e) {
			throw new TapCodeException(TaskProcessorExCode_11.UNKNOWN_ERROR, e);
		}
	}

	@Override
	protected void doInitWithDisableNode(@NotNull Context context) throws TapCodeException {
		super.doInitWithDisableNode(context);
		if (getNode().disabledNode() && isRunning()) {
			Map<String, Object> taskGlobalVariable = TaskGlobalVariable.INSTANCE.getTaskGlobalVariable(dataProcessorContext.getTaskDto().getId().toHexString());
			Object obj = taskGlobalVariable.get(TaskGlobalVariable.SOURCE_INITIAL_COUNTER_KEY);
			if (obj instanceof AtomicInteger) {
				((AtomicInteger) obj).decrementAndGet();
			}
			executeAspect(new SnapshotWriteEndAspect().dataProcessorContext(dataProcessorContext));
			AspectUtils.executeAspect(sourceStateAspect.state(SourceStateAspect.STATE_INITIAL_SYNC_COMPLETED));
		}
	}

	public Set<String> filterSubTableIfMasterExists() {
		TapTableMap<String, TapTable> tapTableMap = dataProcessorContext.getTapTableMap();
		if (Objects.isNull(syncSourcePartitionTableEnable) || Boolean.FALSE.equals(syncSourcePartitionTableEnable)) {
			//没有开关，不做过滤
			return tapTableMap.keySet();
		}
		Set<String> table = new HashSet<>();
		Set<String> keySet = tapTableMap.keySet();
		for (String tableId : keySet) {
			TapTable tapTable = tapTableMap.get(tableId);
			if (tapTable.checkIsSubPartitionTable()) {
				//开关开启，子表全过滤掉
				continue;
			}
			/*if (!syncSourcePartitionTableEnable && tapTable.checkIsMasterPartitionTable()) {
				//开关关闭，主表全过滤掉
				continue;
			}*/
			table.add(tableId);
		}

		Map<String, Boolean> batchOffset = BatchOffsetUtil.getAllTableBatchOffsetInfo(syncProgress);
		List<String> notOverTables = new ArrayList<>(); // 未完成同步的表，且模型不存在（分区子表）
		batchOffset.forEach((tableId, isOver) -> {
			if (table.contains(tableId)) return;
			if (!Boolean.TRUE.equals(isOver)) {
				if (keySet.contains(tableId))
					table.add(tableId);
				else
					notOverTables.add(tableId);
			}
		});
		if (!notOverTables.isEmpty()) {
			handleNewTables(notOverTables);
		}

		return table;
	}

	@Override
	public void startSourceRunner() {
		try {
			reportBatchSize(readBatchSize, 1000);
			TaskDto taskDto = dataProcessorContext.getTaskDto();
			TapTableMap<String, TapTable> tapTableMap = dataProcessorContext.getTapTableMap();
			CacheNode cacheNode = (CacheNode) taskDto.getDag().getNodes().stream().filter(node -> node instanceof CacheNode && node.getType().equals(TaskDto.SYNC_TYPE_MEM_CACHE))
					 .findFirst().orElse(null);
			final Set<String> tables = filterSubTableIfMasterExists();
			if(cacheNode != null && TaskDto.SYNC_TYPE_MEM_CACHE.equals(taskDto.getSyncType())
					&& cacheNode.getAutoCreateIndex()
					&& CollectionUtils.isNotEmpty(cacheNode.getNeedCreateIndex())){
				for (String tableId : tables) {
					TapTable tapTable = tapTableMap.get(tableId);
					AtomicBoolean succeed = new AtomicBoolean(false);
					if(checkBatchCount(tableId,tapTable)){
						createTargetIndex(cacheNode.getNeedCreateIndex(),succeed.get(),tableId,tapTable);
						Update update = new Update().set("dag.nodes.$.needCreateIndex",new ArrayList<>());
						clientMongoOperator.update(Query.query(Criteria.where("_id").is(taskDto.getId()).and("dag.nodes.id").is(cacheNode.getId())), update, ConnectorConstant.TASK_COLLECTION);
					}else{
						obsLogger.warn("The amount of data is too large and the index cannot be automatically created.");
					}
				}
			}
			try {
				if (need2InitialSync(syncProgress)) {
					if (this.sourceRunnerFirstTime.get()) {
						obsLogger.info("Starting batch read from {} tables", tables.size());
						doSnapshotWithControl(new ArrayList<>(tables),true);
					}
				}else if(isReFullRunTask()){
					doSnapshotWithControl(new ArrayList<>(tables),checkRebuildMergeTableCache(true));
				}

				if (!sourceRunnerFirstTime.get() && CollectionUtils.isNotEmpty(newTables)) {
					obsLogger.info("Starting batch read from {} new tables", newTables.size());
					doSnapshot(newTables);
				}

				addLdpNewTablesIfNeed(taskDto);
				obsLogger.info("Batch read completed.");
			} catch (Throwable e) {
				executeAspect(new SnapshotReadErrorAspect().dataProcessorContext(dataProcessorContext).error(e));
				throw e;
			} finally {
				if (isRunning()) {
					if(checkRebuildMergeTableCache(false)){
						SnapshotOrderController snapshotOrderController = SnapshotOrderService.getInstance().getController(dataProcessorContext.getTaskDto().getId().toHexString());
						if(null != snapshotOrderController) {
							snapshotOrderController.finish(getNode());
							snapshotOrderController.flush();
						}
						if(getNode() instanceof TableNode tableNode && tableNode.isReFullRun()){
							enqueue(new TapdataMergeTableCacheRebuildCompleteEvent(tableNode.getMergeTablePropertiesId(), tableNode.getMergeNodeId()));
						}
						enqueue(new TapdataCompleteSnapshotEvent());
						notifyThrottleSourceInitialSyncCompleted();
					}else if(need2InitialSync(syncProgress)){
						enqueue(new TapdataCompleteSnapshotEvent());
						notifyThrottleSourceInitialSyncCompleted();
					}
				}
				Optional.ofNullable(snapshotProgressManager).ifPresent(SnapshotProgressManager::close);
			}
			Snapshot2CDCAspect.execute(dataProcessorContext);
			if (need2CDC()) {
				waitAllSnapshotCompleteIfNeed();
				try {
					TapTableMap<String, TapTable> tableMap = processorBaseContext.getTapTableMap();
					executeAspect(new CDCReadBeginAspect().dataProcessorContext(dataProcessorContext));
					AspectUtils.executeAspect(sourceStateAspect.state(SourceStateAspect.STATE_CDC_START));
					if (!isPollingCDC(getNode())) {
						StreamReadBaseProxy.judgeTable(tableMap, obsLogger);
						if (tableMap.isEmpty()) {
							obsLogger.info("The table list is empty, skip the CDC stage");
							executeAspect(new CDCReadEndAspect().dataProcessorContext(dataProcessorContext));
							return;
						}
					}
					doCdc();
					executeAspect(new CDCReadEndAspect().dataProcessorContext(dataProcessorContext));
				} catch (Throwable e) {
					executeAspect(new CDCReadErrorAspect().dataProcessorContext(dataProcessorContext).error(e));
					throw e;
				} finally {
					AspectUtils.executeAspect(sourceStateAspect.state(SourceStateAspect.STATE_CDC_COMPLETED));
				}
			} else {
				TapdataTaskScheduler tapdataTaskScheduler = BeanUtil.getBean(TapdataTaskScheduler.class);
				if (null != tapdataTaskScheduler) {
					TaskClient<TaskDto> taskClient = tapdataTaskScheduler.getTaskClient(dataProcessorContext.getTaskDto().getId().toHexString());
					if (null != taskClient) {
						taskClient.terminalMode(TerminalMode.COMPLETE);
						obsLogger.info("Task run completed");
					}
				}
			}
		} catch (Throwable throwable) {
			errorHandle(throwable, throwable.getMessage());
		}
	}

	protected void addLdpNewTablesIfNeed(TaskDto taskDto) {
		if (CollectionUtils.isNotEmpty(taskDto.getLdpNewTables())) {
			if (newTables == null) {
				newTables = new CopyOnWriteArrayList<>();
			}
			addLdpNewTables = true;
			newTables.addAll(taskDto.getLdpNewTables());
			doSnapshot(newTables);
		}
	}

	protected void waitAllSnapshotCompleteIfNeed() {
		while (isRunning()) {
			boolean need2InitialSync = need2InitialSync(syncProgress);
			boolean checkRebuildMergeTableCache = checkRebuildMergeTableCache(false);
			if (hasMergeNode() && (need2InitialSync || checkRebuildMergeTableCache)) {
				Predicate<TaskDto> mergeWaitPredicate = taskDto -> {
					Map<String, Object> taskGlobalVariable = TaskGlobalVariable.INSTANCE.getTaskGlobalVariable(taskDto.getId().toHexString());
					AtomicInteger initialSync = new AtomicInteger(0);
					AtomicInteger mergeRebuildCache = null != taskGlobalVariable.get(TaskGlobalVariable.MERGE_REBUILD_CACHE) ? (AtomicInteger) taskGlobalVariable.get(TaskGlobalVariable.MERGE_REBUILD_CACHE) : new AtomicInteger(0);
					List<Node<?>> targetDataNodes = GraphUtil.successors(getNode(), n -> n instanceof TableNode || n instanceof DatabaseNode);
					if (CollectionUtils.isNotEmpty(targetDataNodes)) {
						for (Node<?> targetDataNode : targetDataNodes) {
							String key = String.join("_", TaskGlobalVariable.SOURCE_INITIAL_COUNTER_KEY, targetDataNode.getId());
							if( null != taskGlobalVariable.get(key)){
								initialSync.addAndGet(((AtomicInteger)taskGlobalVariable.get(key)).get());
							}
						}
					}
					if(need2InitialSync && checkRebuildMergeTableCache){
						return initialSync.get() > 0 || mergeRebuildCache.get() > 0;
					}else if(need2InitialSync){
						return initialSync.get() > 0;
					}else if(checkRebuildMergeTableCache){
						return mergeRebuildCache.get() > 0;
					}
					return false;
				};
				if (mergeWaitPredicate.test(dataProcessorContext.getTaskDto())) {
					try {
						TimeUnit.SECONDS.sleep(1L);
					} catch (InterruptedException ignored) {
					}
				} else {
					break;
				}
			} else {
				break;
			}
		}
	}

	protected void doSnapshotWithControl(List<String> tableList,boolean needRun) throws Throwable {
		Node<?> node = getNode();
		if (node instanceof TableNode && ((TableNode) node).isSourceAndTarget()) {
			doSnapshot(tableList);
			return;
		}
		SnapshotOrderController controller = SnapshotOrderService.getInstance().getController(dataProcessorContext.getTaskDto().getId().toHexString());
		if (null != controller) {
			CommonUtils.AnyError runner;
			if(needRun){
				runner= () -> doSnapshot(tableList);
			}else{
				runner= () -> {};
			}
			controller.runWithControl(getNode(), runner);
		}
	}

	protected void lockBySourceRunnerLock(){
		while (isRunning()) {
			try {
				if (sourceRunnerLock.tryLock(1L, TimeUnit.SECONDS)) {
					break;
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				break;
			}
		}
	}

	protected void unLockBySourceRunnerLock() {
		try {
			sourceRunnerLock.unlock();
		} catch (Exception e) {
			if (obsLogger.isDebugEnabled()) {
				obsLogger.debug("An error when sourceRunnerLock.unlock(), message: {}", e.getMessage(), e);
			}
		}
	}

	@SneakyThrows
	protected void doSnapshot(List<String> tableList) {
        initSkipErrorTable();
        DoSnapshotFunctions functions = checkFunctions(tableList);
		try {
			AtomicBoolean firstBatch = new AtomicBoolean(true);
			while (isRunning()) {
				for (String tableName : tableList) {
					TapTableMap<String, TapTable> tapTableMap = dataProcessorContext.getTapTableMap();
					TapTable tapTable = tapTableMap.get(tableName);
					String tableId = tapTable.getId();
					if (BatchOffsetUtil.batchIsOverOfTable(syncProgress, tableId)) {
						if(getNode() instanceof TableNode && ((TableNode) getNode()).isReFullRun()){
							obsLogger.info("Table {} has been completed batch read, but will be need to rebuild cache", tableId);
						}else{
							obsLogger.trace("Skip table [{}] in batch read, reason: last task, this table has been completed batch read",
									tableId);
							continue;
						}
					}
					firstBatch.set(true);
					try {
						executeAspect(new SnapshotReadTableBeginAspect().dataProcessorContext(dataProcessorContext).tableName(tableName));
						lockBySourceRunnerLock();
						if (!isRunning()) {
							break;
						}
						if (this.removeTables != null && this.removeTables.contains(tableName)) {
							obsLogger.info("Table {} is detected that it has been removed, the snapshot read will be skipped", tableName);
							this.removeTables.remove(tableName);
							continue;
						}
						obsLogger.info("Starting batch read from table: {}", tableId);

						doSnapshotInvoke(tableName, functions, tapTable, firstBatch, tableId);
					} catch (Throwable throwable) {
						handleThrowable(tableName, throwable);
					} finally {
						unLockBySourceRunnerLock();
					}
				}
				try {
					lockBySourceRunnerLock();
					if (CollectionUtils.isNotEmpty(newTables)) {
						tableList.clear();
						tableList.addAll(newTables);
						newTables.clear();
					} else {
						this.endSnapshotLoop.set(true);
						break;
					}
				} finally {
					unLockBySourceRunnerLock();
				}
			}
		} finally {
			AspectUtils.executeAspect(sourceStateAspect.state(SourceStateAspect.STATE_INITIAL_SYNC_COMPLETED));
		}
		executeAspect(new SnapshotReadEndAspect().dataProcessorContext(dataProcessorContext));
	}
	protected void handleThrowable(String tableName, Throwable throwable) throws Throwable {
		executeAspect(new SnapshotReadTableErrorAspect().dataProcessorContext(dataProcessorContext).tableName(tableName).error(throwable));

        SkipErrorTableException skipErrorTableException = skipErrorTable.getSkipErrorTableException(throwable);
        if (null != skipErrorTableException) {
            obsLogger.warn("Skipped table '{}' with write error, offset: {}"
                , skipErrorTableException.getTableName()
                , BatchOffsetUtil.getBatchOffsetOfTable(syncProgress, tableName)
            );
            TapdataCompleteTableSnapshotEvent tapdataCompleteTableSnapshotEvent = new TapdataCompleteTableSnapshotEvent(tableName);
            tapdataCompleteTableSnapshotEvent.setBatchOffset(snapshotBatchOffset(tableName));
            tapdataCompleteTableSnapshotEvent.setSyncStage(SyncStage.INITIAL_SYNC);
            enqueue(tapdataCompleteTableSnapshotEvent);
            return;
        }

		Throwable throwableWrapper = CommonUtils.matchThrowable(throwable, TapCodeException.class);
		if (!(throwableWrapper instanceof TapCodeException)) {
			throwableWrapper = new TapCodeException(TaskProcessorExCode_11.UNKNOWN_ERROR, throwable);
		}
		throw throwableWrapper;
	}

	@NotNull
	protected DoSnapshotFunctions checkFunctions(List<String> tableList) {
		executeAspect(new SnapshotReadBeginAspect()
				.dataProcessorContext(dataProcessorContext)
				.tables(tableList)
		);
		syncProgress.setSyncStage(SyncStage.INITIAL_SYNC.name());
		ConnectorNode connectorNode = getConnectorNode();
		ConnectorFunctions connectorFunctions = connectorNode.getConnectorFunctions();
		BatchCountFunction batchCountFunction = connectorFunctions.getBatchCountFunction();
		DatabaseTypeEnum.DatabaseType databaseType = dataProcessorContext.getDatabaseType();
		if (null == batchCountFunction) {
			setDefaultRowSizeMap();
			obsLogger.warn("PDK node does not support table batch count: {}", databaseType);
		}
		doTableNameSynchronously(batchCountFunction, tableList);
		BatchReadFunction batchReadFunction = connectorFunctions.getBatchReadFunction();
		QueryByAdvanceFilterFunction queryByAdvanceFilterFunction = connectorFunctions.getQueryByAdvanceFilterFunction();
		ExecuteCommandFunction executeCommandFunction = connectorFunctions.getExecuteCommandFunction();
		if (null == batchReadFunction) {
			throw new NodeException("PDK node does not support batch read: " + databaseType)
					.context(getProcessorBaseContext());
		}

		// MILESTONE-READ_SNAPSHOT-RUNNING
		if (sourceRunnerFirstTime.get() && !addLdpNewTables) {
			executeAspect(sourceStateAspect.state(SourceStateAspect.STATE_INITIAL_SYNC_START));
		}
		return new DoSnapshotFunctions(connectorNode, batchCountFunction, batchReadFunction, queryByAdvanceFilterFunction, executeCommandFunction);
	}

	protected void doSnapshotInvoke(String tableName, DoSnapshotFunctions functions, TapTable tapTable, AtomicBoolean firstBatch, String tableId) throws Exception {
        ConnectorNode connectorNode = functions.getConnectorNode();
        BatchCountFunction batchCountFunction = functions.getBatchCountFunction();
        BatchReadFunction batchReadFunction = functions.getBatchReadFunction();
        QueryByAdvanceFilterFunction queryByAdvanceFilterFunction = functions.getQueryByAdvanceFilterFunction();
        ExecuteCommandFunction executeCommandFunction = functions.getExecuteCommandFunction();
        Object tableOffset = BatchOffsetUtil.getBatchOffsetOfTable(syncProgress, tableId);

        PDKMethodInvoker pdkMethodInvoker = createPdkMethodInvoker();
        try {
            executeDataFuncAspect(
                BatchReadFuncAspect.class, () -> new BatchReadFuncAspect()
                    .eventBatchSize(readBatchSize)
                    .connectorContext(connectorNode.getConnectorContext())
                    .offsetState(tableOffset)
                    .dataProcessorContext(this.getDataProcessorContext())
                    .start()
                    .table(tapTable),
                batchReadFuncAspect -> PDKInvocationMonitor.invoke(
                    connectorNode,
                    PDKMethod.SOURCE_BATCH_READ,
                    pdkMethodInvoker.runnable(() -> {
                            try {
                                Object currentTableOffset = BatchOffsetUtil.getBatchOffsetOfTable(syncProgress, tableId);
                                BiConsumer<List<TapEvent>, Object> consumer = (events, offsetObject) -> {
                                    if (events != null && !events.isEmpty()) {
										CpuMemoryCollector.listening(getNode().getId(), events);
                                        if (skipErrorTable.isSkipped(tableName))
                                            throw new SkipErrorTableException(tableName);

                                        HandlerUtil.sampleMemoryToTapEvent(events);
                                        if (firstBatch.compareAndSet(true, false)) {
                                            TapdataAdjustMemoryEvent tapdataAdjustMemoryEvent = resizeEventQueueIfNeed(events);
                                            if (null != tapdataAdjustMemoryEvent) {
                                                enqueue(tapdataAdjustMemoryEvent);
                                            }
                                        }
                                        events = events.stream().map(event -> {
                                            if (null == event.getTime()) {
                                                throw new NodeException("Invalid TapEvent, `TapEvent.time` should be NonNUll").context(getProcessorBaseContext()).event(event);
                                            }
                                            return cdcDelayCalculation.filterAndCalcDelay(event, times -> AspectUtils.executeAspect(SourceCDCDelayAspect.class, () -> new SourceCDCDelayAspect().delay(times).dataProcessorContext(dataProcessorContext)));
                                        }).collect(Collectors.toList());

                                        if (batchReadFuncAspect != null)
                                            AspectUtils.accept(batchReadFuncAspect.state(BatchReadFuncAspect.STATE_READ_COMPLETE).getReadCompleteConsumers(), events);

                                        if (obsLogger.isDebugEnabled()) {
                                            obsLogger.debug("Batch read {} of events, {}", events.size(), LoggerUtils.sourceNodeMessage(connectorNode));
                                        }
                                        TaskThrottleRuntime throttleRuntime = resolveThrottleRuntime();
                                        if (throttleRuntime == null) {
                                            BatchOffsetUtil.updateBatchOffset(syncProgress, tableId, offsetObject, TableBatchReadStatus.RUNNING.name());

                                            flushPollingCDCOffset(events);

                                            setPartitionMasterTableId(tapTable, events);
                                            List<TapdataEvent> tapdataEvents = wrapTapdataEvent(events);

                                            if (batchReadFuncAspect != null)
                                                AspectUtils.accept(batchReadFuncAspect.state(BatchReadFuncAspect.STATE_PROCESS_COMPLETE).getProcessCompleteConsumers(), tapdataEvents);

                                            if (CollectionUtils.isNotEmpty(tapdataEvents)) {
                                                eventsLock.lock();
                                                try {
                                                    tapdataEvents.forEach(this::enqueue);
                                                } finally {
                                                    eventsLock.unlock();
                                                }
                                                if (batchReadFuncAspect != null)
                                                    AspectUtils.accept(batchReadFuncAspect.state(BatchReadFuncAspect.STATE_ENQUEUED).getEnqueuedConsumers(), tapdataEvents);
                                            }
                                        } else {
                                            flushPollingCDCOffset(events);
                                            setPartitionMasterTableId(tapTable, events);
                                            String sourceNodeId = getNode() != null ? getNode().getId() : "";
                                            TaskThrottleRuntime.AdmitOutcome admitOutcome = throttleRuntime.admitSourceBatch(
                                                    sourceNodeId,
                                                    resolveThrottleEndpointId(),
                                                    ThrottlePhase.FULL,
                                                    events,
                                                    HazelcastSourcePdkDataNode::throttleTableNormalizer,
                                                    () -> !isRunning(),
                                                    slice -> {
                                                        if (!isRunning()) {
                                                            throw new TaskThrottleRuntime.SliceDispatchCancelledException(
                                                                    "Source batch slice dispatch cancelled before enqueue");
                                                        }
                                                        if (slice.finalSlice()) {
                                                            BatchOffsetUtil.updateBatchOffset(syncProgress, tableId, offsetObject, TableBatchReadStatus.RUNNING.name());
                                                        }
                                                        List<TapdataEvent> tapdataEvents = wrapTapdataEvent(slice.events());
                                                        if (batchReadFuncAspect != null)
                                                            AspectUtils.accept(batchReadFuncAspect.state(BatchReadFuncAspect.STATE_PROCESS_COMPLETE).getProcessCompleteConsumers(), tapdataEvents);
                                                        if (CollectionUtils.isNotEmpty(tapdataEvents)) {
                                                            String leaseId = slice.lease() != null ? slice.lease().getLeaseId() : null;
                                                            eventsLock.lock();
                                                            try {
                                                                if (!isRunning()) {
                                                                    throw new TaskThrottleRuntime.SliceDispatchCancelledException(
                                                                            "Source batch slice dispatch cancelled before enqueue");
                                                                }
                                                                for (TapdataEvent ev : tapdataEvents) {
                                                                    TaskThrottleRuntime.attachLeaseInfo(ev, leaseId, slice.sourceNodeId(), slice.batchSeq());
                                                                    this.enqueue(ev);
                                                                }
                                                            } finally {
                                                                eventsLock.unlock();
                                                            }
                                                            if (batchReadFuncAspect != null)
                                                                AspectUtils.accept(batchReadFuncAspect.state(BatchReadFuncAspect.STATE_ENQUEUED).getEnqueuedConsumers(), tapdataEvents);
                                                        }
                                                    }
                                            );
                                            if (admitOutcome == TaskThrottleRuntime.AdmitOutcome.FENCED_OR_STOPPED && throttleRuntime.isFenced()) {
                                                if (pdkMethodInvoker != null) {
                                                    pdkMethodInvoker.cancelRetry();
                                                }
                                                TaskThrottleRuntime.ThrottleRunFencedException fencedEx =
                                                        throttleRuntime.buildFencedException("Source batch read");
                                                errorHandle(fencedEx, fencedEx.getMessage());
                                                throw fencedEx;
                                            }
                                        }
                                    }
                                };
                                Node<?> node = getNode();
                                if (node instanceof TableNode) {
                                    TableNode tableNode = (TableNode) dataProcessorContext.getNode();
                                    if (isTableFilter(tableNode) || isPollingCDC(tableNode)) {
                                        if (null == queryByAdvanceFilterFunction) {
                                            throw new NodeException("Node " + connectorNode + " does not support query by advance filter, cannot read with filter or polling cdc")
                                                    .context(getProcessorBaseContext());
                                        }
                                        TapAdvanceFilter tapAdvanceFilter = batchFilterRead();
                                        queryByAdvanceFilterFunction.query(connectorNode.getConnectorContext(), tapAdvanceFilter, tapTable, filterResults -> {
                                            List<TapEvent> tempList = new ArrayList<>();
                                            if (filterResults != null && CollectionUtils.isNotEmpty(filterResults.getResults())) {
                                                filterResults.getResults().forEach(filterResult -> tempList.add(TapSimplify.insertRecordEvent(filterResult, tableId)));
                                            }
                                            if (CollectionUtils.isNotEmpty(tempList)) {
                                                consumer.accept(tempList, null);
                                                tempList.clear();
                                            }
                                        });
                                    } else if (tableNode.isEnableCustomCommand() && executeCommandFunction != null) {
                                        Map<String, Object> customCommand = tableNode.getCustomCommand();
                                        customCommand.put("batchSize", readBatchSize);
                                        Map<String, Object> rawParams = (Map<String, Object>) customCommand.get("params");
                                        Map<String, Object> commandParams = rawParams == null ? new HashMap<>() : new HashMap<>(rawParams);
                                        commandParams.put("batchSize", readBatchSize);
                                        executeCommandFunction.execute(connectorNode.getConnectorContext(), TapExecuteCommand.create()
                                            .command((String) customCommand.get("command")).params(commandParams), executeResult -> {
                                            if (executeResult.getError() != null) {
                                                throw new NodeException("Execute error: " + executeResult.getError().getMessage(), executeResult.getError());
                                            }
                                            if (executeResult.getResult() == null) {
                                                obsLogger.trace("Execute result is null");
                                                return;
                                            }

                                            Object result = executeResult.getResult();
                                            handleCustomCommandResult(result, tableName, consumer);
                                        });
                                    } else {
                                        batchReadFunction.batchRead(connectorNode.getConnectorContext(), tapTable, currentTableOffset, readBatchSize, consumer);
                                    }
                                } else {
                                    batchReadFunction.batchRead(connectorNode.getConnectorContext(), tapTable, currentTableOffset, readBatchSize, consumer);
                                }
                            } catch (SkipErrorTableException e) {
                                logger.warn("skip error table '{}'", e.getTableName());
                            }
                        }
                    )
                ));
            if (getTerminatedMode() == null || getTerminatedMode() == TerminalMode.COMPLETE) {
                BatchOffsetUtil.updateBatchOffset(syncProgress, tableName, null, TableBatchReadStatus.OVER.name());
                obsLogger.info("Table {} has been completed batch read", tableName);
            }
        } finally {
            removePdkMethodInvoker(pdkMethodInvoker);
        }
        executeAspect(new SnapshotReadTableEndAspect().dataProcessorContext(dataProcessorContext).tableName(tableName));
        TapdataCompleteTableSnapshotEvent tapdataCompleteTableSnapshotEvent = new TapdataCompleteTableSnapshotEvent(tableName);
        tapdataCompleteTableSnapshotEvent.setBatchOffset(snapshotBatchOffset(tableName));
        tapdataCompleteTableSnapshotEvent.setSyncStage(SyncStage.INITIAL_SYNC);
        enqueue(tapdataCompleteTableSnapshotEvent);
    }

	protected TerminalMode getTerminatedMode() {
		TapdataTaskScheduler tapdataTaskScheduler = BeanUtil.getBean(TapdataTaskScheduler.class);
		if (null != tapdataTaskScheduler) {
			TaskClient<TaskDto> taskClient = tapdataTaskScheduler.getTaskClient(dataProcessorContext.getTaskDto().getId().toHexString());
			if (null != taskClient) {
				return taskClient.getTerminalMode();
			}
		}
		return null;
	}

	private void handleCustomCommandResult(Object result, String tableName, BiConsumer<List<TapEvent>, Object> consumer){
		if (result instanceof List) {
			List<Map<String, Object>> maps = (List<Map<String, Object>>) result;
			List<TapEvent> events = maps.stream().map(m -> TapSimplify.insertRecordEvent(m, tableName)).collect(Collectors.toList());
			consumer.accept(events, null);
		}else {
			obsLogger.trace("The execution result is:{}, because the result is not a list it will be ignored.",result);
		}
	}

	protected void createTargetIndex(List<String> updateConditionFields, boolean createUnique, String tableId, TapTable tapTable) {
		CreateIndexFunction createIndexFunction = getConnectorNode().getConnectorFunctions().getCreateIndexFunction();
		if (null == createIndexFunction) {
			return;
		}
		AtomicReference<TapCreateIndexEvent> indexEvent = new AtomicReference<>();
		try {
			List<TapIndex> tapIndices = new ArrayList<>();
			TapIndex tapIndex = new TapIndex().unique(createUnique);
			List<TapIndexField> tapIndexFields = new ArrayList<>();
			if (null == updateConditionFields) {
				obsLogger.warn("Table " + tableId + " index fields is null, will not create index automatically");
				return;
			}
			if (CollectionUtils.isNotEmpty(updateConditionFields)) {
				boolean usePkAsUpdateConditions = usePkAsUpdateConditions(updateConditionFields, tapTable.primaryKeys());
				if (usePkAsUpdateConditions) {
					return;
				}
				updateConditionFields.forEach(field -> {
					TapIndexField tapIndexField = new TapIndexField();
					tapIndexField.setName(field);
					tapIndexField.setFieldAsc(true);
					tapIndexFields.add(tapIndexField);
				});
				tapIndex.setIndexFields(tapIndexFields);
				tapIndices.add(tapIndex);
				indexEvent.set(createIndexEvent(tableId, tapIndices));

				executeDataFuncAspect(CreateIndexFuncAspect.class, () -> new CreateIndexFuncAspect()
						.table(tapTable)
						.connectorContext(getConnectorNode().getConnectorContext())
						.dataProcessorContext(dataProcessorContext)
						.createIndexEvent(indexEvent.get())
						.start(), createIndexFuncAspect -> PDKInvocationMonitor.invoke(getConnectorNode(),
						PDKMethod.TARGET_CREATE_INDEX,
						() -> createIndexFunction.createIndex(getConnectorNode().getConnectorContext(), tapTable, indexEvent.get()), TAG, buildErrorConsumer(tableId)));
				LoadSchemaRunner loadSchemaRunner = new LoadSchemaRunner(dataProcessorContext.getConnections(), clientMongoOperator, 1);
				loadSchemaRunner.run();
			}
		} catch (Throwable throwable) {
			obsLogger.warn("Automatic index creation failed, please create it manually.");
		}
	}

	private boolean checkBatchCount(String tableId, TapTable tapTable){
		AtomicLong atomicLong = new AtomicLong(0);
		BatchCountFunction batchCountFunction = getConnectorNode().getConnectorFunctions().getBatchCountFunction();
		if (null == batchCountFunction) {
			obsLogger.warn("PDK node does not support table batch count: " + dataProcessorContext.getDatabaseType());
			return false;
		}
		executeDataFuncAspect(TableCountFuncAspect.class, () -> new TableCountFuncAspect()
						.dataProcessorContext(this.getDataProcessorContext())
						.start(),
				tableCountFuncAspect -> {
					// Hold the invoker in a local so we can deregister it from
					// TASK_RETRY_CLEANUP_HOOKS after use; otherwise the static map
					// keeps capturing ConnectorNode -> MongoClient and leaks it.
					PDKMethodInvoker invoker = createPdkMethodInvoker();
					try {
						PDKInvocationMonitor.invoke(getConnectorNode(), PDKMethod.SOURCE_BATCH_COUNT,
								invoker.runnable(
										() -> {
											try {
												long count = batchCountFunction.count(getConnectorNode().getConnectorContext(), tapTable);
												atomicLong.set(count);
											} catch (Exception e) {
												throw new NodeException("Count " + tableId + " failed: " + e.getMessage(), e)
														.context(getProcessorBaseContext());
											}
										}
								)
						);
					} finally {
						removePdkMethodInvoker(invoker);
					}
				});
		return atomicLong.get() <= BATCH_COUNT_LIMIT;
	}

	private TapdataAdjustMemoryEvent resizeEventQueueIfNeed(List<TapEvent> events) {
		if (dataProcessorContext.getTaskDto().getDynamicAdjustMemoryUsage()) {
			int newSourceQueueCapacity;
			DynamicAdjustResult dynamicAdjustResult;
			try {
				dynamicAdjustResult = this.dynamicAdjustMemoryService.calcQueueSize(events, this.originalSourceQueueCapacity);
			} catch (Exception e) {
				throw new TapCodeException(DynamicAdjustMemoryExCode_25.UNKNOWN_ERROR, e);
			}
			DynamicAdjustResult.Mode mode = dynamicAdjustResult.getMode();
			if (mode.equals(DynamicAdjustResult.Mode.KEEP)) {
				return null;
			} else if (mode.equals(DynamicAdjustResult.Mode.INCREASE)) {
				newSourceQueueCapacity = originalSourceQueueCapacity;
			} else {
				newSourceQueueCapacity = new BigDecimal(this.originalSourceQueueCapacity)
						.divide(BigDecimal.valueOf(dynamicAdjustResult.getCoefficient()).multiply(new BigDecimal(SOURCE_QUEUE_FACTOR)),
								0, RoundingMode.HALF_UP).intValue();
				newSourceQueueCapacity = Math.max(newSourceQueueCapacity, MIN_QUEUE_SIZE);
			}
			if (newSourceQueueCapacity != this.sourceQueueCapacity) {
				while (isRunning()) {
					if (this.eventQueue.isEmpty()) {
						this.eventQueue = new DynamicLinkedBlockingQueue<TapdataEvent>(newSourceQueueCapacity).active(this::isRunning);
						obsLogger.trace("{}Source queue size adjusted, old size: {}, new size: {}", DynamicAdjustMemoryConstant.LOG_PREFIX, this.sourceQueueCapacity, newSourceQueueCapacity);
						this.sourceQueueCapacity = newSourceQueueCapacity;
						break;
					}
				}
				return new TapdataAdjustMemoryEvent(mode.getValue(), dynamicAdjustResult.getCoefficient());
			}
		}
		return null;
	}

	private static boolean isTableFilter(TableNode tableNode) {
		return tableNode.getIsFilter() && CollectionUtils.isNotEmpty(tableNode.getConditions());
	}

	protected void initPartitionMap() {
		if (!Boolean.TRUE.equals(syncSourcePartitionTableEnable)) {
			return;
		}
		Iterator<Entry<TapTable>> iterator = getConnectorNode().getConnectorContext().getTableMap().iterator();
		while (iterator.hasNext()) {
			Entry<TapTable> next = iterator.next();
			TapTable value = next.getValue();
			if (!value.checkIsMasterPartitionTable()) {
				continue;
			}
			TapPartition partitionInfo = value.getPartitionInfo();
			List<TapSubPartitionTableInfo> subPartitionTableInfo = partitionInfo.getSubPartitionTableInfo();
			Optional.ofNullable(subPartitionTableInfo).ifPresent(sub -> {
				for (TapSubPartitionTableInfo tapSubPartitionTableInfo : sub) {
					partitionTableSubMasterMap.put(tapSubPartitionTableInfo.getTableName(), value);
				}
			});
		}
	}

	@SneakyThrows
	protected void doCdc() {
		if (!isRunning()) {
			return;
		}
		AspectUtils.executeAspect(sourceStateAspect.state(SourceStateAspect.STATE_INITIAL_SYNC_COMPLETED));
		enterCDCStage();
		ConnectorNode connectorNode = getConnectorNode();
		if (connectorNode == null) {
			logger.warn("Failed to get source node");
			return;
		}
		// Prevent TASK_RETRY_CLEANUP_HOOKS leak: when doCdc() is re-entered
		// (e.g. via restartPdkConnector -> initAndStartSourceRunner -> startSourceRunner -> doCdc),
		// the previous streamReadMethodInvoker stays registered in the static hook map and keeps
		// its captured ConnectorNode -> MongodbConnector -> MongoClient chain alive forever.
		// Always deregister the old one before overwriting the field.
		if (streamReadMethodInvoker != null) {
			removePdkMethodInvoker(streamReadMethodInvoker);
		}
		streamReadMethodInvoker = createPdkMethodInvoker();
		streamReadConsumer = generateStreamReadConsumer(connectorNode, streamReadMethodInvoker);

		TaskDto taskDto = dataProcessorContext.getTaskDto();
		Node<?> node = dataProcessorContext.getNode();

		//增量需要把子表加进去，并维护 子表id《-》主表TapTable 的关系
		initPartitionMap();

		if (isPollingCDC(node)) {
			doPollingCDC();
		} else {
			if (node.isLogCollectorNode()) {
				// Mining tasks force traditional increments
				doNormalCDC();
			} else {
				if (taskDto.getShareCdcEnable()) {
					try {
						// Try to start with share cdc
						doShareCdc();
					} catch (ShareCdcUnsupportedException e) {
						tryNormalCdcIfNeed(e, taskDto);
					} catch (Exception e) {
						Throwable shareCdcUnsupportedException = CommonUtils.matchThrowable(e, ShareCdcUnsupportedException.class);
						if (shareCdcUnsupportedException instanceof ShareCdcUnsupportedException iShareCdcUnsupportedException) {
							tryNormalCdcIfNeed(iShareCdcUnsupportedException, taskDto);
							return;
						}
						Throwable throwable = CommonUtils.matchThrowable(e, TapCodeException.class);
						if (null != throwable) {
							throw throwable;
						} else {
							throw new TapCodeException(ShareCdcReaderExCode_13.UNKNOWN_ERROR, e);
						}
					}
				} else {
					doNormalCDC();
				}
			}
		}
	}

	protected void tryNormalCdcIfNeed(ShareCdcUnsupportedException e, TaskDto taskDto) {
		if (e.isContinueWithNormalCdc() && null != taskDto.getEnforceShareCdc() && !taskDto.getEnforceShareCdc()) {
			// If share cdc is unavailable, and continue with normal cdc is true
			obsLogger.trace("Share cdc unusable, will use normal cdc mode, reason: " + e.getMessage());
			try {
				initStreamOffsetInitialAndCDC(syncProgress.getOffsetStartTime());
				doNormalCDC();
			} catch (Exception ex) {
				throw new TapCodeException(TaskProcessorExCode_11.UNKNOWN_ERROR, ex);
			}
		} else {
			throw new TapCodeException(ShareCdcReaderExCode_13.UNKNOWN_ERROR, e);
		}
	}

	protected void enterCDCStage() {
		this.endSnapshotLoop.set(true);
		if (null == syncProgress.getStreamOffsetObj()) {
			throw new NodeException("Starting stream read failed, errors: start point offset is null").context(getProcessorBaseContext());
		} else {
			TapdataStartingCdcEvent tapdataStartCdcEvent = new TapdataStartingCdcEvent();
			tapdataStartCdcEvent.setSyncStage(SyncStage.CDC);
			tapdataStartCdcEvent.setStreamOffset(syncProgress.getStreamOffsetObj());
			enqueue(tapdataStartCdcEvent);
		}
		// MILESTONE-READ_CDC_EVENT-RUNNING
		TaskMilestoneFuncAspect.execute(dataProcessorContext, MilestoneStage.READ_CDC_EVENT, MilestoneStatus.RUNNING);
		syncProgress.setSyncStage(SyncStage.CDC.name());
	}

	protected void reportStreamReadBatchSize() {
		reportBatchSize(getIncreaseReadSize(), streamReadBatchAcceptor.getDelayMs());
	}

	@SneakyThrows
	protected void doNormalCDC() {
		if (!isRunning()) {
			return;
		}
		syncProgressType = SyncProgress.Type.NORMAL;
		TapTableMap<String, TapTable> tapTableMap = dataProcessorContext.getTapTableMap();
		ConnectorNode connectorNode = getConnectorNode();
		if (connectorNode == null) {
			logger.warn("Failed to get source node");
			return;
		}

		// If 'LogCollectorNode' is merge connection mode then 'connectionConfigWithTables' not null use 'StreamReadMultiConnectionFunction'
		List<ConnectionConfigWithTables> connectionConfigWithTables = ShareCdcUtil.connectionConfigWithTables(getNode(), ids -> {
			Query connectionQuery = new Query(where("_id").in(ids));
			connectionQuery.fields().include("config").include("pdkHash");
			return clientMongoOperator.find(connectionQuery, ConnectorConstant.CONNECTION_COLLECTION, Connections.class);
		});
		List<String> tables = new ArrayList<>();
		CommonUtils.AnyError anyError = null;
		AtomicReference<String> streamReadFunctionName = new AtomicReference<>("");
		if (streamReadConsumer instanceof StreamReadConsumer consumer) {
			anyError = doBatchCDC(connectorNode, connectionConfigWithTables, tapTableMap, tables, consumer, streamReadFunctionName);
		} else if (streamReadConsumer instanceof StreamReadOneByOneConsumer consumer) {
			if (this.needAdjustBatchSize) {
				setIncreaseReadSizeCompareDefault();
				obsLogger.info("Stream read batch size will be adjusted automatically, start from: " + getIncreaseReadSize());
			}
			anyError = doOneByOneCDC(connectorNode, connectionConfigWithTables, tapTableMap, tables, consumer, streamReadFunctionName);
		} else {
			logger.error("Unknown stream read consumer");
			return;
		}
		reportStreamReadBatchSize();

		if (null != anyError) {
			obsLogger.trace("Starting stream read, table list: " + tables + ", offset: " + JSONUtil.obj2Json(syncProgress.getStreamOffsetObj()));
			obsLogger.info("Node {} Starting incremental sync using database log parser", getNode().getName());


			CommonUtils.AnyError finalAnyError = anyError;
			CommonUtils.AnyError restartAwareAnyError = () -> {
				try {
					finalAnyError.run();
				} catch (Throwable throwable) {
					if (throwable instanceof Error) {
						throw throwable;
					}
					if (isSourceRunnerRestarting() || !isRunning()) {
						logger.info("Source stream read stopped because source runner is restarting or stopping, associateId: {}, message: {}",
								associateId, throwable.getMessage());
						return;
					}
					throw throwable;
				}
			};
			String finalStreamReadFunctionName = streamReadFunctionName.get();
			executeDataFuncAspect(StreamReadFuncAspect.class, () -> new StreamReadFuncAspect()
							.connectorContext(connectorNode.getConnectorContext())
							.dataProcessorContext(getDataProcessorContext())
							.streamReadFunction(finalStreamReadFunctionName)
							.tables(tables)
							.eventBatchSize(getIncreaseReadSize())
							.offsetState(syncProgress.getStreamOffsetObj())
							.start(),
					streamReadFuncAspect -> {
						this.streamReadFuncAspect = streamReadFuncAspect;
						PDKInvocationMonitor.invoke(connectorNode, PDKMethod.SOURCE_STREAM_READ, streamReadMethodInvoker.runnable(restartAwareAnyError));
					});
		} else {
			throw new NodeException("PDK node does not support stream read: " + dataProcessorContext.getDatabaseType()).context(getProcessorBaseContext());
		}
	}

	protected void setIncreaseReadSizeCompareDefault(){
		int size = getIncreaseReadSize();
		if (size < DEFAULT_ADJUST_INCREASE_BATCH_SIZE) {
			this.setIncreaseReadSize(DEFAULT_ADJUST_INCREASE_BATCH_SIZE);
		}
	}


	CommonUtils.AnyError doBatchCDC(ConnectorNode connectorNode, List<ConnectionConfigWithTables> connectionConfigWithTables, TapTableMap<String, TapTable> tapTableMap, List<String> tables, StreamReadConsumer consumer, AtomicReference<String> streamReadFunctionName) {
		StreamReadMultiConnectionFunction streamReadMultiConnectionFunction = Optional.ofNullable(connectionConfigWithTables).map(configWithTables -> {
			// first config add heartbeat table to list
			Optional.of(cdcDelayCalculation.addHeartbeatTable(configWithTables.get(0).getTables())).ifPresent(joinHeartbeat -> executeAspect(SourceJoinHeartbeatAspect.class, () -> new SourceJoinHeartbeatAspect().dataProcessorContext(dataProcessorContext).joinHeartbeat(joinHeartbeat)));
			return connectorNode.getConnectorFunctions().getStreamReadMultiConnectionFunction();
		}).orElse(null);

		CommonUtils.AnyError anyError = null;
		if (null != streamReadMultiConnectionFunction) {
			doBeforeReadMulti(connectionConfigWithTables, tables);
			streamReadFunctionName.set(FunctionProxy.functionName(streamReadMultiConnectionFunction));
			anyError = () -> {
				streamReadMultiConnectionFunction.streamRead(connectorNode.getConnectorContext(), connectionConfigWithTables,
						syncProgress.getStreamOffsetObj(), getIncreaseReadSize(), consumer);
			};
		} else {
			anyError = doRowDataCallbackIfNeed(connectorNode, tables, tapTableMap, streamReadFunctionName, consumer);
			StreamReadFunction streamReadFunction = connectorNode.getConnectorFunctions().getStreamReadFunction();
			if (null == anyError && null != streamReadFunction) {
				streamReadFunctionName.set(FunctionProxy.functionName(streamReadFunction));
				tables.addAll(tapTableMap.keySet());
				excludeRemoveTable(tables);
				Optional.of(cdcDelayCalculation.addHeartbeatTable(tables)).ifPresent(joinHeartbeat -> executeAspect(SourceJoinHeartbeatAspect.class, () -> new SourceJoinHeartbeatAspect().dataProcessorContext(dataProcessorContext).joinHeartbeat(joinHeartbeat)));
				anyError = () -> {
					streamReadFunction.streamRead(connectorNode.getConnectorContext(), tables,
							syncProgress.getStreamOffsetObj(), getIncreaseReadSize(), consumer);
				};
			}
		}

		return anyError;
	}

	void doBeforeReadMulti(List<ConnectionConfigWithTables> connectionConfigWithTables, List<String> tables) {
		Set<String> tableSet = new HashSet<>();
		for (ConnectionConfigWithTables withTables : connectionConfigWithTables) {
			for (String tableName : withTables.getTables()) {
				tableSet.add(ShareCdcUtil.joinNamespaces(Arrays.asList(
						withTables.getConnectionConfig().getString("schema"), tableName
				)));
			}
		}
		tables.addAll(tableSet);
		excludeRemoveTable(tables);
	}

	CommonUtils.AnyError doRowDataCallbackIfNeed(ConnectorNode connectorNode, List<String> tables, TapTableMap<String, TapTable> tapTableMap, AtomicReference<String> streamReadFunctionName, TapStreamReadConsumer<?, ?> consumer) {
		RawDataCallbackFilterFunction rawDataCallbackFilterFunction = connectorNode.getConnectorFunctions().getRawDataCallbackFilterFunction();
		RawDataCallbackFilterFunctionV2 rawDataCallbackFilterFunctionV2 = connectorNode.getConnectorFunctions().getRawDataCallbackFilterFunctionV2();
		if (null != rawDataCallbackFilterFunction || null != rawDataCallbackFilterFunctionV2) {
			if (null != rawDataCallbackFilterFunctionV2) {
				streamReadFunctionName.set(rawDataCallbackFilterFunctionV2.getClass().getSimpleName());
			} else {
				streamReadFunctionName.set(rawDataCallbackFilterFunction.getClass().getSimpleName());
			}
			tables.addAll(tapTableMap.keySet());
			excludeRemoveTable(tables);
			Optional.of(cdcDelayCalculation.addHeartbeatTable(tables)).ifPresent(joinHeartbeat -> executeAspect(SourceJoinHeartbeatAspect.class, () -> new SourceJoinHeartbeatAspect().dataProcessorContext(dataProcessorContext).joinHeartbeat(joinHeartbeat)));
			return () -> {
				if (null != streamReadFuncAspect) {
					executeAspect(streamReadFuncAspect.state(StreamReadFuncAspect.STATE_CALLBACK_RAW_DATA).streamReadConsumer(consumer));
					while (isRunning()) {
						if (!streamReadFuncAspect.waitRawData()) {
							break;
						}
					}
					if (streamReadFuncAspect.getErrorDuringWait() != null) {
						throw streamReadFuncAspect.getErrorDuringWait();
					}
				}
			};
		}
		return null;
	}

	CommonUtils.AnyError doOneByOneCDC(ConnectorNode connectorNode, List<ConnectionConfigWithTables> connectionConfigWithTables, TapTableMap<String, TapTable> tapTableMap, List<String> tables, StreamReadOneByOneConsumer consumer, AtomicReference<String> streamReadFunctionName) {
		StreamReadMultiConnectionOneByOneFunction streamReadMultiConnectionFunction = Optional.ofNullable(connectionConfigWithTables).map(configWithTables -> {
			// first config add heartbeat table to list
			Optional.of(cdcDelayCalculation.addHeartbeatTable(configWithTables.get(0).getTables())).ifPresent(joinHeartbeat -> executeAspect(SourceJoinHeartbeatAspect.class, () -> new SourceJoinHeartbeatAspect().dataProcessorContext(dataProcessorContext).joinHeartbeat(joinHeartbeat)));
			return connectorNode.getConnectorFunctions().getStreamReadMultiConnectionOneByOneFunction();
		}).orElse(null);

		CommonUtils.AnyError anyError = null;
		if (null != streamReadMultiConnectionFunction) {
			doBeforeReadMulti(connectionConfigWithTables, tables);
			streamReadFunctionName.set(FunctionProxy.functionName(streamReadMultiConnectionFunction));
			anyError = () -> {
				streamReadMultiConnectionFunction.streamRead(connectorNode.getConnectorContext(), connectionConfigWithTables,
						syncProgress.getStreamOffsetObj(), consumer);
			};
		} else {
			anyError = doRowDataCallbackIfNeed(connectorNode, tables, tapTableMap, streamReadFunctionName, consumer);
			StreamReadOneByOneFunction streamReadFunction = connectorNode.getConnectorFunctions().getStreamReadOneByOneFunction();
			if (null == anyError && null != streamReadFunction) {
				streamReadFunctionName.set(FunctionProxy.functionName(streamReadFunction));
				tables.addAll(tapTableMap.keySet());
				excludeRemoveTable(tables);
				Optional.of(cdcDelayCalculation.addHeartbeatTable(tables)).ifPresent(joinHeartbeat -> executeAspect(SourceJoinHeartbeatAspect.class, () -> new SourceJoinHeartbeatAspect().dataProcessorContext(dataProcessorContext).joinHeartbeat(joinHeartbeat)));
				anyError = () -> {
					streamReadFunction.streamRead(connectorNode.getConnectorContext(), tables,
							syncProgress.getStreamOffsetObj(), consumer);
				};
			}
		}
		return anyError;
	}

	private boolean runWithLockWhileRunning(ReentrantLock lock, Runnable action) {
		boolean locked = false;
		try {
			while (isRunning()) {
				try {
					if (lock.tryLock(1L, TimeUnit.SECONDS)) {
						locked = true;
						break;
					}
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					return false;
				}
			}
			if (!locked || !isRunning()) {
				return false;
			}
			action.run();
			return true;
		} finally {
			if (locked) {
				try {
					lock.unlock();
				} catch (Exception ignored) {
				}
			}
		}
	}

	protected TapStreamReadConsumer<?, Object> generateStreamReadConsumer(ConnectorNode connectorNode, PDKMethodInvoker pdkMethodInvoker) {
		StreamReadConsumer consumer = StreamReadConsumer.create((events, offsetObj) -> {
			TaskThrottleRuntime throttleRuntime = resolveThrottleRuntime();
			if (throttleRuntime == null) {
				try {
					while (isRunning()) {
						try {
							if (sourceRunnerLock.tryLock(1L, TimeUnit.SECONDS)) {
								break;
							}
						} catch (InterruptedException e) {
							break;
						}
					}
					if (events != null && !events.isEmpty()) {
						CpuMemoryCollector.listening(getNode().getId(), events);
						List<TapEvent> finalEvents = events;
						Optional.ofNullable(this.streamReadBatchSizeConsumer).ifPresent(e -> e.accept(finalEvents));
						HandlerUtil.sampleMemoryToTapEvent(events);
						events = events.stream().map(event -> {
							if (null == event.getTime()) {
								throw new NodeException("Invalid TapEvent, `TapEvent.time` should be NonNUll").context(getProcessorBaseContext()).event(event);
							}
							return cdcDelayCalculation.filterAndCalcDelay(event, times -> AspectUtils.executeAspect(SourceCDCDelayAspect.class, () -> new SourceCDCDelayAspect().delay(times).dataProcessorContext(dataProcessorContext)));
						}).collect(Collectors.toList());

						if (streamReadFuncAspect != null) {
							AspectUtils.accept(streamReadFuncAspect.state(StreamReadFuncAspect.STATE_STREAMING_READ_COMPLETED).getStreamingReadCompleteConsumers(), events);
						}
						setPartitionMasterTableId(events);
						List<TapdataEvent> tapdataEvents = wrapTapdataEvent(events, SyncStage.CDC, offsetObj);
						if (logger.isDebugEnabled()) {
							logger.debug("Stream read {} of events, {}", events.size(), LoggerUtils.sourceNodeMessage(getConnectorNode()));
						}

						if (streamReadFuncAspect != null)
							AspectUtils.accept(streamReadFuncAspect.state(StreamReadFuncAspect.STATE_STREAMING_PROCESS_COMPLETED).getStreamingProcessCompleteConsumers(), tapdataEvents);

						if (CollectionUtils.isNotEmpty(tapdataEvents)) {
							tapdataEvents.forEach(this::enqueue);
							syncProgress.setStreamOffsetObj(offsetObj);
							if (streamReadFuncAspect != null)
								AspectUtils.accept(streamReadFuncAspect.state(StreamReadFuncAspect.STATE_STREAMING_ENQUEUED).getStreamingEnqueuedConsumers(), tapdataEvents);
							PDKInvocationMonitor.invokerRetrySetter(pdkMethodInvoker);
						}
					}
				} catch (Throwable throwable) {
					errorHandle(throwable, "Error processing incremental data, error: " + throwable.getMessage());
				} finally {
					try {
						sourceRunnerLock.unlock();
					} catch (Exception ignored) {
					}
				}
				return;
			}

			// Throttled/metered path: serialize concurrent streamRead callbacks per source node without holding sourceRunnerLock
			// during rate/capacity waits, and commit streamOffsetObj atomically in the final slice's sourceRunnerLock section.
			final List<TapEvent> incomingEvents = events;
			try {
				runWithLockWhileRunning(streamReadCallbackLock, () -> {
					AtomicReference<List<TapEvent>> preparedEventsRef = new AtomicReference<>();
					runWithLockWhileRunning(sourceRunnerLock, () -> {
						if (incomingEvents != null && !incomingEvents.isEmpty()) {
							CpuMemoryCollector.listening(getNode().getId(), incomingEvents);
							Optional.ofNullable(this.streamReadBatchSizeConsumer).ifPresent(e -> e.accept(incomingEvents));
							HandlerUtil.sampleMemoryToTapEvent(incomingEvents);
							List<TapEvent> prepared = incomingEvents.stream().map(event -> {
								if (null == event.getTime()) {
									throw new NodeException("Invalid TapEvent, `TapEvent.time` should be NonNUll").context(getProcessorBaseContext()).event(event);
								}
								return cdcDelayCalculation.filterAndCalcDelay(event, times -> AspectUtils.executeAspect(SourceCDCDelayAspect.class, () -> new SourceCDCDelayAspect().delay(times).dataProcessorContext(dataProcessorContext)));
							}).collect(Collectors.toList());

							if (streamReadFuncAspect != null) {
								AspectUtils.accept(streamReadFuncAspect.state(StreamReadFuncAspect.STATE_STREAMING_READ_COMPLETED).getStreamingReadCompleteConsumers(), prepared);
							}
							setPartitionMasterTableId(prepared);
							preparedEventsRef.set(prepared);
						}
					});

					List<TapEvent> preparedEvents = preparedEventsRef.get();
					if (preparedEvents != null && !preparedEvents.isEmpty()) {
						String sourceNodeId = getNode() != null ? getNode().getId() : "";
						AtomicBoolean anyEnqueued = new AtomicBoolean(false);
						TaskThrottleRuntime.AdmitOutcome admitOutcome = throttleRuntime.admitSourceBatch(
								sourceNodeId,
								resolveThrottleEndpointId(),
								ThrottlePhase.CDC,
								preparedEvents,
								HazelcastSourcePdkDataNode::throttleTableNormalizer,
								() -> !isRunning(),
								slice -> {
									boolean dispatched = runWithLockWhileRunning(sourceRunnerLock, () -> {
										Object sliceOffset = slice.finalSlice() ? offsetObj : null;
										List<TapdataEvent> tapdataEvents = wrapTapdataEvent(slice.events(), SyncStage.CDC, sliceOffset);
										if (logger.isDebugEnabled()) {
											logger.debug("Stream read {} of events, {}", slice.events().size(), LoggerUtils.sourceNodeMessage(getConnectorNode()));
										}
										if (streamReadFuncAspect != null)
											AspectUtils.accept(streamReadFuncAspect.state(StreamReadFuncAspect.STATE_STREAMING_PROCESS_COMPLETED).getStreamingProcessCompleteConsumers(), tapdataEvents);
										if (CollectionUtils.isNotEmpty(tapdataEvents)) {
											String leaseId = slice.lease() != null ? slice.lease().getLeaseId() : null;
											for (TapdataEvent ev : tapdataEvents) {
												TaskThrottleRuntime.attachLeaseInfo(ev, leaseId, slice.sourceNodeId(), slice.batchSeq());
												this.enqueue(ev);
											}
											anyEnqueued.set(true);
										}
										if (slice.finalSlice() && anyEnqueued.get()) {
											syncProgress.setStreamOffsetObj(offsetObj);
										}
										if (CollectionUtils.isNotEmpty(tapdataEvents) && streamReadFuncAspect != null) {
											AspectUtils.accept(streamReadFuncAspect.state(StreamReadFuncAspect.STATE_STREAMING_ENQUEUED).getStreamingEnqueuedConsumers(), tapdataEvents);
										}
										if (slice.finalSlice() && anyEnqueued.get()) {
											PDKInvocationMonitor.invokerRetrySetter(pdkMethodInvoker);
										}
									});
									if (!dispatched) {
										throw new TaskThrottleRuntime.SliceDispatchCancelledException(
												"Source CDC slice dispatch cancelled before enqueue");
									}
								}
						);
						if (admitOutcome == TaskThrottleRuntime.AdmitOutcome.FENCED_OR_STOPPED && throttleRuntime.isFenced()) {
							if (pdkMethodInvoker != null) {
								pdkMethodInvoker.cancelRetry();
							}
							throw throttleRuntime.buildFencedException("Source CDC read");
						}
					}
				});
			} catch (Throwable throwable) {
				errorHandle(throwable, "Error processing incremental data, error: " + throwable.getMessage());
			}
		}).stateListener((oldState, newState) -> {
			if (null != newState && StreamReadConsumer.STATE_STREAM_READ_STARTED == newState) {
				executeAspect(new CDCReadStartedAspect().dataProcessorContext(dataProcessorContext));
				// MILESTONE-READ_CDC_EVENT-FINISH
				if (streamReadFuncAspect != null)
					executeAspect(streamReadFuncAspect.state(StreamReadFuncAspect.STATE_STREAM_STARTED).streamStartedTime(System.currentTimeMillis()));
				sendCdcStartedEvent();
				PDKInvocationMonitor.invokerRetrySetter(pdkMethodInvoker);
				// Async stream-read retries never set doRetry=true, so invokerRetrySetter
				// above skips clearing. Drive the clear explicitly when a retry is in flight.
				clearRetryLabelIfRetrying(pdkMethodInvoker);
				obsLogger.trace("Connector {} incremental start succeed, tables: {}, data change syncing", connectorNode.getTapNodeInfo().getTapNodeSpecification().getName(), streamReadFuncAspect != null ? streamReadFuncAspect.getTables() : null);
			}
		});
		final StreamReadOneByOneFunction function = Optional.ofNullable(connectorNode.getConnectorFunctions())
				.map(ConnectorFunctions::getStreamReadOneByOneFunction)
				.orElse(null);
		Supplier<Long> batchSizeTimeoutMSGetter = () -> Math.min(Math.max(50L, this.getIncreaseReadSize() / 10L), 5000L);
		streamReadBatchAcceptor = new BatchAcceptor(this::getIncreaseReadSize, batchSizeTimeoutMSGetter, e -> isRunning(), consumer, obsLogger);
		if (!needAdjustBatchSize || null == function) {
			return consumer;
		}
		streamReadBatchAcceptor.startMonitor(sourceRunner);
		return StreamReadOneByOneConsumer.create((e, o) -> streamReadBatchAcceptor.accept(e, o), this::getIncreaseReadSize, batchSizeTimeoutMSGetter)
				.batchConsumer((es, o) -> streamReadBatchAcceptor.accept(es, o));
	}

	private void handleSyncProgressType(List<TapdataEvent> tapdataEvents) {
		for (TapdataEvent tapdataEvent : tapdataEvents) {
			if (sourceMode == SourceMode.NORMAL) {
				tapdataEvent.setType(syncProgressType);
			} else if (sourceMode == SourceMode.LOG_COLLECTOR) {
				tapdataEvent.setType(SyncProgress.Type.LOG_COLLECTOR);
			}
		}
	}

	private void clearRetryLabelIfRetrying(PDKMethodInvoker pdkMethodInvoker) {
		if (null == pdkMethodInvoker) return;
		RetryLifeCycle lifeCycle = pdkMethodInvoker.getRetryLifeCycle();
		if (!(lifeCycle instanceof TaskRetryLifeCycle)) return;
		if (!((TaskRetryLifeCycle) lifeCycle).isRetrying()) return;
		lifeCycle.success();
		Optional.ofNullable(pdkMethodInvoker.getClearFunctionRetry()).ifPresent(Runnable::run);
		Optional.ofNullable(pdkMethodInvoker.getResetRetry()).ifPresent(Runnable::run);
	}

	protected void sendCdcStartedEvent() {
		TapdataStartedCdcEvent tapdataStartedCdcEvent = TapdataStartedCdcEvent.create();
		tapdataStartedCdcEvent.setCdcStartTime(System.currentTimeMillis());
		tapdataStartedCdcEvent.setSyncStage(SyncStage.CDC);
		Node<?> node = getNode();
		tapdataStartedCdcEvent.setSourceNodeId(node.getId());
		tapdataStartedCdcEvent.setSourceNodeAssociateId(associateId);
		if (node.isLogCollectorNode()) {
			List<Connections> connections = ShareCdcUtil.getConnectionIds(getNode(), ids -> {
				Query connectionQuery = new Query(where("_id").in(ids));
				connectionQuery.fields().include("config").include("pdkHash");
				return clientMongoOperator.find(connectionQuery, ConnectorConstant.CONNECTION_COLLECTION, Connections.class);
			});
			if (CollectionUtils.isNotEmpty(connections)) {
				connections.forEach(connection -> {
					LogCollectorNode logCollectorNode = (LogCollectorNode) node;
					List<String> logNameSpaces = logCollectorNode.getLogCollectorConnConfigs().get(connection.getId()).getNamespace();
					logNameSpaces.forEach(logNameSpace -> {
						connection.getNamespace().forEach(nameSpace -> {
							if (logNameSpace.equals(nameSpace)) {
								TapdataStartedCdcEvent startedCdcEvent = TapdataStartedCdcEvent.create();
								startedCdcEvent.setCdcStartTime(System.currentTimeMillis());
								startedCdcEvent.setSyncStage(SyncStage.CDC);
								startedCdcEvent.setSourceNodeId(node.getId());
								startedCdcEvent.setSourceNodeAssociateId(associateId);
								startedCdcEvent.setType(SyncProgress.Type.LOG_COLLECTOR);
								startedCdcEvent.addInfo(TapdataEvent.CONNECTION_ID_INFO_KEY, connection.getId());
								startedCdcEvent.addInfo(TapdataEvent.TABLE_NAMES_INFO_KEY, logCollectorNode.getLogCollectorConnConfigs().get(connection.getId()).getTableNames());
								enqueue(startedCdcEvent);
							}
						});
					});

				});
			} else {
				LogCollectorNode logCollectorNode = (LogCollectorNode) node;
				tapdataStartedCdcEvent.setType(SyncProgress.Type.LOG_COLLECTOR);
				tapdataStartedCdcEvent.addInfo(TapdataEvent.CONNECTION_ID_INFO_KEY, dataProcessorContext.getConnections().getId());
				tapdataStartedCdcEvent.addInfo(TapdataEvent.TABLE_NAMES_INFO_KEY, logCollectorNode.getTableNames());
				enqueue(tapdataStartedCdcEvent);
			}
		} else {
			enqueue(tapdataStartedCdcEvent);
		}
	}

	protected void doShareCdc() throws Exception {
		if (!isRunning()) {
			return;
		}
		Optional.of(cdcDelayCalculation.addHeartbeatTable(new ArrayList<>(dataProcessorContext.getTapTableMap().keySet())))
				.ifPresent(joinHeartbeat -> executeAspect(SourceJoinHeartbeatAspect.class, () -> new SourceJoinHeartbeatAspect().dataProcessorContext(dataProcessorContext).joinHeartbeat(joinHeartbeat)));
		TapTableMap<String, TapTable> tapTableMap = dataProcessorContext.getTapTableMap();
		List<String> tables = new ArrayList<>(tapTableMap.keySet());
		excludeRemoveTable(tables);
		ShareCdcTaskContext shareCdcTaskContext = createShareCDCTaskContext(tables);
		try {
			ensureShareCdcTablesReady(tables);
		} catch (TapCodeException e) {
			if (ShareCdcReaderExCode_13.ENSURE_TABLES_FAILED.equals(e.getCode()) && e.getCause() != null) {
				throw new ShareCdcUnsupportedException(e.getMessage(), e, true);
			}
			throw e;
		}
		this.syncProgressType = SyncProgress.Type.SHARE_CDC;
		PDKMethodInvoker pdkMethodInvoker = createPdkMethodInvoker();
		try {
			executeDataFuncAspect(StreamReadFuncAspect.class,
					() -> new StreamReadFuncAspect()
							.dataProcessorContext(getDataProcessorContext())
							.tables(tables)
							.eventBatchSize(1)
							.offsetState(syncProgress.getStreamOffsetObj())
							.start(),
					streamReadFuncAspect -> {
						PDKInvocationMonitor.invokerRetrySetter(pdkMethodInvoker);
						this.streamReadFuncAspect = streamReadFuncAspect;
						pdkMethodInvoker.runnable(()-> {
							TaskThrottleRuntime throttleRuntime = resolveThrottleRuntime();
							if (throttleRuntime != null && throttleRuntime.getLogRetentionMonitor().shouldStopAutoRetry()) {
								pdkMethodInvoker.cancelRetry();
								String expiredReason = throttleRuntime.getLogRetentionMonitor().getExpiredReason();
								throw new TapCodeException(ShareCdcReaderExCode_13.FIND_NEXT_FAILED,
										expiredReason != null ? expiredReason : "Share CDC incremental position expired");
							}
							try {
								// Init share cdc reader, if unavailable, will throw ShareCdcUnsupportedException
								this.shareCdcReader = ShareCdcFactory.shareCdcReader(ReaderType.PDK_TASK_HAZELCAST, shareCdcTaskContext, syncProgress.getStreamOffsetObj());
								obsLogger.info("Starting incremental sync using share log storage mode");
								// Start listen message entity from share storage log
								this.shareCdcReader.listen(streamReadConsumer);
							} catch (Throwable t) {
								TaskThrottleRuntime latestThrottleRuntime = resolveThrottleRuntime();
								if (latestThrottleRuntime != null && latestThrottleRuntime.getLogRetentionMonitor().shouldStopAutoRetry()) {
									pdkMethodInvoker.cancelRetry();
								}
								throw t;
							}
						});
						RetryUtils.autoRetry(PDKMethod.IENGINE_SHARE_CDC_LISTEN, pdkMethodInvoker);
					});
		} finally {
			Optional.ofNullable(pdkMethodInvoker).ifPresent(this::removePdkMethodInvoker);
		}
	}

	protected ShareCdcTaskContext createShareCDCTaskContext(List<String> tableNames) {
		ShareCdcTaskContext shareCdcTaskContext = new ShareCdcTaskPdkContext(getCdcStartTs(), processorBaseContext.getConfigurationCenter(),
				dataProcessorContext.getTaskDto(), dataProcessorContext.getNode(), dataProcessorContext.getSourceConn(), getConnectorNode(), tableNames);
		shareCdcTaskContext.setObsLogger(obsLogger);
		shareCdcTaskContext.setRetentionListener(createLazyShareCdcRetentionListener());
		return shareCdcTaskContext;
	}

	protected ShareCdcRetentionListener createLazyShareCdcRetentionListener() {
		return createShareCdcRetentionListener(null);
	}

	protected ShareCdcRetentionListener createShareCdcRetentionListener(TaskThrottleRuntime fixedThrottleRuntime) {
		return new ShareCdcRetentionListener() {
			private TaskThrottleRuntime activeRuntime() {
				return fixedThrottleRuntime != null ? fixedThrottleRuntime : resolveThrottleRuntime();
			}

			@Override
			public void onWindowObserved(String tableName, long currentSequence, long headSequence, long tailSequence, long logWriteTimestampMs, int ttlDays) {
				TaskThrottleRuntime throttleRuntime = activeRuntime();
				if (throttleRuntime == null) {
					return;
				}
				String partKey = "share-log:" + (tableName == null ? "default" : tableName);
				if (headSequence >= 0L && currentSequence >= 0L && currentSequence < headSequence) {
					throttleRuntime.recordLogPositionExpired(
							partKey, String.valueOf(currentSequence),
							"Share CDC sequence " + currentSequence + " fell behind ringbuffer head " + headSequence);
					return;
				}
				if (logWriteTimestampMs > 0L) {
					long ttlSeconds = Math.max(1L, ttlDays > 0 ? ttlDays : 3L) * 86_400L;
					long retentionAgeSec = Math.max(0L, (System.currentTimeMillis() - logWriteTimestampMs) / 1000L);
					double usedRatio = Math.min(1.0d, (double) retentionAgeSec / ttlSeconds);
					long remainSec = Math.max(0L, ttlSeconds - retentionAgeSec);
					throttleRuntime.getLogRetentionMonitor().assessKnownWindow(
							partKey, String.valueOf(currentSequence), usedRatio, remainSec,
							600L, 0.0d, 0.0d, Math.max(0L, tailSequence - currentSequence));
				} else {
					throttleRuntime.getLogRetentionMonitor().markUnknownWindow(
							partKey, String.valueOf(currentSequence), 0L, 0L);
				}
			}

			@Override
			public void onPositionExpired(String tableName, long failedSequence, String reason) {
				TaskThrottleRuntime throttleRuntime = activeRuntime();
				if (throttleRuntime == null) {
					return;
				}
				String partKey = "share-log:" + (tableName == null ? "default" : tableName);
				throttleRuntime.recordLogPositionExpired(partKey, String.valueOf(failedSequence), reason);
			}

			@Override
			public void onTransientReadFailure(String tableName, long currentSequence, String reason) {
				TaskThrottleRuntime throttleRuntime = activeRuntime();
				if (throttleRuntime == null) {
					return;
				}
				String partKey = "share-log:" + (tableName == null ? "default" : tableName);
				throttleRuntime.getLogRetentionMonitor().handleReadFailure(partKey, String.valueOf(currentSequence), false, reason);
			}
		};
	}

	@Override
	protected void ensureShareCdcForNewTables(List<String> tables) {
		ensureShareCdcTablesReady(tables);
	}

	protected void ensureShareCdcTablesReady(List<String> tableNames) {
		if (CollectionUtils.isEmpty(tableNames)) {
			return;
		}
		TaskDto taskDto = dataProcessorContext.getTaskDto();
		if (taskDto == null || !Boolean.TRUE.equals(taskDto.getShareCdcEnable()) || taskDto.getId() == null) {
			return;
		}
		Connections sourceConn = dataProcessorContext.getSourceConn();
		if (sourceConn == null || StringUtils.isBlank(sourceConn.getId())) {
			return;
		}
		Node<?> node = dataProcessorContext.getNode();
		if (node == null || StringUtils.isBlank(node.getId())) {
			throw new TapCodeException(ShareCdcReaderExCode_13.ENSURE_TABLES_FAILED, "Source node id is empty")
					.dynamicDescriptionParameters(String.valueOf(tableNames));
		}
		Map<String, Object> body = new HashMap<>();
		body.put("syncTaskId", taskDto.getId().toHexString());
		body.put("connectionId", sourceConn.getId());
		body.put("nodeId", node.getId());
		body.put("tableNames", tableNames);
		body.put("waitReady", true);
		obsLogger.info("Ensure share cdc tables before listen, connectionId: {}, nodeId: {}, tables: {}", sourceConn.getId(), node.getId(), tableNames);
		try {
			clientMongoOperator.postOne(body, ConnectorConstant.LOG_COLLECTOR_ENSURE_TABLES, Object.class);
		} catch (Exception e) {
			if (e instanceof TapCodeException tapCodeException) {
				throw tapCodeException;
			}
			throw new TapCodeException(ShareCdcReaderExCode_13.ENSURE_TABLES_FAILED, e.getMessage(), e)
					.dynamicDescriptionParameters(String.valueOf(tableNames));
		}
	}

	private void checkPollingCDCIfNeed() {
		Node node = getNode();
		if (!isPollingCDC(node)) {
			return;
		}
		if (!(node instanceof TableNode)) {
			throw new IllegalArgumentException(node.getClass().getSimpleName() + " not support polling cdc");
		}
		List<TableNode.CdcPollingField> cdcPollingFields = ((TableNode) node).getCdcPollingFields();
		if (CollectionUtils.isEmpty(cdcPollingFields)) {
			throw new IllegalArgumentException("Polling cdc must specify conditional field");
		}
		conditionFields = cdcPollingFields.stream().map(TableNode.CdcPollingField::getField).collect(Collectors.toList());
		obsLogger.info("Enable polling cdc by fields: ", String.join(",", conditionFields));
	}

	private void doPollingCDC() {
		if (!isRunning()) {
			return;
		}
		syncProgressType = SyncProgress.Type.POLLING_CDC;
		Node node = getNode();
		AtomicLong loopTime = new AtomicLong(1L);
		TableNode tableNode = (TableNode) node;
		String tableName = tableNode.getTableName();
		TapTable tapTable = dataProcessorContext.getTapTableMap().get(tableName);
		Object streamOffsetObj = syncProgress.getStreamOffsetObj();
		if (!(streamOffsetObj instanceof Map)) {
			throw new IllegalArgumentException("Unrecognized polling cdc offset type, expecting: " + Map.class.getName() + ", actual: " + streamOffsetObj.getClass().getName());
		}
		Map<String, Object> tablePollingCDCOffset;
		tablePollingCDCOffset = getTablePollingCDCOffset((TableNode) node, tableName, tapTable, (Map) streamOffsetObj);
		long cdcPollingInterval = ((TableNode) node).getCdcPollingInterval();
		cdcPollingInterval = Math.max(cdcPollingInterval, CDC_POLLING_MIN_INTERVAL_MS);
		long logInterval = TimeUnit.MINUTES.toMillis(5);
		long logLoopTime = logInterval / cdcPollingInterval;
		long heartbeatInterval = TimeUnit.MINUTES.toMillis(1);
		long heartbeatTime = heartbeatInterval / cdcPollingInterval;
		heartbeatTime = Math.max(heartbeatTime, DEFAULT_POLLING_CDC_HEART_BEAT_TIME);
		int cdcPollingBatchSize = ((TableNode) node).getCdcPollingBatchSize();
		cdcPollingBatchSize = Math.max(cdcPollingBatchSize, CDC_POLLING_MIN_BATCH_SIZE);

		ConnectorNode connectorNode = getConnectorNode();
		ConnectorFunctions connectorFunctions = connectorNode.getConnectorFunctions();
		QueryByAdvanceFilterFunction queryByAdvanceFilterFunction = connectorFunctions.getQueryByAdvanceFilterFunction();
		if (null == queryByAdvanceFilterFunction) {
			throw new RuntimeException("Node " + connectorNode + " not support query by advance filter, cannot do polling cdc");
		}
		String logMsg = "Start run table [" + tableName + "] polling cdc with parameters \n - Conditional field(s): " + streamOffsetObj;
		logMsg += "\n - Loop polling interval: " + cdcPollingInterval + " ms\n - Batch size: " + cdcPollingBatchSize;
		obsLogger.trace(logMsg);
		obsLogger.info("Start incremental sync using polling mode");
		while (isRunning()) {
			TapAdvanceFilter tapAdvanceFilter = TapAdvanceFilter.create();
			for (Map.Entry<String, Object> entry : tablePollingCDCOffset.entrySet()) {
				String field = entry.getKey();
				Object value = entry.getValue();
				if (null != value) {
					tapAdvanceFilter.op(QueryOperator.gt(field, value));
				}
				tapAdvanceFilter.sort(SortOn.ascending(field));
			}
			if (isTableFilter(tableNode)) {
				applyTableFilterConditions(tableNode, tapAdvanceFilter);
			}
			tapAdvanceFilter.limit(cdcPollingBatchSize);
			try {
				if (loopTime.get() == 1L || loopTime.get() % logLoopTime == 0) {
					obsLogger.trace("Query by advance filter\n - loop time: " + loopTime + "\n - table: " + tapTable.getId()
							+ "\n - filter: " + tapAdvanceFilter.getOperators()
							+ "\n - limit: " + tapAdvanceFilter.getLimit() + "\n - sort: " + tapAdvanceFilter.getSortOnList());
				}
				PDKMethodInvoker pdkMethodInvoker = createPdkMethodInvoker();
				try {
				int finalCdcPollingBatchSize = cdcPollingBatchSize;
				AtomicBoolean hasData = new AtomicBoolean(false);
				executeDataFuncAspect(
						StreamReadFuncAspect.class,
						() -> new StreamReadFuncAspect()
								.dataProcessorContext(getDataProcessorContext())
								.tables(Collections.singletonList(tableName))
								.eventBatchSize(finalCdcPollingBatchSize)
								.offsetState(syncProgress.getStreamOffsetObj())
								.start(),
						streamReadFuncAspect -> PDKInvocationMonitor.invoke(
								getConnectorNode(), PDKMethod.SOURCE_QUERY_BY_ADVANCE_FILTER,
								pdkMethodInvoker.runnable(() -> {
									Consumer<FilterResults> consumer = rs -> {
										List<Map<String, Object>> results = rs.getResults();
										if (CollectionUtils.isEmpty(results)) {
											return;
										}
										for (Map<String, Object> result : results) {
											hasData.compareAndSet(false, true);
											TapInsertRecordEvent tapInsertRecordEvent = TapInsertRecordEvent
													.create()
													.after(result)
													.table(tableName)
													.referenceTime(System.currentTimeMillis())
													.init();
											setPartitionMasterTableId(tapInsertRecordEvent, tapTable.getPartitionMasterTableId());
											if (streamReadFuncAspect != null) {
												AspectUtils.accept(streamReadFuncAspect.state(StreamReadFuncAspect.STATE_STREAMING_READ_COMPLETED).getStreamingReadCompleteConsumers(), Collections.singletonList(tapInsertRecordEvent));
											}
											flushPollingCDCOffset(tapInsertRecordEvent);
											TapdataEvent tapdataEvent = wrapTapdataEvent(tapInsertRecordEvent, SyncStage.CDC, syncProgress.getStreamOffsetObj(), true);
											if (null == tapdataEvent) {
												return;
											}
											List<TapdataEvent> tapdataEvents = Collections.singletonList(tapdataEvent);
											if (streamReadFuncAspect != null)
												AspectUtils.accept(streamReadFuncAspect.state(StreamReadFuncAspect.STATE_STREAMING_PROCESS_COMPLETED).getStreamingProcessCompleteConsumers(), tapdataEvents);
											tapdataEvent.setType(syncProgressType);
											enqueue(tapdataEvent);
											if (streamReadFuncAspect != null)
												AspectUtils.accept(streamReadFuncAspect.state(StreamReadFuncAspect.STATE_STREAMING_ENQUEUED).getStreamingEnqueuedConsumers(), tapdataEvents);
										}
									};
									queryByAdvanceFilterFunction.query(connectorNode.getConnectorContext(), tapAdvanceFilter, tapTable, consumer);
								})
						));
				if (!hasData.get() && (loopTime.get() == 1L || loopTime.get() % heartbeatTime == 0)) {
					enqueue(TapdataHeartbeatEvent.create(System.currentTimeMillis(), syncProgress.getStreamOffsetObj(), SyncProgress.Type.POLLING_CDC));
				}
				}finally {
					removePdkMethodInvoker(pdkMethodInvoker);
				}
			} catch (Throwable e) {
				throw new RuntimeException("Query by advance filter failed, table: " + tapTable.getId() + ", filer: " + tapAdvanceFilter.getOperators() + ", sort: " + tapAdvanceFilter.getSortOnList() + ", limit: " + tapAdvanceFilter.getLimit(), e);
			}
			try {
				TimeUnit.MILLISECONDS.sleep(cdcPollingInterval);
			} catch (InterruptedException e) {
				break;
			}
			loopTime.incrementAndGet();
		}
	}

	private Map<String, Object> getTablePollingCDCOffset(TableNode node, String tableName, TapTable tapTable, Map streamOffsetObj) {
		Map<String, Object> tablePollingCDCOffset;
		if (MapUtils.isEmpty(streamOffsetObj) || !streamOffsetObj.containsKey(tableName)) {
			tablePollingCDCOffset = new HashMap<>();
			List<TableNode.CdcPollingField> cdcPollingFields = node.getCdcPollingFields();
			for (TableNode.CdcPollingField cdcPollingField : cdcPollingFields) {
				String field = cdcPollingField.getField();
				String defaultValue = cdcPollingField.getDefaultValue();
				if (syncType.equals(SyncTypeEnum.CDC) && StringUtils.isEmpty(defaultValue)) {
					throw new IllegalArgumentException("Polling cdc conditional field [" + field + "] must set a start default value");
				}
				TapField tapField = tapTable.getNameFieldMap().get(field);
				TapType tapType = tapField.getTapType();
				Object convertValue = defaultValue;
				if (null != convertValue) {
					convertValue = getConvertValue(tapType, defaultValue);
				}
				tablePollingCDCOffset.put(field, convertValue);
			}
			streamOffsetObj.put(tableName, tablePollingCDCOffset);
		} else {
			tablePollingCDCOffset = (Map<String, Object>) streamOffsetObj.get(tableName);
		}
		return tablePollingCDCOffset;
	}

	private Object getConvertValue(TapType tapType, String defaultValue) {
		Object convertValue = defaultValue;
		if (tapType instanceof TapFloat || tapType instanceof TapDouble) {
			try {
				return Double.valueOf(defaultValue);
			} catch (NumberFormatException e) {
				throw new TapCodeException(TaskProcessorExCode_11.DATA_COVERT_FAILED, "Convert polling cdc condition value [" + defaultValue + "] to floating point failed", e);
			}
		}
		switch (tapType.getType()) {
			case TapType.TYPE_NUMBER:
				if (defaultValue.contains(".")) {
					try {
						convertValue = Double.valueOf(defaultValue);
					} catch (NumberFormatException e) {
						throw new TapCodeException(TaskProcessorExCode_11.DATA_COVERT_FAILED,  "Convert polling cdc condition value [" + defaultValue + "] to Double failed", e);
					}
				} else {
					try {
						convertValue = Long.valueOf(defaultValue);
					} catch (NumberFormatException e) {
						throw new TapCodeException(TaskProcessorExCode_11.DATA_COVERT_FAILED, "Convert polling cdc condition value [" + defaultValue + "] to Long failed", e);
					}
				}
				break;
			case TapType.TYPE_DATE:
				LocalDate localDate;
				String dateFormat = "yyyy-MM-dd";
				String datePart = defaultValue.split(" ")[0];
				try {
					localDate = LocalDate.parse(datePart, DateTimeFormatter.ofPattern(dateFormat));
				} catch (Exception e) {
					throw new TapCodeException(TaskProcessorExCode_11.DATA_COVERT_FAILED, "Convert polling cdc condition value [" + datePart + "] to LocalDate failed, format: " + dateFormat);
				}
				ZonedDateTime gmtZonedDate = localDate.atStartOfDay(ZoneId.of("GMT"));
				convertValue = new DateTime(gmtZonedDate);
				break;
			case TapType.TYPE_DATETIME:
				LocalDateTime localDateTime;
				String datetimeFormat = "yyyy-MM-dd HH:mm:ss";
				try {
					localDateTime = LocalDateTime.parse(defaultValue, DateTimeFormatter.ofPattern(datetimeFormat));
				} catch (Exception e) {
					throw new TapCodeException(TaskProcessorExCode_11.DATA_COVERT_FAILED, "The input string format is incorrect, expected format: " + datetimeFormat + ", actual value: " + defaultValue);
				}
				ZonedDateTime gmtZonedDateTime = localDateTime.atZone(ZoneId.of("GMT"));
				convertValue = new DateTime(gmtZonedDateTime);
				break;
			default:
				break;
		}
		return convertValue;
	}

	protected void flushPollingCDCOffset(List<TapEvent> tapEvents) {
		if (CollectionUtils.isEmpty(tapEvents)) {
			return;
		}
		TapEvent lastEvent = tapEvents.get(tapEvents.size() - 1);
		flushPollingCDCOffset(lastEvent);
	}

	protected void flushPollingCDCOffset(TapEvent tapEvent) {
		if (!isPollingCDC(getNode())) {
			return;
		}
		if (!(tapEvent instanceof TapRecordEvent)) {
			return;
		}
		TableNode node = (TableNode) getNode();
		String tableName = node.getTableName();
		Map streamOffsetMap = (Map) syncProgress.getStreamOffsetObj();
		if (!streamOffsetMap.containsKey(tableName)) {
			streamOffsetMap.put(tableName, new HashMap<>());
		}
		Map tablePollingCDCOffset = (Map) streamOffsetMap.get(tableName);
		Map<String, Object> data;
		if (tapEvent instanceof TapInsertRecordEvent) {
			data = ((TapInsertRecordEvent) tapEvent).getAfter();
		} else if (tapEvent instanceof TapUpdateRecordEvent) {
			data = ((TapUpdateRecordEvent) tapEvent).getAfter();
		} else {
			data = ((TapDeleteRecordEvent) tapEvent).getBefore();
		}
		for (String conditionField : conditionFields) {
			Object value = data.get(conditionField);
			tablePollingCDCOffset.put(conditionField, value);
		}
		TapCodecsFilterManager connectorCodecsFilterManger = getConnectorNode().getCodecsFilterManager();
		toTapValue(tablePollingCDCOffset, ((TapRecordEvent)tapEvent).getTableId(), connectorCodecsFilterManger);
		fromTapValue(tablePollingCDCOffset, this.defaultCodecsFilterManager, getTgtTableNameFromTapEvent(tapEvent));
	}

	private Long getCdcStartTs() {
		Long cdcStartTs = null;
		try {
			if (null != this.syncProgress && null != this.syncProgress.getEventTime() && this.syncProgress.getEventTime().compareTo(0L) > 0) {
				cdcStartTs = this.syncProgress.getEventTime();
			}
		} catch (Exception e) {
			throw new NodeException("Get cdc start ts failed; Error: " + e.getMessage(), e).context(getProcessorBaseContext());
		}
		return cdcStartTs;
	}

	@Override
	public void doClose() throws TapCodeException {
		try {
			CommonUtils.handleAnyError(() -> {
				if (null != streamReadBatchAcceptor) {
					streamReadBatchAcceptor.close();
				}
			}, err -> obsLogger.warn(String.format("Close share cdc event accept failed: %s", err.getMessage())));
			CommonUtils.handleAnyError(() -> {
				if (null != shareCdcReader) {
					shareCdcReader.close();
				}
			}, err -> obsLogger.warn(String.format("Close share cdc log reader failed: %s", err.getMessage())));
		} finally {
			super.doClose();
		}
	}

	private void applyTableFilterConditions(TableNode tableNode, TapAdvanceFilter tapAdvanceFilter) {
		List<QueryOperator> conditions = timeTransformation(tableNode.getConditions(), tableNode.getOffsetHours());
		if (CollectionUtils.isNotEmpty(conditions)) {
			String tableName = tableNode.getTableName();
			TapTable tapTable = dataProcessorContext.getTapTableMap().get(tableName);
			DataMap match = new DataMap();
			if (tapAdvanceFilter.getOperators() == null) {
				tapAdvanceFilter.setOperators(new ArrayList<>());
			}
			for (QueryOperator operator : conditions) {
				QueryOperator queryOperator = new QueryOperator();
				BeanUtils.copyProperties(operator, queryOperator);
				TapField tapField = tapTable.getNameFieldMap().get(queryOperator.getKey());
				TapType tapType = tapField.getTapType();
				Object convertValue;
				if (queryOperator.getValue() != null) {
					if (queryOperator.getOriginalValue() == null) {
						convertValue = getConvertValue(tapType, queryOperator.getValue().toString());
						queryOperator.setOriginalValue(queryOperator.getValue().toString());
					} else {
						convertValue = getConvertValue(tapType, queryOperator.getOriginalValue().toString());
					}
					queryOperator.setValue(convertValue);
				}
				if (EQUAL_VALUE == queryOperator.getOperator()) {
					match.put(queryOperator.getKey(), queryOperator.getValue());
				} else {
					tapAdvanceFilter.op(queryOperator);
				}
			}
			tapAdvanceFilter.match(match);
		}
	}

	private TapAdvanceFilter batchFilterRead() {
		TableNode tableNode = (TableNode) dataProcessorContext.getNode();
		TapAdvanceFilter tapAdvanceFilter = new TapAdvanceFilter();
		if (isTableFilter(tableNode)) {
			applyTableFilterConditions(tableNode, tapAdvanceFilter);
			Integer limit = tableNode.getLimit();
			if (null != limit) {
				tapAdvanceFilter.setLimit(limit);
			}
		}

		if (isPollingCDC(tableNode)) {
			List<TableNode.CdcPollingField> cdcPollingFields = tableNode.getCdcPollingFields();
			if (CollectionUtils.isNotEmpty(cdcPollingFields)) {
				for (TableNode.CdcPollingField cdcPollingField : cdcPollingFields) {
					tapAdvanceFilter.sort(SortOn.ascending(cdcPollingField.getField()));
				}
			}
		}
		return tapAdvanceFilter;
	}

	protected List<QueryOperator> timeTransformation(List<QueryOperator> conditions,Long offsetHours){
		List<QueryOperator> finalConditions = new ArrayList<>();
		for(QueryOperator queryOperator : conditions){
			LocalDateTime currentDateTime = LocalDateTime.now();
			if(queryOperator.isFastQuery()){
				List<String> timeList = TimeTransFormationUtil.calculatedTimeRange(currentDateTime,queryOperator,offsetHours);
				List<QueryOperator> result = constructQueryOperator(timeList,queryOperator);
				if(CollectionUtils.isNotEmpty(result))finalConditions.addAll(result);
			}else{
				finalConditions.add(queryOperator);
			}
		}
		return finalConditions;
	}

	protected List<QueryOperator> constructQueryOperator(List<String> timeList,QueryOperator queryOperator){
		List<QueryOperator> result = new ArrayList<>();
		if(CollectionUtils.isEmpty(timeList))return result;
		QueryOperator start = new QueryOperator();
		start.setKey(queryOperator.getKey());
		start.setOperator(QueryOperator.GTE);
		start.setValue(timeList.get(0));
		QueryOperator end = new QueryOperator();
		end.setKey(queryOperator.getKey());
		end.setOperator(QueryOperator.LTE);
		end.setValue(timeList.get(1));
		result.add(start);
		result.add(end);
		return result;
	}


	protected void excludeRemoveTable(List<String> tableNames) {
		if (null == tableNames) {
			return;
		}
		if (CollectionUtils.isEmpty(removeTables)) {
			return;
		}
		tableNames.removeAll(removeTables);
	}

	@Override
	protected Long doBatchCountFunction(BatchCountFunction batchCountFunction, TapTable table) {
		AtomicReference<Long> counts = new AtomicReference<>();

		executeDataFuncAspect(
				TableCountFuncAspect.class,
				() -> new TableCountFuncAspect().dataProcessorContext(getDataProcessorContext()).start(),
				tableCountFuncAspect -> {
					PDKMethodInvoker invoker = createPdkMethodInvoker();
					try {
						PDKInvocationMonitor.invoke(getConnectorNode(), PDKMethod.SOURCE_BATCH_COUNT, invoker.runnable(() -> {
							try {
								Node<?> node = getNode();
								if (node instanceof TableNode) {
									TableNode tableNode = (TableNode) dataProcessorContext.getNode();
									if (isTableFilter(tableNode) || isPollingCDC(tableNode)) {
										ConnectorNode connectorNode = getConnectorNode();
										ConnectorFunctions connectorFunctions = connectorNode.getConnectorFunctions();
										CountByPartitionFilterFunction countByPartitionFilterFunction = connectorFunctions.getCountByPartitionFilterFunction();
										if (countByPartitionFilterFunction == null) {
											counts.set(batchCountFunction.count(getConnectorNode().getConnectorContext(), table));
										} else {
											TapAdvanceFilter tapAdvanceFilter = batchFilterRead();
											tapAdvanceFilter.setSortOnList(null);
											counts.set(countByPartitionFilterFunction.countByPartitionFilter(connectorNode.getConnectorContext(), table, tapAdvanceFilter));
										}
									} else {
										counts.set(batchCountFunction.count(getConnectorNode().getConnectorContext(), table));
									}
								} else {
									counts.set(batchCountFunction.count(getConnectorNode().getConnectorContext(), table));
								}

								if (null != tableCountFuncAspect) {
									AspectUtils.accept(tableCountFuncAspect.state(TableCountFuncAspect.STATE_COUNTING).getTableCountConsumerList(), table.getName(), getCountResult(counts.get(), table.getName()));
								}
							} catch (Throwable e) {
								throw new NodeException("Query table '" + table.getName() + "'  count failed: " + e.getMessage(), e)
										.context(getProcessorBaseContext());
							}
						}));
					} finally {
						removePdkMethodInvoker(invoker);
					}
				}
		);
		return counts.get();
	}

	protected boolean checkRebuildMergeTableCache(boolean first) {
		if (!isRunning()) {
			return false;
		}
		if(getNode() instanceof TableNode tableNode) {
			if(isReFullRunTableNode()) {
				if (first){
					clientMongoOperator.update(Query.query(Criteria.where("taskId").is(dataProcessorContext.getTaskDto().getId().toHexString())
							.and("nodeId").is(tableNode.getMergeNodeId())
							.and("mergeTablePropertiesId").is(tableNode.getMergeTablePropertiesId())), new Update().set("status", CacheRebuildStatus.RUNNING.name()), ConnectorConstant.TASK_COLLECTION + "/mergeTablePropertiesRebuildStatus");
					obsLogger.info("Rebuild merge table cache, table name: {}", tableNode.getTableName());
				}
				return true;
			}else if(isReFullRunTask()){
				if(first){
					obsLogger.info("No need to rebuild the cache, skip directly, table name: {}", tableNode.getTableName());
				}
				return !first;
			}
		}
		return false;
	}

	protected boolean isReFullRunTableNode(){
		return getNode() instanceof TableNode tableNode && tableNode.isReFullRun();
	}

	protected boolean isReFullRunTask(){
		return dataProcessorContext.getTaskDto().isReFullRun();
	}

	@Override
	public String getNodeId() {
		return getNode().getId();
	}

	@Override
	public void setConsumer(Consumer<List<TapEvent>> consumer) {
		this.streamReadBatchSizeConsumer = consumer;
	}

	@Override
	public Consumer<List<TapEvent>> consumer() {
		return this.streamReadBatchSizeConsumer;
	}

	@Override
	public TaskInfo getTaskInfo() {
		final TaskInfo info = new TaskInfo();
		final int capacity = eventQueue.capacity();
		final int size = eventQueue.size();
		final int batchSize = Optional.ofNullable(getIncreaseReadSize()).orElse(0);
		info.setEventQueueCapacity(capacity);
		info.setEventQueueSize(size);
		info.setIncreaseReadSize(batchSize);

		final String eventQueueFullThreshold = CommonUtils.getProperty(TASK_INCREASE_EVENT_QUEUE_FULL_THRESHOLD, "0.95");
		final String eventQueueIdleThreshold = CommonUtils.getProperty(TASK_INCREASE_EVENT_QUEUE_IDLE_THRESHOLD, "0.7");
		final String delayThresholdMs = CommonUtils.getProperty(TASK_INCREASE_EVENT_DELAY_THRESHOLD_MS, "1000");
		final String memThreshold = CommonUtils.getProperty(TASK_INCREASE_MEMORY_THRESHOLD, "0.8");
		info.setEventQueueFullThreshold(info.parse(eventQueueFullThreshold, 0.95D).doubleValue());
		info.setEventQueueIdleThreshold(info.parse(eventQueueIdleThreshold, 0.7D).doubleValue());
		info.setEventDelayThresholdMs(info.parse(delayThresholdMs, 1_000L).longValue());
		info.setTaskMemThreshold(info.parse(memThreshold, 0.8D).doubleValue());
		return info;
	}

	@Override
	public void updateIncreaseReadSize(int newSize) {
		final int old = getIncreaseReadSize();
		final int changeTo = eventQueue.changeTo(newSize, SOURCE_QUEUE_FACTOR);
		setIncreaseReadSize(changeTo);
		reportBatchSize(changeTo, streamReadBatchAcceptor.getDelayMs());
		if (changeTo != old) {
			obsLogger.debug("Data node [{} - {}] | Change event queue capacity from {} to {}", getNode().getName(), getNode().getId(), old, changeTo);
		}
	}

    @Override
    public boolean need2InitialSync(SyncProgress syncProgress) {
        return super.need2InitialSync(syncProgress) || skipErrorTable.getSkipCounts() > 0;
    }

    private TaskThrottleRuntime resolveThrottleRuntime() {
        return TaskThrottleRuntimeRegistry.resolve(dataProcessorContext);
    }

    protected void notifyThrottleSourceInitialSyncCompleted() {
        TaskThrottleRuntime rt = resolveThrottleRuntime();
        if (rt != null) {
            Node<?> currentNode = getNode();
            String sourceNodeId = currentNode != null && currentNode.getId() != null ? currentNode.getId() : "";
            rt.onSourceInitialSyncCompleted(sourceNodeId);
        }
    }

    private String resolveThrottleEndpointId() {
        return TaskThrottleRuntimeRegistry.resolveEndpointId(dataProcessorContext, getNode());
    }

    public static String throttleTableNormalizer(TapEvent event) {
        String tableId = null;
        if (event instanceof TapRecordEvent rec) {
            tableId = rec.getTableId();
        } else if (event instanceof TapDDLEvent ddl) {
            tableId = ddl.getTableId();
        }
        if (tableId == null || tableId.isEmpty()) {
            return "";
        }
        Map<String, Object> info = event.getInfo();
        Object connIdObj = info != null ? info.get(TapdataEvent.CONNECTION_ID_INFO_KEY) : null;
        if (connIdObj instanceof String connId && !connId.isBlank()) {
            return connId + ":" + tableId;
        }
        return tableId;
    }
}
