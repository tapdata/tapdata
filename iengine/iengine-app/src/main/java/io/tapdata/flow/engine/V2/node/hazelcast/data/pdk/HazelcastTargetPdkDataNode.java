package io.tapdata.flow.engine.V2.node.hazelcast.data.pdk;

import com.google.common.collect.Maps;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.constant.Log4jUtil;
import com.tapdata.constant.StringCompression;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.task.ExistsDataProcessEnum;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.function.ThrowableFunction;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.vo.SyncObjects;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntime;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry;
import com.tapdata.tm.commons.util.ErrorUtil;
import com.tapdata.tm.skiperrortable.vo.SkipErrorTableReportVo;
import io.tapdata.ErrorCodeConfig;
import io.tapdata.ErrorCodeEntity;
import io.tapdata.aspect.*;
import io.tapdata.aspect.utils.AspectUtils;
import io.tapdata.entity.TapConstraintException;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.TapDDLEvent;
import io.tapdata.entity.event.ddl.constraint.TapCreateConstraintEvent;
import io.tapdata.entity.event.ddl.constraint.TapDropConstraintEvent;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.event.ddl.table.*;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.*;
import io.tapdata.entity.simplify.pretty.ClassHandlers;
import io.tapdata.error.TapEventException;
import io.tapdata.error.TaskTargetProcessorExCode_15;
import io.tapdata.exception.NodeException;
import io.tapdata.exception.TapCodeException;
import io.tapdata.exception.TapPdkBaseException;
import io.tapdata.flow.engine.V2.entity.SyncProgressNodeType;
import io.tapdata.flow.engine.V2.exactlyonce.ExactlyOnceUtil;
import io.tapdata.flow.engine.V2.exception.TapExactlyOnceWriteExCode_22;
import io.tapdata.flow.engine.V2.index.PdkIndexService;
import io.tapdata.flow.engine.V2.policy.PDkNodeInsertRecordPolicyService;
import io.tapdata.flow.engine.V2.policy.TransactionOperator;
import io.tapdata.flow.engine.V2.policy.WritePolicyService;
import io.tapdata.flow.engine.V2.util.SyncTypeEnum;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.entity.merge.MergeInfo;
import io.tapdata.pdk.apis.entity.merge.MergeTableProperties;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.apis.functions.connection.GetTableInfoFunction;
import io.tapdata.pdk.apis.functions.connection.TableInfo;
import io.tapdata.pdk.apis.functions.connector.target.*;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.pdk.core.error.TapPdkRunnerUnknownException;
import io.tapdata.pdk.core.monitor.PDKInvocationMonitor;
import io.tapdata.pdk.core.utils.CommonUtils;
import io.tapdata.pdk.core.utils.LoggerUtils;
import io.tapdata.schema.TapTableMap;
import io.tapdata.threadgroup.CpuMemoryCollector;
import lombok.Getter;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.springframework.beans.BeanUtils;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static io.tapdata.entity.simplify.TapSimplify.*;

/**
 * @author jackin
 * @date 2022/2/22 2:33 PM
 **/
public class HazelcastTargetPdkDataNode extends HazelcastTargetPdkBaseNode {
	private static final String TAG = HazelcastTargetPdkDataNode.class.getSimpleName();
	public static final int MAX_INDEX_FIELDS_COUNT = 16;
	public static final int MAX_RECORD_OBS_WARN = 3;
	public static final int CREATE_INDEX_THRESHOLD = 5000000;
	private final Logger logger = LogManager.getLogger(HazelcastTargetPdkDataNode.class);
	private ClassHandlers ddlEventHandlers;
	private WritePolicyService writePolicyService;
	private Map<String, TapTable> partitionTapTables;
    @Getter
    private boolean writeGroupByTableEnable = true;
	private ConcurrentHashMap<String, PDKMethodInvoker> exactlyOncePdkMethodInvokerMap = new ConcurrentHashMap<>();
	private final AtomicBoolean closed = new AtomicBoolean(false);

	public HazelcastTargetPdkDataNode(DataProcessorContext dataProcessorContext) {
		super(dataProcessorContext);
	}

	@Override
	protected void doInit(@NotNull Context context) throws TapCodeException {
		closed.set(false);
		this.partitionTapTables = new ConcurrentHashMap<>();
		try {
			super.doInit(context);
			if (getNode() instanceof TableNode) {
				TableNode tableNode = (TableNode) getNode();
				lastTableName = tableNode.getTableName();
				updateConditionFieldsMap.put(lastTableName, tableNode.getUpdateConditionFields());
			} else if (getNode() instanceof DatabaseNode) {
				DatabaseNode dbNode = (DatabaseNode) getNode();
				if (Objects.isNull(dbNode.getUpdateConditionFieldMap())) {
					dbNode.setUpdateConditionFieldMap(Maps.newHashMap());
				}
				updateConditionFieldsMap.putAll(dbNode.getUpdateConditionFieldMap());
                writeGroupByTableEnable = Boolean.TRUE.equals(dbNode.getWriteWithGroupByTableEnable());
			}
			if (getNode() instanceof DataParentNode) {
				writeStrategy = ((DataParentNode<?>) getNode()).getWriteStrategy();
			}
			initTargetDB();
			discoverTargetPhysicalFields(filterSubPartitionTableTableMap());
			this.writePolicyService = new PDkNodeInsertRecordPolicyService(dataProcessorContext.getTaskDto(), getNode(), associateId);
			this.writePolicyService.setStartTransactionMap(startTransactionMap);
			this.writePolicyService.setTransactionOperator(new TransactionOperator() {
				@Override
				public void transactionBegin() {
					HazelcastTargetPdkDataNode.this.transactionBegin();
				}

				@Override
				public void transactionCommit() {
					HazelcastTargetPdkDataNode.this.transactionCommit();
				}

				@Override
				public void transactionRollback() {
					HazelcastTargetPdkDataNode.this.transactionRollback();
				}
			});
		} catch (Exception e) {
			Throwable matched = CommonUtils.matchThrowable(e, TapCodeException.class);
			if (null != matched) {
				throw (TapCodeException) matched;
			} else {
				throw new TapCodeException(TaskTargetProcessorExCode_15.UNKNOWN_ERROR, e);
			}
		}
		initDDLHandler();
	}

	@Override
	protected boolean isClosed() {
		return null != closed && closed.get();
	}

	private void initDDLHandler() {
		ddlEventHandlers = new ClassHandlers();
		ddlEventHandlers.register(TapNewFieldEvent.class, this::executeNewFieldFunction);
		ddlEventHandlers.register(TapAlterFieldNameEvent.class, this::executeAlterFieldNameFunction);
		ddlEventHandlers.register(TapAlterFieldAttributesEvent.class, this::executeAlterFieldAttrFunction);
		ddlEventHandlers.register(TapDropFieldEvent.class, this::executeDropFieldFunction);
		ddlEventHandlers.register(TapCreateTableEvent.class, this::executeCreateTableFunction);
		ddlEventHandlers.register(TapCreateIndexEvent.class, this::executeCreateIndexFunction);
		ddlEventHandlers.register(TapClearTableEvent.class,this::executeTruncateFunction);
		ddlEventHandlers.register(TapDropTableEvent.class, tapDropTableEvent -> {
			// only execute start function aspect so that it would be cheated as input
			AspectUtils.executeAspect(new DropTableFuncAspect()
					.dropTableEvent(tapDropTableEvent)
					.connectorContext(getConnectorNode().getConnectorContext())
					.dataProcessorContext(dataProcessorContext).state(DropTableFuncAspect.STATE_START));
			obsLogger.warn("Drop table event will be ignored at sink node: " + tapDropTableEvent.getTableId());
			return null;
		});
	}

    protected Set<String> filterSubPartitionTableTableMap() {
        TapTableMap<String, TapTable> tapTableMap = dataProcessorContext.getTapTableMap();
        if (syncTargetPartitionTableEnable) {
            //开启分区表时建表需要过滤掉子表
            return tapTableMap.keySet().stream().filter(name -> {
                TapTable tapTable = tapTableMap.get(name);
                return Objects.nonNull(tapTable) && !tapTable.checkIsSubPartitionTable();
            }).collect(Collectors.toSet());
        }
        return tapTableMap.keySet();
    }

	protected void initTargetDB() {
		obsLogger.info("Apply table structure to target database");
		TapTableMap<String, TapTable> tapTableMap = dataProcessorContext.getTapTableMap();
		Set<String> tableIds = filterSubPartitionTableTableMap();
		executeDataFuncAspect(TableInitFuncAspect.class, () -> new TableInitFuncAspect()
				.tapTableMap(tapTableMap)
				.totals(tableIds.size())
				.dataProcessorContext(dataProcessorContext)
				.start(), (funcAspect -> {
			Node<?> node = dataProcessorContext.getNode();
			ExistsDataProcessEnum existsDataProcessEnum = getExistsDataProcess(node);
			Map<String, SyncProgress> allSyncProgress = foundAllSyncProgress(dataProcessorContext.getTaskDto().getAttrs());
			SyncProgress syncProgress = foundNodeSyncProgress(allSyncProgress, SyncProgressNodeType.TARGET);
			if (null == syncProgress) {
				Set<String> createdTableIds = new HashSet<>();
				for (String tableId : tableIds) {
					if (!isRunning()) {
						return;
					}
					boolean created = createTable(tapTableMap, funcAspect, node, existsDataProcessEnum, tableId,true);
					if (created) {
						createdTableIds.add(tableId);
					}
				}
				createForeignKeyConstraints(tapTableMap, createdTableIds);
			}

			//对于复制任务停下来后新增表的建表。
			TaskDto taskDto = dataProcessorContext.getTaskDto();
			if (taskDto != null && TaskDto.SYNC_TYPE_MIGRATE.equals(taskDto.getSyncType())) {
				List<String> ldpNewTables = taskDto.getLdpNewTables();
				if (CollectionUtils.isNotEmpty(ldpNewTables)) {
					DAG dag = taskDto.getDag();
					if (dag != null) {
						LinkedList<DatabaseNode> targetNode = dag.getTargetNode();
						if (CollectionUtils.isNotEmpty(targetNode)) {
							DatabaseNode last = targetNode.getLast();
							if (last != null) {
								Map<String, String> sourceAndTargetMap = new HashMap<>();
								List<SyncObjects> syncObjects = last.getSyncObjects();
								SyncObjects syncObjects1 = syncObjects.get(0);
								LinkedHashMap<String, String> tableNameRelation = syncObjects1.getTableNameRelation();
								if (tableNameRelation != null && !tableNameRelation.isEmpty()) {
									sourceAndTargetMap = syncObjects1.getTableNameRelation();
								}
								Set<String> createdTableIds = new HashSet<>();
								for (String ldpNewTable : ldpNewTables) {
									String tableId = sourceAndTargetMap.get(ldpNewTable);
									if (tableId != null) {
										if (!isRunning()) {
											return;
										}
										boolean created = createTable(tapTableMap, funcAspect, node, existsDataProcessEnum, tableId,true);
										if (created) {
											createdTableIds.add(tableId);
										}
									}
								}
								createForeignKeyConstraints(tapTableMap, createdTableIds);
							}
						}
					}
				}
			}
		}));
	}

	protected boolean createTable(TapTableMap<String, TapTable> tapTableMap, TableInitFuncAspect funcAspect, Node<?> node, ExistsDataProcessEnum existsDataProcessEnum, String tableId,boolean init) {
		TapTable tapTable = tapTableMap.get(tableId);
		List<String> updateConditionFields = getUpdateConditionFields(node, tapTable);
		if (null == tapTable) {
			TapCodeException e = new TapCodeException(TaskTargetProcessorExCode_15.INIT_TARGET_TABLE_TAP_TABLE_NULL, "Table name: " + tableId).dynamicDescriptionParameters(tableId);
			if (null != funcAspect) funcAspect.setThrowable(e);
			throw e;
		}
		if (StringUtils.isNotBlank(tableId) && StringUtils.equalsAny(tableId, ExactlyOnceUtil.EXACTLY_ONCE_CACHE_TABLE_NAME)) {
			return false;
		}
		dropTable(existsDataProcessEnum, tapTable, init);
		AtomicBoolean succeed = new AtomicBoolean(false);
		List<TapIndex> indexList = tapTable.getIndexList();
		boolean createdTable = createTable(tapTable, succeed, init);
		clearData(existsDataProcessEnum, tableId);
		//sync index
		syncIndex(tableId, tapTable, indexList, succeed.get());
		createTargetIndex(updateConditionFields, succeed.get(), tableId, tapTable, createdTable, indexList);
		if (null != funcAspect)
			funcAspect.state(TableInitFuncAspect.STATE_PROCESS).completed(tableId, createdTable);
		return createdTable;
	}

	protected void createForeignKeyConstraints(TapTableMap<String, TapTable> tapTableMap, Set<String> tableIds) {
		if (!checkSyncForeignKeyOpen()) return;
		TaskDto taskDto = dataProcessorContext.getTaskDto();
		if (!StringUtils.equalsAnyIgnoreCase(taskDto.getSyncType(), TaskDto.SYNC_TYPE_MIGRATE, TaskDto.SYNC_TYPE_SYNC) || !taskDto.isNormalTask()) {
			return;
		}
		Optional.ofNullable(getConnectorNode()).ifPresent(connectorNode -> Optional.ofNullable(connectorNode.getConnectorFunctions()).ifPresent(connectorFunctions -> {
			QueryConstraintsFunction queryConstraintsFunction = connectorFunctions.getQueryConstraintsFunction();
			CreateConstraintFunction createConstraintFunction = connectorFunctions.getCreateConstraintFunction();
			if (null == queryConstraintsFunction || null == createConstraintFunction) {
				return;
			}
			List<String> saveForeignKeys = new ArrayList<>();
			for (String tableId : tableIds) {
				if (!isRunning()) {
					break;
				}
				TapTable tapTable = tapTableMap.get(tableId);
				List<TapConstraint> constraintList = tapTable.getConstraintList();
				if (CollectionUtils.isEmpty(constraintList)) {
					continue;
				}
				List<TapConstraint> tobeCreateForeignKeys = new ArrayList<>();
				List<TapConstraint> tobeDropForeignKeys = new ArrayList<>();
				try {
					queryConstraintsFunction.query(connectorNode.getConnectorContext(), tapTable, existsConstraints -> {
						for (TapConstraint tapConstraint : constraintList) {
							if (!TapConstraint.ConstraintType.FOREIGN_KEY.equals(tapConstraint.getType())) {
								continue;
							}
							TapConstraint existsForeignKey = existsConstraints.stream().filter(ec -> {
								if (!ec.getType().equals(tapConstraint.getType())) {
									return false;
								}
								if (!ec.getReferencesTableName().equals(tapConstraint.getReferencesTableName())) {
									return false;
								}
								List<TapConstraintMapping> existsMappingFields = ec.getMappingFields();
								List<TapConstraintMapping> mappingFields = tapConstraint.getMappingFields();
								if (null == existsMappingFields || null == mappingFields || existsMappingFields.size() != mappingFields.size()) {
									return false;
								}
								Comparator<TapConstraintMapping> mappingComparator = Comparator.nullsFirst(
										Comparator.comparing(TapConstraintMapping::getForeignKey, Comparator.nullsFirst(Comparator.naturalOrder()))
												.thenComparing(TapConstraintMapping::getReferenceKey, Comparator.nullsFirst(Comparator.naturalOrder()))
								);
								List<TapConstraintMapping> sortedExists = new ArrayList<>(existsMappingFields);
								List<TapConstraintMapping> sortedTarget = new ArrayList<>(mappingFields);
								sortedExists.sort(mappingComparator);
								sortedTarget.sort(mappingComparator);
								for (int i = 0; i < sortedExists.size(); i++) {
									TapConstraintMapping em = sortedExists.get(i);
									TapConstraintMapping tm = sortedTarget.get(i);
									if (em == tm) {
										continue;
									}
									if (null == em || null == tm
											|| !Objects.equals(em.getForeignKey(), tm.getForeignKey())
											|| !Objects.equals(em.getReferenceKey(), tm.getReferenceKey())) {
										return false;
									}
								}
								return true;
							}).findFirst().orElse(null);
							if (null != existsForeignKey) {
								tobeDropForeignKeys.add(existsForeignKey);
								continue;
							}
							tobeCreateForeignKeys.add(tapConstraint);
						}
					});
				} catch (Throwable e) {
					obsLogger.warn("Before creating a foreign key, check whether the foreign key already exists, the query fails. Table name: {}, the error will be ignored, please check and create by manually", tableId, e);
				}
				if(connectorNode.getConnectorContext().getSpecification().getTags().contains("disableForeignKey")){
					createForeignKeyConstraints(tobeCreateForeignKeys,tapTable,createConstraintFunction);
				}else{
					List<String> dropForeignKeys = dropForeignKeyConstraints(tobeCreateForeignKeys,tobeDropForeignKeys,connectorNode,tapTable,createConstraintFunction,connectorFunctions.getDropConstraintFunction());
					if(CollectionUtils.isNotEmpty(dropForeignKeys)) saveForeignKeys.addAll(dropForeignKeys);
				}
			}
			if(CollectionUtils.isNotEmpty(saveForeignKeys))saveForeignKeySql(saveForeignKeys);
		}));
	}

	protected void createForeignKeyConstraints(List<TapConstraint> tobeCreateForeignKeys,TapTable tapTable,CreateConstraintFunction createConstraintFunction){
		try {
			TapCreateConstraintEvent tapCreateConstraintEvent = new TapCreateConstraintEvent();
			tapCreateConstraintEvent.constraintList(tobeCreateForeignKeys);
			createConstraintFunction.createConstraint(getConnectorNode().getConnectorContext(), tapTable, tapCreateConstraintEvent, true);
		} catch (Throwable e) {
			if (e instanceof TapConstraintException) {
				TapConstraintException tapConstraintException = (TapConstraintException) e;
				List<String> sqlList = tapConstraintException.getSqlList();
				List<Throwable> exceptions = tapConstraintException.getExceptions();
				if (CollectionUtils.isNotEmpty(sqlList)) {
					for (int i = 0; i < sqlList.size(); i++) {
						String sql = sqlList.get(i);
						Throwable cause = exceptions.get(i);
						if (null == cause) {
							obsLogger.warn("Failed to create a foreign key, table name: {}, sql: {}", tapTable.getId(), sql);
						} else {
							obsLogger.warn("Failed to create a foreign key, table name: {}, sql: {}, error: {}", tapTable.getId(), sql, Log4jUtil.getStackString(cause));
						}
					}
				}
			} else {
				obsLogger.warn("Due to unknown error, the creation of foreign key failed, the table name: {}, this step will be skipped, please check manually and create", tapTable.getId(), e);
			}

		}
	}

	protected List<String> dropForeignKeyConstraints(List<TapConstraint> tobeCreateForeignKeys,List<TapConstraint> tobeDropForeignKeys,ConnectorNode connectorNode,TapTable tapTable,CreateConstraintFunction createConstraintFunction,DropConstraintFunction dropConstraintFunction){
		if(null == dropConstraintFunction) return null;
		TapDropConstraintEvent tapDropConstraintEvent = new TapDropConstraintEvent();
		TapCreateConstraintEvent tapCreateConstraintEvent = new TapCreateConstraintEvent();
		tapDropConstraintEvent.setConstraintList(tobeDropForeignKeys);
		tobeCreateForeignKeys.addAll(tobeDropForeignKeys);
		tapCreateConstraintEvent.setConstraintList(tobeCreateForeignKeys);
		try{
			dropConstraintFunction.dropConstraint(connectorNode.getConnectorContext(), tapTable, tapDropConstraintEvent);
		}catch (Throwable e){
			obsLogger.warn("Failed to delete the foreign key: {}", e.getMessage());
		}
		try {
			createConstraintFunction.createConstraint(connectorNode.getConnectorContext(), tapTable, tapCreateConstraintEvent, false);
		}catch (Throwable e){
			obsLogger.warn("Failed to get foreign key sql ,table name: {}, error: {}", tapTable.getId(), e);
		}
		return tapCreateConstraintEvent.getConstraintSqlList();

	}

	protected void saveForeignKeySql(List<String> sqlList) {
		try {
			if(CollectionUtils.isNotEmpty(sqlList)){
				Map<String, Object> queryMap = new HashMap<>();
				queryMap.put("taskId",dataProcessorContext.getTaskDto().getId().toHexString());
				Map<String, Object> updateMap = new HashMap<>();
				updateMap.put("sqlList",sqlList);
				clientMongoOperator.upsert(queryMap, updateMap, ConnectorConstant.FOREIGN_KEY_CONSTRAINT);
			}
		}catch (Throwable e){
			obsLogger.warn("Failed to get foreign key sql ,taskId: {}, error: {}",dataProcessorContext.getTaskDto().getId().toHexString(), e);
		}
	}

	private List<String> getUpdateConditionFields(Node<?> node, TapTable tapTable) {
		if (node instanceof TableNode) {
			return ((TableNode) node).getUpdateConditionFields();
		} else if (node instanceof DatabaseNode) {
			Map<String, List<String>> updateConditionFieldMap = ((DatabaseNode) node).getUpdateConditionFieldMap();
			List<String> updateConditionFields = updateConditionFieldMap.computeIfAbsent(tapTable.getId(), s -> new ArrayList<>(tapTable.primaryKeys(true)));
			if (CollectionUtils.isEmpty(updateConditionFields)) {
				updateConditionFields = new ArrayList<>(tapTable.primaryKeys(true));
				updateConditionFieldMap.put(tapTable.getId(), updateConditionFields);
			}
			return updateConditionFields;
		} else {
			return null;
		}
	}

	protected void createTargetIndex(List<String> updateConditionFields, boolean createUnique, String tableId, TapTable tapTable, boolean createdTable, List<TapIndex> indexList) {

		if (writeStrategy.equals(com.tapdata.tm.commons.task.dto.MergeTableProperties.MergeType.appendWrite.name())) {
			return;
		}
		CreateIndexFunction createIndexFunction = getConnectorNode().getConnectorFunctions().getCreateIndexFunction();
		if (null == createIndexFunction) {
			return;
		}

		AtomicReference<TapCreateIndexEvent> indexEvent = new AtomicReference<>();
		try {
			List<TapIndex> tapIndices = new ArrayList<>();
			if(unwindProcess) createUnique = false;
			if (!checkCreateUniqueIndexOpen()) createUnique = false;
			TapIndex tapIndex = new TapIndex().unique(createUnique);
			List<TapIndexField> tapIndexFields = new ArrayList<>();
			if (null == updateConditionFields) {
				obsLogger.warn("Table " + tableId + " index fields is null, will not create index automatically");
				return;
			}
			if (updateConditionFields.size() > MAX_INDEX_FIELDS_COUNT) {
				obsLogger.warn("Table " + tableId + " index field exceeds the maximum value of 16, the index will not be created automatically, please create it manually");
				return;
			}
			if (CollectionUtils.isNotEmpty(updateConditionFields)) {
				boolean usePkAsUpdateConditions = usePkAsUpdateConditions(updateConditionFields, tapTable.primaryKeys());
				if (usePkAsUpdateConditions && createdTable) {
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

				List<TapIndex> existsIndexes = queryExistsIndexes(tapTable, tapIndices);
				if(CollectionUtils.isNotEmpty(existsIndexes)){
					existsIndexes.forEach(i -> obsLogger.trace("Table: {} already exists Index: {} and will no longer create index", tableId, i));
					if (existsIndexes.size() == tapIndices.size()) return;
				}
				executeDataFuncAspect(CreateIndexFuncAspect.class, () -> new CreateIndexFuncAspect()
						.table(tapTable)
						.connectorContext(getConnectorNode().getConnectorContext())
						.dataProcessorContext(dataProcessorContext)
						.createIndexEvent(indexEvent.get())
						.start(), createIndexFuncAspect -> PDKInvocationMonitor.invoke(getConnectorNode(),
						PDKMethod.TARGET_CREATE_INDEX,
						() -> createIndexFunction.createIndex(getConnectorNode().getConnectorContext(), tapTable, indexEvent.get()), TAG, buildErrorConsumer(tableId)));
			}
		} catch (Throwable throwable) {
			TapCodeException tapEventException = new TapEventException(TaskTargetProcessorExCode_15.CREATE_INDEX_FAILED, "Table name: " + tableId, throwable)
					.addEvent(indexEvent.get())
					.dynamicDescriptionParameters(tableId, indexEvent.get().getIndexList());
			throwTapCodeException(throwable,tapEventException);
		}
	}
	protected boolean checkCreateUniqueIndexOpen(){
		Node node = getNode();
		if (node instanceof DatabaseNode || node instanceof TableNode) {
			DataParentNode dataParentNode = (DataParentNode) node;
			return !Boolean.FALSE.equals(dataParentNode.getUniqueIndexEnable());
		}
		return true;
	}

	protected void syncIndex(String tableId, TapTable tapTable, List<TapIndex> tapIndexList, boolean autoCreateTable) throws TapEventException {
		long start = System.currentTimeMillis();
		if (!checkSyncIndexOpen()) return;
		if (!autoCreateTable) {
			obsLogger.warn("Table: {} already exists and will no longer synchronize indexes", tableId);
			return;
		}
		CreateIndexFunction createIndexFunction = getConnectorNode().getConnectorFunctions().getCreateIndexFunction();
		if (null == createIndexFunction) {
			obsLogger.warn("Target connector does not support create index and will no longer synchronize indexes");
			return;
		}
		GetTableInfoFunction getTableInfoFunction = getConnectorNode().getConnectorFunctions().getGetTableInfoFunction();
		if (null == getTableInfoFunction) {
			obsLogger.warn("Target connector does not support get table information and will no longer synchronize indexes");
			return;
		}
		QueryIndexesFunction queryIndexesFunction = getConnectorNode().getConnectorFunctions().getQueryIndexesFunction();
		if (null == queryIndexesFunction) {
			obsLogger.warn("Target connector does not support query index and will no longer synchronize indexes");
			return;
		}
		AtomicReference<TapCreateIndexEvent> indexEvent = new AtomicReference<>();
		try {
			//query table info
			TableInfo tableInfo = getTableInfoFunction.getTableInfo(getConnectorNode().getConnectorContext(), tableId);
			if (null != tableInfo) {
				if (null == tableInfo.getNumOfRows()) {
					obsLogger.warn("Table: {} records amount is unknown and will no longer synchronize indexes", tableId);
					return;
				}
				if (tableInfo.getNumOfRows() > CREATE_INDEX_THRESHOLD) {
					obsLogger.warn("Table: {} records amount exceeds the threshold: {} for creating indexes and will no longer synchronize indexes", tableId, CREATE_INDEX_THRESHOLD);
					return;
				}
			} else {
				obsLogger.warn("Table: {} gets table information failed and will no longer synchronize indexes", tableId);
				return;
			}
			List<TapIndex> indexList = new ArrayList<>();
			List<TapIndex> indices = tapIndexList;
			if (null == indices) {
				indices = new ArrayList<>();
			}
			indices.forEach(index -> {
				TapIndex tapIndex = new TapIndex().unique(index.getUnique()).primary(index.getPrimary());
				tapIndex.setIndexFields(index.getIndexFields());
				tapIndex.setName(index.getName());
				tapIndex.setCluster(index.getCluster());
				indexList.add(tapIndex);
			});
			List<TapIndex> existsIndexes = queryExistsIndexes(tapTable, indexList);
			if (CollectionUtils.isNotEmpty(existsIndexes)) {
				existsIndexes.forEach(i -> {
					obsLogger.trace("Table: {} already exists Index: {} and will no longer create index", tableId, i.getName());
					indexList.remove(i);
				});
			}
			if (CollectionUtils.isEmpty(indexList)) {
				obsLogger.trace("Table: {} already exists Index list: {}", tableId, indices);
				return;
			}
			indexList.forEach(index->{
				long currentIndexStart = System.currentTimeMillis();
				indexEvent.set(createIndexEvent(tableId, Collections.singletonList(index)));
				obsLogger.trace("Table: {} will create Index: {}", indexEvent.get().getTableId(), index);
				executeDataFuncAspect(CreateIndexFuncAspect.class, () -> new CreateIndexFuncAspect()
						.table(tapTable)
						.connectorContext(getConnectorNode().getConnectorContext())
						.dataProcessorContext(dataProcessorContext)
						.createIndexEvent(indexEvent.get())
						.start(), createIndexFuncAspect -> PDKInvocationMonitor.invoke(getConnectorNode(),
						PDKMethod.TARGET_CREATE_INDEX,
						() -> createIndexFunction.createIndex(getConnectorNode().getConnectorContext(), tapTable, indexEvent.get()), TAG, buildErrorConsumer(tableId)));
				long currentIndexEnd = System.currentTimeMillis();
				obsLogger.trace("Table: {} create Index: {} successfully, cost {}ms", indexEvent.get().getTableId(), index.getName(), currentIndexEnd - currentIndexStart);
			});
		} catch (Throwable throwable) {
			TapCodeException tapEventException = new TapEventException(TaskTargetProcessorExCode_15.CREATE_INDEX_FAILED, "Table name: " + tableId, throwable)
					.addEvent(indexEvent.get())
					.dynamicDescriptionParameters(tableId, indexEvent.get() != null ? indexEvent.get().getIndexList() : null);
			throwTapCodeException(throwable,tapEventException);
		}
		long end = System.currentTimeMillis();
		obsLogger.trace("Table: {} synchronize indexes completed, cost {}ms totally", tableId, end - start);
	}

	protected List<TapIndex> queryExistsIndexes(TapTable tapTable, List<TapIndex> indexList) throws Throwable {
		// P1-1(TAP-12057): 读回走可复用的 PdkIndexService 忠实读通道（返回全部物理索引，null-safe）；
		// 身份比对仍用既有 tapIndexEquals 循环，行为等价。service 无状态、即用即弃。
		List<TapIndex> physicalIndexes = new PdkIndexService().queryIndexes(getConnectorNode(), tapTable);
		List<TapIndex> existsIndexes = new ArrayList<>();
		for (TapIndex existsIndex : physicalIndexes) {
			// If the index already exists, it will no longer be created; Having the same name is considered as existence; Fields with the same order are also considered to exist
			for (TapIndex tapIndex : indexList) {
				if (tapIndexEquals(existsIndex, tapIndex, true)) {
					existsIndexes.add(tapIndex);
				}
			}
		}
		return existsIndexes;
	}

	protected boolean tapIndexEquals(TapIndex index1, TapIndex index2, boolean compareIndexName) {
		if (null == index1 || null == index2) {
			return false;
		}
		boolean sameDefinition = Boolean.TRUE.equals(index1.getUnique()) == Boolean.TRUE.equals(index2.getUnique());
		if (sameDefinition) {
			List<TapIndexField> indexFields1 = index1.getIndexFields();
			List<TapIndexField> indexFields2 = index2.getIndexFields();
			if (null == indexFields1 || null == indexFields2) {
				sameDefinition = indexFields1 == indexFields2;
			} else if (indexFields1.size() != indexFields2.size()) {
				sameDefinition = false;
			} else {
				for (int i = 0; i < indexFields1.size(); i++) {
					TapIndexField tapIndexField1 = indexFields1.get(i);
					TapIndexField tapIndexField2 = indexFields2.get(i);
					if (!Objects.equals(tapIndexField1.getName(), tapIndexField2.getName())
							|| !Objects.equals(tapIndexField1.getFieldAsc(), tapIndexField2.getFieldAsc())) {
						sameDefinition = false;
						break;
					}
				}
			}
		}
		if (compareIndexName) {
			String name1 = index1.getName();
			String name2 = index2.getName();
			if (null != name1 && name1.equals(name2)) {
				if (!sameDefinition && null != obsLogger) {
					obsLogger.warn("Skip creating index [{}] because an existing index with the same name has a different definition (existing: unique={}, fields={}; target: unique={}, fields={})",
							name1, index1.getUnique(), index1.getIndexFields(), index2.getUnique(), index2.getIndexFields());
				}
				return true;
			}
		}
		return sameDefinition;
	}

	protected boolean checkSyncIndexOpen(){
		Node node = getNode();
		if (node instanceof DatabaseNode || node instanceof TableNode) {
			DataParentNode dataParentNode = (DataParentNode) node;
			if (Boolean.TRUE.equals(dataParentNode.getSyncIndexEnable())) {
				return true;
			}
		}
		return false;
	}

	protected boolean checkSyncForeignKeyOpen(){
		Node node = getNode();
		if (node instanceof DatabaseNode || node instanceof TableNode) {
			DataParentNode dataParentNode = (DataParentNode) node;
			if (Boolean.TRUE.equals(dataParentNode.getSyncForeignKeyEnable())) {
				return true;
			}
		}
		return false;
	}

	protected void clearData(ExistsDataProcessEnum existsDataProcessEnum, String tableId) {
		if (SyncTypeEnum.CDC == syncType || existsDataProcessEnum != ExistsDataProcessEnum.REMOVE_DATE) return;

		AtomicReference<TapClearTableEvent> tapClearTableEvent = new AtomicReference<>();
		try {
			ClearTableFunction clearTableFunction = getConnectorNode().getConnectorFunctions().getClearTableFunction();
			Optional.ofNullable(clearTableFunction).ifPresent(func -> {
				tapClearTableEvent.set(clearTableEvent(tableId));
				if (null != sourceConnection) {
					tapClearTableEvent.get().database(sourceConnection.getDatabase_name());
					tapClearTableEvent.get().schema(sourceConnection.getDatabase_owner());
				}
				executeDataFuncAspect(ClearTableFuncAspect.class, () -> new ClearTableFuncAspect()
						.clearTableEvent(tapClearTableEvent.get())
						.connectorContext(getConnectorNode().getConnectorContext())
						.dataProcessorContext(dataProcessorContext)
						.start(), clearTableFuncAspect ->
						PDKInvocationMonitor.invoke(getConnectorNode(), PDKMethod.TARGET_CLEAR_TABLE, () -> func.clearTable(getConnectorNode().getConnectorContext(), tapClearTableEvent.get()), TAG, buildErrorConsumer(tapClearTableEvent.get().getTableId())));
			});
		} catch (Throwable throwable) {
			TapCodeException tapEventException = new TapEventException(TaskTargetProcessorExCode_15.CLEAR_TABLE_FAILED, "Table name: " + tableId, throwable)
					.addEvent(tapClearTableEvent.get())
					.dynamicDescriptionParameters(tableId);
			throwTapCodeException(throwable,tapEventException);
		}
	}

	protected void dropTable(ExistsDataProcessEnum existsDataProcessEnum, TapTable table, boolean init) {
		if (SyncTypeEnum.CDC == syncType || existsDataProcessEnum != ExistsDataProcessEnum.DROP_TABLE) return;

		AtomicReference<TapDropTableEvent> tapDropTableEvent = new AtomicReference<>();
		final String tableId = table.getId();
		try {
			DropTableFunction dropTableFunction = getConnectorNode().getConnectorFunctions().getDropTableFunction();
			DropPartitionTableFunction dropPartitionTableFunction = getConnectorNode().getConnectorFunctions().getDropPartitionTableFunction();
			final boolean needDropPartitionTable = syncTargetPartitionTableEnable
					&& Objects.nonNull(table.getPartitionInfo())
					&& Objects.nonNull(dropPartitionTableFunction);
			tapDropTableEvent.set(dropTableEvent(tableId));
			if (null != sourceConnection) {
				tapDropTableEvent.get().database(sourceConnection.getDatabase_name());
				tapDropTableEvent.get().schema(sourceConnection.getDatabase_owner());
			}
			masterTableId(tapDropTableEvent.get(), table);
			if (needDropPartitionTable) {
				executeDataFuncAspect(DropTableFuncAspect.class, () -> new DropTableFuncAspect()
						.setInit(init)
						.dropTableEvent(tapDropTableEvent.get())
						.connectorContext(getConnectorNode().getConnectorContext())
						.dataProcessorContext(dataProcessorContext)
						.start(), (dropTableFuncAspect ->
						PDKInvocationMonitor.invoke(getConnectorNode(), PDKMethod.DROP_PARTITION_TABLE_FUNCTION, () ->
									dropPartitionTableFunction.dropTable(
										getConnectorNode().getConnectorContext(),
										tapDropTableEvent.get()),
										TAG,
										buildErrorConsumer(tapDropTableEvent.get().getTableId())))
				);
			} else if (dropTableFunction != null) {
				executeDataFuncAspect(DropTableFuncAspect.class, () -> new DropTableFuncAspect()
						.setInit(init)
						.dropTableEvent(tapDropTableEvent.get())
						.connectorContext(getConnectorNode().getConnectorContext())
						.dataProcessorContext(dataProcessorContext)
						.start(), (dropTableFuncAspect ->
						PDKInvocationMonitor.invoke(getConnectorNode(), PDKMethod.TARGET_DROP_TABLE, () -> dropTableFunction.dropTable(getConnectorNode().getConnectorContext(), tapDropTableEvent.get()), TAG, buildErrorConsumer(tapDropTableEvent.get().getTableId()))));
			} else {
				// only execute start function aspect so that it would be cheated as input
				AspectUtils.executeAspect(new DropTableFuncAspect()
						.dropTableEvent(tapDropTableEvent.get())
						.setInit(init)
						.connectorContext(getConnectorNode().getConnectorContext())
						.dataProcessorContext(dataProcessorContext).state(NewFieldFuncAspect.STATE_START));
			}
		} catch (Throwable throwable) {
			TapCodeException tapCodeException = new TapEventException(TaskTargetProcessorExCode_15.DROP_TABLE_FAILED, "Table name: " + tableId, throwable)
					.addEvent(tapDropTableEvent.get())
					.dynamicDescriptionParameters(tableId);
			throwTapCodeException(throwable,tapCodeException);
		}
	}

	@Nullable
	private ExistsDataProcessEnum getExistsDataProcess(Node<?> node) {
		String existDataProcessMode = null;
		if (node instanceof TableNode) {
			existDataProcessMode = ((TableNode) node).getExistDataProcessMode();
		} else if (node instanceof DatabaseNode) {
			existDataProcessMode = ((DatabaseNode) node).getExistDataProcessMode();
		}
		existDataProcessMode = StringUtils.isNotBlank(existDataProcessMode) ? existDataProcessMode : "keepData";
		return ExistsDataProcessEnum.fromOption(existDataProcessMode);
	}

	@Override
	void processEvents(List<TapEvent> tapEvents) {
		processEvents(tapEvents,true);
	}

	protected void processEvents(List<TapEvent> tapEvents,Boolean isRetry) {
		CpuMemoryCollector.listening(getNode().getId(), tapEvents);
		TapEvent foundDDLEvent = tapEvents.stream().filter(e -> e instanceof TapDDLEvent).findFirst().orElse(null);
		if (null == foundDDLEvent && isWriteGroupByTableEnable()) {
			Map<String, List<TapEvent>> dmlEventsGroupByTableId = new HashMap<>();
			for (TapEvent tapEvent : tapEvents) {
				if (tapEvent instanceof TapRecordEvent) {
					String tableId = getTgtTableNameFromTapEvent(tapEvent);
					List<TapEvent> tapRecordEvents = dmlEventsGroupByTableId.computeIfAbsent(tableId, k -> new ArrayList<>());
					tapRecordEvents.add(tapEvent);
				}
			}
			dmlEventsGroupByTableId.forEach((tableId, tapRecordEvents)-> writeRecord(tapRecordEvents, isRetry));
			if (obsLogger.isDebugEnabled()) {
				StringBuilder logStr = new StringBuilder("Target dispatch record events\n");
				dmlEventsGroupByTableId.forEach((k, v) -> logStr.append(" - ").append(k).append(": ").append(v.size()).append("\n"));
				obsLogger.debug(logStr.toString());
			}
		} else {
			dispatchTapRecordEvents(tapEvents,
					dispatchEntity -> {
						if (dispatchEntity.getCurrentTapEvent() instanceof TapRecordEvent && dispatchEntity.getLastTapEvent() instanceof TapRecordEvent) {
							return !((TapRecordEvent) dispatchEntity.getLastTapEvent()).getTableId().equals(((TapRecordEvent) dispatchEntity.getCurrentTapEvent()).getTableId());
						} else {
							return true;
						}
					},
					events -> {
						TapEvent firstEvent = events.get(0);
						if (firstEvent instanceof TapRecordEvent) {
							writeRecord(events, isRetry);
						} else if (firstEvent instanceof TapDDLEvent) {
							writeDDL(events);
						}
					});
		}
	}

	protected void writeDDL(List<TapEvent> events) {
		List<TapDDLEvent> tapDDLEvents = new ArrayList<>();
		events.forEach(event -> {
			if (event instanceof TapCreateTableEvent) {
				TapCreateTableEvent createTableEvent = (TapCreateTableEvent) event;
				// 当前节点未启用分区表，忽略创建分区子表事件
				if (!syncTargetPartitionTableEnable
						&& createTableEvent.getTable().checkIsSubPartitionTable()) return;
			}
			TapDDLEvent tapDDLEvent = (TapDDLEvent) event;
			tapDDLEvent.setTableId(getTgtTableNameFromTapEvent(tapDDLEvent));
			tapDDLEvents.add(tapDDLEvent);
		});
		for (TapDDLEvent tapDDLEvent : tapDDLEvents) {
			Object result = ddlEventHandlers.handle(tapDDLEvent);
			if (Boolean.TRUE.equals(result)) {
				if (tapDDLEvent instanceof TapAlterFieldAttributesEvent) {
					invalidateDiscoveredTargetField(tapDDLEvent.getTableId(), ((TapAlterFieldAttributesEvent) tapDDLEvent).getFieldName());
				} else if (tapDDLEvent instanceof TapAlterFieldNameEvent) {
					ValueChange<String> change = ((TapAlterFieldNameEvent) tapDDLEvent).getNameChange();
					if (change != null) {
						invalidateDiscoveredTargetField(tapDDLEvent.getTableId(), change.getBefore());
						invalidateDiscoveredTargetField(tapDDLEvent.getTableId(), change.getAfter());
					}
				} else if (tapDDLEvent instanceof TapDropFieldEvent) {
					invalidateDiscoveredTargetField(tapDDLEvent.getTableId(), ((TapDropFieldEvent) tapDDLEvent).getFieldName());
				} else if (tapDDLEvent instanceof TapNewFieldEvent) {
					List<TapField> newFields = ((TapNewFieldEvent) tapDDLEvent).getNewFields();
					if (newFields != null) newFields.forEach(field -> invalidateDiscoveredTargetField(tapDDLEvent.getTableId(), field.getName()));
				} else if (tapDDLEvent instanceof TapCreateTableEvent
						&& !Boolean.TRUE.equals(tapDDLEvent.getInfo(SKIP_TARGET_CREATE_TABLE_INFO_KEY))) {
					invalidateDiscoveredTargetFields(tapDDLEvent.getTableId());
				}
			}
			if (null == result) {
				obsLogger.warn("DDL event: " + tapDDLEvent.getClass().getSimpleName() + " does not supported");
			}
		}
		uploadDagService.compareAndSet(false, true);
	}

	protected boolean executeNewFieldFunction(TapNewFieldEvent tapNewFieldEvent) {
		TapTable tapTable = dataProcessorContext.getTapTableMap().get(tapNewFieldEvent.getTableId());
		if (null == tapTable) {
			throw new TapEventException(TaskTargetProcessorExCode_15.ADD_NEW_FIELD_GET_TAP_TABLE_FAILED, "Table id: " + tapNewFieldEvent.getTableId())
					.addEvent(tapNewFieldEvent)
					.dynamicDescriptionParameters(tapNewFieldEvent.getTableId());
		}
		LinkedHashMap<String, TapField> nameFieldMap = tapTable.getNameFieldMap();
		if (MapUtils.isNotEmpty(nameFieldMap)) {
			List<TapField> newFields = tapNewFieldEvent.getNewFields();
			for (TapField newField : newFields) {
				String fieldName = newField.getName();
				TapField tapField = tapTable.getNameFieldMap().get(fieldName);
				if (null == tapField) {
					throw new TapEventException(TaskTargetProcessorExCode_15.ADD_NEW_FIELD_IS_NULL, "Table id: " + tapNewFieldEvent.getTableId() + ", field name: " + fieldName)
							.addEvent(tapNewFieldEvent)
							.dynamicDescriptionParameters(tapNewFieldEvent.getTableId(),fieldName);
				}
				newField.setDataType(tapTable.getNameFieldMap().get(fieldName).getDataType());
			}
		}
		ConnectorNode connectorNode = getConnectorNode();
		NewFieldFunction function = connectorNode.getConnectorFunctions().getNewFieldFunction();
		PDKMethod pdkMethod = PDKMethod.NEW_FIELD;
		if (null == function) {
			// only execute start function aspect so that it would be cheated as input
			AspectUtils.executeAspect(new NewFieldFuncAspect()
					.newFieldEvent(tapNewFieldEvent)
					.connectorContext(getConnectorNode().getConnectorContext())
					.dataProcessorContext(dataProcessorContext).state(NewFieldFuncAspect.STATE_START));
			obsLogger.warn("PDK connector " + connectorNode.getConnectorContext().getSpecification().getId() + " does not support " + pdkMethod);
			return false;
		}
		try {
			executeDataFuncAspect(NewFieldFuncAspect.class, () -> new NewFieldFuncAspect()
					.newFieldEvent(tapNewFieldEvent)
					.connectorContext(connectorNode.getConnectorContext())
					.dataProcessorContext(dataProcessorContext)
					.start(), (newFieldFuncAspect ->
					PDKInvocationMonitor.invoke(connectorNode, pdkMethod,
							() -> function.newField(connectorNode.getConnectorContext(), tapNewFieldEvent), TAG, buildErrorConsumer(tapTable.getId()))));
		} catch (Exception e) {
			TapCodeException tapEventException = new TapEventException(TaskTargetProcessorExCode_15.ADD_NEW_FIELD_EXECUTE_FAILED, String.format("Execute PDK method: %s", pdkMethod), e)
					.addEvent(tapNewFieldEvent);
			throwTapCodeException(e,tapEventException);
		}
		return true;
	}

	private List<String> executeAlterFieldNameFunction(List<String> fields, ValueChange<String> nameChange) {
		if (null != fields) {
			int idx = fields.indexOf(nameChange.getBefore());
			if (-1 != idx) {
				fields.set(idx, nameChange.getAfter());
			}
		}
		return fields;
	}

	protected boolean executeAlterFieldNameFunction(TapAlterFieldNameEvent tapAlterFieldNameEvent) {
		ValueChange<String> fieldNameChange = tapAlterFieldNameEvent.getNameChange();
		if (null != fieldNameChange && null != fieldNameChange.getBefore()
				&& Objects.equals(fieldNameChange.getBefore(), fieldNameChange.getAfter())) {
			if (null != obsLogger) {
				obsLogger.trace("Skip physical alter field name for table [{}] because target field name [{}] is unchanged",
						tapAlterFieldNameEvent.getTableId(), fieldNameChange.getAfter());
			}
			return true;
		}

		// 字段名变更
		Optional.ofNullable(fieldNameChange
		).ifPresent(nameChange -> {
			// 修改关联字段配置
			updateConditionFieldsMap.computeIfPresent(tapAlterFieldNameEvent.getTableId(), (tableId, updateConditionFields) -> executeAlterFieldNameFunction(updateConditionFields, nameChange));

			// 修改自定义并发写入分区字段
			Optional.ofNullable(concurrentWritePartitionMap)
					.ifPresent(partitionFieldsMap-> partitionFieldsMap.computeIfPresent(tapAlterFieldNameEvent.getTableId(), (tableId, fields) -> executeAlterFieldNameFunction(fields, nameChange)));
		});

		ConnectorNode connectorNode = getConnectorNode();
		AlterFieldNameFunction function = connectorNode.getConnectorFunctions().getAlterFieldNameFunction();
		PDKMethod pdkMethod = PDKMethod.ALTER_FIELD_NAME;
		if (null == function) {
			// only execute start function aspect so that it would be cheated as input
			AspectUtils.executeAspect(new AlterFieldNameFuncAspect()
					.alterFieldNameEvent(tapAlterFieldNameEvent)
					.connectorContext(getConnectorNode().getConnectorContext())
					.dataProcessorContext(dataProcessorContext).state(AlterFieldNameFuncAspect.STATE_START));
			obsLogger.warn("PDK connector " + connectorNode.getConnectorContext().getSpecification().getId() + " does not support " + pdkMethod);
			return false;
		}
		try {
			executeDataFuncAspect(AlterFieldNameFuncAspect.class, () -> new AlterFieldNameFuncAspect()
					.alterFieldNameEvent(tapAlterFieldNameEvent)
					.connectorContext(connectorNode.getConnectorContext())
					.dataProcessorContext(dataProcessorContext)
					.start(), (alterFieldNameFuncAspect) ->
					PDKInvocationMonitor.invoke(connectorNode, PDKMethod.ALTER_FIELD_NAME,
							() -> function.alterFieldName(connectorNode.getConnectorContext(), tapAlterFieldNameEvent),
							TAG, buildErrorConsumer(tapAlterFieldNameEvent.getTableId())));
		} catch (Exception e) {
			TapCodeException tapEventException = new TapEventException(TaskTargetProcessorExCode_15.ALTER_FIELD_NAME_EXECUTE_FAILED, String.format("Execute PDK method: %s", pdkMethod), e)
					.addEvent(tapAlterFieldNameEvent)
					.dynamicDescriptionParameters(tapAlterFieldNameEvent.getNameChange());
			throwTapCodeException(e,tapEventException);
		}
		return true;
	}

	protected boolean executeAlterFieldAttrFunction(TapAlterFieldAttributesEvent tapAlterFieldAttributesEvent) {
		TapTable tapTable = dataProcessorContext.getTapTableMap().get(tapAlterFieldAttributesEvent.getTableId());
		if (null == tapTable) {
			throw new TapEventException(TaskTargetProcessorExCode_15.ALTER_FIELD_ATTR_CANNOT_GET_TAP_TABLE, String.format("Table id: %s", tapAlterFieldAttributesEvent.getTableId()))
					.addEvent(tapAlterFieldAttributesEvent)
					.dynamicDescriptionParameters(tapAlterFieldAttributesEvent.getTableId());
		}
		LinkedHashMap<String, TapField> nameFieldMap = tapTable.getNameFieldMap();
		if (MapUtils.isNotEmpty(nameFieldMap)) {
			if (null != tapAlterFieldAttributesEvent.getDataTypeChange() && StringUtils.isNotBlank(tapAlterFieldAttributesEvent.getDataTypeChange().getAfter())) {
				String fieldName = tapAlterFieldAttributesEvent.getFieldName();
				TapField tapField = nameFieldMap.get(fieldName);
				if (null != tapField) {
					tapAlterFieldAttributesEvent.getDataTypeChange().setAfter(tapField.getDataType());
				}
			}
		}
		ConnectorNode connectorNode = getConnectorNode();
		AlterFieldAttributesFunction function = connectorNode.getConnectorFunctions().getAlterFieldAttributesFunction();
		PDKMethod pdkMethod = PDKMethod.ALTER_FIELD_ATTRIBUTES;
		if (null == function) {
			// only execute start function aspect so that it would be cheated as input
			AspectUtils.executeAspect(new AlterFieldAttributesFuncAspect()
					.alterFieldAttributesEvent(tapAlterFieldAttributesEvent)
					.connectorContext(getConnectorNode().getConnectorContext())
					.dataProcessorContext(dataProcessorContext).state(AlterFieldAttributesFuncAspect.STATE_START));
			obsLogger.warn("PDK connector " + connectorNode.getConnectorContext().getSpecification().getId() + " does not support " + pdkMethod);
			return false;
		}
		try {
			executeDataFuncAspect(AlterFieldAttributesFuncAspect.class, () -> new AlterFieldAttributesFuncAspect()
					.alterFieldAttributesEvent(tapAlterFieldAttributesEvent)
					.connectorContext(connectorNode.getConnectorContext())
					.dataProcessorContext(dataProcessorContext)
					.start(), (alterFieldAttributesFuncAspect ->
					PDKInvocationMonitor.invoke(connectorNode, PDKMethod.ALTER_FIELD_ATTRIBUTES,
							() -> function.alterFieldAttributes(connectorNode.getConnectorContext(), tapAlterFieldAttributesEvent),
							TAG, buildErrorConsumer(tapTable.getId()))));
		} catch (Exception e) {
			TapCodeException tapEventException = new TapEventException(TaskTargetProcessorExCode_15.ALTER_FIELD_ATTR_EXECUTE_FAILED, String.format("Execute PDK method: %s", pdkMethod), e)
					.addEvent(tapAlterFieldAttributesEvent)
					.dynamicDescriptionParameters(tapAlterFieldAttributesEvent.getTableId(),tapAlterFieldAttributesEvent.getFieldName());
			throwTapCodeException(e,tapEventException);
		}
		return true;
	}

	protected boolean executeDropFieldFunction(TapDropFieldEvent tapDropFieldEvent) {
		ConnectorNode connectorNode = getConnectorNode();
		DropFieldFunction function = connectorNode.getConnectorFunctions().getDropFieldFunction();
		PDKMethod pdkMethod = PDKMethod.DROP_FIELD;
		if (null == function) {
			// only execute start function aspect so that it would be cheated as input
			AspectUtils.executeAspect(new DropFieldFuncAspect()
					.dropFieldEvent(tapDropFieldEvent)
					.connectorContext(getConnectorNode().getConnectorContext())
					.dataProcessorContext(dataProcessorContext).state(DropFieldFuncAspect.STATE_START));
			obsLogger.warn("PDK connector " + connectorNode.getConnectorContext().getSpecification().getId() + " does not support " + pdkMethod);
			return false;
		}
		try {
			executeDataFuncAspect(DropFieldFuncAspect.class, () -> new DropFieldFuncAspect()
					.dropFieldEvent(tapDropFieldEvent)
					.connectorContext(connectorNode.getConnectorContext())
					.dataProcessorContext(dataProcessorContext)
					.start(), (dropFieldFuncAspect ->
					PDKInvocationMonitor.invoke(connectorNode, PDKMethod.DROP_FIELD,
							() -> function.dropField(connectorNode.getConnectorContext(), tapDropFieldEvent),
							TAG, buildErrorConsumer(tapDropFieldEvent.getTableId()))));
		} catch (Exception e) {
			TapCodeException tapEventException = new TapEventException(TaskTargetProcessorExCode_15.DROP_FIELD_EXECUTE_FAILED, String.format("Execute PDK method: %s", pdkMethod), e)
					.addEvent(tapDropFieldEvent)
					.dynamicDescriptionParameters(tapDropFieldEvent.getTableId(),tapDropFieldEvent.getFieldName());
			throwTapCodeException(e,tapEventException);
		}
		return true;
	}

	private boolean executeCreateTableFunction(TapCreateTableEvent tapCreateTableEvent) {
		if (Boolean.TRUE.equals(tapCreateTableEvent.getInfo(SKIP_TARGET_CREATE_TABLE_INFO_KEY))) {
			obsLogger.info("Skip physical table creation while retaining model updates, tableName: {}", tapCreateTableEvent.getTableId());
			return true;
		}
		String tgtTableName = getTgtTableNameFromTapEvent(tapCreateTableEvent);
		TapTable tgtTapTable = dataProcessorContext.getTapTableMap().get(tgtTableName);
		return createTable(tgtTapTable, new AtomicBoolean(),false);
	}

	protected boolean executeCreateIndexFunction(TapCreateIndexEvent tapCreateIndexEvent) {
		TapTableMap<String, TapTable> tapTableMap = dataProcessorContext.getTapTableMap();
		String tableId = tapCreateIndexEvent.getTableId();
		if (StringUtils.isBlank(tableId)) {
			throw new TapEventException(TaskTargetProcessorExCode_15.CREATE_INDEX_EVENT_TABLE_ID_EMPTY).addEvent(tapCreateIndexEvent);
		}
		TapTable tapTable = tapTableMap.get(tableId);
		if (null == tapTable) {
			throw new TapEventException(TaskTargetProcessorExCode_15.CREATE_INDEX_TABLE_NOT_FOUND, String.format("Table id: %s", tableId))
					.addEvent(tapCreateIndexEvent)
					.dynamicDescriptionParameters(tableId);
		}
		CreateIndexFunction createIndexFunction = getConnectorNode().getConnectorFunctions().getCreateIndexFunction();
		if (null == createIndexFunction) {
			return false;
		}
		List<TapIndex> existsIndexes;
		try {
			existsIndexes = queryExistsIndexes(tapTable, tapCreateIndexEvent.getIndexList());
		} catch (Throwable e) {
			throw new TapEventException(TaskTargetProcessorExCode_15.CREATE_INDEX_QUERY_EXISTS_INDEX_FAILED, e)
					.addEvent(tapCreateIndexEvent);
		}
		if (CollectionUtils.isNotEmpty(existsIndexes)) {
			existsIndexes.forEach(tapCreateIndexEvent.getIndexList()::remove);
		}
		if (CollectionUtils.isEmpty(tapCreateIndexEvent.getIndexList())) {
			return true;
		}

		try {
			executeDataFuncAspect(CreateIndexFuncAspect.class, () -> new CreateIndexFuncAspect()
					.table(tapTable)
					.connectorContext(getConnectorNode().getConnectorContext())
					.dataProcessorContext(dataProcessorContext)
					.createIndexEvent(tapCreateIndexEvent)
					.start(), createIndexFuncAspect -> PDKInvocationMonitor.invoke(getConnectorNode(),
					PDKMethod.TARGET_CREATE_INDEX,
					() -> createIndexFunction.createIndex(getConnectorNode().getConnectorContext(), tapTable, tapCreateIndexEvent), TAG, buildErrorConsumer(tableId)));
		} catch (Exception e) {
			Throwable matched = CommonUtils.matchThrowable(e, TapCodeException.class);
			if (null != matched) {
				throw (TapCodeException) matched;
			}else {
				throw new TapEventException(TaskTargetProcessorExCode_15.CREATE_INDEX_FAILED, String.format("Execute PDK method: %s", PDKMethod.TARGET_CREATE_INDEX), e)
						.addEvent(tapCreateIndexEvent)
						.dynamicDescriptionParameters(tableId,tapCreateIndexEvent.getIndexList());
			}
		}
		return true;
	}
	protected boolean executeTruncateFunction(TapClearTableEvent tapClearTableEvent) {
		try {
			ClearTableFunction clearTableFunction = getConnectorNode().getConnectorFunctions().getClearTableFunction();
			Optional.ofNullable(clearTableFunction).ifPresent(func -> {
				executeDataFuncAspect(TruncateTableFuncAspect.class, () -> new TruncateTableFuncAspect()
						.truncateTableEvent(tapClearTableEvent)
						.connectorContext(getConnectorNode().getConnectorContext())
						.dataProcessorContext(dataProcessorContext)
						.start(), truncateTableFuncAspect ->
						PDKInvocationMonitor.invoke(getConnectorNode(), PDKMethod.TARGET_CLEAR_TABLE, () -> func.clearTable(getConnectorNode().getConnectorContext(), tapClearTableEvent), TAG, buildErrorConsumer(tapClearTableEvent.getTableId())));
			});
		} catch (Throwable throwable) {
			TapCodeException tapEventException = new TapEventException(TaskTargetProcessorExCode_15.CLEAR_TABLE_FAILED, "Table name: " + tapClearTableEvent.getTableId(), throwable)
					.addEvent(tapClearTableEvent)
					.dynamicDescriptionParameters(tapClearTableEvent.getTableId());
			throwTapCodeException(throwable,tapEventException);
		}
		return true;
	}

	protected void writeRecord(List<TapEvent> events, boolean isRetry) {
		if (isClosed()) {
			return;
		}
		CpuMemoryCollector.listening(getNode().getId(), events);
		List<TapRecordEvent> tapRecordEvents = new ArrayList<>();
		events.forEach(event -> tapRecordEvents.add((TapRecordEvent) event));
		TapRecordEvent firstEvent = tapRecordEvents.get(0);
		String tableId = firstEvent.getTableId();
		String tgtTableName = getTgtTableNameFromTapEvent(firstEvent);
		if (StringUtils.isBlank(tgtTableName)) {
			throw new TapEventException(TaskTargetProcessorExCode_15.WRITE_RECORD_GET_TARGET_TABLE_NAME_FAILED, String.format("Source table id: %s", tableId)).addEvent(firstEvent).dynamicDescriptionParameters(tableId);
		}
		TapTable tapTable = dataProcessorContext.getTapTableMap().get(tgtTableName);
        // 跳过错误表
        if (skipErrorTable.isSkipped(tapTable.getAncestorsName())) return;

		handleTapTablePrimaryKeys(tapTable);
		events.forEach(this::addPropertyForMergeEvent);

		tapRecordEvents.forEach(t -> {
			removeNotSupportFields(t, tapTable.getId());
		});
		ConnectorNode connectorNode = getConnectorNode();
		if (null == connectorNode) {
            if (isClosed()) {
                return;
            }
			throw new NodeException("Node is stopped, need to exit write_record").context(getDataProcessorContext());
		}
		WritePolicyService currentWritePolicyService = writePolicyService;
		WriteRecordFunction writeRecordFunction = connectorNode.getConnectorFunctions().getWriteRecordFunction();
		PDKMethodInvoker pdkMethodInvoker = isRetry ? createPdkMethodInvoker() : null;
		if (writeRecordFunction != null) {
			logger.debug("Write {} of record events, {}", tapRecordEvents.size(), LoggerUtils.targetNodeMessage(connectorNode));
			try {
				executeDataFuncAspect(WriteRecordFuncAspect.class, () -> {

					TapTable tapTableForObs = tapTable;
					if (firstEvent.getPartitionMasterTableId() != null) {
						tapTableForObs = partitionTapTables.computeIfAbsent(firstEvent.getPartitionMasterTableId(), key -> {
							TapTable cloneObj = new TapTable();
							BeanUtils.copyProperties(tapTable, cloneObj);
							cloneObj.setId(key);
							TapTableMap<String, TapTable> tapTableMap = dataProcessorContext.getTapTableMap();
							String ancestorsName = tapTableMap.containsKey(firstEvent.getPartitionMasterTableId()) ?
									tapTableMap.get(firstEvent.getPartitionMasterTableId()).getAncestorsName() : null;
							if (ancestorsName == null)
								ancestorsName = tapTable.getAncestorsName() != null ? tapTable.getAncestorsName() : key;
							cloneObj.setName(ancestorsName);
							return cloneObj;
						});
					}

					return new WriteRecordFuncAspect()
							.recordEvents(tapRecordEvents)
							.table(tapTableForObs)
							.connectorContext(connectorNode.getConnectorContext())
							.dataProcessorContext(dataProcessorContext)
							.start();
				}, writeRecordFuncAspect -> {
						final AtomicInteger committedChunkOffset = new AtomicInteger(0);
						CommonUtils.AnyError writeRunnable = () -> {
											if (isClosed()) {
												return;
											}

											if (!assertConnectorNodeActive(connectorNode, pdkMethodInvoker)) return;
											TaskThrottleRuntime throttleRuntime = null;
											String throttleTargetNodeId = "";
											ThrottlePhase throttlePhase = null;
											try {
												throttleRuntime = TaskThrottleRuntimeRegistry.resolve(dataProcessorContext);
												if (throttleRuntime == null) {
													writeTargetChunkWithAspects(
															connectorNode, writeRecordFunction, currentWritePolicyService,
															tapTable, tapRecordEvents, pdkMethodInvoker, writeRecordFuncAspect);
												} else if (Boolean.TRUE.equals(TARGET_THROTTLE_PRE_ADMITTED.get())) {
													if (throttleRuntime.isFenced()) {
														throw throttleRuntime.buildFencedException("Target write");
													}
													try (TaskThrottleRuntime.ActiveWriterHandle writerHandle =
															throttleRuntime.trackActiveTargetWriter(resolveThrottleTargetNodeId())) {
														writeTargetChunkWithAspects(
																connectorNode, writeRecordFunction, currentWritePolicyService,
																tapTable, tapRecordEvents, pdkMethodInvoker, writeRecordFuncAspect);
													}
												} else {
													int alreadyCommitted = committedChunkOffset.get();
													if (alreadyCommitted >= tapRecordEvents.size()) {
														return;
													}
													List<TapRecordEvent> remainingEvents = alreadyCommitted == 0
															? tapRecordEvents
															: new ArrayList<>(tapRecordEvents.subList(alreadyCommitted, tapRecordEvents.size()));
													throttlePhase = resolveTargetThrottlePhase(firstEvent);
													Node<?> currentNode = getNode();
													String rawNodeId = currentNode != null ? currentNode.getId() : null;
													throttleTargetNodeId = rawNodeId != null ? rawNodeId : "";
													String targetEndpointId = TaskThrottleRuntimeRegistry.resolveEndpointId(dataProcessorContext, currentNode);
													throttleRuntime.executeTargetWriteChunked(
															throttleTargetNodeId,
															targetEndpointId,
															throttlePhase,
															remainingEvents,
															e -> (e instanceof TapRecordEvent rec && rec.getTableId() != null) ? rec.getTableId() : tapTable.getId(),
															isRetry,
															() -> !isRunning(),
															chunk -> {
																writeTargetChunkWithAspects(
																		connectorNode, writeRecordFunction, currentWritePolicyService,
																		tapTable, chunk, pdkMethodInvoker, writeRecordFuncAspect);
																committedChunkOffset.addAndGet(chunk.size());
															}
													);
												}
											} catch (TaskThrottleRuntime.ThrottleRunFencedException fencedEx) {
												if (pdkMethodInvoker != null) {
													pdkMethodInvoker.cancelRetry();
												}
												errorHandle(fencedEx, fencedEx.getMessage());
												throw fencedEx;
											} catch (TaskThrottleRuntime.ThrottleWriteCancelledException cancelledEx) {
												if (pdkMethodInvoker != null) {
													pdkMethodInvoker.cancelRetry();
												}
												throw cancelledEx;
											} catch (Exception e) {
												if (pdkMethodInvoker != null && pdkMethodInvoker.isEnableSkipErrorEvent()) {
													throw e;
												}
                                                if (skipErrorTable.skipTable(tapTable.getAncestorsName(), e, () -> SkipErrorTableReportVo.create()
                                                    .sourceTableName(tapTable.getAncestorsName())
                                                    .targetTableName(tapTable.getName())
                                                    .skipStage(Optional.ofNullable(firstEvent.getInfo())
                                                        .map(m -> m.get(TapRecordEvent.INFO_KEY_SYNC_STAGE))
                                                        .map(Object::toString)
                                                        .orElse(null))
                                                    .cdcDate(firstEvent.getTime())
                                                    .errorCode(Optional.of(e)
                                                        .map(ex -> (ex instanceof TapCodeException codeEx) ? codeEx.getCode() : null)
                                                        .map(exCode -> {
                                                            ErrorCodeEntity errorCodeEntity = ErrorCodeConfig.getInstance().getErrorCode(exCode);
                                                            if (null == errorCodeEntity) {
                                                                return exCode;
                                                            }
                                                            return errorCodeEntity.fullErrorCode();
                                                        }).orElse(null))
                                                    .errorMessage(ErrorUtil.getStackString(e)))
                                                ) {
                                                    if (throttleRuntime != null) {
                                                        throttleRuntime.clearTargetWaiting(throttleTargetNodeId, throttlePhase);
                                                    }
                                                    return;
                                                }

												Throwable matched = CommonUtils.matchThrowable(e, TapCodeException.class);
												if (null != matched) {
													if (matched instanceof TapPdkBaseException) {
														((TapPdkBaseException) matched).setTableName(tapTable.getId());
													}else if(matched instanceof TapPdkRunnerUnknownException){
														((TapPdkRunnerUnknownException) matched).setTableName(tapTable.getId());
													}
													throw matched;
												}else {
													throw new TapCodeException(TaskTargetProcessorExCode_15.WRITE_RECORD_COMMON_FAILED, String.format("Execute PDK method: %s, tableName: %s", PDKMethod.TARGET_WRITE_RECORD, tapTable.getId()), e);
												}
											}
										};
						if (isRetry) {
							PDKInvocationMonitor.invoke(connectorNode, PDKMethod.TARGET_WRITE_RECORD,
									pdkMethodInvoker.runnable(writeRunnable));
						} else {
							PDKInvocationMonitor.invoke(connectorNode, PDKMethod.TARGET_WRITE_RECORD,
									writeRunnable, TAG);
						}
				});
                if (!isClosed()) {
                    syncMetricCollector.log(tapRecordEvents);
                }
			} finally {
				if (pdkMethodInvoker != null) {
					removePdkMethodInvoker(pdkMethodInvoker);
				}
			}
		} else {
			throw new TapCodeException(TaskTargetProcessorExCode_15.WRITE_RECORD_PDK_NONSUPPORT, String.format("PDK connector id: %s", connectorNode.getConnectorContext().getSpecification().getId()));
		}
	}

	private static final ThreadLocal<Boolean> TARGET_THROTTLE_PRE_ADMITTED = new ThreadLocal<>();

	protected ThrottlePhase resolveTargetThrottlePhase(TapRecordEvent event) {
		Object stageObj = event == null ? null : event.getInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE);
		if (stageObj != null) {
			String stage = String.valueOf(stageObj).trim();
			if ("CDC".equalsIgnoreCase(stage)) {
				return ThrottlePhase.CDC;
			}
			if ("INITIAL_SYNC".equalsIgnoreCase(stage) || "FULL".equalsIgnoreCase(stage)) {
				return ThrottlePhase.FULL;
			}
		}
		return isInCdc() ? ThrottlePhase.CDC : ThrottlePhase.FULL;
	}

	private void writeTargetChunkWithAspects(
			ConnectorNode connectorNode,
			WriteRecordFunction writeRecordFunction,
			WritePolicyService currentWritePolicyService,
			TapTable tapTable,
			List<TapRecordEvent> batchToWrite,
			PDKMethodInvoker pdkMethodInvoker,
			WriteRecordFuncAspect writeRecordFuncAspect) throws Exception {
		Consumer<WriteListResult<TapRecordEvent>> resultConsumer = writeListResult -> {
			if (obsLogger != null && obsLogger.isDebugEnabled() && writeListResult != null) {
				Map<TapRecordEvent, Throwable> errorMap = writeListResult.getErrorMap();
				if (MapUtils.isNotEmpty(errorMap)) {
					for (Map.Entry<TapRecordEvent, Throwable> tapRecordEventThrowableEntry : errorMap.entrySet()) {
						Throwable recordErr = tapRecordEventThrowableEntry.getValue();
						String errMsg = recordErr != null ? recordErr.getMessage() : null;
						String errorRecordMsg = errMsg + "\n - Error record: " + tapRecordEventThrowableEntry.getKey()
								+ "\n - Stack trace: " + Log4jUtil.getStackString(recordErr);
						obsLogger.debug(errorRecordMsg);
					}
				}
			}
			if (writeRecordFuncAspect != null) {
				AspectUtils.accept(writeRecordFuncAspect.state(WriteRecordFuncAspect.STATE_WRITING).getConsumers(), batchToWrite, writeListResult);
			}
			if (logger.isDebugEnabled()) {
				logger.debug("Wrote {} of record events, {}", batchToWrite.size(), LoggerUtils.targetNodeMessage(connectorNode));
			}
		};

		AspectUtils.executeAspect(SkipErrorDataAspect.class, () -> new SkipErrorDataAspect()
				.dataProcessorContext(dataProcessorContext)
				.tapTable(tapTable)
				.tapRecordEvents(batchToWrite)
				.pdkMethodInvoker(pdkMethodInvoker)
				.writeOneFunction(subTapRecordEvents -> {
					writeRecordWithPolicyControl(
							currentWritePolicyService,
							connectorNode,
							tapTable.getId(),
							subTapRecordEvents,
							writeRecords -> {
								writeRecordFunction.writeRecord(connectorNode.getConnectorContext(), writeRecords, tapTable, resultConsumer);
								return null;
							}
					);
					return null;
				}));
		if (pdkMethodInvoker == null || !pdkMethodInvoker.isEnableSkipErrorEvent()) {
			try {
				writeRecordWithPolicyControl(
						currentWritePolicyService,
						connectorNode,
						tapTable.getId(),
						batchToWrite,
						writeRecords -> {
							writeRecordFunction.writeRecord(connectorNode.getConnectorContext(), writeRecords, tapTable, resultConsumer);
							return null;
						}
				);
			} catch (Exception ex) {
				throw ex;
			} catch (Error err) {
				throw err;
			} catch (Throwable t) {
				throw new RuntimeException(t);
			}
		}
	}

	private void writeRecordWithPolicyControl(
			WritePolicyService policyService,
			ConnectorNode connectorNode,
			String tableId,
			List<TapRecordEvent> tapRecordEvents,
			ThrowableFunction<Void, List<TapRecordEvent>, Throwable> writePolicyRunner
	) throws Throwable {
		if (!assertConnectorNodeActive(connectorNode, null)) return;
		if (policyService instanceof PDkNodeInsertRecordPolicyService) {
			((PDkNodeInsertRecordPolicyService) policyService).writeRecordWithPolicyControl(connectorNode, tableId, tapRecordEvents, writePolicyRunner);
		} else {
			policyService.writeRecordWithPolicyControl(tableId, tapRecordEvents, writePolicyRunner);
		}
	}

	private boolean assertConnectorNodeActive(ConnectorNode connectorNode, PDKMethodInvoker pdkMethodInvoker) {
		if (null == connectorNode || connectorNode != getConnectorNode()) {
			if (null != pdkMethodInvoker) {
				pdkMethodInvoker.cancelRetry();
			}
			return false;
		}
		return true;
	}

	private void addPropertyForMergeEvent(TapEvent tapEvent) {
		if (null == tapEvent) return;
		Object info = tapEvent.getInfo(MergeInfo.EVENT_INFO_KEY);
		if (!(info instanceof MergeInfo)) return;
		MergeInfo mergeInfo = (MergeInfo) info;
		MergeTableProperties currentProperty = mergeInfo.getCurrentProperty();
		if (null == currentProperty) return;
		if (null == currentProperty.getMergeType()) {
			currentProperty.setMergeType(MergeTableProperties.MergeType.valueOf(writeStrategy));
		}
		if (currentProperty.getMergeType() == MergeTableProperties.MergeType.appendWrite) return;
		final String tgtTableName = getTgtTableNameFromTapEvent(tapEvent);
		List<String> updateConditionFields = updateConditionFieldsMap.get(tgtTableName);
		if (CollectionUtils.isEmpty(updateConditionFields)) return;
		if (CollectionUtils.isEmpty(currentProperty.getJoinKeys())) {
			List<Map<String, String>> joinKeys = new ArrayList<>();
			for (String updateConditionField : updateConditionFields) {
				HashMap<String, String> joinKey = new HashMap<>();
				joinKey.put("source", updateConditionField);
				joinKey.put("target", updateConditionField);
				joinKeys.add(joinKey);
			}
			currentProperty.setJoinKeys(joinKeys);
		}
	}

	@Override
	void transactionBegin() {
		ConnectorNode connectorNode = getConnectorNode();
		if (null == connectorNode) {
			return;
		}
		ConnectorFunctions connectorFunctions = connectorNode.getConnectorFunctions();
		TransactionBeginFunction transactionBeginFunction = connectorFunctions.getTransactionBeginFunction();
		PDKInvocationMonitor.invoke(connectorNode, PDKMethod.TRANSACTION_BEGIN,
				() -> transactionBeginFunction.begin(connectorNode.getConnectorContext()), TAG);
		super.transactionBegin();
	}

	@Override
	void transactionCommit() {
		ConnectorNode connectorNode = getConnectorNode();
		if (null == connectorNode) {
			return;
		}
		ConnectorFunctions connectorFunctions = connectorNode.getConnectorFunctions();
		TransactionCommitFunction transactionCommitFunction = connectorFunctions.getTransactionCommitFunction();
		PDKInvocationMonitor.invoke(connectorNode, PDKMethod.TRANSACTION_COMMIT,
				() -> transactionCommitFunction.commit(connectorNode.getConnectorContext()), TAG);
		super.transactionCommit();
	}

	@Override
	void transactionRollback() {
		ConnectorNode connectorNode = getConnectorNode();
		if (null == connectorNode) {
			return;
		}
		ConnectorFunctions connectorFunctions = connectorNode.getConnectorFunctions();
		TransactionRollbackFunction transactionRollbackFunction = connectorFunctions.getTransactionRollbackFunction();
		PDKInvocationMonitor.invoke(connectorNode, PDKMethod.TRANSACTION_ROLLBACK,
				() -> transactionRollbackFunction.rollback(connectorNode.getConnectorContext()), TAG);
		super.transactionRollback();
	}

	@Override
	void processExactlyOnceWriteCache(List<TapdataEvent> tapdataEvents, List<TapEvent> tapEvents, boolean isSQLMode) {
		ConnectorNode connectorNode = getConnectorNode();
		if (null == connectorNode) {
			return;
		}
		ConnectorFunctions connectorFunctions = connectorNode.getConnectorFunctions();
		WriteRecordFunction writeRecordFunction = connectorFunctions.getWriteRecordFunction();
		PDKMethodInvoker pdkMethodInvoker = createPdkMethodInvoker();
		try {
			// 收集所有 insert 形式的 cache 事件，按 after.TABLE_NAME 分组，将每组的 EXACTLY_ONCE_ID
			// 用制表符拼接后压缩，合并为单条 cache 事件，从而显著减少 cache 表写入条数
			List<TapInsertRecordEvent> rawCacheEvents = tapdataEvents.parallelStream()
					.map(TapdataEvent::getExactlyOnceWriteCache)
					.filter(Objects::nonNull)
					.filter(e -> MapUtils.isNotEmpty(e.getAfter()))
					.toList();
			Map<String, List<TapInsertRecordEvent>> groupedByTable = rawCacheEvents.stream()
					.collect(Collectors.groupingBy(
							e -> String.valueOf(e.getAfter().get(ExactlyOnceUtil.TABLE_NAME_COL_NAME)),
							LinkedHashMap::new,
							Collectors.toList()));
			List<TapRecordEvent> tapRecordEvents = new ArrayList<>(groupedByTable.size());
			String nodeId = getNode().getId().replace("-", "");
			String exactlyOnceTableName = ExactlyOnceUtil.EXACTLY_ONCE_CACHE_TABLE_NAME + (isSQLMode ? "" : "_" + nodeId);
			for (Map.Entry<String, List<TapInsertRecordEvent>> entry : groupedByTable.entrySet()) {
				String tableName = entry.getKey();
				List<TapInsertRecordEvent> group = entry.getValue();
				String joinedIds = group.stream()
						.map(e -> String.valueOf(e.getAfter().get(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME)))
						.collect(Collectors.joining("\t"));
				String compressedIds;
				try {
					compressedIds = StringCompression.compressV2(joinedIds);
				} catch (IOException ioe) {
					throw new TapCodeException(TapExactlyOnceWriteExCode_22.WRITE_CACHE_FAILED,
							"Compress exactly-once IDs failed for table: " + tableName, ioe);
				}
				Map<String, Object> firstAfter = group.get(0).getAfter();
				long maxTs = group.stream()
						.mapToLong(e -> {
							Object ts = e.getAfter().get(ExactlyOnceUtil.TIMESTAMP_COL_NAME);
							return ts instanceof Number ? ((Number) ts).longValue() : 0L;
						})
						.max().orElse(System.currentTimeMillis());
				Map<String, Object> after = new HashMap<>();
				after.put(ExactlyOnceUtil.UUID_ID, UUID.randomUUID().toString().replace("-", ""));
				after.put(ExactlyOnceUtil.NODE_ID_COL_NAME, firstAfter.get(ExactlyOnceUtil.NODE_ID_COL_NAME));
				after.put(ExactlyOnceUtil.TABLE_NAME_COL_NAME, tableName);
				after.put(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME, compressedIds);
				after.put(ExactlyOnceUtil.TIMESTAMP_COL_NAME, maxTs);
				tapRecordEvents.add(insertRecordEvent(after, exactlyOnceTableName));
			}
			preAdmitExactlyOnceTargetWrite(tapEvents, pdkMethodInvoker);
			PDKInvocationMonitor.invoke(connectorNode, PDKMethod.TARGET_WRITE_RECORD,
					pdkMethodInvoker.runnable(() -> {
								TaskThrottleRuntime activeRuntime = TaskThrottleRuntimeRegistry.resolve(dataProcessorContext);
								TARGET_THROTTLE_PRE_ADMITTED.set(Boolean.TRUE);
								try (TaskThrottleRuntime.ActiveWriterHandle writerHandle = activeRuntime != null
										? activeRuntime.trackActiveTargetWriter(resolveThrottleTargetNodeId())
										: null) {
									if (activeRuntime != null && activeRuntime.isFenced()) {
										TaskThrottleRuntime.ThrottleRunFencedException fencedEx =
												activeRuntime.buildFencedException("Target write");
										pdkMethodInvoker.cancelRetry();
										errorHandle(fencedEx, fencedEx.getMessage());
										throw fencedEx;
									}
									if (activeRuntime != null && activeRuntime.isClosed()) {
										pdkMethodInvoker.cancelRetry();
										throw new TaskThrottleRuntime.ThrottleWriteCancelledException(
												"Target exactly-once transaction cancelled because throttle runtime is closing");
									}
									try {
										transactionBegin();
										ensureExactlyOnceWriteRunning();
										processEvents(tapEvents,false);
										ensureExactlyOnceWriteRunning();
										if (activeRuntime != null && activeRuntime.isFenced()) {
											throw activeRuntime.buildFencedException("Target exactly-once cache write");
										}
										writeRecordFunction.writeRecord(
												connectorNode.getConnectorContext(),
												tapRecordEvents,
												dataProcessorContext.getTapTableMap().get(exactlyOnceTableName),
												result -> {
													Map<TapRecordEvent, Throwable> errorMap = result.getErrorMap();
													if (MapUtils.isNotEmpty(errorMap)) {
														Iterator<Map.Entry<TapRecordEvent, Throwable>> iterator = errorMap.entrySet().iterator();
														Map.Entry<TapRecordEvent, Throwable> next = iterator.next();
														throw new TapCodeException(TapExactlyOnceWriteExCode_22.WRITE_CACHE_FAILED, "First error cache record: " + next.getKey(), next.getValue());
													}
												});
										ensureExactlyOnceWriteRunning();
										if (activeRuntime != null && activeRuntime.isFenced()) {
											throw activeRuntime.buildFencedException("Target exactly-once commit");
										}
										transactionCommit();
									} catch (Exception e) {
										try {
											transactionRollback();
										} catch (Exception rollbackError) {
											e.addSuppressed(rollbackError);
										}
										if (e instanceof ExactlyOnceWriteCancelledException && e.getSuppressed().length == 0) {
											throw e;
										}
										if (e instanceof TaskThrottleRuntime.ThrottleRunFencedException fencedEx) {
											pdkMethodInvoker.cancelRetry();
											errorHandle(fencedEx, fencedEx.getMessage());
											throw fencedEx;
										}
										if (e instanceof TaskThrottleRuntime.ThrottleWriteCancelledException && e.getSuppressed().length == 0) {
											pdkMethodInvoker.cancelRetry();
											throw e;
										}
										throwTapCodeException(e, new TapCodeException(TapExactlyOnceWriteExCode_22.WRITE_CACHE_FAILED, e));
									}
								} finally {
									TARGET_THROTTLE_PRE_ADMITTED.remove();
								}
							}
					));
		} finally {
			removePdkMethodInvoker(pdkMethodInvoker);
		}
	}

	private String resolveThrottleTargetNodeId() {
		Node<?> currentNode = getNode();
		String rawNodeId = currentNode != null ? currentNode.getId() : null;
		return rawNodeId != null ? rawNodeId : "";
	}

	private void preAdmitExactlyOnceTargetWrite(List<TapEvent> tapEvents, PDKMethodInvoker pdkMethodInvoker) {
		TaskThrottleRuntime throttleRuntime = TaskThrottleRuntimeRegistry.resolve(dataProcessorContext);
		if (throttleRuntime == null || tapEvents == null || tapEvents.isEmpty()) {
			return;
		}
		List<TapRecordEvent> businessRecords = new ArrayList<>();
		for (TapEvent event : tapEvents) {
			if (event instanceof TapRecordEvent rec) {
				businessRecords.add(rec);
			}
		}
		if (businessRecords.isEmpty()) {
			return;
		}
		ThrottlePhase phase = resolveTargetThrottlePhase(businessRecords.get(0));
		Node<?> currentNode = getNode();
		String rawNodeId = currentNode != null ? currentNode.getId() : null;
		String targetNodeId = rawNodeId != null ? rawNodeId : "";
		String targetEndpointId = TaskThrottleRuntimeRegistry.resolveEndpointId(dataProcessorContext, currentNode);
		try {
			throttleRuntime.admitTargetAtomicWriteBeforeTransaction(
					targetNodeId,
					targetEndpointId,
					phase,
					businessRecords,
					e -> (e instanceof TapRecordEvent rec && rec.getTableId() != null) ? rec.getTableId() : "",
					() -> !isRunning());
		} catch (TaskThrottleRuntime.ThrottleRunFencedException fencedEx) {
			if (pdkMethodInvoker != null) {
				pdkMethodInvoker.cancelRetry();
			}
			errorHandle(fencedEx, fencedEx.getMessage());
			throw fencedEx;
		} catch (TaskThrottleRuntime.ThrottleWriteCancelledException cancelledEx) {
			if (pdkMethodInvoker != null) {
				pdkMethodInvoker.cancelRetry();
			}
			throw cancelledEx;
		}
	}

	private void ensureExactlyOnceWriteRunning() {
		// Connectors may return a partially written batch when their alive supplier turns false.
		// Never commit that batch, or its cache, after a stop/cancel has been observed.
		if (!isRunning() || Thread.currentThread().isInterrupted()) {
			throw new ExactlyOnceWriteCancelledException();
		}
	}

	@Override
	protected boolean eventExactlyOnceWriteCheckExists(TapdataEvent tapdataEvent) {
		if (null == tapdataEvent) return false;
		if (null == tapdataEvent.getExactlyOnceWriteCache() || null == tapdataEvent.getExactlyOnceWriteCache().getAfter()) return false;
		return exactlyOnceCache.contains(String.valueOf(tapdataEvent.getExactlyOnceWriteCache().getAfter().get(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME)));
	}

	@Override
	public void doClose() throws TapCodeException {
		if (null != closed) {
			closed.set(true);
		}
		try {
			super.doClose();
		} finally {
			CommonUtils.ignoreAnyError(() -> {
				if (MapUtils.isNotEmpty(exactlyOncePdkMethodInvokerMap)) {
					for (PDKMethodInvoker pdkMethodInvoker : exactlyOncePdkMethodInvokerMap.values()) {
						if (null == pdkMethodInvoker) continue;
						pdkMethodInvoker.cancelRetry();
					}
					exactlyOncePdkMethodInvokerMap.clear();
					exactlyOncePdkMethodInvokerMap = null;
				}
			}, TAG);
		}
	}

	@Override
	protected void updateDAG(TapdataEvent tapdataEvent) {
		super.updateDAG(tapdataEvent);
		final TapEvent tapEvent = tapdataEvent.getTapEvent();
		if (tapEvent instanceof TapAlterFieldNameEvent) {
			TapAlterFieldNameEvent tapAlterFieldNameEvent = (TapAlterFieldNameEvent) tapEvent;
			String tableName = (getNode() instanceof TableNode)
					? ((TableNode) getNode()).getTableName()
					: tapAlterFieldNameEvent.getTableId();

			// 更新任务配置
			Optional.ofNullable(dataProcessorContext.getTaskDto()
			).map(TaskDto::getDag
			).map(dag -> dag.getNode(getNode().getId())
			).ifPresent(node -> {
				if (node instanceof DataParentNode) {
					((DataParentNode<?>) node).setConcurrentWritePartitionMap(concurrentWritePartitionMap);
				}

				if (node instanceof DatabaseNode) {
					((DatabaseNode) node).setUpdateConditionFieldMap(updateConditionFieldsMap);
				} else if (node instanceof TableNode) {
					((TableNode) node).setUpdateConditionFields(updateConditionFieldsMap.get(tableName));
				}
			});
		}

	}

	@Override
	protected void processConnectorAfterSnapshot(TapTable tapTable) {
		if (null == tapTable) {
			return;
		}
		ConnectorNode connectorNode = this.getConnectorNode();
		if (null == connectorNode) {
			return;
		}
		ConnectorFunctions connectorFunctions = connectorNode.getConnectorFunctions();
		if (null == connectorFunctions) {
			return;
		}
		AfterInitialSyncFunction afterInitialSyncFunction = connectorFunctions.getAfterInitialSyncFunction();
		if (null == afterInitialSyncFunction) {
			return;
		}
		try {
			afterInitialSyncFunction.afterInitialSync(connectorNode.getConnectorContext(), tapTable);
		} catch (Throwable e) {
			TapCodeException tapCodeException = new TapCodeException(TaskTargetProcessorExCode_15.PROCESS_CONNECTOR_AFTER_SNAPSHOT, e)
					.dynamicDescriptionParameters(tapTable.getId(), e.getMessage());
			errorHandle(tapCodeException);
		}
	}
}
