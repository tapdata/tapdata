package io.tapdata.flow.engine.V2.monitor.impl;

import com.tapdata.constant.ExecutorUtil;
import com.tapdata.constant.Log4jUtil;
import com.tapdata.entity.Connections;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.Runnable.LoadSchemaRunner;
import io.tapdata.exception.TapCodeException;
import io.tapdata.error.TaskProcessorExCode_11;
import io.tapdata.pdk.core.utils.CommonUtils;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.partition.TapPartition;
import io.tapdata.entity.schema.partition.TapSubPartitionTableInfo;
import io.tapdata.entity.utils.cache.Entry;
import io.tapdata.entity.utils.cache.Iterator;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.apis.functions.connection.GetTableNamesFunction;
import io.tapdata.pdk.apis.functions.connector.source.QueryPartitionTablesByParentName;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.monitor.PDKInvocationMonitor;
import io.tapdata.schema.TapTableMap;
import org.apache.commons.collections4.CollectionUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * @author samuel
 * @Description
 * @create 2022-07-21 16:04
 **/
public class TableMonitor extends TaskMonitor<TableMonitor.TableResult> {
	public static final long AWAIT_SECOND = 10L;
	public static final long PERIOD_SECOND = 60L;
	public static final String TAG = TableMonitor.class.getSimpleName();
	public static final int BATCH_SIZE = 100;
	protected TapTableMap<String, TapTable> tapTableMap;
	protected volatile String associateId;
	protected ReentrantLock lock;
	protected ScheduledExecutorService threadPool;
	protected TableResult tableResult;
	protected Set<String> removeTables;
	private MetadataQueryException metadataFailure;
	private String metadataFailureAssociateId;
	private BooleanSupplier connectorRestarting;
	protected Connections connections;

	protected Predicate<String> dynamicTableFilter;

	protected Boolean syncSourcePartitionTableEnable;

	public TableMonitor(TapTableMap<String, TapTable> tapTableMap, String associateId, TaskDto taskDto, Connections connections, Predicate<String> dynamicTableFilter) {
		super(taskDto);
		if (null == tapTableMap) {
			throw new RuntimeException("Missing Tap Table Map");
		}
		if (null == associateId) {
			throw new RuntimeException("Missing associate id");
		}
		this.tapTableMap = tapTableMap;
		this.associateId = associateId;
		this.connections = connections;
		this.lock = new ReentrantLock();
		this.threadPool = new ScheduledThreadPoolExecutor(1);
		this.tableResult = TableResult.create();
		this.removeTables = new HashSet<>();
		this.dynamicTableFilter = dynamicTableFilter;
		verify();
	}

	public TableMonitor withSyncSourcePartitionTableEnable(Boolean syncSourcePartitionTableEnable) {
		this.syncSourcePartitionTableEnable = syncSourcePartitionTableEnable;
		return this;
	}

	private void verify() {
		//TODO should use PDKInvocationMonitor.invoke(connectorNode, PDKMethod.GET_TABLE_NAMES,
		ConnectorNode connectorNode = ConnectorNodeService.getInstance().getConnectorNode(associateId);
		GetTableNamesFunction getTableNamesFunction = connectorNode.getConnectorFunctions().getGetTableNamesFunction();
		if (null == getTableNamesFunction) {
			throw new RuntimeException("Connector node: " + connectorNode + " unsupported getTableNamesFunction");
		}
	}

	@Override
	public void close() throws IOException {
		ExecutorUtil.shutdown(threadPool, AWAIT_SECOND, TimeUnit.SECONDS);
	}

	protected List<TapTable> partitionTableInfoSet(Set<String> masterTables,
												   Set<String> existsSubTable,
												   Map<String, Set<String>> parentTableAndSubIdMap) {
		Iterator<Entry<TapTable>> iterator = tapTableMap.iterator();
		List<TapTable> masterTapTables = new ArrayList<>();
		while (iterator.hasNext()) {
			Entry<TapTable> next = iterator.next();
			TapTable table = next.getValue();
			if (!table.checkIsMasterPartitionTable()) {
				continue;
			}
			String id = next.getKey();
			masterTables.add(id);
			Set<String> subTableIds = new HashSet<>();
			Optional.ofNullable(table.getPartitionInfo())
					.map(TapPartition::getSubPartitionTableInfo)
					.ifPresent(schemas -> subTableIds.addAll(schemas.stream()
						.filter(Objects::nonNull)
						.map(TapSubPartitionTableInfo::getTableName)
						.collect(Collectors.toList()))
					);
			parentTableAndSubIdMap.put(id, subTableIds);
			existsSubTable.addAll(subTableIds);
			masterTapTables.add(table);
		}
		return masterTapTables;
	}

	/**
	 * @todo 1：任务进增量后动态新增子表后进入全量时停止任务，再启动会不会继续读子表的全量
	 *       2：全量阶段分区表同步完成，其他表表未完成，发生动态新增子表，任务重启子表数据丢失
	 * */
	protected void loadSubTableByPartitionTable(ConnectorNode connectorNode,
												List<TapTable> masterTapTables,
												Map<String, Set<String>> parentTableAndSubIdMap,
												List<String> finalTapTableNames,
												Set<String> existsSubTable) {
		if (parentTableAndSubIdMap.isEmpty()) {
			return;
		}
		ConnectorFunctions connectorFunctions = connectorNode.getConnectorFunctions();
		QueryPartitionTablesByParentName function = connectorFunctions.getQueryPartitionTablesByParentName();
		if (Objects.isNull(function)) {
			return;
		}
		PDKInvocationMonitor.invoke(connectorNode,
			PDKMethod.QUERY_PARTITION_TABLES_BY_PARENT_NAME,
			() -> {
				TapConnectorContext connectorContext = connectorNode.getConnectorContext();
				final Set<String> masterTableId = masterTapTables.stream().map(TapTable::getId).collect(Collectors.toSet());
				function.query(connectorContext, masterTapTables, partitionResult -> partitionResult.stream()
						.filter(Objects::nonNull)
						.filter(t -> parentTableAndSubIdMap.containsKey(t.getMasterTableName()))
						.filter(t -> Objects.nonNull(t.getSubPartitionTableNames()) && !t.getSubPartitionTableNames().isEmpty())
						.forEach(info -> {
							String masterTableName = info.getMasterTableName();
							finalTapTableNames.remove(masterTableName);
							Set<String> oldSubTableIds = parentTableAndSubIdMap.get(masterTableName);
							removeTables.removeAll(info.getSubPartitionTableNames());
							List<String> newSubTable = info.getSubPartitionTableNames().stream()
									.filter(id -> !oldSubTableIds.contains(id))
									.filter(dbTableName -> filterPartitionTable(
											finalTapTableNames,
											masterTableId,
											existsSubTable,
											dbTableName)
									).collect(Collectors.toList());
							if(!newSubTable.isEmpty()) {
								tableResult.add(masterTableName);
							}
						}));
		}, TAG);
	}

	protected boolean filterIfTableNeedRemove(List<String> finalTapTableNames,
											  Set<String> masterTables,
											  Set<String> existsSubTable,
											  String dbTableName) {
		return filterPartitionTableIfNeedRemove(finalTapTableNames, masterTables, existsSubTable, dbTableName)
				|| !dynamicTableFilter.test(dbTableName);
	}

	protected boolean filterPartitionTableIfNeedRemove(List<String> finalTapTableNames,
													 Set<String> masterTables,
													 Set<String> existsSubTable,
													 String dbTableName) {
		return finalTapTableNames.contains(dbTableName)
				|| existsSubTable.contains(dbTableName)
				|| (null != syncSourcePartitionTableEnable && !syncSourcePartitionTableEnable && masterTables.contains(dbTableName));
	}

	protected boolean filterTable(List<String> finalTapTableNames,
								Set<String> masterTables,
								Set<String> existsSubTable,
								String dbTableName) {
		if (filterIfTableNeedRemove(finalTapTableNames, masterTables, existsSubTable, dbTableName)) {
			finalTapTableNames.remove(dbTableName);
			return false;
		}
		tableResult.add(dbTableName);
		removeTables.remove(dbTableName);
		return true;
	}

	protected boolean filterPartitionTable(List<String> finalTapTableNames,
										 Set<String> masterTables,
										 Set<String> existsSubTable,
										 String dbTableName) {
		if (filterPartitionTableIfNeedRemove(finalTapTableNames, masterTables, existsSubTable, dbTableName)) {
			finalTapTableNames.remove(dbTableName);
			return false;
		}
		tableResult.add(dbTableName);
		removeTables.remove(dbTableName);
		return true;
	}

	@Override
	// Keep scheduled scans alive after non-PDK linkage errors; only PDK failures enter task retry.
	@SuppressWarnings("java:S1181")
	public void start() {
		threadPool.scheduleAtFixedRate(() -> {
			String scanAssociateId = associateId;
			try {
				while (true) {
					if (lock.tryLock(1L, TimeUnit.SECONDS)) {
						break;
					}
				}
				if (!isConnectorRestarting() && metadataFailure == null) {
					ConnectorNode connectorNode = ConnectorNodeService.getInstance().getConnectorNode(scanAssociateId);
					// Connector restarts temporarily remove the old node before publishing the new ID.
					if (connectorNode == null) {
						throw new IllegalStateException("Source connector node is unavailable: " + scanAssociateId);
					}
					Thread.currentThread().setName("Table-Monitor-" + connectorNode.getAssociateId());
					monitor(connectorNode);
				}
			} catch (Throwable exception) {
				if (exception instanceof InterruptedException) {
					Thread.currentThread().interrupt();
				} else if (CommonUtils.matchThrowable(exception, TapCodeException.class) == null) {
					logger.warn("Table monitor scan failed: {}", Log4jUtil.getStackString(exception));
				} else {
					// A stopped connector can fail an in-flight scan during a normal restart.
					if (!isConnectorRestarting() && Objects.equals(scanAssociateId, associateId)) {
						metadataFailure = new MetadataQueryException(exception);
						metadataFailureAssociateId = scanAssociateId;
						logger.warn("Source table metadata query failed; awaiting task error handling: {}", Log4jUtil.getStackString(exception));
					} else {
						logger.info("Ignoring metadata query failure from a restarting or replaced connector: {}, {}", scanAssociateId, Log4jUtil.getStackString(exception));
					}
				}
			} finally {
				try {
					lock.unlock();
				} catch (Exception ignored) {
					//do nothing
				}
			}
		}, 0L, PERIOD_SECOND, TimeUnit.SECONDS);
		logger.info("Dynamic table monitor started, interval: " + PERIOD_SECOND + " seconds");
	}

	protected void monitor(ConnectorNode connectorNode) throws IOException {
		LoadSchemaRunner.TableFilter tableFilter = LoadSchemaRunner.TableFilter.create(connections.getTable_filter(), connections.getIfOpenTableExcludeFilter());
		List<String> tapTableNames = new ArrayList<>(tapTableMap.keySet());
		tapTableNames = tapTableNames.stream().filter(name -> !removeTables.contains(name)).collect(Collectors.toList());
		GetTableNamesFunction getTableNamesFunction = connectorNode.getConnectorFunctions().getGetTableNamesFunction();
		if (null == getTableNamesFunction) {
			logger.warn("Connector [" + connectorNode.getConnectorContext().getSpecification().getName() + "] not support get table names function," +
					"start dynamic table monitor failed");
			this.close();
			return;
		}
		final Map<String, Set<String>> parentTableAndSubIdMap = new HashMap<>();
		final Set<String> masterTables = new HashSet<>(); //主表
		final Set<String> existsSubTable = new HashSet<>();//子表
		final List<TapTable> masterTapTables = partitionTableInfoSet(masterTables, existsSubTable, parentTableAndSubIdMap);

		List<String> finalTapTableNames = tapTableNames;
		PDKInvocationMonitor.invoke(connectorNode, PDKMethod.GET_TABLE_NAMES,
				() -> getTableNamesFunction.tableNames(connectorNode.getConnectorContext(), BATCH_SIZE, dbTableNames -> Optional.ofNullable(dbTableNames)
						.ifPresent(names -> names.stream()
								.filter(tableFilter)
								.forEach(dbTableName -> filterTable(finalTapTableNames, masterTables, existsSubTable, dbTableName))
						)
				), TAG);

		/**
		 * Dynamically add tables and load newly added sub tables based on the main table
		 * */
		if (Boolean.TRUE.equals(syncSourcePartitionTableEnable) && !masterTables.isEmpty()) {
			loadSubTableByPartitionTable(connectorNode, masterTapTables, parentTableAndSubIdMap, finalTapTableNames, existsSubTable);
		}

		if (CollectionUtils.isNotEmpty(tapTableNames)) {
			tableResult.removeAll(tapTableNames);
			removeTables.addAll(tapTableNames);
		}
	}

	@Override
	public void consume(Consumer<TableResult> consumer) {
		try {
			if (lock.tryLock(1L, TimeUnit.SECONDS)) {
				if (isConnectorRestarting()) {
					return;
				}
				if (metadataFailure != null) {
					MetadataQueryException failure = metadataFailure;
					if (Objects.equals(metadataFailureAssociateId, associateId)) {
						throw failure;
					}
					metadataFailure = null;
					logger.info("Discarding metadata failure from replaced connector: {}, {}", metadataFailureAssociateId, Log4jUtil.getStackString(failure));
				}
				consumer.accept(tableResult);
				tableResult.clear();
			}
		} catch (InterruptedException ignored) {
		} finally {
			try {
				lock.unlock();
			} catch (Exception ignored) {
			}
		}
	}

	/** Clear only the failure that the source successfully handled (including explicit skip). */
	public void acknowledgeMetadataFailure(Throwable failure) {
		lock.lock();
		try {
			if (metadataFailure == failure) {
				metadataFailure = null;
			}
		} finally {
			lock.unlock();
		}
	}

	/** Propagates background metadata failures to the source node error/retry path. */
	// Preserve TapCodeException handling and the metadata marker in the existing task retry path.
	@SuppressWarnings("java:S110")
	public static class MetadataQueryException extends TapCodeException {
		public MetadataQueryException(Throwable cause) {
			this(cause, (TapCodeException) CommonUtils.matchThrowable(cause, TapCodeException.class));
		}

		private MetadataQueryException(Throwable cause, TapCodeException pdkFailure) {
			super(pdkFailure == null ? TaskProcessorExCode_11.UNKNOWN_ERROR : pdkFailure.getCode(),
					failureMessage(cause, pdkFailure), cause);
			if (pdkFailure != null) {
				dynamicDescriptionParameters((Object[]) pdkFailure.getDynamicDescriptionParameters());
			}
		}

		private static String failureMessage(Throwable cause, TapCodeException pdkFailure) {
			if (pdkFailure == null) {
				String message = cause.getMessage();
				return "Source table metadata query failed: "
						+ (message == null ? cause.getClass().getSimpleName() : message);
			}
			String message = pdkFailure.getMessage();
			if (message == null || message.trim().isEmpty()) {
				return pdkFailure.getClass().getSimpleName();
			}
			return message;
		}

	}

	public static class TableResult {
		private List<String> addList;
		private List<String> removeList;

		private TableResult() {
		}

		public static TableResult create() {
			TableResult tableResult = new TableResult();
			tableResult.addList = new ArrayList<>();
			tableResult.removeList = new ArrayList<>();
			return tableResult;
		}

		public TableResult add(String tableName) {
			if (!addList.contains(tableName)) {
				addList.add(tableName);
			}
			return this;
		}

		public TableResult remove(String tableName) {
			removeList.add(tableName);
			return this;
		}

		public TableResult removeAll(List<String> tableNames) {
			for (String tableName : tableNames) {
				if (!removeList.contains(tableName)) {
					removeList.add(tableName);
				}
			}
			return this;
		}

		public TableResult clear() {
			addList.clear();
			removeList.clear();
			return this;
		}

		public List<String> getAddList() {
			return addList;
		}

		public List<String> getRemoveList() {
			return removeList;
		}
	}

	public void setConnectorRestarting(BooleanSupplier connectorRestarting) {
		this.connectorRestarting = connectorRestarting;
	}

	private boolean isConnectorRestarting() {
		return connectorRestarting != null && connectorRestarting.getAsBoolean();
	}

	public void setAssociateId(String associateId) {
		this.associateId = associateId;
	}
}
