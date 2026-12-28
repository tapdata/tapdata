package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.DmlPolicy;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.UnwindModel;
import com.tapdata.tm.commons.dag.logCollector.HazelCastImdgNode;
import com.tapdata.tm.commons.dag.logCollector.LogCollectorNode;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.AddDateFieldProcessorNode;
import com.tapdata.tm.commons.dag.process.CacheLookupProcessorNode;
import com.tapdata.tm.commons.dag.process.CustomProcessorNode;
import com.tapdata.tm.commons.dag.process.DateProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldAddDelProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldCalcProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldModTypeFilterNode;
import com.tapdata.tm.commons.dag.process.FieldModTypeProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.HuaweiDrsKafkaConvertorNode;
import com.tapdata.tm.commons.dag.process.JoinProcessorNode;
import com.tapdata.tm.commons.dag.process.JsProcessorNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.dag.process.MigrateAddDateFieldProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateDateProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateFieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateJsProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateTypeFilterProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateUnionProcessorNode;
import com.tapdata.tm.commons.dag.process.RowFilterProcessorNode;
import com.tapdata.tm.commons.dag.process.StandardJsProcessorNode;
import com.tapdata.tm.commons.dag.process.StandardMigrateJsProcessorNode;
import com.tapdata.tm.commons.dag.process.TableRenameProcessNode;
import com.tapdata.tm.commons.dag.process.UnwindProcessNode;
import com.tapdata.tm.commons.dag.vo.Operation;
import com.tapdata.tm.commons.dag.vo.TableFieldInfo;
import com.tapdata.tm.commons.dag.vo.TableRenameTableInfo;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.pdk.apis.entity.QueryOperator;
import org.apache.commons.lang3.StringUtils;
import org.bson.types.ObjectId;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 任务构造器：构造 Wave 1 全量场景所需 {@link TaskDto}（C-09），供各 IT 用例经
 * {@link EngineRuntime#submitTask(TaskDto)} 下发到 MockTM 由引擎调度执行。
 *
 * <p>支持：库级全量/全量+增量/纯增量、单表开发任务（{@code sync}）、视图字段轮询（{@code polling}）、
 * DDL/写入策略/{@code exactly-once}/并发写精细配置、一对多扇出及双向防循环任务对。
 */
public class TaskDtoBuilder {

	public static final String SOURCE_NODE_ID = "source-db-node";
	public static final String TARGET_NODE_ID = "target-db-node";

	private TaskDtoBuilder() {
	}

	/** 构造库级迁移任务（initial_sync+cdc，源库指定表 → 目标库）。 */
	public static TaskDto buildMigrateTask(String taskIdHex, String name, String sourceConnId, String targetConnId, List<String> tables) {
		TaskDto taskDto = baseTask(taskIdHex, name, TaskDto.SYNC_TYPE_MIGRATE);
		taskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
		taskDto.setSourceId(sourceConnId);
		taskDto.setSourceName(sourceConnId);
		taskDto.setTargetId(targetConnId);
		taskDto.setTargetName(targetConnId);

		DatabaseNode source = databaseNode(SOURCE_NODE_ID, "source-db", sourceConnId, tables);
		DatabaseNode target = databaseNode(TARGET_NODE_ID, "target-db", targetConnId, null);
		setDag(taskDto, Arrays.asList(source, target), Collections.singletonList(new Edge(source.getId(), target.getId())));
		return taskDto;
	}

	/** 构造全量同步任务（initial_sync，跑完自然 complete，不进入增量）。 */
	public static TaskDto buildFullSyncTask(String taskIdHex, String name, String sourceConnId, String targetConnId, List<String> tables) {
		TaskDto taskDto = baseTask(taskIdHex, name, TaskDto.SYNC_TYPE_MIGRATE);
		taskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC);
		taskDto.setSourceId(sourceConnId);
		taskDto.setSourceName(sourceConnId);
		taskDto.setTargetId(targetConnId);
		taskDto.setTargetName(targetConnId);

		DatabaseNode source = databaseNode(SOURCE_NODE_ID, "source-db", sourceConnId, tables);
		DatabaseNode target = databaseNode(TARGET_NODE_ID, "target-db", targetConnId, null);
		setDag(taskDto, Arrays.asList(source, target), Collections.singletonList(new Edge(source.getId(), target.getId())));
		return taskDto;
	}

	/** 构造纯增量同步任务（cdc，跳过全量阶段直接从当前时刻开启增量读取，供 TAP-13270 等纯 CDC 场景使用）。 */
	public static TaskDto buildPureCdcTask(String taskIdHex, String name, String sourceConnId, String targetConnId, List<String> tables) {
		TaskDto taskDto = baseTask(taskIdHex, name, TaskDto.SYNC_TYPE_MIGRATE);
		taskDto.setType(ParentTaskDto.TYPE_CDC);
		taskDto.setSourceId(sourceConnId);
		taskDto.setSourceName(sourceConnId);
		taskDto.setTargetId(targetConnId);
		taskDto.setTargetName(targetConnId);

		TaskDto.SyncPoint point = new TaskDto.SyncPoint();
		point.setNodeId(SOURCE_NODE_ID);
		point.setNodeName("source-db");
		point.setConnectionId(sourceConnId);
		point.setConnectionName(sourceConnId);
		point.setPointType("current");
		point.setTimeZone("+08:00");
		taskDto.setSyncPoints(Collections.singletonList(point));

		DatabaseNode source = databaseNode(SOURCE_NODE_ID, "source-db", sourceConnId, tables);
		DatabaseNode target = databaseNode(TARGET_NODE_ID, "target-db", targetConnId, null);
		setDag(taskDto, Arrays.asList(source, target), Collections.singletonList(new Edge(source.getId(), target.getId())));
		return taskDto;
	}

	/** 构造单表开发同步任务（{@code syncType=sync}，使用 {@link TableNode}）。 */
	public static TaskDto buildTableSyncTask(
			String taskIdHex, String name,
			String sourceConnId, String sourceTable,
			String targetConnId, String targetTable,
			String type) {
		TaskDto taskDto = baseTask(taskIdHex, name, TaskDto.SYNC_TYPE_SYNC);
		taskDto.setType(type != null ? type : ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
		taskDto.setSourceId(sourceConnId);
		taskDto.setSourceName(sourceConnId);
		taskDto.setTargetId(targetConnId);
		taskDto.setTargetName(targetConnId);

		TableNode source = tableNode(SOURCE_NODE_ID, "source-table", sourceConnId, sourceTable);
		TableNode target = tableNode(TARGET_NODE_ID, "target-table", targetConnId, targetTable);
		setDag(taskDto, Arrays.asList(source, target), Collections.singletonList(new Edge(source.getId(), target.getId())));
		return taskDto;
	}

	/**
	 * 构造单表/只读视图字段轮询增量任务（{@code cdcMode="polling"}，覆盖 TAP-13230 PG 只读视图轮询场景）。
	 */
	public static TaskDto buildViewPollingTask(
			String taskIdHex, String name,
			String sourceConnId, String viewName,
			String targetConnId, String targetTable,
			String pollingFieldName, String pollingDefaultValue,
			int pollingIntervalMs) {
		TaskDto taskDto = buildTableSyncTask(
				taskIdHex, name, sourceConnId, viewName, targetConnId, targetTable, ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
		TableNode source = (TableNode) findNode(taskDto, SOURCE_NODE_ID);
		source.setCdcMode("polling");
		TableNode.CdcPollingField pf = new TableNode.CdcPollingField();
		pf.setField(pollingFieldName);
		pf.setDefaultValue(pollingDefaultValue);
		source.setCdcPollingFields(Collections.singletonList(pf));
		source.setCdcPollingOrder("asc");
		source.setCdcPollingInterval(pollingIntervalMs > 0 ? pollingIntervalMs : 1000);
		source.setCdcPollingBatchSize(100);
		return taskDto;
	}

	/** 构造一对多扇出任务（1 源并行流向多个目标 {@link DatabaseNode}）。 */
	public static TaskDto buildOneToManyTask(
			String taskIdHex, String name,
			String sourceConnId, List<String> tables,
			Map<String, String> targetNodeIdToConnId) {
		TaskDto taskDto = baseTask(taskIdHex, name, TaskDto.SYNC_TYPE_MIGRATE);
		taskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
		taskDto.setSourceId(sourceConnId);
		taskDto.setSourceName(sourceConnId);

		List<Node> nodes = new ArrayList<>();
		List<Edge> edges = new ArrayList<>();
		DatabaseNode source = databaseNode(SOURCE_NODE_ID, "source-db", sourceConnId, tables);
		nodes.add(source);
		for (Map.Entry<String, String> entry : targetNodeIdToConnId.entrySet()) {
			DatabaseNode target = databaseNode(entry.getKey(), "target-" + entry.getKey(), entry.getValue(), null);
			nodes.add(target);
			edges.add(new Edge(source.getId(), target.getId()));
		}
		setDag(taskDto, nodes, edges);
		return taskDto;
	}

	/** 构造双向防循环同步任务（开启 {@code doubleActive=true}，配合反向任务成对运行）。 */
	public static TaskDto buildDoubleActiveTask(
			String taskIdHex, String name, String sourceConnId, String targetConnId, List<String> tables) {
		TaskDto taskDto = buildMigrateTask(taskIdHex, name, sourceConnId, targetConnId, tables);
		taskDto.setDoubleActive(true);
		return taskDto;
	}

	/**
	 * 配置源节点 DDL 捕获/过滤策略（显式保留 {@code disabledEvents=null} vs {@code Collections.emptyList()}，
	 * 供红线 #1 双向对照验证）。
	 */
	public static TaskDto configureSourceDdl(TaskDto taskDto, DDLConfiguration ddlConfiguration, List<String> disabledEvents) {
		return configureSourceDdl(taskDto, ddlConfiguration, disabledEvents, null);
	}

	public static TaskDto configureSourceDdl(
			TaskDto taskDto, DDLConfiguration ddlConfiguration, List<String> disabledEvents, String ignoredDDLRules) {
		Node<?> source = findNode(taskDto, SOURCE_NODE_ID);
		if (source instanceof DataParentNode<?> dpn) {
			dpn.setDdlConfiguration(ddlConfiguration);
			dpn.setDisabledEvents(disabledEvents);
			dpn.setIgnoredDDLRules(ignoredDDLRules);
		}
		return taskDto;
	}

	public static TaskDto configureTableFilter(TaskDto taskDto, boolean isFilter, List<QueryOperator> conditions) {
		Node<?> source = findNode(taskDto, SOURCE_NODE_ID);
		if (source instanceof TableNode tn) {
			tn.setIsFilter(isFilter);
			tn.setConditions(conditions == null ? null : new ArrayList<>(conditions));
		}
		return taskDto;
	}

	/** 配置目标节点的写入策略、已有数据处理模式、{@code exactly-once}、并发写与分组写开关。 */
	public static TaskDto configureTargetWrite(
			TaskDto taskDto,
			String existDataProcessMode,
			String writeStrategy,
			DmlPolicy dmlPolicy,
			Boolean exactlyOnce,
			Integer cdcConcurrentWriteNum,
			Boolean writeWithGroupByTableEnable) {
		Node<?> target = findNode(taskDto, TARGET_NODE_ID);
		if (target instanceof DataParentNode<?> dpn) {
			if (writeStrategy != null) {
				dpn.setWriteStrategy(writeStrategy);
			}
			if (dmlPolicy != null) {
				dpn.setDmlPolicy(dmlPolicy);
			}
			if (exactlyOnce != null) {
				dpn.setIncrementExactlyOnceEnable(exactlyOnce);
			}
			if (cdcConcurrentWriteNum != null) {
				dpn.setCdcConcurrent(cdcConcurrentWriteNum > 1);
				dpn.setCdcConcurrentWriteNum(cdcConcurrentWriteNum);
			}
		}
		if (target instanceof DatabaseNode dbNode) {
			if (existDataProcessMode != null) {
				dbNode.setExistDataProcessMode(existDataProcessMode);
			}
			if (writeWithGroupByTableEnable != null) {
				dbNode.setWriteWithGroupByTableEnable(writeWithGroupByTableEnable);
			}
		} else if (target instanceof TableNode tNode && existDataProcessMode != null) {
			tNode.setExistDataProcessMode(existDataProcessMode);
		}
		return taskDto;
	}

	public static Node<?> findNode(TaskDto taskDto, String nodeId) {
		return taskDto.getDag().getNodes().stream()
				.filter(n -> nodeId.equals(n.getId()))
				.findFirst()
				.orElseThrow(() -> new IllegalArgumentException("DAG 中未找到节点: " + nodeId));
	}

	// ==================== 强类型流式管线 Builder（包 3） ====================

	/**
	 * 创建库级迁移（{@code migrate}）流式管线构造器，可直接插入任意生产强类型加工 {@link Node} DTO。
	 */
	public static PipelineBuilder migratePipeline(
			String taskIdHex, String name, String sourceConnId, String targetConnId, List<String> tables) {
		DatabaseNode src = databaseNode(SOURCE_NODE_ID, "source-db", sourceConnId, tables);
		DatabaseNode tgt = databaseNode(TARGET_NODE_ID, "target-db", targetConnId, null);
		return new PipelineBuilder(taskIdHex, name, TaskDto.SYNC_TYPE_MIGRATE, sourceConnId, targetConnId, src, tgt);
	}

	/**
	 * 创建单表开发（{@code sync}）流式管线构造器，可直接插入任意生产强类型加工 {@link Node} DTO（如 {@link StandardJsProcessorNode}）。
	 */
	public static PipelineBuilder syncPipeline(
			String taskIdHex, String name, String sourceConnId, String sourceTable, String targetConnId, String targetTable) {
		TableNode src = tableNode(SOURCE_NODE_ID, "source-table", sourceConnId, sourceTable);
		TableNode tgt = tableNode(TARGET_NODE_ID, "target-table", targetConnId, targetTable);
		return new PipelineBuilder(taskIdHex, name, TaskDto.SYNC_TYPE_SYNC, sourceConnId, targetConnId, src, tgt);
	}

	/**
	 * 构造 1-1 / 1-N 主从合并任务（{@code mainTable + subTable → MergeTableNode → targetTable}，服务 {@code ENG-08}）。
	 */
	public static TaskDto buildMergeTask(
			String taskIdHex,
			String name,
			String mainConnId,
			String mainTable,
			String subConnId,
			String subTable,
			String targetConnId,
			String targetTable,
			String mainJoinKey,
			String subJoinKey,
			String subTargetPath,
			boolean subIsArray) {
		TaskDto taskDto = baseTask(taskIdHex, name, TaskDto.SYNC_TYPE_SYNC);
		taskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
		taskDto.setSourceId(mainConnId);
		taskDto.setTargetId(targetConnId);

		String mainNodeId = "merge-main-src";
		String subNodeId = "merge-sub-src";
		String mergeNodeId = "merge-processor-node";

		TableNode mainSrc = tableNode(mainNodeId, mainTable, mainConnId, mainTable);
		TableNode subSrc = tableNode(subNodeId, subTable, subConnId, subTable);
		TableNode target = tableNode(TARGET_NODE_ID, targetTable, targetConnId, targetTable);

		MergeTableProperties mainProp = new MergeTableProperties();
		mainProp.setId(mainNodeId);
		mainProp.setTableName(mainTable);
		mainProp.setConnectionId(mainConnId);
		mainProp.setMergeType(MergeTableProperties.MergeType.updateOrInsert);

		MergeTableProperties subProp = new MergeTableProperties();
		subProp.setId(subNodeId);
		subProp.setTableName(subTable);
		subProp.setConnectionId(subConnId);
		subProp.setParentId(mainNodeId);
		subProp.setTargetPath(subTargetPath);
		subProp.setArray(subIsArray);
		subProp.setMergeType(subIsArray
				? MergeTableProperties.MergeType.updateIntoArray
				: MergeTableProperties.MergeType.updateWrite);
		Map<String, String> joinKey = new LinkedHashMap<>();
		joinKey.put("source", subJoinKey);
		joinKey.put("target", mainJoinKey);
		subProp.setJoinKeys(Collections.singletonList(joinKey));
		if (subIsArray) {
			subProp.setArrayKeys(Collections.singletonList(subJoinKey));
		}
		mainProp.setChildren(Collections.singletonList(subProp));

		MergeTableNode mergeNode = new MergeTableNode();
		mergeNode.setId(mergeNodeId);
		mergeNode.setName("merge-table");
		mergeNode.setMergeProperties(Collections.singletonList(mainProp));

		setDag(taskDto,
				Arrays.asList(mainSrc, subSrc, mergeNode, target),
				Arrays.asList(
						new Edge(mainNodeId, mergeNodeId),
						new Edge(subNodeId, mergeNodeId),
						new Edge(mergeNodeId, TARGET_NODE_ID)
				));
		return taskDto;
	}

	/**
	 * 构造任意 N 级嵌套主从合并任务（多张源 {@link TableNode} → {@link MergeTableNode} → 目标 {@link TableNode}，
	 * 服务 {@code TAP-13251} 三级关联 DELETE 清理及复杂 {@code ENG-08} 场景）。
	 */
	public static TaskDto buildMergeTreeTask(
			String taskIdHex,
			String name,
			List<TableNode> sourceNodes,
			List<MergeTableProperties> mergeProperties,
			TableNode targetNode) {
		TaskDto taskDto = baseTask(taskIdHex, name, TaskDto.SYNC_TYPE_SYNC);
		taskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
		taskDto.setSourceId(sourceNodes.get(0).getConnectionId());
		taskDto.setTargetId(targetNode.getConnectionId());

		String mergeNodeId = "merge-processor-node";
		MergeTableNode mergeNode = new MergeTableNode();
		mergeNode.setId(mergeNodeId);
		mergeNode.setName("merge-table");
		mergeNode.setMergeProperties(mergeProperties);

		List<Node> nodes = new ArrayList<>();
		List<Edge> edges = new ArrayList<>();
		for (TableNode src : sourceNodes) {
			nodes.add(src);
			edges.add(new Edge(src.getId(), mergeNodeId));
		}
		nodes.add(mergeNode);
		nodes.add(targetNode);
		edges.add(new Edge(mergeNodeId, targetNode.getId()));
		setDag(taskDto, nodes, edges);
		return taskDto;
	}

	/**
	 * 构造共享挖掘采集源任务（{@code syncType=logCollector}：{@link LogCollectorNode} → {@link HazelCastImdgNode}，服务 {@code ENG-10}）。
	 */
	public static TaskDto buildLogCollectorTask(
			String taskIdHex, String name, String sourceConnId, String databaseType, List<String> tables) {
		TaskDto taskDto = baseTask(taskIdHex, name, TaskDto.SYNC_TYPE_LOG_COLLECTOR);
		taskDto.setType(ParentTaskDto.TYPE_CDC);
		taskDto.setSourceId(sourceConnId);
		taskDto.setShareCdcEnable(false);

		LogCollectorNode collector = new LogCollectorNode();
		collector.setId(SOURCE_NODE_ID);
		collector.setName("log-collector-source");
		collector.setConnectionIds(Collections.singletonList(sourceConnId));
		collector.setDatabaseType(databaseType);
		collector.setTableNames(new ArrayList<>(tables));
		collector.setSelectType("reservation");

		HazelCastImdgNode imdgTarget = new HazelCastImdgNode();
		imdgTarget.setId(TARGET_NODE_ID);
		imdgTarget.setName("share-cdc-storage");
		imdgTarget.setExternaltype("mongodb");

		setDag(taskDto, Arrays.asList(collector, imdgTarget), Collections.singletonList(new Edge(SOURCE_NODE_ID, TARGET_NODE_ID)));
		return taskDto;
	}

	/**
	 * 构造共享缓存任务（{@code syncType=mem_cache}：{@link TableNode} → {@link CacheNode}，服务 {@code ENG-10}）。
	 */
	public static TaskDto buildMemCacheTask(
			String taskIdHex,
			String name,
			String sourceConnId,
			String sourceTable,
			String cacheName,
			String cacheKeys,
			List<String> fields) {
		TaskDto taskDto = baseTask(taskIdHex, name, TaskDto.SYNC_TYPE_MEM_CACHE);
		taskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
		taskDto.setSourceId(sourceConnId);

		TableNode source = tableNode(SOURCE_NODE_ID, sourceTable, sourceConnId, sourceTable);
		CacheNode cacheNode = new CacheNode();
		cacheNode.setId(TARGET_NODE_ID);
		cacheNode.setName(cacheName);
		cacheNode.setCacheName(cacheName);
		cacheNode.setCacheKeys(cacheKeys);
		cacheNode.setFields(fields != null ? new ArrayList<>(fields) : Collections.emptyList());
		cacheNode.setMaxRows(100_000L);
		cacheNode.setMaxMemory(500);
		cacheNode.setTtl(0L);
		cacheNode.setAutoCreateIndex(true);

		setDag(taskDto, Arrays.asList(source, cacheNode), Collections.singletonList(new Edge(SOURCE_NODE_ID, TARGET_NODE_ID)));
		return taskDto;
	}

	/** 配置任务级批次大小、写入等待与全量/增量并发度（服务 {@code ENG-02/07/12}）。 */
	public static TaskDto configureBatchAndConcurrency(
			TaskDto taskDto,
			Integer readBatchSize,
			Integer writeBatchSize,
			Long writeBatchWaitMs,
			Integer initialConcurrentWriteNum,
			Integer cdcConcurrentWriteNum) {
		Node<?> source = findNode(taskDto, SOURCE_NODE_ID);
		if (source instanceof DataParentNode<?> src && readBatchSize != null) {
			src.setReadBatchSize(readBatchSize);
		}
		Node<?> target = findNode(taskDto, TARGET_NODE_ID);
		if (target instanceof DataParentNode<?> tgt) {
			if (writeBatchSize != null) {
				tgt.setWriteBatchSize(writeBatchSize);
			}
			if (writeBatchWaitMs != null) {
				tgt.setWriteBatchWaitMs(writeBatchWaitMs);
			}
			if (initialConcurrentWriteNum != null) {
				tgt.setInitialConcurrent(initialConcurrentWriteNum > 1);
				tgt.setInitialConcurrentWriteNum(initialConcurrentWriteNum);
			}
			if (cdcConcurrentWriteNum != null) {
				tgt.setCdcConcurrent(cdcConcurrentWriteNum > 1);
				tgt.setCdcConcurrentWriteNum(cdcConcurrentWriteNum);
			}
		}
		return taskDto;
	}

	/** 配置无主键同步模式（如 {@code ADD_HASH}，服务 {@code ENG-04-09/10}）。 */
	public static TaskDto configureNoPkSyncMode(TaskDto taskDto, String noPkSyncMode) {
		Node<?> target = findNode(taskDto, TARGET_NODE_ID);
		if (target instanceof DataParentNode<?> tgt) {
			tgt.setNoPkSyncMode(noPkSyncMode);
		}
		return taskDto;
	}

	/** 配置下游消费任务共享挖掘开关与强约束门控（服务 {@code ENG-12}）。 */
	public static TaskDto configureShareCdc(TaskDto taskDto, boolean shareCdcEnable, boolean enforceShareCdc) {
		taskDto.setShareCdcEnable(shareCdcEnable);
		taskDto.setEnforceShareCdc(enforceShareCdc);
		return taskDto;
	}

	/** 配置复制任务正则动态选表与 5 种无主键过滤策略（服务 {@code ENG-04.1~04.3}）。 */
	public static TaskDto configureDynamicExpressionTable(
			TaskDto taskDto,
			String tableExpression,
			boolean enableDynamicTable,
			String noPrimaryKeyTableSelectType) {
		Node<?> source = findNode(taskDto, SOURCE_NODE_ID);
		if (source instanceof DatabaseNode db) {
			db.setMigrateTableSelectType("expression");
			db.setTableExpression(tableExpression);
			db.setEnableDynamicTable(enableDynamicTable);
			if (StringUtils.isNotBlank(noPrimaryKeyTableSelectType)) {
				db.setNoPrimaryKeyTableSelectType(noPrimaryKeyTableSelectType);
			}
		}
		return taskDto;
	}

	/** 配置复制任务停机新增表列表（{@code ldpNewTables}，服务 {@code ENG-04.5} 停机手动/正则加减表全链路）。 */
	public static TaskDto configureLdpNewTables(TaskDto taskDto, List<String> ldpNewTables) {
		taskDto.setLdpNewTables(ldpNewTables == null ? null : new ArrayList<>(ldpNewTables));
		return taskDto;
	}

	/** 配置分区表源/目标同步双开关（服务 {@code ENG-05.1~05.4}）。 */
	public static TaskDto configurePartitionSync(
			TaskDto taskDto, boolean syncSourcePartitionTableEnable, boolean syncTargetPartitionTableEnable) {
		Node<?> source = findNode(taskDto, SOURCE_NODE_ID);
		if (source instanceof DataParentNode<?> src) {
			src.setSyncSourcePartitionTableEnable(syncSourcePartitionTableEnable);
		}
		Node<?> target = findNode(taskDto, TARGET_NODE_ID);
		if (target instanceof DataParentNode<?> tgt) {
			tgt.setSyncTargetPartitionTableEnable(syncTargetPartitionTableEnable);
		}
		return taskDto;
	}

	/** 配置错误事件跳过策略（3×2 矩阵，服务 {@code ENG-08.3} 与 {@code ENG-08.4}）。 */
	public static TaskDto configureSkipErrorEvent(
			TaskDto taskDto,
			TaskDto.SkipErrorEvent.ErrorMode errorMode,
			TaskDto.SkipErrorEvent.LimitMode limitMode,
			Long limit,
			Integer rate) {
		TaskDto.SkipErrorEvent cfg = new TaskDto.SkipErrorEvent();
		cfg.setErrorMode(errorMode != null ? errorMode.name() : TaskDto.SkipErrorEvent.ErrorMode.Disable.name());
		cfg.setLimitMode(limitMode != null ? limitMode.name() : TaskDto.SkipErrorEvent.LimitMode.Disable.name());
		cfg.setLimit(limit);
		cfg.setRate(rate);
		taskDto.setSkipErrorEvent(cfg);
		return taskDto;
	}

	/** 构造双流左连接任务（left + right → {@link JoinProcessorNode} → target，服务 {@code ENG-11.3}）。 */
	public static TaskDto buildJoinTask(
			String taskIdHex, String name,
			String leftConnId, String leftTable,
			String rightConnId, String rightTable,
			String targetConnId, String targetTable,
			String joinType,
			List<JoinProcessorNode.JoinExpression> joinExpressions,
			boolean embeddedMode) {
		TaskDto taskDto = baseTask(taskIdHex, name, TaskDto.SYNC_TYPE_SYNC);
		taskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
		taskDto.setSourceId(leftConnId);
		taskDto.setSourceName(leftConnId);
		taskDto.setTargetId(targetConnId);
		taskDto.setTargetName(targetConnId);

		TableNode leftNode = tableNode("left-source-node", "left-" + leftTable, leftConnId, leftTable);
		TableNode rightNode = tableNode("right-source-node", "right-" + rightTable, rightConnId, rightTable);
		JoinProcessorNode join = new JoinProcessorNode();
		join.setId("join-node");
		join.setName("join-node");
		join.setJoinType(StringUtils.isNotBlank(joinType) ? joinType : JoinProcessorNode.JOIN_TYPE_LEFT);
		join.setLeftNodeId(leftNode.getId());
		join.setRightNodeId(rightNode.getId());
		join.setJoinExpressions(joinExpressions != null ? new ArrayList<>(joinExpressions) : new ArrayList<>());
		join.setEmbeddedMode(embeddedMode);
		TableNode target = tableNode(TARGET_NODE_ID, "target-" + targetTable, targetConnId, targetTable);

		List<Node> nodes = Arrays.asList(leftNode, rightNode, join, target);
		List<Edge> edges = Arrays.asList(
				new Edge(leftNode.getId(), join.getId()),
				new Edge(rightNode.getId(), join.getId()),
				new Edge(join.getId(), target.getId()));
		setDag(taskDto, nodes, edges);
		return taskDto;
	}

	/** 快速构造字段操作项（供 {@code FIELD_ADD_DEL / FIELD_PROCESSOR / FIELD_RENAME / FIELD_MOD_TYPE} 共用）。 */
	public static FieldProcessorNode.Operation fieldOp(String op, String field, String operand, String type) {
		FieldProcessorNode.Operation o = new FieldProcessorNode.Operation();
		o.setId("op-" + op + "-" + field);
		o.setOp(op);
		o.setField(field);
		o.setOperand(operand);
		o.setType(type);
		return o;
	}

	/**
	 * 强类型流式管线构造器：自动串联 {@code source → processors... → target}，覆盖全部 17 类产品处理节点。
	 */
	public static final class PipelineBuilder {
		private final String taskIdHex;
		private final String name;
		private final String syncType;
		private final String sourceConnId;
		private final String targetConnId;
		private final Node<?> sourceNode;
		private final Node<?> targetNode;
		private final List<Node<?>> processors = new ArrayList<>();
		private String taskType = ParentTaskDto.TYPE_INITIAL_SYNC_CDC;

		private PipelineBuilder(
				String taskIdHex, String name, String syncType,
				String sourceConnId, String targetConnId,
				Node<?> sourceNode, Node<?> targetNode) {
			this.taskIdHex = taskIdHex;
			this.name = name;
			this.syncType = syncType;
			this.sourceConnId = sourceConnId;
			this.targetConnId = targetConnId;
			this.sourceNode = sourceNode;
			this.targetNode = targetNode;
		}

		public PipelineBuilder taskType(String taskType) {
			this.taskType = taskType;
			return this;
		}

		/** 插入任意生产强类型加工 {@link Node}（自动补齐缺失 ID 与名称）。 */
		public PipelineBuilder addNode(Node<?> processor) {
			if (StringUtils.isBlank(processor.getId())) {
				processor.setId("proc-" + (processors.size() + 1));
			}
			if (StringUtils.isBlank(processor.getName())) {
				processor.setName(processor.getId());
			}
			processors.add(processor);
			return this;
		}

		/** 将最近插入的加工节点标记为禁用（验证切换 {@code HazelcastBlank} 透传，服务 {@code ENG-09.11}）。 */
		public PipelineBuilder disableLastNode() {
			if (!processors.isEmpty()) {
				processors.get(processors.size() - 1).setDisabled(true);
			}
			return this;
		}

		/** 1. 表改名节点（{@link TableRenameProcessNode}，服务 {@code ENG-09.1}）。 */
		public PipelineBuilder addTableRename(String id, String prefix, String suffix, String transferCase,
				List<TableRenameTableInfo> customRenames) {
			TableRenameProcessNode node = new TableRenameProcessNode();
			node.setId(id);
			node.setName(id);
			node.setPrefix(prefix);
			node.setSuffix(suffix);
			node.setTransferCase(transferCase);
			if (customRenames != null && !customRenames.isEmpty()) {
				node.setTableNames(new java.util.LinkedHashSet<>(customRenames));
			}
			return addNode(node);
		}

		/** 2a. 单表字段改名节点（{@link FieldRenameProcessorNode}，服务 {@code ENG-09.2}）。 */
		public PipelineBuilder addFieldRename(String id, Map<String, String> renameMap, String fieldsNameTransform) {
			FieldRenameProcessorNode node = new FieldRenameProcessorNode();
			node.setId(id);
			node.setName(id);
			node.setFieldsNameTransform(fieldsNameTransform != null ? fieldsNameTransform : "");
			List<FieldProcessorNode.Operation> ops = new ArrayList<>();
			if (renameMap != null) {
				renameMap.forEach((from, to) -> ops.add(fieldOp("RENAME", from, to, null)));
			}
			node.setOperations(ops);
			return addNode(node);
		}

		/** 2b. 复制多表字段改名节点（{@link MigrateFieldRenameProcessorNode}，服务 {@code ENG-09.2}）。 */
		public PipelineBuilder addMigrateFieldRename(String id, Operation globalOp, List<TableFieldInfo> tableMappings) {
			MigrateFieldRenameProcessorNode node = new MigrateFieldRenameProcessorNode();
			node.setId(id);
			node.setName(id);
			node.setFieldsOperation(globalOp);
			if (tableMappings != null) {
				node.setFieldsMapping(new java.util.LinkedList<>(tableMappings));
			}
			return addNode(node);
		}

		/** 3. 字段增删节点（{@link FieldAddDelProcessorNode}，服务 {@code ENG-09.3}）。 */
		public PipelineBuilder addFieldAddDel(String id, boolean deleteAllFields, List<FieldProcessorNode.Operation> ops) {
			FieldAddDelProcessorNode node = new FieldAddDelProcessorNode();
			node.setId(id);
			node.setName(id);
			node.setDeleteAllFields(deleteAllFields);
			node.setOperations(ops != null ? new ArrayList<>(ops) : new ArrayList<>());
			return addNode(node);
		}

		/** 4. 字段编辑/复合字段节点（{@link FieldProcessorNode}，服务 {@code ENG-09.4}）。 */
		public PipelineBuilder addFieldEdit(String id, List<FieldProcessorNode.Operation> ops) {
			FieldProcessorNode node = new FieldProcessorNode();
			node.setId(id);
			node.setName(id);
			node.setOperations(ops != null ? new ArrayList<>(ops) : new ArrayList<>());
			return addNode(node);
		}

		/** 5. 字段类型修改节点（{@link FieldModTypeProcessorNode}，服务 {@code ENG-09.5}）。 */
		public PipelineBuilder addFieldModType(String id, Map<String, String> fieldToTargetType) {
			FieldModTypeProcessorNode node = new FieldModTypeProcessorNode();
			node.setId(id);
			node.setName(id);
			List<FieldProcessorNode.Operation> ops = new ArrayList<>();
			if (fieldToTargetType != null) {
				fieldToTargetType.forEach((f, t) -> ops.add(fieldOp("CONVERT", f, t, t)));
			}
			node.setOperations(ops);
			return addNode(node);
		}

		/** 6. 字段计算节点（{@link FieldCalcProcessorNode}，服务 {@code ENG-09.6}）。 */
		public PipelineBuilder addFieldCalc(String id, List<FieldProcessorNode.Script> scripts) {
			FieldCalcProcessorNode node = new FieldCalcProcessorNode();
			node.setId(id);
			node.setName(id);
			node.setScripts(scripts != null ? new ArrayList<>(scripts) : new ArrayList<>());
			return addNode(node);
		}

		/** 7. 字段类型过滤节点（自动按 {@code syncType} 选择单表/多表类型过滤，服务 {@code ENG-09.7}）。 */
		public PipelineBuilder addTypeFilter(String id, List<String> filterTypes) {
			List<String> copy = filterTypes != null ? new ArrayList<>(filterTypes) : new ArrayList<>();
			if (TaskDto.SYNC_TYPE_MIGRATE.equals(syncType)) {
				MigrateTypeFilterProcessorNode node = new MigrateTypeFilterProcessorNode();
				node.setId(id);
				node.setName(id);
				node.setFilterTypes(copy);
				return addNode(node);
			}
			FieldModTypeFilterNode node = new FieldModTypeFilterNode();
			node.setId(id);
			node.setName(id);
			node.setFilterTypes(copy);
			return addNode(node);
		}

		/** 8. 时间运算节点（自动按 {@code syncType} 选择单表/多表实现，服务 {@code ENG-09.8}）。 */
		public PipelineBuilder addDateProcess(String id, List<String> dataTypes, boolean add, int hours) {
			List<String> copy = dataTypes != null ? new ArrayList<>(dataTypes) : new ArrayList<>();
			if (TaskDto.SYNC_TYPE_MIGRATE.equals(syncType)) {
				MigrateDateProcessorNode node = new MigrateDateProcessorNode();
				node.setId(id);
				node.setName(id);
				node.setDataTypes(copy);
				node.setAdd(add);
				node.setHours(hours);
				return addNode(node);
			}
			DateProcessorNode node = new DateProcessorNode();
			node.setId(id);
			node.setName(id);
			node.setDataTypes(copy);
			node.setAdd(add);
			node.setHours(hours);
			return addNode(node);
		}

		/** 9. 新增时间字段节点（自动按 {@code syncType} 选择单表/多表实现，服务 {@code ENG-09.9}）。 */
		public PipelineBuilder addDateField(String id, String dateFieldName) {
			if (TaskDto.SYNC_TYPE_MIGRATE.equals(syncType)) {
				MigrateAddDateFieldProcessorNode node = new MigrateAddDateFieldProcessorNode();
				node.setType("migrate_add_date_field_processor");
				node.setId(id);
				node.setName(id);
				node.setDateFieldName(dateFieldName);
				return addNode(node);
			}
			AddDateFieldProcessorNode node = new AddDateFieldProcessorNode();
			node.setId(id);
			node.setName(id);
			node.setDateFieldName(dateFieldName);
			return addNode(node);
		}

		/** 10. 行过滤节点（{@link RowFilterProcessorNode}，{@code action="retain"|"discard"}，服务 {@code ENG-09.10}）。 */
		public PipelineBuilder addRowFilter(String id, String action, String expression) {
			RowFilterProcessorNode node = new RowFilterProcessorNode();
			node.setId(id);
			node.setName(id);
			node.setAction(action);
			node.setExpression(expression);
			return addNode(node);
		}

		/** 11. 标准 JS 加工节点（自动按 {@code syncType} 选择单表/多表标准 JS，支持自动包装函数体，服务 {@code ENG-10.1}）。 */
		public PipelineBuilder addStandardJs(String id, String script) {
			String normalized = normalizeJsScript(script);
			if (TaskDto.SYNC_TYPE_MIGRATE.equals(syncType)) {
				StandardMigrateJsProcessorNode js = new StandardMigrateJsProcessorNode();
				js.setId(id);
				js.setName(id);
				js.setScript(normalized);
				return addNode(js);
			}
			StandardJsProcessorNode js = new StandardJsProcessorNode();
			js.setId(id);
			js.setName(id);
			js.setScript(normalized);
			return addNode(js);
		}

		/** 12. 增强 JS 加工节点（自动按 {@code syncType} 选择单表/多表增强 JS，服务 {@code ENG-10.2 / 10.3}）。 */
		public PipelineBuilder addEnhancedJs(String id, String script) {
			String normalized = normalizeJsScript(script);
			if (TaskDto.SYNC_TYPE_MIGRATE.equals(syncType)) {
				MigrateJsProcessorNode js = new MigrateJsProcessorNode();
				js.setId(id);
				js.setName(id);
				js.setScript(normalized);
				return addNode(js);
			}
			JsProcessorNode js = new JsProcessorNode();
			js.setId(id);
			js.setName(id);
			js.setScript(normalized);
			return addNode(js);
		}

		/** 13. 缓存查找节点（{@link CacheLookupProcessorNode}，服务 {@code ENG-10.4}）。 */
		public PipelineBuilder addCacheLookup(
				String id, String cacheId, List<CacheLookupProcessorNode.JoinSettings> joinSettings, String script) {
			CacheLookupProcessorNode node = new CacheLookupProcessorNode();
			node.setId(id);
			node.setName(id);
			node.setCacheId(cacheId);
			node.setJoinSettings(joinSettings != null ? new ArrayList<>(joinSettings) : new ArrayList<>());
			node.setScript(script);
			return addNode(node);
		}

		/** 14. 自定义处理节点（{@link CustomProcessorNode}，服务 {@code ENG-10.5}）。 */
		public PipelineBuilder addCustomProcessor(String id, String customNodeId, String script, Map<String, Object> form) {
			CustomProcessorNode node = new CustomProcessorNode();
			node.setId(id);
			node.setName(id);
			node.setCustomNodeId(customNodeId);
			node.setScript(script);
			node.setForm(form != null ? new LinkedHashMap<>(form) : new LinkedHashMap<>());
			return addNode(node);
		}

		/** 15. 华为 DRS Kafka 消息转换器（{@link HuaweiDrsKafkaConvertorNode}，服务 {@code ENG-10.7}）。 */
		public PipelineBuilder addHuaweiDrsConvertor(String id, String storeType, String fromDBType) {
			HuaweiDrsKafkaConvertorNode node = new HuaweiDrsKafkaConvertorNode();
			node.setId(id);
			node.setName(id);
			node.setStoreType(storeType);
			node.setFromDBType(fromDBType);
			return addNode(node);
		}

		/** 16. 追加合并/多表合一节点（{@link MigrateUnionProcessorNode}，服务 {@code ENG-11.4}）。 */
		public PipelineBuilder addMigrateUnion(String id, String targetTableName) {
			MigrateUnionProcessorNode node = new MigrateUnionProcessorNode();
			node.setId(id);
			node.setName(id);
			node.setTableName(targetTableName);
			return addNode(node);
		}

		/** 17. 数组拆行展开节点（{@link UnwindProcessNode}，服务 {@code ENG-11.5}）。 */
		public PipelineBuilder addUnwind(
				String id, String path, UnwindModel unwindModel,
				boolean preserveNullAndEmptyArrays, String joiner) {
			UnwindProcessNode node = new UnwindProcessNode();
			node.setId(id);
			node.setName(id);
			node.setPath(path);
			node.setUnwindModel(unwindModel != null ? unwindModel : UnwindModel.EMBEDDED);
			node.setPreserveNullAndEmptyArrays(preserveNullAndEmptyArrays);
			if (StringUtils.isNotBlank(joiner)) {
				node.setJoiner(joiner);
			}
			return addNode(node);
		}

		private static String normalizeJsScript(String script) {
			return (script != null && !script.contains("function process"))
					? "function process(record) {\n" + script + "\n}"
					: script;
		}

		public TaskDto build() {
			TaskDto taskDto = baseTask(taskIdHex, name, syncType);
			taskDto.setType(taskType);
			taskDto.setSourceId(sourceConnId);
			taskDto.setSourceName(sourceConnId);
			taskDto.setTargetId(targetConnId);
			taskDto.setTargetName(targetConnId);

			List<Node> nodes = new ArrayList<>();
			List<Edge> edges = new ArrayList<>();
			nodes.add(sourceNode);
			String prevId = sourceNode.getId();
			for (Node<?> p : processors) {
				nodes.add(p);
				edges.add(new Edge(prevId, p.getId()));
				prevId = p.getId();
			}
			nodes.add(targetNode);
			edges.add(new Edge(prevId, targetNode.getId()));
			setDag(taskDto, nodes, edges);
			return taskDto;
		}
	}

	private static DatabaseNode databaseNode(String id, String name, String connId, List<String> tables) {
		DatabaseNode node = new DatabaseNode();
		node.setId(id);
		node.setName(name);
		node.setConnectionId(connId);
		if (tables != null) {
			node.setTableNames(new ArrayList<>(tables));
		}
		return node;
	}

	private static TableNode tableNode(String id, String name, String connId, String tableName) {
		TableNode node = new TableNode();
		node.setId(id);
		node.setName(name);
		node.setConnectionId(connId);
		node.setTableName(tableName);
		return node;
	}

	/** 基础字段：id/name/syncType/status/userId */
	private static TaskDto baseTask(String taskIdHex, String name, String syncType) {
		TaskDto taskDto = new TaskDto();
		taskDto.setId(StringUtils.isBlank(taskIdHex) ? new ObjectId() : new ObjectId(taskIdHex));
		taskDto.setTransformTaskId(new ObjectId().toHexString());
		taskDto.setName(name);
		taskDto.setSyncType(syncType);
		taskDto.setStatus(TaskDto.STATUS_WAIT_RUN);
		taskDto.setUserId(EngineRuntime.DEFAULT_USER_ID);
		taskDto.setFileLog(false);
		taskDto.setDoubleActive(false);
		taskDto.setDataSaving(false);
		taskDto.setOldVersionTimezone(false);
		taskDto.setShareCdcEnable(false);
		return taskDto;
	}

	private static void setDag(TaskDto taskDto, List<Node> nodes, List<Edge> edges) {
		com.tapdata.tm.commons.task.dto.Dag dagDto = new com.tapdata.tm.commons.task.dto.Dag();
		dagDto.setNodes(nodes);
		dagDto.setEdges(edges);
		taskDto.setDag(DAG.build(dagDto));
	}
}
