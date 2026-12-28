package com.tapdata.tm.task.service;

import com.alibaba.fastjson.JSON;
import com.google.common.collect.Lists;
import com.mongodb.client.result.UpdateResult;
import com.tapdata.manager.common.utils.StringUtils;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.*;
import com.tapdata.tm.commons.dag.logCollector.LogCollectorNode;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.*;
import com.tapdata.tm.commons.dag.process.script.py.MigratePyProcessNode;
import com.tapdata.tm.commons.dag.process.script.py.PyProcessNode;
import com.tapdata.tm.commons.dag.vo.FieldChangeRuleGroup;
import com.tapdata.tm.commons.schema.*;
import com.tapdata.tm.commons.schema.bean.SourceTypeEnum;
import com.tapdata.tm.commons.task.dto.Message;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceDefinitionService;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.messagequeue.dto.MessageQueueDto;
import com.tapdata.tm.messagequeue.service.MessageQueueService;
import com.tapdata.tm.metadataInstancesCompare.service.MetadataInstancesCompareService;
import com.tapdata.tm.metadatainstance.entity.MetadataInstancesEntity;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.task.utils.TaskDeletionState;
import com.tapdata.tm.transform.service.MetadataTransformerItemService;
import com.tapdata.tm.transform.service.MetadataTransformerService;
import com.tapdata.tm.utils.GZIPUtil;
import com.tapdata.tm.utils.MapUtils;
import com.tapdata.tm.utils.MongoUtils;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.service.WorkerService;
import com.tapdata.tm.ws.enums.MessageType;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.math.NumberUtils;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Lazy;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * @Author: Zed
 * @Date: 2021/12/17
 * @Description:
 */
@Service
@Slf4j
public class TransformSchemaService {

    public static final String TRANSFORM_UUID = "transformUuid";
    public static final String TRANSFORMED = "transformed";
    private static final AtomicLong LAST_FILE_TRANSFORM_ID = new AtomicLong();
    private final DAGDataService dagDataService;
    private final MetadataInstancesService metadataInstancesService;
    private final TaskService taskService;
    private final MetadataTransformerService metadataTransformerService;
    private final MetadataTransformerItemService metadataTransformerItemService;

    private final DataSourceService dataSourceService;

    private final DataSourceDefinitionService definitionService;

    private MessageQueueService messageQueueService;
    private WorkerService workerService;
    private TaskDagCheckLogService taskDagCheckLogService;
    private LdpService ldpService;
    private static final String IS_DELETED = "is_deleted";
    private static final String QUALIFIED_NAME = "qualified_name";
    @Autowired
    private AgentGroupService agentGroupService;
    @Autowired
    private MetadataInstancesCompareService metadataInstancesCompareService;
    @Autowired
    private FileSchemaRefreshStore fileSchemaRefreshStore;
    @Autowired
    @Lazy
    private FileSchemaRefreshService fileSchemaRefreshService;
    @Autowired
    private TaskScheduler taskScheduler;
    @Autowired
    @Qualifier("FileSchemaRefreshExecutor")
    private Executor fileSchemaRefreshExecutor;

    static boolean fileSource(Node<?> node) {
        return node instanceof TableNode table
                && ("excel".equalsIgnoreCase(table.getDatabaseType()) || "csv".equalsIgnoreCase(table.getDatabaseType()));
    }

    public static boolean hasFileSource(DAG dag) {
        return dag != null && dag.getSourceNodes().stream().anyMatch(TransformSchemaService::fileSource);
    }

    @Autowired
    public TransformSchemaService(DAGDataService dagDataService, MetadataInstancesService metadataInstancesService, TaskService taskService,
                                  DataSourceService dataSourceService, MetadataTransformerService metadataTransformerService,
                                  DataSourceDefinitionService definitionService, MetadataTransformerItemService metadataTransformerItemService,
                                  MessageQueueService messageQueueService, WorkerService workerService, TaskDagCheckLogService taskDagCheckLogService,
                                  LdpService ldpService) {
        this.dagDataService = dagDataService;
        this.metadataInstancesService = metadataInstancesService;
        this.taskService = taskService;
        this.metadataTransformerService = metadataTransformerService;
        this.dataSourceService = dataSourceService;
        this.definitionService = definitionService;
        this.metadataTransformerItemService = metadataTransformerItemService;
        this.messageQueueService = messageQueueService;
        this.workerService = workerService;
        this.taskDagCheckLogService = taskDagCheckLogService;
        this.ldpService = ldpService;
    }

    @Value("${tm.transform.batch.num:1000}")
    private int transformBatchNum;

    public void transformSchema(DAG dag, UserDetail user, ObjectId taskId) {
        transformSchema(dag, user, taskId, null);
    }

    public void transformSchema(DAG dag, UserDetail user, ObjectId taskId, String expectedEditVersion) {
        TaskDto taskDto = taskService.checkExistById(taskId);
        if (expectedEditVersion != null && !Objects.equals(expectedEditVersion, taskDto.getEditVersion())) {
            log.debug("Skipped stale database transform for task {}, expected editVersion={}, current={}",
                    taskId, expectedEditVersion, taskDto.getEditVersion());
            return;
        }
        taskDto.setDag(dag);
        try {
            transformSchema(taskDto, user, true, expectedEditVersion);
        } catch (Exception e) {
            Query query = expectedEditVersion != null
                    ? new Query(Criteria.where("_id").is(taskId).and("editVersion").is(expectedEditVersion))
                    : new Query(Criteria.where("_id").is(taskId));
            taskService.update(query, Update.update("transformDagHash", 0));
        }
    }

    void transformSavedFileTask(ObjectId taskId, String editVersion, UserDetail user) {
        transformSavedFileTask(taskId, editVersion, user, Instant.now().plusSeconds(95));
    }

    private void transformSavedFileTask(ObjectId taskId, String editVersion, UserDetail user, Instant deadline) {
        TaskDto task = taskService.checkExistById(taskId);
        if (Objects.equals(editVersion, task.getEditVersion()) && hasFileSource(task.getDag())
                && !Boolean.TRUE.equals(task.getTransformed())) {
            String transformId = nextFileTransformId(task, System.currentTimeMillis());
            if (fileSchemaRefreshStore.beginPendingTransform(task, transformId)) {
                runSavedFileTransform(task, transformId, user);
            } else if (Instant.now().isBefore(deadline)) {
                retryFileTransform(() -> transformSavedFileTask(taskId, editVersion, user, deadline),
                        () -> log.warn("Saved file model transform queue rejected task {}", taskId));
            }
        }
    }

    long ordinaryFileLeaseEnd(TaskDto task) {
        return fileSchemaRefreshStore.ordinaryLeaseEnd(task);
    }

    boolean recoverFileTransformOnStart(TaskDto starting, UserDetail user) {
        TaskDto saved = taskService.checkExistById(starting.getId(), user);
        if (!Objects.equals(starting.getEditVersion(), saved.getEditVersion()) || Boolean.TRUE.equals(saved.getTransformed())
                || !hasFileSource(saved.getDag())) {
            return false;
        }
        String transformId = nextFileTransformId(saved, System.currentTimeMillis());
        if (!fileSchemaRefreshStore.beginPendingTransform(saved, transformId)) {
            return false;
        }
        runSavedFileTransform(saved, transformId, user);
        return true;
    }

    private void runSavedFileTransform(TaskDto task, String transformId, UserDetail user) {
        try {
            TransformerWsMessageDto parameters = getTransformParam(task, user);
            parameters.getOptions().setUuid(transformId);
            runTransform(task, parameters, true, user);
        } catch (RuntimeException error) {
            fileSchemaRefreshStore.finishOrdinaryTransform(task.getId(), transformId);
            throw error;
        }
    }

    void retryFileTransform(Runnable action, Runnable onRejected) {
        try {
            taskScheduler.schedule(() -> {
                try {
                    fileSchemaRefreshExecutor.execute(action);
                } catch (RejectedExecutionException rejected) {
                    onRejected.run();
                }
            }, Instant.now().plusMillis(500));
        } catch (RejectedExecutionException rejected) {
            onRejected.run();
        }
    }

    public TransformerWsMessageDto getTransformParam(TaskDto taskDto, UserDetail user) {
        return getTransformParam(taskDto, user, false);
    }

    public TransformerWsMessageDto getTransformParam(TaskDto taskDto, List<String> includes, UserDetail user) {
        return getTransformParam(taskDto, user, includes, false);
    }

    public TransformerWsMessageDto getTransformParam(TaskDto taskDto, UserDetail user, boolean allParam) {
        return getTransformParam(taskDto, user, null, allParam);
    }
    public TransformerWsMessageDto getTransformParam(TaskDto taskDto, UserDetail user, List<String> includes, boolean allParam) {
        return getTransformParam(taskDto, user, includes, allParam, null);
    }

    private TransformerWsMessageDto getTransformParam(TaskDto taskDto, UserDetail user, List<String> includes,
                                                       boolean allParam, FileSchemaRefreshStore.Operation refresh) {
        return getTransformParam(taskDto, user, includes, allParam, refresh, true, new HashMap<>(), taskDto.getDag(), Set.of());
    }

    private TransformerWsMessageDto getTransformParam(TaskDto taskDto, UserDetail user, List<String> includes,
                                                       boolean allParam, FileSchemaRefreshStore.Operation refresh,
                                                       boolean reusePublishedFileModel,
                                                       Map<String, List<SchemaTransformerResult>> results, DAG savedDag,
                                                       Set<String> reloadedNodes) {
        log.debug("start transform schema, task = {}, user = {}", taskDto, user);
        taskDto.setUserId(user.getUserId());
        DAG dag = taskDto.getDag();

        Map<String, List<SchemaTransformerResult>> lastBatchResults = new HashMap<>();

        dag.addNodeEventListener(new Node.EventListener<Object>() {
            @Override
            public void onTransfer(List<Object> inputSchemaList, Object schema, Object outputSchema, String nodeId) {
                List<SchemaTransformerResult> schemaTransformerResults = results.get(nodeId);
                if (schemaTransformerResults == null) {
                    return;
                }
                List<Schema> outputSchemaList;
                if (outputSchema instanceof List) {
                    outputSchemaList = (List) outputSchema;

                } else {
                    Schema outputSchema1 = (Schema) outputSchema;
                    outputSchemaList = Lists.newArrayList(outputSchema1);
                }

                List<String> sourceQualifiedNames = outputSchemaList.stream().map(Schema::getQualifiedName).collect(Collectors.toList());
                Criteria criteria = Criteria.where(QUALIFIED_NAME).in(sourceQualifiedNames);
                Query query = new Query(criteria);
                query.fields().include("_id", QUALIFIED_NAME);
                List<MetadataInstancesEntity> all = metadataInstancesService.findAll(query, user);
                Map<String, MetadataInstancesEntity> metaMaps = all.stream().collect(Collectors.toMap(MetadataInstancesEntity::getQualifiedName, m -> m, (m1, m2) -> m1));
                for (SchemaTransformerResult schemaTransformerResult : schemaTransformerResults) {
                    if (Objects.isNull(schemaTransformerResult)) {
                        continue;
                    }
                    MetadataInstancesEntity metadataInstancesEntity = metaMaps.get(schemaTransformerResult.getSinkQulifiedName());
                    if (metadataInstancesEntity != null && metadataInstancesEntity.getId() != null) {
                        schemaTransformerResult.setSinkTableId(metadataInstancesEntity.getId().toHexString());
                    }
                }
            }

            @Override
            public void schemaTransformResult(String nodeId, Node node, List<SchemaTransformerResult> schemaTransformerResults) {
                List<SchemaTransformerResult> results1 = results.get(nodeId);
                if (CollectionUtils.isNotEmpty(results1)) {
                    results1.addAll(schemaTransformerResults);
                } else {
                    results.put(nodeId, schemaTransformerResults);
                }
                lastBatchResults.put(nodeId, schemaTransformerResults);
            }

            @Override
            public List<SchemaTransformerResult> getSchemaTransformResult(String nodeId) {
                return lastBatchResults.get(nodeId);
            }
        });

        DAG.Options options = new DAG.Options(taskDto.getRollback(), taskDto.getRollbackTable());
        options.setSyncType(taskDto.getSyncType());
        options.setBatchNum(transformBatchNum);
        if (StringUtils.isBlank(options.getUuid())) {
            //考虑到先后问题，采用毫秒级时间戳更好一点
            options.setUuid(hasFileSource(dag) ? nextFileTransformId(taskDto, System.currentTimeMillis())
                    : String.valueOf(System.currentTimeMillis()));
        }
        if (CollectionUtils.isNotEmpty(includes)) {
            options.setIncludes(includes);
        }
        // update metaTransformer version
        if (refresh == null && !hasFileSource(taskDto.getDag())) {
            updateTransformerVersions(taskDto, options.getUuid());
        }

        List<Node> dagNodes = dag.getNodes();
        List<String> tableNames = new ArrayList<>();
        dag.getSourceNode().forEach(node -> {
            if (node != null) {
                tableNames.addAll(node.getTableNames());
            }
        });
        dagNodes.forEach(node -> {
            node.setService(dagDataService);
            node.getDag().setTaskId(taskDto.getId());

            if (node instanceof DataParentNode dataParentNode) {
                Optional.ofNullable(dataParentNode.getFieldChangeRules()).ifPresent(fieldChangeRules -> {
                    if (null == options.getFieldChangeRules()) {
                        options.setFieldChangeRules(new FieldChangeRuleGroup());
                    }
                    options.getFieldChangeRules().addAll(node.getId(), fieldChangeRules);
                });
                boolean skip = false;
                if (dataParentNode instanceof TableNode tableNode && "dropTable".equals(tableNode.getExistDataProcessMode())) {
                    skip = true;
                }else if(dataParentNode instanceof DatabaseNode databaseNode && "dropTable".equals(databaseNode.getExistDataProcessMode())){
                    skip = true;
                }
                if(!skip){
                    Map<String,List<DifferenceField>> differenceFieldMap = metadataInstancesCompareService.getMetadataInstancesComparesByType(node.getId(), ((DataParentNode<?>) node).getApplyCompareRules());
                    if(MapUtils.isNotEmpty(differenceFieldMap)){
                        options.setDifferenceFields(differenceFieldMap);
                    }
                }
            }
            if (node instanceof TableRenameProcessNode) {
                TableRenameProcessNode tableRenameProcessNode = (TableRenameProcessNode) node;
                options.setTableRenameRelationMap(DAG.getConvertTableNameMap(tableRenameProcessNode, tableNames));
            }
        });
        List<Node> nodes = dagNodes;

        List<MetadataInstancesDto> metadataList = new ArrayList<>();
        Map<String, DataSourceConnectionDto> dataSourceMap = new HashMap<>();
        Map<String, DataSourceDefinitionDto> definitionDtoMap = new HashMap<>();
        Map<String, TaskDto> taskMap = new HashMap<>();

        List<String> connectionIds = nodes.stream().filter(n -> n instanceof DataParentNode).map(n -> ((DataParentNode) n).getConnectionId()).collect(Collectors.toList());
        Criteria idCriteria = Criteria.where("_id").in(connectionIds);
        Query query = new Query(idCriteria);
        //TODO query 需要限制好参数
        List<DataSourceConnectionDto> dataSources = dataSourceService.findAll(query);


        if (CollectionUtils.isNotEmpty(dataSources)) {
            dataSourceMap = dataSources.stream().collect(Collectors.toMap(d -> d.getId().toHexString(), d -> d, (d1, d2) -> d1));
            Set<String> dbTypes = dataSources.stream().map(DataSourceConnectionDto::getDatabase_type).collect(Collectors.toSet());
            List<DataSourceDefinitionDto> definitionDtos = definitionService.getByDataSourceType(new ArrayList<>(dbTypes), user);
            if (CollectionUtils.isNotEmpty(definitionDtos)) {
                definitionDtoMap = definitionDtos.stream().collect(Collectors.toMap(DataSourceDefinitionDto::getType, d -> d, (d1, d2) -> d1));
            }
        }

        final List<String> fileSource = Lists.newArrayList("xml", "json", "excel", "csv");
        Map<String, String> fileSourceQualifiedNames = new HashMap<>();
        Map<String, TableNode> fileSources = fileSourcesById(dag);
        Map<String, TableNode> savedFileSources = fileSourcesById(savedDag);
        Map<String, Optional<FileSchemaRefreshStore.Operation>> publishedFileModels = new HashMap<>();
        Set<String> sourceNodeIds = dag.getSourceNodes().stream().map(Node::getId).collect(Collectors.toSet());
        if (!allParam) {
            List<String> qualifiedNames = new ArrayList<>();
            Set<String> reloadedNames = new HashSet<>();
            for (Node node : nodes) {
                if (node instanceof TableNode) {
                    String connectionId = ((TableNode) node).getConnectionId();
                    DataSourceConnectionDto dataSourceConnectionDto = dataSourceMap.get(connectionId);
                    DataSourceDefinitionDto dataSourceDefinitionDto = definitionDtoMap.get(dataSourceConnectionDto.getDatabase_type());
                    String qualifiedName = metadataInstancesService.getQualifiedNameByNodeId(node, user, dataSourceConnectionDto, dataSourceDefinitionDto, taskDto.getId().toHexString());

                    if (sourceNodeIds.contains(node.getId()) && fileSource(node)) {
                        fileSourceQualifiedNames.put(node.getId(), qualifiedName);
                    } else if (fileSource.contains(dataSourceDefinitionDto.getPdkId())) {
                        int i = qualifiedName.lastIndexOf("_");
                        qualifiedName = qualifiedName.substring(0, i);
                    }
                    qualifiedNames.add(qualifiedName);
                    if (node.getId() != null && reloadedNodes.contains(node.getId())) {
                        reloadedNames.add(qualifiedName);
                    }
                } else if (node instanceof DatabaseNode) {
                    String connectionId = ((DatabaseNode) node).getConnectionId();
                    DataSourceConnectionDto dataSourceConnectionDto = dataSourceMap.get(connectionId);
                    DataSourceDefinitionDto dataSourceDefinitionDto = definitionDtoMap.get(dataSourceConnectionDto.getDatabase_type());

                    List<String> metas = metadataInstancesService.findDatabaseNodeQualifiedName(node.getId(), user, taskDto, dataSourceConnectionDto, dataSourceDefinitionDto, includes);
                    if (fileSource.contains(dataSourceDefinitionDto.getPdkId())) {
                        metas = metas.stream().map(q -> {
                            int i = q.lastIndexOf("_");
                            return q.substring(0, i);
                        }).collect(Collectors.toList());
                    }
                    qualifiedNames.addAll(metas);
                    if (node.getId() != null && reloadedNodes.contains(node.getId())) {
                        reloadedNames.addAll(metas);
                    }
                }
            }

            if (CollectionUtils.isNotEmpty(qualifiedNames)) {
                //优先获取逻辑表，没有找到的话，取物理表的。
                metadataList = currentFileInputs(metadataInstancesService.findByQualifiedNameNotDelete(
                        qualifiedNames, user, "histories"), taskDto.getId(), fileSources, fileSourceQualifiedNames,
                        savedFileSources);
                metadataList.removeIf(model -> taskDto.getId().toHexString().equals(model.getTaskId())
                        && (model.getNodeId() == null ? reloadedNames.contains(model.getQualifiedName())
                        : reloadedNodes.contains(model.getNodeId())));
                Map<String, MetadataInstancesDto> qualifiedMap = metadataList.stream().collect(Collectors.toMap(MetadataInstancesDto::getQualifiedName, m -> m, (m1, m2) -> m1));
                qualifiedNames.removeAll(qualifiedMap.keySet());
                Set<String> physicalNames = new LinkedHashSet<>(qualifiedNames);
                fileSourceQualifiedNames.values().stream()
                        .filter(name -> qualifiedMap.containsKey(name)
                                && CollectionUtils.isEmpty(qualifiedMap.get(name).getFields()))
                        .forEach(physicalNames::add);
                qualifiedNames = physicalNames.stream().map(q -> {
                    int i = q.lastIndexOf("_");
                    return q.substring(0, i);
                }).collect(Collectors.toList());
                List<MetadataInstancesDto> metadataList1 = metadataInstancesService.findByQualifiedNameNotDelete(qualifiedNames, user, "histories");
                for (MetadataInstancesDto metadataInstancesDto : metadataList1) {
                    String taskQualifiedName = metadataInstancesDto.getQualifiedName() + "_" + taskDto.getId().toHexString();
                    if (!qualifiedMap.containsKey(taskQualifiedName)) {
                        metadataInstancesDto.setQualifiedName(taskQualifiedName);
                    }
                    List<Field> fields = metadataInstancesDto.getFields();
                    if (CollectionUtils.isNotEmpty(fields)) {
                        for (Field field : fields) {
                            field.setPreviousFieldName(field.getFieldName());
                        }
                    }
                    metadataList.add(metadataInstancesDto);
                }
            }
        } else {
            for (TableNode node : fileSources.values()) {
                DataSourceConnectionDto connection = dataSourceMap.get(node.getConnectionId());
                if (connection != null && definitionDtoMap.containsKey(connection.getDatabase_type())) {
                    fileSourceQualifiedNames.put(node.getId(), metadataInstancesService.getQualifiedNameByNodeId(
                            node, user, connection, definitionDtoMap.get(connection.getDatabase_type()),
                            taskDto.getId().toHexString()));
                }
            }
            Criteria criteria = Criteria.where("taskId").is(taskDto.getId().toHexString())
                    .and(IS_DELETED).ne(true)
                    .and("sourceType").is(SourceTypeEnum.VIRTUAL.name());
            Query query1 = new Query(criteria);
            query1.fields().exclude("histories");
            metadataList = currentFileInputs(metadataInstancesService.findAllDto(query1, user),
                    taskDto.getId(), fileSources, fileSourceQualifiedNames, savedFileSources);
            Set<String> loadedNames = metadataList.stream().filter(model -> CollectionUtils.isNotEmpty(model.getFields()))
                    .map(MetadataInstancesDto::getQualifiedName)
                    .collect(Collectors.toSet());
            List<String> missingFileNames = fileSourceQualifiedNames.values().stream()
                    .filter(Objects::nonNull).filter(name -> !loadedNames.contains(name))
                    .map(name -> name.substring(0, name.lastIndexOf("_"))).distinct().toList();
            if (!missingFileNames.isEmpty()) {
                metadataList.addAll(metadataInstancesService.findByQualifiedNameNotDelete(
                        missingFileNames, user, "histories"));
            }

        }
        getLogCollectorMetadataInstancesDto(dag,user,metadataList);
        List<MetadataInstancesDto> databaseSchemes = metadataInstancesService.findDatabaseSchemeNoHistory(connectionIds, user);
        metadataList.addAll(databaseSchemes);

        Criteria criteria = Criteria.where("dataFlowId").is(taskDto.getId().toHexString());
        List<MetadataTransformerDto> metadataTransformerDtos = metadataTransformerService.findAllDto(new Query(criteria), user);
        Map<String, MetadataTransformerDto> metadataTransformerDtoMap = metadataTransformerDtos.stream().collect(Collectors.toMap(m -> m.getDataFlowId() + m.getStageId(), m -> m, (m1, m2) -> m1));


        TransformerWsMessageDto transformerWsMessageDto = new TransformerWsMessageDto(taskDto, options, metadataList, dataSourceMap, definitionDtoMap, user.getUserId()
                , user.getUsername(), metadataTransformerDtoMap, MessageType.TRANSFORMER.getType(),getTableNodeSameMetadataInstances(taskDto,user));
        if (fileSchemaRefreshStore != null && !fileSources.isEmpty()) {
            Map<String, MetadataInstancesDto> models = new HashMap<>();
            Map<String, MetadataInstancesDto> taskModelsByNode = new HashMap<>();
            Map<String, MetadataInstancesDto> legacyTaskModels = new HashMap<>();
            for (MetadataInstancesDto model : metadataList) {
                if (taskDto.getId().toHexString().equals(model.getTaskId())) {
                    if (model.getNodeId() != null) {
                        taskModelsByNode.putIfAbsent(model.getNodeId(), model);
                    } else if (model.getQualifiedName() != null) {
                        legacyTaskModels.putIfAbsent(model.getQualifiedName(), model);
                    }
                }
            }
            for (TableNode table : fileSources.values()) {
                String nodeId = table.getId();
                if (nodeId != null && reloadedNodes.contains(nodeId)) {
                    continue;
                }
                MetadataInstancesDto input;
                if (refresh != null && refresh.getNodeId().equals(nodeId)) {
                    input = refresh.getModel();
                } else {
                    input = taskModelsByNode.get(nodeId);
                    if (input == null) {
                        input = legacyTaskModels.get(fileSourceQualifiedNames.get(nodeId));
                    }
                    if (input == null) {
                        input = findLegacyFileInput(taskDto.getId(), table, dag, savedDag, savedFileSources.get(nodeId), user);
                    }
                    if (input == null && reusePublishedFileModel) {
                        input = publishedFileModel(taskDto.getId(), table, publishedFileModels)
                                .map(FileSchemaRefreshStore.Operation::getPublishedModel).orElse(null);
                    }
                }
                if (input != null) {
                    models.put(nodeId, input);
                }
            }
            transformerWsMessageDto.setFileModelsByNode(models);
        }
        return transformerWsMessageDto;

    }

    private static Map<String, TableNode> fileSourcesById(DAG dag) {
        Map<String, TableNode> result = new HashMap<>();
        if (dag != null) {
            for (Node<?> source : dag.getSourceNodes()) {
                if (source instanceof TableNode table && fileSource(table)) {
                    result.put(table.getId(), table);
                }
            }
        }
        return result;
    }

    void preserveLegacyFileModelInputs(TaskDto saved, DAG editedDag) {
        Map<String, TableNode> previous = fileSourcesById(saved.getDag());
        for (TableNode edited : fileSourcesById(editedDag).values()) {
            TableNode old = previous.get(edited.getId());
            if (old != null && !FileSchemaRefreshStore.inputFingerprint(old)
                    .equals(FileSchemaRefreshStore.inputFingerprint(edited))) {
                fileSchemaRefreshStore.recordLegacyInput(saved.getId(), old, uniqueLegacyFileSource(saved.getDag(), old));
            }
        }
    }

    private static boolean uniqueLegacyFileSource(DAG dag, TableNode source) {
        String connectionId = source.getConnectionId();
        String tableName = source.getTableName();
        return dag != null && connectionId != null && ObjectId.isValid(connectionId) && StringUtils.isNotBlank(tableName)
                && dag.getNodes().stream().noneMatch(node -> node instanceof TableNode table
                        && !Objects.equals(source.getId(), table.getId())
                        && connectionId.equals(table.getConnectionId()) && tableName.equals(table.getTableName()));
    }

    private MetadataInstancesDto findLegacyFileInput(ObjectId taskId, TableNode source, DAG dag, DAG savedDag,
            TableNode saved, UserDetail user) {
        if (saved == null || !uniqueLegacyFileSource(dag, source) || !uniqueLegacyFileSource(savedDag, saved)) {
            return null;
        }
        String fingerprint = FileSchemaRefreshStore.inputFingerprint(source);
        if (!fingerprint.equals(FileSchemaRefreshStore.inputFingerprint(saved))) {
            return null;
        }
        Query query = Query.query(new Criteria().andOperator(
                Criteria.where("taskId").is(taskId.toHexString()).and(IS_DELETED).ne(true),
                FileSchemaRefreshStore.legacyFileModel(source))).limit(2);
        query.fields().exclude("histories");
        List<MetadataInstancesDto> candidates = metadataInstancesService.findAllDto(query, user);
        if (candidates.size() != 1) {
            return null;
        }
        MetadataInstancesDto model = candidates.get(0);
        String storedFingerprint = model.getFileModelInputFingerprint();
        return storedFingerprint == null || storedFingerprint.equals(fingerprint) ? model : null;
    }

    private List<MetadataInstancesDto> currentFileInputs(List<MetadataInstancesDto> inputs, ObjectId taskId,
            Map<String, TableNode> sources, Map<String, String> qualifiedNames,
            Map<String, TableNode> savedSources) {
        List<MetadataInstancesDto> models = new ArrayList<>(inputs);
        if (fileSchemaRefreshStore != null && !sources.isEmpty()) {
            models.removeIf(model -> taskId.toHexString().equals(model.getTaskId())
                    && !matchesFileInput(model, sources, qualifiedNames, savedSources));
        }
        return models;
    }

    private boolean matchesFileInput(MetadataInstancesDto model, Map<String, TableNode> sources,
            Map<String, String> qualifiedNames, Map<String, TableNode> savedSources) {
        TableNode source = sources.get(model.getNodeId());
        if (source == null) {
            if (model.getNodeId() != null || model.getQualifiedName() == null) {
                return true;
            }
            List<String> matches = qualifiedNames.entrySet().stream()
                    .filter(entry -> model.getQualifiedName().equals(entry.getValue()))
                    .map(Map.Entry::getKey).toList();
            if (matches.isEmpty()) {
                return true;
            }
            if (matches.size() != 1) {
                return false;
            }
            source = sources.get(matches.get(0));
        }
        String qualifiedName = qualifiedNames.get(source.getId());
        if (qualifiedName != null && !qualifiedName.equals(model.getQualifiedName())) {
            return false;
        }
        String fingerprint = model.getFileModelInputFingerprint();
        if (fingerprint != null) {
            return fingerprint.equals(FileSchemaRefreshStore.inputFingerprint(source));
        }
        TableNode saved = savedSources.get(source.getId());
        if (model.getSource() != null) {
            String connectionId = model.getSource().get_id();
            if (StringUtils.isBlank(connectionId) && model.getSource().getId() != null) {
                connectionId = model.getSource().getId().toHexString();
            }
            if (StringUtils.isNotBlank(connectionId) && !connectionId.equals(source.getConnectionId())) {
                return false;
            }
        }
        return saved != null && (saved == source || FileSchemaRefreshStore.inputFingerprint(saved)
                .equals(FileSchemaRefreshStore.inputFingerprint(source)));
    }

    private Optional<FileSchemaRefreshStore.Operation> publishedFileModel(ObjectId taskId, TableNode source,
            Map<String, Optional<FileSchemaRefreshStore.Operation>> published) {
        return published.computeIfAbsent(source.getId(),
                nodeId -> Optional.ofNullable(fileSchemaRefreshStore.published(taskId, source)));
    }

    private void updateTransformerVersions(TaskDto taskDto, String transformId) {
        taskDto.getDag().getTargets().forEach(target ->
                metadataTransformerService.updateVersion(taskDto.getId().toHexString(), target.getId(), transformId));
    }

    protected void getLogCollectorMetadataInstancesDto(DAG dag,UserDetail user,List<MetadataInstancesDto> metadataInstancesDtoList) {
        dag.getNodes().forEach(node -> {
            if(node instanceof LogCollectorNode){
                LogCollectorNode logNode = (LogCollectorNode) node;
                Map<String, String> logNodeMap = metadataInstancesService.findKVByNode(logNode.getId());
                if(CollectionUtils.isNotEmpty(logNodeMap.values())){
                    Criteria criteriaTable = Criteria.where(QUALIFIED_NAME).in(logNodeMap.values()).and(IS_DELETED).ne(true);
                    Query queryMetadata = new Query();
                    queryMetadata.addCriteria(criteriaTable);
                    metadataInstancesDtoList.addAll(metadataInstancesService.findAllDto(queryMetadata, user));
                }
            }
        });
    }

    protected Map<String,List<String>> getTableNodeSameMetadataInstances(TaskDto taskDto,UserDetail user){

        return taskDto.getDag().getSourceNodes().stream().filter(node -> node instanceof TableNode)
                .collect(Collectors.groupingBy(node -> {
                    return metadataInstancesService.getQualifiedNameByNodeId(node,user,null,null,taskDto.getId().toHexString());
                },Collectors.mapping(Node::getId, Collectors.toList())));
    }

    public void transformSchema(TaskDto taskDto, UserDetail user) {
        transformSchema(taskDto, user, true);
    }

    static void validateFileSources(DAG dag) {
        if (dag != null) {
            for (Node<?> node : dag.getSourceNodes()) {
                if (node instanceof TableNode table && fileSource(table)) {
                    FileSchemaRefreshService.validateFileNode(table);
                }
            }
        }
    }

    public static int reloadFileSourceCount(DAG dag, String nodeIds) {
        // Match discovery's node IDs, including targeted refreshes in mixed-source tasks.
        Set<String> files = fileSourcesById(dag).keySet();
        if (nodeIds != null) {
            files.retainAll(new HashSet<>(Arrays.asList(nodeIds.split(","))));
        }
        return files.size();
    }

    private static Map<String, TableNode> reloadSources(TaskDto task, Set<String> reloadedNodes) {
        validateFileSources(task.getDag());
        Map<String, TableNode> sources = fileSourcesById(task.getDag());
        sources.keySet().retainAll(reloadedNodes);
        return sources;
    }

    public void transformReloadedFileSchema(TaskDto task, UserDetail user, Set<String> reloadedNodes, long deadline) {
        TaskDto current = task;
        Map<String, TableNode> sources = reloadSources(task, reloadedNodes);
        String transformId = nextFileTransformId(task, System.currentTimeMillis());
        if (!fileSchemaRefreshStore.beginOrdinaryTransform(task, transformId, new HashSet<>(sources.keySet()))) {
            current = awaitSavedEdit(task, user, deadline);
            // A failed save may release its claim with transformed=false, even before the first poll.
            // Retry once against the fresh snapshot. The store still checks the edit, transform and fences.
            sources = reloadSources(current, reloadedNodes);
            transformId = nextFileTransformId(current, System.currentTimeMillis());
            if (!fileSchemaRefreshStore.beginOrdinaryTransform(current, transformId, new HashSet<>(sources.keySet()))) {
                throw reloadConflict();
            }
        }
        try {
            Map<String, MetadataInstancesDto> inputs = sources.isEmpty() ? Map.of()
                    : fileSchemaRefreshService.discoverReload(current, sources, user,
                            FileSchemaRefreshService.RELOAD_PHASE_TIMEOUT_MS);
            TransformerWsMessageDto parameters = getTransformParam(current, user, null, false, null, false,
                    new HashMap<>(), current.getDag(), reloadedNodes);
            if (!inputs.isEmpty()) {
                parameters.getFileModelsByNode().putAll(inputs);
            }
            parameters.getOptions().setUuid(transformId);
            FileSchemaRefreshService.checkReloadInterrupted();
            if (!fileSchemaRefreshStore.renewReload(current.getId(), transformId)) {
                throw reloadRejection(current, transformId);
            }
            if (checkTaskContainJs(current)) {
                dispatchReload(current, parameters, user, transformId);
            } else {
                TransformerWsMessageResult result = transformLocally(current, parameters);
                if (MapUtils.isNotEmpty(result.getTransformSchema())) {
                    throw new FileSchemaRefreshService.RefreshRequestException(
                            HttpStatus.BAD_GATEWAY, "FILE_SCHEMA_LOAD_FAILED");
                }
                FileSchemaRefreshService.checkReloadInterrupted();
                if (!transformerResult(user, result, false, null)) {
                    throw reloadRejection(current, transformId);
                }
            }
        } catch (RuntimeException error) {
            fileSchemaRefreshStore.finishOrdinaryTransform(task.getId(), transformId);
            throw error;
        }
    }

    private FileSchemaRefreshService.RefreshRequestException reloadRejection(TaskDto task, String transformId) {
        // Only the matching receipt can distinguish an expired lease from a superseded edit.
        var result = fileSchemaRefreshStore.reloadResult(task, transformId, false);
        return result == FileSchemaRefreshStore.ReloadResult.TIMED_OUT ? reloadTimeout() : reloadConflict();
    }

    private void dispatchReload(TaskDto task, TransformerWsMessageDto parameters, UserDetail user, String transformId) {
        long started = System.nanoTime();
        try {
            sendTransformer(parameters, user);
        } catch (RuntimeException failure) {
            log.warn("Failed to dispatch file model transform for task {}: {}", task.getId(),
                    FileSchemaRefreshService.failureSummary(failure));
            throw new FileSchemaRefreshService.RefreshRequestException(HttpStatus.BAD_GATEWAY, "FILE_SCHEMA_LOAD_FAILED");
        }
        // A callback can run on another TM. Only a committed receipt can acknowledge this request.
        long delay = 50;
        while (true) {
            FileSchemaRefreshService.checkReloadInterrupted();
            long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            long remaining = FileSchemaRefreshStore.ORDINARY_LEASE_MILLIS - elapsed;
            switch (fileSchemaRefreshStore.reloadResult(task, transformId, remaining <= 0)) {
                case PUBLISHED -> { return; }
                case SUPERSEDED -> throw reloadConflict();
                case FAILED -> throw new FileSchemaRefreshService.RefreshRequestException(
                        HttpStatus.BAD_GATEWAY, "FILE_SCHEMA_LOAD_FAILED");
                case TIMED_OUT -> throw reloadTimeout();
                case RUNNING -> pauseReload(Math.min(delay, remaining));
            }
            delay = Math.min(500, delay * 2);
        }
    }

    private static FileSchemaRefreshService.RefreshRequestException reloadTimeout() {
        return new FileSchemaRefreshService.RefreshRequestException(HttpStatus.GATEWAY_TIMEOUT, "FILE_SCHEMA_LOAD_TIMEOUT");
    }

    private static void pauseReload(long millis) {
        if (millis <= 0) {
            throw reloadTimeout();
        }
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new FileSchemaRefreshService.RefreshRequestException(
                    HttpStatus.SERVICE_UNAVAILABLE, "FILE_SCHEMA_LOAD_INTERRUPTED");
        }
    }

    private TaskDto awaitSavedEdit(TaskDto task, UserDetail user, long deadline) {
        if (task.getId() == null) {
            throw reloadConflict();
        }
        long delay = 150;
        // Only poll the projected claim. Back off on long saves and load the full DAG once.
        while (true) {
            FileSchemaRefreshService.remainingReloadTime(deadline);
            boolean saving = fileSchemaRefreshStore.savingFileEdit(task);
            long remaining = FileSchemaRefreshService.remainingReloadTime(deadline);
            if (!saving) {
                break;
            }
            pauseReload(Math.min(delay, remaining));
            delay = Math.min(delay * 2, 1_000);
        }
        TaskDto current;
        try {
            current = taskService.checkExistById(task.getId(), user);
        } catch (BizException error) {
            if (!TaskServiceImpl.TASK_NOT_FOUND.equals(error.getErrorCode())) {
                throw error;
            }
            throw reloadConflict();
        }
        if (current == null || TaskDeletionState.isDeletingStatus(current.getStatus())) {
            throw reloadConflict();
        }
        FileSchemaRefreshService.remainingReloadTime(deadline);
        if (!Objects.equals(task.getEditVersion(), current.getEditVersion())) {
            throw reloadConflict();
        }
        return current;
    }

    private static FileSchemaRefreshService.RefreshRequestException reloadConflict() {
        return new FileSchemaRefreshService.RefreshRequestException(HttpStatus.CONFLICT, "FILE_SCHEMA_RELOAD_CONFLICT");
    }

    static String nextFileTransformId(TaskDto task, long now) {
        long minimum = Math.max(now, NumberUtils.toLong(task.getTransformUuid()) + 1);
        return String.valueOf(LAST_FILE_TRANSFORM_ID.updateAndGet(previous -> Math.max(minimum, previous + 1)));
    }

    public List<SchemaTransformerResult> previewFileTask(TaskDto draft, UserDetail user, DAG savedDag) {
        if (checkTaskContainJs(draft)) {
            throw new FileSchemaRefreshService.RefreshRequestException(
                    HttpStatus.BAD_REQUEST, "FILE_SCHEMA_PREVIEW_REQUIRES_ENGINE");
        }
        if (draft.getId() == null) {
            draft.setId(new ObjectId());
        }
        Map<String, List<SchemaTransformerResult>> results = new HashMap<>();
        TransformerWsMessageDto parameters = getTransformParam(draft, user, null, false, null, false, results, savedDag, Set.of());
        Map<String, List<Message>> errors = draft.getDag().transformSchema(
                null, new DAGDataServiceImpl(parameters), parameters.getOptions());
        if (MapUtils.isNotEmpty(errors) || fileSourcesById(draft.getDag()).values().stream()
                .anyMatch(node -> node.getSchema() == null || CollectionUtils.isEmpty(node.getSchema().getFields()))) {
            throw new FileSchemaRefreshService.RefreshRequestException(HttpStatus.BAD_REQUEST, "FILE_SCHEMA_PREVIEW_FAILED");
        }
        return results.values().stream().flatMap(Collection::stream).toList();
    }

    /**
     *
     * @param taskDto
     * @param user
     * @param checkJs 传true为需要检测js节点， false为补救措施，直接走tm推演。
     */
    public void transformSchema(TaskDto taskDto, UserDetail user, boolean checkJs) {
        transformSchema(taskDto, user, checkJs, null);
    }

    private void transformSchema(TaskDto taskDto, UserDetail user, boolean checkJs, String expectedEditVersion) {
        log.debug("start transform schema, task = {}, user = {}", taskDto, user);

        String transformUuid = null;
//        if (TaskDto.SYNC_TYPE_MIGRATE.equals(taskDto.getSyncType())) {
//            DAG dag = taskDto.getDag();
//            if (dag != null) {
//                List<Node> sources = dag.getSources();
//                if (CollectionUtils.isNotEmpty(sources)) {
//                    Node node = sources.get(0);
//                    if (node instanceof DatabaseNode) {
//                        List<String> tableNames = ((DatabaseNode) node).getTableNames();
//                        if (CollectionUtils.isNotEmpty(tableNames)) {
//                            List<String> includes = new ArrayList<>();
//                            for (String tableName : tableNames) {
//                                includes.add(tableName);
//                                if (includes.size() >= transformBatchNum) {
//                                    TransformerWsMessageDto transformParam = getTransformParam(taskDto, includes, user);
//                                    if (transformUuid == null) {
//                                        transformUuid = transformParam.getOptions().getUuid();
//                                    } else {
//                                        transformParam.getOptions().setUuid(transformUuid);
//                                    }
//                                    transformSchema(taskDto, transformParam, checkJs, user);
//                                    includes.clear();
//                                }
//                            }
//                            if (includes.size() != 0) {
//                                TransformerWsMessageDto transformParam = getTransformParam(taskDto, includes, user);
//                                if (transformUuid != null) {
//                                    transformParam.getOptions().setUuid(transformUuid);
//                                }
//                                transformSchema(taskDto, transformParam, checkJs, user);
//                                includes.clear();
//                            }
//                            return;
//                        }
//                    }
//
//                }
//            }
//
//        }

        TransformerWsMessageDto transformParam = getTransformParam(taskDto, user);
        transformSchema(taskDto, transformParam, checkJs, user, expectedEditVersion);
    }

    public boolean transformRefreshedFileModel(TaskDto task, FileSchemaRefreshStore.Operation operation, UserDetail user) {
        String transformId = nextFileTransformId(task, System.currentTimeMillis());
        if (!fileSchemaRefreshStore.begin(operation, transformId, operation.getModel())) {
            return false;
        }
        operation.setTransformId(transformId);
        TaskDto latest = taskService.checkExistById(task.getId(), user);
        if (!Objects.equals(latest.getEditVersion(), operation.getEditVersion())) {
            fileSchemaRefreshStore.stop(operation, "SUPERSEDED", "TASK_VERSION_CHANGED");
            return true;
        }
        TransformerWsMessageDto parameters = getTransformParam(latest, user, null, false, operation);
        parameters.getOptions().setUuid(transformId);
        parameters.setFileRefreshOperationId(operation.getId());
        runTransform(latest, parameters, true, user);
        return true;
    }

    protected void transformSchema(TaskDto taskDto, TransformerWsMessageDto transformParam, boolean checkJs, UserDetail user) {
        transformSchema(taskDto, transformParam, checkJs, user, null);
    }

    private void transformSchema(TaskDto taskDto, TransformerWsMessageDto transformParam, boolean checkJs, UserDetail user,
                                 String expectedEditVersion) {
        String transformId = transformParam.getOptions().getUuid();
        if (fileSchemaRefreshStore != null && hasFileSource(taskDto.getDag())) {
            if (!startSavedFileTransform(taskDto, transformParam)) {
                log.debug("Skipped stale or fenced file transform {} for task {}", transformId, taskDto.getId());
                return;
            }
            try {
                runTransform(taskDto, transformParam, checkJs, user, expectedEditVersion);
            } catch (RuntimeException error) {
                fileSchemaRefreshStore.finishOrdinaryTransform(taskDto.getId(), transformId);
                throw error;
            }
            return;
        }
        Criteria claimCriteria = Criteria.where("_id").is(taskDto.getId());
        if (expectedEditVersion != null) {
            claimCriteria.and("editVersion").is(expectedEditVersion);
        }
        UpdateResult claimResult = taskService.update(Query.query(claimCriteria),
                Update.update(TRANSFORM_UUID, transformId).set(TRANSFORMED, false));
        if (expectedEditVersion != null && (claimResult == null || claimResult.getMatchedCount() == 0)) {
            log.debug("Skipped stale database transform claim {} for task {}, expected editVersion={}",
                    transformId, taskDto.getId(), expectedEditVersion);
            return;
        }
        runTransform(taskDto, transformParam, checkJs, user, expectedEditVersion);
    }

    private boolean startSavedFileTransform(TaskDto task, TransformerWsMessageDto parameters) {
        return fileSchemaRefreshStore.beginOrdinaryTransform(task, parameters.getOptions().getUuid());
    }

    private void runTransform(TaskDto taskDto, TransformerWsMessageDto transformParam, boolean checkJs, UserDetail user) {
        runTransform(taskDto, transformParam, checkJs, user, null);
    }

    private void runTransform(TaskDto taskDto, TransformerWsMessageDto transformParam, boolean checkJs, UserDetail user,
                              String expectedEditVersion) {
        boolean taskContainJs = checkTaskContainJs(taskDto);

        if (checkJs) {
            if (taskContainJs) {
                sendTransformer(transformParam, user);
                return;
            }
        }

        transformerResult(user, transformLocally(taskDto, transformParam, expectedEditVersion));
    }

    private TransformerWsMessageResult transformLocally(TaskDto taskDto, TransformerWsMessageDto transformParam) {
        return transformLocally(taskDto, transformParam, null);
    }

    private TransformerWsMessageResult transformLocally(TaskDto taskDto, TransformerWsMessageDto transformParam,
                                                        String expectedEditVersion) {
        DAGDataServiceImpl dagDataService1 = new DAGDataServiceImpl(transformParam);

        long startTime = System.currentTimeMillis();
        Map<String, List<Message>> transformSchema = taskDto.getDag().transformSchema(null, dagDataService1, transformParam.getOptions());
        long endTime = System.currentTimeMillis();
        log.warn("推演花费 ={}毫秒", (endTime-startTime));
        TransformerWsMessageResult transformerWsMessageResult = new TransformerWsMessageResult();
        transformerWsMessageResult.setTransformSchema(transformSchema);
        transformerWsMessageResult.setUpsertTransformer(dagDataService1.getUpsertTransformer());
        transformerWsMessageResult.setBatchInsertMetaDataList(dagDataService1.getBatchInsertMetaDataList());
        transformerWsMessageResult.setUpsertItems(dagDataService1.getUpsertItems());
        transformerWsMessageResult.setBatchMetadataUpdateMap(dagDataService1.getBatchMetadataUpdateMap());
        transformerWsMessageResult.setTaskId(taskDto.getId().toHexString());
        transformerWsMessageResult.setTransformUuid(transformParam.getOptions().getUuid());
        transformerWsMessageResult.setEditVersion(expectedEditVersion);
        transformerWsMessageResult.setFileRefreshOperationId(transformParam.getFileRefreshOperationId());
        transformerWsMessageResult.setTransformedFileNodes(dagDataService1.transformedFileNodes());
        transformerWsMessageResult.setDag(taskDto.getDag());
        return transformerWsMessageResult;
    }

    public void transformerResult(UserDetail user, TransformerWsMessageResult result) {
        transformerResult(user, result, false);
    }
    public void transformerResult(UserDetail user, TransformerWsMessageResult result, boolean saveHistory) {
        transformerResult(user, result, saveHistory, null);
    }

    void transformerResultWithHistoryV2(UserDetail user, TransformerWsMessageResult result, Runnable saveLegacyDag) {
        transformerResult(user, result, true, saveLegacyDag);
    }

    private boolean transformerResult(UserDetail user, TransformerWsMessageResult result, boolean saveHistory,
                                      Runnable saveLegacyDag) {
        ObjectId taskId = MongoUtils.toObjectId(result.getTaskId());
        boolean checkEditVersion = StringUtils.isNotBlank(result.getEditVersion());
        TaskDto task = checkEditVersion
                ? taskService.checkExistById(taskId, TRANSFORM_UUID, "dag", "editVersion")
                : taskService.checkExistById(taskId, TRANSFORM_UUID, "dag");

        if (task == null) {
            return false;
        }
        if (fileSchemaRefreshStore != null) {
            String operationId = result.getFileRefreshOperationId();
            if (operationId != null) {
                FileSchemaRefreshStore.Operation operation = fileSchemaRefreshStore.find(operationId);
                if (operation != null && taskId.equals(operation.getTaskId())
                        && Objects.equals(result.getTransformUuid(), operation.getTransformId())) {
                    completeFileRefresh(user, result, task, operation);
                }
                return false;
            }
            if (hasFileSource(task.getDag()) || hasFileSource(result.getDag())) {
                if (StringUtils.isBlank(result.getTransformUuid())) {
                    if (saveLegacyDag != null && hasRuntimeDelta(result)) {
                        publishRuntimeDdl(taskId, user, result);
                    }
                    return false;
                }
                if (MapUtils.isNotEmpty(result.getTransformSchema())) {
                    fileSchemaRefreshStore.finishOrdinaryTransform(taskId, result.getTransformUuid());
                    return false;
                }
                boolean published = fileSchemaRefreshStore.publishOrdinary(taskId, result.getTransformUuid(), () -> {
                    updateTransformerVersions(task, result.getTransformUuid());
                    // Legacy history writes also update the connection model and keep the old transform ID.
                    persistTransformResult(user, result, false);
                });
                if (published) {
                    ldpService.afterLdpTask(result.getTaskId(), user);
                } else {
                    log.warn("Skipped file model publication for task {} transform {}: expired or superseded claim",
                            taskId, result.getTransformUuid());
                }
                return published;
            }
        }

        if (checkEditVersion && !Objects.equals(result.getEditVersion(), task.getEditVersion())) {
            log.debug("Skipped stale transform result for task {}, expected editVersion={}, current={}",
                    taskId, result.getEditVersion(), task.getEditVersion());
            return false;
        }
        if (!saveHistory) {
            String transformUuid = task.getTransformUuid();
            long tv = Long.parseLong(transformUuid);
            long rv = Long.parseLong(result.getTransformUuid());
            if (rv < tv) {
                return false;
            }
        }
        persistTransformResult(user, result, saveHistory);
        ldpService.afterLdpTask(result.getTaskId(), user);
        if (saveLegacyDag != null) {
            saveLegacyDag.run();
        }
        return true;
    }

    private void completeFileRefresh(UserDetail user, TransformerWsMessageResult result, TaskDto task,
                                     FileSchemaRefreshStore.Operation operation) {
        if (!"RUNNING".equals(operation.getState())) {
            return;
        }
        if (FileSchemaRefreshStore.isExpired(operation)) {
            fileSchemaRefreshStore.stop(operation, "FAILED", "REFRESH_TIMEOUT");
            return;
        }
        if (MapUtils.isNotEmpty(result.getTransformSchema()) || result.getTransformedFileNodes() == null
                || !result.getTransformedFileNodes().contains(operation.getNodeId())) {
            fileSchemaRefreshStore.stop(operation, "FAILED", "TRANSFORM_FAILED");
            return;
        }
        boolean published;
        try {
            published = fileSchemaRefreshStore.publish(operation, () -> {
                updateTransformerVersions(task, result.getTransformUuid());
                persistTransformResult(user, result, false);
                Query query = Query.query(Criteria.where("taskId").is(result.getTaskId())
                        .and("nodeId").is(operation.getNodeId())
                        .and(TRANSFORM_UUID).is(result.getTransformUuid())
                        .and(IS_DELETED).ne(true));
                query.fields().exclude("histories");
                MetadataInstancesDto publishedModel = metadataInstancesService.findOne(query, user);
                if (publishedModel == null || CollectionUtils.isEmpty(publishedModel.getFields())) {
                    throw new IllegalStateException("The file refresh did not persist its source model");
                }
                return publishedModel;
            });
        } catch (RuntimeException error) {
            log.warn("File model transformation publication failed for operation {}", operation.getId(), error);
            fileSchemaRefreshStore.stop(operation, "FAILED", "TRANSFORM_FAILED");
            return;
        }
        if (published) {
            ldpService.afterLdpTask(result.getTaskId(), user);
        } else if (FileSchemaRefreshStore.isExpired(operation)) {
            fileSchemaRefreshStore.stop(operation, "FAILED", "REFRESH_TIMEOUT");
        } else {
            fileSchemaRefreshStore.stop(operation, "SUPERSEDED", "REFRESH_SUPERSEDED");
        }
    }

    private static boolean hasRuntimeDelta(TransformerWsMessageResult result) {
        return MapUtils.isEmpty(result.getTransformSchema())
                && (CollectionUtils.isNotEmpty(result.getBatchInsertMetaDataList())
                || MapUtils.isNotEmpty(result.getBatchMetadataUpdateMap())
                || CollectionUtils.isNotEmpty(result.getBatchRemoveMetaDataList()));
    }

    private void publishRuntimeDdl(ObjectId taskId, UserDetail user, TransformerWsMessageResult result) {
        fileSchemaRefreshStore.publishRuntimeDdl(taskId, () -> {
            persistMetadataChanges(user, result, true);
            // The engine snapshot may predate an edit. Record history against the currently saved DAG.
            TaskDto current = taskService.checkExistById(taskId, "dag");
            taskService.updateDag(current, user, true);
        });
        ldpService.afterLdpTask(result.getTaskId(), user);
    }

    private void persistMetadataChanges(UserDetail user, TransformerWsMessageResult result, boolean saveHistory) {
        String taskId = result.getTaskId();
        metadataInstancesService.bulkSave(result.getBatchInsertMetaDataList(), result.getBatchMetadataUpdateMap(),
                user, saveHistory, taskId, result.getTransformUuid());

        List<String> batchRemoveMetaDataList = result.getBatchRemoveMetaDataList();
        List<String> newBatchRemoveMetaDataList = new ArrayList<>();
        if (CollectionUtils.isNotEmpty(batchRemoveMetaDataList)) {
            for (String q : batchRemoveMetaDataList) {
                if (!q.endsWith(taskId)) {
                    newBatchRemoveMetaDataList.add(q + "_" + taskId);
                } else {
                    int i = q.lastIndexOf("_");
                    String oldQualifiedName = q.substring(0, i);
                    newBatchRemoveMetaDataList.add(oldQualifiedName);
                }
            }
            batchRemoveMetaDataList.addAll(newBatchRemoveMetaDataList);
            Criteria criteria = Criteria.where(QUALIFIED_NAME).in(batchRemoveMetaDataList);
            Query query = new Query(criteria);
            metadataInstancesService.deleteAll(query, user);
        }
    }

    private void persistTransformResult(UserDetail user, TransformerWsMessageResult result, boolean saveHistory) {

        Map<String, List<Message>> msgMap = result.getTransformSchema();
        if (MapUtils.isNotEmpty(msgMap)) {
            log.warn("transformerResult msgMap:" + JSON.toJSONString(msgMap));
            // add transformer task log
            List<String> taskIds = Lists.newArrayList();
            taskIds.addAll(msgMap.keySet());

            Criteria hashCriteria = Criteria.where("_id").is(taskIds.get(0));
            if (StringUtils.isNotBlank(result.getEditVersion())) {
                hashCriteria.and("editVersion").is(result.getEditVersion());
            }
            taskService.update(new Query(hashCriteria), Update.update("transformDagHash", 0));
        }

        stampFileModels(result);
        persistMetadataChanges(user, result, saveHistory);

        if (CollectionUtils.isNotEmpty(result.getUpsertItems())) {
            metadataTransformerItemService.bulkUpsert(result.getUpsertItems());
            MetadataTransformerItemDto itemDto = result.getUpsertItems().get(0);
            String dataFlowId = itemDto.getDataFlowId();
            String uuid = itemDto.getUuid();
            Query query1 = new Query(Criteria.where("dataFlowId").is(dataFlowId).and("uuid").ne(uuid));
            metadataTransformerItemService.deleteAll(query1);
        }

        if (CollectionUtils.isNotEmpty(result.getUpsertTransformer())) {
            metadataTransformerService.save(result.getUpsertTransformer(), user);
        }


        if (StringUtils.isNotBlank(result.getTaskId())) {
            Criteria criteria = Criteria.where("_id").is(MongoUtils.toObjectId(result.getTaskId()));
            if (StringUtils.isNotBlank(result.getEditVersion())) {
                criteria = criteria.and("editVersion").is(result.getEditVersion());
            }
            Update set = null;
            if (result.getDag() != null) {
                set = Update.update("dag", result.getDag());
            }

            if (StringUtils.isNotBlank(result.getTransformUuid())) {
                criteria = withTransformUuidLteCriteria(criteria, result.getTransformUuid());
                set = (null == set) ? Update.update(TRANSFORMED, true) : set.set(TRANSFORMED, true);
                set.set(TRANSFORM_UUID, result.getTransformUuid());
            }

            taskService.update(new Query(criteria), set);
        }

    }

    private static Criteria withTransformUuidLteCriteria(Criteria idCriteria, String transformUuid) {
        try {
            long targetNum = Long.parseLong(transformUuid);
            Document convertToLong = new Document("$convert", new Document("input", "$" + TRANSFORM_UUID)
                    .append("to", "long")
                    .append("onError", null)
                    .append("onNull", null));
            Document fallbackStringLte = new Document("$cond", Arrays.asList(
                    new Document("$eq", Arrays.asList(new Document("$type", "$" + TRANSFORM_UUID), "string")),
                    new Document("$lte", Arrays.asList("$" + TRANSFORM_UUID, transformUuid)),
                    false));
            Document compareExpr = new Document("$cond", Arrays.asList(
                    new Document("$ne", Arrays.asList("$$num", null)),
                    new Document("$lte", Arrays.asList("$$num", targetNum)),
                    fallbackStringLte));
            Document letExpr = new Document("$let", new Document("vars", new Document("num", convertToLong))
                    .append("in", compareExpr));
            return new Criteria().andOperator(idCriteria, Criteria.expr(() -> letExpr));
        } catch (NumberFormatException ignored) {
            return idCriteria.and(TRANSFORM_UUID).lte(transformUuid);
        }
    }

    private static void stampFileModels(TransformerWsMessageResult result) {
        Map<String, String> fingerprints = new HashMap<>();
        fileSourcesById(result.getDag()).forEach((id, node) ->
                fingerprints.put(id, FileSchemaRefreshStore.inputFingerprint(node)));
        if (fingerprints.isEmpty()) {
            return;
        }
        if (result.getBatchInsertMetaDataList() != null) {
            stampFileModels(result.getBatchInsertMetaDataList(), fingerprints);
        }
        if (result.getBatchMetadataUpdateMap() != null) {
            stampFileModels(result.getBatchMetadataUpdateMap().values(), fingerprints);
        }
    }

    private static void stampFileModels(Collection<MetadataInstancesDto> models, Map<String, String> fingerprints) {
        for (MetadataInstancesDto model : models) {
            String fingerprint = fingerprints.get(model.getNodeId());
            if (fingerprint != null) {
                model.setFileModelInputFingerprint(fingerprint);
            }
        }
    }

    protected void sendTransformer(TransformerWsMessageDto wsMessageDto, UserDetail user) {
        TaskDto taskDto = wsMessageDto.getTaskDto();
        if (taskDto == null) {
            return;
        }

        Map<String, DataSourceDefinitionDto> definitionDtoMap = wsMessageDto.getDefinitionDtoMap();
        if (definitionDtoMap != null) {
            definitionDtoMap.forEach((k, v) -> {
                //有些Properties中的字段属性包含了xx.yy.kk, 需要过滤掉。不然入库会报错
                v.setProperties(null);
            });
        }

        List<Worker> availableAgent;
        if (org.apache.commons.lang3.StringUtils.isNotBlank(taskDto.getAccessNodeType())
                && AccessNodeTypeEnum.isManually(taskDto.getAccessNodeType())) {
            availableAgent = workerService.findAvailableAgentByAccessNode(user, agentGroupService.getProcessNodeListWithGroup(taskDto, user));
        } else {
            availableAgent = workerService.findAvailableAgent(user);
        }
        if (CollectionUtils.isEmpty(availableAgent)) {
            if (hasFileSource(taskDto.getDag())) {
                throw new IllegalStateException("No available engine for file schema transformation");
            }
            return;
        }
        HashMap<Object, Object> data = new HashMap<>();
        data.put("type", MessageType.TRANSFORMER.getType());
        String json = JsonUtil.toJsonUseJackson(wsMessageDto);
        byte[] bytes = null == json ? null : json.getBytes();
        byte[] gzip = GZIPUtil.gzip(bytes);
        if (null != gzip) {
            byte[] encode = Base64.getEncoder().encode(gzip);
            String dataString = new String(encode, StandardCharsets.UTF_8);
            data.put("data", dataString);
        }

        String processId = availableAgent.get(0).getProcessId();
        MessageQueueDto queueDto = new MessageQueueDto();
        queueDto.setReceiver(processId);
        queueDto.setData(data);
        queueDto.setType("pipe");

        //log.info("build send test connection websocket context, processId = {}, userId = {}, queueDto = {}", processId, user.getUserId(), queueDto);
        messageQueueService.sendMessage(queueDto);
    }

    public boolean checkTaskContainJs(TaskDto taskDto) {
        DAG dag = taskDto.getDag();
        if (dag != null) {
            List<Node> nodes = dag.getNodes();
            if (CollectionUtils.isNotEmpty(nodes)) {
                for (Node node : nodes) {
                    if (node instanceof JsProcessorNode
                            || node instanceof MigrateJsProcessorNode
                            || node instanceof PyProcessNode
                            || node instanceof MigratePyProcessNode
                            || node instanceof HuaweiDrsKafkaConvertorNode) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /**
     * transform schema before target node do dynamic table name
     * */
    public void transformSchemaBeforeDynamicTableName(TaskDto taskDto, UserDetail user) {
        if (!TaskDto.SYNC_TYPE_SYNC.equals(taskDto.getSyncType())) {
            return;
        }
        DAG dag = taskDto.getDag();
        List<Node> targets = dag.getTargets();
        for (Node<?> target : targets) {
            if (target instanceof TableNode) {
                TableNode tableNode = (TableNode)target;
                if (Boolean.TRUE.equals(tableNode.getNeedDynamicTableName())) {
                    transformSchemaAndUpdateTask(taskDto, user);
                    return;
                }
            }
        }
    }

    public void transformSchemaAndUpdateTask(TaskDto taskDto, UserDetail user) {
        DAG dag = taskDto.getDag();
        ObjectId taskId = taskDto.getId();
        transformSchema(dag, user, taskId);
        //For now, update like this to save the primary keys data generated in the inference of the join node
        long count = dag.getNodes()
                .stream()
                .filter(n -> NodeEnum.join_processor.name().equals(n.getType()))
                .count();
        if (count != 0) {
            Update update = new Update();
            update.set("dag", dag);
            taskService.updateById(taskId, update, user);
        }
    }

}
