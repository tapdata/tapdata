package com.tapdata.tm.commons.dag.process.script;

import cn.hutool.core.bean.BeanUtil;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.common.collect.Lists;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.DAGDataServiceImpl;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.EqField;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.logCollector.VirtualTargetNode;
import com.tapdata.tm.commons.dag.process.MigrateJsProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateProcessorNode;
import com.tapdata.tm.commons.dag.vo.MigrateJsResultVo;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.schema.SchemaUtils;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TableIndexColumn;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.commons.util.PdkSchemaConvert;
import io.tapdata.entity.event.ddl.TapDDLEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapTable;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.bson.types.ObjectId;
import org.springframework.beans.BeanUtils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.tapdata.tm.commons.base.convert.ObjectIdDeserialize.toObjectId;

/**
 * @author GavinXiao
 * @description MigrateScriptProcessNode create by Gavin
 * @create 2023/6/19 18:33
 **/
@Getter
@Setter
@Slf4j
public class MigrateScriptProcessNode extends MigrateProcessorNode {
    @EqField
    protected String script;

    @EqField
    protected String declareScript;

    @EqField/* default value is 0, it's sepresents default JS ; if value is 1, */
    protected Integer jsType;

    /**
     * 当前推演服务无法试运行 JS（getJsResult 返回 null，如引擎增量 DDL 推演使用的 DAGDataServiceImpl），仅保存在内存中
     */
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    private transient boolean jsResultUnavailable;

    /**
     * 本次推演待叠加的字段级 DDL 事件，由 {@link #fieldDdlEvent(TapDDLEvent)} 记录，仅保存在内存中
     */
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    private transient TapDDLEvent pendingFieldDdlEvent;

    /**
     * 本节点最近一次推演保存的输出模型，仅保存在内存中。引擎保存快照时会清空同一 DAG 各节点的 outputSchema，
     * 连续 DDL 推演需依赖此副本取得上一次 DDL 后的输出，而不是退回任务启动时的元数据模型
     */
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    private transient List<Schema> lastSavedOutputSchema;

    /**
     * 创建处理器节点
     *
     * @param type
     * @param catalog
     */
    public MigrateScriptProcessNode(String type, NodeCatalog catalog) {
        super(type, catalog);
    }

    @Override
    protected List<Schema> loadSchema(List<String> includes) {
        Map<String, List<Schema>> schemaMap = new HashMap<>();
        Map<String, List<Schema>> outSchemaMap = new HashMap<>();
        this.getDag().getNodes().forEach(n -> {
            schemaMap.put(n.getId(), (List<Schema>) n.getSchema());
            outSchemaMap.put(n.getId(), (List<Schema>) n.getOutputSchema());
        });

        final List<String> predIds = new ArrayList<>();
        getPrePre(this, predIds);
        predIds.add(this.getId());
        Dag dag = this.getDag().toDag();
        dag = JsonUtil.parseJsonUseJackson(JsonUtil.toJsonUseJackson(dag), Dag.class);
        List<Node> nodes = dag.getNodes();

        VirtualTargetNode target = new VirtualTargetNode();
        target.setId(UUID.randomUUID().toString());
        target.setName(target.getId());
        if (CollectionUtils.isNotEmpty(nodes)) {
            nodes = nodes.stream().filter(n -> predIds.contains(n.getId()))
                    .peek(n -> {
                        if (schemaMap.containsKey(n.getId())) {
                            n.setSchema(schemaMap.get(n.getId()));
                        }
                        if (outSchemaMap.containsKey(n.getId())) {
                            n.setOutputSchema(outSchemaMap.get(n.getId()));
                        }
                    })
                    .collect(Collectors.toList());
            nodes.add(target);
        }

        List<Edge> edges = dag.getEdges();
        if (CollectionUtils.isNotEmpty(edges)) {
            edges = edges.stream().filter(e -> (predIds.contains(e.getTarget()) || predIds.contains(e.getSource())) && !e.getSource().equals(this.getId())).collect(Collectors.toList());
            Edge edge = new Edge(this.getId(), target.getId());
            edges.add(edge);
        }

        ObjectId taskId = this.getDag().getTaskId();
        dag.setNodes(nodes);
        dag.setEdges(edges);
        DAG build = DAG.build(dag);
        build.getNodes().forEach(node -> node.getDag().setTaskId(taskId));

        TaskDto taskDto = service.getTaskById(taskId == null ? null : taskId.toHexString());

        TaskDto taskDtoCopy = new TaskDto();
        BeanUtils.copyProperties(taskDto, taskDtoCopy);
        taskDtoCopy.setStatus(TaskDto.STATUS_WAIT_RUN);
        taskDtoCopy.setSyncType(TaskDto.SYNC_TYPE_DEDUCE_SCHEMA);
        taskDtoCopy.setDag(build);
        taskDtoCopy.setId(Optional.of(new ObjectId(taskDto.getTransformTaskId())).orElseGet(ObjectId::new));
        taskDtoCopy.setName(taskDto.getName() + "(100)");
        taskDtoCopy.setParentSyncType(taskDto.getSyncType());

        List<Schema> result = Lists.newArrayList();
        List<MigrateJsResultVo> jsResult;
        try {
            jsResult = service.getJsResult(getId(), target.getId(), taskDtoCopy);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        jsResultUnavailable = null == jsResult;
        if (CollectionUtils.isEmpty(jsResult)) {
            result = Lists.newArrayList();
        } else {
            Map<String, MigrateJsResultVo> removeMap = jsResult.stream()
                    .filter(n -> "REMOVE".equals(n.getOp()))
                    .collect(Collectors.toMap(MigrateJsResultVo::getFieldName, Function.identity(), (e1, e2) -> e1));

            Map<String, MigrateJsResultVo> convertMap = jsResult.stream()
                    .filter(n -> "CONVERT".equals(n.getOp()))
                    .collect(Collectors.toMap(MigrateJsResultVo::getFieldName, Function.identity(), (e1, e2) -> e1));

            Map<String, TapField> createMap = jsResult.stream()
                    .filter(n -> "CREATE".equals(n.getOp()))
                    .collect(Collectors.toMap(MigrateJsResultVo::getFieldName, MigrateJsResultVo::getTapField, (e1, e2) -> e1, LinkedHashMap::new));

            Map<String, MigrateJsResultVo> setPkMap = jsResult.stream()
                    .filter(n -> "SET_PK".equals(n.getOp()))
                    .collect(Collectors.toMap(MigrateJsResultVo::getFieldName, Function.identity(), (e1, e2) -> e1));

            Map<String, MigrateJsResultVo> unSetPkMap = jsResult.stream()
                    .filter(n -> "UN_SET_PK".equals(n.getOp()))
                    .collect(Collectors.toMap(MigrateJsResultVo::getFieldName, Function.identity(), (e1, e2) -> e1));

            Map<String, TapIndex> addIndexMap = jsResult.stream()
                    .filter(n -> "ADD_INDEX".equals(n.getOp()))
                    .collect(Collectors.toMap(v -> v.getTapIndex().getName(), MigrateJsResultVo::getTapIndex, (e1, e2) -> e1));

            Map<String, TapIndex> removeIndexMap = jsResult.stream()
                    .filter(n -> "REMOVE_INDEX".equals(n.getOp()))
                    .collect(Collectors.toMap(v -> v.getTapIndex().getName(), MigrateJsResultVo::getTapIndex, (e1, e2) -> e1));

            List<Schema> inputSchema = getInputSchema().get(0);
            if (CollectionUtils.isEmpty(inputSchema)) {
                return null;
            }

            // js result data
            for (Schema schema : inputSchema) {
                TapTable tapTable = PdkSchemaConvert.toPdk(schema);
                LinkedHashMap<String, TapField> nameFieldMap = tapTable.getNameFieldMap();

                if (!removeMap.isEmpty()) {
                    removeMap.keySet().forEach(nameFieldMap::remove);
                }

                if (!convertMap.isEmpty()) {
                    convertMap.keySet().forEach(name -> {
                        if (nameFieldMap.containsKey(name)) {
                            nameFieldMap.put(name, convertMap.get(name).getTapField());
                        }
                    });
                }

                addCrateTapField(createMap, tapTable);

                if (!unSetPkMap.isEmpty()) {
                    unSetPkMap.keySet().forEach(name -> {
                        TapField tapField = nameFieldMap.get(name);
                        if (tapField != null) {
                            tapField.setPrimaryKey(false);
                            tapField.setPrimaryKeyPos(null);
                        }
                    });
                }

                if (!setPkMap.isEmpty()) {
                    setPkMap.keySet().forEach(name -> {
                        TapField tapField = nameFieldMap.get(name);
                        if (tapField != null) {
                            tapField.setPrimaryKey(true);
                            tapField.setPrimaryKeyPos(tapTable.getMaxPKPos() + 1);
                        }
                    });
                }

                List<TapIndex> indexList = Optional.ofNullable(tapTable.getIndexList()).orElse(new ArrayList<>());
                if (!removeIndexMap.isEmpty()) {
                    indexList.removeIf(i -> removeIndexMap.containsKey(i.getName()));
                }

                if (!addIndexMap.isEmpty()) {
                    Set<String> existIndexNameSet = indexList.stream().map(TapIndex::getName).collect(Collectors.toSet());
                    addIndexMap.forEach((indexName, tapIndex) -> {
                        if (!existIndexNameSet.contains(indexName)) {
                            indexList.add(tapIndex);
                        }
                    });
                }
                tapTable.setIndexList(indexList);

                Schema jsSchema = PdkSchemaConvert.fromPdkSchema(tapTable);
                jsSchema.setDatabaseId(schema.getDatabaseId());
                jsSchema.setAncestorsName(schema.getAncestorsName());

                List<Field> fields = jsSchema.getFields();
                Map<String, Field> originFieldMap = schema.getFields().stream().collect(Collectors.toMap(Field::getFieldName, f -> f));

                if (CollectionUtils.isNotEmpty(fields)) {
                    for (Field field : fields) {
                        Field originField = originFieldMap.get(field.getFieldName());
                        if (originField != null) {
                            originField.setAutoincrement(field.getAutoincrement());
                            originField.setDataType(field.getDataType());
                            originField.setIsNullable(field.getIsNullable());
                            originField.setColumnPosition(field.getColumnPosition());
                            originField.setTapType(field.getTapType());
                            originField.setPrimaryKeyPosition(field.getPrimaryKeyPosition());
                            originField.setPrimaryKey(field.getPrimaryKey());
                            BeanUtil.copyProperties(originField, field);

                            //field.setId(new ObjectId().toHexString());
                            field.setDataTypeTemp(originField.getDataType());
                            field.setOriginalDataType(originField.getDataType());
                            field.setOriginalFieldName(originField.getOriginalFieldName());
                        }
                    }
                }

                ScriptNewFieldOrderHelper.applyNewFieldOrder(
                        jsSchema,
                        ScriptNewFieldOrderHelper.collectActiveInputFieldNames(schema),
                        getNewFieldOrder());

                Set<String> activeFieldNames = CollectionUtils.isEmpty(jsSchema.getFields())
                        ? Collections.emptySet()
                        : jsSchema.getFields().stream()
                        .filter(f -> f != null && !f.isDeleted() && f.getFieldName() != null)
                        .map(Field::getFieldName)
                        .collect(Collectors.toSet());

                Map<String, TableIndex> originIndexMap = CollectionUtils.isEmpty(schema.getIndices())
                        ? Collections.emptyMap()
                        : schema.getIndices().stream()
                        .filter(i -> i != null && i.getIndexName() != null && !removeIndexMap.containsKey(i.getIndexName()))
                        .collect(Collectors.toMap(TableIndex::getIndexName, Function.identity(), (e1, e2) -> e1));

                List<TableIndex> indices = new ArrayList<>();
                if (CollectionUtils.isNotEmpty(jsSchema.getIndices())) {
                    for (TableIndex index : jsSchema.getIndices()) {
                        TableIndex originIndex = index.getIndexName() == null ? null : originIndexMap.get(index.getIndexName());
                        if (originIndex != null) {
                            if (index.getClustered() == null) {
                                index.setClustered(originIndex.getClustered());
                            }
                            if (index.getIndexType() == null) {
                                index.setIndexType(originIndex.getIndexType());
                            }
                            if (index.getIndexSourceType() == null) {
                                index.setIndexSourceType(originIndex.getIndexSourceType());
                            }
                            if (index.getDbIndexDescriptionJson() == null) {
                                index.setDbIndexDescriptionJson(originIndex.getDbIndexDescriptionJson());
                            }
                        }
                        List<TableIndexColumn> columns = index.getColumns();
                        List<TableIndexColumn> newColumns = new ArrayList<>();
                        if (CollectionUtils.isNotEmpty(columns)) {
                            for (TableIndexColumn column : columns) {
                                if (activeFieldNames.contains(column.getColumnName())) {
                                    newColumns.add(column);
                                }
                            }
                        }
                        boolean isUnique = index.isUnique() || index.isCoreUnique();
                        if (CollectionUtils.isNotEmpty(newColumns) && (!isUnique || newColumns.size() == columns.size())) {
                            index.setColumns(newColumns);
                            indices.add(index);
                        }
                    }
                }
                jsSchema.setIndices(indices);

                result.add(jsSchema);
            }
        }

        return result;
    }

    protected List<String> getNewFieldOrder() {
        return null;
    }

    public void addCrateTapField(Map<String, TapField> createMap, TapTable tapTable) {
        if (MapUtils.isNotEmpty(createMap)) {
            int maxPos = 0;
            LinkedHashMap<String, TapField> existingFields = tapTable.getNameFieldMap();
            if (MapUtils.isNotEmpty(existingFields)) {
                for (TapField existing : existingFields.values()) {
                    if (existing != null && existing.getPos() != null && existing.getPos() > maxPos) {
                        maxPos = existing.getPos();
                    }
                }
                maxPos = Math.max(maxPos, existingFields.size());
            }
            for (TapField sourceField : createMap.values()) {
                if (sourceField == null) {
                    continue;
                }
                LinkedHashMap<String, TapField> currentFields = tapTable.getNameFieldMap();
                if (currentFields != null && currentFields.containsKey(sourceField.getName())) {
                    continue;
                }
                TapField copy = sourceField.clone();
                copy.setPos(++maxPos);
                tapTable.add(copy);
            }
        }
    }

    @Override
    public List<Schema> mergeSchema(List<List<Schema>> inputSchemas, List<Schema> schemas, DAG.Options options) {
        //js节点的模型可以是直接虚拟跑出来的。 跑出来就是正确的模型，由引擎负责传值给tm
        TapDDLEvent ddlEvent = pendingFieldDdlEvent;
        pendingFieldDdlEvent = null;
        if (CollectionUtils.isNotEmpty(schemas)) {
            return schemas;
        }

        List<Schema> result = new ArrayList<>();
        if (CollectionUtils.isNotEmpty(inputSchemas)) {
            for (List<Schema> inputSchema : inputSchemas) {
                result.addAll(inputSchema);
            }
        }
        if (jsResultUnavailable && null != ddlEvent) {
            // 无法试运行时不能用输入模型代替 JS 输出，否则 JS 新增/删除/转换的字段会丢失；基于上次输出模型叠加本次 DDL
            return mergeWithPreviousOutput(result, ddlEvent);
        }
        return result;
    }

    @Override
    public void fieldDdlEvent(TapDDLEvent event) throws Exception {
        if (ScriptDdlSchemaMerger.isFieldDdl(event)) {
            pendingFieldDdlEvent = event;
        }
    }

    protected List<Schema> mergeWithPreviousOutput(List<Schema> inputSchemas, TapDDLEvent ddlEvent) {
        boolean ddlTableMatched = inputSchemas.stream().anyMatch(input -> ScriptDdlSchemaMerger.isDdlTable(input, ddlEvent));
        if (!ddlTableMatched) {
            log.warn("Js node {}({}) can not match ddl table {}, use input schema", getId(), getName(), ddlEvent.getTableId());
            return inputSchemas;
        }
        List<Schema> result = new ArrayList<>(inputSchemas.size());
        for (Schema input : inputSchemas) {
            Schema previous = findPreviousOutput(input);
            if (null == previous) {
                result.add(input);
                continue;
            }
            Schema merged = ScriptDdlSchemaMerger.applyDdlOnPrevious(input, previous, ScriptDdlSchemaMerger.isDdlTable(input, ddlEvent) ? ddlEvent : null);
            if (null == merged) {
                log.warn("Js node {}({}) can not apply ddl {} on previous output of table {}, use input schema",
                        getId(), getName(), ddlEvent.getClass().getSimpleName(), input.getOriginalName());
                result.add(input);
            } else {
                ScriptNewFieldOrderHelper.applyNewFieldOrder(
                        merged,
                        ScriptNewFieldOrderHelper.collectActiveInputFieldNames(input),
                        getNewFieldOrder());
                result.add(merged);
            }
        }
        return result;
    }

    protected Schema findPreviousOutput(Schema input) {
        String tableName = input.getOriginalName();
        if (null == tableName) {
            return null;
        }
        List<Schema> lastOutput = CollectionUtils.isNotEmpty(getOutputSchema()) ? getOutputSchema() : lastSavedOutputSchema;
        if (CollectionUtils.isNotEmpty(lastOutput)) {
            for (Schema schema : lastOutput) {
                if (null != schema && tableName.equals(schema.getOriginalName()) && CollectionUtils.isNotEmpty(schema.getFields())) {
                    return schema;
                }
            }
        }
        if (service instanceof DAGDataServiceImpl) {
            MetadataInstancesDto metadata = ((DAGDataServiceImpl) service).getSchemaByNodeAndTableName(getId(), tableName);
            if (null != metadata && CollectionUtils.isNotEmpty(metadata.getFields())) {
                return JsonUtil.parseJsonUseJackson(JsonUtil.toJsonUseJackson(metadata), Schema.class);
            }
        }
        return null;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }

        if (o instanceof MigrateJsProcessorNode) {
            Class<?> className = MigrateJsProcessorNode.class;
            for (; className != Object.class; className = className.getSuperclass()) {
                java.lang.reflect.Field[] declaredFields = className.getDeclaredFields();
                for (java.lang.reflect.Field declaredField : declaredFields) {
                    EqField annotation = declaredField.getAnnotation(EqField.class);
                    if (annotation != null) {
                        try {
                            declaredField.setAccessible(true);
                            Object f2 = declaredField.get(o);
                            Object f1 = declaredField.get(this);
                            boolean b = fieldEq(f1, f2);
                            if (!b) {
                                return false;
                            }
                        } catch (IllegalAccessException ignored) { }
                    }
                }
            }
            return true;
        }
        return false;
    }

    @Override
    protected List<Schema> saveSchema(Collection<String> predecessors, String nodeId, List<Schema> schema, DAG.Options options) {
        schema.forEach(s -> {
            //s.setTaskId(taskId);
            s.setNodeId(nodeId);
        });
        List<Schema> saved = service.createOrUpdateSchema(ownerId(), toObjectId(getConnectId()), schema, options, this);
        if (CollectionUtils.isNotEmpty(saved)) {
            lastSavedOutputSchema = saved;
        }
        return saved;
    }

    @Override
    protected List<Schema> cloneSchema(List<Schema> schemas) {
        return  schemas == null ? Collections.emptyList() : SchemaUtils.cloneSchema(schemas);
    }

    protected String getConnectId() {
        AtomicReference<String> connectionId = new AtomicReference<>("");

        getSourceNode().stream().findFirst().ifPresent(node -> connectionId.set(node.getConnectionId()));
        return connectionId.get();
    }

    protected void getPrePre(Node node, List<String> preIds) {
        List<Node> predecessors = node.predecessors();
        if (CollectionUtils.isNotEmpty(predecessors)) {
            for (Node predecessor : predecessors) {
                preIds.add(predecessor.getId());
                getPrePre(predecessor, preIds);
            }
        }
    }
}
