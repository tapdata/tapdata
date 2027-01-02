package com.tapdata.tm.trace;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.Settings.entity.Settings;
import com.tapdata.tm.Settings.service.SettingsServiceImpl;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.JoinProcessorNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TableIndexColumn;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.trace.ChangeLogCriteria;
import com.tapdata.tm.commons.trace.ChangeLogData;
import com.tapdata.tm.config.DefaultMongoConfig;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.entity.DataSourceEntity;
import com.tapdata.tm.ds.repository.DataSourceRepository;
import com.tapdata.tm.externalStorage.entity.ExternalStorageEntity;
import com.tapdata.tm.externalStorage.repository.ExternalStorageRepository;
import com.tapdata.tm.externalStorage.service.ExternalStorageServiceImpl;
import com.tapdata.tm.lineage.analyzer.impl.TableAnalyzerCustom;
import com.tapdata.tm.metadatainstance.entity.MetadataInstancesEntity;
import com.tapdata.tm.metadatainstance.repository.MetadataInstancesRepository;
import com.tapdata.tm.metadatainstance.vo.SourceTypeEnum;
import com.tapdata.tm.modules.repository.ModulesRepository;
import com.tapdata.tm.shareCdcTableMapping.entity.ShareCdcTableMappingEntity;
import com.tapdata.tm.shareCdcTableMapping.repository.ShareCdcTableMappingRepository;
import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.repository.TaskRepository;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.trace.controller.TraceController;
import com.tapdata.tm.trace.dto.TraceQueryCondition;
import com.tapdata.tm.trace.dto.TraceStreamEvent;
import com.tapdata.tm.trace.param.WideTableTraceRequest;
import com.tapdata.tm.trace.service.bloodline.BloodlineFinder;
import com.tapdata.tm.trace.service.bloodline.FieldOriginalNameMapping;
import com.tapdata.tm.trace.service.bloodline.JoinStateSetter;
import com.tapdata.tm.trace.service.bloodline.TableUpdateFieldGetter;
import com.tapdata.tm.trace.service.bloodline.TrackFieldFilter;
import com.tapdata.tm.trace.service.data.TraceDataQueryRpcAdapter;
import com.tapdata.tm.trace.service.data.TraceDataService;
import com.tapdata.tm.trace.service.impl.TraceServiceImpl;
import com.tapdata.tm.trace.service.log.ChangeLogQuery;
import io.tapdata.testsupport.MongoTestGate;
import org.bson.types.ObjectId;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.data.mongodb.core.convert.DefaultDbRefResolver;
import org.springframework.data.mongodb.core.convert.MappingMongoConverter;
import org.springframework.data.mongodb.core.convert.MongoCustomConversions;
import org.springframework.data.mongodb.core.mapping.MongoMappingContext;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Shared L1 MongoDB fixture harness for TM-13.3 Data Trace integration tests.
 * Persists real documents into isolated MongoDB databases (using production DAG converters)
 * and stubs only {@link TraceDataQueryRpcAdapter} at the Engine RPC boundary.
 */
final class DataTraceMongoItSupport implements AutoCloseable {

    static final String DEFECT_D1_SQL_FALLBACK = "TAP-14151";
    static final String DEFECT_D2_UPDATE_KEY_UPSTREAM = "TAP-14152";
    static final String DEFECT_D3_RANGE_CUSTOM_FALLBACK = "TAP-14153";
    static final String DEFECT_D4_TRACK_FIELD_FANOUT = "TAP-14154";
    static final String DEFECT_D5_JOIN_PREDECESSOR_BFS = "TAP-14155";
    static final String DEFECT_D6_CHANGELOG_VALIDATION_AND_CDC = "TAP-14156";

    final String mongoUri;
    final String databaseName;
    final MongoClient mongoClient;
    final MongoTemplate mongo;
    final ObjectMapper objectMapper;

    final DataSourceRepository dataSourceRepository;
    final MetadataInstancesRepository metadataInstancesRepository;
    final TaskRepository taskRepository;
    final ShareCdcTableMappingRepository shareCdcTableMappingRepository;
    final ExternalStorageRepository externalStorageRepository;

    final TaskService taskService;
    final TableAnalyzerCustom tableAnalyzerCustom;
    final FieldOriginalNameMapping fieldOriginalNameMapping;
    final JoinStateSetter joinStateSetter;
    final TrackFieldFilter trackFieldFilter;
    final TableUpdateFieldGetter tableUpdateFieldGetter;
    final ChangeLogQuery changeLogQuery;
    final BloodlineFinder bloodlineFinder;
    final TraceDataService traceDataService;
    final TraceServiceImpl traceService;
    final TraceController traceController;
    final StubTraceDataQueryRpcAdapter rpcAdapter;

    private DataTraceMongoItSupport(String dbPrefix) {
        this.mongoUri = MongoTestGate.requireMongoUri();
        this.databaseName = MongoTestGate.resolveDatabaseName(mongoUri, dbPrefix);
        this.mongoClient = MongoClients.create(mongoUri);
        MongoDatabaseFactory factory = new SimpleMongoClientDatabaseFactory(mongoClient, databaseName);
        this.mongo = new MongoTemplate(factory, productionConverter(factory));
        this.objectMapper = new ObjectMapper();
        new com.tapdata.tm.permissions.DataPermissionHelper(
                mock(com.tapdata.tm.permissions.IDataPermissionHelper.class));

        this.dataSourceRepository = new DataSourceRepository(mongo);
        this.metadataInstancesRepository = new MetadataInstancesRepository(mongo);
        this.taskRepository = new TaskRepository(mongo);
        this.shareCdcTableMappingRepository = new ShareCdcTableMappingRepository(mongo);
        this.externalStorageRepository = new ExternalStorageRepository(mongo);
        ModulesRepository modulesRepository = new ModulesRepository(mongo);

        this.taskService = mock(TaskService.class);
        when(taskService.findAll(any(Query.class))).thenAnswer(invocation -> {
            Query query = invocation.getArgument(0);
            List<TaskEntity> entities = taskRepository.findAll(query);
            List<TaskDto> dtos = new ArrayList<>();
            for (TaskEntity entity : entities) {
                TaskDto dto = new TaskDto();
                dto.setId(entity.getId());
                dto.setName(entity.getName());
                dto.setDag(entity.getDag());
                dto.setSyncType(entity.getSyncType());
                dto.setStatus(entity.getStatus());
                dtos.add(dto);
            }
            return dtos;
        });

        this.tableAnalyzerCustom = new TableAnalyzerCustom();
        tableAnalyzerCustom.setTaskRepository(taskRepository);
        tableAnalyzerCustom.setDataSourceRepository(dataSourceRepository);
        tableAnalyzerCustom.setModulesRepository(modulesRepository);
        tableAnalyzerCustom.setMetadataInstancesRepository(metadataInstancesRepository);

        this.fieldOriginalNameMapping = new FieldOriginalNameMapping();
        ReflectionTestUtils.setField(fieldOriginalNameMapping, "metadataInstancesRepository", metadataInstancesRepository);

        this.joinStateSetter = new JoinStateSetter();
        ReflectionTestUtils.setField(joinStateSetter, "fieldOriginalNameMapping", fieldOriginalNameMapping);

        this.trackFieldFilter = new TrackFieldFilter();
        ReflectionTestUtils.setField(trackFieldFilter, "fieldOriginalNameMapping", fieldOriginalNameMapping);

        this.tableUpdateFieldGetter = new TableUpdateFieldGetter();
        ReflectionTestUtils.setField(tableUpdateFieldGetter, "fieldOriginalNameMapping", fieldOriginalNameMapping);

        ExternalStorageServiceImpl externalStorageService = new ExternalStorageServiceImpl(externalStorageRepository);
        SettingsServiceImpl settingsService = new SettingsServiceImpl();
        ReflectionTestUtils.setField(settingsService, "mongoTemplate", mongo);

        this.rpcAdapter = new StubTraceDataQueryRpcAdapter();

        this.changeLogQuery = new ChangeLogQuery();
        ReflectionTestUtils.setField(changeLogQuery, "dataSourceRepository", dataSourceRepository);
        ReflectionTestUtils.setField(changeLogQuery, "shareCdcTableMappingRepository", shareCdcTableMappingRepository);
        ReflectionTestUtils.setField(changeLogQuery, "traceDataQueryRpcAdapter", rpcAdapter);
        ReflectionTestUtils.setField(changeLogQuery, "externalStorageService", externalStorageService);
        ReflectionTestUtils.setField(changeLogQuery, "settingsService", settingsService);

        this.bloodlineFinder = new BloodlineFinder();
        ReflectionTestUtils.setField(bloodlineFinder, "analyzerCustom", tableAnalyzerCustom);
        ReflectionTestUtils.setField(bloodlineFinder, "taskService", taskService);
        ReflectionTestUtils.setField(bloodlineFinder, "joinStateSetter", joinStateSetter);
        ReflectionTestUtils.setField(bloodlineFinder, "fieldOriginalNameMapping", fieldOriginalNameMapping);
        ReflectionTestUtils.setField(bloodlineFinder, "trackFieldFilter", trackFieldFilter);
        ReflectionTestUtils.setField(bloodlineFinder, "tableUpdateFieldGetter", tableUpdateFieldGetter);
        ReflectionTestUtils.setField(bloodlineFinder, "changeLogQuery", changeLogQuery);

        this.traceDataService = new TraceDataService();
        ReflectionTestUtils.setField(traceDataService, "bloodlineFinder", bloodlineFinder);
        ReflectionTestUtils.setField(traceDataService, "objectMapper", objectMapper);
        ReflectionTestUtils.setField(traceDataService, "traceDataQueryAdapter", rpcAdapter);

        this.traceService = new TraceServiceImpl(objectMapper);
        ReflectionTestUtils.setField(traceService, "traceDataService", traceDataService);

        this.traceController = new TraceController();
        ReflectionTestUtils.setField(traceController, "bloodlineFinder", bloodlineFinder);
        ReflectionTestUtils.setField(traceController, "traceService", traceService);
        ReflectionTestUtils.setField(traceController, "changeLogQuery", changeLogQuery);
    }

    static DataTraceMongoItSupport open(String dbPrefix) {
        return new DataTraceMongoItSupport(dbPrefix);
    }

    private static MappingMongoConverter productionConverter(MongoDatabaseFactory databaseFactory) {
        MongoCustomConversions conversions = new DefaultMongoConfig().mongoCustomConversions();
        MongoMappingContext mappingContext = new MongoMappingContext();
        mappingContext.setSimpleTypeHolder(conversions.getSimpleTypeHolder());
        mappingContext.afterPropertiesSet();
        MappingMongoConverter converter = new MappingMongoConverter(new DefaultDbRefResolver(databaseFactory), mappingContext);
        converter.setCustomConversions(conversions);
        converter.afterPropertiesSet();
        return converter;
    }

    @Override
    public void close() {
        try {
            MongoTestGate.cleanupDatabase(mongoClient, mongoUri, databaseName);
        } finally {
            mongoClient.close();
        }
    }

    // ---- Fixture builders ----

    static UserDetail user(String userId) {
        return new UserDetail(userId, userId, "user-" + userId, "", Collections.emptyList());
    }

    String saveDataSource(String name, String userId, Boolean shareCdcEnable, String externalStorageId) {
        DataSourceEntity entity = new DataSourceEntity();
        entity.setId(new ObjectId());
        entity.setName(name);
        entity.setPdkType("pdk");
        entity.setPdkHash("pdk-hash-" + name);
        entity.setUserId(userId);
        entity.setCustomId(userId);
        entity.setShareCdcEnable(shareCdcEnable);
        entity.setShareCDCExternalStorageId(externalStorageId);
        mongo.insert(entity);
        return entity.getId().toHexString();
    }

    String saveDataSource(String name) {
        return saveDataSource(name, "tenant-a", false, null);
    }

    String saveExternalStorage(String name, String type) {
        ExternalStorageEntity entity = new ExternalStorageEntity();
        entity.setId(new ObjectId());
        entity.setName(name);
        entity.setType(type);
        entity.setUri("mongodb://127.0.0.1:27017/share_cdc");
        mongo.insert(entity);
        return entity.getId().toHexString();
    }

    void saveShareCdcMapping(String connectionId, String tableName, String ringBufferName, String userId) {
        ShareCdcTableMappingEntity entity = new ShareCdcTableMappingEntity();
        entity.setId(new ObjectId());
        entity.setConnectionId(connectionId);
        entity.setTableName(tableName);
        entity.setExternalStorageTableName(ringBufferName);
        entity.setSign(connectionId + "_" + tableName);
        entity.setUserId(userId);
        entity.setCustomId(userId);
        mongo.insert(entity);
    }

    void saveSetting(String key, Object value) {
        Settings setting = new Settings();
        setting.setId(new ObjectId().toHexString());
        setting.setKey(key);
        setting.setValue(value);
        mongo.insert(setting);
    }

    void saveMetadata(String connectionId, String tableName, String taskId, String nodeId,
                      SourceTypeEnum sourceType, List<Field> fields, List<TableIndex> indices) {
        MetadataInstancesEntity entity = new MetadataInstancesEntity();
        entity.setId(new ObjectId());
        entity.setName(tableName);
        entity.setOriginalName(tableName);
        entity.setAncestorsName(tableName);
        entity.setSourceType(sourceType.name());
        entity.setTaskId(taskId);
        entity.setNodeId(nodeId);
        entity.setDeleted(false);
        entity.setFields(fields);
        entity.setIndices(indices);
        com.tapdata.tm.commons.schema.bean.SourceDto source = new com.tapdata.tm.commons.schema.bean.SourceDto();
        source.set_id(connectionId);
        entity.setSource(source);
        mongo.insert(entity);
    }

    void saveMetadata(String connectionId, String tableName, String taskId, String nodeId,
                      SourceTypeEnum sourceType, List<Field> fields) {
        saveMetadata(connectionId, tableName, taskId, nodeId, sourceType, fields, null);
    }

    ObjectId saveTask(String taskName, List<Node> nodes, List<Edge> edges) {
        ObjectId taskId = new ObjectId();
        Dag rawDag = new Dag(edges, nodes);
        DAG dag = DAG.build(rawDag);
        dag.setTaskId(taskId);
        TaskEntity entity = new TaskEntity();
        entity.setId(taskId);
        entity.setName(taskName);
        entity.setDag(dag);
        entity.setStatus(TaskDto.STATUS_RUNNING);
        entity.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        entity.set_deleted(false);
        entity.setShareCache(false);
        mongo.insert(entity);
        return taskId;
    }

    static TableNode tableNode(String id, String connectionId, String tableName, List<String> updateConditionFields) {
        TableNode node = new TableNode();
        node.setId(id);
        node.setName(tableName);
        node.setConnectionId(connectionId);
        node.setTableName(tableName);
        node.setUpdateConditionFields(updateConditionFields);
        return node;
    }

    static TableNode tableNode(String id, String connectionId, String tableName) {
        return tableNode(id, connectionId, tableName, null);
    }

    static JoinProcessorNode joinNode(String id, String leftNodeId, String rightNodeId,
                                      String leftKey, String rightKey) {
        JoinProcessorNode node = new JoinProcessorNode();
        node.setId(id);
        node.setName(id);
        node.setLeftNodeId(leftNodeId);
        node.setRightNodeId(rightNodeId);
        node.setJoinType("left");
        JoinProcessorNode.JoinExpression expr = new JoinProcessorNode.JoinExpression();
        expr.setLeft(leftKey);
        expr.setRight(rightKey);
        expr.setExpression("=");
        node.setJoinExpressions(List.of(expr));
        return node;
    }

    static MergeTableNode mergeNode(String id, List<MergeTableProperties> properties) {
        MergeTableNode node = new MergeTableNode();
        node.setId(id);
        node.setName(id);
        node.setMergeProperties(properties);
        return node;
    }

    static MergeTableProperties mergeProps(String nodeId, String tableName, MergeTableProperties.MergeType mergeType,
                                           String targetPath, String arrayPath, List<String> arrayKeys,
                                           List<Map<String, String>> joinKeys, List<MergeTableProperties> children) {
        MergeTableProperties props = new MergeTableProperties();
        props.setId(nodeId);
        props.setTableName(tableName);
        props.setMergeType(mergeType);
        props.setTargetPath(targetPath);
        props.setArrayPath(arrayPath);
        props.setArrayKeys(arrayKeys);
        props.setJoinKeys(joinKeys);
        props.setChildren(children);
        return props;
    }

    static Map<String, String> joinKeyPair(String source, String target) {
        Map<String, String> map = new LinkedHashMap<>();
        map.put("source", source);
        map.put("target", target);
        return map;
    }

    static Field field(String fieldName, String originalFieldName, boolean primaryKey) {
        Field f = new Field();
        f.setId("f_" + fieldName + "_" + originalFieldName);
        f.setFieldName(fieldName);
        f.setOriginalFieldName(originalFieldName);
        f.setPreviousFieldName(originalFieldName);
        f.setPrimaryKey(primaryKey);
        f.setPrimaryKeyPosition(primaryKey ? 1 : 0);
        f.setDataType("STRING");
        return f;
    }

    static Field field(String fieldName, String originalFieldName) {
        return field(fieldName, originalFieldName, false);
    }

    static Field field(String fieldName) {
        return field(fieldName, fieldName, false);
    }

    static TableIndex uniqueIndex(String indexName, String... columns) {
        TableIndex index = new TableIndex();
        index.setIndexName(indexName);
        index.setUnique(true);
        List<TableIndexColumn> cols = new ArrayList<>();
        for (String col : columns) {
            TableIndexColumn c = new TableIndexColumn();
            c.setColumnName(col);
            cols.add(c);
        }
        index.setColumns(cols);
        return index;
    }

    static Map<String, Object> record(Object... kvPairs) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < kvPairs.length; i += 2) {
            map.put(String.valueOf(kvPairs[i]), kvPairs[i + 1]);
        }
        return map;
    }

    List<TraceStreamEvent> streamEvents(WideTableTraceRequest request) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        traceService.streamWideTableTrace(request, out);
        String ndjson = out.toString(StandardCharsets.UTF_8);
        if (ndjson.isBlank()) {
            return Collections.emptyList();
        }
        List<TraceStreamEvent> events = new ArrayList<>();
        for (String line : ndjson.split("\n")) {
            if (!line.isBlank()) {
                events.add(objectMapper.readValue(line, TraceStreamEvent.class));
            }
        }
        return events;
    }

    static List<TraceStreamEvent> eventsOfTable(List<TraceStreamEvent> events, String tableName) {
        return events.stream()
                .filter(e -> tableName.equals(e.getTable()))
                .collect(Collectors.toList());
    }

    /**
     * Stubbed Engine RPC boundary that captures every {@link TraceQueryCondition} and {@link ChangeLogCriteria}.
     */
    static final class StubTraceDataQueryRpcAdapter extends TraceDataQueryRpcAdapter {
        final List<TraceQueryCondition> capturedQueries = new CopyOnWriteArrayList<>();
        final List<ChangeLogCriteria> capturedChangeLogCriteria = new CopyOnWriteArrayList<>();
        private Function<TraceQueryCondition, List<Map<String, Object>>> queryHandler = c -> Collections.emptyList();
        private Function<ChangeLogCriteria, ChangeLogData> changeLogHandler = c -> null;

        void onQuery(Function<TraceQueryCondition, List<Map<String, Object>>> handler) {
            this.queryHandler = handler;
        }

        void onChangeLog(Function<ChangeLogCriteria, ChangeLogData> handler) {
            this.changeLogHandler = handler;
        }

        void clearCaptures() {
            capturedQueries.clear();
            capturedChangeLogCriteria.clear();
        }

        @Override
        public List<Map<String, Object>> query(TraceQueryCondition condition) {
            if (condition == null) {
                return Collections.emptyList();
            }
            capturedQueries.add(condition);
            List<Map<String, Object>> res = queryHandler.apply(condition);
            return res == null ? Collections.emptyList() : res;
        }

        @Override
        public ChangeLogData queryChangeLog(ChangeLogCriteria criteria) {
            if (criteria == null) {
                return null;
            }
            capturedChangeLogCriteria.add(criteria);
            return changeLogHandler.apply(criteria);
        }
    }
}
