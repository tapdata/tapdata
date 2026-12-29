package io.tapdata.engine.it;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.constant.StringCompression;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.vo.ReadPartitionOptions;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.PDKNodeInitAspect;
import io.tapdata.engine.it.mock.MockTM;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndexEx;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.modules.api.net.data.Data;
import io.tapdata.modules.api.net.data.IncomingData;
import io.tapdata.modules.api.net.data.IncomingMessage;
import io.tapdata.modules.api.net.data.OutgoingData;
import io.tapdata.modules.api.net.data.Result;
import io.tapdata.modules.api.net.message.EngineMessageResultEntity;
import io.tapdata.modules.api.net.message.MessageEntity;
import io.tapdata.modules.api.proxy.data.CommandReceived;
import io.tapdata.modules.api.proxy.data.FetchNewData;
import io.tapdata.modules.api.proxy.data.FetchNewDataResult;
import io.tapdata.modules.api.proxy.data.NewDataReceived;
import io.tapdata.modules.api.proxy.data.NodeSubscribeInfo;
import io.tapdata.modules.api.proxy.data.ServiceCallerReceived;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.apis.entity.TapTimeForm;
import io.tapdata.pdk.apis.entity.TapTimeUnit;
import io.tapdata.pdk.apis.functions.connector.source.GetReadPartitionOptions;
import io.tapdata.pdk.apis.functions.connector.source.GetReadPartitionsFunction;
import io.tapdata.pdk.apis.partition.ReadPartition;
import io.tapdata.pdk.apis.partition.TapPartitionFilter;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.utils.timer.MaxFrequencyLimiter;
import io.tapdata.proxy.client.ProxySubscriptionManager;
import io.tapdata.wsclient.modules.imclient.IMClient;
import io.tapdata.wsclient.modules.imclient.impls.websocket.ChannelStatus;
import org.apache.commons.lang3.StringUtils;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Stage 6B (ENG-02 全量读取、并发读、分片读、过滤/聚合读、视图轮询与 Webhook/RawData) 独立测试支撑类。
 */
final class Stage6BSnapshotSupport {

    static final int EQUAL_VALUE = 5;
    static final String COMPRESS_V2_PREFIX = "_v2_tap_zip_";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private Stage6BSnapshotSupport() {
    }

    // ==================== TaskDto 配置辅助 ====================

    static TaskDto configureConcurrentRead(TaskDto taskDto, boolean enable, int threadNumber) {
        Node<?> src = TaskDtoBuilder.findNode(taskDto, TaskDtoBuilder.SOURCE_NODE_ID);
        if (src instanceof DatabaseNode dbNode) {
            dbNode.setEnableConcurrentRead(enable);
            dbNode.setConcurrentReadThreadNumber(threadNumber);
        }
        return taskDto;
    }

    static TaskDto configureReadPartition(
            TaskDto taskDto,
            boolean enable,
            int splitType,
            long maxRecordInPartition,
            int minMaxSplitPieces,
            int threadCount,
            int batchCount,
            boolean hasKVStorage) {
        Node<?> src = TaskDtoBuilder.findNode(taskDto, TaskDtoBuilder.SOURCE_NODE_ID);
        if (src instanceof DataParentNode<?> dpn) {
            ReadPartitionOptions opts = new ReadPartitionOptions();
            opts.setEnable(enable);
            opts.setSplitType(splitType);
            opts.setMaxRecordInPartition(maxRecordInPartition);
            opts.setMinMaxSplitPieces(minMaxSplitPieces);
            opts.setPartitionThreadCount(threadCount);
            opts.setPartitionBatchCount(batchCount);
            opts.setHasKVStorage(hasKVStorage);
            dpn.setReadPartitionOptions(opts);
        }
        return taskDto;
    }

    static TaskDto configureCustomCommand(TaskDto taskDto, boolean enable, Map<String, Object> customCommand) {
        Node<?> src = TaskDtoBuilder.findNode(taskDto, TaskDtoBuilder.SOURCE_NODE_ID);
        if (src instanceof TableNode tn) {
            tn.setEnableCustomCommand(enable);
            tn.setCustomCommand(customCommand);
        }
        return taskDto;
    }

    static TaskDto configureTableFilter(
            TaskDto taskDto,
            boolean isFilter,
            List<QueryOperator> conditions,
            Integer limit,
            Long offsetHours) {
        Node<?> src = TaskDtoBuilder.findNode(taskDto, TaskDtoBuilder.SOURCE_NODE_ID);
        if (src instanceof TableNode tn) {
            tn.setIsFilter(isFilter);
            tn.setConditions(conditions == null ? null : new ArrayList<>(conditions));
            tn.setLimit(limit);
            tn.setOffsetHours(offsetHours);
        }
        return taskDto;
    }

    static TaskDto configurePolling(
            TaskDto taskDto,
            List<TableNode.CdcPollingField> fields,
            int intervalMs,
            int batchSize) {
        Node<?> src = TaskDtoBuilder.findNode(taskDto, TaskDtoBuilder.SOURCE_NODE_ID);
        if (src instanceof TableNode tn) {
            tn.setCdcMode("polling");
            tn.setCdcPollingFields(fields == null ? null : new ArrayList<>(fields));
            tn.setCdcPollingOrder("asc");
            tn.setCdcPollingInterval(intervalMs);
            tn.setCdcPollingBatchSize(batchSize);
        }
        return taskDto;
    }

    static TableNode.CdcPollingField pollingField(String field, String defaultValue) {
        TableNode.CdcPollingField f = new TableNode.CdcPollingField();
        f.setField(field);
        f.setDefaultValue(defaultValue);
        return f;
    }

    static TaskDto configurePgHashSplit(TaskDto taskDto, boolean hashSplit, int maxSplit, int batchReadThreadSize) {
        Node<?> src = TaskDtoBuilder.findNode(taskDto, TaskDtoBuilder.SOURCE_NODE_ID);
        Map<String, Object> cfg = new LinkedHashMap<>();
        cfg.put("hashSplit", hashSplit);
        cfg.put("maxSplit", maxSplit);
        cfg.put("batchReadThreadSize", batchReadThreadSize);
        if (src instanceof DatabaseNode db) {
            db.setNodeConfig(cfg);
        } else if (src instanceof TableNode tn) {
            tn.setNodeConfig(cfg);
        }
        return taskDto;
    }

    static QueryOperator op(String key, Object value, int operator) {
        QueryOperator qo = new QueryOperator();
        qo.setKey(key);
        qo.setValue(value);
        qo.setOperator(operator);
        return qo;
    }

    static QueryOperator fastOp(String key, TapTimeForm form, TapTimeUnit unit, Long number) {
        QueryOperator qo = new QueryOperator();
        qo.setKey(key);
        qo.setFastQuery(true);
        qo.setForm(form);
        qo.setUnit(unit);
        qo.setNumber(number);
        qo.setOperator(QueryOperator.GTE);
        return qo;
    }

    static TaskDto renameSourceNode(TaskDto taskDto, String newSourceNodeId) {
        if (StringUtils.isBlank(newSourceNodeId) || TaskDtoBuilder.SOURCE_NODE_ID.equals(newSourceNodeId)) {
            return taskDto;
        }
        Node<?> srcNode = TaskDtoBuilder.findNode(taskDto, TaskDtoBuilder.SOURCE_NODE_ID);
        srcNode.setId(newSourceNodeId);
        for (Edge edge : taskDto.getDag().getEdges()) {
            if (TaskDtoBuilder.SOURCE_NODE_ID.equals(edge.getSource())) {
                edge.setSource(newSourceNodeId);
            }
        }
        if (taskDto.getSyncPoints() != null) {
            for (TaskDto.SyncPoint sp : taskDto.getSyncPoints()) {
                if (sp != null && TaskDtoBuilder.SOURCE_NODE_ID.equals(sp.getNodeId())) {
                    sp.setNodeId(newSourceNodeId);
                }
            }
        }
        taskDto.setDag(DAG.build(taskDto.getDag().toDag()));
        return taskDto;
    }

    static String prepareAndSubmit(
            EngineFeatureHarness harness,
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            TaskDto taskDto,
            List<TaskFixture.TableModelSpec> tableSpecs,
            String sourceNodeId) {
        String effectiveSourceId = StringUtils.isNotBlank(sourceNodeId) ? sourceNodeId : TaskDtoBuilder.SOURCE_NODE_ID;
        renameSourceNode(taskDto, effectiveSourceId);
        TaskFixture.prepareCustom(
                harness.runtime(), taskDto, List.of(sourceSpec, targetSpec), Map.of(effectiveSourceId, tableSpecs));
        String taskId = harness.runtime().submitTask(taskDto);
        harness.trackTask(taskId);
        return taskId;
    }

    static String prepareAndRunFullSync(
            EngineFeatureHarness harness,
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            TaskDto taskDto,
            List<TaskFixture.TableModelSpec> tableSpecs,
            String sourceNodeId,
            long timeoutSeconds) {
        String taskId = prepareAndSubmit(harness, sourceSpec, targetSpec, taskDto, tableSpecs, sourceNodeId);
        harness.runtime().awaitTaskStatus(taskId, timeoutSeconds, TaskDto.STATUS_COMPLETE);
        return taskId;
    }

    static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }

    static List<Field> simplePgFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(128)", "{\"type\":10}", false, 2);
        return List.of(id, name);
    }

    static List<Field> simpleMongoFields() {
        Field id = TaskFixture.field("_id", "STRING", "{\"type\":10}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10}", false, 2);
        Field qty = TaskFixture.field("qty", "INT32", "{\"type\":8}", false, 3);
        return List.of(id, name, qty);
    }

    static String encodeCompressedOffset(Object offsetObj) throws Exception {
        String encoded = PdkUtil.encodeOffset(offsetObj);
        return COMPRESS_V2_PREFIX + StringCompression.compressV2(encoded);
    }

    // ==================== PDKNodeInitAspect 精准能力定制（不修改共享底座） ====================

    static AutoCloseable hookSourceConnectorOnInit(
            String expectedTaskId,
            String expectedNodeId,
            Consumer<ConnectorNode> customizer) {
        AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
        AspectObserver<PDKNodeInitAspect> observer = aspect -> {
            if (aspect == null || aspect.getDataProcessorContext() == null) {
                return;
            }
            DataProcessorContext ctx = aspect.getDataProcessorContext();
            if (expectedTaskId != null && (ctx.getTaskDto() == null
                    || ctx.getTaskDto().getId() == null
                    || !expectedTaskId.equals(ctx.getTaskDto().getId().toHexString()))) {
                return;
            }
            if (expectedNodeId != null && (ctx.getNode() == null
                    || !expectedNodeId.equals(ctx.getNode().getId()))) {
                return;
            }
            String associateId = ctx.getPdkAssociateId();
            if (associateId == null) {
                return;
            }
            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(associateId);
            if (cn != null) {
                customizer.accept(cn);
            }
        };
        aspectManager.registerAspectObserver(PDKNodeInitAspect.class, 1, observer);
        return () -> aspectManager.unregisterAspectObserver(PDKNodeInitAspect.class, observer);
    }

    /**
     * 为真实 PostgreSQL {@link ConnectorNode} 挂载范围分片器：基于真实 PG 表主键列按
     * {@code SPLIT_TYPE_BY_COUNT}（{@code maxRecordInPartition}）或 {@code SPLIT_TYPE_BY_MINMAX}
     * （{@code minMaxSplitPieces}）生成连续左闭右开 {@link ReadPartition}，使
     * {@code HazelcastSourcePartitionReadDataNode} 全链路真实运行在 PG {@code QueryByAdvanceFilterFunction}
     * 与 {@code StreamReadFunction} 之上。
     */
    static GetReadPartitionsFunction pgRangePartitionFunction(
            DirectDbVerifiers.DirectJdbcVerifier sourceJdbc,
            Consumer<GetReadPartitionOptions> optionsRecorder) {
        return (connectorContext, tapTable, options) -> {
            if (optionsRecorder != null) {
                optionsRecorder.accept(options);
            }
            String tableName = tapTable.getId();
            TapIndexEx partitionIndex = tapTable.partitionIndex();
            String pkField = null;
            if (partitionIndex != null && partitionIndex.getIndexFields() != null && !partitionIndex.getIndexFields().isEmpty()) {
                pkField = partitionIndex.getIndexFields().get(0).getName();
            } else if (tapTable.primaryKeys() != null && !tapTable.primaryKeys().isEmpty()) {
                pkField = tapTable.primaryKeys().iterator().next();
            }

            if (pkField == null) {
                // 无主键/无分区索引表：单全表分片，验证 MD5 key 路径
                ReadPartition whole = ReadPartition.create()
                        .id(tableName + "_p0")
                        .partitionFilter(TapPartitionFilter.create());
                options.getConsumer().accept(whole);
                if (options.getCompletedRunnable() != null) {
                    options.getCompletedRunnable().run();
                }
                return;
            }

            List<Map<String, Object>> rows = sourceJdbc.queryRows(
                    "SELECT \"" + pkField + "\" FROM \"" + tableName + "\" WHERE \"" + pkField + "\" IS NOT NULL ORDER BY \"" + pkField + "\" ASC");
            List<Object> distinctKeys = new ArrayList<>();
            Object prev = null;
            for (Map<String, Object> r : rows) {
                Object v = r.get(pkField);
                if (v != null && !Objects.equals(v, prev)) {
                    distinctKeys.add(v);
                    prev = v;
                }
            }
            if (distinctKeys.size() <= 1) {
                ReadPartition whole = ReadPartition.create()
                        .id(tableName + "_p0")
                        .partitionFilter(TapPartitionFilter.create());
                options.getConsumer().accept(whole);
                if (options.getCompletedRunnable() != null) {
                    options.getCompletedRunnable().run();
                }
                return;
            }

            int pieces;
            if (options.getSplitType() == ReadPartitionOptions.SPLIT_TYPE_BY_COUNT
                    && options.getMaxRecordInPartition() != null
                    && options.getMaxRecordInPartition() > 0) {
                pieces = (int) Math.max(2, Math.min(16, (distinctKeys.size() + options.getMaxRecordInPartition() - 1) / options.getMaxRecordInPartition()));
            } else {
                int configured = options.getMinMaxSplitPieces() != null && options.getMinMaxSplitPieces() > 0
                        ? options.getMinMaxSplitPieces()
                        : 4;
                pieces = Math.max(2, Math.min(configured, distinctKeys.size()));
            }

            List<Object> splitPoints = new ArrayList<>();
            for (int i = 1; i < pieces; i++) {
                int idx = (int) ((long) i * distinctKeys.size() / pieces);
                if (idx > 0 && idx < distinctKeys.size()) {
                    Object candidate = distinctKeys.get(idx);
                    if (splitPoints.isEmpty() || !Objects.equals(splitPoints.get(splitPoints.size() - 1), candidate)) {
                        splitPoints.add(candidate);
                    }
                }
            }

            if (splitPoints.isEmpty()) {
                ReadPartition whole = ReadPartition.create()
                        .id(tableName + "_p0")
                        .partitionFilter(TapPartitionFilter.create());
                options.getConsumer().accept(whole);
            } else {
                int partIdx = 0;
                // 第一片: (-inf, splitPoints[0])
                options.getConsumer().accept(ReadPartition.create()
                        .id(tableName + "_p" + (partIdx++))
                        .partitionFilter(TapPartitionFilter.create()
                                .rightBoundary(QueryOperator.lt(pkField, splitPoints.get(0)))));
                // 中间片: [splitPoints[i-1], splitPoints[i])
                for (int i = 1; i < splitPoints.size(); i++) {
                    options.getConsumer().accept(ReadPartition.create()
                            .id(tableName + "_p" + (partIdx++))
                            .partitionFilter(TapPartitionFilter.create()
                                    .leftBoundary(QueryOperator.gte(pkField, splitPoints.get(i - 1)))
                                    .rightBoundary(QueryOperator.lt(pkField, splitPoints.get(i)))));
                }
                // 末片: [splitPoints[last], +inf)
                options.getConsumer().accept(ReadPartition.create()
                        .id(tableName + "_p" + partIdx)
                        .partitionFilter(TapPartitionFilter.create()
                                .leftBoundary(QueryOperator.gte(pkField, splitPoints.get(splitPoints.size() - 1)))));
            }
            if (options.getCompletedRunnable() != null) {
                options.getCompletedRunnable().run();
            }
        };
    }

    // ==================== MockTM TaskProgress/batch 端点辅助 ====================

    static List<Integer> registerTaskProgressBatchEndpoint(MockTM mockTM) {
        List<Integer> batchSizes = new CopyOnWriteArrayList<>();
        mockTM.registerCustomEndpoint("POST", "TaskProgress/batch", (method, resource, query, body) -> {
            JsonNode arr = MAPPER.readTree(body);
            if (!arr.isArray()) {
                return "{\"code\":\"ok\",\"data\":[]}".getBytes(StandardCharsets.UTF_8);
            }
            batchSizes.add(arr.size());
            for (JsonNode item : arr) {
                String op = item.path("op").asText("upsert");
                String whereJson = item.path("where").asText("{}");
                JsonNode docNode = item.get("document");
                if (docNode == null || !docNode.isObject()) {
                    continue;
                }
                Map<String, Object> whereMap = MAPPER.readValue(whereJson, new TypeReference<>() {
                });
                Map<String, Object> docMap = MAPPER.convertValue(docNode, new TypeReference<>() {
                });
                String syntheticId = String.valueOf(whereMap.getOrDefault("subTaskId", whereMap.getOrDefault("taskId", "")))
                        + "|" + whereMap.getOrDefault("type", "")
                        + "|" + whereMap.getOrDefault("srcNodeId", "")
                        + "|" + whereMap.getOrDefault("tgtNodeId", "")
                        + "|" + whereMap.getOrDefault("srcTableName", "")
                        + "|" + whereMap.getOrDefault("tgtTableName", "");
                docMap.put("_id", syntheticId);
                if ("upsert".equalsIgnoreCase(op) || "update".equalsIgnoreCase(op)) {
                    mockTM.upsert("TaskProgress", docMap);
                } else {
                    mockTM.insert("TaskProgress", docMap);
                }
            }
            return "{\"code\":\"ok\",\"data\":[]}".getBytes(StandardCharsets.UTF_8);
        });
        return batchSizes;
    }

    // ==================== PG 资源清理作用域（先视图/权限再角色防残留） ====================

    static final class PgCleanupScope implements AutoCloseable {
        private final EngineFeatureHarness harness;
        private final DirectDbVerifiers.DirectJdbcVerifier sourceJdbc;
        private final DirectDbVerifiers.DirectJdbcVerifier targetJdbc;
        private final List<String> taskIds = new ArrayList<>();
        private final List<String> sourceViews = new ArrayList<>();
        private final List<String> sourceTables = new ArrayList<>();
        private final List<String> targetTables = new ArrayList<>();
        private final List<String> roles = new ArrayList<>();

        PgCleanupScope(
                EngineFeatureHarness harness,
                DirectDbVerifiers.DirectJdbcVerifier sourceJdbc,
                DirectDbVerifiers.DirectJdbcVerifier targetJdbc) {
            this.harness = harness;
            this.sourceJdbc = sourceJdbc;
            this.targetJdbc = targetJdbc;
        }

        PgCleanupScope task(String taskId) {
            if (taskId != null && !taskIds.contains(taskId)) {
                taskIds.add(taskId);
            }
            return this;
        }

        PgCleanupScope sourceView(String view) {
            if (view != null && !sourceViews.contains(view)) {
                sourceViews.add(view);
            }
            return this;
        }

        PgCleanupScope sourceTable(String table) {
            if (table != null && !sourceTables.contains(table)) {
                sourceTables.add(table);
            }
            return this;
        }

        PgCleanupScope targetTable(String table) {
            if (table != null && !targetTables.contains(table)) {
                targetTables.add(table);
            }
            return this;
        }

        PgCleanupScope bothTables(String table) {
            return sourceTable(table).targetTable(table);
        }

        PgCleanupScope role(String roleName) {
            if (roleName != null && !roles.contains(roleName)) {
                roles.add(roleName);
            }
            return this;
        }

        @Override
        public void close() {
            for (String tid : taskIds) {
                try {
                    harness.stopIfRunning(tid);
                } catch (Throwable ignored) {
                    // best effort
                }
            }
            if (sourceJdbc != null) {
                for (String tid : taskIds) {
                    EngineFeatureHarness.cleanupPgReplicationSlotsForTask(sourceJdbc, harness.tm(), tid);
                }
                for (String v : sourceViews) {
                    sourceJdbc.dropViewIfExists(v);
                }
                for (String role : roles) {
                    for (String v : sourceViews) {
                        sourceJdbc.executeQuietly("REVOKE ALL PRIVILEGES ON \"" + v + "\" FROM \"" + role + "\"");
                    }
                    for (String t : sourceTables) {
                        sourceJdbc.executeQuietly("REVOKE ALL PRIVILEGES ON \"" + t + "\" FROM \"" + role + "\"");
                    }
                    sourceJdbc.dropUserQuietly(role);
                }
                for (String t : sourceTables) {
                    sourceJdbc.dropTableIfExists(t);
                }
            }
            if (targetJdbc != null) {
                for (String t : targetTables) {
                    targetJdbc.dropTableIfExists(t);
                }
            }
        }
    }

    // ==================== ProxySubscriptionManager 内存代理会话 ====================

    static final class ProxyBrokerSession implements AutoCloseable {
        private final ProxySubscriptionManager manager;
        private final IMClient previousClient;
        private final MaxFrequencyLimiter previousLimiter;
        private final String previousProcessId;
        private final String previousUserId;
        private final InMemoryIMClient client;

        ProxyBrokerSession(ProxySubscriptionManager manager) {
            this.manager = manager;
            this.previousClient = (IMClient) ReflectionTestUtils.getField(manager, "imClient");
            this.previousLimiter = (MaxFrequencyLimiter) ReflectionTestUtils.getField(manager, "maxFrequencyLimiter");
            this.previousProcessId = manager.getProcessId();
            this.previousUserId = manager.getUserId();
            this.client = new InMemoryIMClient();
            ReflectionTestUtils.setField(manager, "imClient", this.client);
            if (this.previousLimiter == null) {
                MaxFrequencyLimiter limiter = new MaxFrequencyLimiter(50, () -> invokePrivate(manager, "syncSubscribeIds"));
                ReflectionTestUtils.setField(manager, "maxFrequencyLimiter", limiter);
            }
        }

        ProxySubscriptionManager manager() {
            return manager;
        }

        InMemoryIMClient client() {
            return client;
        }

        void pushNewDataReceived(List<String> subscribeIds) {
            OutgoingData out = new OutgoingData();
            out.message(new NewDataReceived().subscribeIds(subscribeIds));
            invokePrivate(manager, "handleNewDataReceived",
                    new Class<?>[]{String.class, OutgoingData.class},
                    NewDataReceived.class.getSimpleName(), out);
        }

        void pushStatus(String status) {
            ChannelStatus cs = new ChannelStatus(null, status);
            invokePrivate(manager, "handleStatus",
                    new Class<?>[]{String.class, ChannelStatus.class},
                    "status", cs);
        }

        void pushCommandReceived(CommandReceived commandReceived) {
            OutgoingData out = new OutgoingData();
            out.message(commandReceived);
            invokePrivate(manager, "handleCommandReceived",
                    new Class<?>[]{String.class, OutgoingData.class},
                    CommandReceived.class.getSimpleName(), out);
        }

        void pushServiceCallerReceived(ServiceCallerReceived callerReceived) {
            OutgoingData out = new OutgoingData();
            out.message(callerReceived);
            invokePrivate(manager, "handleServiceCallerReceived",
                    new Class<?>[]{String.class, OutgoingData.class},
                    ServiceCallerReceived.class.getSimpleName(), out);
        }

        void triggerSyncSubscribeIdsNow() {
            invokePrivate(manager, "syncSubscribeIds");
        }

        @Override
        public void close() {
            ReflectionTestUtils.setField(manager, "imClient", previousClient);
            ReflectionTestUtils.setField(manager, "maxFrequencyLimiter", previousLimiter);
            manager.setProcessId(previousProcessId);
            manager.setUserId(previousUserId);
        }
    }

    static final class InMemoryIMClient implements IMClient {
        private final List<IncomingData> allSent = new CopyOnWriteArrayList<>();
        private final List<FetchNewData> fetchRequests = new CopyOnWriteArrayList<>();
        private final List<NodeSubscribeInfo> subscribeInfos = new CopyOnWriteArrayList<>();
        private final List<EngineMessageResultEntity> engineResults = new CopyOnWriteArrayList<>();
        private final Map<String, List<MessageEntity>> backlogBySubscribeId = new ConcurrentHashMap<>();
        private final Map<String, Integer> cursorByOffset = new ConcurrentHashMap<>();
        private volatile Function<FetchNewData, CompletableFuture<Result>> customFetchHandler;
        private volatile Function<NodeSubscribeInfo, CompletableFuture<Result>> customSubscribeHandler;
        private final AtomicInteger syncCounter = new AtomicInteger(0);

        InMemoryIMClient onFetch(Function<FetchNewData, CompletableFuture<Result>> handler) {
            this.customFetchHandler = handler;
            return this;
        }

        InMemoryIMClient onSubscribe(Function<NodeSubscribeInfo, CompletableFuture<Result>> handler) {
            this.customSubscribeHandler = handler;
            return this;
        }

        void enqueueMessages(String subscribeId, List<MessageEntity> messages) {
            backlogBySubscribeId.computeIfAbsent(subscribeId, k -> new CopyOnWriteArrayList<>()).addAll(messages);
        }

        void seedOffsetCursor(String offsetToken, int nextIndex) {
            cursorByOffset.put(offsetToken, nextIndex);
        }

        List<IncomingData> allSent() {
            return new ArrayList<>(allSent);
        }

        List<FetchNewData> fetchRequests() {
            return new ArrayList<>(fetchRequests);
        }

        List<NodeSubscribeInfo> subscribeInfos() {
            return new ArrayList<>(subscribeInfos);
        }

        List<EngineMessageResultEntity> engineResults() {
            return new ArrayList<>(engineResults);
        }

        int subscribeSyncCount() {
            return syncCounter.get();
        }

        @Override
        public void start() {
        }

        @Override
        public void stop() {
        }

        @Override
        public CompletableFuture<Result> sendData(IncomingData incomingData) {
            allSent.add(incomingData);
            Object msg = incomingData != null ? incomingData.getMessage() : null;
            if (msg instanceof FetchNewData fetch) {
                fetchRequests.add(fetch);
                if (customFetchHandler != null) {
                    return customFetchHandler.apply(fetch);
                }
                return CompletableFuture.completedFuture(defaultServeFetch(fetch));
            }
            if (msg instanceof NodeSubscribeInfo info) {
                subscribeInfos.add(info);
                syncCounter.incrementAndGet();
                if (customSubscribeHandler != null) {
                    return customSubscribeHandler.apply(info);
                }
                return CompletableFuture.completedFuture(new Result().code(1));
            }
            if (msg instanceof EngineMessageResultEntity res) {
                engineResults.add(res);
                return CompletableFuture.completedFuture(new Result().code(1));
            }
            return CompletableFuture.completedFuture(new Result().code(1));
        }

        private Result defaultServeFetch(FetchNewData fetch) {
            String subId = fetch.getSubscribeId();
            List<MessageEntity> list = backlogBySubscribeId.getOrDefault(subId, Collections.emptyList());
            int start = 0;
            if (fetch.getOffset() != null) {
                start = cursorByOffset.getOrDefault(fetch.getOffset(), parseOffsetIndex(fetch.getOffset()));
            }
            int limit = fetch.getLimit() != null && fetch.getLimit() > 0 ? fetch.getLimit() : 1000;
            if (start >= list.size()) {
                FetchNewDataResult empty = new FetchNewDataResult()
                        .messages(Collections.emptyList())
                        .offset(fetch.getOffset());
                return new Result().code(1).message(empty);
            }
            int end = Math.min(list.size(), start + limit);
            List<MessageEntity> slice = new ArrayList<>(list.subList(start, end));
            String nextOffset = "off_" + String.format("%04d", end);
            cursorByOffset.put(nextOffset, end);
            FetchNewDataResult res = new FetchNewDataResult().messages(slice).offset(nextOffset);
            return new Result().code(1).message(res);
        }

        private static int parseOffsetIndex(String offset) {
            if (offset == null) {
                return 0;
            }
            if (offset.startsWith("off_")) {
                try {
                    return Integer.parseInt(offset.substring(4));
                } catch (NumberFormatException ignored) {
                    return 0;
                }
            }
            return 0;
        }

        @Override
        public CompletableFuture<Result> sendData(IncomingData incomingData, Integer timeoutSeconds) {
            return sendData(incomingData);
        }

        @Override
        public CompletableFuture<Result> sendMessage(IncomingMessage incomingMessage) {
            return CompletableFuture.completedFuture(new Result().code(1));
        }

        @Override
        public CompletableFuture<Result> sendMessage(IncomingMessage incomingMessage, Integer timeoutSeconds) {
            return sendMessage(incomingMessage);
        }

        @Override
        public void registerDataContentType(String s, Class<? extends Data> aClass) {
        }

        @Override
        public String getPrefix() {
            return "e";
        }

        @Override
        public DataMap memory(String keyRegex, String memoryLevel) {
            return DataMap.create().kv("sent", allSent.size());
        }
    }

    static MessageEntity rawMessage(String subscribeId, Map<String, Object> content) {
        return new MessageEntity()
                .subscribeId(subscribeId)
                .service("engine")
                .time(new Date())
                .content(new LinkedHashMap<>(content));
    }

    static Object invokePrivate(Object target, String methodName) {
        return invokePrivate(target, methodName, new Class<?>[0]);
    }

    static Object invokePrivate(Object target, String methodName, Class<?>[] paramTypes, Object... args) {
        try {
            Class<?> cls = target.getClass();
            Method method = null;
            while (cls != null && method == null) {
                try {
                    method = cls.getDeclaredMethod(methodName, paramTypes);
                } catch (NoSuchMethodException e) {
                    cls = cls.getSuperclass();
                }
            }
            if (method == null) {
                throw new NoSuchMethodException(target.getClass().getName() + "#" + methodName);
            }
            method.setAccessible(true);
            return method.invoke(target, args);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Invoke " + methodName + " failed: " + e.getMessage(), e);
        }
    }

    static String randomSuffix() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }

    static TapIndexEx singleFieldPrimaryIndex(String fieldName) {
        TapIndexEx idx = new TapIndexEx();
        idx.setName("pk_" + fieldName);
        idx.setPrimary(true);
        idx.setUnique(true);
        TapIndexField f = new TapIndexField();
        f.setName(fieldName);
        f.setFieldAsc(true);
        idx.setIndexFields(Collections.singletonList(f));
        return idx;
    }

    static String canonicalRowsHash(List<Map<String, Object>> rows, List<String> columns) {
        List<String> lines = new ArrayList<>(rows.size());
        for (Map<String, Object> r : rows) {
            StringBuilder sb = new StringBuilder();
            for (String col : columns) {
                Object v = r.get(col);
                sb.append(col).append('=').append(v == null ? "<null>" : v).append('|');
            }
            lines.add(sb.toString());
        }
        lines.sort(Comparator.naturalOrder());
        return String.join("\n", lines);
    }
}
