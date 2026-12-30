package io.tapdata.engine.it;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.instance.impl.HazelcastInstanceProxy;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.impl.JetServiceBackend;
import com.hazelcast.jet.impl.execution.ExecutionContext;
import com.hazelcast.jet.impl.execution.ProcessorTasklet;
import com.hazelcast.jet.impl.execution.Tasklet;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.constant.BeanUtil;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.dataflow.batch.BatchOffsetUtil;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.Stage7BNoPartDdlPdkConnector;
import io.tapdata.engine.it.fakepdk.Stage7BPartitionPdkConnector;
import io.tapdata.engine.it.mock.MockTM;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.partition.TapPartition;
import io.tapdata.entity.schema.partition.TapPartitionField;
import io.tapdata.entity.schema.partition.TapSubPartitionTableInfo;
import io.tapdata.entity.schema.partition.type.TapPartitionStage;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.flow.engine.V2.monitor.MonitorManager;
import io.tapdata.flow.engine.V2.monitor.impl.TableMonitor;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.flow.engine.V2.task.TaskClient;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.util.TestJarBuilder;
import org.apache.commons.lang3.StringUtils;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class Stage7BPartTableSupport {

    public static final String PART_PDK_ID = "stage7bpart";
    public static final String PART_PDK_HASH = "stage7bpart-pdk-hash";
    public static final String PART_JAR_NAME = PART_PDK_ID + "-connector-1.0-SNAPSHOT.jar";

    public static final String NO_PART_DDL_PDK_ID = "stage7bnopartddl";
    public static final String NO_PART_DDL_PDK_HASH = "stage7bnopartddl-pdk-hash";
    public static final String NO_PART_DDL_JAR_NAME = NO_PART_DDL_PDK_ID + "-connector-1.0-SNAPSHOT.jar";

    public static final String PART_HUB_PROP = Stage7BPartitionPdkConnector.PART_HUB_PROP;
    private static final Pattern PG_SLOT_NAME_LOG_PATTERN = Pattern.compile("slotName:([A-Za-z0-9_]+)");

    private static volatile byte[] cachedPartJar;
    private static volatile byte[] cachedNoPartDdlJar;
    private static Object previousHubProperty;
    private static boolean hubPropertyOwned;
    private static ConcurrentHashMap<String, Map<String, Object>> ownedHubMap;

    private static final String PART_SPEC_JSON = """
            {
              "properties": {
                "name": "Stage7BPartPDK",
                "realName": "Stage7BPartPDK",
                "id": "stage7bpart",
                "tags": ["schema-free", "Database"]
              },
              "configOptions": {
                "capabilities": [
                  {"id": "source_support_partition"},
                  {"id": "dynamic_schema"},
                  {"id": "ddl_new_field_event"},
                  {"id": "ddl_drop_field_event"},
                  {"id": "ddl_alter_field_name_event"},
                  {"id": "ddl_alter_field_attributes_event"},
                  {"id": "ddl_create_table_event"},
                  {"id": "ddl_drop_table_event"},
                  {"id": "ddl_clear_table_event"}
                ],
                "connection": {
                  "type": "object",
                  "properties": {
                    "hubKey": {"type": "string", "title": "Hub Key"}
                  }
                }
              },
              "dataTypes": {
                "STRING": {"to": "TapString", "byte": 65535},
                "VARCHAR": {"to": "TapString", "byte": 65535},
                "INT": {"to": "TapNumber", "min": -2147483648, "max": 2147483647},
                "INTEGER": {"to": "TapNumber", "min": -2147483648, "max": 2147483647},
                "BIGINT": {"to": "TapNumber", "min": -9223372036854775808, "max": 9223372036854775807}
              }
            }
            """;

    private static final String NO_PART_DDL_SPEC_JSON = """
            {
              "properties": {
                "name": "Stage7BNoPartDdlPDK",
                "realName": "Stage7BNoPartDdlPDK",
                "id": "stage7bnopartddl",
                "tags": ["schema-free", "Database"]
              },
              "configOptions": {
                "capabilities": [
                  {"id": "dynamic_schema"}
                ],
                "connection": {
                  "type": "object",
                  "properties": {
                    "hubKey": {"type": "string", "title": "Hub Key"}
                  }
                }
              },
              "dataTypes": {
                "STRING": {"to": "TapString", "byte": 65535},
                "INT": {"to": "TapNumber", "min": -2147483648, "max": 2147483647}
              }
            }
            """;

    private Stage7BPartTableSupport() {
    }

    @FunctionalInterface
    public interface ThrowingRunnable {
        void run() throws Exception;
    }

    public static final class CleanupScope implements AutoCloseable {
        private final List<ThrowingRunnable> actions = new ArrayList<>();

        public void register(ThrowingRunnable action) {
            if (action != null) {
                actions.add(action);
            }
        }

        @Override
        public void close() {
            Throwable first = null;
            for (int i = actions.size() - 1; i >= 0; i--) {
                try {
                    actions.get(i).run();
                } catch (Throwable t) {
                    if (first == null) {
                        first = t;
                    } else {
                        first.addSuppressed(t);
                    }
                }
            }
            actions.clear();
            if (first != null) {
                if (first instanceof RuntimeException re) {
                    throw re;
                }
                throw new IllegalStateException("Stage7B CleanupScope failed", first);
            }
        }
    }

    public static byte[] partPdkJarBytes() {
        if (cachedPartJar == null) {
            synchronized (Stage7BPartTableSupport.class) {
                if (cachedPartJar == null) {
                    cachedPartJar = TestJarBuilder.create()
                            .manifestAttribute("Implementation-Vendor", "io.tapdata")
                            .manifestAttribute("Implementation-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Build-Time", "2026-12-30T00:00:00+0800")
                            .manifestAttribute("Git-Build-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("PDK-API-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Commit-Id", "0000000")
                            .addClassWithInnerClasses(Stage7BPartitionPdkConnector.class)
                            .addSpecJson("spec_stage7b_part.json", PART_SPEC_JSON)
                            .addTextEntry("git.properties",
                                    "git.build.version=1.0-SNAPSHOT\ngit.commit.id=0000000000000000000000000000000000000000\ngit.commit.id.abbrev=0000000\ngit.branch=it\n")
                            .buildBytes();
                }
            }
        }
        return cachedPartJar;
    }

    public static byte[] noPartDdlPdkJarBytes() {
        if (cachedNoPartDdlJar == null) {
            synchronized (Stage7BPartTableSupport.class) {
                if (cachedNoPartDdlJar == null) {
                    cachedNoPartDdlJar = TestJarBuilder.create()
                            .manifestAttribute("Implementation-Vendor", "io.tapdata")
                            .manifestAttribute("Implementation-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Build-Time", "2026-12-30T00:00:00+0800")
                            .manifestAttribute("Git-Build-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("PDK-API-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Commit-Id", "0000000")
                            .addClassWithInnerClasses(Stage7BNoPartDdlPdkConnector.class)
                            .addSpecJson("spec_stage7b_nopartddl.json", NO_PART_DDL_SPEC_JSON)
                            .addTextEntry("git.properties",
                                    "git.build.version=1.0-SNAPSHOT\ngit.commit.id=0000000000000000000000000000000000000000\ngit.commit.id.abbrev=0000000\ngit.branch=it\n")
                            .buildBytes();
                }
            }
        }
        return cachedNoPartDdlJar;
    }

    public static void registerStage7BSyntheticPdk(MockTM tm) {
        tm.registerSyntheticJar(PART_JAR_NAME, partPdkJarBytes());
        tm.registerSyntheticJar(NO_PART_DDL_JAR_NAME, noPartDdlPdkJarBytes());
        registerDatabaseTypeDoc(tm, PART_PDK_ID, PART_PDK_HASH, PART_JAR_NAME, List.of("source_support_partition", "dynamic_schema"));
        registerDatabaseTypeDoc(tm, NO_PART_DDL_PDK_ID, NO_PART_DDL_PDK_HASH, NO_PART_DDL_JAR_NAME, List.of("dynamic_schema"));
    }

    private static void registerDatabaseTypeDoc(
            MockTM tm, String pdkId, String pdkHash, String jarFile, List<String> caps) {
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("_id", pdkHash);
        doc.put("id", pdkHash);
        doc.put("name", pdkId);
        doc.put("type", pdkId);
        doc.put("pdkType", "pdk");
        doc.put("pdkId", pdkId);
        doc.put("pdkHash", pdkHash);
        doc.put("group", "io.tapdata");
        doc.put("version", "1.0-SNAPSHOT");
        doc.put("jarFile", jarFile);
        doc.put("jarRid", pdkHash + "-rid");
        doc.put("expression", "{}");
        List<Map<String, Object>> capList = new ArrayList<>();
        for (String cap : caps) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("id", cap);
            capList.add(item);
        }
        doc.put("capabilities", capList);
        tm.upsert("DatabaseTypes", doc);
    }

    public static TaskFixture.ConnSpec partConnSpec(String connId, String hubKey) {
        Map<String, Object> cfg = new LinkedHashMap<>();
        cfg.put("hubKey", hubKey);
        return new TaskFixture.ConnSpec()
                .id(connId)
                .name("stage7b-part-" + connId)
                .connectionType("source_target")
                .databaseType(PART_PDK_ID)
                .pdkHash(PART_PDK_HASH)
                .pdkType("pdk")
                .config(cfg)
                .capabilityIds(List.of("source_support_partition", "dynamic_schema"));
    }

    public static TaskFixture.ConnSpec noPartDdlConnSpec(String connId, String hubKey) {
        Map<String, Object> cfg = new LinkedHashMap<>();
        cfg.put("hubKey", hubKey);
        return new TaskFixture.ConnSpec()
                .id(connId)
                .name("stage7b-nopartddl-" + connId)
                .connectionType("source_target")
                .databaseType(NO_PART_DDL_PDK_ID)
                .pdkHash(NO_PART_DDL_PDK_HASH)
                .pdkType("pdk")
                .config(cfg)
                .capabilityIds(List.of("dynamic_schema"));
    }

    private static void registerHubEntry(String key, Map<String, Object> state) {
        synchronized (Stage7BPartTableSupport.class) {
            if (ownedHubMap == null) {
                previousHubProperty = System.getProperties().get(PART_HUB_PROP);
                ownedHubMap = new ConcurrentHashMap<>();
                System.getProperties().put(PART_HUB_PROP, ownedHubMap);
                hubPropertyOwned = true;
            }
            ownedHubMap.put(key, state);
        }
    }

    private static void unregisterHubEntry(String key) {
        synchronized (Stage7BPartTableSupport.class) {
            if (ownedHubMap == null) {
                return;
            }
            ownedHubMap.remove(key);
            if (ownedHubMap.isEmpty() && hubPropertyOwned) {
                if (System.getProperties().get(PART_HUB_PROP) == ownedHubMap) {
                    if (previousHubProperty != null) {
                        System.getProperties().put(PART_HUB_PROP, previousHubProperty);
                    } else {
                        System.getProperties().remove(PART_HUB_PROP);
                    }
                }
                ownedHubMap = null;
                previousHubProperty = null;
                hubPropertyOwned = false;
            }
        }
    }

    public static final class PartEndpoint implements AutoCloseable {
        private final String hubKey;
        private final Map<String, Object> state = new ConcurrentHashMap<>();
        private final Map<String, TapTable> tables = new ConcurrentHashMap<>();
        private final Map<String, List<Map<String, Object>>> batchRows = new ConcurrentHashMap<>();
        private final Map<String, List<String>> partitionChildren = new ConcurrentHashMap<>();
        private final List<List<TapEvent>> streamBatches = Collections.synchronizedList(new ArrayList<>());
        private final AtomicLong streamSeq = new AtomicLong(0L);
        private final List<String> createNormalCalls = new CopyOnWriteArrayList<>();
        private final List<String> createMasterCalls = new CopyOnWriteArrayList<>();
        private final List<String> createSubCalls = new CopyOnWriteArrayList<>();
        private final List<String> dropNormalCalls = new CopyOnWriteArrayList<>();
        private final List<String> dropPartitionCalls = new CopyOnWriteArrayList<>();
        private final List<String> methodLog = new CopyOnWriteArrayList<>();
        private final Set<String> createdTables = ConcurrentHashMap.newKeySet();
        private final Set<String> droppedTables = ConcurrentHashMap.newKeySet();
        private final Map<String, TapTable> createdMasterTables = new ConcurrentHashMap<>();
        private final List<Map<String, Object>> writeCalls = new CopyOnWriteArrayList<>();
        private final AtomicReference<Exception> dropPartitionError = new AtomicReference<>();

        private PartEndpoint(String hubKey) {
            this.hubKey = hubKey;
            state.put("tables", tables);
            state.put("batchRows", batchRows);
            state.put("partitionChildren", partitionChildren);
            state.put("streamBatches", streamBatches);
            state.put("streamSeq", streamSeq);
            state.put("createNormalCalls", createNormalCalls);
            state.put("createMasterCalls", createMasterCalls);
            state.put("createSubCalls", createSubCalls);
            state.put("dropNormalCalls", dropNormalCalls);
            state.put("dropPartitionCalls", dropPartitionCalls);
            state.put("methodLog", methodLog);
            state.put("createdTables", createdTables);
            state.put("droppedTables", droppedTables);
            state.put("createdMasterTables", createdMasterTables);
            state.put("writeCalls", writeCalls);
            state.put("dropPartitionError", dropPartitionError);
        }

        public static PartEndpoint create(String prefix) {
            String key = prefix + "_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
            PartEndpoint ep = new PartEndpoint(key);
            registerHubEntry(key, ep.state);
            return ep;
        }

        public String hubKey() {
            return hubKey;
        }

        public PartEndpoint withTable(TapTable table) {
            tables.put(table.getId(), table);
            return this;
        }

        public PartEndpoint withBatchRows(String tableId, List<Map<String, Object>> rows) {
            batchRows.put(tableId, new ArrayList<>(rows));
            return this;
        }

        public PartEndpoint withPartitionChildren(String master, List<String> children) {
            partitionChildren.put(master, new ArrayList<>(children));
            return this;
        }

        public void enqueueStreamBatch(List<TapEvent> events) {
            synchronized (streamBatches) {
                streamBatches.add(new ArrayList<>(events));
                streamBatches.notifyAll();
            }
        }

        public PartEndpoint dropPartitionError(Exception err) {
            dropPartitionError.set(err);
            return this;
        }

        public List<String> createNormalCalls() {
            return new ArrayList<>(createNormalCalls);
        }

        public void clearCreateNormalCalls() {
            createNormalCalls.clear();
        }

        public List<String> createMasterCalls() {
            return new ArrayList<>(createMasterCalls);
        }

        public List<String> createSubCalls() {
            return new ArrayList<>(createSubCalls);
        }

        public void clearCreateSubCalls() {
            createSubCalls.clear();
        }

        public List<String> dropNormalCalls() {
            return new ArrayList<>(dropNormalCalls);
        }

        public List<String> dropPartitionCalls() {
            return new ArrayList<>(dropPartitionCalls);
        }

        public List<String> methodLog() {
            return new ArrayList<>(methodLog);
        }

        public Set<String> createdTables() {
            return new LinkedHashSet<>(createdTables);
        }

        public Set<String> droppedTables() {
            return new LinkedHashSet<>(droppedTables);
        }

        public List<Map<String, Object>> writeCalls() {
            return new ArrayList<>(writeCalls);
        }

        @Override
        public void close() {
            unregisterHubEntry(hubKey);
        }
    }

    public static TaskDto initTaskMetrics(TaskDto task, EngineFeatureHarness harness) {
        if (task.getTaskRecordId() == null) {
            task.setTaskRecordId(harness.newObjectIdHex());
        }
        if (task.getStartTime() == null) {
            task.setStartTime(new Date());
        }
        return task;
    }

    @SuppressWarnings("unchecked")
    public static void copyPersistedAttrs(MockTM tm, String taskId, TaskDto task) {
        Map<String, Object> doc = tm.findById(EngineRuntime.TASK_COLLECTION, taskId);
        if (doc != null && doc.get("attrs") instanceof Map<?, ?> attrs) {
            task.setAttrs(new LinkedHashMap<>((Map<String, Object>) attrs));
        }
    }

    public static String awaitPersistedStreamOffset(
            MockTM tm, String taskId, String sourceNodeId, String targetNodeId, Duration timeout) {
        return ItAwait.awaitValue(timeout, Duration.ofMillis(200),
                () -> EngineFeatureHarness.extractStreamOffset(tm, taskId, sourceNodeId, targetNodeId),
                StringUtils::isNotBlank,
                "等待任务 " + taskId + " 持久化非空 streamOffset 到 MockTM");
    }

    @SuppressWarnings("unchecked")
    public static void patchPersistedBatchOffset(
            MockTM tm,
            String taskId,
            String sourceNodeId,
            String targetNodeId,
            TaskDto task,
            Map<String, String> tableStatuses) throws Exception {
        copyPersistedAttrs(tm, taskId, task);
        ObjectMapper om = new ObjectMapper();
        Map<String, Object> attrs = task.getAttrs() == null ? new LinkedHashMap<>() : new LinkedHashMap<>(task.getAttrs());
        Map<String, Object> spMap = attrs.get("syncProgress") instanceof Map<?, ?> m
                ? new LinkedHashMap<>((Map<String, Object>) m)
                : new LinkedHashMap<>();
        String pairKey = "[\"" + sourceNodeId + "\",\"" + targetNodeId + "\"]";
        Map<String, Object> entry = new LinkedHashMap<>();
        Object rawJson = spMap.get(pairKey);
        if (rawJson != null) {
            entry.putAll(om.readValue(String.valueOf(rawJson), Map.class));
        }
        Map<String, Object> batchMap = new LinkedHashMap<>();
        Object encodedBatch = entry.get("batchOffset");
        if (encodedBatch instanceof String s && StringUtils.isNotBlank(s)) {
            byte[] bytes = EngineFeatureHarness.decodeStreamOffsetBytes(s);
            if (bytes != null) {
                Object decoded = io.tapdata.entity.utils.InstanceFactory.instance(io.tapdata.entity.utils.ObjectSerializable.class)
                        .toObject(bytes, new io.tapdata.entity.utils.ObjectSerializable.ToObjectOptions()
                                .classLoader(Stage7BPartTableSupport.class.getClassLoader()), true);
                if (decoded instanceof Map<?, ?> dm) {
                    batchMap.putAll((Map<String, Object>) dm);
                }
            }
        }
        for (Map.Entry<String, String> e : tableStatuses.entrySet()) {
            Map<String, Object> st = new LinkedHashMap<>();
            st.put(BatchOffsetUtil.BATCH_READ_CONNECTOR_STATUS, e.getValue());
            st.put("batch_read_connector_offset", null);
            batchMap.put(e.getKey(), st);
        }
        entry.put("batchOffset", PdkUtil.encodeOffset(batchMap));
        if (!entry.containsKey("syncStage")) {
            entry.put("syncStage", "INITIAL_SYNC");
        }
        spMap.put(pairKey, om.writeValueAsString(entry));
        attrs.put("syncProgress", spMap);
        task.setAttrs(attrs);
    }

    public static String isolateSourceNodeId(TaskDto task, String sourceNodeId) {
        String effective = StringUtils.isNotBlank(sourceNodeId) ? sourceNodeId : TaskDtoBuilder.SOURCE_NODE_ID;
        if (!TaskDtoBuilder.SOURCE_NODE_ID.equals(effective)) {
            Node<?> srcNode = TaskDtoBuilder.findNode(task, TaskDtoBuilder.SOURCE_NODE_ID);
            srcNode.setId(effective);
            for (Edge edge : task.getDag().getEdges()) {
                if (TaskDtoBuilder.SOURCE_NODE_ID.equals(edge.getSource())) {
                    edge.setSource(effective);
                }
            }
            if (task.getSyncPoints() != null) {
                for (TaskDto.SyncPoint sp : task.getSyncPoints()) {
                    if (sp != null && TaskDtoBuilder.SOURCE_NODE_ID.equals(sp.getNodeId())) {
                        sp.setNodeId(effective);
                    }
                }
            }
            task.setDag(DAG.build(task.getDag().toDag()));
        }
        return effective;
    }

    public static void enablePgDdlTrigger(
            TaskFixture.ConnSpec sourceSpec,
            DirectDbVerifiers.DirectJdbcVerifier sourceJdbc,
            CleanupScope cleanup) throws SQLException {
        boolean existedBefore = !sourceJdbc.queryRows(
                "SELECT 1 FROM pg_event_trigger WHERE evtname = '_tapdata_intercept_ddl'").isEmpty();
        if (!existedBefore) {
            cleanup.register(() -> {
                try {
                    sourceJdbc.execute("DROP EVENT TRIGGER IF EXISTS _tapdata_intercept_ddl");
                } catch (SQLException e) {
                    if (!"42704".equals(e.getSQLState())) {
                        throw e;
                    }
                }
            });
        }
        sourceSpec.config.put("logPluginName", "pgoutput");
        sourceSpec.config.put("ddlTriggerEnable", true);
        sourceSpec.config.put("ddlTriggerSchema", "public");
    }

    public static void enablePgPartitionRoot(TaskFixture.ConnSpec sourceSpec, boolean partitionRoot) {
        sourceSpec.config.put("logPluginName", "pgoutput");
        sourceSpec.config.put("partitionRoot", partitionRoot);
    }

    public static Set<String> extractPgSlotsForTask(MockTM mockTM, String taskId) {
        Set<String> slots = new LinkedHashSet<>();
        if (mockTM == null || StringUtils.isBlank(taskId)) {
            return slots;
        }
        for (Map<String, Object> log : mockTM.getMonitoringLogs(taskId)) {
            Matcher m = PG_SLOT_NAME_LOG_PATTERN.matcher(String.valueOf(log));
            while (m.find()) {
                slots.add(m.group(1));
            }
        }
        return slots;
    }

    public static Set<String> awaitPgSlotsForTask(MockTM mockTM, String taskId, Duration timeout) {
        return ItAwait.awaitValue(timeout, Duration.ofMillis(200),
                () -> extractPgSlotsForTask(mockTM, taskId),
                s -> s != null && !s.isEmpty(),
                "等待任务 " + taskId + " MonitoringLogs 上报归属 PG 复制槽名");
    }

    public static void cleanupPgSlotsStrict(
            TaskFixture.ConnSpec sourceSpec,
            MockTM mockTM,
            String taskId,
            String... extraSlots) throws SQLException {
        Set<String> slots = new LinkedHashSet<>(extractPgSlotsForTask(mockTM, taskId));
        if (extraSlots != null) {
            for (String s : extraSlots) {
                if (StringUtils.isNotBlank(s)) {
                    slots.add(s.trim());
                }
            }
        }
        if (slots.isEmpty()) {
            return;
        }
        String url = "jdbc:postgresql://" + sourceSpec.config.get("host") + ":"
                + sourceSpec.config.get("port") + "/" + sourceSpec.config.get("database");
        String user = String.valueOf(sourceSpec.config.get("user"));
        String pass = String.valueOf(sourceSpec.config.get("password"));
        Throwable first = null;
        try (Connection conn = DriverManager.getConnection(url, user, pass)) {
            for (String slot : slots) {
                try {
                    if (!pgSlotExists(conn, slot)) {
                        continue;
                    }
                    ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200), () -> {
                        try {
                            return !pgSlotExists(conn, slot) || !pgSlotActive(conn, slot);
                        } catch (SQLException e) {
                            throw new IllegalStateException("查询 PG 复制槽状态失败: slot=" + slot, e);
                        }
                    }, "等待 PG 复制槽 " + slot + " 释放为非活跃");
                    if (!pgSlotExists(conn, slot)) {
                        continue;
                    }
                    try (PreparedStatement ps = conn.prepareStatement("SELECT pg_drop_replication_slot(?)")) {
                        ps.setString(1, slot);
                        ps.execute();
                    }
                } catch (Throwable t) {
                    if (t instanceof SQLException se && "42704".equals(se.getSQLState())) {
                        continue;
                    }
                    if (first == null) {
                        first = t;
                    } else {
                        first.addSuppressed(t);
                    }
                }
            }
        }
        if (first != null) {
            if (first instanceof SQLException se) {
                throw se;
            }
            if (first instanceof RuntimeException re) {
                throw re;
            }
            throw new IllegalStateException("精确回收 PG 复制槽失败", first);
        }
    }

    private static boolean pgSlotExists(Connection conn, String slot) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT 1 FROM pg_replication_slots WHERE slot_name = ?")) {
            ps.setString(1, slot);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private static boolean pgSlotActive(Connection conn, String slot) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT active FROM pg_replication_slots WHERE slot_name = ?")) {
            ps.setString(1, slot);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    public static void dropPgTablesStrict(DirectDbVerifiers.DirectJdbcVerifier jdbc, String... tables) throws SQLException {
        if (jdbc == null || tables == null) {
            return;
        }
        SQLException first = null;
        for (String t : tables) {
            if (StringUtils.isBlank(t)) {
                continue;
            }
            try {
                jdbc.execute("DROP TABLE IF EXISTS \"" + t + "\" CASCADE");
            } catch (SQLException e) {
                if (!"42P01".equals(e.getSQLState())) {
                    if (first == null) {
                        first = e;
                    } else {
                        first.addSuppressed(e);
                    }
                }
            }
        }
        if (first != null) {
            throw first;
        }
    }

    public static List<Field> pgRangeFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field pkey = TaskFixture.field("pkey", "integer", "{\"type\":8}", true, 2);
        pkey.setPrimaryKeyPosition(2);
        Field name = TaskFixture.field("name", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 3);
        return Arrays.asList(id, pkey, name);
    }

    public static List<Field> pgListFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field region = TaskFixture.field("region", "character varying(32)", "{\"type\":10,\"bytes\":32}", true, 2);
        region.setPrimaryKeyPosition(2);
        Field name = TaskFixture.field("name", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 3);
        return Arrays.asList(id, region, name);
    }

    public static TapTable tapRangeTable(String tableId, TapPartition partitionInfo, String masterTableId) {
        TapTable t = new TapTable(tableId);
        TapField id = new TapField("id", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                        .maxValue(BigDecimal.valueOf(2147483647L)))
                .primaryKeyPos(1).nullable(false);
        id.setPrimaryKey(true);
        TapField pkey = new TapField("pkey", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                        .maxValue(BigDecimal.valueOf(2147483647L)))
                .primaryKeyPos(2).nullable(false);
        pkey.setPrimaryKey(true);
        TapField name = new TapField("name", "STRING")
                .tapType(new TapString().bytes(65535L)).nullable(true);
        t.add(id);
        t.add(pkey);
        t.add(name);
        t.setPartitionInfo(partitionInfo);
        t.setPartitionMasterTableId(masterTableId);
        return t;
    }

    public static TapPartition masterRangePartition(String masterName, List<String> subTableNames) {
        TapPartition p = new TapPartition();
        p.setType(TapPartitionStage.RANGE);
        List<TapSubPartitionTableInfo> subs = new ArrayList<>();
        if (subTableNames != null) {
            for (String sub : subTableNames) {
                TapSubPartitionTableInfo info = new TapSubPartitionTableInfo();
                info.setTableName(sub);
                subs.add(info);
            }
            p.setSubPartitionTableInfo(subs);
        }
        TapPartitionField pf = new TapPartitionField();
        pf.setName("pkey");
        p.setPartitionFields(Collections.singletonList(pf));
        return p;
    }

    public static TapPartition subRangePartition(String subTableName) {
        TapPartition p = new TapPartition();
        p.setType(TapPartitionStage.RANGE);
        TapSubPartitionTableInfo info = new TapSubPartitionTableInfo();
        info.setTableName(subTableName);
        p.setSubPartitionTableInfo(Collections.singletonList(info));
        return p;
    }

    public static TapPartition invalidPartition(String msg) {
        TapPartition p = new TapPartition();
        p.setInvalidType(true);
        p.setInvalidMsg(msg);
        return p;
    }

    public static TaskFixture.TableModelSpec masterModelSpec(String master, List<Field> fields, List<String> subs) {
        return TaskFixture.TableModelSpec.partitionTable(master, fields, masterRangePartition(master, subs), master);
    }

    public static TaskFixture.TableModelSpec subModelSpec(String sub, List<Field> fields, String master) {
        return TaskFixture.TableModelSpec.partitionTable(sub, fields, subRangePartition(sub), master);
    }

    public static List<String> queryPgInherits(DirectDbVerifiers.DirectJdbcVerifier jdbc, String parentTable) throws SQLException {
        List<Map<String, Object>> rows = jdbc.queryRows(
                "SELECT c.relname FROM pg_inherits i "
                        + "JOIN pg_class p ON p.oid = i.inhparent "
                        + "JOIN pg_class c ON c.oid = i.inhrelid "
                        + "JOIN pg_namespace n ON n.oid = p.relnamespace "
                        + "WHERE n.nspname = current_schema() AND p.relname = ? ORDER BY c.relname",
                parentTable);
        List<String> children = new ArrayList<>();
        for (Map<String, Object> r : rows) {
            children.add(String.valueOf(r.get("relname")));
        }
        return children;
    }

    public static String queryPgPartitionStrategy(DirectDbVerifiers.DirectJdbcVerifier jdbc, String table) throws SQLException {
        List<Map<String, Object>> rows = jdbc.queryRows(
                "SELECT pt.partstrat::text AS partstrat FROM pg_partitioned_table pt "
                        + "JOIN pg_class c ON c.oid = pt.partrelid "
                        + "JOIN pg_namespace n ON n.oid = c.relnamespace "
                        + "WHERE n.nspname = current_schema() AND c.relname = ?",
                table);
        return rows.isEmpty() ? null : String.valueOf(rows.get(0).get("partstrat"));
    }

    public static Map<String, Object> row(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(String.valueOf(kv[i]), kv[i + 1]);
        }
        return m;
    }

    public static List<Object> findRunningProcessors(EngineRuntime runtime, String taskId) {
        TapdataTaskScheduler scheduler = BeanUtil.getBean(TapdataTaskScheduler.class);
        TaskClient<TaskDto> tc = scheduler == null ? null : scheduler.getTaskClient(taskId);
        if (tc == null) {
            return Collections.emptyList();
        }
        Job job = (Job) ReflectionTestUtils.getField(tc, "job");
        HazelcastInstance hz = (HazelcastInstance) ReflectionTestUtils.getField(tc, "hazelcastInstance");
        if (job == null || hz == null) {
            return Collections.emptyList();
        }
        long targetJobId = job.getId();
        HazelcastInstanceImpl impl = hz instanceof HazelcastInstanceProxy proxy
                ? proxy.getOriginal()
                : (HazelcastInstanceImpl) hz;
        JetServiceBackend backend = impl.node.getNodeEngine().getService(JetServiceBackend.SERVICE_NAME);
        if (backend == null) {
            return Collections.emptyList();
        }
        List<Object> processors = new ArrayList<>();
        for (ExecutionContext ec : backend.getJobExecutionService().getExecutionContexts()) {
            if (ec.jobId() != targetJobId) {
                continue;
            }
            @SuppressWarnings("unchecked")
            List<Tasklet> tasklets = (List<Tasklet>) ReflectionTestUtils.getField(ec, "tasklets");
            if (tasklets == null) {
                continue;
            }
            for (Tasklet tl : tasklets) {
                if (tl instanceof ProcessorTasklet pt) {
                    Object proc = ReflectionTestUtils.getField(pt, "processor");
                    if (proc != null) {
                        processors.add(proc);
                    }
                }
            }
        }
        return processors;
    }

    public static HazelcastSourcePdkDataNode awaitRunningSourceDataNode(
            EngineRuntime runtime, String taskId, String sourceNodeId, Duration timeout) {
        return ItAwait.awaitValue(timeout, Duration.ofMillis(200),
                () -> {
                    for (Object p : findRunningProcessors(runtime, taskId)) {
                        if (p instanceof HazelcastSourcePdkDataNode s
                                && s.getNode() != null
                                && sourceNodeId.equals(s.getNode().getId())) {
                            return s;
                        }
                    }
                    return null;
                },
                Objects::nonNull,
                "等待任务 " + taskId + " 源节点 " + sourceNodeId + " 就绪");
    }

    public static HazelcastTargetPdkDataNode awaitRunningTargetDataNode(
            EngineRuntime runtime, String taskId, String targetNodeId, Duration timeout) {
        return ItAwait.awaitValue(timeout, Duration.ofMillis(200),
                () -> {
                    for (Object p : findRunningProcessors(runtime, taskId)) {
                        if (p instanceof HazelcastTargetPdkDataNode t
                                && t.getNode() != null
                                && targetNodeId.equals(t.getNode().getId())) {
                            return t;
                        }
                    }
                    return null;
                },
                Objects::nonNull,
                "等待任务 " + taskId + " 目标节点 " + targetNodeId + " 就绪");
    }

    public static TableMonitor findRunningTableMonitor(
            HazelcastSourcePdkBaseNode sourceNode, MonitorManager.MonitorType type) {
        MonitorManager mm = (MonitorManager) ReflectionTestUtils.getField(sourceNode, "monitorManager");
        if (mm == null) {
            return null;
        }
        Object m = mm.getMonitorByType(type);
        return m instanceof TableMonitor tm ? tm : null;
    }

    public static void triggerMonitorAndHandle(HazelcastSourcePdkBaseNode sourceNode, TableMonitor monitor) throws Exception {
        ReentrantLock lock = (ReentrantLock) ReflectionTestUtils.getField(monitor, "lock");
        String associateId = (String) ReflectionTestUtils.getField(monitor, "associateId");
        ConnectorNode connectorNode = ConnectorNodeService.getInstance().getConnectorNode(associateId);
        if (connectorNode == null) {
            throw new IllegalStateException("ConnectorNode unavailable for monitor associateId=" + associateId);
        }
        Method monitorMethod = TableMonitor.class.getDeclaredMethod("monitor", ConnectorNode.class);
        monitorMethod.setAccessible(true);
        lock.lock();
        try {
            monitorMethod.invoke(monitor, connectorNode);
        } catch (java.lang.reflect.InvocationTargetException ite) {
            if (ite.getCause() instanceof Exception ex) {
                throw ex;
            }
            throw ite;
        } finally {
            lock.unlock();
        }
        Method handleMethod = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("handleTableMonitorResult");
        handleMethod.setAccessible(true);
        handleMethod.invoke(sourceNode);
    }

    public static void triggerMonitorOnly(TableMonitor monitor) throws Exception {
        ReentrantLock lock = (ReentrantLock) ReflectionTestUtils.getField(monitor, "lock");
        String associateId = (String) ReflectionTestUtils.getField(monitor, "associateId");
        ConnectorNode connectorNode = ConnectorNodeService.getInstance().getConnectorNode(associateId);
        if (connectorNode == null) {
            throw new IllegalStateException("ConnectorNode unavailable for monitor associateId=" + associateId);
        }
        Method monitorMethod = TableMonitor.class.getDeclaredMethod("monitor", ConnectorNode.class);
        monitorMethod.setAccessible(true);
        lock.lock();
        try {
            monitorMethod.invoke(monitor, connectorNode);
        } catch (java.lang.reflect.InvocationTargetException ite) {
            if (ite.getCause() instanceof Exception ex) {
                throw ex;
            }
            throw ite;
        } finally {
            lock.unlock();
        }
    }

    public static Map<String, Object> awaitMatchingErrorEvent(
            MockTM tm,
            String taskId,
            Duration timeout,
            java.util.function.Predicate<Map<String, Object>> matcher,
            String description) {
        return ItAwait.awaitValue(timeout, Duration.ofMillis(100), () -> {
            for (Map<String, Object> ev : tm.getErrorEvents(taskId)) {
                if (matcher.test(ev)) {
                    return ev;
                }
            }
            return null;
        }, Objects::nonNull, description);
    }

    public static void setPartitionSync(TaskDto task, boolean srcEnable, boolean tgtEnable) {
        TaskDtoBuilder.configurePartitionSync(task, srcEnable, tgtEnable);
    }

    public static DataParentNode<?> sourceDataNode(TaskDto task) {
        return (DataParentNode<?>) TaskDtoBuilder.findNode(task, TaskDtoBuilder.SOURCE_NODE_ID);
    }

    public static DataParentNode<?> targetDataNode(TaskDto task) {
        return (DataParentNode<?>) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
    }

    public static final class LogCapture implements AutoCloseable {
        private final org.apache.logging.log4j.core.Logger logger;
        private final org.apache.logging.log4j.Level prevLevel;
        private final org.apache.logging.log4j.core.appender.AbstractAppender appender;
        private final List<String> messages = new CopyOnWriteArrayList<>();

        private LogCapture(String loggerName, org.apache.logging.log4j.Level tempLevel) {
            this.logger = (org.apache.logging.log4j.core.Logger) org.apache.logging.log4j.LogManager.getLogger(loggerName);
            this.prevLevel = this.logger.getLevel();
            String appName = "s7b-capture-" + UUID.randomUUID().toString().replace("-", "");
            this.appender = new org.apache.logging.log4j.core.appender.AbstractAppender(appName, null, null, false, null) {
                @Override
                public void append(org.apache.logging.log4j.core.LogEvent event) {
                    if (event != null && event.getMessage() != null) {
                        messages.add(event.getMessage().getFormattedMessage());
                    }
                }
            };
            this.appender.start();
            this.logger.addAppender(this.appender);
            if (tempLevel != null) {
                this.logger.setLevel(tempLevel);
            }
        }

        public static LogCapture start(String loggerName, org.apache.logging.log4j.Level tempLevel) {
            return new LogCapture(loggerName, tempLevel);
        }

        public List<String> messages() {
            return new ArrayList<>(messages);
        }

        @Override
        public void close() {
            logger.removeAppender(appender);
            appender.stop();
            logger.setLevel(prevLevel);
        }
    }
}
