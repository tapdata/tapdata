package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.DmlPolicy;
import com.tapdata.tm.commons.dag.DmlPolicyEnum;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.PDKNodeInitAspect;
import io.tapdata.engine.it.fakepdk.Stage6CNoWritePdkConnector;
import io.tapdata.engine.it.fakepdk.Stage6CWritePolicyPdkConnector;
import io.tapdata.engine.it.mock.MockTM;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.util.TestJarBuilder;
import org.apache.commons.lang3.StringUtils;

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
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Wave 1 Stage 6C（ENG-07.1 / ENG-07.2 / ENG-07.3）专属支撑类（零修改共享底座）。
 */
public final class Stage6CWriteSupport {

    public static final String WRITE_PDK_ID = "stage6cwrite";
    public static final String WRITE_PDK_HASH = "stage6cwrite-pdk-hash";
    public static final String WRITE_JAR_NAME = WRITE_PDK_ID + "-connector-1.0-SNAPSHOT.jar";

    public static final String NO_WRITE_PDK_ID = "stage6cnowrite";
    public static final String NO_WRITE_PDK_HASH = "stage6cnowrite-pdk-hash";
    public static final String NO_WRITE_JAR_NAME = NO_WRITE_PDK_ID + "-connector-1.0-SNAPSHOT.jar";

    public static final String WRITE_HUB_PROP = Stage6CWritePolicyPdkConnector.WRITE_HUB_PROP;
    private static final Pattern PG_SLOT_NAME_LOG_PATTERN = Pattern.compile("slotName:([A-Za-z0-9_]+)");

    private static volatile byte[] cachedWriteJar;
    private static volatile byte[] cachedNoWriteJar;
    private static Object previousHubProperty;
    private static boolean hubPropertyOwned;
    private static ConcurrentHashMap<String, Map<String, Object>> ownedHubMap;

    private static final String WRITE_SPEC_JSON = """
            {
              "properties": {
                "name": "Stage6CWritePDK",
                "realName": "Stage6CWritePDK",
                "id": "stage6cwrite",
                "tags": ["schema-free", "Database"]
              },
              "configOptions": {
                "capabilities": [
                  {"id": "dynamic_schema"},
                  {"id": "dml_insert_policy", "alternatives": ["update_on_exists", "ignore_on_exists", "just_insert"]},
                  {"id": "dml_update_policy", "alternatives": ["ignore_on_nonexists", "insert_on_nonexists", "log_on_nonexists"]},
                  {"id": "dml_delete_policy", "alternatives": ["ignore_on_nonexists", "log_on_nonexists"]},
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
                "INT": {"to": "TapNumber", "min": -2147483648, "max": 2147483647},
                "BIGINT": {"to": "TapNumber", "min": -9223372036854775808, "max": 9223372036854775807},
                "DATETIME": {"to": "TapDateTime", "fraction": [0, 6]}
              }
            }
            """;

    private static final String NO_WRITE_SPEC_JSON = """
            {
              "properties": {
                "name": "Stage6CNoWritePDK",
                "realName": "Stage6CNoWritePDK",
                "id": "stage6cnowrite",
                "tags": ["schema-free", "Database"]
              },
              "configOptions": {
                "capabilities": [],
                "connection": {
                  "type": "object",
                  "properties": {}
                }
              },
              "dataTypes": {
                "STRING": {"to": "TapString", "byte": 65535}
              }
            }
            """;

    private Stage6CWriteSupport() {
    }

    @FunctionalInterface
    public interface ThrowingRunnable {
        void run() throws Exception;
    }

    // ==================== 合成 PDK 注册与隔离状态句柄 ====================

    public static byte[] writePdkJarBytes() {
        if (cachedWriteJar == null) {
            synchronized (Stage6CWriteSupport.class) {
                if (cachedWriteJar == null) {
                    cachedWriteJar = TestJarBuilder.create()
                            .manifestAttribute("Implementation-Vendor", "io.tapdata")
                            .manifestAttribute("Implementation-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Build-Time", "2026-12-30T00:00:00+0800")
                            .manifestAttribute("Git-Build-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("PDK-API-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Commit-Id", "0000000")
                            .addClassWithInnerClasses(Stage6CWritePolicyPdkConnector.class)
                            .addSpecJson("spec_stage6c_write.json", WRITE_SPEC_JSON)
                            .addTextEntry("git.properties",
                                    "git.build.version=1.0-SNAPSHOT\ngit.commit.id=0000000000000000000000000000000000000000\ngit.commit.id.abbrev=0000000\ngit.branch=it\n")
                            .buildBytes();
                }
            }
        }
        return cachedWriteJar;
    }

    public static byte[] noWritePdkJarBytes() {
        if (cachedNoWriteJar == null) {
            synchronized (Stage6CWriteSupport.class) {
                if (cachedNoWriteJar == null) {
                    cachedNoWriteJar = TestJarBuilder.create()
                            .manifestAttribute("Implementation-Vendor", "io.tapdata")
                            .manifestAttribute("Implementation-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Build-Time", "2026-12-30T00:00:00+0800")
                            .manifestAttribute("Git-Build-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("PDK-API-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Commit-Id", "0000000")
                            .addClassWithInnerClasses(Stage6CNoWritePdkConnector.class)
                            .addSpecJson("spec_stage6c_nowrite.json", NO_WRITE_SPEC_JSON)
                            .addTextEntry("git.properties",
                                    "git.build.version=1.0-SNAPSHOT\ngit.commit.id=0000000000000000000000000000000000000000\ngit.commit.id.abbrev=0000000\ngit.branch=it\n")
                            .buildBytes();
                }
            }
        }
        return cachedNoWriteJar;
    }

    public static void registerStage6CSyntheticPdk(MockTM tm) {
        tm.registerSyntheticJar(WRITE_JAR_NAME, writePdkJarBytes());
        tm.registerSyntheticJar(NO_WRITE_JAR_NAME, noWritePdkJarBytes());
        registerDatabaseTypeDoc(tm, WRITE_PDK_ID, WRITE_PDK_HASH, WRITE_JAR_NAME,
                List.of("dynamic_schema", "dml_insert_policy", "dml_update_policy", "dml_delete_policy"));
        registerDatabaseTypeDoc(tm, NO_WRITE_PDK_ID, NO_WRITE_PDK_HASH, NO_WRITE_JAR_NAME, List.of());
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

    public static void registerStage6CConnection(
            MockTM tm, String connId, String name, String pdkId, String pdkHash, String hubKey, List<String> capabilities) {
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("_id", connId);
        doc.put("id", connId);
        doc.put("name", name);
        doc.put("connection_type", "source_target");
        doc.put("database_type", pdkId);
        doc.put("pdkType", "pdk");
        doc.put("pdkHash", pdkHash);
        doc.put("status", "ready");
        Map<String, Object> cfg = new LinkedHashMap<>();
        if (hubKey != null) {
            cfg.put("hubKey", hubKey);
        }
        doc.put("config", cfg);
        if (capabilities != null) {
            List<Map<String, Object>> capList = new ArrayList<>();
            for (String cap : capabilities) {
                Map<String, Object> item = new LinkedHashMap<>();
                item.put("id", cap);
                capList.add(item);
            }
            doc.put("capabilities", capList);
        }
        tm.upsert(ConnectorConstant.CONNECTION_COLLECTION, doc);
    }

    private static void registerHubEntry(String key, Map<String, Object> state) {
        synchronized (Stage6CWriteSupport.class) {
            if (ownedHubMap == null) {
                previousHubProperty = System.getProperties().get(WRITE_HUB_PROP);
                ownedHubMap = new ConcurrentHashMap<>();
                System.getProperties().put(WRITE_HUB_PROP, ownedHubMap);
                hubPropertyOwned = true;
            }
            ownedHubMap.put(key, state);
        }
    }

    private static void unregisterHubEntry(String key) {
        synchronized (Stage6CWriteSupport.class) {
            if (ownedHubMap == null) {
                return;
            }
            ownedHubMap.remove(key);
            if (ownedHubMap.isEmpty() && hubPropertyOwned) {
                if (System.getProperties().get(WRITE_HUB_PROP) == ownedHubMap) {
                    if (previousHubProperty != null) {
                        System.getProperties().put(WRITE_HUB_PROP, previousHubProperty);
                    } else {
                        System.getProperties().remove(WRITE_HUB_PROP);
                    }
                }
                ownedHubMap = null;
                previousHubProperty = null;
                hubPropertyOwned = false;
            }
        }
    }

    public static final class WriteEndpoint implements AutoCloseable {
        private final String hubKey;
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final Map<String, Object> state = new ConcurrentHashMap<>();
        private final Map<String, TapTable> tables = new ConcurrentHashMap<>();
        private final List<Map<String, Object>> writeCalls = new CopyOnWriteArrayList<>();
        private final Queue<Throwable> writeErrorQueue = new ConcurrentLinkedQueue<>();
        private final AtomicReference<Throwable> writeErrorPersistent = new AtomicReference<>();
        private final AtomicInteger duplicateKeyFailRemaining = new AtomicInteger(0);
        private final AtomicBoolean emitErrorMapOnWrite = new AtomicBoolean(false);
        private final AtomicInteger txBeginCount = new AtomicInteger(0);
        private final AtomicInteger txCommitCount = new AtomicInteger(0);
        private final AtomicInteger txRollbackCount = new AtomicInteger(0);
        private final AtomicReference<Throwable> discoverSchemaError = new AtomicReference<>();
        private final Set<String> createdTables = ConcurrentHashMap.newKeySet();
        private final Set<String> droppedTables = ConcurrentHashMap.newKeySet();
        private final Set<String> clearedTables = ConcurrentHashMap.newKeySet();
        private final List<String> ddlLog = new CopyOnWriteArrayList<>();
        private final List<Map<String, Object>> createdIndexes = new CopyOnWriteArrayList<>();
        private final Map<String, List<TapIndex>> existingIndexes = new ConcurrentHashMap<>();
        private final Map<String, Long> tableInfoRows = new ConcurrentHashMap<>();

        private WriteEndpoint(String hubKey) {
            this.hubKey = hubKey;
            state.put("tables", tables);
            state.put("writeCalls", writeCalls);
            state.put("writeErrorQueue", writeErrorQueue);
            state.put("writeErrorPersistent", writeErrorPersistent);
            state.put("duplicateKeyFailRemaining", duplicateKeyFailRemaining);
            state.put("duplicateKeyOnlyOnJustInsert", Boolean.TRUE);
            state.put("emitErrorMapOnWrite", emitErrorMapOnWrite);
            state.put("txBeginCount", txBeginCount);
            state.put("txCommitCount", txCommitCount);
            state.put("txRollbackCount", txRollbackCount);
            state.put("discoverSchemaError", discoverSchemaError);
            state.put("createdTables", createdTables);
            state.put("droppedTables", droppedTables);
            state.put("clearedTables", clearedTables);
            state.put("ddlLog", ddlLog);
            state.put("createdIndexes", createdIndexes);
            state.put("existingIndexes", existingIndexes);
            state.put("tableInfoRows", tableInfoRows);
        }

        public static WriteEndpoint create(String prefix) {
            String key = prefix + "_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
            WriteEndpoint ep = new WriteEndpoint(key);
            registerHubEntry(key, ep.state);
            return ep;
        }

        public String hubKey() {
            return hubKey;
        }

        public WriteEndpoint withTable(TapTable table) {
            tables.put(table.getId(), table);
            return this;
        }

        public WriteEndpoint withDefaultTable(String tableId) {
            TapTable t = new TapTable(tableId);
            TapField id = new TapField("id", "INT")
                    .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                            .maxValue(BigDecimal.valueOf(2147483647L)))
                    .primaryKeyPos(1).nullable(false);
            id.setPrimaryKey(true);
            TapField name = new TapField("name", "STRING").tapType(new TapString().bytes(65535L)).nullable(true);
            t.add(id);
            t.add(name);
            return withTable(t);
        }

        public List<Map<String, Object>> writeCalls() {
            return new ArrayList<>(writeCalls);
        }

        public void clearWriteCalls() {
            writeCalls.clear();
        }

        public WriteEndpoint duplicateKeyFailRemaining(int count) {
            duplicateKeyFailRemaining.set(count);
            return this;
        }

        public WriteEndpoint duplicateKeyOnlyOnJustInsert(boolean onlyOnJustInsert) {
            state.put("duplicateKeyOnlyOnJustInsert", onlyOnJustInsert);
            return this;
        }

        public WriteEndpoint enqueueWriteError(Throwable err) {
            writeErrorQueue.add(err);
            return this;
        }

        public WriteEndpoint persistentWriteError(Throwable err) {
            writeErrorPersistent.set(err);
            return this;
        }

        public WriteEndpoint emitErrorMapOnNextWrite(boolean enabled) {
            emitErrorMapOnWrite.set(enabled);
            return this;
        }

        public WriteEndpoint discoverSchemaError(Throwable err) {
            discoverSchemaError.set(err);
            return this;
        }

        public WriteEndpoint createTableAlreadyExists(boolean exists) {
            state.put("createTableAlreadyExists", exists);
            return this;
        }

        public WriteEndpoint tableInfoRows(String tableId, long rows) {
            tableInfoRows.put(tableId, rows);
            return this;
        }

        public WriteEndpoint existingIndexes(String tableId, List<TapIndex> indexes) {
            existingIndexes.put(tableId, new ArrayList<>(indexes));
            return this;
        }

        public int txBeginCount() {
            return txBeginCount.get();
        }

        public int txCommitCount() {
            return txCommitCount.get();
        }

        public int txRollbackCount() {
            return txRollbackCount.get();
        }

        public Set<String> createdTables() {
            return new LinkedHashSet<>(createdTables);
        }

        public Set<String> droppedTables() {
            return new LinkedHashSet<>(droppedTables);
        }

        public Set<String> clearedTables() {
            return new LinkedHashSet<>(clearedTables);
        }

        public List<String> ddlLog() {
            return new ArrayList<>(ddlLog);
        }

        public void clearDdlLog() {
            ddlLog.clear();
        }

        public List<Map<String, Object>> createdIndexes() {
            return new ArrayList<>(createdIndexes);
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                unregisterHubEntry(hubKey);
            }
        }
    }

    // ==================== System 属性与清理作用域 ====================

    public static void withSystemProperty(String key, String value, ThrowingRunnable action) throws Exception {
        String prev = System.getProperty(key);
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
        try {
            action.run();
        } finally {
            if (prev == null) {
                System.clearProperty(key);
            } else {
                System.setProperty(key, prev);
            }
        }
    }

    public static final class CleanupScope implements AutoCloseable {
        private final List<ThrowingRunnable> actions = new ArrayList<>();

        public void register(ThrowingRunnable action) {
            if (action != null) {
                actions.add(action);
            }
        }

        @Override
        public void close() throws Exception {
            Throwable first = null;
            for (int i = actions.size() - 1; i >= 0; i--) {
                try {
                    actions.get(i).run();
                } catch (Throwable t) {
                    if (first == null) {
                        first = t;
                    } else if (first != t) {
                        first.addSuppressed(t);
                    }
                }
            }
            actions.clear();
            if (first != null) {
                if (first instanceof Exception ex) {
                    throw ex;
                }
                if (first instanceof Error err) {
                    throw err;
                }
                throw new RuntimeException(first);
            }
        }
    }

    public static Set<String> extractPgSlotsForTask(MockTM mockTM, String taskId) {
        Set<String> slots = new LinkedHashSet<>();
        if (mockTM != null && StringUtils.isNotBlank(taskId)) {
            for (Map<String, Object> log : mockTM.getMonitoringLogs(taskId)) {
                String text = String.valueOf(log);
                Matcher m = PG_SLOT_NAME_LOG_PATTERN.matcher(text);
                while (m.find()) {
                    slots.add(m.group(1));
                }
            }
        }
        return slots;
    }

    public static void cleanupPgSlotsStrict(
            DirectDbVerifiers.DirectJdbcVerifier sourceJdbc,
            MockTM mockTM,
            String taskId,
            String... extraSlots) throws SQLException {
        if (sourceJdbc == null) {
            return;
        }
        Set<String> slots = new LinkedHashSet<>();
        if (extraSlots != null) {
            for (String s : extraSlots) {
                if (StringUtils.isNotBlank(s)) {
                    slots.add(s.trim());
                }
            }
        }
        if (mockTM != null && StringUtils.isNotBlank(taskId)) {
            for (Map<String, Object> log : mockTM.getMonitoringLogs(taskId)) {
                String text = String.valueOf(log);
                Matcher m = PG_SLOT_NAME_LOG_PATTERN.matcher(text);
                while (m.find()) {
                    slots.add(m.group(1));
                }
            }
        }
        if (slots.isEmpty()) {
            return;
        }
        EngineFeatureHarness.cleanupPgReplicationSlotsForTask(
                sourceJdbc, mockTM, taskId, slots.toArray(new String[0]));
        SQLException first = null;
        try (Connection conn = sourceJdbc.openConnection()) {
            for (String slot : slots) {
                try {
                    boolean exists;
                    try (PreparedStatement ps = conn.prepareStatement(
                            "SELECT 1 FROM pg_replication_slots WHERE slot_name = ?")) {
                        ps.setString(1, slot);
                        try (ResultSet rs = ps.executeQuery()) {
                            exists = rs.next();
                        }
                    }
                    if (!exists) {
                        continue;
                    }
                    ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200), () -> {
                        try (PreparedStatement ps = conn.prepareStatement(
                                "SELECT active FROM pg_replication_slots WHERE slot_name = ?")) {
                            ps.setString(1, slot);
                            try (ResultSet rs = ps.executeQuery()) {
                                return !rs.next() || !rs.getBoolean(1);
                            }
                        } catch (SQLException e) {
                            return false;
                        }
                    }, "等待 PG 复制槽 " + slot + " 释放为非活跃");
                    try (PreparedStatement ps = conn.prepareStatement("SELECT pg_drop_replication_slot(?)")) {
                        ps.setString(1, slot);
                        ps.execute();
                    }
                } catch (SQLException e) {
                    if (!"42704".equals(e.getSQLState())) {
                        if (first == null) {
                            first = e;
                        } else {
                            first.addSuppressed(e);
                        }
                    }
                }
            }
        }
        if (first != null) {
            throw first;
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

    public static void dropPgRoleStrict(DirectDbVerifiers.DirectJdbcVerifier jdbc, String role) throws SQLException {
        if (jdbc == null || StringUtils.isBlank(role)) {
            return;
        }
        SQLException first = null;
        try {
            jdbc.execute("REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM \"" + role + "\"");
        } catch (SQLException e) {
            if (!"42704".equals(e.getSQLState())) {
                first = e;
            }
        }
        try {
            jdbc.execute("REVOKE ALL PRIVILEGES ON SCHEMA public FROM \"" + role + "\"");
        } catch (SQLException e) {
            if (!"42704".equals(e.getSQLState())) {
                if (first == null) {
                    first = e;
                } else {
                    first.addSuppressed(e);
                }
            }
        }
        try {
            jdbc.execute("DROP OWNED BY \"" + role + "\" CASCADE");
        } catch (SQLException e) {
            if (!"42704".equals(e.getSQLState())) {
                if (first == null) {
                    first = e;
                } else {
                    first.addSuppressed(e);
                }
            }
        }
        try {
            jdbc.execute("DROP ROLE IF EXISTS \"" + role + "\"");
        } catch (SQLException e) {
            if (!"42704".equals(e.getSQLState())) {
                if (first == null) {
                    first = e;
                } else {
                    first.addSuppressed(e);
                }
            }
        }
        if (first != null) {
            throw first;
        }
    }

    // ==================== 常用 TaskDto / 字段 / Aspect 辅助 ====================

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

    public static DmlPolicy dmlPolicy(DmlPolicyEnum insert, DmlPolicyEnum update, DmlPolicyEnum delete) {
        DmlPolicy p = new DmlPolicy();
        p.setInsertPolicy(insert);
        p.setUpdatePolicy(update);
        p.setDeletePolicy(delete);
        return p;
    }

    public static void setUniqueIndexEnable(TaskDto task, boolean enabled) {
        Node<?> tgt = TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        if (tgt instanceof DataParentNode<?> dpn) {
            dpn.setUniqueIndexEnable(enabled);
        }
    }

    public static void setSyncIndexEnable(TaskDto task, boolean enabled) {
        Node<?> tgt = TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        if (tgt instanceof DataParentNode<?> dpn) {
            dpn.setSyncIndexEnable(enabled);
        }
    }

    public static void setUpdateConditionFields(TaskDto task, String tableName, List<String> fields) {
        Node<?> tgt = TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        if (tgt instanceof TableNode tn) {
            tn.setUpdateConditionFields(new ArrayList<>(fields));
        } else if (tgt instanceof DatabaseNode db) {
            Map<String, List<String>> m = db.getUpdateConditionFieldMap() == null
                    ? new LinkedHashMap<>()
                    : new LinkedHashMap<>(db.getUpdateConditionFieldMap());
            m.put(tableName, new ArrayList<>(fields));
            db.setUpdateConditionFieldMap(m);
        }
    }

    public static List<Field> pgIdNameFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 2);
        return Arrays.asList(id, name);
    }

    public static List<Field> pgIdCodeNameFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field code = TaskFixture.field("code", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 2);
        Field name = TaskFixture.field("name", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 3);
        return Arrays.asList(id, code, name);
    }

    public static List<Field> mongoIdNameFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":256}", false, 2);
        return Arrays.asList(id, name);
    }

    public static Map<String, Object> row(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(String.valueOf(kv[i]), kv[i + 1]);
        }
        return m;
    }

    public static AutoCloseable hookTargetConnectorOnInit(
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

    public static String jdbcUrlOf(TaskFixture.ConnSpec spec) {
        Map<String, Object> cfg = spec.config;
        return "jdbc:postgresql://" + cfg.get("host") + ":" + cfg.get("port") + "/" + cfg.get("database");
    }

    public static void executePgWithCreds(String jdbcUrl, String user, String pass, String sql) throws SQLException {
        try (Connection conn = DriverManager.getConnection(jdbcUrl, user, pass);
             java.sql.Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    public static List<String> extractTaskMonitoringMessages(MockTM tm, String taskId) {
        List<Map<String, Object>> logs = tm.getMonitoringLogs(taskId);
        List<String> msgs = new ArrayList<>(logs.size());
        for (Map<String, Object> log : logs) {
            msgs.add(String.valueOf(log));
        }
        return msgs;
    }

    public static String findTargetAssociateId(String taskId, String targetNodeId) {
        for (String id : TaskNodeInspector.listAssociateIds(taskId)) {
            if (id.contains("_" + targetNodeId + "_")) {
                return id;
            }
        }
        return null;
    }

    public static TaskFixture.ConnSpec stage6CWriteConnSpec(String connId, String hubKey, List<String> caps) {
        Map<String, Object> cfg = new LinkedHashMap<>();
        cfg.put("hubKey", hubKey);
        return new TaskFixture.ConnSpec()
                .id(connId)
                .name("stage6c-write-" + connId)
                .connectionType("source_target")
                .databaseType(WRITE_PDK_ID)
                .pdkHash(WRITE_PDK_HASH)
                .pdkType("pdk")
                .config(cfg)
                .capabilityIds(caps);
    }

    public static TaskFixture.ConnSpec stage6CNoWriteConnSpec(String connId) {
        return new TaskFixture.ConnSpec()
                .id(connId)
                .name("stage6c-nowrite-" + connId)
                .connectionType("source_target")
                .databaseType(NO_WRITE_PDK_ID)
                .pdkHash(NO_WRITE_PDK_HASH)
                .pdkType("pdk")
                .config(new LinkedHashMap<>());
    }

    public static List<TapIndex> emptyIndexes() {
        return Collections.emptyList();
    }

    public static com.tapdata.entity.TapdataEvent tapdataEvent(io.tapdata.entity.event.TapEvent tapEvent) {
        com.tapdata.entity.TapdataEvent te = new com.tapdata.entity.TapdataEvent();
        te.setTapEvent(tapEvent);
        return te;
    }

    public static io.tapdata.entity.schema.value.DateTime illegalDateTime() {
        io.tapdata.entity.schema.value.DateTime dt = new io.tapdata.entity.schema.value.DateTime("0000-00-00 00:00:00", io.tapdata.entity.schema.value.DateTime.DATETIME_TYPE);
        if (!dt.isContainsIllegal()) {
            org.springframework.test.util.ReflectionTestUtils.setField(dt, "illegalDate", "0000-00-00 00:00:00");
            org.springframework.test.util.ReflectionTestUtils.setField(dt, "containsIllegal", Boolean.TRUE);
        }
        return dt;
    }

    @SuppressWarnings("unchecked")
    public static String readCapabilityAlternative(io.tapdata.pdk.apis.entity.ConnectorCapabilities caps, String id) {
        if (caps == null || id == null) {
            return null;
        }
        String direct = caps.getCapabilityAlternative(id);
        if (direct != null) {
            return direct;
        }
        Map<String, String> globalMap = caps.getCapabilityAlternativeMap();
        if (globalMap != null && globalMap.get(id) != null) {
            return globalMap.get(id);
        }
        Object threadMapObj = org.springframework.test.util.ReflectionTestUtils.getField(caps, "capabilityAlternativeThreadMap");
        if (threadMapObj instanceof Map<?, ?> threadMap) {
            for (Object entryVal : threadMap.values()) {
                if (entryVal instanceof Map<?, ?> inner && inner.get(id) != null) {
                    return String.valueOf(inner.get(id));
                }
            }
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    public static void ensureDatabaseTypeCapability(MockTM tm, String pdkHash, String capabilityId) {
        List<Map<String, Object>> types = tm.find("DatabaseTypes");
        for (Map<String, Object> type : types) {
            if (pdkHash.equals(type.get("pdkHash"))) {
                List<Map<String, Object>> caps = type.get("capabilities") instanceof List<?> list
                        ? new ArrayList<>((List<Map<String, Object>>) list)
                        : new ArrayList<>();
                boolean exists = caps.stream().anyMatch(c -> capabilityId.equals(c.get("id")));
                if (!exists) {
                    Map<String, Object> cap = new LinkedHashMap<>();
                    cap.put("id", capabilityId);
                    caps.add(cap);
                    type.put("capabilities", caps);
                    tm.upsert("DatabaseTypes", type);
                }
                return;
            }
        }
    }

    public static io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode awaitRunningTargetDataNode(
            EngineRuntime runtime, String taskId, String targetNodeId, Duration timeout) {
        return ItAwait.awaitValue(timeout, Duration.ofMillis(200),
                () -> findRunningTargetDataNode(runtime, taskId, targetNodeId),
                java.util.Objects::nonNull,
                "等待任务 " + taskId + " 目标节点 " + targetNodeId + " 挂入 Jet 执行上下文");
    }

    public static io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode findRunningTargetDataNode(
            EngineRuntime runtime, String taskId, String targetNodeId) {
        io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode base =
                findRunningTargetBaseNode(runtime, taskId, targetNodeId);
        return base instanceof io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode dn ? dn : null;
    }

    public static io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode findRunningTargetBaseNode(
            EngineRuntime runtime, String taskId, String targetNodeId) {
        io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler scheduler =
                com.tapdata.constant.BeanUtil.getBean(io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler.class);
        io.tapdata.flow.engine.V2.task.TaskClient<TaskDto> tc = scheduler == null ? null : scheduler.getTaskClient(taskId);
        if (tc == null) {
            return null;
        }
        com.hazelcast.jet.Job job = (com.hazelcast.jet.Job) org.springframework.test.util.ReflectionTestUtils.getField(tc, "job");
        com.hazelcast.core.HazelcastInstance hz =
                (com.hazelcast.core.HazelcastInstance) org.springframework.test.util.ReflectionTestUtils.getField(tc, "hazelcastInstance");
        if (job == null || hz == null) {
            return null;
        }
        long targetJobId = job.getId();
        com.hazelcast.instance.impl.HazelcastInstanceImpl impl = hz instanceof com.hazelcast.instance.impl.HazelcastInstanceProxy proxy
                ? proxy.getOriginal()
                : (com.hazelcast.instance.impl.HazelcastInstanceImpl) hz;
        com.hazelcast.jet.impl.JetServiceBackend backend =
                impl.node.getNodeEngine().getService(com.hazelcast.jet.impl.JetServiceBackend.SERVICE_NAME);
        if (backend == null) {
            return null;
        }
        for (com.hazelcast.jet.impl.execution.ExecutionContext ec : backend.getJobExecutionService().getExecutionContexts()) {
            if (ec.jobId() != targetJobId) {
                continue;
            }
            @SuppressWarnings("unchecked")
            List<com.hazelcast.jet.impl.execution.Tasklet> tasklets =
                    (List<com.hazelcast.jet.impl.execution.Tasklet>) org.springframework.test.util.ReflectionTestUtils.getField(ec, "tasklets");
            if (tasklets == null) {
                continue;
            }
            for (com.hazelcast.jet.impl.execution.Tasklet tl : tasklets) {
                if (!(tl instanceof com.hazelcast.jet.impl.execution.ProcessorTasklet pt)) {
                    continue;
                }
                Object proc = org.springframework.test.util.ReflectionTestUtils.getField(pt, "processor");
                if (proc instanceof io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode targetNode
                        && targetNode.getNode() != null
                        && targetNodeId.equals(targetNode.getNode().getId())) {
                    return targetNode;
                }
            }
        }
        return null;
    }
}
