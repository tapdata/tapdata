package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.constant.StringCompression;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.Stage6DEoMqPdkConnector;
import io.tapdata.engine.it.fakepdk.Stage6DEoPdkConnector;
import io.tapdata.engine.it.mock.MockTM;
import io.tapdata.flow.engine.V2.exactlyonce.ExactlyOnceUtil;
import io.tapdata.testsupport.util.TestJarBuilder;
import org.apache.commons.lang3.StringUtils;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

public final class Stage6DEoSupport {

    public static final String EO_PDK_ID = "stage6deo";
    public static final String EO_PDK_HASH = "stage6deo-pdk-hash";
    public static final String EO_JAR_NAME = EO_PDK_ID + "-connector-1.0-SNAPSHOT.jar";
    public static final String EO_MQ_PDK_ID = "stage6deomq";
    public static final String EO_MQ_PDK_HASH = "stage6deomq-pdk-hash";
    public static final String EO_MQ_JAR_NAME = EO_MQ_PDK_ID + "-connector-1.0-SNAPSHOT.jar";
    public static final String EO_HUB_PROP = Stage6DEoPdkConnector.EO_HUB_PROP;
    public static final String DOUBLE_ACTIVE_TABLE = "_tap_double_active";
    public static final Pattern MD5_HEX_32 = Pattern.compile("^[0-9a-f]{32}$");

    private static volatile byte[] cachedEoJar;
    private static volatile byte[] cachedEoMqJar;
    private static Object previousHubProperty;
    private static boolean hubPropertyOwned;
    private static ConcurrentHashMap<String, Map<String, Object>> ownedHubMap;

    private static final String EO_SPEC_JSON = """
            {
              "properties": {
                "name": "Stage6DEoPDK",
                "realName": "Stage6DEoPDK",
                "id": "stage6deo",
                "tags": ["schema-free", "Database"]
              },
              "configOptions": {
                "capabilities": [
                  {"id": "source_support_exactly_once"},
                  {"id": "query_by_advance_filter_function"}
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
                "BIGINT": {"to": "TapNumber", "min": -9223372036854775808, "max": 9223372036854775807}
              }
            }
            """;

    private static final String EO_MQ_SPEC_JSON = """
            {
              "properties": {
                "name": "Stage6DEoMqPDK",
                "realName": "Stage6DEoMqPDK",
                "id": "stage6deomq",
                "tags": ["schema-free", "MessageQueue"]
              },
              "configOptions": {
                "capabilities": [
                  {"id": "source_support_exactly_once"}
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
                "BIGINT": {"to": "TapNumber", "min": -9223372036854775808, "max": 9223372036854775807}
              }
            }
            """;

    private Stage6DEoSupport() {
    }

    public static String pgJdbcUrl(TaskFixture.ConnSpec spec) {
        return String.format("jdbc:postgresql://%s:%s/%s?currentSchema=%s",
                spec.config.get("host"), spec.config.get("port"), spec.config.get("database"), spec.config.get("schema"));
    }

    public static String pgUser(TaskFixture.ConnSpec spec) {
        return String.valueOf(spec.config.get("user"));
    }

    public static String pgPassword(TaskFixture.ConnSpec spec) {
        return String.valueOf(spec.config.get("password"));
    }

    public static List<Field> pgNoPkFields() {
        return Arrays.asList(
                TaskFixture.field("code", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 1),
                TaskFixture.field("val", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 2)
        );
    }

    public static List<Field> pgIntPkFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 2);
        return Arrays.asList(id, name);
    }

    public static TaskFixture.ConnSpec pgSpecWithSchema(TaskFixture.ConnSpec base, String id, String name, String schema) {
        Map<String, Object> cfg = new LinkedHashMap<>(base.config);
        cfg.put("schema", schema);
        return new TaskFixture.ConnSpec()
                .id(id)
                .name(name)
                .connectionType(base.connectionType)
                .databaseType(base.databaseType)
                .pdkHash(base.pdkHash)
                .pdkType(base.pdkType)
                .config(cfg);
    }

    public static void executePgSql(String url, String user, String pwd, String sql) throws SQLException {
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             Statement s = c.createStatement()) {
            s.execute(sql);
        }
    }

    public static void dropPgSchemaStrict(String url, String user, String pwd, String schema) throws SQLException {
        if (StringUtils.isBlank(schema) || "public".equalsIgnoreCase(schema)) {
            return;
        }
        try {
            executePgSql(url, user, pwd, "DROP SCHEMA IF EXISTS \"" + schema + "\" CASCADE");
        } catch (SQLException e) {
            if (!"3F000".equals(e.getSQLState())) {
                throw e;
            }
        }
    }

    public static long countExactlyOnceRows(String url, String user, String pwd, String tableName) throws SQLException {
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             PreparedStatement ps = c.prepareStatement(
                     "SELECT COUNT(*) FROM \"" + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE
                             + "\" WHERE \"" + ExactlyOnceUtil.TABLE_NAME_COL_NAME + "\" = ?")) {
            ps.setString(1, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        } catch (SQLException e) {
            if ("42P01".equals(e.getSQLState())) {
                return 0L;
            }
            throw e;
        }
    }

    public static List<Map<String, Object>> queryExactlyOnceRows(String url, String user, String pwd, String tableName) throws SQLException {
        List<Map<String, Object>> rows = new ArrayList<>();
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             PreparedStatement ps = c.prepareStatement(
                     "SELECT \"" + ExactlyOnceUtil.UUID_ID + "\", \""
                             + ExactlyOnceUtil.NODE_ID_COL_NAME + "\", \""
                             + ExactlyOnceUtil.TABLE_NAME_COL_NAME + "\", \""
                             + ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME + "\", \""
                             + ExactlyOnceUtil.TIMESTAMP_COL_NAME + "\" FROM \""
                             + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE
                             + "\" WHERE \"" + ExactlyOnceUtil.TABLE_NAME_COL_NAME + "\" = ?")) {
            ps.setString(1, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put(ExactlyOnceUtil.UUID_ID, rs.getString(1));
                    row.put(ExactlyOnceUtil.NODE_ID_COL_NAME, rs.getString(2));
                    row.put(ExactlyOnceUtil.TABLE_NAME_COL_NAME, rs.getString(3));
                    row.put(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME, rs.getString(4));
                    row.put(ExactlyOnceUtil.TIMESTAMP_COL_NAME, rs.getLong(5));
                    rows.add(row);
                }
            }
        }
        return rows;
    }

    public static void insertExactlyOnceRow(
            String url, String user, String pwd, String id, String nodeId, String tableName, String compressedIds, long ts) throws SQLException {
        String sql = "INSERT INTO \"" + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE + "\" (\""
                + ExactlyOnceUtil.UUID_ID + "\", \""
                + ExactlyOnceUtil.NODE_ID_COL_NAME + "\", \""
                + ExactlyOnceUtil.TABLE_NAME_COL_NAME + "\", \""
                + ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME + "\", \""
                + ExactlyOnceUtil.TIMESTAMP_COL_NAME + "\") VALUES (?, ?, ?, ?, ?)";
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, id);
            ps.setString(2, nodeId);
            ps.setString(3, tableName);
            ps.setString(4, compressedIds);
            ps.setLong(5, ts);
            ps.executeUpdate();
        }
    }

    public static void deleteExactlyOnceRowsStrict(String url, String user, String pwd, String... tableNames) throws SQLException {
        if (tableNames == null) {
            return;
        }
        SQLException first = null;
        for (String tableName : tableNames) {
            if (StringUtils.isBlank(tableName)) {
                continue;
            }
            try (Connection c = DriverManager.getConnection(url, user, pwd);
                 PreparedStatement ps = c.prepareStatement(
                         "DELETE FROM \"" + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE
                                 + "\" WHERE \"" + ExactlyOnceUtil.TABLE_NAME_COL_NAME + "\" = ?")) {
                ps.setString(1, tableName);
                ps.executeUpdate();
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

    public static void dropExactlyOnceRowsByIdsStrict(String url, String user, String pwd, String... ids) throws SQLException {
        if (ids == null) {
            return;
        }
        SQLException first = null;
        for (String id : ids) {
            if (StringUtils.isBlank(id)) {
                continue;
            }
            try (Connection c = DriverManager.getConnection(url, user, pwd);
                 PreparedStatement ps = c.prepareStatement(
                         "DELETE FROM \"" + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE
                                 + "\" WHERE \"" + ExactlyOnceUtil.UUID_ID + "\" = ?")) {
                ps.setString(1, id);
                ps.executeUpdate();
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

    public static String compressIds(String... ids) throws Exception {
        return StringCompression.compressV2(String.join("\t", ids));
    }

    public static List<String> uncompressIds(String compressed) throws Exception {
        String raw = StringCompression.uncompressV2(compressed);
        return raw == null || raw.isEmpty() ? Collections.emptyList() : Arrays.asList(raw.split("\\t"));
    }

    public static TaskDto isolateNodes(TaskDto task, String newSrcId, String newTgtId) {
        Node<?> src = TaskDtoBuilder.findNode(task, TaskDtoBuilder.SOURCE_NODE_ID);
        Node<?> tgt = TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        String oldSrc = src.getId();
        String oldTgt = tgt.getId();
        if (StringUtils.isNotBlank(newSrcId)) {
            src.setId(newSrcId);
        }
        if (StringUtils.isNotBlank(newTgtId)) {
            tgt.setId(newTgtId);
        }
        for (Edge e : task.getDag().getEdges()) {
            if (oldSrc.equals(e.getSource())) {
                e.setSource(src.getId());
            }
            if (oldTgt.equals(e.getTarget())) {
                e.setTarget(tgt.getId());
            }
        }
        if (task.getSyncPoints() != null) {
            for (TaskDto.SyncPoint sp : task.getSyncPoints()) {
                if (sp != null && oldSrc.equals(sp.getNodeId())) {
                    sp.setNodeId(src.getId());
                }
            }
        }
        task.setDag(DAG.build(task.getDag().toDag()));
        return task;
    }

    @SuppressWarnings("unchecked")
    public static void setDatabaseTypeCapabilities(MockTM tm, String pdkHash, List<String> capabilityIds) {
        List<Map<String, Object>> types = tm.find("DatabaseTypes");
        for (Map<String, Object> type : types) {
            if (pdkHash.equals(type.get("pdkHash"))) {
                List<Map<String, Object>> caps = new ArrayList<>();
                if (capabilityIds != null) {
                    for (String id : capabilityIds) {
                        Map<String, Object> cap = new LinkedHashMap<>();
                        cap.put("id", id);
                        caps.add(cap);
                    }
                }
                type.put("capabilities", caps);
                tm.upsert("DatabaseTypes", type);
                return;
            }
        }
    }

    @SuppressWarnings("unchecked")
    public static List<String> getDatabaseTypeCapabilities(MockTM tm, String pdkHash) {
        List<Map<String, Object>> types = tm.find("DatabaseTypes");
        for (Map<String, Object> type : types) {
            if (pdkHash.equals(type.get("pdkHash"))) {
                Object raw = type.get("capabilities");
                if (raw instanceof List<?> list) {
                    List<String> ids = new ArrayList<>();
                    for (Object item : list) {
                        if (item instanceof Map<?, ?> m && m.get("id") != null) {
                            ids.add(String.valueOf(m.get("id")));
                        }
                    }
                    return ids;
                }
                return Collections.emptyList();
            }
        }
        return Collections.emptyList();
    }

    public static void setTargetExactlyOnce(TaskDto task, String tgtNodeId, boolean enabled, int timeWindowDays) {
        Node<?> tgt = TaskDtoBuilder.findNode(task, tgtNodeId);
        if (tgt instanceof DataParentNode<?> dpn) {
            dpn.setIncrementExactlyOnceEnable(enabled);
            dpn.setIncrementExactlyOnceEnableTimeWindowDay(timeWindowDays);
        }
    }

    public static List<Map<String, Object>> queryPgRows(String url, String user, String pwd, String table, String orderBy) throws SQLException {
        List<Map<String, Object>> rows = new ArrayList<>();
        String sql = "SELECT * FROM \"" + table + "\"" + (StringUtils.isNotBlank(orderBy) ? " ORDER BY " + orderBy : "");
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             Statement s = c.createStatement();
             ResultSet rs = s.executeQuery(sql)) {
            int cols = rs.getMetaData().getColumnCount();
            while (rs.next()) {
                Map<String, Object> row = new LinkedHashMap<>();
                for (int i = 1; i <= cols; i++) {
                    row.put(rs.getMetaData().getColumnName(i), rs.getObject(i));
                }
                rows.add(row);
            }
        }
        return rows;
    }

    public static void registerEoSyntheticPdk(MockTM tm) {
        tm.registerSyntheticJar(EO_JAR_NAME, eoPdkJarBytes());
        tm.registerSyntheticJar(EO_MQ_JAR_NAME, eoMqPdkJarBytes());
        registerDatabaseTypeDoc(tm, EO_PDK_ID, EO_PDK_HASH, EO_JAR_NAME,
                List.of("source_support_exactly_once", "query_by_advance_filter_function"));
        registerDatabaseTypeDoc(tm, EO_MQ_PDK_ID, EO_MQ_PDK_HASH, EO_MQ_JAR_NAME,
                List.of("source_support_exactly_once"));
    }

    public static io.tapdata.pdk.core.api.ConnectorNode buildEoConnector(
            com.tapdata.mongo.ClientMongoOperator operator,
            String taskId,
            String assocId,
            String pdkId,
            String pdkHash,
            String jarFile,
            String hubKey,
            com.tapdata.tm.commons.dag.Node<?> node) {
        io.tapdata.flow.engine.V2.util.PdkUtil.downloadPdkFileIfNeed(
                (com.tapdata.mongo.HttpClientMongoOperator) operator, pdkHash, jarFile, pdkHash + "-rid");
        io.tapdata.flow.engine.V2.entity.PdkStateMap stateMap =
                new io.tapdata.flow.engine.V2.entity.PdkStateMap(
                        io.tapdata.flow.engine.V2.task.impl.HazelcastTaskService.getHazelcastInstance(), node);
        return io.tapdata.pdk.core.api.PDKIntegration.createConnectorBuilder()
                .withDagId(taskId)
                .withAssociateId(assocId)
                .withConnectionConfig(io.tapdata.entity.utils.DataMap.create().kv("hubKey", hubKey))
                .withGroup("io.tapdata")
                .withVersion("1.0-SNAPSHOT")
                .withPdkId(pdkId)
                .withTableMap(new io.tapdata.schema.PdkTableMap(io.tapdata.schema.TapTableMap.create(node.getId())))
                .withStateMap(stateMap)
                .withGlobalStateMap(io.tapdata.flow.engine.V2.entity.PdkStateMap.globalStateMap(
                        io.tapdata.flow.engine.V2.task.impl.HazelcastTaskService.getHazelcastInstance()))
                .build();
    }

    @FunctionalInterface
    public interface ThrowingAction {
        void run() throws Exception;
    }

    public static void runWithDirectPdkInvoke(ThrowingAction action) throws Exception {
        try (org.mockito.MockedStatic<io.tapdata.pdk.core.monitor.PDKInvocationMonitor> mon =
                     org.mockito.Mockito.mockStatic(io.tapdata.pdk.core.monitor.PDKInvocationMonitor.class)) {
            mon.when(() -> io.tapdata.pdk.core.monitor.PDKInvocationMonitor.invoke(
                            org.mockito.ArgumentMatchers.any(),
                            org.mockito.ArgumentMatchers.any(),
                            org.mockito.ArgumentMatchers.any(io.tapdata.pdk.core.entity.params.PDKMethodInvoker.class)))
                    .thenAnswer(inv -> {
                        io.tapdata.pdk.core.entity.params.PDKMethodInvoker invoker = inv.getArgument(2);
                        invoker.getRunnable().run();
                        return null;
                    });
            mon.when(() -> io.tapdata.pdk.core.monitor.PDKInvocationMonitor.invoke(
                            org.mockito.ArgumentMatchers.any(),
                            org.mockito.ArgumentMatchers.any(),
                            org.mockito.ArgumentMatchers.any(io.tapdata.pdk.core.utils.CommonUtils.AnyError.class),
                            org.mockito.ArgumentMatchers.anyString()))
                    .thenAnswer(inv -> {
                        io.tapdata.pdk.core.utils.CommonUtils.AnyError runnable = inv.getArgument(2);
                        runnable.run();
                        return null;
                    });
            mon.when(() -> io.tapdata.pdk.core.monitor.PDKInvocationMonitor.invoke(
                            org.mockito.ArgumentMatchers.any(),
                            org.mockito.ArgumentMatchers.any(),
                            org.mockito.ArgumentMatchers.any(io.tapdata.pdk.core.utils.CommonUtils.AnyError.class),
                            org.mockito.ArgumentMatchers.anyString(),
                            org.mockito.ArgumentMatchers.any(java.util.function.Consumer.class)))
                    .thenAnswer(inv -> {
                        io.tapdata.pdk.core.utils.CommonUtils.AnyError runnable = inv.getArgument(2);
                        runnable.run();
                        return null;
                    });
            action.run();
        }
    }

    public static void registerEoConnection(MockTM tm, String connId, String name, String pdkId, String pdkHash, String hubKey) {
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
        cfg.put("hubKey", hubKey);
        doc.put("config", cfg);
        tm.upsert(ConnectorConstant.CONNECTION_COLLECTION, doc);
    }

    public static byte[] eoPdkJarBytes() {
        if (cachedEoJar == null) {
            synchronized (Stage6DEoSupport.class) {
                if (cachedEoJar == null) {
                    cachedEoJar = TestJarBuilder.create()
                            .manifestAttribute("Implementation-Vendor", "io.tapdata")
                            .manifestAttribute("Implementation-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Build-Time", "2026-12-30T00:00:00+0800")
                            .manifestAttribute("Git-Build-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("PDK-API-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Commit-Id", "0000000")
                            .addClassWithInnerClasses(Stage6DEoPdkConnector.class)
                            .addSpecJson("spec_stage6d_eo.json", EO_SPEC_JSON)
                            .addTextEntry("git.properties",
                                    "git.build.version=1.0-SNAPSHOT\ngit.commit.id=0000000000000000000000000000000000000000\ngit.commit.id.abbrev=0000000\ngit.branch=it\n")
                            .buildBytes();
                }
            }
        }
        return cachedEoJar;
    }

    public static byte[] eoMqPdkJarBytes() {
        if (cachedEoMqJar == null) {
            synchronized (Stage6DEoSupport.class) {
                if (cachedEoMqJar == null) {
                    cachedEoMqJar = TestJarBuilder.create()
                            .manifestAttribute("Implementation-Vendor", "io.tapdata")
                            .manifestAttribute("Implementation-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Build-Time", "2026-12-30T00:00:00+0800")
                            .manifestAttribute("Git-Build-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("PDK-API-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Commit-Id", "0000000")
                            .addClassWithInnerClasses(Stage6DEoMqPdkConnector.class)
                            .addSpecJson("spec_stage6d_eo_mq.json", EO_MQ_SPEC_JSON)
                            .addTextEntry("git.properties",
                                    "git.build.version=1.0-SNAPSHOT\ngit.commit.id=0000000000000000000000000000000000000000\ngit.commit.id.abbrev=0000000\ngit.branch=it\n")
                            .buildBytes();
                }
            }
        }
        return cachedEoMqJar;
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

    private static void registerHubEntry(String key, Map<String, Object> state) {
        synchronized (Stage6DEoSupport.class) {
            if (ownedHubMap == null) {
                previousHubProperty = System.getProperties().get(EO_HUB_PROP);
                ownedHubMap = new ConcurrentHashMap<>();
                System.getProperties().put(EO_HUB_PROP, ownedHubMap);
                hubPropertyOwned = true;
            }
            ownedHubMap.put(key, state);
        }
    }

    private static void unregisterHubEntry(String key) {
        synchronized (Stage6DEoSupport.class) {
            if (ownedHubMap == null) {
                return;
            }
            ownedHubMap.remove(key);
            if (ownedHubMap.isEmpty() && hubPropertyOwned) {
                if (System.getProperties().get(EO_HUB_PROP) == ownedHubMap) {
                    if (previousHubProperty != null) {
                        System.getProperties().put(EO_HUB_PROP, previousHubProperty);
                    } else {
                        System.getProperties().remove(EO_HUB_PROP);
                    }
                }
                ownedHubMap = null;
                previousHubProperty = null;
                hubPropertyOwned = false;
            }
        }
    }

    public static final class EoEndpoint implements AutoCloseable {
        private final String hubKey;
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final Map<String, Object> state = new ConcurrentHashMap<>();
        private final AtomicInteger txBegins = new AtomicInteger(0);
        private final AtomicInteger txCommits = new AtomicInteger(0);
        private final AtomicInteger txRollbacks = new AtomicInteger(0);
        private final List<String> createdTables = new CopyOnWriteArrayList<>();
        private final List<String> createdIndexes = new CopyOnWriteArrayList<>();
        private final List<Map<String, Object>> ttlEvents = new CopyOnWriteArrayList<>();
        private final List<Map<String, Object>> queries = new CopyOnWriteArrayList<>();
        private final List<Map<String, Object>> writes = new CopyOnWriteArrayList<>();
        private final List<Map<String, Object>> cacheRows = new CopyOnWriteArrayList<>();
        private final List<Map<String, Object>> batchReadCalls = new CopyOnWriteArrayList<>();
        private final List<Map<String, Object>> batchReadRows = new CopyOnWriteArrayList<>();

        private EoEndpoint(String hubKey) {
            this.hubKey = hubKey;
            state.put("txBegins", txBegins);
            state.put("txCommits", txCommits);
            state.put("txRollbacks", txRollbacks);
            state.put("createdTables", createdTables);
            state.put("createdIndexes", createdIndexes);
            state.put("ttlEvents", ttlEvents);
            state.put("queries", queries);
            state.put("writes", writes);
            state.put("cacheRows", cacheRows);
            state.put("batchReadCalls", batchReadCalls);
            state.put("batchReadRows", batchReadRows);
        }

        public static EoEndpoint create(String prefix) {
            String key = prefix + "_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
            EoEndpoint ep = new EoEndpoint(key);
            registerHubEntry(key, ep.state);
            return ep;
        }

        public String hubKey() { return hubKey; }
        public int txBegins() { return txBegins.get(); }
        public int txCommits() { return txCommits.get(); }
        public int txRollbacks() { return txRollbacks.get(); }
        public List<String> createdTables() { return new ArrayList<>(createdTables); }
        public List<String> createdIndexes() { return new ArrayList<>(createdIndexes); }
        public List<Map<String, Object>> ttlEvents() { return new ArrayList<>(ttlEvents); }
        public List<Map<String, Object>> queries() { return new ArrayList<>(queries); }
        public List<Map<String, Object>> writes() { return new ArrayList<>(writes); }
        public List<Map<String, Object>> batchReadCalls() { return new ArrayList<>(batchReadCalls); }

        public EoEndpoint addCacheRow(Map<String, Object> row) {
            cacheRows.add(new LinkedHashMap<>(row));
            return this;
        }

        public EoEndpoint addBatchReadRow(Map<String, Object> row) {
            batchReadRows.add(new LinkedHashMap<>(row));
            return this;
        }

        public EoEndpoint setBatchReadSupplier(java.util.function.Function<String, List<Map<String, Object>>> supplier) {
            state.put("batchReadSupplier", supplier);
            return this;
        }

        public EoEndpoint setWriteConsumer(java.util.function.BiConsumer<String, Map<String, Object>> consumer) {
            state.put("writeConsumer", consumer);
            return this;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                unregisterHubEntry(hubKey);
            }
        }
    }

    public static DatabaseNode databaseNode(String id, String connId, List<String> tables) {
        DatabaseNode node = new DatabaseNode();
        node.setId(id);
        node.setName(id);
        node.setConnectionId(connId);
        if (tables != null) {
            node.setTableNames(new ArrayList<>(tables));
        }
        return node;
    }

    public static TableNode tableNode(String id, String connId, String tableName) {
        TableNode node = new TableNode();
        node.setId(id);
        node.setName(id);
        node.setConnectionId(connId);
        node.setTableName(tableName);
        return node;
    }

    @SuppressWarnings("unchecked")
    public static io.tapdata.pdk.core.api.ConnectorNode findRunningConnectorNode(
            java.util.function.Predicate<io.tapdata.pdk.core.api.ConnectorNode> predicate) {
        Object rawMap = org.springframework.test.util.ReflectionTestUtils.getField(
                io.tapdata.node.pdk.ConnectorNodeService.getInstance(), "connectorNodeMap");
        if (rawMap instanceof Map<?, ?> map) {
            for (Object holder : map.values()) {
                if (holder != null) {
                    io.tapdata.pdk.core.api.ConnectorNode cn =
                            org.springframework.test.util.ReflectionTestUtils.invokeMethod(holder, "getConnectorNode");
                    if (cn != null && predicate.test(cn)) {
                        return cn;
                    }
                }
            }
        }
        return null;
    }

    public static String collectTaskDiagnostics(MockTM tm, String taskId) {
        StringBuilder sb = new StringBuilder();
        if (tm != null && StringUtils.isNotBlank(taskId)) {
            sb.append(tm.getErrorEvents(taskId)).append('\n');
            sb.append(tm.getMonitoringLogs(taskId)).append('\n');
            Map<String, Object> taskDoc = tm.findById(EngineRuntime.TASK_COLLECTION, taskId);
            if (taskDoc != null) {
                sb.append(taskDoc.get("errorEvents")).append('\n');
                sb.append(taskDoc.get("message")).append('\n');
            }
        }
        return sb.toString();
    }

    public static boolean taskLogsContainAny(MockTM tm, String taskId, String... substrings) {
        String all = collectTaskDiagnostics(tm, taskId).toLowerCase();
        for (String sub : substrings) {
            if (sub != null && all.contains(sub.toLowerCase())) {
                return true;
            }
        }
        return false;
    }

    public static TaskDto stampTaskForMetrics(TaskDto task) {
        if (task == null) {
            return null;
        }
        if (StringUtils.isBlank(task.getTaskRecordId())) {
            task.setTaskRecordId(new org.bson.types.ObjectId().toHexString());
        }
        if (task.getStartTime() == null) {
            task.setStartTime(new java.util.Date());
        }
        return task;
    }

    public static Map<String, Object> stampTaskDocForMetrics(Map<String, Object> doc) {
        if (doc == null) {
            return null;
        }
        if (doc.get("taskRecordId") == null || StringUtils.isBlank(String.valueOf(doc.get("taskRecordId")))) {
            doc.put("taskRecordId", new org.bson.types.ObjectId().toHexString());
        }
        if (doc.get("startTime") == null) {
            doc.put("startTime", new java.util.Date());
        }
        return doc;
    }

    public static io.tapdata.pdk.core.api.ConnectorNode buildRealMongoConnectorNode(
            EngineFeatureHarness harness,
            String taskId,
            String assocId,
            TaskFixture.ConnSpec mongoSpec,
            com.tapdata.tm.commons.dag.Node<?> node,
            io.tapdata.schema.TapTableMap<String, io.tapdata.entity.schema.TapTable> tableMap) throws Exception {
        com.tapdata.mongo.ClientMongoOperator operator = harness.runtime().getBean(com.tapdata.mongo.ClientMongoOperator.class);
        com.tapdata.entity.DatabaseTypeEnum.DatabaseType dbType =
                com.tapdata.constant.ConnectionUtil.getDatabaseType(operator, mongoSpec.pdkHash);
        if (dbType == null) {
            throw new IllegalStateException("未在 MockTM 注册 mongodb DatabaseType: " + mongoSpec.pdkHash);
        }
        io.tapdata.flow.engine.V2.util.PdkUtil.downloadPdkFileIfNeed(
                (com.tapdata.mongo.HttpClientMongoOperator) operator,
                dbType.getPdkHash(), dbType.getJarFile(), dbType.getJarRid());
        io.tapdata.flow.engine.V2.entity.PdkStateMap stateMap = new io.tapdata.flow.engine.V2.entity.PdkStateMap(
                io.tapdata.flow.engine.V2.task.impl.HazelcastTaskService.getHazelcastInstance(), node);
        io.tapdata.pdk.core.api.ConnectorNode connectorNode = io.tapdata.pdk.core.api.PDKIntegration.createConnectorBuilder()
                .withDagId(taskId)
                .withAssociateId(assocId)
                .withConnectionConfig(io.tapdata.entity.utils.DataMap.create(new LinkedHashMap<>(mongoSpec.config)))
                .withGroup(dbType.getGroup())
                .withVersion(dbType.getVersion())
                .withPdkId(dbType.getPdkId())
                .withTableMap(new io.tapdata.schema.PdkTableMap(tableMap))
                .withStateMap(stateMap)
                .withGlobalStateMap(io.tapdata.flow.engine.V2.entity.PdkStateMap.globalStateMap(
                        io.tapdata.flow.engine.V2.task.impl.HazelcastTaskService.getHazelcastInstance()))
                .withLog(new io.tapdata.entity.logger.TapLog())
                .build();
        try {
            connectorNode.connectorInit();
        } catch (Throwable t) {
            io.tapdata.pdk.core.api.PDKIntegration.releaseAssociateId(assocId);
            if (t instanceof Exception ex) {
                throw ex;
            }
            if (t instanceof Error err) {
                throw err;
            }
            throw new RuntimeException(t);
        }
        return connectorNode;
    }

    public static java.lang.reflect.Field findFieldInHierarchy(Class<?> cls, String fieldName) throws NoSuchFieldException {
        Class<?> cur = cls;
        while (cur != null && cur != Object.class) {
            try {
                java.lang.reflect.Field f = cur.getDeclaredField(fieldName);
                f.setAccessible(true);
                return f;
            } catch (NoSuchFieldException ignored) {
                cur = cur.getSuperclass();
            }
        }
        throw new NoSuchFieldException(fieldName + " not found in hierarchy of " + cls.getName());
    }
}
