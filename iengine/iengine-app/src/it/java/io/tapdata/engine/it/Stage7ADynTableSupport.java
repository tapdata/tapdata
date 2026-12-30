package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.vo.SyncObjects;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.Stage7ADynTableNoGetPdkConnector;
import io.tapdata.engine.it.fakepdk.Stage7ADynTablePdkConnector;
import io.tapdata.engine.it.mock.MockTM;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.flow.engine.V2.entity.PdkStateMap;
import io.tapdata.flow.engine.V2.monitor.MonitorManager;
import io.tapdata.flow.engine.V2.monitor.impl.TableMonitor;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.StopTaskOnErrorLog;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskService;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.schema.PdkTableMap;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.util.TestJarBuilder;
import org.apache.commons.lang3.StringUtils;
import org.bson.types.ObjectId;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Wave 1 Stage 7A（Engine 动态加减表，ENG-04.1~5）专属支撑类（零冲突于并行 Stage 7B 与共享底座）。
 */
public final class Stage7ADynTableSupport {

    public static final String DYN_PDK_ID = "stage7adyn";
    public static final String DYN_PDK_HASH = "stage7adyn-pdk-hash";
    public static final String DYN_JAR_NAME = DYN_PDK_ID + "-connector-1.0-SNAPSHOT.jar";

    public static final String DYN_NOGET_PDK_ID = "stage7anoget";
    public static final String DYN_NOGET_PDK_HASH = "stage7anoget-pdk-hash";
    public static final String DYN_NOGET_JAR_NAME = DYN_NOGET_PDK_ID + "-connector-1.0-SNAPSHOT.jar";

    public static final String HUB_PROP = Stage7ADynTablePdkConnector.HUB_PROP;
    public static final Pattern MD5_HEX_32 = Pattern.compile("^[0-9a-f]{32}$");
    private static final Pattern PG_SLOT_NAME_PATTERN = Pattern.compile("slotName:([A-Za-z0-9_]+)");

    private static volatile byte[] cachedDynJar;
    private static volatile byte[] cachedNoGetJar;
    private static Object previousHubProperty;
    private static boolean hubPropertyOwned;
    private static ConcurrentHashMap<String, Map<String, Object>> ownedHubMap;

    private static final String DYN_SPEC_JSON = """
            {
              "properties": {
                "name": "Stage7ADynPDK",
                "realName": "Stage7ADynPDK",
                "id": "stage7adyn",
                "tags": ["schema-free", "Database"]
              },
              "configOptions": {
                "capabilities": [
                  {"id": "dynamic_schema"},
                  {"id": "ddl_create_table_event"},
                  {"id": "ddl_drop_table_event"}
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

    private static final String DYN_NOGET_SPEC_JSON = """
            {
              "properties": {
                "name": "Stage7ADynNoGetPDK",
                "realName": "Stage7ADynNoGetPDK",
                "id": "stage7anoget",
                "tags": ["schema-free", "Database"]
              },
              "configOptions": {
                "capabilities": [],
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

    private Stage7ADynTableSupport() {
    }

    @FunctionalInterface
    public interface ThrowingRunnable {
        void run() throws Exception;
    }

    /** 严格 LIFO 清理作用域：全部动作逐项执行、异常 {@code addSuppressed} 聚合传播。 */
    public static final class CleanupScope implements AutoCloseable {
        private final List<ThrowingRunnable> actions = new ArrayList<>();

        public void register(ThrowingRunnable action) {
            if (action != null) {
                actions.add(action);
            }
        }

        public void closeAll(Throwable primary) throws Exception {
            Throwable first = primary;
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
            if (first != null && primary == null) {
                if (first instanceof Exception ex) {
                    throw ex;
                }
                if (first instanceof Error err) {
                    throw err;
                }
                throw new RuntimeException(first);
            }
        }

        @Override
        public void close() throws Exception {
            closeAll(null);
        }
    }

    public static TaskDto stampTaskForMetrics(TaskDto task) {
        if (task == null) {
            return null;
        }
        if (StringUtils.isBlank(task.getTaskRecordId())) {
            task.setTaskRecordId(new ObjectId().toHexString());
        }
        if (task.getStartTime() == null) {
            task.setStartTime(new Date());
        }
        return task;
    }

    public static Map<String, Object> stampTaskDocForMetrics(Map<String, Object> doc) {
        if (doc == null) {
            return null;
        }
        if (doc.get("taskRecordId") == null || StringUtils.isBlank(String.valueOf(doc.get("taskRecordId")))) {
            doc.put("taskRecordId", new ObjectId().toHexString());
        }
        if (doc.get("startTime") == null) {
            doc.put("startTime", new Date());
        }
        return doc;
    }

    public static String isolateSourceNodeId(TaskDto task, String sourceNodeId) {
        String effective = StringUtils.isNotBlank(sourceNodeId) ? sourceNodeId : TaskDtoBuilder.SOURCE_NODE_ID;
        if (!TaskDtoBuilder.SOURCE_NODE_ID.equals(effective)) {
            Node<?> src = TaskDtoBuilder.findNode(task, TaskDtoBuilder.SOURCE_NODE_ID);
            src.setId(effective);
            for (Edge e : task.getDag().getEdges()) {
                if (TaskDtoBuilder.SOURCE_NODE_ID.equals(e.getSource())) {
                    e.setSource(effective);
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

    public static void configureTargetTableNameRelation(TaskDto task, Map<String, String> relation) {
        DatabaseNode tgtDb = (DatabaseNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        SyncObjects syncObjects = new SyncObjects();
        syncObjects.setType("table");
        syncObjects.setTableNameRelation(new LinkedHashMap<>(relation));
        tgtDb.setSyncObjects(List.of(syncObjects));
    }

    public static void patchConnectionTableFilters(MockTM tm, String connId, String includeFilter, String excludeFilter) {
        Map<String, Object> doc = tm.findById(ConnectorConstant.CONNECTION_COLLECTION, connId);
        if (doc == null) {
            throw new IllegalStateException("未找到连接文档: " + connId);
        }
        Map<String, Object> copy = new LinkedHashMap<>(doc);
        if (includeFilter != null) {
            copy.put("table_filter", includeFilter);
        } else {
            copy.remove("table_filter");
        }
        if (excludeFilter != null) {
            copy.put("openTableExcludeFilter", Boolean.TRUE);
            copy.put("tableExcludeFilter", excludeFilter);
        } else {
            copy.put("openTableExcludeFilter", Boolean.FALSE);
            copy.remove("tableExcludeFilter");
        }
        tm.upsert(ConnectorConstant.CONNECTION_COLLECTION, copy);
    }

    public static List<Field> pgIntPkFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 2);
        return Arrays.asList(id, name);
    }

    public static List<Field> pgNoPkFields() {
        return Arrays.asList(
                TaskFixture.field("code", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 1),
                TaskFixture.field("val", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 2)
        );
    }

    public static List<Field> mongoIntPkFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":256}", false, 2);
        return Arrays.asList(id, name);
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

    public static void executePgSql(String url, String user, String pwd, String sql) throws SQLException {
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             Statement s = c.createStatement()) {
            s.execute(sql);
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

    public static Set<String> listPgIndexNames(String url, String user, String pwd, String table) throws SQLException {
        Set<String> names = new LinkedHashSet<>();
        String sql = "SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() AND tablename = ?";
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    names.add(rs.getString(1));
                }
            }
        }
        return names;
    }

    public static Set<String> listPgForeignKeyNames(String url, String user, String pwd, String table) throws SQLException {
        Set<String> names = new LinkedHashSet<>();
        String sql = "SELECT con.conname FROM pg_constraint con "
                + "JOIN pg_class rel ON rel.oid = con.conrelid "
                + "JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace "
                + "WHERE nsp.nspname = current_schema() AND rel.relname = ? AND con.contype = 'f'";
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    names.add(rs.getString(1));
                }
            }
        }
        return names;
    }

    public static void dropPgTablesStrict(DirectDbVerifiers.DirectJdbcVerifier jdbc, Collection<String> tables) throws SQLException {
        if (jdbc == null || tables == null || tables.isEmpty()) {
            return;
        }
        dropPgTablesStrict(jdbc, tables.toArray(new String[0]));
    }

    public static void dropPgTablesStrict(DirectDbVerifiers.DirectJdbcVerifier jdbc, String... tables) throws SQLException {
        if (jdbc == null || tables == null) {
            return;
        }
        SQLException first = null;
        for (String table : tables) {
            if (StringUtils.isBlank(table)) {
                continue;
            }
            try {
                jdbc.execute("DROP TABLE IF EXISTS \"" + table + "\" CASCADE");
            } catch (SQLException e) {
                if (!"42P01".equals(e.getSQLState()) && !"42704".equals(e.getSQLState())) {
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

    public static void dropPgViewStrict(String url, String user, String pwd, String viewName, boolean materialized) throws SQLException {
        String sql = (materialized ? "DROP MATERIALIZED VIEW IF EXISTS \"" : "DROP VIEW IF EXISTS \"") + viewName + "\" CASCADE";
        try {
            executePgSql(url, user, pwd, sql);
        } catch (SQLException e) {
            if (!"42P01".equals(e.getSQLState()) && !"42704".equals(e.getSQLState())) {
                throw e;
            }
        }
    }

    public static void dropMongoCollectionsStrict(DirectDbVerifiers.DirectMongoVerifier mongo, String... collections) {
        if (mongo == null || collections == null) {
            return;
        }
        Throwable first = null;
        for (String c : collections) {
            if (StringUtils.isBlank(c)) {
                continue;
            }
            try {
                mongo.dropCollection(c);
            } catch (Throwable t) {
                if (first == null) {
                    first = t;
                } else {
                    first.addSuppressed(t);
                }
            }
        }
        if (first != null) {
            if (first instanceof RuntimeException re) {
                throw re;
            }
            throw new RuntimeException(first);
        }
    }

    public static Set<String> extractPgSlotsForTask(MockTM mockTM, String taskId) {
        Set<String> slots = new LinkedHashSet<>();
        if (mockTM == null || StringUtils.isBlank(taskId)) {
            return slots;
        }
        for (Map<String, Object> log : mockTM.getMonitoringLogs(taskId)) {
            String text = String.valueOf(log);
            Matcher m = PG_SLOT_NAME_PATTERN.matcher(text);
            while (m.find()) {
                slots.add(m.group(1));
            }
        }
        return slots;
    }

    public static String awaitPgSlotForTask(MockTM mockTM, String taskId, String url, String user, String pwd, Duration timeout) {
        AtomicReference<String> found = new AtomicReference<>();
        ItAwait.awaitUntil(timeout, Duration.ofMillis(250), () -> {
            for (String candidate : extractPgSlotsForTask(mockTM, taskId)) {
                try {
                    if (pgSlotExists(url, user, pwd, candidate)) {
                        found.set(candidate);
                        return true;
                    }
                } catch (SQLException e) {
                    return false;
                }
            }
            return false;
        }, "等待任务 " + taskId + " 创建 PG 逻辑复制槽");
        return found.get();
    }

    public static boolean pgSlotExists(String url, String user, String pwd, String slotName) throws SQLException {
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             PreparedStatement ps = c.prepareStatement("SELECT 1 FROM pg_replication_slots WHERE slot_name = ?")) {
            ps.setString(1, slotName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    public static boolean pgSlotActive(String url, String user, String pwd, String slotName) throws SQLException {
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             PreparedStatement ps = c.prepareStatement("SELECT active FROM pg_replication_slots WHERE slot_name = ?")) {
            ps.setString(1, slotName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    public static void cleanupPgSlotsForTaskStrict(
            DirectDbVerifiers.DirectJdbcVerifier sourceJdbc,
            MockTM mockTM,
            String taskId,
            String url,
            String user,
            String pwd,
            String... extraSlotNames) throws Exception {
        Set<String> slotNames = new LinkedHashSet<>();
        if (extraSlotNames != null) {
            for (String s : extraSlotNames) {
                if (StringUtils.isNotBlank(s)) {
                    slotNames.add(s.trim());
                }
            }
        }
        slotNames.addAll(extractPgSlotsForTask(mockTM, taskId));
        if (slotNames.isEmpty()) {
            return;
        }
        if (sourceJdbc != null) {
            EngineFeatureHarness.cleanupPgReplicationSlotsForTask(
                    sourceJdbc, mockTM, taskId, slotNames.toArray(new String[0]));
        }
        Throwable first = null;
        for (String slotName : slotNames) {
            try {
                if (!pgSlotExists(url, user, pwd, slotName)) {
                    continue;
                }
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200), () -> {
                    try {
                        return !pgSlotExists(url, user, pwd, slotName) || !pgSlotActive(url, user, pwd, slotName);
                    } catch (SQLException e) {
                        return false;
                    }
                }, "等待 PG 复制槽释放为非活跃: " + slotName);
                try (Connection c = DriverManager.getConnection(url, user, pwd);
                     PreparedStatement ps = c.prepareStatement("SELECT pg_drop_replication_slot(?)")) {
                    ps.setString(1, slotName);
                    ps.execute();
                } catch (SQLException e) {
                    if (!"42704".equals(e.getSQLState())) {
                        throw e;
                    }
                }
            } catch (Throwable t) {
                if (first == null) {
                    first = t;
                } else {
                    first.addSuppressed(t);
                }
            }
        }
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

    public static ConnectorNode findConnectorNode(String taskId, String nodeId) {
        Object rawMap = ReflectionTestUtils.getField(ConnectorNodeService.getInstance(), "connectorNodeMap");
        if (rawMap instanceof Map<?, ?> map) {
            for (Object holder : map.values()) {
                if (holder == null) {
                    continue;
                }
                ConnectorNode cn = ReflectionTestUtils.invokeMethod(holder, "getConnectorNode");
                if (cn != null
                        && cn.getConnectorContext() != null
                        && cn.getConnectorContext().getConfigContext() != null) {
                    String assoc = cn.getAssociateId();
                    if (assoc != null && assoc.contains(taskId) && assoc.contains(nodeId)) {
                        return cn;
                    }
                }
            }
        }
        // Fallback: match by task dagId on TapNodeInfo / connectorNodeMap entries via TaskNodeInspector
        for (String assoc : TaskNodeInspector.listAssociateIds(taskId)) {
            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(assoc);
            if (cn != null && cn.getConnectorContext() != null
                    && cn.getConnectorContext().getLog() instanceof StopTaskOnErrorLog stopLog) {
                Object baseNode = ReflectionTestUtils.getField(stopLog, "hazelcastBaseNode");
                if (baseNode instanceof HazelcastSourcePdkBaseNode src
                        && src.getNode() != null
                        && nodeId.equals(src.getNode().getId())) {
                    return cn;
                }
            }
        }
        return null;
    }

    public static HazelcastSourcePdkDataNode awaitSourceNode(String taskId, String sourceNodeId, Duration timeout) {
        return ItAwait.awaitValue(timeout, Duration.ofMillis(100), () -> {
            ConnectorNode cn = findConnectorNode(taskId, sourceNodeId);
            if (cn == null || cn.getConnectorContext() == null) {
                return null;
            }
            if (cn.getConnectorContext().getLog() instanceof StopTaskOnErrorLog stopLog) {
                Object baseNode = ReflectionTestUtils.getField(stopLog, "hazelcastBaseNode");
                if (baseNode instanceof HazelcastSourcePdkDataNode src) {
                    return src;
                }
            }
            return null;
        }, n -> n != null, "未能获取运行中的 HazelcastSourcePdkDataNode: taskId=" + taskId + ", nodeId=" + sourceNodeId);
    }

    public static TableMonitor getTableMonitor(HazelcastSourcePdkBaseNode sourceNode) {
        MonitorManager monitorManager = (MonitorManager) ReflectionTestUtils.getField(sourceNode, "monitorManager");
        if (monitorManager == null) {
            return null;
        }
        Object monitor = monitorManager.getMonitorByType(MonitorManager.MonitorType.TABLE_MONITOR);
        return monitor instanceof TableMonitor tm ? tm : null;
    }

    public static void triggerMonitorScanOnly(TableMonitor monitor, ConnectorNode connectorNode) throws Exception {
        Method monitorMethod = TableMonitor.class.getDeclaredMethod("monitor", ConnectorNode.class);
        monitorMethod.setAccessible(true);
        monitorMethod.invoke(monitor, connectorNode);
    }

    public static void triggerHandleTableMonitorResult(HazelcastSourcePdkBaseNode sourceNode) throws Exception {
        Method handleResult = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("handleTableMonitorResult");
        handleResult.setAccessible(true);
        handleResult.invoke(sourceNode);
    }

    public static void triggerDynamicTableScanOnce(HazelcastSourcePdkBaseNode sourceNode) throws Exception {
        TableMonitor monitor = getTableMonitor(sourceNode);
        if (monitor == null) {
            throw new IllegalStateException("动态表任务未注册 TableMonitor");
        }
        triggerMonitorScanOnly(monitor, sourceNode.getConnectorNode());
        triggerHandleTableMonitorResult(sourceNode);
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

    public static void awaitMilestoneStatus(MockTM tm, String taskId, String stage, String expectedStatus, Duration timeout) {
        ItAwait.awaitUntil(timeout, Duration.ofMillis(200), () -> {
            Map<String, Object> ms = tm.getLatestMilestone(taskId);
            if (ms == null) {
                return false;
            }
            Object entry = ms.get(stage);
            return entry instanceof Map<?, ?> m && expectedStatus.equals(String.valueOf(m.get("status")));
        }, "任务 " + taskId + " 里程碑 " + stage + " 应达到 " + expectedStatus);
    }

    public static String extractAssociateId(HazelcastSourcePdkBaseNode sourceNode) {
        return String.valueOf(ReflectionTestUtils.getField(sourceNode, "associateId"));
    }

    public static void registerSyntheticPdks(MockTM tm) {
        tm.registerSyntheticJar(DYN_JAR_NAME, dynJarBytes());
        tm.registerSyntheticJar(DYN_NOGET_JAR_NAME, noGetJarBytes());
        registerDatabaseTypeDoc(tm, DYN_PDK_ID, DYN_PDK_HASH, DYN_JAR_NAME,
                List.of("dynamic_schema", "ddl_create_table_event", "ddl_drop_table_event"));
        registerDatabaseTypeDoc(tm, DYN_NOGET_PDK_ID, DYN_NOGET_PDK_HASH, DYN_NOGET_JAR_NAME,
                List.of());
    }

    public static TaskFixture.ConnSpec dynConnSpec(String connId, String name, String hubKey) {
        Map<String, Object> cfg = new LinkedHashMap<>();
        cfg.put("hubKey", hubKey);
        return new TaskFixture.ConnSpec()
                .id(connId)
                .name(name)
                .connectionType("source_target")
                .databaseType(DYN_PDK_ID)
                .pdkHash(DYN_PDK_HASH)
                .pdkType("pdk")
                .config(cfg);
    }

    public static TaskFixture.ConnSpec noGetConnSpec(String connId, String name, String hubKey) {
        Map<String, Object> cfg = new LinkedHashMap<>();
        cfg.put("hubKey", hubKey);
        return new TaskFixture.ConnSpec()
                .id(connId)
                .name(name)
                .connectionType("source_target")
                .databaseType(DYN_NOGET_PDK_ID)
                .pdkHash(DYN_NOGET_PDK_HASH)
                .pdkType("pdk")
                .config(cfg);
    }

    public static void registerConnectionDoc(MockTM tm, TaskFixture.ConnSpec spec) {
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("_id", spec.id);
        doc.put("id", spec.id);
        doc.put("name", spec.name);
        doc.put("connection_type", spec.connectionType);
        doc.put("database_type", spec.databaseType);
        doc.put("pdkHash", spec.pdkHash);
        doc.put("pdkType", spec.pdkType);
        doc.put("status", "ready");
        doc.put("config", new LinkedHashMap<>(spec.config));
        tm.upsert(ConnectorConstant.CONNECTION_COLLECTION, doc);
    }

    public static ConnectorNode buildDynConnectorNode(
            EngineFeatureHarness harness,
            String taskId,
            String assocId,
            String pdkId,
            String pdkHash,
            String jarFile,
            String hubKey,
            Node<?> node,
            TapTableMap<String, TapTable> tableMap) {
        com.tapdata.mongo.HttpClientMongoOperator operator =
                harness.runtime().getBean(com.tapdata.mongo.HttpClientMongoOperator.class);
        PdkUtil.downloadPdkFileIfNeed(operator, pdkHash, jarFile, pdkHash + "-rid");
        PdkStateMap stateMap = new PdkStateMap(HazelcastTaskService.getHazelcastInstance(), node);
        ConnectorNode connectorNode = PDKIntegration.createConnectorBuilder()
                .withDagId(taskId)
                .withAssociateId(assocId)
                .withConnectionConfig(DataMap.create().kv("hubKey", hubKey))
                .withGroup("io.tapdata")
                .withVersion("1.0-SNAPSHOT")
                .withPdkId(pdkId)
                .withTableMap(new PdkTableMap(tableMap))
                .withStateMap(stateMap)
                .withGlobalStateMap(PdkStateMap.globalStateMap(HazelcastTaskService.getHazelcastInstance()))
                .withLog(new io.tapdata.entity.logger.TapLog())
                .build();
        try {
            connectorNode.connectorInit();
        } catch (Throwable t) {
            PDKIntegration.releaseAssociateId(assocId);
            if (t instanceof RuntimeException re) {
                throw re;
            }
            throw new RuntimeException(t);
        }
        return connectorNode;
    }

    public static TapTable simpleTapTable(String tableName, boolean withPk, boolean withUniqueIndex, String metaType) {
        TapTable t = new TapTable(tableName);
        if (metaType != null) {
            t.setType(metaType);
        }
        TapField id = new TapField("id", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L)).maxValue(BigDecimal.valueOf(2147483647L)))
                .nullable(!withPk);
        if (withPk) {
            id.setPrimaryKey(true);
            id.setPrimaryKeyPos(1);
        }
        TapField name = new TapField("name", "STRING").tapType(new TapString().bytes(65535L)).nullable(true);
        t.add(id);
        t.add(name);
        if (withUniqueIndex) {
            TapIndex idx = new TapIndex();
            idx.setName("uk_" + tableName + "_name");
            idx.setUnique(true);
            idx.setPrimary(false);
            TapIndexField f = new TapIndexField();
            f.setName("name");
            f.setFieldAsc(true);
            idx.setIndexFields(List.of(f));
            t.setIndexList(List.of(idx));
        }
        return t;
    }

    public static byte[] dynJarBytes() {
        if (cachedDynJar == null) {
            synchronized (Stage7ADynTableSupport.class) {
                if (cachedDynJar == null) {
                    cachedDynJar = TestJarBuilder.create()
                            .manifestAttribute("Implementation-Vendor", "io.tapdata")
                            .manifestAttribute("Implementation-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Build-Time", "2026-12-30T00:00:00+0800")
                            .manifestAttribute("Git-Build-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("PDK-API-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Commit-Id", "0000000")
                            .addClassWithInnerClasses(Stage7ADynTablePdkConnector.class)
                            .addSpecJson("spec_stage7a_dyn.json", DYN_SPEC_JSON)
                            .addTextEntry("git.properties",
                                    "git.build.version=1.0-SNAPSHOT\ngit.commit.id=0000000000000000000000000000000000000000\ngit.commit.id.abbrev=0000000\ngit.branch=it\n")
                            .buildBytes();
                }
            }
        }
        return cachedDynJar;
    }

    public static byte[] noGetJarBytes() {
        if (cachedNoGetJar == null) {
            synchronized (Stage7ADynTableSupport.class) {
                if (cachedNoGetJar == null) {
                    cachedNoGetJar = TestJarBuilder.create()
                            .manifestAttribute("Implementation-Vendor", "io.tapdata")
                            .manifestAttribute("Implementation-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Build-Time", "2026-12-30T00:00:00+0800")
                            .manifestAttribute("Git-Build-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("PDK-API-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Commit-Id", "0000000")
                            .addClassWithInnerClasses(Stage7ADynTableNoGetPdkConnector.class)
                            .addSpecJson("spec_stage7a_noget.json", DYN_NOGET_SPEC_JSON)
                            .addTextEntry("git.properties",
                                    "git.build.version=1.0-SNAPSHOT\ngit.commit.id=0000000000000000000000000000000000000000\ngit.commit.id.abbrev=0000000\ngit.branch=it\n")
                            .buildBytes();
                }
            }
        }
        return cachedNoGetJar;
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
        synchronized (Stage7ADynTableSupport.class) {
            if (ownedHubMap == null) {
                previousHubProperty = System.getProperties().get(HUB_PROP);
                ownedHubMap = new ConcurrentHashMap<>();
                System.getProperties().put(HUB_PROP, ownedHubMap);
                hubPropertyOwned = true;
            }
            ownedHubMap.put(key, state);
        }
    }

    private static void unregisterHubEntry(String key) {
        synchronized (Stage7ADynTableSupport.class) {
            if (ownedHubMap == null) {
                return;
            }
            ownedHubMap.remove(key);
            if (ownedHubMap.isEmpty() && hubPropertyOwned) {
                if (System.getProperties().get(HUB_PROP) == ownedHubMap) {
                    if (previousHubProperty != null) {
                        System.getProperties().put(HUB_PROP, previousHubProperty);
                    } else {
                        System.getProperties().remove(HUB_PROP);
                    }
                }
                ownedHubMap = null;
                previousHubProperty = null;
                hubPropertyOwned = false;
            }
        }
    }

    /** 隔离的 Stage 7A Fake-PDK 端点句柄。 */
    public static final class DynEndpoint implements AutoCloseable {
        private final String hubKey;
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final Map<String, Object> state = new ConcurrentHashMap<>();
        private final Map<String, TapTable> tables = new ConcurrentHashMap<>();
        private final List<String> tableNames = new CopyOnWriteArrayList<>();
        private final Map<String, List<Map<String, Object>>> batchRows = new ConcurrentHashMap<>();
        private final List<List<String>> discoverBatches = new CopyOnWriteArrayList<>();
        private final List<Map<String, Object>> written = new CopyOnWriteArrayList<>();
        private final List<String> createdTables = new CopyOnWriteArrayList<>();
        private final List<String> lastStreamReadTables = new CopyOnWriteArrayList<>();
        private final AtomicInteger getTableNamesCalls = new AtomicInteger(0);
        private final AtomicInteger streamReadCalls = new AtomicInteger(0);
        private final AtomicReference<Throwable> getTableNamesErrorOnce = new AtomicReference<>();
        private final AtomicReference<Throwable> getTableNamesErrorPersistent = new AtomicReference<>();
        private final AtomicReference<Runnable> getTableNamesHookOnce = new AtomicReference<>();
        private final Object streamSignal = new Object();

        private DynEndpoint(String hubKey) {
            this.hubKey = hubKey;
            state.put("tables", tables);
            state.put("tableNames", tableNames);
            state.put("batchRows", batchRows);
            state.put("discoverBatches", discoverBatches);
            state.put("written", written);
            state.put("createdTables", createdTables);
            state.put("lastStreamReadTables", lastStreamReadTables);
            state.put("getTableNamesCalls", getTableNamesCalls);
            state.put("streamReadCalls", streamReadCalls);
            state.put("getTableNamesErrorOnce", getTableNamesErrorOnce);
            state.put("getTableNamesErrorPersistent", getTableNamesErrorPersistent);
            state.put("getTableNamesHookOnce", getTableNamesHookOnce);
            state.put("streamSignal", streamSignal);
        }

        public static DynEndpoint create(String prefix) {
            String key = prefix + "_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
            DynEndpoint ep = new DynEndpoint(key);
            registerHubEntry(key, ep.state);
            return ep;
        }

        public String hubKey() {
            return hubKey;
        }

        public DynEndpoint putTable(TapTable table) {
            tables.put(table.getId(), table);
            if (!tableNames.contains(table.getId())) {
                tableNames.add(table.getId());
            }
            return this;
        }

        public DynEndpoint putTableNameOnly(String name) {
            if (!tableNames.contains(name)) {
                tableNames.add(name);
            }
            return this;
        }

        public DynEndpoint seedRow(String tableName, Map<String, Object> row) {
            batchRows.computeIfAbsent(tableName, k -> new CopyOnWriteArrayList<>()).add(new LinkedHashMap<>(row));
            return this;
        }

        public DynEndpoint injectGetTableNamesErrorOnce(Throwable error) {
            getTableNamesErrorOnce.set(error);
            return this;
        }

        public DynEndpoint injectGetTableNamesHookOnce(Runnable hook) {
            getTableNamesHookOnce.set(hook);
            return this;
        }

        public DynEndpoint setGetTableNamesErrorPersistent(Throwable error) {
            getTableNamesErrorPersistent.set(error);
            return this;
        }

        public int getTableNamesCalls() {
            return getTableNamesCalls.get();
        }

        public int streamReadCalls() {
            return streamReadCalls.get();
        }

        public List<List<String>> discoverBatches() {
            return new ArrayList<>(discoverBatches);
        }

        public List<String> createdTables() {
            return new ArrayList<>(createdTables);
        }

        public List<Map<String, Object>> written() {
            return new ArrayList<>(written);
        }

        public List<String> lastStreamReadTables() {
            return new ArrayList<>(lastStreamReadTables);
        }

        public void clearDiscoverBatches() {
            discoverBatches.clear();
        }

        public void close() {
            if (closed.compareAndSet(false, true)) {
                synchronized (streamSignal) {
                    streamSignal.notifyAll();
                }
                unregisterHubEntry(hubKey);
            }
        }
    }
}
