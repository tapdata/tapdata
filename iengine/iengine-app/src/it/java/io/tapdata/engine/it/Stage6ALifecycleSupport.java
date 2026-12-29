package io.tapdata.engine.it;

import com.tapdata.constant.ConfigurationCenter;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.mongo.HttpClientMongoOperator;
import com.tapdata.mongo.RestTemplateOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.Stage6ACleanerPdkConnector;
import io.tapdata.engine.it.fakepdk.Stage6ANoopPdkConnector;
import io.tapdata.engine.it.mock.MockTM;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.util.TestJarBuilder;
import io.tapdata.utils.AppType;
import org.apache.commons.lang3.StringUtils;
import org.springframework.test.util.ReflectionTestUtils;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Wave 1 Stage 6A 专属零冲突辅助支持类（不修改任何共享底座类）。
 */
public final class Stage6ALifecycleSupport {

    public static final String CLEANER_PDK_ID = "stage6acleaner";
    public static final String CLEANER_PDK_HASH = "stage6acleaner-pdk-hash";
    public static final String CLEANER_JAR_NAME = CLEANER_PDK_ID + "-connector-1.0-SNAPSHOT.jar";
    public static final String NOOP_CLEANER_PDK_ID = "stage6anoop";
    public static final String NOOP_CLEANER_PDK_HASH = "stage6anoop-pdk-hash";
    public static final String NOOP_CLEANER_JAR_NAME = NOOP_CLEANER_PDK_ID + "-connector-1.0-SNAPSHOT.jar";
    public static final String CLEANER_HUB_PROP = Stage6ACleanerPdkConnector.CLEANER_HUB_PROP;

    private static volatile byte[] cachedCleanerJar;
    private static volatile byte[] cachedNoopJar;

    private static final String CLEANER_SPEC_JSON = """
            {
              "properties": {
                "name": "Stage6ACleanerPDK",
                "realName": "Stage6ACleanerPDK",
                "id": "stage6acleaner",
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

    private static final String NOOP_SPEC_JSON = """
            {
              "properties": {
                "name": "Stage6ANoopPDK",
                "realName": "Stage6ANoopPDK",
                "id": "stage6anoop",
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
                "STRING": {"to": "TapString", "byte": 65535}
              }
            }
            """;

    private Stage6ALifecycleSupport() {
    }

    @FunctionalInterface
    public interface ThrowingRunnable {
        void run() throws Exception;
    }

    /** 在独立作用域内临时切换 {@link AppType}，退出时强制恢复原值。 */
    public static void withAppType(AppType target, ThrowingRunnable action) throws Exception {
        AppType previous = AppType.currentType();
        ReflectionTestUtils.setField(AppType.class, "instance", target);
        try {
            action.run();
        } finally {
            ReflectionTestUtils.setField(AppType.class, "instance", previous);
        }
    }

    /** 构造指向当前 MockTM 的零重试 {@link HttpClientMongoOperator}，用于 HTTP 500 故障注入精确立抛不耗时等待。 */
    public static HttpClientMongoOperator newFastFailHttpOperator(EngineFeatureHarness harness) {
        ConfigurationCenter cfg = harness.runtime().getBean(ConfigurationCenter.class);
        RestTemplateOperator rest = new RestTemplateOperator(List.of(harness.tm().getBaseUrl()), 0);
        return new HttpClientMongoOperator(null, null, rest, cfg);
    }

    public static List<Field> mongoIntPkFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":256}", false, 2);
        return Arrays.asList(id, name);
    }

    public static List<Field> pgIntPkFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 2);
        return Arrays.asList(id, name);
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

    public static void awaitMilestoneAnyStatus(MockTM tm, String taskId, String stage, Set<String> statuses, Duration timeout) {
        ItAwait.awaitUntil(timeout, Duration.ofMillis(200), () -> {
            Map<String, Object> ms = tm.getLatestMilestone(taskId);
            if (ms == null) {
                return false;
            }
            Object entry = ms.get(stage);
            return entry instanceof Map<?, ?> m && statuses.contains(String.valueOf(m.get("status")));
        }, "任务 " + taskId + " 里程碑 " + stage + " 应达到 " + statuses);
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> milestoneEntry(MockTM tm, String taskId, String stage) {
        Map<String, Object> ms = tm.getLatestMilestone(taskId);
        assertNotNull(ms, "任务 " + taskId + " 必须存在里程碑");
        Object entry = ms.get(stage);
        return entry instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
    }

    /** 隔离 PG 任务的源节点 ID（防同库多任务复用 PdkStateMap 复制槽）。 */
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

    /** 为目标数据节点开启增量 exactly-once 写并配置时间窗（天）。 */
    public static void enableTargetExactlyOnce(TaskDto task, int timeWindowDays) {
        Node<?> tgt = TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        if (tgt instanceof DataParentNode<?> dataNode) {
            dataNode.setIncrementExactlyOnceEnable(true);
            dataNode.setIncrementExactlyOnceEnableTimeWindowDay(timeWindowDays);
        }
    }

    /** 确保 MockTM 中指定 pdkHash 的 DatabaseTypes 文档包含指定 capabilityId。 */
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

    public static List<String> listPgLogicalSlots(String jdbcUrl, String username, String password) throws SQLException {
        List<String> slots = new ArrayList<>();
        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT slot_name FROM pg_replication_slots WHERE database = current_database() AND slot_type = 'logical' ORDER BY slot_name");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                slots.add(rs.getString(1));
            }
        }
        return slots;
    }

    public static boolean pgSlotExists(String jdbcUrl, String username, String password, String slotName) throws SQLException {
        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
             PreparedStatement ps = conn.prepareStatement("SELECT 1 FROM pg_replication_slots WHERE slot_name = ?")) {
            ps.setString(1, slotName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    public static void dropPgSlotQuietly(String jdbcUrl, String username, String password, String slotName) {
        if (StringUtils.isBlank(slotName)) {
            return;
        }
        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = ?")) {
            ps.setString(1, slotName);
            ps.execute();
        } catch (Exception ignored) {
        }
    }

    public static void dropPgTablesQuietly(DirectDbVerifiers.DirectJdbcVerifier jdbc, String... tables) {
        if (jdbc == null || tables == null) {
            return;
        }
        for (String t : tables) {
            if (StringUtils.isBlank(t)) {
                continue;
            }
            try {
                jdbc.execute("DROP TABLE IF EXISTS \"" + t + "\" CASCADE");
            } catch (Exception ignored) {
            }
        }
    }

    // ==================== 独立 Cleaner / ExactlyOnce 合成 PDK 连接器 ====================

    public static byte[] cleanerPdkJarBytes() {
        if (cachedCleanerJar == null) {
            synchronized (Stage6ALifecycleSupport.class) {
                if (cachedCleanerJar == null) {
                    cachedCleanerJar = TestJarBuilder.create()
                            .manifestAttribute("Implementation-Vendor", "io.tapdata")
                            .manifestAttribute("Implementation-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Build-Time", "2026-12-29T00:00:00+0800")
                            .manifestAttribute("Git-Build-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("PDK-API-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Commit-Id", "0000000")
                            .addClassWithInnerClasses(Stage6ACleanerPdkConnector.class)
                            .addSpecJson("spec_stage6a_cleaner.json", CLEANER_SPEC_JSON)
                            .addTextEntry("git.properties",
                                    "git.build.version=1.0-SNAPSHOT\ngit.commit.id=0000000000000000000000000000000000000000\ngit.commit.id.abbrev=0000000\ngit.branch=it\n")
                            .buildBytes();
                }
            }
        }
        return cachedCleanerJar;
    }

    public static byte[] noopPdkJarBytes() {
        if (cachedNoopJar == null) {
            synchronized (Stage6ALifecycleSupport.class) {
                if (cachedNoopJar == null) {
                    cachedNoopJar = TestJarBuilder.create()
                            .manifestAttribute("Implementation-Vendor", "io.tapdata")
                            .manifestAttribute("Implementation-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Build-Time", "2026-12-29T00:00:00+0800")
                            .manifestAttribute("Git-Build-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("PDK-API-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Commit-Id", "0000000")
                            .addClassWithInnerClasses(Stage6ANoopPdkConnector.class)
                            .addSpecJson("spec_stage6a_noop.json", NOOP_SPEC_JSON)
                            .addTextEntry("git.properties",
                                    "git.build.version=1.0-SNAPSHOT\ngit.commit.id=0000000000000000000000000000000000000000\ngit.commit.id.abbrev=0000000\ngit.branch=it\n")
                            .buildBytes();
                }
            }
        }
        return cachedNoopJar;
    }

    public static void registerCleanerSyntheticPdk(MockTM tm) {
        tm.registerSyntheticJar(CLEANER_JAR_NAME, cleanerPdkJarBytes());
        tm.registerSyntheticJar(NOOP_CLEANER_JAR_NAME, noopPdkJarBytes());
        registerDatabaseTypeDoc(tm, CLEANER_PDK_ID, CLEANER_PDK_HASH, CLEANER_JAR_NAME,
                List.of("source_support_exactly_once", "query_by_advance_filter_function"));
        registerDatabaseTypeDoc(tm, NOOP_CLEANER_PDK_ID, NOOP_CLEANER_PDK_HASH, NOOP_CLEANER_JAR_NAME, List.of());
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

    public static void registerCleanerConnection(MockTM tm, String connId, String name, String pdkId, String pdkHash, String hubKey) {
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

    @SuppressWarnings("unchecked")
    private static ConcurrentHashMap<String, Map<String, Object>> cleanerHub() {
        synchronized (Stage6ALifecycleSupport.class) {
            Object existing = System.getProperties().get(CLEANER_HUB_PROP);
            if (existing instanceof ConcurrentHashMap<?, ?> map) {
                return (ConcurrentHashMap<String, Map<String, Object>>) map;
            }
            ConcurrentHashMap<String, Map<String, Object>> created = new ConcurrentHashMap<>();
            System.getProperties().put(CLEANER_HUB_PROP, created);
            return created;
        }
    }

    public static final class CleanerEndpoint implements AutoCloseable {
        private final String hubKey;
        private final Map<String, Object> state = new ConcurrentHashMap<>();
        private final AtomicInteger releaseCalls = new AtomicInteger(0);
        private final AtomicReference<Throwable> releaseError = new AtomicReference<>();
        private final List<Map<String, Object>> cacheRows = new CopyOnWriteArrayList<>();
        private final List<Map<String, Object>> deletedRows = new CopyOnWriteArrayList<>();
        private final List<Integer> queryBatchSizes = new CopyOnWriteArrayList<>();
        private final List<Map<String, Object>> queryOps = new CopyOnWriteArrayList<>();

        private CleanerEndpoint(String hubKey) {
            this.hubKey = hubKey;
            state.put("releaseCalls", releaseCalls);
            state.put("releaseError", releaseError);
            state.put("cacheRows", cacheRows);
            state.put("deletedRows", deletedRows);
            state.put("queryBatchSizes", queryBatchSizes);
            state.put("queryOps", queryOps);
        }

        public static CleanerEndpoint create(String prefix) {
            String key = prefix + "_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
            CleanerEndpoint ep = new CleanerEndpoint(key);
            cleanerHub().put(key, ep.state);
            return ep;
        }

        public String hubKey() {
            return hubKey;
        }

        public int releaseCalls() {
            return releaseCalls.get();
        }

        public CleanerEndpoint setReleaseError(Throwable err) {
            releaseError.set(err);
            return this;
        }

        public CleanerEndpoint addCacheRow(Map<String, Object> row) {
            cacheRows.add(new LinkedHashMap<>(row));
            return this;
        }

        public List<Map<String, Object>> cacheRows() {
            return new ArrayList<>(cacheRows);
        }

        public List<Map<String, Object>> deletedRows() {
            return new ArrayList<>(deletedRows);
        }

        public List<Integer> queryBatchSizes() {
            return new ArrayList<>(queryBatchSizes);
        }

        public List<Map<String, Object>> queryOps() {
            return new ArrayList<>(queryOps);
        }

        @Override
        public void close() {
            cleanerHub().remove(hubKey);
        }
    }
}
