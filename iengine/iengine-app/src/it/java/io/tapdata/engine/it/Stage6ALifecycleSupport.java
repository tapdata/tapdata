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
import java.util.Collection;
import java.util.Collections;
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
    private static final Pattern PG_SLOT_NAME_LOG_PATTERN = Pattern.compile("slotName:([A-Za-z0-9_]+)");

    private static volatile byte[] cachedCleanerJar;
    private static volatile byte[] cachedNoopJar;
    private static Object previousHubProperty;
    private static boolean hubPropertyOwned;
    private static ConcurrentHashMap<String, Map<String, Object>> ownedHubMap;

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

    /**
     * 严格异常传播的逆序清理作用域：保证所有已注册清理动作全部执行，
     * 绝不静默吞掉任何清理异常，亦不因前一项清理失败而跳过后续资源释放。
     */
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

    /** 从本任务 {@code MonitoringLogs} 精确提取归属该任务的 PG 逻辑复制槽名（绝不枚举全库槽做差集）。 */
    public static Set<String> extractPgSlotsForTask(MockTM mockTM, String taskId) {
        Set<String> slots = new LinkedHashSet<>();
        if (mockTM == null || StringUtils.isBlank(taskId)) {
            return slots;
        }
        for (Map<String, Object> log : mockTM.getMonitoringLogs(taskId)) {
            String text = String.valueOf(log);
            Matcher m = PG_SLOT_NAME_LOG_PATTERN.matcher(text);
            while (m.find()) {
                slots.add(m.group(1));
            }
        }
        return slots;
    }

    /** 等待本任务在 {@code MonitoringLogs} 中上报归属自身的 PG 逻辑复制槽（排除指定旧槽），并校验其在 PG 中真实存在。 */
    public static String awaitPgSlotForTask(
            MockTM mockTM,
            String taskId,
            Collection<String> excludeSlots,
            String jdbcUrl,
            String username,
            String password,
            Duration timeout) {
        Set<String> excluded = excludeSlots == null ? Collections.emptySet() : new LinkedHashSet<>(excludeSlots);
        AtomicReference<String> found = new AtomicReference<>();
        ItAwait.awaitUntil(timeout, Duration.ofMillis(250), () -> {
            for (String candidate : extractPgSlotsForTask(mockTM, taskId)) {
                if (excluded.contains(candidate)) {
                    continue;
                }
                try {
                    if (pgSlotExists(jdbcUrl, username, password, candidate)) {
                        found.set(candidate);
                        return true;
                    }
                } catch (SQLException e) {
                    return false;
                }
            }
            return false;
        }, "等待任务 " + taskId + " 在 MonitoringLogs 中上报并创建归属自身的 PG 逻辑复制槽");
        return found.get();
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

    public static boolean pgSlotActive(String jdbcUrl, String username, String password, String slotName) throws SQLException {
        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
             PreparedStatement ps = conn.prepareStatement("SELECT active FROM pg_replication_slots WHERE slot_name = ?")) {
            ps.setString(1, slotName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    /**
     * 严格精确回收指定 PG 任务的逻辑复制槽：仅处理 {@code extraSlotNames} 与本任务 {@code MonitoringLogs} 中提取的归属槽，
     * 复用 {@link EngineFeatureHarness#cleanupPgReplicationSlotsForTask} 后强制核验全部归属槽已从 {@code pg_replication_slots} 清除；
     * 仅容忍明确槽不存在，任何删除失败或残留均抛出异常。
     */
    public static void cleanupPgSlotsForTaskStrict(
            DirectDbVerifiers.DirectJdbcVerifier sourceJdbc,
            MockTM mockTM,
            String taskId,
            String jdbcUrl,
            String username,
            String password,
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
                dropPgSlotStrict(jdbcUrl, username, password, slotName);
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

    /** 精确删除单条 PG 逻辑复制槽：等待非活跃后删除并验证无残留，仅容忍明确不存在（42704），其余错误抛出。 */
    public static void dropPgSlotStrict(String jdbcUrl, String username, String password, String slotName) throws SQLException {
        if (StringUtils.isBlank(slotName)) {
            return;
        }
        if (!pgSlotExists(jdbcUrl, username, password, slotName)) {
            return;
        }
        ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200), () -> {
            try {
                return !pgSlotExists(jdbcUrl, username, password, slotName)
                        || !pgSlotActive(jdbcUrl, username, password, slotName);
            } catch (SQLException e) {
                return false;
            }
        }, "等待 PG 复制槽 " + slotName + " 释放为非活跃状态以便精确删除");
        if (!pgSlotExists(jdbcUrl, username, password, slotName)) {
            return;
        }
        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
             PreparedStatement ps = conn.prepareStatement("SELECT pg_drop_replication_slot(?)")) {
            ps.setString(1, slotName);
            ps.execute();
        } catch (SQLException e) {
            if (!"42704".equals(e.getSQLState()) && pgSlotExists(jdbcUrl, username, password, slotName)) {
                throw new SQLException("精确删除 PG 复制槽失败: slot=" + slotName + ", sqlState=" + e.getSQLState(), e);
            }
        }
        if (pgSlotExists(jdbcUrl, username, password, slotName)) {
            throw new IllegalStateException("PG 复制槽删除后仍有残留: " + slotName);
        }
    }

    /** 严格清理指定 PG 表：仅容忍明确表不存在（42P01），其余异常按 suppressed 聚合抛出。 */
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

    private static void registerCleanerHubEntry(String key, Map<String, Object> state) {
        synchronized (Stage6ALifecycleSupport.class) {
            if (ownedHubMap == null) {
                previousHubProperty = System.getProperties().get(CLEANER_HUB_PROP);
                ownedHubMap = new ConcurrentHashMap<>();
                System.getProperties().put(CLEANER_HUB_PROP, ownedHubMap);
                hubPropertyOwned = true;
            }
            ownedHubMap.put(key, state);
        }
    }

    private static void unregisterCleanerHubEntry(String key) {
        synchronized (Stage6ALifecycleSupport.class) {
            if (ownedHubMap == null) {
                return;
            }
            ownedHubMap.remove(key);
            if (ownedHubMap.isEmpty() && hubPropertyOwned) {
                if (System.getProperties().get(CLEANER_HUB_PROP) == ownedHubMap) {
                    if (previousHubProperty != null) {
                        System.getProperties().put(CLEANER_HUB_PROP, previousHubProperty);
                    } else {
                        System.getProperties().remove(CLEANER_HUB_PROP);
                    }
                }
                ownedHubMap = null;
                previousHubProperty = null;
                hubPropertyOwned = false;
            }
        }
    }

    public static final class CleanerEndpoint implements AutoCloseable {
        private final String hubKey;
        private final AtomicBoolean closed = new AtomicBoolean(false);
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
            registerCleanerHubEntry(key, ep.state);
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
            if (closed.compareAndSet(false, true)) {
                unregisterCleanerHubEntry(hubKey);
            }
        }
    }
}
