package io.tapdata.engine.it;

import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.engine.it.mock.MockTM;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RealConnectorGate;
import io.tapdata.testsupport.TcpResetProxy;
import io.tapdata.testsupport.util.TestTempDir;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 多引擎 / 多集群进程隔离测试底座（服务 {@code ENG-20} 62 条多引擎协同、防双启、脑裂分区与双 TM 切主用例）。
 *
 * <p>核心硬化能力：
 * <ul>
 *   <li>独立子 JVM + 独占工作目录 + 禁用 Hazelcast 组播，就绪时硬断言 {@code hzMembers == 1} 且 UUID 互异；</li>
 *   <li>每个引擎节点可选经专属 {@link TcpResetProxy} 连向控制面，支持活体网络分区与恢复；</li>
 *   <li>支持单 {@link MockTM}、共享存储双 {@link MockTM} 高可用切主（逗号分隔 {@code backend_url}），
 *       以及外接真实双 TM URL 列表；</li>
 *   <li>按生产 {@code ConnectorManager} 注入 {@code cloud_accessCode}、Parent-PID 看门狗与生产启动恢复链；</li>
 *   <li>支持动态扩容 {@link #addEngine(String)}、节点原地重启 {@link EngineNodeHandle#restart()}、
 *       同 {@code process_id} 防双启探测 {@link #launchDuplicateEngine(String)} 与原子任务改派。</li>
 * </ul>
 */
public final class MultiEngineClusterHarness implements AutoCloseable {

    private static final Pattern READY_HZ_MEMBERS = Pattern.compile("hzMembers=(-?\\d+)");
    private static final Pattern READY_HZ_UUID = Pattern.compile("hzUuid=(\\S+)");

    private final MockTM primaryTm;
    private final MockTM secondaryTm;
    private final List<String> externalTmApiUrls;
    private final String accessCode;
    private final String sharedMongoExternalUri;
    private final TestTempDir tempDir;
    private final List<EngineNodeHandle> engines = new CopyOnWriteArrayList<>();
    private final Thread shutdownHook;
    private boolean closed;

    private MultiEngineClusterHarness(
            MockTM primaryTm,
            MockTM secondaryTm,
            List<String> externalTmApiUrls,
            String accessCode,
            String sharedMongoExternalUri,
            TestTempDir tempDir) {
        this.primaryTm = primaryTm;
        this.secondaryTm = secondaryTm;
        this.externalTmApiUrls = externalTmApiUrls;
        this.accessCode = accessCode;
        this.sharedMongoExternalUri = sharedMongoExternalUri;
        this.tempDir = tempDir;
        this.shutdownHook = new Thread(this::destroyAllQuietly, "multi-engine-cluster-cleanup");
        Runtime.getRuntime().addShutdownHook(this.shutdownHook);
    }

    /** 零外库启动共享 MockTM + 2 个独立隔离引擎进程（带专属 TcpResetProxy 链路与 Hazelcast 单成员硬断言）。 */
    public static MultiEngineClusterHarness startTwoEngines() throws Exception {
        return startTwoEngines(null, null);
    }

    /** 启动共享 MockTM + 2 个独立隔离引擎进程，可选挂接共享真实 MongoDB 外存。 */
    public static MultiEngineClusterHarness startTwoEngines(String sharedMongoExternalUri, File connectorJarDir) throws Exception {
        MockTM tm = createStartedMockTm(new MockTM.SharedStore(), connectorJarDir, sharedMongoExternalUri, "engine-it-a", "engine-it-b");
        TestTempDir tmp = TestTempDir.create("multi-engine-cluster");
        MultiEngineClusterHarness harness = new MultiEngineClusterHarness(
                tm, null, null, EngineRuntime.DEFAULT_ACCESS_CODE, sharedMongoExternalUri, tmp);
        try {
            EngineNodeHandle a = harness.addEngine("engine-it-a", true);
            EngineNodeHandle b = harness.addEngine("engine-it-b", true);
            assertDistinctIsolatedHazelcast(a, b);
            return harness;
        } catch (Throwable t) {
            harness.close();
            throw t;
        }
    }

    /**
     * 启动共享业务存储的双 {@link MockTM} 高可用集群（{@code tmA} + {@code tmB} 共享集合、独立 WS/故障状态）
     * 与 1 个配置双后端地址 {@code backend_url=tmA,tmB} 的真实引擎进程，专测 {@code ENG-20.4} 多 TM 切主对账。
     */
    public static MultiEngineClusterHarness startWithDualMockTm(String engineInstanceNo) throws Exception {
        return startWithDualMockTm(engineInstanceNo, null);
    }

    /**
     * 启动共享业务存储的双 {@link MockTM} 高可用集群，可选挂接共享真实 MongoDB 外存。
     */
    public static MultiEngineClusterHarness startWithDualMockTm(String engineInstanceNo, String sharedMongoExternalUri) throws Exception {
        String inst = (engineInstanceNo == null || engineInstanceNo.isBlank()) ? "engine-it-ha" : engineInstanceNo;
        MockTM.SharedStore sharedStore = new MockTM.SharedStore();
        MockTM tmA = createStartedMockTm(sharedStore, null, sharedMongoExternalUri, inst);
        MockTM tmB = new MockTM(0, sharedStore);
        tmB.setAccessCode(EngineRuntime.DEFAULT_ACCESS_CODE);
        tmB.setConnectorJarDir(resolveDefaultConnectorDir());
        tmB.registerSyntheticJar(FakePdkHub.JAR_FILE_NAME, FakePdkHub.fakePdkJarBytes());
        tmB.start();

        TestTempDir tmp = TestTempDir.create("dual-mocktm-engine");
        MultiEngineClusterHarness harness = new MultiEngineClusterHarness(
                tmA, tmB, null, EngineRuntime.DEFAULT_ACCESS_CODE, sharedMongoExternalUri, tmp);
        try {
            harness.addEngine(inst, false);
            return harness;
        } catch (Throwable t) {
            harness.close();
            throw t;
        }
    }

    /**
     * 外接外部真实多 TM 集群（如 {@code MultiTmClusterHarness} 的 {@code [tmA/api/, tmB/api/]}），
     * 拉起真实引擎子进程直连双 TM，支撑全链路真双 TM + 真引擎 L2 联调。
     */
    public static MultiEngineClusterHarness attachToExternalTms(
            List<String> tmApiUrls, String accessCode, String sharedMongoExternalUri, String... instanceNos) throws Exception {
        if (tmApiUrls == null || tmApiUrls.isEmpty()) {
            throw new IllegalArgumentException("tmApiUrls 不能为空");
        }
        TestTempDir tmp = TestTempDir.create("external-tm-engine");
        MultiEngineClusterHarness harness = new MultiEngineClusterHarness(
                null, null, List.copyOf(tmApiUrls), accessCode, sharedMongoExternalUri, tmp);
        try {
            if (instanceNos != null) {
                for (String inst : instanceNos) {
                    harness.addEngine(inst, false);
                }
            }
            return harness;
        } catch (Throwable t) {
            harness.close();
            throw t;
        }
    }

    /** 动态扩容并启动一台新引擎节点（如 {@code engine-it-c}），等待就绪并校验 Hazelcast 单成员与心跳上线。 */
    public EngineNodeHandle addEngine(String instanceNo) throws Exception {
        return addEngine(instanceNo, primaryTm != null && secondaryTm == null);
    }

    private EngineNodeHandle addEngine(String instanceNo, boolean wrapWithTcpProxy) throws Exception {
        Path workDir = tempDir.resolve(instanceNo);
        TcpResetProxy proxy = null;
        String backendUrls;
        if (externalTmApiUrls != null) {
            backendUrls = String.join(",", externalTmApiUrls);
        } else if (secondaryTm != null) {
            backendUrls = primaryTm.getBaseUrl() + "," + secondaryTm.getBaseUrl();
        } else if (wrapWithTcpProxy) {
            proxy = TcpResetProxy.start("127.0.0.1", primaryTm.getPort());
            backendUrls = "http://127.0.0.1:" + proxy.port() + "/api/";
        } else {
            backendUrls = primaryTm.getBaseUrl();
        }

        if (primaryTm != null) {
            ensureWorkerSeeded(primaryTm, instanceNo);
        }
        EngineNodeHandle handle = new EngineNodeHandle(
                instanceNo, backendUrls, workDir, accessCode, sharedMongoExternalUri, proxy);
        handle.startProcess();
        engines.add(handle);
        handle.awaitReady(Duration.ofSeconds(90));
        if (primaryTm != null) {
            awaitWorkerHeartbeat(instanceNo, Duration.ofSeconds(30));
        }
        return handle;
    }

    /**
     * 启动一个与现有节点使用相同 {@code process_id} 的重复引擎进程（不等待就绪，用于验证严格 {@code SingletonLock} 防双启拦截）。
     */
    public EngineNodeHandle launchDuplicateEngine(String duplicateProcessId) throws Exception {
        Path workDir = tempDir.resolve(duplicateProcessId + "-dup-" + System.nanoTime());
        String backendUrls = externalTmApiUrls != null
                ? String.join(",", externalTmApiUrls)
                : (secondaryTm != null ? primaryTm.getBaseUrl() + "," + secondaryTm.getBaseUrl() : primaryTm.getBaseUrl());
        EngineNodeHandle dup = new EngineNodeHandle(
                duplicateProcessId, backendUrls, workDir, accessCode, sharedMongoExternalUri, null);
        dup.startProcess();
        engines.add(dup);
        return dup;
    }

    public MockTM tm() {
        return primaryTm;
    }

    public MockTM primaryTm() {
        return primaryTm;
    }

    public MockTM secondaryTm() {
        return secondaryTm;
    }

    public EngineNodeHandle engineA() {
        return engines.get(0);
    }

    public EngineNodeHandle engineB() {
        return engines.get(1);
    }

    public List<EngineNodeHandle> engines() {
        return List.copyOf(engines);
    }

    /** 等待指定引擎实例向共享 MockTM 上报心跳（兼容 {@code Workers/health} 与 {@code Workers}）。 */
    public void awaitWorkerHeartbeat(String instanceNo, Duration timeout) {
        ItAwait.awaitUntil(timeout, Duration.ofMillis(300), () -> latestHeartbeatMillis(instanceNo) > 0,
                "等待引擎 " + instanceNo + " 上报心跳上线超时");
    }

    /** 查询指定引擎实例在共享 MockTM 中最近一次上报的心跳时间戳（毫秒）。 */
    public long latestHeartbeatMillis(String instanceNo) {
        if (primaryTm == null) {
            return 0L;
        }
        long maxTs = 0L;
        for (String coll : List.of("Workers/health", "Workers")) {
            List<Map<String, Object>> workers = primaryTm.find(coll);
            for (Map<String, Object> w : workers) {
                if (!instanceNo.equals(w.get("process_id"))) {
                    continue;
                }
                Object ts = w.get("worker_date") != null ? w.get("worker_date") : w.get("ping_time");
                if (ts instanceof Number n) {
                    maxTs = Math.max(maxTs, n.longValue());
                }
            }
        }
        return maxTs;
    }

    /** 原子将任务定向下发给指定引擎节点（写入共享 MockTM 的 Task 集合，状态为 wait_run）。 */
    public String submitTaskTo(TaskDto taskDto, String targetInstanceNo) {
        String taskId = taskDto.getId().toHexString();
        Map<String, Object> doc = new com.fasterxml.jackson.databind.ObjectMapper()
                .convertValue(taskDto, new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {
                });
        doc.put("_id", taskId);
        doc.put("id", taskId);
        doc.put("agentId", targetInstanceNo);
        doc.put("status", TaskDto.STATUS_WAIT_RUN);
        doc.put("pingTime", System.currentTimeMillis());
        MockTM storeTm = secondaryTm != null ? secondaryTm : primaryTm;
        storeTm.upsert("Task", doc);
        return taskId;
    }

    /** 原子改派任务归属给另一台引擎（单锁一次性写入 agentId/taskRecordId/wait_run/pingTime，零中间态撕裂）。 */
    public void reassignTaskTo(String taskId, String newAgentId, String newTaskRecordId) {
        primaryTm.atomicReassignTask(taskId, newAgentId, newTaskRecordId);
    }

    public void reassignTaskTo(String taskId, String newAgentId) {
        primaryTm.atomicReassignTask(taskId, newAgentId, null);
    }

    /** 查询共享 MockTM 中指定任务当前状态。 */
    public String taskStatus(String taskId) {
        MockTM storeTm = secondaryTm != null ? secondaryTm : primaryTm;
        if (storeTm == null) {
            return null;
        }
        Map<String, Object> doc = storeTm.findById("Task", taskId);
        return doc != null && doc.get("status") != null ? String.valueOf(doc.get("status")) : null;
    }

    /** 将共享 MockTM 中指定任务置为 {@code stopping}，供引擎经 WS 或对账停止任务。 */
    public void requestStopTask(String taskId) {
        MockTM storeTm = secondaryTm != null ? secondaryTm : primaryTm;
        if (storeTm == null) {
            throw new IllegalStateException("MockTM 不可用");
        }
        Map<String, Object> doc = storeTm.findById("Task", taskId);
        if (doc == null) {
            throw new IllegalStateException("Task not found in MockTM: " + taskId);
        }
        doc.put("status", TaskDto.STATUS_STOPPING);
        storeTm.upsert("Task", doc);
    }

    /** 等待任务到达任一期望状态，遇 {@code error} 且不在期望集合内时秒级快败。 */
    public void awaitTaskStatus(String taskId, Duration timeout, String... expectedStatuses) {
        java.util.Set<String> expected = new java.util.HashSet<>(java.util.Arrays.asList(expectedStatuses));
        ItAwait.awaitUntil(timeout, Duration.ofMillis(300), () -> {
            String st = taskStatus(taskId);
            if (expected.contains(st)) {
                return true;
            }
            if (TaskDto.STATUS_ERROR.equals(st) && !expected.contains(TaskDto.STATUS_ERROR)) {
                throw new AssertionError("任务 " + taskId + " 意外进入 error 状态，期望=" + expected
                        + "\n--- 引擎日志末尾 ---\n" + allEngineLogTails(200));
            }
            return false;
        }, "等待任务 " + taskId + " 到达状态 " + expected + " 超时，当前=" + taskStatus(taskId));
    }

    /** 等待任务在共享 MockTM 中上报到达指定 syncStage（如 {@code CDC}）。 */
    public void awaitSyncStage(String taskId, String expectedStage, Duration timeout) {
        MockTM storeTm = secondaryTm != null ? secondaryTm : primaryTm;
        String stageToken = "\"syncStage\":\"" + expectedStage + "\"";
        ItAwait.awaitUntil(timeout, Duration.ofMillis(300), () -> {
            String st = taskStatus(taskId);
            if (TaskDto.STATUS_ERROR.equals(st)) {
                throw new AssertionError("等待任务 " + taskId + " 进入 " + expectedStage + " 时任务已进入 error 状态"
                        + "\n--- 引擎日志末尾 ---\n" + allEngineLogTails(200));
            }
            List<Map<String, Object>> history = storeTm.getSyncProgressHistory(taskId);
            for (Map<String, Object> snap : history) {
                if (matchesSyncStage(snap, expectedStage, stageToken)) {
                    return true;
                }
            }
            Map<String, Object> doc = storeTm.findById("Task", taskId);
            if (doc != null) {
                if (matchesSyncStage(doc.get("syncProgress"), expectedStage, stageToken)) {
                    return true;
                }
                if (doc.get("attrs") instanceof Map<?, ?> attrs
                        && matchesSyncStage(attrs.get("syncProgress"), expectedStage, stageToken)) {
                    return true;
                }
            }
            return false;
        }, "等待任务 " + taskId + " 进入 syncStage=" + expectedStage + " 超时");
    }

    private static boolean matchesSyncStage(Object node, String expectedStage, String stageToken) {
        if (node == null) {
            return false;
        }
        if (node instanceof String s) {
            return s.contains(stageToken)
                    || s.toUpperCase(java.util.Locale.ROOT).contains(stageToken.toUpperCase(java.util.Locale.ROOT));
        }
        if (node instanceof Map<?, ?> map) {
            Object direct = map.get("syncStage");
            if (direct != null && expectedStage.equalsIgnoreCase(String.valueOf(direct))) {
                return true;
            }
            for (Object v : map.values()) {
                if (matchesSyncStage(v, expectedStage, stageToken)) {
                    return true;
                }
            }
        }
        return false;
    }

    private String allEngineLogTails(int maxLines) {
        StringBuilder sb = new StringBuilder();
        for (EngineNodeHandle e : engines) {
            sb.append("[").append(e.instanceNo()).append("]\n").append(e.logTail(maxLines)).append("\n");
        }
        return sb.toString();
    }

    private static void assertDistinctIsolatedHazelcast(EngineNodeHandle a, EngineNodeHandle b) {
        if (a.hazelcastMemberCount() != 1 || b.hazelcastMemberCount() != 1) {
            throw new IllegalStateException("多引擎必须各自为独立单成员 Hazelcast 实例，防同机自动组网假隔离！"
                    + " engineA.hzMembers=" + a.hazelcastMemberCount()
                    + ", engineB.hzMembers=" + b.hazelcastMemberCount());
        }
        if (a.hazelcastUuid() == null || a.hazelcastUuid().equals(b.hazelcastUuid())) {
            throw new IllegalStateException("双引擎 Hazelcast UUID 必须互异，实际 A=" + a.hazelcastUuid() + ", B=" + b.hazelcastUuid());
        }
    }

    private static MockTM createStartedMockTm(
            MockTM.SharedStore sharedStore, File connectorJarDir, String sharedMongoUri, String... instanceNos) {
        // 使用端口 0 由 OS 原子绑定，彻底消除 PortAllocator 释放到 bind 之间的抢占窗口
        MockTM tm = new MockTM(0, sharedStore);
        tm.setAccessCode(EngineRuntime.DEFAULT_ACCESS_CODE);
        tm.setConnectorJarDir(connectorJarDir != null ? connectorJarDir : resolveDefaultConnectorDir());
        tm.registerSyntheticJar(FakePdkHub.JAR_FILE_NAME, FakePdkHub.fakePdkJarBytes());
        seedSharedMockTmData(tm, sharedMongoUri, instanceNos);
        tm.start();
        return tm;
    }

    private static File resolveDefaultConnectorDir() {
        Path preferredDir = RealConnectorGate.resolvePreferredJarDir();
        return preferredDir != null
                ? preferredDir.toFile()
                : new File(System.getProperty("user.home"), ".m2/repository/io/tapdata");
    }

    private static void seedSharedMockTmData(MockTM tm, String sharedMongoUri, String... instanceNos) {
        List<Map<String, Object>> settings = new ArrayList<>();
        settings.add(Map.of("_id", "s1", "category", "System", "key", "buildProfile", "value", "DAAS", "default_value", "DAAS"));
        settings.add(Map.of("_id", "s2", "category", "Job", "key", "jobHeartTimeout", "value", "60000", "default_value", "60000"));
        settings.add(Map.of("_id", "s3", "category", "System", "key", "threshold", "value", "1", "default_value", "1"));
        settings.add(Map.of("_id", "s4", "category", "System", "key", "file.defaultCharset", "value", "UTF-8", "default_value", "UTF-8"));
        settings.add(Map.of("_id", "s5", "category", "System", "key", "logLevel", "value", "INFO", "default_value", "INFO"));
        tm.put("Settings", settings);

        Map<String, Object> user = new LinkedHashMap<>();
        user.put("_id", EngineRuntime.DEFAULT_USER_ID);
        user.put("id", EngineRuntime.DEFAULT_USER_ID);
        user.put("userId", EngineRuntime.DEFAULT_USER_ID);
        user.put("accesscode", EngineRuntime.DEFAULT_ACCESS_CODE);
        user.put("username", "engine-cluster-it");
        tm.put("users", Collections.singletonList(user));

        tm.put("Workers", new ArrayList<>());
        for (String inst : instanceNos) {
            ensureWorkerSeeded(tm, inst);
        }

        Map<String, Object> extStorage = new LinkedHashMap<>();
        extStorage.put("_id", "507f1f77bcf86cd799439011");
        extStorage.put("id", "507f1f77bcf86cd799439011");
        extStorage.put("defaultStorage", true);
        extStorage.put("canEdit", false);
        extStorage.put("canDelete", false);
        if (sharedMongoUri != null && !sharedMongoUri.isBlank()) {
            extStorage.put("name", "Tapdata MongoDB External Storage");
            extStorage.put("type", "mongodb");
            extStorage.put("uri", sharedMongoUri);
            tm.registerExternalStorage("507f1f77bcf86cd799439011", sharedMongoUri);
        } else {
            extStorage.put("name", "Tapdata RocksDB External Storage");
            extStorage.put("type", "rocksdb");
            extStorage.put("uri", "/engine-it-persistence/state");
        }
        tm.put("ExternalStorage", Collections.singletonList(extStorage));
    }

    private static void ensureWorkerSeeded(MockTM tm, String inst) {
        Map<String, Object> w = new LinkedHashMap<>();
        w.put("_id", "worker-" + inst + "-connector");
        w.put("id", "worker-" + inst + "-connector");
        w.put("process_id", inst);
        w.put("worker_type", "connector");
        w.put("running_thread", 0);
        w.put("isDeleted", false);
        w.put("stopping", false);
        tm.upsert("Workers", w);
    }

    private void destroyAllQuietly() {
        for (EngineNodeHandle e : engines) {
            e.killForcibly();
            e.closeProxyQuietly();
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            Runtime.getRuntime().removeShutdownHook(shutdownHook);
        } catch (IllegalStateException ignored) {
        }
        for (EngineNodeHandle e : engines) {
            e.stopGracefully();
            e.closeProxyQuietly();
        }
        if (primaryTm != null) {
            try {
                primaryTm.stop();
            } catch (Throwable ignored) {
            }
        }
        if (secondaryTm != null) {
            try {
                secondaryTm.stop();
            } catch (Throwable ignored) {
            }
        }
        tempDir.close();
    }

    /** 单个引擎子进程控制句柄（支持优雅/强制停机、同目录重启、网络分区代理、Hazelcast 校验与增量日志观测）。 */
    public static final class EngineNodeHandle {
        private final String instanceNo;
        private final String backendUrls;
        private final Path workDir;
        private final String accessCode;
        private final String sharedMongoExternalUri;
        private final TcpResetProxy networkProxy;
        private final Path logFile;
        private volatile Process process;
        private volatile int hzMemberCount = -1;
        private volatile String hzUuid;
        private long logReadOffset = 0L;

        EngineNodeHandle(
                String instanceNo,
                String backendUrls,
                Path workDir,
                String accessCode,
                String sharedMongoExternalUri,
                TcpResetProxy networkProxy) {
            this.instanceNo = instanceNo;
            this.backendUrls = backendUrls;
            this.workDir = workDir;
            this.accessCode = accessCode;
            this.sharedMongoExternalUri = sharedMongoExternalUri;
            this.networkProxy = networkProxy;
            this.logFile = workDir.resolve(instanceNo + ".log");
        }

        void startProcess() throws IOException {
            Files.createDirectories(workDir);
            String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
            String classpath = System.getProperty("java.class.path");
            long parentPid = ProcessHandle.current().pid();

            List<String> cmd = new ArrayList<>();
            cmd.add(javaBin);
            cmd.add("-Xmx512m");
            cmd.add("-Djava.awt.headless=true");
            cmd.add("-Dhazelcast.multicast.enabled=false");
            cmd.add("-Dit.parentPid=" + parentPid);
            cmd.add("--add-opens"); cmd.add("java.base/java.lang=ALL-UNNAMED");
            cmd.add("--add-opens"); cmd.add("java.base/java.lang.reflect=ALL-UNNAMED");
            cmd.add("--add-opens"); cmd.add("java.base/java.util=ALL-UNNAMED");
            cmd.add("--add-opens"); cmd.add("java.base/java.util.concurrent=ALL-UNNAMED");
            cmd.add("--add-opens"); cmd.add("java.base/java.time=ALL-UNNAMED");
            cmd.add("--add-opens"); cmd.add("java.base/java.io=ALL-UNNAMED");
            cmd.add("--add-opens"); cmd.add("java.base/java.net=ALL-UNNAMED");
            cmd.add("--add-opens"); cmd.add("java.base/java.nio=ALL-UNNAMED");
            cmd.add("--add-opens"); cmd.add("java.base/sun.nio.ch=ALL-UNNAMED");
            cmd.add("-Dprocess_id=" + instanceNo);
            cmd.add("-cp");
            cmd.add(classpath);
            cmd.add(EngineWorkerProcessMain.class.getName());

            ProcessBuilder pb = new ProcessBuilder(cmd);
            pb.directory(workDir.toFile());
            Map<String, String> env = pb.environment();
            env.put("app_type", "DAAS");
            env.put("isCloud", "false");
            env.put("mode", "cluster");
            env.put("backend_url", backendUrls);
            env.put("process_id", instanceNo);
            // 生产 ConnectorManager:1777 读取 cloud_accessCode（同时保留 access_code 兼容）
            env.put("cloud_accessCode", accessCode);
            env.put("access_code", accessCode);
            env.put("TAPDATA_WORK_DIR", workDir.toAbsolutePath().toString());
            if (sharedMongoExternalUri != null && !sharedMongoExternalUri.isBlank()) {
                env.put("TAPDATA_MONGO_URI", sharedMongoExternalUri);
            }
            pb.redirectErrorStream(true);
            pb.redirectOutput(ProcessBuilder.Redirect.appendTo(logFile.toFile()));
            this.logReadOffset = Files.exists(logFile) ? Files.size(logFile) : 0L;
            this.process = pb.start();
        }

        /** 原地优雅停止并以相同 {@code workDir} 与 {@code instanceNo} 重启（真实触发生产重启恢复链路）。 */
        public void restart() throws IOException {
            stopGracefully();
            startProcess();
            awaitReady(Duration.ofSeconds(90));
        }

        public String instanceNo() {
            return instanceNo;
        }

        public Path workDir() {
            return workDir;
        }

        /** 返回引擎与控制面之间的网络分区代理（可调 {@code disconnect()/reconnect()/pauseForwarding()/setLatency()}）。 */
        public TcpResetProxy network() {
            if (networkProxy == null) {
                throw new IllegalStateException("当前模式未对引擎 " + instanceNo + " 挂载 TcpResetProxy");
            }
            return networkProxy;
        }

        public int hazelcastMemberCount() {
            return hzMemberCount;
        }

        public String hazelcastUuid() {
            return hzUuid;
        }

        public boolean isAlive() {
            return process != null && process.isAlive();
        }

        public int exitCode() {
            return process.exitValue();
        }

        /** 等待进程退出（常用于验证防双启拒绝启动或优雅退出）。 */
        public int awaitExit(Duration timeout) {
            try {
                ItAwait.awaitUntil(timeout, Duration.ofMillis(200), () -> !isAlive(),
                        "等待引擎进程 " + instanceNo + " 退出超时");
            } catch (AssertionError e) {
                throw new AssertionError(e.getMessage() + "\n--- 日志末尾 ---\n" + logTail(60), e);
            }
            return process.exitValue();
        }

        public void awaitReady(Duration timeout) {
            try {
                ItAwait.awaitUntil(timeout, Duration.ofMillis(300), () -> {
                    if (!isAlive()) {
                        throw new IllegalStateException("引擎节点 " + instanceNo + " 启动中途退出，exitCode=" + process.exitValue()
                                + "\n--- 日志末尾 ---\n" + logTail(50));
                    }
                    String delta = readNewLogFrom(logReadOffset);
                    int idx = delta.indexOf(EngineWorkerProcessMain.READY_MARKER);
                    if (idx < 0) {
                        return false;
                    }
                    String readyLine = delta.substring(idx).split("\\R", 2)[0];
                    Matcher mm = READY_HZ_MEMBERS.matcher(readyLine);
                    if (mm.find()) {
                        this.hzMemberCount = Integer.parseInt(mm.group(1));
                    }
                    Matcher um = READY_HZ_UUID.matcher(readyLine);
                    if (um.find()) {
                        this.hzUuid = um.group(1);
                    }
                    return true;
                }, "等待引擎节点 " + instanceNo + " 就绪超时");
            } catch (AssertionError e) {
                throw new AssertionError(e.getMessage() + "\n--- 日志末尾 ---\n" + logTail(60), e);
            }
        }

        /** 增量等待子进程日志出现指定关键片段（仅作辅助观测，不替代业务断言）。 */
        public void awaitLogContaining(String snippet, Duration timeout) {
            ItAwait.awaitUntil(timeout, Duration.ofMillis(300),
                    () -> readNewLogFrom(0L).contains(snippet),
                    "等待引擎 " + instanceNo + " 日志包含 '" + snippet + "' 超时");
        }

        public void stopGracefully() {
            if (process == null || !process.isAlive()) {
                return;
            }
            process.destroy();
            try {
                if (!process.waitFor(10, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                    process.waitFor(5, TimeUnit.SECONDS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                process.destroyForcibly();
            }
        }

        public void killForcibly() {
            if (process == null || !process.isAlive()) {
                return;
            }
            process.destroyForcibly();
            try {
                process.waitFor(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        void closeProxyQuietly() {
            if (networkProxy != null) {
                try {
                    networkProxy.close();
                } catch (Throwable ignored) {
                }
            }
        }

        private String readNewLogFrom(long offset) {
            if (!Files.exists(logFile)) {
                return "";
            }
            try (RandomAccessFile raf = new RandomAccessFile(logFile.toFile(), "r")) {
                long len = raf.length();
                if (len <= offset) {
                    return "";
                }
                raf.seek(offset);
                byte[] buf = new byte[(int) Math.min(len - offset, 2 * 1024 * 1024)];
                raf.readFully(buf);
                return new String(buf, StandardCharsets.UTF_8);
            } catch (IOException e) {
                return "";
            }
        }

        public String logTail(int maxLines) {
            if (!Files.exists(logFile)) {
                return "(no log file)";
            }
            try {
                List<String> lines = Files.readAllLines(logFile, StandardCharsets.UTF_8);
                int start = Math.max(0, lines.size() - maxLines);
                return String.join("\n", lines.subList(start, lines.size()));
            } catch (IOException e) {
                return "(failed to read log: " + e.getMessage() + ")";
            }
        }
    }
}
