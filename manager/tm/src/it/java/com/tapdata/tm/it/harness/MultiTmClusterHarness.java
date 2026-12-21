package com.tapdata.tm.it.harness;

import com.mongodb.client.MongoClient;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.ReplaceOptions;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.TcpResetProxy;
import io.tapdata.testsupport.util.PortAllocator;
import io.tapdata.testsupport.util.TestTempDir;
import org.bson.Document;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Stream;

/**
 * 多 TM 高可用（Active-Active）进程级集群底座（服务 {@code TM-21} 68 条多 TM 协同用例）。
 *
 * <p>核心能力与隔离硬化：
 * <ul>
 *   <li><b>强制真实副本集校验</b>：启动前校验 {@link MongoTestGate#isReplicaSet(MongoClient)}，确保 ChangeStream /
 *       {@code MessageQueueWatch} / {@code @SchedulerLock} 真实生效，绝不在单机无副本集上假跑；</li>
 *   <li><b>独立子 JVM + Parent-PID 看门狗</b>：通过 {@link TmWorkerProcessMain} 启动 2~N 个完整 {@code TMApplication}，
 *       默认 {@code -Xmx512m}，父测试进程异常退出时子进程 2 秒内自毁，零孤儿进程残留；</li>
 *   <li><b>顺序冷启 &amp; 并发冷启</b>：{@link #startTwoNodes()} 先由首节点初始化空库再启次节点，
 *       {@link #startTwoNodesConcurrently()} 支持同时拉起双节点测试并发 {@code PatchesRunner} / {@code DBLock}；</li>
 *   <li><b>跨节点控制面原语</b>：支持节点 {@code restart()}、动态扩容 {@link #addNode(TmNodeConfig)}、
 *       {@link TcpResetProxy} 代理 WS 链路故障注入、{@code MessageQueue} / {@code DrsScheduleLock} 观测与真实到期时间注入
 *       （严禁删除锁文档模拟自然过期）、以及跨节点一致性断言 {@link #assertConsistentAcrossNodes}。</li>
 * </ul>
 */
public final class MultiTmClusterHarness implements AutoCloseable {

    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();
    private static final String COLL_MESSAGE_QUEUE = "MessageQueue";
    private static final String COLL_SCHEDULE_LOCK = "DrsScheduleLock";

    private final MongoTestGate.IsolatedMongoDatabase isolatedDb;
    private final String dbUri;
    private final MongoTemplate mongoTemplate;
    private final TmTestData seed;
    private final MultiTenantAuthFixture auth;
    private final TestTempDir tempDir;
    private final List<TmNodeHandle> nodes = new CopyOnWriteArrayList<>();
    private final Thread shutdownHook;
    private boolean closed;

    private MultiTmClusterHarness(
            MongoTestGate.IsolatedMongoDatabase isolatedDb,
            String dbUri,
            TestTempDir tempDir) {
        this.isolatedDb = isolatedDb;
        this.dbUri = dbUri;
        this.mongoTemplate = new MongoTemplate(new SimpleMongoClientDatabaseFactory(isolatedDb.client(), isolatedDb.databaseName()));
        this.seed = new TmTestData(mongoTemplate, null);
        this.auth = new MultiTenantAuthFixture(seed);
        this.tempDir = tempDir;
        this.shutdownHook = new Thread(this::destroyProcessesQuietly, "multi-tm-cluster-cleanup");
        Runtime.getRuntime().addShutdownHook(this.shutdownHook);
    }

    /** 启动双节点 Active-Active TM 集群（顺序初始化，先 tm-a 就绪再启 tm-b）。 */
    public static MultiTmClusterHarness startTwoNodes() throws Exception {
        return startNodes(List.of(TmNodeConfig.of("tm-a"), TmNodeConfig.of("tm-b")), false);
    }

    /** 同时冷启双节点 Active-Active TM 集群（用于测试并发 PatchesRunner / DBLock 启动竞争场景）。 */
    public static MultiTmClusterHarness startTwoNodesConcurrently() throws Exception {
        return startNodes(List.of(TmNodeConfig.of("tm-a"), TmNodeConfig.of("tm-b")), true);
    }

    /** 按数量启动 N 节点 Active-Active TM 集群（顺序初始化）。 */
    public static MultiTmClusterHarness startNodes(int count) throws Exception {
        if (count < 1) {
            throw new IllegalArgumentException("TM 节点数至少为 1: " + count);
        }
        List<TmNodeConfig> configs = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            char suffix = (char) ('a' + i);
            configs.add(TmNodeConfig.of("tm-" + suffix));
        }
        return startNodes(configs, false);
    }

    /** 按自定义节点配置（如独立 buildProfile / 额外参数与环境变量）启动多 TM 集群。 */
    public static MultiTmClusterHarness startNodes(List<TmNodeConfig> configs, boolean concurrentColdStart) throws Exception {
        if (configs == null || configs.isEmpty()) {
            throw new IllegalArgumentException("至少需要配置 1 个 TM 节点");
        }
        MongoTestGate.IsolatedMongoDatabase isolatedDb = MongoTestGate.openReplicaSetDatabase("tapdata_multitm_it");
        String dbUri = MongoTestGate.withDatabase(isolatedDb.uri(), isolatedDb.databaseName());

        TestTempDir tmp = TestTempDir.create("multi-tm-cluster");
        MultiTmClusterHarness harness = new MultiTmClusterHarness(isolatedDb, dbUri, tmp);
        try {
            if (concurrentColdStart) {
                List<Integer> ports = PortAllocator.findAvailableTcpPorts(configs.size());
                List<TmNodeHandle> launched = new ArrayList<>(configs.size());
                for (int i = 0; i < configs.size(); i++) {
                    TmNodeConfig cfg = configs.get(i);
                    TmNodeHandle handle = new TmNodeHandle(cfg, ports.get(i), dbUri, tmp.resolve(cfg.name()));
                    handle.startProcess();
                    harness.nodes.add(handle);
                    launched.add(handle);
                }
                for (TmNodeHandle h : launched) {
                    h.awaitReady(Duration.ofSeconds(120));
                }
            } else {
                for (TmNodeConfig cfg : configs) {
                    harness.addNode(cfg);
                }
            }
            return harness;
        } catch (Throwable t) {
            try {
                harness.close();
            } catch (Throwable cleanupErr) {
                t.addSuppressed(cleanupErr);
            }
            throw t;
        }
    }

    /** 运行期动态扩容启动一个新 TM 节点，自动避开端口抢占并等待 {@code /health} 就绪。 */
    public TmNodeHandle addNode(String name) throws Exception {
        return addNode(TmNodeConfig.of(name));
    }

    /** 按自定义配置动态扩容启动一个新 TM 节点。 */
    public TmNodeHandle addNode(TmNodeConfig config) throws Exception {
        int maxAttempts = 3;
        Throwable lastErr = null;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            int port = PortAllocator.findAvailableTcpPort();
            TmNodeHandle handle = new TmNodeHandle(config, port, dbUri, tempDir.resolve(config.name()));
            try {
                handle.startProcess();
                handle.awaitReady(Duration.ofSeconds(90));
                nodes.add(handle);
                return handle;
            } catch (Throwable t) {
                lastErr = t;
                String msg = String.valueOf(t.getMessage());
                handle.killForcibly();
                boolean portConflict = msg.contains("was already in use")
                        || msg.contains("Address already in use")
                        || msg.contains("BindException");
                if (!portConflict || attempt == maxAttempts) {
                    throw t;
                }
            }
        }
        throw new IllegalStateException("启动 TM 节点 " + config.name() + " 失败", lastErr);
    }

    public TmNodeHandle nodeA() {
        return node(0);
    }

    public TmNodeHandle nodeB() {
        return node(1);
    }

    public TmNodeHandle node(int index) {
        return nodes.get(index);
    }

    public List<TmNodeHandle> nodes() {
        return Collections.unmodifiableList(nodes);
    }

    public MongoTemplate mongoTemplate() {
        return mongoTemplate;
    }

    public TmTestData seed() {
        return seed;
    }

    public MultiTenantAuthFixture auth() {
        return auth;
    }

    public String sharedMongoUri() {
        return dbUri;
    }

    // ==================== MessageQueue 跨 TM 转发观测原语 ====================

    public List<Document> findMessageQueueDocs(Document filter) {
        List<Document> out = new ArrayList<>();
        mongoTemplate.getCollection(COLL_MESSAGE_QUEUE)
                .find(filter == null ? new Document() : filter)
                .into(out);
        return out;
    }

    public long countMessageQueueDocs(Document filter) {
        return mongoTemplate.getCollection(COLL_MESSAGE_QUEUE)
                .countDocuments(filter == null ? new Document() : filter);
    }

    /** 轮询等待共享 MongoDB 的 {@code MessageQueue} 集合出现满足条件的跨 TM 转发记录。 */
    public Document awaitMessageQueueDoc(Predicate<Document> matcher, Duration timeout) {
        final Document[] matched = new Document[1];
        ItAwait.awaitUntil(timeout, Duration.ofMillis(200), () -> {
            for (Document doc : findMessageQueueDocs(null)) {
                if (matcher.test(doc)) {
                    matched[0] = doc;
                    return true;
                }
            }
            return false;
        }, "等待 MessageQueue 出现目标消息文档超时");
        return matched[0];
    }

    // ==================== DrsScheduleLock（@SchedulerLock / ShedLock）观测与真实到期时间注入 ====================

    /** 查询指定 ShedLock 锁名在 {@code DrsScheduleLock} 中的当前文档（无记录返回 {@code null}）。 */
    public Document findScheduleLock(String lockName) {
        return mongoTemplate.getCollection(COLL_SCHEDULE_LOCK)
                .find(Filters.eq("_id", lockName))
                .first();
    }

    /**
     * 注入一条处于持有期内（未过期）的分布式定时锁记录（供测试互斥阻塞）。
     */
    public void seedHeldScheduleLock(String lockName, String lockedBy, Duration remainingTtl) {
        Instant now = Instant.now();
        Instant lockUntil = now.plus(remainingTtl);
        upsertScheduleLock(lockName, lockedBy, now, lockUntil);
    }

    /**
     * 注入一条真实已到期的分布式定时锁记录（将 {@code lockUntil} 设为过去时刻，<b>绝不删除锁文档</b>，
     * 真实还原 ShedLock 自然超期与备节点抢占/旧持锁节点晚解锁场景）。
     */
    public void seedExpiredScheduleLock(String lockName, String lockedBy, Duration expiredAgo) {
        Instant now = Instant.now();
        Instant lockUntil = now.minus(expiredAgo);
        Instant lockedAt = lockUntil.minusSeconds(30);
        upsertScheduleLock(lockName, lockedBy, lockedAt, lockUntil);
    }

    private void upsertScheduleLock(String lockName, String lockedBy, Instant lockedAt, Instant lockUntil) {
        Document doc = new Document("_id", lockName)
                .append("lockUntil", Date.from(lockUntil))
                .append("lockedAt", Date.from(lockedAt))
                .append("lockedBy", lockedBy);
        mongoTemplate.getCollection(COLL_SCHEDULE_LOCK)
                .replaceOne(Filters.eq("_id", lockName), doc, new ReplaceOptions().upsert(true));
    }

    // ==================== 跨节点一致性断言 ====================

    /**
     * 轮询直至全部存活的 TM 节点对 {@code query} 返回一致的非空结果，并返回该一致值。
     * 常用于验证配置/告警/权限/限速策略变更后的跨 TM 缓存一致性收敛。
     */
    public <T> T assertConsistentAcrossNodes(Function<TmNodeHandle, T> query, Duration timeout) {
        final Object[] resultHolder = new Object[1];
        final String[] lastSnapshot = new String[1];
        try {
            ItAwait.awaitUntil(timeout, Duration.ofMillis(300), () -> {
                List<TmNodeHandle> alive = nodes.stream().filter(TmNodeHandle::isAlive).toList();
                if (alive.isEmpty()) {
                    throw new IllegalStateException("集群中已无存活的 TM 节点");
                }
                Map<String, T> values = new LinkedHashMap<>();
                for (TmNodeHandle n : alive) {
                    values.put(n.name(), query.apply(n));
                }
                lastSnapshot[0] = values.toString();
                T first = values.values().iterator().next();
                if (first == null) {
                    return false;
                }
                for (T v : values.values()) {
                    if (!Objects.equals(first, v)) {
                        return false;
                    }
                }
                resultHolder[0] = first;
                return true;
            }, "等待全部存活 TM 节点结果收敛一致超时");
        } catch (AssertionError e) {
            throw new AssertionError(e.getMessage() + "，最后观测值=" + lastSnapshot[0], e);
        }
        @SuppressWarnings("unchecked")
        T consistent = (T) resultHolder[0];
        return consistent;
    }

    private void destroyProcessesQuietly() {
        for (TmNodeHandle n : nodes) {
            n.killForcibly();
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
        Throwable failure = null;
        for (TmNodeHandle n : nodes) {
            try {
                n.stopGracefully();
            } catch (Throwable t) {
                failure = recordFailure(failure, t);
            }
        }
        try {
            seed.reset();
        } catch (Throwable t) {
            failure = recordFailure(failure, t);
        }
        try {
            isolatedDb.close();
        } catch (Throwable t) {
            failure = recordFailure(failure, t);
        }
        try {
            tempDir.close();
        } catch (Throwable t) {
            failure = recordFailure(failure, t);
        }
        if (failure != null) {
            if (failure instanceof RuntimeException re) {
                throw re;
            }
            throw new IllegalStateException("MultiTmClusterHarness 资源清理失败", failure);
        }
    }

    private static Throwable recordFailure(Throwable existing, Throwable next) {
        if (existing == null) {
            return next;
        }
        existing.addSuppressed(next);
        return existing;
    }

    /** 单个 TM 节点启动配置（支持独立 buildProfile / 堆内存 / 环境变量 / Spring 启动参数）。 */
    public static final class TmNodeConfig {
        private final String name;
        private String buildProfile;
        private int maxHeapMb = 512;
        private final Map<String, String> extraEnv = new LinkedHashMap<>();
        private final List<String> extraArgs = new ArrayList<>();

        private TmNodeConfig(String name) {
            this.name = Objects.requireNonNull(name, "name");
        }

        public static TmNodeConfig of(String name) {
            return new TmNodeConfig(name);
        }

        public TmNodeConfig buildProfile(String buildProfile) {
            this.buildProfile = buildProfile;
            return this;
        }

        public TmNodeConfig maxHeapMb(int maxHeapMb) {
            this.maxHeapMb = maxHeapMb;
            return this;
        }

        public TmNodeConfig env(String key, String value) {
            if (key != null && value != null) {
                this.extraEnv.put(key, value);
            }
            return this;
        }

        public TmNodeConfig arg(String arg) {
            if (arg != null && !arg.isBlank()) {
                this.extraArgs.add(arg);
            }
            return this;
        }

        public String name() {
            return name;
        }

        public String buildProfile() {
            return buildProfile;
        }

        public int maxHeapMb() {
            return maxHeapMb;
        }

        public Map<String, String> extraEnv() {
            return Collections.unmodifiableMap(extraEnv);
        }

        public List<String> extraArgs() {
            return Collections.unmodifiableList(extraArgs);
        }
    }

    /** 经由 {@link TcpResetProxy} 挂载网络故障注入的引擎 WS 连接句柄。 */
    public static final class ProxiedEngineWs implements AutoCloseable {
        private final TcpResetProxy proxy;
        private final MinimalEngineClient client;

        ProxiedEngineWs(TcpResetProxy proxy, MinimalEngineClient client) {
            this.proxy = proxy;
            this.client = client;
        }

        public TcpResetProxy network() {
            return proxy;
        }

        public MinimalEngineClient client() {
            return client;
        }

        @Override
        public void close() {
            Throwable err = null;
            try {
                client.close();
            } catch (Throwable t) {
                err = t;
            }
            try {
                proxy.close();
            } catch (Throwable t) {
                if (err == null) {
                    err = t;
                } else {
                    err.addSuppressed(t);
                }
            }
            if (err != null) {
                if (err instanceof RuntimeException re) {
                    throw re;
                }
                throw new IllegalStateException("关闭代理 WS 连接失败", err);
            }
        }
    }

    /** 单个 TM 子进程控制与 HTTP/WS/日志交互句柄。 */
    public static final class TmNodeHandle {
        private final TmNodeConfig config;
        private int port;
        private final String mongoUri;
        private final Path workDir;
        private final Path logFile;
        private volatile Process process;
        private int incrementalLogLineOffset = 0;

        TmNodeHandle(TmNodeConfig config, int port, String mongoUri, Path workDir) {
            this.config = config;
            this.port = port;
            this.mongoUri = mongoUri;
            this.workDir = workDir;
            this.logFile = workDir.resolve(config.name() + ".log");
        }

        void startProcess() throws IOException {
            Files.createDirectories(workDir);
            String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
            String classpath = System.getProperty("java.class.path");
            long parentPid = ProcessHandle.current().pid();

            List<String> cmd = new ArrayList<>();
            cmd.add(javaBin);
            cmd.add("-Xmx" + config.maxHeapMb() + "m");
            cmd.add("-Djava.awt.headless=true");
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
            cmd.add("-DTAPDATA_WORK_DIR=" + workDir.toAbsolutePath());
            cmd.add("-cp");
            cmd.add(classpath);
            cmd.add(TmWorkerProcessMain.class.getName());
            cmd.add("--server.port=" + port);
            cmd.add("--spring.data.mongodb.default.uri=" + mongoUri);
            cmd.add("--spring.data.mongodb.obs.uri=" + mongoUri);
            cmd.add("--spring.data.mongodb.log.uri=" + mongoUri);
            cmd.add("--mongodb_uri=" + mongoUri);
            cmd.add("--spring.data.mongodb.ssl=false");
            cmd.add("--spring.main.allow-circular-references=true");
            cmd.add("--spring.main.allow-bean-definition-overriding=true");
            cmd.add("--spring.jmx.enabled=false");
            cmd.add("--tcm.url=http://127.0.0.1:1");
            if (config.buildProfile() != null && !config.buildProfile().isBlank()) {
                cmd.add("--tapdata.buildProfile=" + config.buildProfile());
            }
            cmd.addAll(config.extraArgs());

            ProcessBuilder pb = new ProcessBuilder(cmd);
            pb.directory(workDir.toFile());
            pb.environment().put("TAPDATA_WORK_DIR", workDir.toAbsolutePath().toString());
            pb.environment().put("TAPDATA_TM_PORT", String.valueOf(port));
            pb.environment().put("TAPDATA_MONGO_URI", mongoUri);
            if (config.buildProfile() != null && !config.buildProfile().isBlank()) {
                pb.environment().put("app_type", config.buildProfile());
            }
            pb.environment().putAll(config.extraEnv());
            pb.redirectErrorStream(true);
            pb.redirectOutput(ProcessBuilder.Redirect.appendTo(logFile.toFile()));
            this.process = pb.start();
        }

        /** 原地优雅重启该 TM 节点（复用原工作目录与端口，并等待 /health 就绪）。 */
        public void restart() throws IOException {
            stopGracefully();
            startProcess();
            awaitReady(Duration.ofSeconds(90));
        }

        public String name() {
            return config.name();
        }

        public int port() {
            return port;
        }

        public String baseUrl() {
            return "http://127.0.0.1:" + port;
        }

        public Path workDir() {
            return workDir;
        }

        public boolean isAlive() {
            return process != null && process.isAlive();
        }

        public void awaitReady(Duration timeout) {
            try {
                ItAwait.awaitUntil(timeout, Duration.ofMillis(500), () -> {
                    if (!isAlive()) {
                        throw new IllegalStateException("TM 节点 " + name() + " 启动中途退出，exitCode=" + process.exitValue()
                                + "\n--- 日志末尾 ---\n" + logTail(60));
                    }
                    try {
                        HttpResponse<String> resp = httpGet("/health", Map.of());
                        return resp.statusCode() == 200;
                    } catch (Throwable ignored) {
                        return false;
                    }
                }, "等待 TM 节点 " + name() + " (port=" + port + ") /health 就绪超时");
            } catch (AssertionError e) {
                throw new AssertionError(e.getMessage() + "\n--- 日志末尾 ---\n" + logTail(60), e);
            }
        }

        public HttpResponse<String> httpGet(String path, Map<String, String> headers) {
            return httpRequest("GET", path, null, headers);
        }

        public HttpResponse<String> httpPostJson(String path, String jsonBody, Map<String, String> headers) {
            return httpRequest("POST", path, jsonBody, headers);
        }

        public HttpResponse<String> httpPutJson(String path, String jsonBody, Map<String, String> headers) {
            return httpRequest("PUT", path, jsonBody, headers);
        }

        public HttpResponse<String> httpPatchJson(String path, String jsonBody, Map<String, String> headers) {
            return httpRequest("PATCH", path, jsonBody, headers);
        }

        public HttpResponse<String> httpDelete(String path, Map<String, String> headers) {
            return httpRequest("DELETE", path, null, headers);
        }

        public HttpResponse<String> httpRequest(String method, String path, String jsonBody, Map<String, String> headers) {
            String p = path.startsWith("/") ? path : "/" + path;
            HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(baseUrl() + p))
                    .timeout(Duration.ofSeconds(15))
                    .header("User-Agent", "Mozilla/5.0 TapData-MultiTm-IT");
            if (headers != null) {
                headers.forEach(b::header);
            }
            if ("GET".equals(method) || "DELETE".equals(method)) {
                b.method(method, HttpRequest.BodyPublishers.noBody());
            } else {
                b.header("Content-Type", "application/json");
                b.method(method, HttpRequest.BodyPublishers.ofString(jsonBody == null ? "" : jsonBody, StandardCharsets.UTF_8));
            }
            try {
                return HTTP.send(b.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            } catch (Exception e) {
                throw new IllegalStateException("HTTP 调用 " + name() + " 失败: " + method + " " + p, e);
            }
        }

        /** 用 {@link MinimalEngineClient} 以真实 WebSocket（Bearer Token 鉴权）连接到当前 TM 节点的 {@code /ws/agent}。 */
        public MinimalEngineClient connectEngineWs(String agentId, String accessToken) {
            return MinimalEngineClient.connect(
                    MinimalEngineClient.ConnectOptions.forAgent(port, agentId)
                            .header("Authorization", "Bearer " + accessToken));
        }

        /** 通过独立 {@link TcpResetProxy} 代理连接到当前 TM 节点的 {@code /ws/agent}，支持断连/黑洞/延迟注入。 */
        public ProxiedEngineWs connectEngineWsViaProxy(String agentId, String accessToken) throws IOException {
            TcpResetProxy proxy = TcpResetProxy.start("127.0.0.1", port);
            try {
                MinimalEngineClient client = MinimalEngineClient.connect(
                        MinimalEngineClient.ConnectOptions.forAgent(proxy.port(), agentId)
                                .header("Authorization", "Bearer " + accessToken));
                return new ProxiedEngineWs(proxy, client);
            } catch (Throwable t) {
                proxy.close();
                throw t;
            }
        }

        public void stopGracefully() {
            if (!isAlive()) {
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
            if (!isAlive()) {
                return;
            }
            process.destroyForcibly();
            try {
                process.waitFor(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        /** 合并读取 stdout 日志与 {@code workDir/logs/manager/*.log}。 */
        public List<String> readMergedLogLines() {
            List<String> lines = new ArrayList<>();
            appendLinesIfExists(logFile, lines);
            Path managerLogsDir = workDir.resolve("logs").resolve("manager");
            if (Files.isDirectory(managerLogsDir)) {
                try (Stream<Path> s = Files.list(managerLogsDir)) {
                    s.filter(p -> Files.isRegularFile(p) && p.getFileName().toString().endsWith(".log"))
                            .sorted(Comparator.comparing(p -> p.getFileName().toString()))
                            .forEach(p -> appendLinesIfExists(p, lines));
                } catch (IOException ignored) {
                }
            }
            return lines;
        }

        /** 增量读取自上次调用以来新增的合并日志行。 */
        public List<String> readIncrementalLogLines() {
            List<String> all = readMergedLogLines();
            if (incrementalLogLineOffset >= all.size()) {
                return List.of();
            }
            List<String> delta = new ArrayList<>(all.subList(incrementalLogLineOffset, all.size()));
            incrementalLogLineOffset = all.size();
            return delta;
        }

        /** 等待节点合并日志中出现指定文本片段（仅作辅助观测，不替代业务断言）。 */
        public void awaitLogContaining(String needle, Duration timeout) {
            ItAwait.awaitUntil(timeout, Duration.ofMillis(300), () -> {
                for (String line : readMergedLogLines()) {
                    if (line.contains(needle)) {
                        return true;
                    }
                }
                return false;
            }, "等待 TM 节点 " + name() + " 日志出现 '" + needle + "' 超时");
        }

        public String logTail(int maxLines) {
            List<String> lines = readMergedLogLines();
            if (lines.isEmpty()) {
                return "(no log file)";
            }
            int start = Math.max(0, lines.size() - maxLines);
            return String.join("\n", lines.subList(start, lines.size()));
        }

        private static void appendLinesIfExists(Path file, List<String> target) {
            if (!Files.exists(file)) {
                return;
            }
            try {
                target.addAll(Files.readAllLines(file, StandardCharsets.UTF_8));
            } catch (IOException ignored) {
            }
        }
    }
}
