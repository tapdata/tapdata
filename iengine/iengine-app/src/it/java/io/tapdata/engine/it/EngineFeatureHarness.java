package io.tapdata.engine.it;

import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.dbforge.sdk.model.DbType;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.engine.it.mock.MockTM;
import io.tapdata.testsupport.DbForgeLeasePool;
import io.tapdata.testsupport.DbForgeTestGate;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RealConnectorGate;

import java.io.File;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * 组合式引擎专项 IT 底座（对标 tapstate {@code try-with-resources} 积木风格，替代继承 16 例 {@link EngineIT}）。
 *
 * <p>典型用法（~20 行完成一条真实库引擎专项 IT）：
 * <pre>{@code
 * try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
 *     EngineFeatureHarness.DbPair pair = h.mysqlToMysql("ddl_add");
 *     pair.sourceJdbc().execute("CREATE TABLE " + pair.table() + " (id INT PRIMARY KEY, name VARCHAR(64))");
 *     TaskDto task = TaskDtoBuilder.buildMigrateTask(...);
 *     String taskId = h.prepareAndStartCdc(pair, task, fields);
 *     ...
 *     h.stopCleanly(taskId);
 * }
 * }</pre>
 */
public final class EngineFeatureHarness implements AutoCloseable {

    private EngineRuntime runtime;
    private final DirectDbVerifiers.DirectMongoVerifier externalStorageMongo;
    private final MongoTestGate.IsolatedMongoDatabase externalStorageDb;
    private final List<Runnable> cleanups = new ArrayList<>();
    private final List<String> startedTaskIds = new ArrayList<>();
    private boolean closed;

    private EngineFeatureHarness(EngineRuntime runtime, DirectDbVerifiers.DirectMongoVerifier externalStorageMongo) {
        this(runtime, externalStorageMongo, null);
    }

    private EngineFeatureHarness(
            EngineRuntime runtime,
            DirectDbVerifiers.DirectMongoVerifier externalStorageMongo,
            MongoTestGate.IsolatedMongoDatabase externalStorageDb) {
        this.runtime = runtime;
        this.externalStorageMongo = externalStorageMongo;
        this.externalStorageDb = externalStorageDb;
    }

    /** 启动纯内存零外库引擎底座（仅需 Fake-PDK，不要求配置 DBForge Key，供 346 条 Zero-DB 秒跑用例使用）。 */
    public static EngineFeatureHarness openWithoutDbForge() throws Exception {
        EngineRuntime.EngineRuntimeConfig cfg = new EngineRuntime.EngineRuntimeConfig();
        cfg.connectorJarDir = resolveConnectorDir();
        EngineRuntime rt = EngineRuntime.start(cfg);
        rt.tm().registerSyntheticJar(FakePdkHub.JAR_FILE_NAME, FakePdkHub.fakePdkJarBytes());
        return new EngineFeatureHarness(rt, null);
    }

    /** 启动使用默认 RocksDB 外存的轻量引擎专项底座。 */
    public static EngineFeatureHarness open() throws Exception {
        DbForgeTestGate.requireOrSkip(DbForgeProvisioner.enabled(), "DBForge",
                "请在 ~/.tapdata/it.env 或环境变量中配置 DBF_IT_ENDPOINT 与 DBF_IT_ADMIN_KEY。");
        EngineRuntime.EngineRuntimeConfig cfg = new EngineRuntime.EngineRuntimeConfig();
        cfg.connectorJarDir = resolveConnectorDir();
        EngineRuntime rt = EngineRuntime.start(cfg);
        rt.tm().registerSyntheticJar(FakePdkHub.JAR_FILE_NAME, FakePdkHub.fakePdkJarBytes());
        return new EngineFeatureHarness(rt, null);
    }

    /** 启动使用真实 DBForge 副本集 MongoDB 外存的引擎底座（支持同外存重启、共享挖掘与共享缓存测试）。 */
    public static EngineFeatureHarness openWithMongoExternalStorage() throws Exception {
        DbForgeTestGate.requireOrSkip(DbForgeProvisioner.enabled(), "DBForge",
                "请在 ~/.tapdata/it.env 或环境变量中配置 DBF_IT_ENDPOINT 与 DBF_IT_ADMIN_KEY。");
        DbForgeLeasePool.LeaseEndpoint extMongo = DbForgeProvisioner.acquireSlot("ext_mongo", DbType.MONGODB);
        String mongoUri = TaskFixture.mongoUri(
                extMongo.host(), extMongo.port(), extMongo.username(), extMongo.password(), extMongo.database());
        EngineRuntime.EngineRuntimeConfig cfg = new EngineRuntime.EngineRuntimeConfig();
        cfg.connectorJarDir = resolveConnectorDir();
        cfg.externalStorageType = "mongodb";
        cfg.externalStorageUri = mongoUri;
        EngineRuntime rt = EngineRuntime.start(cfg);
        rt.tm().registerSyntheticJar(FakePdkHub.JAR_FILE_NAME, FakePdkHub.fakePdkJarBytes());
        rt.tm().registerExternalStorage("507f1f77bcf86cd799439011", mongoUri);
        DirectDbVerifiers.DirectMongoVerifier extVerifier = DirectDbVerifiers.mongo(mongoUri, extMongo.database());
        return new EngineFeatureHarness(rt, extVerifier);
    }

    /** 基于 MongoTestGate 申请独立随机副本集库作为 MongoDB 外存的引擎底座（零 DBForge 依赖，关闭时自动精准删库）。 */
    public static EngineFeatureHarness openWithMongoExternalStorageWithGate() throws Exception {
        RealConnectorGate.require("mongodb");
        MongoTestGate.IsolatedMongoDatabase extDb = MongoTestGate.openReplicaSetDatabase("ext_sc");
        EngineRuntime rt = null;
        try {
            String mongoUri = MongoTestGate.withDatabase(extDb.uri(), extDb.databaseName());
            EngineRuntime.EngineRuntimeConfig cfg = new EngineRuntime.EngineRuntimeConfig();
            cfg.connectorJarDir = resolveConnectorDir();
            cfg.externalStorageType = "mongodb";
            cfg.externalStorageUri = mongoUri;
            rt = EngineRuntime.start(cfg);
            rt.tm().registerSyntheticJar(FakePdkHub.JAR_FILE_NAME, FakePdkHub.fakePdkJarBytes());
            rt.tm().registerExternalStorage("507f1f77bcf86cd799439011", mongoUri);
            DirectDbVerifiers.DirectMongoVerifier extVerifier = DirectDbVerifiers.mongo(mongoUri, extDb.databaseName());
            return new EngineFeatureHarness(rt, extVerifier, extDb);
        } catch (Throwable t) {
            if (rt != null) {
                try {
                    rt.close();
                } catch (Throwable closeErr) {
                    t.addSuppressed(closeErr);
                }
            }
            extDb.close();
            throw t;
        }
    }

    /** 返回 MongoDB 外存独立随机库名（仅在 {@link #openWithMongoExternalStorageWithGate()} 模式下非空）。 */
    public String externalStorageDatabaseName() {
        return externalStorageDb != null ? externalStorageDb.databaseName() : null;
    }

    /** 返回 MongoDB 外存完整 URI（含随机隔离库名）。 */
    public String externalStorageUri() {
        return externalStorageDb != null
                ? MongoTestGate.withDatabase(externalStorageDb.uri(), externalStorageDb.databaseName())
                : null;
    }

    public EngineRuntime runtime() {
        return runtime;
    }

    /** 返回外存 MongoDB 直连验证器（仅在 {@link #openWithMongoExternalStorage()} 模式下非空）。 */
    public DirectDbVerifiers.DirectMongoVerifier externalStorageMongo() {
        return externalStorageMongo;
    }

    /** 优雅停止当前运行中任务，并挂载同一 MockTM 与同一外存重建引擎实例（模拟生产进程重启）。 */
    public void restartWithSameStorage() throws Exception {
        for (String taskId : new ArrayList<>(startedTaskIds)) {
            stopCleanly(taskId);
        }
        this.runtime = this.runtime.restartWithSameStorage();
    }

    public MockTM tm() {
        return runtime.tm();
    }

    public String uniqueTable(String prefix) {
        return "it_" + prefix + "_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }

    public String newObjectIdHex() {
        return new org.bson.types.ObjectId().toHexString();
    }

    /** 创建零外库 Fake-PDK 源 + Fake-PDK 目标对（自动注册并随底座关闭清理）。 */
    public FakePdkPair fakePdkToFakePdk(String tablePrefix) {
        String table = uniqueTable(tablePrefix);
        FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_" + tablePrefix).withDefaultTable(table);
        FakePdkHub.Endpoint tgtEp = FakePdkHub.createEndpoint("tgt_" + tablePrefix).withDefaultTable(table);
        TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(newObjectIdHex(), srcEp.hubKey()).name("fake-src-" + table);
        TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.fakePdk(newObjectIdHex(), tgtEp.hubKey()).name("fake-tgt-" + table);
        onClose(srcEp::close);
        onClose(tgtEp::close);
        return new FakePdkPair(table, srcSpec, tgtSpec, srcEp, tgtEp);
    }

    /** 基于 MongoTestGate 申请源/目标物理隔离的副本集 MongoDB（独立随机库名，关闭时自动精准删除，绝不依赖 DBForge）。 */
    public DbPair mongoToMongoWithGate(String tablePrefix) {
        RealConnectorGate.require("mongodb");
        MongoTestGate.IsolatedMongoDatabase srcDb = MongoTestGate.openReplicaSetDatabase("src_" + tablePrefix);
        onClose(srcDb::close);
        MongoTestGate.IsolatedMongoDatabase tgtDb = MongoTestGate.openReplicaSetDatabase("tgt_" + tablePrefix);
        onClose(tgtDb::close);
        if (srcDb.databaseName().equals(tgtDb.databaseName())) {
            throw new IllegalStateException("mongoToMongoWithGate 禁止同库同表自环同步：源库与目标库同为 '"
                    + srcDb.databaseName() + "'，请使用物理隔离的独立源/目标数据库");
        }
        String srcUri = MongoTestGate.withDatabase(srcDb.uri(), srcDb.databaseName());
        String tgtUri = MongoTestGate.withDatabase(tgtDb.uri(), tgtDb.databaseName());
        String table = uniqueTable(tablePrefix);
        TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.mongodbUri(newObjectIdHex(), srcUri, srcDb.databaseName())
                .name("mongo-src-" + table);
        TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.mongodbUri(newObjectIdHex(), tgtUri, tgtDb.databaseName())
                .name("mongo-tgt-" + table);
        DirectDbVerifiers.DirectMongoVerifier srcMongo = DirectDbVerifiers.mongo(srcUri, srcDb.databaseName());
        onClose(srcMongo::close);
        DirectDbVerifiers.DirectMongoVerifier tgtMongo = DirectDbVerifiers.mongo(tgtUri, tgtDb.databaseName());
        onClose(tgtMongo::close);
        return new DbPair(table, srcSpec, tgtSpec, null, null, srcMongo, tgtMongo);
    }

    /** 基于 MongoTestGate 申请单个独立随机库作为真 MongoDB 源（供共享缓存源表使用，关闭时自动精准删除）。 */
    public MongoSourceHandle mongoSourceWithGate(String tablePrefix) {
        RealConnectorGate.require("mongodb");
        MongoTestGate.IsolatedMongoDatabase srcDb = MongoTestGate.openReplicaSetDatabase("src_" + tablePrefix);
        onClose(srcDb::close);
        String srcUri = MongoTestGate.withDatabase(srcDb.uri(), srcDb.databaseName());
        String table = uniqueTable(tablePrefix);
        TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.mongodbUri(newObjectIdHex(), srcUri, srcDb.databaseName())
                .name("mongo-src-" + table);
        DirectDbVerifiers.DirectMongoVerifier srcMongo = DirectDbVerifiers.mongo(srcUri, srcDb.databaseName());
        onClose(srcMongo::close);
        return new MongoSourceHandle(table, srcSpec, srcMongo, srcUri, srcDb.databaseName());
    }

    /** 申请三载体标准组合：DBForge MongoDB 源 + MongoDB 目标（Engine 默认文档型载体）。 */
    public DbPair mongoToMongo(String tablePrefix) {
        RealConnectorGate.require("mongodb");
        DbForgeLeasePool.LeaseEndpoint src = DbForgeProvisioner.acquireSlot("mongo_src", DbType.MONGODB);
        DbForgeLeasePool.LeaseEndpoint tgt = DbForgeProvisioner.acquireSlot("mongo_tgt", DbType.MONGODB);
        String table = uniqueTable(tablePrefix);
        TaskFixture.ConnSpec srcSpec = toMongoSpec(newObjectIdHex(), "mongo-src-" + table, src);
        TaskFixture.ConnSpec tgtSpec = toMongoSpec(newObjectIdHex(), "mongo-tgt-" + table, tgt);
        DirectDbVerifiers.DirectMongoVerifier srcMongo = DirectDbVerifiers.mongo(
                TaskFixture.mongoUri(src.host(), src.port(), src.username(), src.password(), src.database()),
                src.database());
        DirectDbVerifiers.DirectMongoVerifier tgtMongo = DirectDbVerifiers.mongo(
                TaskFixture.mongoUri(tgt.host(), tgt.port(), tgt.username(), tgt.password(), tgt.database()),
                tgt.database());
        DbPair pair = new DbPair(table, srcSpec, tgtSpec, null, null, srcMongo, tgtMongo);
        registerTableCleanup(pair);
        return pair;
    }

    /** 申请三载体标准组合：DBForge PostgreSQL 源 + PostgreSQL 目标（Engine 唯一关系型基准载体）。 */
    public DbPair postgresToPostgres(String tablePrefix) {
        RealConnectorGate.require("postgresql");
        DbForgeLeasePool.LeaseEndpoint src = DbForgeProvisioner.acquireSlot("pg_src", DbType.POSTGRESQL);
        DbForgeLeasePool.LeaseEndpoint tgt = DbForgeProvisioner.acquireSlot("pg_tgt", DbType.POSTGRESQL);
        String table = uniqueTable(tablePrefix);
        TaskFixture.ConnSpec srcSpec = toPostgresSpec(newObjectIdHex(), "pg-src-" + table, src);
        TaskFixture.ConnSpec tgtSpec = toPostgresSpec(newObjectIdHex(), "pg-tgt-" + table, tgt);
        DirectDbVerifiers.DirectJdbcVerifier srcVerifier = DirectDbVerifiers.jdbc(
                pgJdbcUrl(src), src.username(), src.password());
        DirectDbVerifiers.DirectJdbcVerifier tgtVerifier = DirectDbVerifiers.jdbc(
                pgJdbcUrl(tgt), tgt.username(), tgt.password());
        DbPair pair = new DbPair(table, srcSpec, tgtSpec, srcVerifier, tgtVerifier, null, null);
        registerTableCleanup(pair);
        return pair;
    }

    /** 申请三载体标准组合：DBForge PostgreSQL 源 + MongoDB 目标（关系型→文档型跨模型基准）。 */
    public DbPair postgresToMongo(String tablePrefix) {
        RealConnectorGate.require("postgresql", "mongodb");
        DbForgeLeasePool.LeaseEndpoint src = DbForgeProvisioner.acquireSlot("pg_src", DbType.POSTGRESQL);
        DbForgeLeasePool.LeaseEndpoint tgt = DbForgeProvisioner.acquireSlot("mongo_tgt", DbType.MONGODB);
        String table = uniqueTable(tablePrefix);
        TaskFixture.ConnSpec srcSpec = toPostgresSpec(newObjectIdHex(), "pg-src-" + table, src);
        TaskFixture.ConnSpec tgtSpec = toMongoSpec(newObjectIdHex(), "mongo-tgt-" + table, tgt);
        DirectDbVerifiers.DirectJdbcVerifier srcVerifier = DirectDbVerifiers.jdbc(
                pgJdbcUrl(src), src.username(), src.password());
        DirectDbVerifiers.DirectMongoVerifier tgtMongo = DirectDbVerifiers.mongo(
                TaskFixture.mongoUri(tgt.host(), tgt.port(), tgt.username(), tgt.password(), tgt.database()),
                tgt.database());
        DbPair pair = new DbPair(table, srcSpec, tgtSpec, srcVerifier, null, null, tgtMongo);
        registerTableCleanup(pair);
        return pair;
    }

    /** 申请三载体标准组合：DBForge MongoDB 源 + PostgreSQL 目标（文档型→关系型跨模型基准）。 */
    public DbPair mongoToPostgres(String tablePrefix) {
        RealConnectorGate.require("mongodb", "postgresql");
        DbForgeLeasePool.LeaseEndpoint src = DbForgeProvisioner.acquireSlot("mongo_src", DbType.MONGODB);
        DbForgeLeasePool.LeaseEndpoint tgt = DbForgeProvisioner.acquireSlot("pg_tgt", DbType.POSTGRESQL);
        String table = uniqueTable(tablePrefix);
        TaskFixture.ConnSpec srcSpec = toMongoSpec(newObjectIdHex(), "mongo-src-" + table, src);
        TaskFixture.ConnSpec tgtSpec = toPostgresSpec(newObjectIdHex(), "pg-tgt-" + table, tgt);
        DirectDbVerifiers.DirectMongoVerifier srcMongo = DirectDbVerifiers.mongo(
                TaskFixture.mongoUri(src.host(), src.port(), src.username(), src.password(), src.database()),
                src.database());
        DirectDbVerifiers.DirectJdbcVerifier tgtVerifier = DirectDbVerifiers.jdbc(
                pgJdbcUrl(tgt), tgt.username(), tgt.password());
        DbPair pair = new DbPair(table, srcSpec, tgtSpec, null, tgtVerifier, srcMongo, null);
        registerTableCleanup(pair);
        return pair;
    }

    /** 申请一对独立 DBForge MySQL 源 + MySQL 目标槽位（自动校验 mysql 连接器 shaded jar）。 */
    public DbPair mysqlToMysql(String tablePrefix) {
        RealConnectorGate.require("mysql");
        DbForgeLeasePool.LeaseEndpoint src = DbForgeProvisioner.acquireSlot("mysql_src", DbType.MYSQL);
        DbForgeLeasePool.LeaseEndpoint tgt = DbForgeProvisioner.acquireSlot("mysql_tgt", DbType.MYSQL);
        String table = uniqueTable(tablePrefix);
        TaskFixture.ConnSpec srcSpec = toMysqlSpec(newObjectIdHex(), "mysql-src-" + table, src);
        TaskFixture.ConnSpec tgtSpec = toMysqlSpec(newObjectIdHex(), "mysql-tgt-" + table, tgt);
        DirectDbVerifiers.DirectJdbcVerifier srcVerifier = DirectDbVerifiers.jdbc(
                mysqlJdbcUrl(src), src.username(), src.password());
        DirectDbVerifiers.DirectJdbcVerifier tgtVerifier = DirectDbVerifiers.jdbc(
                mysqlJdbcUrl(tgt), tgt.username(), tgt.password());
        DbPair pair = new DbPair(table, srcSpec, tgtSpec, srcVerifier, tgtVerifier, null);
        registerTableCleanup(pair);
        return pair;
    }

    /** 申请 DBForge MySQL 源 + PostgreSQL 目标槽位（自动校验 mysql + postgresql 连接器 shaded jar）。 */
    public DbPair mysqlToPostgres(String tablePrefix) {
        RealConnectorGate.require("mysql", "postgresql");
        DbForgeLeasePool.LeaseEndpoint src = DbForgeProvisioner.acquireSlot("mysql_src", DbType.MYSQL);
        DbForgeLeasePool.LeaseEndpoint tgt = DbForgeProvisioner.acquireSlot("pg_tgt", DbType.POSTGRESQL);
        String table = uniqueTable(tablePrefix);
        TaskFixture.ConnSpec srcSpec = toMysqlSpec(newObjectIdHex(), "mysql-src-" + table, src);
        TaskFixture.ConnSpec tgtSpec = toPostgresSpec(newObjectIdHex(), "pg-tgt-" + table, tgt);
        DirectDbVerifiers.DirectJdbcVerifier srcVerifier = DirectDbVerifiers.jdbc(
                mysqlJdbcUrl(src), src.username(), src.password());
        DirectDbVerifiers.DirectJdbcVerifier tgtVerifier = DirectDbVerifiers.jdbc(
                pgJdbcUrl(tgt), tgt.username(), tgt.password());
        DbPair pair = new DbPair(table, srcSpec, tgtSpec, srcVerifier, tgtVerifier, null);
        registerTableCleanup(pair);
        return pair;
    }

    /** 申请 DBForge MySQL 源 + MongoDB 目标槽位（自动校验 mysql + mongodb 连接器 shaded jar）。 */
    public DbPair mysqlToMongo(String tablePrefix) {
        RealConnectorGate.require("mysql", "mongodb");
        DbForgeLeasePool.LeaseEndpoint src = DbForgeProvisioner.acquireSlot("mysql_src", DbType.MYSQL);
        DbForgeLeasePool.LeaseEndpoint tgt = DbForgeProvisioner.acquireSlot("mongo_tgt", DbType.MONGODB);
        String table = uniqueTable(tablePrefix);
        TaskFixture.ConnSpec srcSpec = toMysqlSpec(newObjectIdHex(), "mysql-src-" + table, src);
        TaskFixture.ConnSpec tgtSpec = toMongoSpec(newObjectIdHex(), "mongo-tgt-" + table, tgt);
        DirectDbVerifiers.DirectJdbcVerifier srcVerifier = DirectDbVerifiers.jdbc(
                mysqlJdbcUrl(src), src.username(), src.password());
        DirectDbVerifiers.DirectMongoVerifier tgtMongo = DirectDbVerifiers.mongo(
                TaskFixture.mongoUri(tgt.host(), tgt.port(), tgt.username(), tgt.password(), tgt.database()),
                tgt.database());
        DbPair pair = new DbPair(table, srcSpec, tgtSpec, srcVerifier, null, tgtMongo);
        registerTableCleanup(pair);
        return pair;
    }

    /** 申请 DBForge PostgreSQL 源 + MySQL 目标槽位（支持视图轮询/分区表/逻辑复制测试）。 */
    public DbPair postgresToMysql(String tablePrefix) {
        RealConnectorGate.require("postgresql", "mysql");
        DbForgeLeasePool.LeaseEndpoint src = DbForgeProvisioner.acquireSlot("pg_src", DbType.POSTGRESQL);
        DbForgeLeasePool.LeaseEndpoint tgt = DbForgeProvisioner.acquireSlot("mysql_tgt", DbType.MYSQL);
        String table = uniqueTable(tablePrefix);
        TaskFixture.ConnSpec srcSpec = toPostgresSpec(newObjectIdHex(), "pg-src-" + table, src);
        TaskFixture.ConnSpec tgtSpec = toMysqlSpec(newObjectIdHex(), "mysql-tgt-" + table, tgt);
        DirectDbVerifiers.DirectJdbcVerifier srcVerifier = DirectDbVerifiers.jdbc(
                pgJdbcUrl(src), src.username(), src.password());
        DirectDbVerifiers.DirectJdbcVerifier tgtVerifier = DirectDbVerifiers.jdbc(
                mysqlJdbcUrl(tgt), tgt.username(), tgt.password());
        DbPair pair = new DbPair(table, srcSpec, tgtSpec, srcVerifier, tgtVerifier, null);
        registerTableCleanup(pair);
        return pair;
    }

    /** 预置 Fake-PDK 表模型、提交任务并等待进入 {@code CDC} 增量阶段。 */
    public String prepareAndStartCdc(FakePdkPair pair, TaskDto taskDto, List<Field> fields) {
        return prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), taskDto,
                List.of(TaskFixture.TableModelSpec.table(pair.table(), fields)));
    }

    /** 轮询等待 MongoDB 目标集合文档数达到预期值。 */
    public static void awaitMongoCount(
            DirectDbVerifiers.DirectMongoVerifier verifier, String collection, long expected, Duration timeout) {
        ItAwait.awaitUntil(timeout, Duration.ofMillis(200),
                () -> verifier.count(collection) == expected,
                "Mongo 目标集合 " + collection + " 文档数应达到 " + expected);
    }

    /** 预置自定义表模型、提交任务并等待进入 {@code CDC} 增量阶段。 */
    public String prepareAndStartCdc(DbPair pair, TaskDto taskDto, List<Field> fields) {
        return prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), taskDto,
                List.of(TaskFixture.TableModelSpec.table(pair.table(), fields)));
    }

    public String prepareAndStartCdc(
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            TaskDto taskDto,
            List<TaskFixture.TableModelSpec> tableSpecs) {
        TaskFixture.prepareCustom(
                runtime, taskDto, List.of(sourceSpec, targetSpec), Map.of(TaskDtoBuilder.SOURCE_NODE_ID, tableSpecs));
        String taskId = runtime.submitTask(taskDto);
        startedTaskIds.add(taskId);
        runtime.awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
        runtime.awaitSyncStage(taskId, "CDC", 120);
        return taskId;
    }

    /** 优雅停止任务并严格校验进入 {@code stop/stopped} 终态（红线 #8：绝不放行 {@code error/runError} 态）。 */
    public void stopCleanly(String taskId) {
        String current = runtime.getTaskStatus(taskId);
        if (TaskDto.STATUS_ERROR.equals(current) || "runError".equals(current)) {
            startedTaskIds.remove(taskId);
            throw new AssertionError("任务 " + taskId + " 在优雅停机前已进入异常终态 " + current
                    + "，errorEvents=" + runtime.tm().getErrorEvents(taskId));
        }
        if (TaskDto.STATUS_STOP.equals(current) || "stopped".equals(current)) {
            startedTaskIds.remove(taskId);
            return;
        }
        runtime.requestStopTask(taskId);
        runtime.awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");
        startedTaskIds.remove(taskId);
    }

    /** 仅用于负例测试的 {@code finally} 兜底清理：若任务尚未进入终态则请求停机避免后台泄漏。 */
    public void stopIfRunning(String taskId) {
        if (taskId == null) {
            return;
        }
        String current = runtime.getTaskStatus(taskId);
        if (current == null
                || TaskDto.STATUS_ERROR.equals(current)
                || "runError".equals(current)
                || TaskDto.STATUS_STOP.equals(current)
                || "stopped".equals(current)
                || TaskDto.STATUS_COMPLETE.equals(current)) {
            startedTaskIds.remove(taskId);
            return;
        }
        runtime.requestStopTask(taskId);
        runtime.awaitTaskStatus(taskId, 30, TaskDto.STATUS_STOP, "stopped", TaskDto.STATUS_ERROR, "runError", TaskDto.STATUS_COMPLETE);
        startedTaskIds.remove(taskId);
    }

    /** 等待负例任务进入 {@code error/runError} 终态。 */
    public Map<String, Object> awaitTaskError(String taskId, long timeoutSeconds) {
        Map<String, Object> task = runtime.awaitTaskStatus(taskId, timeoutSeconds, TaskDto.STATUS_ERROR, "runError");
        startedTaskIds.remove(taskId);
        return task;
    }

    /** 轮询等待任务在 MockTM 中落入至少一条 errorEvents 记录。 */
    public List<Map<String, Object>> awaitErrorEvents(String taskId, Duration timeout) {
        return ItAwait.awaitValue(timeout, Duration.ofMillis(200),
                () -> runtime.tm().getErrorEvents(taskId),
                events -> events != null && !events.isEmpty(),
                "任务 " + taskId + " 应上报至少一条 errorEvent");
    }

    /** 记录手工提交的 taskId 以便 harness.close() 兜底停止。 */
    public void trackTask(String taskId) {
        if (taskId != null && !startedTaskIds.contains(taskId)) {
            startedTaskIds.add(taskId);
        }
    }

    /** 轮询等待 JDBC 目标表行数达到预期值。 */
    public static void awaitRowCount(
            DirectDbVerifiers.DirectJdbcVerifier verifier, String table, long expected, Duration timeout) {
        ItAwait.awaitUntil(timeout, Duration.ofMillis(300), () -> {
            try {
                return verifier.tableExists(table) && verifier.count(table) == expected;
            } catch (SQLException e) {
                return false;
            }
        }, "目标表 " + table + " 行数应达到 " + expected);
    }

    /** 轮询等待 JDBC 目标表指定主键行的部分列精确匹配预期值。 */
    public static void awaitRowEquals(
            DirectDbVerifiers.DirectJdbcVerifier verifier,
            String table,
            String pkCol,
            Object pkVal,
            Map<String, Object> expectedColumns,
            Duration timeout) {
        ItAwait.awaitNoThrow(timeout, Duration.ofMillis(300), () -> {
            try {
                Map<String, Object> row = verifier.queryRowByPk(table, pkCol, pkVal);
                if (row == null) {
                    throw new AssertionError("目标表 " + table + " 未找到主键行 " + pkCol + "=" + pkVal);
                }
                for (Map.Entry<String, Object> e : expectedColumns.entrySet()) {
                    if (!containsCaseInsensitive(row, e.getKey())) {
                        throw new AssertionError("目标表 " + table + " 缺少预期列 '" + e.getKey() + "'，实际列=" + row.keySet());
                    }
                    Object actual = findCaseInsensitive(row, e.getKey());
                    if (e.getValue() == null) {
                        if (actual != null) {
                            throw new AssertionError("列 " + e.getKey() + " 预期 null，实际=" + actual);
                        }
                    } else if (actual == null || !String.valueOf(e.getValue()).equals(String.valueOf(actual))) {
                        throw new AssertionError("列 " + e.getKey() + " 预期=" + e.getValue() + "，实际=" + actual);
                    }
                }
            } catch (SQLException e) {
                throw new AssertionError("查询目标表失败: " + e.getMessage(), e);
            }
        }, "等待目标表 " + table + " 主键 " + pkVal + " 收敛至 " + expectedColumns);
    }

    public void onClose(Runnable cleanup) {
        cleanups.add(cleanup);
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        Throwable failure = null;
        for (String taskId : new ArrayList<>(startedTaskIds)) {
            try {
                stopIfRunning(taskId);
            } catch (Throwable t) {
                failure = recordFailure(failure, t);
            }
        }
        startedTaskIds.clear();
        try {
            runtime.close();
        } catch (Throwable t) {
            failure = recordFailure(failure, t);
        }
        for (int i = cleanups.size() - 1; i >= 0; i--) {
            try {
                cleanups.get(i).run();
            } catch (Throwable t) {
                failure = recordFailure(failure, t);
            }
        }
        cleanups.clear();
        if (externalStorageMongo != null) {
            try {
                externalStorageMongo.close();
            } catch (Throwable t) {
                failure = recordFailure(failure, t);
            }
        }
        if (externalStorageDb != null) {
            try {
                externalStorageDb.close();
            } catch (Throwable t) {
                failure = recordFailure(failure, t);
            }
        }
        if (failure != null) {
            if (failure instanceof RuntimeException re) {
                throw re;
            }
            throw new IllegalStateException("EngineFeatureHarness 资源清理失败", failure);
        }
    }

    private static Throwable recordFailure(Throwable existing, Throwable next) {
        if (existing == null) {
            return next;
        }
        existing.addSuppressed(next);
        return existing;
    }

    private void registerTableCleanup(DbPair pair) {
        onClose(() -> {
            if (pair.sourceJdbc() != null) {
                pair.sourceJdbc().dropTableIfExists(pair.table());
            }
            if (pair.targetJdbc() != null) {
                pair.targetJdbc().dropTableIfExists(pair.table());
            }
            if (pair.sourceMongo() != null) {
                pair.sourceMongo().dropCollection(pair.table());
                pair.sourceMongo().close();
            }
            if (pair.targetMongo() != null) {
                pair.targetMongo().dropCollection(pair.table());
                pair.targetMongo().close();
            }
        });
    }

    private static File resolveConnectorDir() {
        Path dir = RealConnectorGate.resolvePreferredJarDir();
        return dir != null ? dir.toFile() : new File(System.getProperty("user.home"), ".m2/repository/io/tapdata");
    }

    private static TaskFixture.ConnSpec toMysqlSpec(String id, String name, DbForgeLeasePool.LeaseEndpoint ep) {
        return TaskFixture.ConnSpec.mysql(id, ep.host(), ep.port(), ep.username(), ep.password(), ep.database()).name(name);
    }

    private static TaskFixture.ConnSpec toPostgresSpec(String id, String name, DbForgeLeasePool.LeaseEndpoint ep) {
        String schema = (ep.schema() != null && !ep.schema().isBlank()) ? ep.schema() : "public";
        return TaskFixture.ConnSpec.postgresql(id, ep.host(), ep.port(), ep.username(), ep.password(), ep.database(), schema).name(name);
    }

    private static TaskFixture.ConnSpec toMongoSpec(String id, String name, DbForgeLeasePool.LeaseEndpoint ep) {
        return TaskFixture.ConnSpec.mongodb(id, ep.host(), ep.port(), ep.username(), ep.password(), ep.database()).name(name);
    }

    private static String mysqlJdbcUrl(DbForgeLeasePool.LeaseEndpoint ep) {
        return "jdbc:mysql://" + ep.host() + ":" + ep.port() + "/" + ep.database()
                + "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC";
    }

    private static String pgJdbcUrl(DbForgeLeasePool.LeaseEndpoint ep) {
        return "jdbc:postgresql://" + ep.host() + ":" + ep.port() + "/" + ep.database();
    }

    private static boolean containsCaseInsensitive(Map<String, Object> row, String col) {
        if (row.containsKey(col)) {
            return true;
        }
        for (String key : row.keySet()) {
            if (key != null && key.equalsIgnoreCase(col)) {
                return true;
            }
        }
        return false;
    }

    private static Object findCaseInsensitive(Map<String, Object> row, String col) {
        if (row.containsKey(col)) {
            return row.get(col);
        }
        for (Map.Entry<String, Object> e : row.entrySet()) {
            if (e.getKey() != null && e.getKey().equalsIgnoreCase(col)) {
                return e.getValue();
            }
        }
        return null;
    }

    /** 一次专项用例的源/目标双库句柄（同时支持 JDBC 与 MongoDB 双端直连断言）。 */
    public record DbPair(
            String table,
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            DirectDbVerifiers.DirectJdbcVerifier sourceJdbc,
            DirectDbVerifiers.DirectJdbcVerifier targetJdbc,
            DirectDbVerifiers.DirectMongoVerifier sourceMongo,
            DirectDbVerifiers.DirectMongoVerifier targetMongo) {

        /** 兼容旧版 6 参构造器。 */
        public DbPair(
                String table,
                TaskFixture.ConnSpec sourceSpec,
                TaskFixture.ConnSpec targetSpec,
                DirectDbVerifiers.DirectJdbcVerifier sourceJdbc,
                DirectDbVerifiers.DirectJdbcVerifier targetJdbc,
                DirectDbVerifiers.DirectMongoVerifier targetMongo) {
            this(table, sourceSpec, targetSpec, sourceJdbc, targetJdbc, null, targetMongo);
        }
    }

    /** 一次零外库 Fake-PDK 专项用例的源/目标句柄。 */
    public record FakePdkPair(
            String table,
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            FakePdkHub.Endpoint source,
            FakePdkHub.Endpoint target) {
    }

    /** 单个独立隔离副本集 MongoDB 源句柄（供共享缓存源表等场景使用）。 */
    public record MongoSourceHandle(
            String table,
            TaskFixture.ConnSpec sourceSpec,
            DirectDbVerifiers.DirectMongoVerifier sourceMongo,
            String uri,
            String database) {
    }
}
