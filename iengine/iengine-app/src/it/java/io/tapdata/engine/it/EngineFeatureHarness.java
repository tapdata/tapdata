package io.tapdata.engine.it;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.constant.StringCompression;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.dbforge.sdk.model.DbType;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.engine.it.mock.MockTM;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.entity.utils.ObjectSerializable;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.testsupport.DbForgeLeasePool;
import io.tapdata.testsupport.DbForgeTestGate;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RealConnectorGate;
import org.apache.commons.codec.binary.Base64;
import org.apache.commons.lang3.StringUtils;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonTimestamp;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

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

    private static final ObjectMapper JSON_MAPPER = new ObjectMapper();
    private static final String COMPRESS_V2_PREFIX = "_v2_tap_zip_";
    private static final Pattern PG_LSN_PATTERN = Pattern.compile("\"lsn\"\\s*:\\s*(\\d+)");
    private static final Pattern MONGO_RESUME_TOKEN_HEX_PATTERN = Pattern.compile("82[0-9A-Fa-f]{18,}");
    private static final Pattern PG_SLOT_NAME_LOG_PATTERN = Pattern.compile("slotName:([A-Za-z0-9_]+)");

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
        DbForgeTestGate.requireOrSkip(DbForgeTestGate.isDbForgeConfigured(), "DBForge",
                "请在 ~/.tapdata/it.env 或环境变量中配置 DBF_IT_ENDPOINT 与 DBF_IT_ADMIN_KEY。");
        EngineRuntime.EngineRuntimeConfig cfg = new EngineRuntime.EngineRuntimeConfig();
        cfg.connectorJarDir = resolveConnectorDir();
        EngineRuntime rt = EngineRuntime.start(cfg);
        rt.tm().registerSyntheticJar(FakePdkHub.JAR_FILE_NAME, FakePdkHub.fakePdkJarBytes());
        return new EngineFeatureHarness(rt, null);
    }

    /** 启动使用真实 DBForge 副本集 MongoDB 外存的引擎底座（支持同外存重启、共享挖掘与共享缓存测试）。 */
    public static EngineFeatureHarness openWithMongoExternalStorage() throws Exception {
        DbForgeTestGate.requireOrSkip(DbForgeTestGate.isDbForgeConfigured(), "DBForge",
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

    /** 基于 MongoTestGate / DBForge 申请源/目标物理隔离的副本集 MongoDB（本地已配置 MongoTestGate 时优先走本地独立随机库并严禁同库自环，否则回退 DBForge 双槽位）。 */
    public DbPair mongoToMongoWithGate(String tablePrefix) {
        if (DbForgeTestGate.isDbForgeConfigured() && !MongoTestGate.probeConfigured().isPresent()) {
            return mongoToMongo(tablePrefix);
        }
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

    /** 申请真 MongoDB 源 + Fake-PDK 目标混合对（服务需目标特殊能力如 ProcessControlFunction 的真库端到端用例）。 */
    public MongoToFakePdkPair mongoToFakePdkWithGate(String tablePrefix) {
        RealConnectorGate.require("mongodb");
        String table = uniqueTable(tablePrefix);
        FakePdkHub.Endpoint tgtEp = FakePdkHub.createEndpoint("tgt_" + tablePrefix).withDefaultTable(table);
        onClose(tgtEp::close);
        TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.fakePdk(newObjectIdHex(), tgtEp.hubKey()).name("fake-tgt-" + table);
        if (DbForgeTestGate.isDbForgeConfigured() && !MongoTestGate.probeConfigured().isPresent()) {
            DbForgeLeasePool.LeaseEndpoint src = DbForgeProvisioner.acquireSlot("mongo_src", DbType.MONGODB);
            TaskFixture.ConnSpec srcSpec = toMongoSpec(newObjectIdHex(), "mongo-src-" + table, src);
            DirectDbVerifiers.DirectMongoVerifier srcMongo = DirectDbVerifiers.mongo(
                    TaskFixture.mongoUri(src.host(), src.port(), src.username(), src.password(), src.database()),
                    src.database());
            onClose(() -> {
                srcMongo.dropCollection(table);
                srcMongo.close();
            });
            return new MongoToFakePdkPair(table, srcSpec, tgtSpec, srcMongo, tgtEp);
        }
        MongoTestGate.IsolatedMongoDatabase srcDb = MongoTestGate.openReplicaSetDatabase("src_" + tablePrefix);
        onClose(srcDb::close);
        String srcUri = MongoTestGate.withDatabase(srcDb.uri(), srcDb.databaseName());
        TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.mongodbUri(newObjectIdHex(), srcUri, srcDb.databaseName())
                .name("mongo-src-" + table);
        DirectDbVerifiers.DirectMongoVerifier srcMongo = DirectDbVerifiers.mongo(srcUri, srcDb.databaseName());
        onClose(srcMongo::close);
        return new MongoToFakePdkPair(table, srcSpec, tgtSpec, srcMongo, tgtEp);
    }

    /** 申请 Fake-PDK 源 + 真 MongoDB 目标混合对（服务需源特殊能力如 StreamReadOneByOneFunction 落真库端到端用例）。 */
    public FakePdkToMongoPair fakePdkToMongoWithGate(String tablePrefix) {
        RealConnectorGate.require("mongodb");
        String table = uniqueTable(tablePrefix);
        FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_" + tablePrefix).withDefaultTable(table);
        onClose(srcEp::close);
        TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(newObjectIdHex(), srcEp.hubKey()).name("fake-src-" + table);
        if (DbForgeTestGate.isDbForgeConfigured() && !MongoTestGate.probeConfigured().isPresent()) {
            DbForgeLeasePool.LeaseEndpoint tgt = DbForgeProvisioner.acquireSlot("mongo_tgt", DbType.MONGODB);
            TaskFixture.ConnSpec tgtSpec = toMongoSpec(newObjectIdHex(), "mongo-tgt-" + table, tgt);
            DirectDbVerifiers.DirectMongoVerifier tgtMongo = DirectDbVerifiers.mongo(
                    TaskFixture.mongoUri(tgt.host(), tgt.port(), tgt.username(), tgt.password(), tgt.database()),
                    tgt.database());
            onClose(() -> {
                tgtMongo.dropCollection(table);
                tgtMongo.close();
            });
            return new FakePdkToMongoPair(table, srcSpec, tgtSpec, srcEp, tgtMongo);
        }
        MongoTestGate.IsolatedMongoDatabase tgtDb = MongoTestGate.openReplicaSetDatabase("tgt_" + tablePrefix);
        onClose(tgtDb::close);
        String tgtUri = MongoTestGate.withDatabase(tgtDb.uri(), tgtDb.databaseName());
        TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.mongodbUri(newObjectIdHex(), tgtUri, tgtDb.databaseName())
                .name("mongo-tgt-" + table);
        DirectDbVerifiers.DirectMongoVerifier tgtMongo = DirectDbVerifiers.mongo(tgtUri, tgtDb.databaseName());
        onClose(tgtMongo::close);
        return new FakePdkToMongoPair(table, srcSpec, tgtSpec, srcEp, tgtMongo);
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
        return postgresToPostgres("pg_src", "pg_tgt", tablePrefix);
    }

    /** 申请指定槽位名的独立 PostgreSQL 源 + 目标对（用于同用例并发隔离）。 */
    public DbPair postgresToPostgres(String srcSlot, String tgtSlot, String tablePrefix) {
        RealConnectorGate.require("postgresql");
        DbForgeLeasePool.LeaseEndpoint src = DbForgeProvisioner.acquireSlot(srcSlot, DbType.POSTGRESQL);
        DbForgeLeasePool.LeaseEndpoint tgt = DbForgeProvisioner.acquireSlot(tgtSlot, DbType.POSTGRESQL);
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

    /** 预置自定义表模型并按指定源节点 ID 隔离 {@code PdkStateMap}（避免同库多任务复用复制槽状态），提交任务并等待进入 {@code CDC}。 */
    public String prepareAndStartCdc(DbPair pair, TaskDto taskDto, List<Field> fields, String sourceNodeId) {
        return prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), taskDto,
                List.of(TaskFixture.TableModelSpec.table(pair.table(), fields)), sourceNodeId);
    }

    public String prepareAndStartCdc(
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            TaskDto taskDto,
            List<TaskFixture.TableModelSpec> tableSpecs) {
        return prepareAndStartCdc(sourceSpec, targetSpec, taskDto, tableSpecs, TaskDtoBuilder.SOURCE_NODE_ID);
    }

    public String prepareAndStartCdc(
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            TaskDto taskDto,
            List<TaskFixture.TableModelSpec> tableSpecs,
            String sourceNodeId) {
        String effectiveSourceId = StringUtils.isNotBlank(sourceNodeId) ? sourceNodeId : TaskDtoBuilder.SOURCE_NODE_ID;
        if (!TaskDtoBuilder.SOURCE_NODE_ID.equals(effectiveSourceId)) {
            Node<?> srcNode = TaskDtoBuilder.findNode(taskDto, TaskDtoBuilder.SOURCE_NODE_ID);
            srcNode.setId(effectiveSourceId);
            for (Edge edge : taskDto.getDag().getEdges()) {
                if (TaskDtoBuilder.SOURCE_NODE_ID.equals(edge.getSource())) {
                    edge.setSource(effectiveSourceId);
                }
            }
            if (taskDto.getSyncPoints() != null) {
                for (TaskDto.SyncPoint sp : taskDto.getSyncPoints()) {
                    if (sp != null && TaskDtoBuilder.SOURCE_NODE_ID.equals(sp.getNodeId())) {
                        sp.setNodeId(effectiveSourceId);
                    }
                }
            }
            taskDto.setDag(DAG.build(taskDto.getDag().toDag()));
        }
        TaskFixture.prepareCustom(
                runtime, taskDto, List.of(sourceSpec, targetSpec), Map.of(effectiveSourceId, tableSpecs));
        String taskId = runtime.submitTask(taskDto);
        startedTaskIds.add(taskId);
        runtime.awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
        runtime.awaitSyncStage(taskId, "CDC", 120);
        return taskId;
    }

    /** 优雅停止任务并严格校验进入 {@code stop/stopped} 终态（红线 #8：已进入 {@code error/runError} 时立即失败，绝不静默放行）。 */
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

    /**
     * 仅用于负例测试的 {@code finally} 兜底清理：若任务尚未进入终态（{@code error/runError/stop/stopped/complete}），
     * 主动请求停机并等待退出，防止超时或断言提前失败时后台任务泄漏（不替代正向测试的 {@link #stopCleanly(String)}）。
     */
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
                || TaskDto.STATUS_COMPLETE.equals(current)
                || TaskDto.STATUS_SCHEDULE_FAILED.equals(current)
                || TaskDto.STATUS_EDIT.equals(current)) {
            startedTaskIds.remove(taskId);
            return;
        }
        try {
            runtime.requestStopTask(taskId);
            runtime.awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped", TaskDto.STATUS_ERROR, "runError", TaskDto.STATUS_COMPLETE);
        } finally {
            startedTaskIds.remove(taskId);
        }
    }

    /** 等待负例任务进入错误终态（兼容引擎上报 {@code error} 与 {@code runError}）。 */
    public Map<String, Object> awaitTaskError(String taskId, long timeoutSeconds) {
        Map<String, Object> task = runtime.awaitTaskStatus(taskId, timeoutSeconds, TaskDto.STATUS_ERROR, "runError");
        startedTaskIds.remove(taskId);
        return task;
    }

    /** 轮询等待目标任务的 {@code errorEvents} 列表非空并返回快照。 */
    public List<Map<String, Object>> awaitErrorEvents(String taskId, Duration timeout) {
        return ItAwait.awaitValue(timeout, Duration.ofMillis(100),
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

    /** 解析单边任务最新 {@code syncProgress} 中的原始 {@code streamOffset} 编码字符串（无则返回 {@code null}，多边须显式指定节点对）。 */
    public static String extractLatestStreamOffset(MockTM mockTM, String taskId) {
        Map<String, Object> task = mockTM.findById(EngineRuntime.TASK_COLLECTION, taskId);
        if (task == null) {
            return null;
        }
        Object rawProgress = task.get("syncProgress");
        if (!(rawProgress instanceof Map<?, ?> progressMap)) {
            return null;
        }
        if (progressMap.size() > 1) {
            throw new IllegalStateException("Task " + taskId + " has " + progressMap.size()
                    + " syncProgress node pairs " + progressMap.keySet()
                    + "; call extractStreamOffset(mockTM, taskId, sourceNodeId, targetNodeId) explicitly");
        }
        for (Map.Entry<?, ?> entry : progressMap.entrySet()) {
            return parseStreamOffsetFromProgressValue(taskId, String.valueOf(entry.getKey()), entry.getValue());
        }
        return null;
    }

    /** 按精确 {@code (sourceNodeId, targetNodeId)} 节点对提取最新 {@code syncProgress} 中的原始 {@code streamOffset} 编码字符串。 */
    public static String extractStreamOffset(MockTM mockTM, String taskId, String sourceNodeId, String targetNodeId) {
        Map<String, Object> task = mockTM.findById(EngineRuntime.TASK_COLLECTION, taskId);
        if (task == null) {
            return null;
        }
        Object rawProgress = task.get("syncProgress");
        if (!(rawProgress instanceof Map<?, ?> progressMap)) {
            return null;
        }
        for (Map.Entry<?, ?> entry : progressMap.entrySet()) {
            String key = String.valueOf(entry.getKey());
            if (matchesNodePairKey(key, sourceNodeId, targetNodeId)) {
                return parseStreamOffsetFromProgressValue(taskId, key, entry.getValue());
            }
        }
        return null;
    }

    private static boolean matchesNodePairKey(String key, String sourceNodeId, String targetNodeId) {
        if (key == null || sourceNodeId == null || targetNodeId == null) {
            return false;
        }
        try {
            JsonNode arr = JSON_MAPPER.readTree(key);
            if (arr != null && arr.isArray() && arr.size() == 2) {
                return sourceNodeId.equals(arr.get(0).asText()) && targetNodeId.equals(arr.get(1).asText());
            }
        } catch (Exception ignored) {
            // fallback to comma-separated format if key is not JSON array
        }
        return (sourceNodeId + "," + targetNodeId).equals(key);
    }

    private static String parseStreamOffsetFromProgressValue(String taskId, String pairKey, Object rawValue) {
        if (rawValue == null) {
            return null;
        }
        try {
            JsonNode node = JSON_MAPPER.readTree(String.valueOf(rawValue));
            JsonNode offsetNode = node.get("streamOffset");
            if (offsetNode != null && !offsetNode.isNull() && StringUtils.isNotBlank(offsetNode.asText())) {
                return offsetNode.asText();
            }
            return null;
        } catch (Exception e) {
            throw new IllegalStateException("Malformed syncProgress JSON for task " + taskId
                    + ", pairKey=" + pairKey + ", raw=" + rawValue, e);
        }
    }

    /** 将编码态（含可选 {@code _v2_tap_zip_} 压缩与 {@code _tap_encode_} 前缀）的 {@code streamOffset} 还原为原始序列化字节。 */
    public static byte[] decodeStreamOffsetBytes(String encodedOffset) {
        if (StringUtils.isBlank(encodedOffset)) {
            return null;
        }
        String raw = encodedOffset;
        if (raw.startsWith(COMPRESS_V2_PREFIX)) {
            try {
                raw = StringCompression.uncompressV2(raw.substring(COMPRESS_V2_PREFIX.length()));
            } catch (Exception e) {
                throw new IllegalStateException("Failed to uncompressV2 streamOffset", e);
            }
        }
        if (raw.startsWith(PdkUtil.ENCODE_PREFIX)) {
            raw = StringUtils.removeStart(raw, PdkUtil.ENCODE_PREFIX);
        }
        return Base64.decodeBase64(raw.replace("\r\n", ""));
    }

    /** 解码纯 JDK 类型的编码态 {@code streamOffset}（自动支持 {@code _v2_tap_zip_} 压缩，如 Fake-PDK 的 {@code Map("seq", N)}）。 */
    public static Object decodeJdkStreamOffset(String encodedOffset) {
        byte[] bytes = decodeStreamOffsetBytes(encodedOffset);
        if (bytes == null) {
            return null;
        }
        return InstanceFactory.instance(ObjectSerializable.class)
                .toObject(bytes, new ObjectSerializable.ToObjectOptions()
                        .classLoader(EngineFeatureHarness.class.getClassLoader()), true);
    }

    /** 按精确节点对解码 Fake-PDK {@code streamOffset} 中的单调递增 {@code seq}（无则返回 {@code null}）。 */
    public static Long extractFakePdkStreamSeq(MockTM mockTM, String taskId, String sourceNodeId, String targetNodeId) {
        String encoded = extractStreamOffset(mockTM, taskId, sourceNodeId, targetNodeId);
        return extractFakePdkStreamSeq(encoded);
    }

    /** 解码单边 Fake-PDK {@code streamOffset} 中的单调递增 {@code seq}（无则返回 {@code null}）。 */
    public static Long extractFakePdkStreamSeq(MockTM mockTM, String taskId) {
        return extractFakePdkStreamSeq(extractLatestStreamOffset(mockTM, taskId));
    }

    public static Long extractFakePdkStreamSeq(String encodedOffset) {
        if (StringUtils.isBlank(encodedOffset)) {
            return null;
        }
        Object decoded = decodeJdkStreamOffset(encodedOffset);
        if (decoded instanceof Map<?, ?> m && m.get("seq") instanceof Number n) {
            return n.longValue();
        }
        return null;
    }

    /** 按精确节点对解码 PostgreSQL {@code streamOffset} 中真实的单调 WAL {@code lsn} 数值（初始空位点返回 {@code null}）。 */
    public static Long extractPgStreamLsn(MockTM mockTM, String taskId, String sourceNodeId, String targetNodeId) {
        return extractPgStreamLsn(extractStreamOffset(mockTM, taskId, sourceNodeId, targetNodeId));
    }

    /** 解码单边 PostgreSQL {@code streamOffset} 中真实的单调 WAL {@code lsn} 数值（初始空位点返回 {@code null}）。 */
    public static Long extractPgStreamLsn(MockTM mockTM, String taskId) {
        return extractPgStreamLsn(extractLatestStreamOffset(mockTM, taskId));
    }

    public static Long extractPgStreamLsn(String encodedOffset) {
        byte[] bytes = decodeStreamOffsetBytes(encodedOffset);
        if (bytes == null) {
            return null;
        }
        String text = new String(bytes, StandardCharsets.ISO_8859_1);
        Matcher m = PG_LSN_PATTERN.matcher(text);
        if (m.find()) {
            return Long.parseUnsignedLong(m.group(1));
        }
        return null;
    }

    /**
     * 解码后的 MongoDB Change Stream 位点（从 KeyString v1 {@code _data} 十六进制提取 64 位单调 {@code (clusterTimeSeconds, inc)}）。
     */
    public record MongoStreamPosition(long clusterTimeSeconds, long clusterTimeInc, String resumeTokenHex)
            implements Comparable<MongoStreamPosition> {

        @Override
        public int compareTo(MongoStreamPosition other) {
            int cmp = Long.compareUnsigned(this.clusterTimeSeconds, other.clusterTimeSeconds);
            if (cmp != 0) {
                return cmp;
            }
            return Long.compareUnsigned(this.clusterTimeInc, other.clusterTimeInc);
        }

        public int compareToTimestamp(BsonTimestamp ts) {
            int cmp = Long.compareUnsigned(this.clusterTimeSeconds, Integer.toUnsignedLong(ts.getTime()));
            if (cmp != 0) {
                return cmp;
            }
            return Long.compareUnsigned(this.clusterTimeInc, Integer.toUnsignedLong(ts.getInc()));
        }
    }

    /** 按精确节点对解码 MongoDB {@code streamOffset} 中真实的 Change Stream {@code resumeToken} 单调位置。 */
    public static MongoStreamPosition extractMongoStreamPosition(
            MockTM mockTM, String taskId, String sourceNodeId, String targetNodeId) {
        return extractMongoStreamPosition(extractStreamOffset(mockTM, taskId, sourceNodeId, targetNodeId));
    }

    /** 解码单边 MongoDB {@code streamOffset} 中真实的 Change Stream {@code resumeToken} 单调位置。 */
    public static MongoStreamPosition extractMongoStreamPosition(MockTM mockTM, String taskId) {
        return extractMongoStreamPosition(extractLatestStreamOffset(mockTM, taskId));
    }

    public static MongoStreamPosition extractMongoStreamPosition(String encodedOffset) {
        byte[] bytes = decodeStreamOffsetBytes(encodedOffset);
        if (bytes == null) {
            return null;
        }
        String tokenHex = null;
        try {
            Object decoded = InstanceFactory.instance(ObjectSerializable.class)
                    .toObject(bytes, new ObjectSerializable.ToObjectOptions()
                            .classLoader(EngineFeatureHarness.class.getClassLoader()), true);
            if (decoded instanceof BsonDocument doc && doc.get("_data") instanceof BsonString bs) {
                tokenHex = bs.getValue();
            } else if (decoded instanceof Map<?, ?> map && map.get("_data") != null) {
                tokenHex = String.valueOf(map.get("_data"));
            }
        } catch (Exception ignored) {
            // Connector-specific offset class (e.g. MongodbStreamOffset) may live in connector classloader
        }
        if (tokenHex == null) {
            String text = new String(bytes, StandardCharsets.ISO_8859_1);
            Matcher m = MONGO_RESUME_TOKEN_HEX_PATTERN.matcher(text);
            if (m.find()) {
                tokenHex = m.group(0);
            }
        }
        if (tokenHex == null) {
            return null;
        }
        String upper = tokenHex.toUpperCase(Locale.ROOT);
        if (!upper.startsWith("82") || upper.length() < 18) {
            throw new IllegalStateException("Unexpected MongoDB resumeToken _data hex format: " + tokenHex);
        }
        long seconds = Long.parseUnsignedLong(upper.substring(2, 10), 16);
        long inc = Long.parseUnsignedLong(upper.substring(10, 18), 16);
        return new MongoStreamPosition(seconds, inc, upper);
    }

    /**
     * 精确回收指定 PG 任务创建或复用的逻辑复制槽：从本任务 {@code MonitoringLogs} 提取 {@code slotName}（可叠加显式传入槽名），
     * 逐个调用 {@link DirectDbVerifiers.DirectJdbcVerifier#dropPgReplicationSlotExact(String)}，严禁使用过宽全局 {@code LIKE}。
     */
    public static void cleanupPgReplicationSlotsForTask(
            DirectDbVerifiers.DirectJdbcVerifier sourceJdbc, MockTM mockTM, String taskId, String... extraSlotNames) {
        if (sourceJdbc == null) {
            return;
        }
        Set<String> slotNames = new LinkedHashSet<>();
        if (extraSlotNames != null) {
            for (String s : extraSlotNames) {
                if (StringUtils.isNotBlank(s)) {
                    slotNames.add(s.trim());
                }
            }
        }
        if (mockTM != null && StringUtils.isNotBlank(taskId)) {
            for (Map<String, Object> log : mockTM.getMonitoringLogs(taskId)) {
                String text = String.valueOf(log);
                Matcher m = PG_SLOT_NAME_LOG_PATTERN.matcher(text);
                while (m.find()) {
                    slotNames.add(m.group(1));
                }
            }
        }
        for (String slotName : slotNames) {
            sourceJdbc.dropPgReplicationSlotExact(slotName);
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
        java.util.Set<String> terminalStatuses = java.util.Set.of(
                TaskDto.STATUS_STOP, "stopped",
                TaskDto.STATUS_ERROR, "runError",
                TaskDto.STATUS_COMPLETE,
                TaskDto.STATUS_SCHEDULE_FAILED,
                TaskDto.STATUS_EDIT);
        for (String taskId : new ArrayList<>(startedTaskIds)) {
            try {
                Map<String, Object> taskDoc = runtime.tm().findById("Task", taskId);
                String curStatus = taskDoc != null && taskDoc.get("status") != null ? String.valueOf(taskDoc.get("status")) : null;
                if (taskDoc == null || (curStatus != null && terminalStatuses.contains(curStatus))) {
                    continue;
                }
                runtime.requestStopTask(taskId);
                runtime.awaitTaskStatus(taskId, 30, TaskDto.STATUS_STOP, "stopped", TaskDto.STATUS_ERROR, "runError", TaskDto.STATUS_COMPLETE);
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

    public record MongoToFakePdkPair(
            String table,
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            DirectDbVerifiers.DirectMongoVerifier sourceMongo,
            FakePdkHub.Endpoint target) {
    }

    public record FakePdkToMongoPair(
            String table,
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            FakePdkHub.Endpoint source,
            DirectDbVerifiers.DirectMongoVerifier targetMongo) {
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
