package io.tapdata.engine.it;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapdata.testsupport.ItAwait;
import org.bson.BsonTimestamp;
import org.bson.Document;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 独立于引擎任务生命周期的增强旁路数据库验证器（C-02）。
 *
 * <p>相比依赖运行中任务连接器的 {@link TaskNodeVerifiers}（任务自然 {@code complete} 或停机即失效），
 * 本类直连真实源/目标数据库，用于：
 * <ul>
 *   <li>停机/重启/完成后的物理表结构与数据断言（含哨兵行存活检查）；</li>
 *   <li>{@code INFORMATION_SCHEMA} 物理列顺序、列类型/长度、索引与唯一键断言（覆盖红线 #1/#2/#5）；</li>
 *   <li>{@code _TAP_EXACTLY_ONCE_CACHE} 缓存表存在性检查（覆盖红线 #3）；</li>
 *   <li>含单引号特殊字符主键的参数化查询、PostgreSQL 只读视图角色与 DDL/DML 注入；</li>
 *   <li>MongoDB 嵌套路径存在性（区分 {@code $unset} 缺失与显式 {@code null}）、{@code ObjectId} 与索引断言。</li>
 * </ul>
 */
public final class DirectDbVerifiers {

    private DirectDbVerifiers() {
    }

    public static DirectJdbcVerifier jdbc(String url, String user, String password) {
        return new DirectJdbcVerifier(url, user, password);
    }

    public static DirectMongoVerifier mongo(String mongoUri, String database) {
        return new DirectMongoVerifier(mongoUri, database);
    }

    public static final class DirectJdbcVerifier {
        private final String url;
        private final String user;
        private final String password;
        private final boolean postgres;
        private final boolean sqlserver;

        private DirectJdbcVerifier(String url, String user, String password) {
            this.url = url;
            this.user = user;
            this.password = password;
            String lower = url != null ? url.toLowerCase(Locale.ROOT) : "";
            this.postgres = lower.startsWith("jdbc:postgresql:");
            this.sqlserver = lower.startsWith("jdbc:sqlserver:");
        }

        public Connection openConnection() throws SQLException {
            return DriverManager.getConnection(url, user, password);
        }

        public void execute(String sql) throws SQLException {
            try (Connection conn = openConnection(); Statement stmt = conn.createStatement()) {
                stmt.execute(sql);
            }
        }

        public int executeUpdate(String sql, Object... params) throws SQLException {
            try (Connection conn = openConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
                bindParams(ps, params);
                return ps.executeUpdate();
            }
        }

        public long count(String table) throws SQLException {
            String sql = "SELECT COUNT(*) FROM " + quoteIdentifier(table);
            try (Connection conn = openConnection();
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery(sql)) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }

        public List<Map<String, Object>> queryRows(String sql, Object... params) throws SQLException {
            try (Connection conn = openConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
                bindParams(ps, params);
                try (ResultSet rs = ps.executeQuery()) {
                    ResultSetMetaData meta = rs.getMetaData();
                    int cols = meta.getColumnCount();
                    List<Map<String, Object>> rows = new ArrayList<>();
                    while (rs.next()) {
                        Map<String, Object> row = new LinkedHashMap<>();
                        for (int i = 1; i <= cols; i++) {
                            row.put(meta.getColumnLabel(i), rs.getObject(i));
                        }
                        rows.add(row);
                    }
                    return rows;
                }
            }
        }

        /** 参数化按主键查单行（安全支持含单引号的特殊字符主键如 {@code O'Brien's}）。 */
        public Map<String, Object> queryRowByPk(String table, String pkColumn, Object pkValue) throws SQLException {
            String sql = "SELECT * FROM " + quoteIdentifier(table) + " WHERE " + quoteIdentifier(pkColumn) + " = ?";
            List<Map<String, Object>> rows = queryRows(sql, pkValue);
            return rows.isEmpty() ? null : rows.get(0);
        }

        public boolean tableExists(String table) throws SQLException {
            if (postgres) {
                List<Map<String, Object>> rows = queryRows(
                        "SELECT 1 FROM information_schema.tables WHERE table_schema = current_schema() AND lower(table_name) = lower(?)",
                        table);
                return !rows.isEmpty();
            }
            if (sqlserver) {
                List<Map<String, Object>> rows = queryRows(
                        "SELECT 1 FROM INFORMATION_SCHEMA.TABLES WHERE LOWER(TABLE_NAME) = LOWER(?)",
                        table);
                return !rows.isEmpty();
            }
            List<Map<String, Object>> rows = queryRows(
                    "SELECT 1 FROM information_schema.tables WHERE table_schema = DATABASE() AND lower(table_name) = lower(?)",
                    table);
            return !rows.isEmpty();
        }

        /** 按物理列序（{@code ORDINAL_POSITION}）返回表的完整列名列表（覆盖 TAP-11390 / TAP-13251）。 */
        public List<String> columnOrder(String table) throws SQLException {
            String sql;
            if (postgres) {
                sql = "SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND lower(table_name) = lower(?) ORDER BY ordinal_position";
            } else if (sqlserver) {
                sql = "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE LOWER(TABLE_NAME) = LOWER(?) ORDER BY ORDINAL_POSITION";
            } else {
                sql = "SELECT COLUMN_NAME FROM information_schema.columns WHERE table_schema = DATABASE() AND lower(table_name) = lower(?) ORDER BY ORDINAL_POSITION";
            }
            List<Map<String, Object>> rows = queryRows(sql, table);
            List<String> cols = new ArrayList<>(rows.size());
            for (Map<String, Object> r : rows) {
                cols.add(String.valueOf(r.values().iterator().next()));
            }
            return cols;
        }

        /** 返回物理列名 → 完整数据类型定义映射（MySQL 用 {@code COLUMN_TYPE}，PG/SQL Server 用 {@code data_type/character_maximum_length}）。 */
        public Map<String, String> columnTypes(String table) throws SQLException {
            String sql;
            if (postgres) {
                sql = "SELECT column_name, CASE WHEN character_maximum_length IS NOT NULL THEN data_type || '(' || character_maximum_length || ')' ELSE data_type END AS col_type "
                        + "FROM information_schema.columns WHERE table_schema = current_schema() AND lower(table_name) = lower(?) ORDER BY ordinal_position";
            } else if (sqlserver) {
                sql = "SELECT COLUMN_NAME, CASE WHEN CHARACTER_MAXIMUM_LENGTH IS NOT NULL THEN DATA_TYPE + '(' + CAST(CHARACTER_MAXIMUM_LENGTH AS VARCHAR(16)) + ')' ELSE DATA_TYPE END AS col_type "
                        + "FROM INFORMATION_SCHEMA.COLUMNS WHERE LOWER(TABLE_NAME) = LOWER(?) ORDER BY ORDINAL_POSITION";
            } else {
                sql = "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.columns WHERE table_schema = DATABASE() AND lower(table_name) = lower(?) ORDER BY ORDINAL_POSITION";
            }
            List<Map<String, Object>> rows = queryRows(sql, table);
            Map<String, String> result = new LinkedHashMap<>();
            for (Map<String, Object> r : rows) {
                List<Object> vals = new ArrayList<>(r.values());
                result.put(String.valueOf(vals.get(0)), String.valueOf(vals.get(1)));
            }
            return result;
        }

        /** 返回指定物理表的全部索引名列表。 */
        public List<String> indexNames(String table) throws SQLException {
            String sql;
            if (postgres) {
                sql = "SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() AND lower(tablename) = lower(?) ORDER BY indexname";
            } else if (sqlserver) {
                sql = "SELECT i.name FROM sys.indexes i JOIN sys.tables t ON i.object_id = t.object_id WHERE LOWER(t.name) = LOWER(?) AND i.name IS NOT NULL ORDER BY i.name";
            } else {
                sql = "SELECT DISTINCT INDEX_NAME FROM information_schema.statistics WHERE table_schema = DATABASE() AND lower(table_name) = lower(?) ORDER BY INDEX_NAME";
            }
            List<Map<String, Object>> rows = queryRows(sql, table);
            List<String> names = new ArrayList<>(rows.size());
            for (Map<String, Object> r : rows) {
                names.add(String.valueOf(r.values().iterator().next()));
            }
            return names;
        }

        /** PG 旁路查询单列完整元数据（{@code data_type} / {@code character_maximum_length} / {@code is_nullable} / {@code column_default} / {@code ordinal_position}）。 */
        public Map<String, Object> pgColumnMeta(String table, String column) throws SQLException {
            List<Map<String, Object>> rows = queryRows(
                    "SELECT column_name, data_type, character_maximum_length, is_nullable, column_default, ordinal_position "
                            + "FROM information_schema.columns "
                            + "WHERE table_schema = current_schema() AND lower(table_name) = lower(?) AND lower(column_name) = lower(?)",
                    table, column);
            return rows.isEmpty() ? null : rows.get(0);
        }

        /** PG 旁路查询指定列的物理注释（{@code pg_description}）。 */
        public String pgColumnComment(String table, String column) throws SQLException {
            List<Map<String, Object>> rows = queryRows(
                    "SELECT d.description FROM pg_catalog.pg_class c "
                            + "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                            + "JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped "
                            + "LEFT JOIN pg_catalog.pg_description d ON d.objoid = c.oid AND d.objsubid = a.attnum "
                            + "WHERE n.nspname = current_schema() AND lower(c.relname) = lower(?) AND lower(a.attname) = lower(?)",
                    table, column);
            if (rows.isEmpty()) {
                return null;
            }
            Object desc = rows.get(0).get("description");
            return desc == null ? null : String.valueOf(desc);
        }

        /** PG 旁路查询指定表全部索引定义映射（{@code indexname -> indexdef}）。 */
        public Map<String, String> pgIndexDefs(String table) throws SQLException {
            List<Map<String, Object>> rows = queryRows(
                    "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = current_schema() AND lower(tablename) = lower(?) ORDER BY indexname",
                    table);
            Map<String, String> defs = new LinkedHashMap<>();
            for (Map<String, Object> r : rows) {
                defs.put(String.valueOf(r.get("indexname")), String.valueOf(r.get("indexdef")));
            }
            return defs;
        }

        /**
         * PG 旁路按 {@code conkey}/{@code confkey} 有序下标精确查询外键列配对
         * （{@code constraintName -> ["refTable:fkCol1->refCol1", "refTable:fkCol2->refCol2", ...]}）。
         */
        public Map<String, List<String>> pgForeignKeyMappings(String table) throws SQLException {
            List<Map<String, Object>> rows = queryRows(
                    "SELECT con.conname, refc.relname AS ref_table, "
                            + "a_src.attname AS fk_col, a_ref.attname AS ref_col, u.ord "
                            + "FROM pg_constraint con "
                            + "JOIN pg_class src ON src.oid = con.conrelid "
                            + "JOIN pg_namespace n ON n.oid = src.relnamespace "
                            + "JOIN pg_class refc ON refc.oid = con.confrelid "
                            + "JOIN LATERAL unnest(con.conkey, con.confkey) WITH ORDINALITY AS u(src_attnum, ref_attnum, ord) ON true "
                            + "JOIN pg_attribute a_src ON a_src.attrelid = src.oid AND a_src.attnum = u.src_attnum "
                            + "JOIN pg_attribute a_ref ON a_ref.attrelid = refc.oid AND a_ref.attnum = u.ref_attnum "
                            + "WHERE con.contype = 'f' AND n.nspname = current_schema() AND lower(src.relname) = lower(?) "
                            + "ORDER BY con.conname, u.ord",
                    table);
            Map<String, List<String>> result = new LinkedHashMap<>();
            for (Map<String, Object> r : rows) {
                String name = String.valueOf(r.get("conname"));
                String pair = r.get("ref_table") + ":" + r.get("fk_col") + "->" + r.get("ref_col");
                result.computeIfAbsent(name, k -> new ArrayList<>()).add(pair);
            }
            return result;
        }

        /** 开启一条独立的可控 JDBC 事务会话（支持 SAVEPOINT 部分回滚与长事务隔离，C-14）。 */
        public HeldJdbcTransaction beginTransaction() throws SQLException {
            return new HeldJdbcTransaction(openConnection());
        }

        /** 静默执行清理 DDL（例如删表或回收测试角色，失败不覆盖主断言）。 */
        public void executeQuietly(String sql) {
            try {
                execute(sql);
            } catch (SQLException ignored) {
                // 清理语句尽力执行
            }
        }

        public void dropTableIfExists(String table) {
            executeQuietly("DROP TABLE IF EXISTS " + quoteIdentifier(table) + (postgres ? " CASCADE" : ""));
        }

        public void dropViewIfExists(String view) {
            executeQuietly("DROP VIEW IF EXISTS " + quoteIdentifier(view));
        }

        /**
         * 精确回收单条 PostgreSQL 逻辑复制槽：短等待该槽由 active 释放后按精确 {@code slot_name = ?} 删除，
         * 绝不误伤并发/其他任务的槽；若仍活跃或删除异常打印明确 WARN 日志而非静默吞错。
         */
        public void dropPgReplicationSlotExact(String slotName) {
            if (!postgres || slotName == null || slotName.isBlank()) {
                return;
            }
            try {
                boolean released = false;
                try {
                    ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(200), () -> {
                        try {
                            List<Map<String, Object>> rows = queryRows(
                                    "SELECT active FROM pg_replication_slots WHERE slot_name = ?", slotName);
                            if (rows.isEmpty()) {
                                return true;
                            }
                            Object active = rows.get(0).get("active");
                            return Boolean.FALSE.equals(active);
                        } catch (SQLException e) {
                            return false;
                        }
                    }, "等待 PG 复制槽 " + slotName + " 释放");
                    released = true;
                } catch (AssertionError timeout) {
                    System.err.println("[WARN] PG replication slot still active after 10s, skip drop: slot=" + slotName);
                }
                if (released) {
                    queryRows("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                            + "WHERE slot_name = ? AND active = false", slotName);
                }
            } catch (SQLException e) {
                System.err.println("[WARN] Failed to drop PG replication slot '" + slotName + "': " + e.getMessage());
            }
        }

        /** 清理指定名称的 PostgreSQL 事件触发器，失败打印明确 WARN 日志而非静默吞错。 */
        public void dropPgEventTriggerWithWarn(String triggerName) {
            if (!postgres || triggerName == null || triggerName.isBlank()) {
                return;
            }
            try {
                execute("DROP EVENT TRIGGER IF EXISTS " + quoteIdentifier(triggerName));
            } catch (SQLException e) {
                System.err.println("[WARN] Failed to drop PG event trigger '" + triggerName + "': " + e.getMessage());
            }
        }

        /**
         * C-14 分区表辅助：创建 PostgreSQL RANGE 分区父表（{@code ENG-06-09~11}）。
         */
        public void createPgRangePartitionTable(
                String parentTable, String pkCol, String rangeCol, String extraColumnsSql) throws SQLException {
            String extra = (extraColumnsSql == null || extraColumnsSql.isBlank()) ? "" : (", " + extraColumnsSql);
            execute("CREATE TABLE " + quoteIdentifier(parentTable) + " ("
                    + quoteIdentifier(pkCol) + " INT NOT NULL, "
                    + quoteIdentifier(rangeCol) + " INT NOT NULL"
                    + extra
                    + ", PRIMARY KEY (" + quoteIdentifier(pkCol) + ", " + quoteIdentifier(rangeCol) + ")"
                    + ") PARTITION BY RANGE (" + quoteIdentifier(rangeCol) + ")");
        }

        /** C-14 分区表辅助：为 PostgreSQL RANGE 分区父表动态挂载新子分区。 */
        public void attachPgRangePartition(
                String parentTable, String childTable, int fromInclusive, int toExclusive) throws SQLException {
            execute("CREATE TABLE " + quoteIdentifier(childTable)
                    + " PARTITION OF " + quoteIdentifier(parentTable)
                    + " FOR VALUES FROM (" + fromInclusive + ") TO (" + toExclusive + ")");
        }

        /** C-14 分区表辅助：创建 MySQL RANGE 分区表。 */
        public void createMysqlRangePartitionTable(
                String table, String pkCol, String rangeCol, String extraColumnsSql, String initialPartitionsSql)
                throws SQLException {
            String extra = (extraColumnsSql == null || extraColumnsSql.isBlank()) ? "" : (", " + extraColumnsSql);
            execute("CREATE TABLE " + quoteIdentifier(table) + " ("
                    + quoteIdentifier(pkCol) + " INT NOT NULL, "
                    + quoteIdentifier(rangeCol) + " INT NOT NULL"
                    + extra
                    + ", PRIMARY KEY (" + quoteIdentifier(pkCol) + ", " + quoteIdentifier(rangeCol) + ")"
                    + ") PARTITION BY RANGE (" + quoteIdentifier(rangeCol) + ") (" + initialPartitionsSql + ")");
        }

        /** C-14 分区表辅助：为 MySQL RANGE 分区表动态追加新分区。 */
        public void addMysqlRangePartition(String table, String partitionName, int lessThanValue) throws SQLException {
            execute("ALTER TABLE " + quoteIdentifier(table)
                    + " ADD PARTITION (PARTITION " + quoteIdentifier(partitionName)
                    + " VALUES LESS THAN (" + lessThanValue + "))");
        }

        /** C-14 视图轮询辅助：创建基于基表的只读视图（{@code TAP-13230}）。 */
        public void createView(String viewName, String selectSql) throws SQLException {
            execute("CREATE OR REPLACE VIEW " + quoteIdentifier(viewName) + " AS " + selectSql);
        }

        /** C-14 权限故障辅助：在目标表上创建受限只读账号（PG / MySQL 通用）。 */
        public void createReadOnlyUserForObject(String username, String password, String objectName) throws SQLException {
            if (postgres) {
                executeQuietly("DROP ROLE IF EXISTS " + quoteIdentifier(username));
                execute("CREATE ROLE " + quoteIdentifier(username) + " LOGIN PASSWORD '" + password.replace("'", "''") + "'");
                execute("GRANT USAGE ON SCHEMA public TO " + quoteIdentifier(username));
                execute("GRANT SELECT ON " + quoteIdentifier(objectName) + " TO " + quoteIdentifier(username));
            } else {
                executeQuietly("DROP USER IF EXISTS '" + username + "'@'%'");
                execute("CREATE USER '" + username + "'@'%' IDENTIFIED BY '" + password.replace("'", "''") + "'");
                execute("GRANT SELECT ON " + quoteIdentifier(objectName) + " TO '" + username + "'@'%'");
                execute("FLUSH PRIVILEGES");
            }
        }

        /** C-14 权限故障辅助：撤销或恢复指定账号的写入权限（{@code ENG-04-08} / {@code ENG-04-15}）。 */
        public void setWritePrivilege(String username, String table, boolean granted) throws SQLException {
            if (postgres) {
                String verb = granted ? "GRANT INSERT, UPDATE, DELETE ON " : "REVOKE INSERT, UPDATE, DELETE ON ";
                String prep = granted ? " TO " : " FROM ";
                execute(verb + quoteIdentifier(table) + prep + quoteIdentifier(username));
            } else {
                String verb = granted ? "GRANT INSERT, UPDATE, DELETE ON " : "REVOKE INSERT, UPDATE, DELETE ON ";
                String prep = granted ? " TO '" : " FROM '";
                execute(verb + quoteIdentifier(table) + prep + username + "'@'%'");
                execute("FLUSH PRIVILEGES");
            }
        }

        public void dropUserQuietly(String username) {
            if (postgres) {
                executeQuietly("REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM " + quoteIdentifier(username));
                executeQuietly("REVOKE ALL PRIVILEGES ON SCHEMA public FROM " + quoteIdentifier(username));
                executeQuietly("DROP OWNED BY " + quoteIdentifier(username) + " CASCADE");
                executeQuietly("DROP ROLE IF EXISTS " + quoteIdentifier(username));
            } else {
                executeQuietly("DROP USER IF EXISTS '" + username + "'@'%'");
            }
        }

        private String quoteIdentifier(String id) {
            if (postgres) {
                return "\"" + id.replace("\"", "\"\"") + "\"";
            }
            if (sqlserver) {
                return "[" + id.replace("]", "]]") + "]";
            }
            return "`" + id.replace("`", "``") + "`";
        }

        private static void bindParams(PreparedStatement ps, Object... params) throws SQLException {
            if (params == null) {
                return;
            }
            for (int i = 0; i < params.length; i++) {
                ps.setObject(i + 1, params[i]);
            }
        }
    }

    public static final class DirectMongoVerifier implements AutoCloseable {
        private final MongoClient client;
        private final MongoDatabase database;

        private DirectMongoVerifier(String mongoUri, String databaseName) {
            this.client = MongoClients.create(mongoUri);
            this.database = client.getDatabase(databaseName);
        }

        public MongoDatabase database() {
            return database;
        }

        public MongoCollection<Document> collection(String name) {
            return database.getCollection(name);
        }

        public boolean collectionExists(String name) {
            for (String existing : database.listCollectionNames()) {
                if (existing.equals(name)) {
                    return true;
                }
            }
            return false;
        }

        public long count(String collection) {
            return database.getCollection(collection).countDocuments();
        }

        public List<String> indexNames(String collection) {
            List<String> names = new ArrayList<>();
            for (Document idx : database.getCollection(collection).listIndexes()) {
                Object name = idx.get("name");
                if (name != null) {
                    names.add(String.valueOf(name));
                }
            }
            return names;
        }

        public Document findFirstByField(String collection, String field, Object value) {
            return database.getCollection(collection).find(new Document(field, value)).first();
        }

        /** 检查嵌套路径（如 {@code "sub.field"}）在文档中是否物理存在（用于区分 {@code $unset} 与显式 {@code null}）。 */
        public boolean hasNestedField(Document doc, String dottedPath) {
            if (doc == null || dottedPath == null || dottedPath.isEmpty()) {
                return false;
            }
            String[] segments = dottedPath.split("\\.");
            Object current = doc;
            for (int i = 0; i < segments.length; i++) {
                if (!(current instanceof Map<?, ?> map)) {
                    return false;
                }
                if (!map.containsKey(segments[i])) {
                    return false;
                }
                current = map.get(segments[i]);
            }
            return true;
        }

        public void dropCollection(String collection) {
            database.getCollection(collection).drop();
        }

        /**
         * 读取当前 MongoDB 副本集最新操作时间戳（优先从 {@code local.oplog.rs} 定位指定集合文档的精确写入 {@code ts}，
         * 回退读取 {@code ping} 响应中的 {@code operationTime}/{@code $clusterTime.clusterTime}）。
         */
        public BsonTimestamp latestOplogTimestampForDoc(String collection, Object idValue) {
            try {
                String ns = database.getName() + "." + collection;
                Document oplog = client.getDatabase("local")
                        .getCollection("oplog.rs")
                        .find(new Document("ns", ns).append("o._id", idValue))
                        .sort(new Document("$natural", -1))
                        .first();
                if (oplog != null && oplog.get("ts") instanceof BsonTimestamp ts) {
                    return ts;
                }
            } catch (Exception ignored) {
                // fallback to server operationTime below
            }
            Document ping = database.runCommand(new Document("ping", 1));
            if (ping.get("operationTime") instanceof BsonTimestamp opTs) {
                return opTs;
            }
            Object clusterTime = ping.get("$clusterTime");
            if (clusterTime instanceof Document ctDoc && ctDoc.get("clusterTime") instanceof BsonTimestamp ctTs) {
                return ctTs;
            }
            throw new IllegalStateException("Unable to obtain MongoDB oplog/operation timestamp for " + collection + "/" + idValue);
        }

        @Override
        public void close() {
            client.close();
        }
    }
}
