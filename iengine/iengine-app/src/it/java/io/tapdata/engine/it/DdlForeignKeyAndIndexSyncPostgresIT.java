package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TableIndexColumn;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.dbforge.sdk.model.DbType;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.TapConstraintException;
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.schema.TapConstraint;
import io.tapdata.entity.schema.TapConstraintMapping;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.index.PdkIndexService;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connection.TableInfo;
import io.tapdata.pdk.apis.functions.connector.target.CreateConstraintFunction;
import io.tapdata.pdk.apis.functions.connector.target.CreateIndexFunction;
import io.tapdata.pdk.apis.spec.TapNodeSpecification;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.DbForgeLeasePool;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RealConnectorGate;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * ENG-06.5 外键约束与索引初始化同步策略（含 v3.3 P0 复合外键交叉映射 & 同名异列/同列异 unique 索引，PostgreSQL 真库端到端）。
 *
 * <p>覆盖 {@code ENG-06.5-01}～{@code ENG-06.5-07} 共 7 条 PostgreSQL 原子用例。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-06.5 v3.3 P0 复合外键交叉映射、索引身份判等与外键/索引初始化策略（PostgreSQL 真库）")
class DdlForeignKeyAndIndexSyncPostgresIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.open();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-06.5-01 [v3.3 P0] PG 复合外键交叉映射配对比对回归（(a,b)->(x,y) vs (a,b)->(y,x)）")
    void eng06_5_01_v33P0_compositeForeignKeyCrossMappingRegression() throws Exception {
        // 1. 前置正常对照组（防假 XFAIL）：目标无既有外键时，源端交叉映射 (a,b)->ref(y,x) 真实落盘目标 PG 且精确拦截冲突行
        EngineFeatureHarness.DbPair ctrlPair = newPgPair("fk01_ctrl_c");
        String ctrlChild = ctrlPair.table();
        String ctrlRef = harness.uniqueTable("fk01_ctrl_r");
        harness.onClose(() -> {
            ctrlPair.sourceJdbc().dropTableIfExists(ctrlChild);
            ctrlPair.sourceJdbc().dropTableIfExists(ctrlRef);
            ctrlPair.targetJdbc().dropTableIfExists(ctrlChild);
            ctrlPair.targetJdbc().dropTableIfExists(ctrlRef);
        });

        ctrlPair.sourceJdbc().execute("CREATE TABLE \"" + ctrlRef + "\" (id INT PRIMARY KEY, x INT NOT NULL, y INT NOT NULL, UNIQUE (x, y), UNIQUE (y, x))");
        ctrlPair.sourceJdbc().execute("CREATE TABLE \"" + ctrlChild + "\" (id INT PRIMARY KEY, a INT NOT NULL, b INT NOT NULL)");
        ctrlPair.sourceJdbc().executeUpdate("INSERT INTO \"" + ctrlRef + "\" (id, x, y) VALUES (?, ?, ?)", 1, 10, 20);
        ctrlPair.sourceJdbc().executeUpdate("INSERT INTO \"" + ctrlChild + "\" (id, a, b) VALUES (?, ?, ?)", 1, 20, 10);

        ctrlPair.targetJdbc().execute("CREATE TABLE \"" + ctrlRef + "\" (id INT PRIMARY KEY, x INT NOT NULL, y INT NOT NULL, UNIQUE (x, y), UNIQUE (y, x))");
        ctrlPair.targetJdbc().executeUpdate("INSERT INTO \"" + ctrlRef + "\" (id, x, y) VALUES (?, ?, ?)", 1, 10, 20);

        TapConstraint crossFkCtrl = new TapConstraint("fk_ctrl_ab_yx", TapConstraint.ConstraintType.FOREIGN_KEY)
                .referencesTable(ctrlRef)
                .add(new TapConstraintMapping().foreignKey("a").referenceKey("y"))
                .add(new TapConstraintMapping().foreignKey("b").referenceKey("x"));

        TaskDto ctrlTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng065-01-ctrl-" + ctrlChild,
                ctrlPair.sourceSpec().id, ctrlPair.targetSpec().id, List.of(ctrlChild));
        DatabaseNode ctrlTgt = (DatabaseNode) TaskDtoBuilder.findNode(ctrlTask, TaskDtoBuilder.TARGET_NODE_ID);
        ctrlTgt.setSyncForeignKeyEnable(true);
        ctrlTgt.setExistDataProcessMode("keepData");

        String ctrlTaskId = harness.prepareAndStartCdc(
                ctrlPair.sourceSpec(), ctrlPair.targetSpec(), ctrlTask,
                List.of(TaskFixture.TableModelSpec.tableWithConstraints(
                        ctrlChild, childFkFields(), Collections.emptyList(), List.of(crossFkCtrl))),
                "pg-src-" + ctrlChild);
        try {
            EngineFeatureHarness.awaitRowCount(ctrlPair.targetJdbc(), ctrlChild, 1, Duration.ofSeconds(60));
            Map<String, List<String>> ctrlFks = ctrlPair.targetJdbc().pgForeignKeyMappings(ctrlChild);
            List<String> expectedCtrlPairs = List.of(ctrlRef + ":a->y", ctrlRef + ":b->x");
            assertTrue(ctrlFks.values().stream().anyMatch(expectedCtrlPairs::equals),
                    "对照组：目标 PG 无冲突旧外键时必须成功创建 (a->y, b->x) 复合外键，实际=" + ctrlFks);
            // 违反 (a->y, b->x) 的交叉数据 (a=10, b=20) 必须被 PG 外键拦截
            assertThrows(SQLException.class, () -> ctrlPair.targetJdbc().executeUpdate(
                    "INSERT INTO \"" + ctrlChild + "\" (id, a, b) VALUES (?, ?, ?)", 99, 10, 20),
                    "对照组：违反 (a->y, b->x) 的交叉行必须被 PG 外键约束拒绝");
        } finally {
            stopCleanlyAndCleanupPgTables(ctrlTaskId, ctrlPair, ctrlChild, ctrlRef);
        }

        // 2. v3.3 P0 缺陷实测：目标 PG 预置旧复合外键 (a,b)->ref(x,y)，源端为交叉映射 (a,b)->ref(y,x)
        EngineFeatureHarness.DbPair pair = newPgPair("fk01_bug_c");
        String child = pair.table();
        String ref = harness.uniqueTable("fk01_bug_r");
        harness.onClose(() -> {
            pair.sourceJdbc().dropTableIfExists(child);
            pair.sourceJdbc().dropTableIfExists(ref);
            pair.targetJdbc().dropTableIfExists(child);
            pair.targetJdbc().dropTableIfExists(ref);
        });

        pair.sourceJdbc().execute("CREATE TABLE \"" + ref + "\" (id INT PRIMARY KEY, x INT NOT NULL, y INT NOT NULL, UNIQUE (x, y), UNIQUE (y, x))");
        pair.sourceJdbc().execute("CREATE TABLE \"" + child + "\" (id INT PRIMARY KEY, a INT NOT NULL, b INT NOT NULL)");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + ref + "\" (id, x, y) VALUES (?, ?, ?)", 1, 10, 20);

        // 目标 PG 预建 ref(1, x=10, y=20) 与 child（含旧外键 (a,b) -> ref(x,y)）
        pair.targetJdbc().execute("CREATE TABLE \"" + ref + "\" (id INT PRIMARY KEY, x INT NOT NULL, y INT NOT NULL, UNIQUE (x, y), UNIQUE (y, x))");
        pair.targetJdbc().executeUpdate("INSERT INTO \"" + ref + "\" (id, x, y) VALUES (?, ?, ?)", 1, 10, 20);
        pair.targetJdbc().execute("CREATE TABLE \"" + child + "\" ("
                + "id INT PRIMARY KEY, a INT NOT NULL, b INT NOT NULL, "
                + "CONSTRAINT \"fk_old_ab_xy\" FOREIGN KEY (a, b) REFERENCES \"" + ref + "\" (x, y))");

        TapConstraint srcCrossFk = new TapConstraint("fk_src_ab_yx", TapConstraint.ConstraintType.FOREIGN_KEY)
                .referencesTable(ref)
                .add(new TapConstraintMapping().foreignKey("a").referenceKey("y"))
                .add(new TapConstraintMapping().foreignKey("b").referenceKey("x"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng065-01-bug-" + child,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(child));
        DatabaseNode tgt = (DatabaseNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        tgt.setSyncForeignKeyEnable(true);
        tgt.setExistDataProcessMode("keepData");

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.tableWithConstraints(
                        child, childFkFields(), Collections.emptyList(), List.of(srcCrossFk))),
                "pg-src-" + child);
        try {
            Map<String, List<String>> actualFks = pair.targetJdbc().pgForeignKeyMappings(child);
            List<String> expectedPairs = List.of(ref + ":a->y", ref + ":b->x");

            // 尝试写入违反源端约束 (a->y, b->x) 却满足旧约束 (a->x, b->y) 的冲突数据 (a=10, b=20)
            boolean conflictRejected;
            try {
                pair.targetJdbc().executeUpdate("INSERT INTO \"" + child + "\" (id, a, b) VALUES (?, ?, ?)", 88, 10, 20);
                conflictRejected = false;
            } catch (SQLException e) {
                conflictRejected = true;
            }

            boolean finalConflictRejected = conflictRejected;
            assertAll(
                    () -> assertTrue(actualFks.values().stream().anyMatch(expectedPairs::equals),
                            "目标 PG pg_constraint 必须创建交叉映射复合外键 (a->y, b->x)，实际=" + actualFks),
                    () -> assertTrue(finalConflictRejected,
                            "违反源端 (a->y, b->x) 的交叉冲突行 (a=10, b=20) 必须被目标 PG 外键拦截")
            );
        } finally {
            stopCleanlyAndCleanupPgTables(taskId, pair, child, ref);
        }
    }

    @Test
    @DisplayName("ENG-06.5-02 [v3.3 P0] PG 索引同名异列短路契约校验（保留既有索引不炸任务并输出 WARN 日志）")
    void eng06_5_02_v33P0_sameNameDifferentColumnIndexShortCircuitRegression() throws Throwable {
        FakePdkToPgPair pair = newFakePdkToPgPair("idx02_same");
        String table = pair.table();
        String sharedIdxName = "idx_" + table + "_biz";
        String diffNameCtrlIdx = "idx_" + table + "_ctrl_b";

        pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, col_a VARCHAR(64), col_b VARCHAR(64))");
        pair.targetJdbc().execute("CREATE INDEX \"" + sharedIdxName + "\" ON \"" + table + "\" (col_a)");

        List<Field> fields = Arrays.asList(
                TaskFixture.field("id", "INT", "{\"type\":8}", true, 1),
                TaskFixture.field("col_a", "STRING", "{\"type\":10}", false, 2),
                TaskFixture.field("col_b", "STRING", "{\"type\":10}", false, 3));
        fields.get(0).setPrimaryKeyPosition(1);
        pair.source().seedBatchRow(table, mapOf("id", 1, "col_a", "a1", "col_b", "b1"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng065-02-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());
        ((DatabaseNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID)).setExistDataProcessMode("keepData");

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, fields)));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));

            // 1. 前置正常对照组（防假 XFAIL）：不同名异列索引 idx_ctrl_b(col_b) 正常落盘 PG，随后删除恢复干净现场
            TapCreateIndexEvent ctrlEv = createIndexEvent(table, diffNameCtrlIdx, false, "col_b", true);
            pair.source().emitEvent(ctrlEv).emitInsert(table, mapOf("id", 2, "col_a", "a2", "col_b", "b2"));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 2, Duration.ofSeconds(60));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                try {
                    return containsKeyIgnoreCase(pair.targetJdbc().pgIndexDefs(table), diffNameCtrlIdx);
                } catch (SQLException e) {
                    return false;
                }
            }, "对照组：不同名异列索引 " + diffNameCtrlIdx + " 必须真实建于 PG");
            pair.targetJdbc().execute("DROP INDEX IF EXISTS \"" + diffNameCtrlIdx + "\"");

            // 2. 对比验证：PdkIndexService#queryIndexes 忠实返回全部物理索引且不按名过滤，而 tapIndexEquals(exists, src, true) 同名直接短路
            TapIndex existsOnA = new TapIndex().name(sharedIdxName).unique(false)
                    .indexField(new TapIndexField().name("col_a").fieldAsc(true));
            TapIndex srcOnB = new TapIndex().name(sharedIdxName).unique(false)
                    .indexField(new TapIndexField().name("col_b").fieldAsc(true));

            ConnectorNode faithfulConn = mock(ConnectorNode.class);
            ConnectorFunctions faithfulFuncs = new ConnectorFunctions();
            faithfulFuncs.supportQueryIndexes((c, t, consumer) -> consumer.accept(List.of(existsOnA)));
            when(faithfulConn.getConnectorFunctions()).thenReturn(faithfulFuncs);
            when(faithfulConn.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));
            List<TapIndex> rawQueried = new PdkIndexService().queryIndexes(faithfulConn, new TapTable(table));
            assertEquals(1, rawQueried.size());
            assertEquals("col_a", rawQueried.get(0).getIndexFields().get(0).getName(),
                    "PdkIndexService#queryIndexes 必须忠实返回 col_a 索引且不做名过滤");

            // 3. 验证同名异列短路契约：向已有 idx_biz(col_a) 的表发同名异列 idx_biz(col_b)，
            //    因 PG 同 schema 严禁重名索引，按既定同名短路契约跳过建索引、保留既有 idx_biz(col_a) 不炸任务，并记录 WARN 日志
            TapCreateIndexEvent sameNameDiffColEv = createIndexEvent(table, sharedIdxName, false, "col_b", true);
            pair.source().emitEvent(sameNameDiffColEv).emitInsert(table, mapOf("id", 3, "col_a", "a3", "col_b", "b3"));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 3, Duration.ofSeconds(60));

            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "同名异列索引按契约跳过后任务不应产生 errorEvents: " + harness.tm().getErrorEvents(taskId));
            Map<String, String> finalDefs = pair.targetJdbc().pgIndexDefs(table);
            String existingDef = getIgnoreCase(finalDefs, sharedIdxName);
            boolean hasColBIndex = finalDefs.values().stream()
                    .anyMatch(def -> def.toLowerCase(Locale.ROOT).contains("(col_b)"));

            TargetIndexAccess idxAccess = new TargetIndexAccess();
            boolean tapEqualsDiffCol = idxAccess.callTapIndexEquals(existsOnA, srcOnB, true);
            boolean tapEqualsSameDef = idxAccess.callTapIndexEquals(existsOnA, existsOnA, true);

            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> harness.tm().getMonitoringLogs(taskId).stream().anyMatch(log -> {
                        String level = String.valueOf(log.get("level"));
                        String msg = String.valueOf(log.get("message"));
                        return "WARN".equalsIgnoreCase(level)
                                && msg.contains(sharedIdxName)
                                && msg.contains("same name");
                    }),
                    "同名异列短路跳过时 MonitoringLogs 必须记录包含索引名与告警说明的 WARN 日志");

            assertAll(
                    () -> assertTrue(tapEqualsDiffCol,
                            "同名异列索引 idx_biz(col_a) 与 idx_biz(col_b) 须保留同名短路契约返回 true"),
                    () -> assertTrue(tapEqualsSameDef,
                            "同名同定义索引应返回 true"),
                    () -> verify(idxAccess.obsLoggerMock(), times(1))
                            .warn(contains("same name"), eq(sharedIdxName), any(), any(), any(), any()),
                    () -> assertNotNull(existingDef,
                            "目标 PG pg_indexes 必须保留既有同名索引 " + sharedIdxName + "，实际=" + finalDefs),
                    () -> assertTrue(existingDef.toLowerCase(Locale.ROOT).contains("(col_a)"),
                            "既有索引 " + sharedIdxName + " 应保持定义于 (col_a)，实际=" + existingDef),
                    () -> assertFalse(hasColBIndex,
                            "同名异列索引按契约跳过，目标 PG 不应覆写或创建 (col_b) 索引，实际=" + finalDefs)
            );
        } finally {
            stopCleanlyAndDropTargetTables(taskId, pair.targetJdbc(), table);
        }
    }

    @Test
    @DisplayName("ENG-06.5-03 [v3.3 P0] PG 索引同列不同 unique 属性判等回归（普通索引不阻断同列唯一索引创建）")
    void eng06_5_03_v33P0_sameColumnDifferentUniqueIndexRegression() throws Exception {
        // 1. 前置正常对照组（防假 XFAIL）：目标无既有普通索引时，源端唯一索引成功建立且拦截重复 code 行
        FakePdkToPgPair ctrlPair = newFakePdkToPgPair("idx03_ctrl");
        String ctrlTable = ctrlPair.table();
        String ctrlUniqName = "uk_" + ctrlTable + "_code";
        ctrlPair.targetJdbc().execute("CREATE TABLE \"" + ctrlTable + "\" (id INT PRIMARY KEY, code VARCHAR(64))");
        List<Field> fields = Arrays.asList(
                TaskFixture.field("id", "INT", "{\"type\":8}", true, 1),
                TaskFixture.field("code", "STRING", "{\"type\":10}", false, 2));
        fields.get(0).setPrimaryKeyPosition(1);
        ctrlPair.source().seedBatchRow(ctrlTable, mapOf("id", 1, "code", "CODE_1"));

        TaskDto ctrlTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng065-03-ctrl-" + ctrlTable,
                ctrlPair.sourceSpec().id, ctrlPair.targetSpec().id, List.of(ctrlTable));
        TaskDtoBuilder.configureSourceDdl(ctrlTask, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());
        ((DatabaseNode) TaskDtoBuilder.findNode(ctrlTask, TaskDtoBuilder.TARGET_NODE_ID)).setExistDataProcessMode("keepData");

        String ctrlTaskId = harness.prepareAndStartCdc(
                ctrlPair.sourceSpec(), ctrlPair.targetSpec(), ctrlTask,
                List.of(TaskFixture.TableModelSpec.table(ctrlTable, fields)));
        try {
            EngineFeatureHarness.awaitRowCount(ctrlPair.targetJdbc(), ctrlTable, 1, Duration.ofSeconds(60));
            ctrlPair.source()
                    .emitEvent(createIndexEvent(ctrlTable, ctrlUniqName, true, "code", true))
                    .emitInsert(ctrlTable, mapOf("id", 2, "code", "CODE_2"));
            EngineFeatureHarness.awaitRowCount(ctrlPair.targetJdbc(), ctrlTable, 2, Duration.ofSeconds(60));

            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                try {
                    String def = getIgnoreCase(ctrlPair.targetJdbc().pgIndexDefs(ctrlTable), ctrlUniqName);
                    return def != null && def.toUpperCase(Locale.ROOT).contains("UNIQUE");
                } catch (SQLException e) {
                    return false;
                }
            }, "对照组：无既有普通索引时唯一索引必须成功创建");

            assertThrows(SQLException.class, () -> ctrlPair.targetJdbc().executeUpdate(
                    "INSERT INTO \"" + ctrlTable + "\" (id, code) VALUES (?, ?)", 99, "CODE_1"),
                    "对照组：唯一索引落盘后重复 code 写入必须被 PG 拒绝");
        } finally {
            stopCleanlyAndDropTargetTables(ctrlTaskId, ctrlPair.targetJdbc(), ctrlTable);
        }

        // 2. v3.3 P0 缺陷实测：目标 PG 预置普通索引 (code ASC)，源端发同列唯一索引 (code ASC, unique=true)
        FakePdkToPgPair pair = newFakePdkToPgPair("idx03_bug");
        String table = pair.table();
        String normIdxName = "idx_" + table + "_norm";
        String uniqIdxName = "uk_" + table + "_uniq";
        pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, code VARCHAR(64))");
        pair.targetJdbc().execute("CREATE INDEX \"" + normIdxName + "\" ON \"" + table + "\" (code ASC)");
        pair.source().seedBatchRow(table, mapOf("id", 1, "code", "DUP_CODE"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng065-03-bug-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());
        ((DatabaseNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID)).setExistDataProcessMode("keepData");

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, fields)));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));

            pair.source()
                    .emitEvent(createIndexEvent(table, uniqIdxName, true, "code", true))
                    .emitInsert(table, mapOf("id", 2, "code", "SECOND_CODE"));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 2, Duration.ofSeconds(60));

            Map<String, String> defs = pair.targetJdbc().pgIndexDefs(table);
            boolean hasUniqueOnCode = defs.values().stream()
                    .anyMatch(d -> d.toUpperCase(Locale.ROOT).contains("UNIQUE") && d.toLowerCase(Locale.ROOT).contains("(code)"));

            // 尝试写入与 id=1 重复的 code='DUP_CODE'，验证唯一约束是否缺失
            boolean duplicateRejected;
            try {
                pair.targetJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, code) VALUES (?, ?)", 99, "DUP_CODE");
                duplicateRejected = false;
            } catch (SQLException e) {
                duplicateRejected = true;
            }
            boolean finalDuplicateRejected = duplicateRejected;

            assertAll(
                    () -> assertTrue(hasUniqueOnCode,
                            "目标 PG pg_indexes.indexdef 必须包含 UNIQUE (code) 索引，实际=" + defs),
                    () -> assertTrue(finalDuplicateRejected,
                            "写入重复 code='DUP_CODE' 必须被目标 PG 唯一索引拒绝")
            );
        } finally {
            stopCleanlyAndDropTargetTables(taskId, pair.targetJdbc(), table);
        }
    }

    @Test
    @DisplayName("ENG-06.5-04 syncForeignKeyEnable 默认值 true、非 disableForeignKey 落库 FOREIGN_KEY_CONSTRAINT 与关闭/非正常任务门控")
    void eng06_5_04_syncForeignKeyDefaultTrueSaveSqlAndGateChecks() throws Exception {
        // 1. 验证 DataParentNode:98 默认 syncForeignKeyEnable = true
        DatabaseNode defaultNode = new DatabaseNode();
        assertEquals(Boolean.TRUE, defaultNode.getSyncForeignKeyEnable(), "DataParentNode 默认 syncForeignKeyEnable 应为 true");

        // 2. 非 disableForeignKey 标签分支：dropForeignKeyConstraints + saveForeignKeySql 写入 ConnectorConstant.FOREIGN_KEY_CONSTRAINT
        String tableId = "child_save_fk";
        TapTable tapTable = new TapTable(tableId);
        TapConstraint fk = new TapConstraint("fk_save_sql", TapConstraint.ConstraintType.FOREIGN_KEY)
                .referencesTable("parent_tbl")
                .add(new TapConstraintMapping().foreignKey("pid").referenceKey("id"));
        tapTable.setConstraintList(List.of(fk));
        TapTableMap<String, TapTable> tapTableMap = TapTableMap.create("tgt-save-fk");
        tapTableMap.putNew(tableId, tapTable, "qn_" + tableId);

        ObjectId taskOid = new ObjectId();
        TaskDto taskDto = new TaskDto();
        taskDto.setId(taskOid);
        taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        taskDto.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        DatabaseNode nodeDto = new DatabaseNode();
        nodeDto.setId("tgt-save-fk");
        nodeDto.setSyncForeignKeyEnable(true);

        DataProcessorContext ctx = mock(DataProcessorContext.class);
        when(ctx.getTaskDto()).thenReturn(taskDto);
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) nodeDto);
        when(ctx.getTapTableMap()).thenReturn(tapTableMap);

        String expectedRebuildSql = "ALTER TABLE child_save_fk ADD CONSTRAINT fk_save_sql FOREIGN KEY (pid) REFERENCES parent_tbl(id)";
        AtomicInteger dropCalls = new AtomicInteger(0);
        ConnectorFunctions funcs = new ConnectorFunctions();
        funcs.supportQueryConstraints((c, t, consumer) -> consumer.accept(Collections.emptyList()));
        funcs.supportDropConstraint((c, t, ev) -> dropCalls.incrementAndGet());
        funcs.supportCreateConstraint((c, t, ev, create) -> {
            assertFalse(create, "非 disableForeignKey 分支应传 create=false 仅导出重建 SQL");
            ev.setConstraintSqlList(List.of(expectedRebuildSql));
        });

        ClientMongoOperator mockMongo = mock(ClientMongoOperator.class);
        TargetFkAccess nonDisableNode = new TargetFkAccess(ctx, mockConnector(funcs, List.of("Database")), mock(ObsLogger.class), mockMongo);
        nonDisableNode.callCreateForeignKeys(tapTableMap, Set.of(tableId));

        assertEquals(1, dropCalls.get(), "非 disableForeignKey 分支应调用 dropForeignKeyConstraints");
        verify(mockMongo).upsert(
                eq(Map.of("taskId", taskOid.toHexString())),
                eq(Map.of("sqlList", List.of(expectedRebuildSql))),
                eq(ConnectorConstant.FOREIGN_KEY_CONSTRAINT));

        // 3. 门控：syncForeignKeyEnable=false 或非 migrate/sync 任务（如 logCollector）不触碰外键（真 PG 端到端 + 门控校验）
        EngineFeatureHarness.DbPair pair = newPgPair("fk04_off_c");
        String offChild = pair.table();
        String offRef = harness.uniqueTable("fk04_off_r");
        harness.onClose(() -> {
            pair.sourceJdbc().dropTableIfExists(offChild);
            pair.sourceJdbc().dropTableIfExists(offRef);
            pair.targetJdbc().dropTableIfExists(offChild);
            pair.targetJdbc().dropTableIfExists(offRef);
        });
        pair.sourceJdbc().execute("CREATE TABLE \"" + offRef + "\" (id INT PRIMARY KEY)");
        pair.sourceJdbc().execute("CREATE TABLE \"" + offChild + "\" (id INT PRIMARY KEY, a INT, b INT)");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + offChild + "\" (id, a, b) VALUES (?, ?, ?)", 1, 10, 20);
        pair.targetJdbc().execute("CREATE TABLE \"" + offRef + "\" (id INT PRIMARY KEY)");

        TapConstraint offFk = new TapConstraint("fk_should_not_create", TapConstraint.ConstraintType.FOREIGN_KEY)
                .referencesTable(offRef)
                .add(new TapConstraintMapping().foreignKey("a").referenceKey("id"));
        TaskDto offTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng065-04-off-" + offChild,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(offChild));
        ((DatabaseNode) TaskDtoBuilder.findNode(offTask, TaskDtoBuilder.TARGET_NODE_ID)).setSyncForeignKeyEnable(false);

        String offTaskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), offTask,
                List.of(TaskFixture.TableModelSpec.tableWithConstraints(
                        offChild, childFkFields(), Collections.emptyList(), List.of(offFk))),
                "pg-src-" + offChild);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), offChild, 1, Duration.ofSeconds(60));
            assertTrue(pair.targetJdbc().pgForeignKeyMappings(offChild).isEmpty(),
                    "syncForeignKeyEnable=false 时目标 PG 严禁创建外键");
        } finally {
            stopCleanlyAndCleanupPgTables(offTaskId, pair, offChild, offRef);
        }

        // 非 migrate/sync 任务门控
        TaskDto lcTask = new TaskDto();
        lcTask.setSyncType(TaskDto.SYNC_TYPE_LOG_COLLECTOR);
        when(ctx.getTaskDto()).thenReturn(lcTask);
        dropCalls.set(0);
        nonDisableNode.callCreateForeignKeys(tapTableMap, Set.of(tableId));
        assertEquals(0, dropCalls.get(), "非 migrate/sync 任务严禁触碰外键");
    }

    @Test
    @DisplayName("ENG-06.5-05 disableForeignKey 直建分支、TapConstraintException 容错不中断与 getTags()==null / exceptions 不等长异常边界")
    void eng06_5_05_disableForeignKeyDirectCreateConstraintExceptionToleranceAndNullTagsBounds() throws Exception {
        // 1. 真 PG 端到端：postgres-connector 自带 disableForeignKey 标签直建外键，
        //    当引用目标表不存在触发 TapConstraintException 时仅打印 warn 容错不中断，全量+增量同步正常完成
        EngineFeatureHarness.DbPair pair = newPgPair("fk05_tol");
        String child = pair.table();
        String missingRefTable = "no_such_parent_" + child;
        pair.sourceJdbc().execute("CREATE TABLE \"" + child + "\" (id INT PRIMARY KEY, a INT, b INT)");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + child + "\" (id, a, b) VALUES (?, ?, ?)", 1, 10, 20);

        TapConstraint brokenFk = new TapConstraint("fk_missing_parent", TapConstraint.ConstraintType.FOREIGN_KEY)
                .referencesTable(missingRefTable)
                .add(new TapConstraintMapping().foreignKey("a").referenceKey("id"));
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng065-05-" + child,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(child));
        ((DatabaseNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID)).setSyncForeignKeyEnable(true);

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.tableWithConstraints(
                        child, childFkFields(), Collections.emptyList(), List.of(brokenFk))),
                "pg-src-" + child);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), child, 1, Duration.ofSeconds(60));
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + child + "\" (id, a, b) VALUES (?, ?, ?)", 2, 30, 40);
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), child, 2, Duration.ofSeconds(60));
            assertTrue(pair.targetJdbc().pgForeignKeyMappings(child).isEmpty(), "引用表缺失时外键创建失败应容错跳过");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "TapConstraintException 容错不中断，不应上报任务 errorEvents: " + harness.tm().getErrorEvents(taskId));
        } finally {
            stopCleanlyAndCleanupPgTables(taskId, pair, child);
        }

        // 2. 边界核验：TapConstraintException 逐条打印 warn（含 cause=null 与 cause!=null）、getTags()==null 抛 NPE（L356 在 try 外）、exceptions.size()<sqlList.size() 抛 IndexOutOfBoundsException（L380）
        TapTable t = new TapTable("fk_edge_tbl");
        TapConstraint fk = new TapConstraint("fk1", TapConstraint.ConstraintType.FOREIGN_KEY)
                .referencesTable("p1")
                .add(new TapConstraintMapping().foreignKey("a").referenceKey("id"));
        t.setConstraintList(List.of(fk));
        TapTableMap<String, TapTable> map = TapTableMap.create("tgt-edge");
        map.putNew(t.getId(), t, "qn_" + t.getId());

        TaskDto taskDto = new TaskDto();
        taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        taskDto.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        DatabaseNode nodeDto = new DatabaseNode();
        nodeDto.setId("tgt-edge");
        nodeDto.setSyncForeignKeyEnable(true);
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        when(ctx.getTaskDto()).thenReturn(taskDto);
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) nodeDto);
        when(ctx.getTapTableMap()).thenReturn(map);

        ObsLogger warnLog = mock(ObsLogger.class);
        TapConstraintException matchedEx = new TapConstraintException("fk_edge_tbl",
                List.of(fk, fk),
                List.of("ALTER TABLE fk_edge_tbl ADD FK1", "ALTER TABLE fk_edge_tbl ADD FK2"),
                Arrays.asList(new SQLException("parent missing"), null));
        CreateConstraintFunction failMatched = (c, tbl, ev, create) -> {
            throw matchedEx;
        };
        ConnectorFunctions okTagsFuncs = new ConnectorFunctions();
        okTagsFuncs.supportQueryConstraints((c, tbl, consumer) -> consumer.accept(Collections.emptyList()));
        okTagsFuncs.supportCreateConstraint(failMatched);
        TargetFkAccess okNode = new TargetFkAccess(ctx, mockConnector(okTagsFuncs, List.of("disableForeignKey")), warnLog, mock(ClientMongoOperator.class));
        assertDoesNotThrow(() -> okNode.callCreateForeignKeys(map, Set.of(t.getId())));
        verify(warnLog).warn(contains("Failed to create a foreign key, table name: {}, sql: {}, error: {}"), any(), any(), any());
        verify(warnLog).warn(contains("Failed to create a foreign key, table name: {}, sql: {}"), any(), any());

        // L356 getTags()==null 在 try 外 -> NullPointerException
        TargetFkAccess nullTagsNode = new TargetFkAccess(ctx, mockConnector(okTagsFuncs, null), mock(ObsLogger.class), mock(ClientMongoOperator.class));
        assertThrows(NullPointerException.class, () -> nullTagsNode.callCreateForeignKeys(map, Set.of(t.getId())),
                "HazelcastTargetPdkDataNode:356 getTags()==null 在 try 外未判空直接抛 NPE");

        // L380 exceptions.size() < sqlList.size() -> IndexOutOfBoundsException
        TapConstraintException shortExceptions = new TapConstraintException("fk_edge_tbl",
                List.of(fk, fk), List.of("SQL1", "SQL2"), List.of(new SQLException("only one")));
        ConnectorFunctions shortFuncs = new ConnectorFunctions();
        shortFuncs.supportQueryConstraints((c, tbl, consumer) -> consumer.accept(Collections.emptyList()));
        shortFuncs.supportCreateConstraint((c, tbl, ev, create) -> {
            throw shortExceptions;
        });
        TargetFkAccess shortExNode = new TargetFkAccess(ctx, mockConnector(shortFuncs, List.of("disableForeignKey")), mock(ObsLogger.class), mock(ClientMongoOperator.class));
        assertThrows(IndexOutOfBoundsException.class, () -> shortExNode.callCreateForeignKeys(map, Set.of(t.getId())),
                "HazelcastTargetPdkDataNode:380 exceptions 长度小于 sqlList 时抛出 IndexOutOfBoundsException");
    }

    @Test
    @DisplayName("ENG-06.5-06 PG createTargetIndex 16 列上限、appendWrite、uniqueIndexEnable=false / unwindProcess 与 usePkAsUpdateConditions 矩阵")
    void eng06_5_06_pgCreateTargetIndexGateMatrix() throws Exception {
        // 1. >16 列上限（17 列）打 warn 不建索引 + appendWrite 跳过 + uniqueIndexEnable=false 建非唯一索引 + usePkAsUpdateConditions && createdTable 跳过冗余索引
        FakePdkToPgPair pair = newFakePdkToPgPair("idx06_mat");
        String tblOver16 = pair.table();
        String tblAppend = harness.uniqueTable("idx06_app");
        String tblNonUniq = harness.uniqueTable("idx06_nonu");
        String tblPkSkip = harness.uniqueTable("idx06_pk");
        harness.onClose(() -> {
            pair.targetJdbc().dropTableIfExists(tblAppend);
            pair.targetJdbc().dropTableIfExists(tblNonUniq);
            pair.targetJdbc().dropTableIfExists(tblPkSkip);
        });

        List<Field> fields18 = new ArrayList<>();
        List<String> cols17 = new ArrayList<>();
        fields18.add(TaskFixture.field("id", "INT", "{\"type\":8}", true, 1));
        fields18.get(0).setPrimaryKeyPosition(1);
        for (int i = 1; i <= 17; i++) {
            String cn = "c" + i;
            cols17.add(cn);
            fields18.add(TaskFixture.field(cn, "STRING", "{\"type\":10}", false, i + 1));
        }

        // (a) 17 列更新条件 + uniqueIndexEnable=false + PK 跳过（同任务三张表一次拉起，高效稳定）
        pair.source().withDefaultTable(tblNonUniq).withDefaultTable(tblPkSkip);
        Map<String, Object> row18 = new LinkedHashMap<>();
        row18.put("id", 1);
        for (String c : cols17) {
            row18.put(c, "v");
        }
        pair.source().seedBatchRow(tblOver16, row18);
        pair.source().seedBatchRow(tblNonUniq, mapOf("id", 1, "name", "n1"));
        pair.source().seedBatchRow(tblPkSkip, mapOf("id", 1, "name", "n1"));

        TaskDto taskA = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng065-06-a-" + tblOver16,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(tblOver16, tblNonUniq, tblPkSkip));
        DatabaseNode tgtA = (DatabaseNode) TaskDtoBuilder.findNode(taskA, TaskDtoBuilder.TARGET_NODE_ID);
        tgtA.setUniqueIndexEnable(false);
        Map<String, List<String>> condA = new LinkedHashMap<>();
        condA.put(tblOver16, cols17);
        condA.put(tblNonUniq, new ArrayList<>(List.of("name")));
        condA.put(tblPkSkip, new ArrayList<>(List.of("id")));
        tgtA.setUpdateConditionFieldMap(condA);

        String taskAId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), taskA,
                List.of(
                        TaskFixture.TableModelSpec.table(tblOver16, fields18),
                        TaskFixture.TableModelSpec.table(tblNonUniq, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)),
                        TaskFixture.TableModelSpec.table(tblPkSkip, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tblOver16, 1, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tblNonUniq, 1, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tblPkSkip, 1, Duration.ofSeconds(60));

            // 17 列 > MAX_INDEX_FIELDS_COUNT(16)：非主键更新条件清空 PK 标记且超 16 列上限不自动建索引，目标无任何业务索引
            Map<String, String> over16Defs = pair.targetJdbc().pgIndexDefs(tblOver16);
            assertTrue(over16Defs.isEmpty(), "更新条件列数 > 16 不应自动建索引，实际=" + over16Defs);

            // uniqueIndexEnable=false：在 name 列建出非唯一索引
            Map<String, String> nonUniqDefs = pair.targetJdbc().pgIndexDefs(tblNonUniq);
            boolean hasNonUniqName = nonUniqDefs.values().stream()
                    .anyMatch(d -> d.toLowerCase(Locale.ROOT).contains("(name)") && !d.toUpperCase(Locale.ROOT).contains("UNIQUE"));
            assertTrue(hasNonUniqName, "uniqueIndexEnable=false 应在 name 列建非唯一索引，实际=" + nonUniqDefs);

            // usePkAsUpdateConditions && createdTable：仅主键索引，无额外冗余索引
            Map<String, String> pkSkipDefs = pair.targetJdbc().pgIndexDefs(tblPkSkip);
            assertEquals(1, pkSkipDefs.size(), "usePkAsUpdateConditions && createdTable 应跳过冗余索引，实际=" + pkSkipDefs);
        } finally {
            stopCleanlyAndDropTargetTables(taskAId, pair.targetJdbc(), tblOver16, tblNonUniq, tblPkSkip);
        }

        // (b) writeStrategy=appendWrite 直接跳过 createTargetIndex（即使配置了非主键更新条件列 name）
        pair.source().withDefaultTable(tblAppend).seedBatchRow(tblAppend, mapOf("id", 1, "name", "app1"));
        TaskDto taskB = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng065-06-b-" + tblAppend,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(tblAppend));
        DatabaseNode tgtB = (DatabaseNode) TaskDtoBuilder.findNode(taskB, TaskDtoBuilder.TARGET_NODE_ID);
        tgtB.setWriteStrategy(MergeTableProperties.MergeType.appendWrite.name());
        tgtB.setUpdateConditionFieldMap(new LinkedHashMap<>(Map.of(tblAppend, new ArrayList<>(List.of("name")))));

        String taskBId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), taskB,
                List.of(TaskFixture.TableModelSpec.table(tblAppend, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tblAppend, 1, Duration.ofSeconds(60));
            Map<String, String> appendDefs = pair.targetJdbc().pgIndexDefs(tblAppend);
            assertTrue(appendDefs.values().stream().noneMatch(d -> d.toLowerCase(Locale.ROOT).contains("(name)")),
                    "writeStrategy=appendWrite 必须跳过 createTargetIndex，不应在 name 上建索引，实际=" + appendDefs);
        } finally {
            stopCleanlyAndDropTargetTables(taskBId, pair.targetJdbc(), tblAppend);
        }

        // (c) unwindProcess=true 强制将 createUnique 降为 false 建非唯一索引
        TargetIndexAccess unwindNode = new TargetIndexAccess();
        ReflectionTestUtils.setField(unwindNode, "unwindProcess", true);
        ReflectionTestUtils.setField(unwindNode, "writeStrategy", MergeTableProperties.MergeType.updateOrInsert.name());
        DatabaseNode uDto = new DatabaseNode();
        uDto.setId("tgt-unwind");
        uDto.setUniqueIndexEnable(true);
        DataProcessorContext uCtx = mock(DataProcessorContext.class);
        when(uCtx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) uDto);
        ReflectionTestUtils.setField(unwindNode, "dataProcessorContext", uCtx);
        ReflectionTestUtils.setField(unwindNode, "processorBaseContext", uCtx);

        List<TapIndex> capturedUnwindIndices = new ArrayList<>();
        ConnectorFunctions uFuncs = new ConnectorFunctions();
        uFuncs.supportQueryIndexes((c, t, consumer) -> consumer.accept(Collections.emptyList()));
        uFuncs.supportCreateIndex((c, t, ev) -> capturedUnwindIndices.addAll(ev.getIndexList()));
        unwindNode.setMockConnectorNode(mockConnector(uFuncs, List.of()));
        TapTable uTable = new TapTable("t_unwind");
        uTable.add(new TapField("id", "INT").primaryKeyPos(1));
        uTable.add(new TapField("item", "STRING"));

        unwindNode.callCreateTargetIndex(List.of("item"), true, "t_unwind", uTable, true, Collections.emptyList());
        assertEquals(1, capturedUnwindIndices.size());
        assertEquals(Boolean.FALSE, capturedUnwindIndices.get(0).getUnique(),
                "unwindProcess=true 必须将 createUnique 强制置为 false 建非唯一索引");
    }

    @Test
    @DisplayName("ENG-06.5-07 PG syncIndex 门控矩阵（syncIndexEnable=false / autoCreateTable=false / numOfRows==null / >5000000 阈值）")
    void eng06_5_07_pgSyncIndexFourGateChecksMatrix() throws Throwable {
        // 1. 真 PG 端到端：syncIndexEnable=false 时跳过源端索引 idx_src_skip；再验证 autoCreateTable=false（目标表已存在）同样跳过
        FakePdkToPgPair pair = newFakePdkToPgPair("idx07_off");
        String tblOff = pair.table();
        String srcIdxName = "idx_" + tblOff + "_src";
        TableIndexColumn col = new TableIndexColumn();
        col.setColumnName("name");
        col.setColumnPosition(1);
        col.setColumnIsAsc(true);
        TableIndex srcIdx = new TableIndex();
        srcIdx.setIndexName(srcIdxName);
        srcIdx.setUnique(false);
        srcIdx.setColumns(List.of(col));

        pair.source().seedBatchRow(tblOff, mapOf("id", 1, "name", "alice"));
        TaskDto taskOff = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng065-07-off-" + tblOff,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(tblOff));
        ((DatabaseNode) TaskDtoBuilder.findNode(taskOff, TaskDtoBuilder.TARGET_NODE_ID)).setSyncIndexEnable(false);

        String taskOffId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), taskOff,
                List.of(TaskFixture.TableModelSpec.table(tblOff, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE), List.of(srcIdx))));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tblOff, 1, Duration.ofSeconds(60));
            assertFalse(containsKeyIgnoreCase(pair.targetJdbc().pgIndexDefs(tblOff), srcIdxName),
                    "syncIndexEnable=false 时目标 PG pg_indexes 严禁创建源端索引 " + srcIdxName);
        } finally {
            stopCleanlyAndDropTargetTables(taskOffId, pair.targetJdbc(), tblOff);
        }

        // 2. 精准覆盖全部 4 类门控日志与不建索引行为：syncIndexEnable=false / autoCreateTable=false / numOfRows==null / numOfRows > 5000000
        TapTable tapTable = new TapTable("t_gate");
        TapIndex idx = new TapIndex().name("idx_gate").unique(false)
                .indexField(new TapIndexField().name("name").fieldAsc(true));
        CreateIndexFunction spyCreate = mock(CreateIndexFunction.class);

        // (a) syncIndexEnable=false -> 静默跳过（0 warn, 0 createIndex）
        ObsLogger logA = mock(ObsLogger.class);
        runSyncIndexGate(false, true, TableInfo.create().numOfRows(10L), spyCreate, logA, tapTable, List.of(idx));
        verify(logA, never()).warn(any(String.class));
        verify(spyCreate, never()).createIndex(any(), any(), any());

        // (b) autoCreateTable=false -> 打 warn("already exists and will no longer synchronize indexes")
        ObsLogger logB = mock(ObsLogger.class);
        runSyncIndexGate(true, false, TableInfo.create().numOfRows(10L), spyCreate, logB, tapTable, List.of(idx));
        verify(logB).warn(contains("already exists and will no longer synchronize indexes"), eq("t_gate"));
        verify(spyCreate, never()).createIndex(any(), any(), any());

        // (c) tableInfo.numOfRows == null -> 打 warn("records amount is unknown")
        ObsLogger logC = mock(ObsLogger.class);
        runSyncIndexGate(true, true, TableInfo.create().numOfRows(null), spyCreate, logC, tapTable, List.of(idx));
        verify(logC).warn(contains("records amount is unknown"), eq("t_gate"));
        verify(spyCreate, never()).createIndex(any(), any(), any());

        // (d) tableInfo.numOfRows > 5000000 -> 打 warn("exceeds the threshold")
        ObsLogger logD = mock(ObsLogger.class);
        runSyncIndexGate(true, true, TableInfo.create().numOfRows(5_000_001L), spyCreate, logD, tapTable, List.of(idx));
        verify(logD).warn(contains("exceeds the threshold"), eq("t_gate"), eq(HazelcastTargetPdkDataNode.CREATE_INDEX_THRESHOLD));
        verify(spyCreate, never()).createIndex(any(), any(), any());
    }

    private static void runSyncIndexGate(
            boolean syncIndexEnable,
            boolean autoCreateTable,
            TableInfo tableInfo,
            CreateIndexFunction createIndexFunction,
            ObsLogger obsLogger,
            TapTable tapTable,
            List<TapIndex> indices) {
        DatabaseNode nodeDto = new DatabaseNode();
        nodeDto.setId("tgt-gate");
        nodeDto.setSyncIndexEnable(syncIndexEnable);
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto gateTask = new TaskDto();
        gateTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        when(ctx.getTaskDto()).thenReturn(gateTask);
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) nodeDto);

        ConnectorFunctions funcs = new ConnectorFunctions();
        funcs.supportCreateIndex(createIndexFunction);
        funcs.supportGetTableInfoFunction((c, t) -> tableInfo);
        funcs.supportQueryIndexes((c, t, consumer) -> consumer.accept(Collections.emptyList()));

        TargetFkAccess node = new TargetFkAccess(ctx, mockConnector(funcs, List.of()), obsLogger, mock(ClientMongoOperator.class));
        node.callSyncIndex(tapTable.getId(), tapTable, indices, autoCreateTable);
    }

    private static ConnectorNode mockConnector(ConnectorFunctions functions, List<String> tags) {
        ConnectorNode connectorNode = mock(ConnectorNode.class);
        TapConnectorContext connectorContext = mock(TapConnectorContext.class);
        TapNodeSpecification spec = new TapNodeSpecification();
        spec.setId("postgres");
        spec.setTags(tags);
        when(connectorContext.getSpecification()).thenReturn(spec);
        when(connectorNode.getConnectorContext()).thenReturn(connectorContext);
        when(connectorNode.getConnectorFunctions()).thenReturn(functions);
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(connectorNode).applyClassLoaderContext(any(Runnable.class));
        return connectorNode;
    }

    private static TapCreateIndexEvent createIndexEvent(
            String table, String idxName, boolean unique, String fieldName, boolean asc) {
        TapCreateIndexEvent ev = new TapCreateIndexEvent();
        ev.setTableId(table);
        ev.setIndexList(new ArrayList<>(List.of(
                new TapIndex().name(idxName).unique(unique).primary(false)
                        .indexField(new TapIndexField().name(fieldName).fieldAsc(asc)))));
        long now = System.currentTimeMillis();
        ev.setReferenceTime(now);
        ev.setTime(now);
        return ev;
    }

    private static List<Field> childFkFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        id.setIsNullable(false);
        Field a = TaskFixture.field("a", "integer", "{\"type\":8}", false, 2);
        a.setIsNullable(false);
        Field b = TaskFixture.field("b", "integer", "{\"type\":8}", false, 3);
        b.setIsNullable(false);
        return Arrays.asList(id, a, b);
    }

    private static EngineFeatureHarness.DbPair newPgPair(String tablePrefix) {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres(tablePrefix);
        pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
        pair.sourceSpec().config.put("logPluginName", "pgoutput");
        return pair;
    }

    private static FakePdkToPgPair newFakePdkToPgPair(String tablePrefix) {
        RealConnectorGate.require("postgresql");
        String table = harness.uniqueTable(tablePrefix);
        FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_" + tablePrefix).withDefaultTable(table);
        harness.onClose(srcEp::close);
        TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(harness.newObjectIdHex(), srcEp.hubKey())
                .name("fake-src-" + table);

        DbForgeLeasePool.LeaseEndpoint tgt = DbForgeProvisioner.acquireSlot("pg_tgt", DbType.POSTGRESQL);
        String schema = (tgt.schema() != null && !tgt.schema().isBlank()) ? tgt.schema() : "public";
        TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.postgresql(
                harness.newObjectIdHex(), tgt.host(), tgt.port(), tgt.username(), tgt.password(), tgt.database(), schema)
                .name("pg-tgt-" + table);
        String jdbcUrl = "jdbc:postgresql://" + tgt.host() + ":" + tgt.port() + "/" + tgt.database();
        DirectDbVerifiers.DirectJdbcVerifier tgtJdbc = DirectDbVerifiers.jdbc(jdbcUrl, tgt.username(), tgt.password());
        harness.onClose(() -> tgtJdbc.dropTableIfExists(table));
        return new FakePdkToPgPair(table, srcSpec, tgtSpec, srcEp, tgtJdbc);
    }

    private static void stopCleanlyAndCleanupPgTables(
            String taskId, EngineFeatureHarness.DbPair pair, String... tables) {
        try {
            harness.stopCleanly(taskId);
        } finally {
            pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
            for (String t : tables) {
                pair.sourceJdbc().dropTableIfExists(t);
                pair.targetJdbc().dropTableIfExists(t);
            }
            EngineFeatureHarness.cleanupPgReplicationSlotsForTask(pair.sourceJdbc(), harness.tm(), taskId);
        }
    }

    private static void stopCleanlyAndDropTargetTables(
            String taskId, DirectDbVerifiers.DirectJdbcVerifier targetJdbc, String... tables) {
        try {
            harness.stopCleanly(taskId);
        } finally {
            for (String t : tables) {
                targetJdbc.dropTableIfExists(t);
            }
        }
    }

    private static boolean containsKeyIgnoreCase(Map<String, String> map, String key) {
        return getIgnoreCase(map, key) != null;
    }

    private static String getIgnoreCase(Map<String, String> map, String key) {
        for (Map.Entry<String, String> e : map.entrySet()) {
            if (e.getKey() != null && e.getKey().equalsIgnoreCase(key)) {
                return e.getValue();
            }
        }
        return null;
    }

    private static Map<String, Object> mapOf(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(String.valueOf(kv[i]), kv[i + 1]);
        }
        return m;
    }

    private record FakePdkToPgPair(
            String table,
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            FakePdkHub.Endpoint source,
            DirectDbVerifiers.DirectJdbcVerifier targetJdbc) {
    }

    private static final class TargetFkAccess extends HazelcastTargetPdkDataNode {
        private final ConnectorNode connectorNode;

        TargetFkAccess(
                DataProcessorContext ctx,
                ConnectorNode connectorNode,
                ObsLogger obsLogger,
                ClientMongoOperator mongoOperator) {
            super(ctx);
            this.connectorNode = connectorNode;
            this.obsLogger = obsLogger;
            this.clientMongoOperator = mongoOperator;
        }

        @Override
        public ConnectorNode getConnectorNode() {
            return connectorNode;
        }

        @Override
        protected boolean isRunning() {
            return true;
        }

        void callCreateForeignKeys(TapTableMap<String, TapTable> tapTableMap, Set<String> tableIds) {
            createForeignKeyConstraints(tapTableMap, tableIds);
        }

        void callSyncIndex(String tableId, TapTable tapTable, List<TapIndex> indexList, boolean autoCreateTable) {
            syncIndex(tableId, tapTable, indexList, autoCreateTable);
        }
    }

    private static final class TargetIndexAccess extends HazelcastTargetPdkDataNode {
        private ConnectorNode mockConnectorNode;

        TargetIndexAccess() {
            super(mockDataProcessorContextWithType());
            this.obsLogger = mock(ObsLogger.class);
        }

        private static DataProcessorContext mockDataProcessorContextWithType() {
            DataProcessorContext c = mock(DataProcessorContext.class);
            TaskDto t = new TaskDto();
            t.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            when(c.getTaskDto()).thenReturn(t);
            DatabaseNode n = new DatabaseNode();
            n.setId("tgt-idx-access");
            when(c.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) n);
            return c;
        }

        void setMockConnectorNode(ConnectorNode connectorNode) {
            this.mockConnectorNode = connectorNode;
        }

        @Override
        public ConnectorNode getConnectorNode() {
            return mockConnectorNode;
        }

        boolean callTapIndexEquals(TapIndex i1, TapIndex i2, boolean compareName) {
            return tapIndexEquals(i1, i2, compareName);
        }

        ObsLogger obsLoggerMock() {
            return this.obsLogger;
        }

        void callCreateTargetIndex(
                List<String> updateConditionFields,
                boolean createUnique,
                String tableId,
                TapTable tapTable,
                boolean createdTable,
                List<TapIndex> indexList) {
            createTargetIndex(updateConditionFields, createUnique, tableId, tapTable, createdTable, indexList);
        }
    }
}
