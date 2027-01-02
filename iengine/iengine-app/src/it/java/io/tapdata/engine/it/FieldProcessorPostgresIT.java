package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.testsupport.DbForgeTestGate;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RealConnectorGate;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-09.4（{@code FIELD_PROCESSOR}）PostgreSQL 关系型基准集成测试（2 条原子用例）：
 * <ol>
 *   <li>{@code ENG-09.4-007}：PG-to-PG 全量与 WAL CDC（I/U/D）下 {@code RENAME}/{@code REMOVE}/{@code CREATE}
 *       及目标物理表结构对齐验证；</li>
 *   <li>{@code ENG-09.4-008}：PG-to-PG 组合 {@code CONVERT} 与 {@code RENAME} 及关系型 DDL 类型映射校验，
 *       锁定 D1（{@code TAP-14173}）与 D2（{@code TAP-14174}）。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#176}.</p>
 */
class FieldProcessorPostgresIT {

    @Test
    @DisplayName("ENG-09.4-007: PG-to-PG 全量与 WAL CDC RENAME/REMOVE/CREATE 及目标表物理结构对齐")
    void shouldSyncAndWalCdcCompositeFieldEditAndAlignTargetTableOnPostgres() throws Exception {
        requirePostgresGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("fp_pg_007");
            String table = pair.table();
            DirectDbVerifiers.DirectJdbcVerifier src = pair.sourceJdbc();
            DirectDbVerifiers.DirectJdbcVerifier tgt = pair.targetJdbc();

            src.execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, old_name VARCHAR(64), drop_col VARCHAR(64))");
            src.executeUpdate("INSERT INTO \"" + table + "\" (id, old_name, drop_col) VALUES (?, ?, ?)", 1, "alice", "secret_1");
            src.executeUpdate("INSERT INTO \"" + table + "\" (id, old_name, drop_col) VALUES (?, ?, ?)", 2, "bob", "secret_2");

            // 1. 全量与 WAL CDC (I/U/D)：验证 RENAME + REMOVE 在 PG-to-PG 下物理列对齐与增量收敛
            tgt.execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, display_name VARCHAR(64))");

            List<FieldProcessorNode.Operation> renameRemoveOps = List.of(
                    TaskDtoBuilder.fieldOp("RENAME", "old_name", "display_name", null),
                    TaskDtoBuilder.fieldOp("REMOVE", "drop_col", null, null)
            );

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fp-pg-007",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addFieldEdit("fp-pg-007", renameRemoveOps)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, pgBasicFields());

            EngineFeatureHarness.awaitRowCount(tgt, table, 2L, Duration.ofSeconds(60));
            List<Map<String, Object>> cols = tgt.queryRows(
                    "SELECT column_name FROM information_schema.columns WHERE table_name = ? ORDER BY ordinal_position",
                    table);
            List<String> colNames = cols.stream().map(r -> String.valueOf(r.get("column_name"))).toList();
            assertEquals(List.of("id", "display_name"), colNames,
                    "目标 PG 表物理列应对齐为 [id, display_name]（drop_col 已移除）");

            Map<String, Object> r1 = tgt.queryRowByPk(table, "id", 1);
            assertNotNull(r1);
            assertEquals("alice", r1.get("display_name"));

            // WAL CDC INSERT / UPDATE / DELETE
            src.executeUpdate("INSERT INTO \"" + table + "\" (id, old_name, drop_col) VALUES (?, ?, ?)", 3, "charlie", "secret_3");
            src.executeUpdate("UPDATE \"" + table + "\" SET old_name = ?, drop_col = ? WHERE id = ?", "alice_v2", "secret_1_v2", 1);
            src.executeUpdate("DELETE FROM \"" + table + "\" WHERE id = ?", 2);

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                try {
                    Map<String, Object> u1 = tgt.queryRowByPk(table, "id", 1);
                    Map<String, Object> i3 = tgt.queryRowByPk(table, "id", 3);
                    Map<String, Object> d2 = tgt.queryRowByPk(table, "id", 2);
                    return u1 != null && "alice_v2".equals(u1.get("display_name"))
                            && i3 != null && "charlie".equals(i3.get("display_name"))
                            && d2 == null;
                } catch (SQLException e) {
                    return false;
                }
            }, "PG WAL CDC I/U/D 应在目标表收敛");

            assertNull(tgt.queryRowByPk(table, "id", 2));
            assertEquals(2L, tgt.count(table));
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty(), "PG ENG-09.4-007 运行期间不应产生错误事件");
            h.stopCleanly(taskId);

            // 2. 锁定 D2 (TAP-14174): PG-to-PG 下增加 CREATE extra_tag(String) 时，
            //    mergeSchema() 存在 schema==null NPE 且 CREATE 字段 tapType==null，导致目标 PG TapTable 未注册 extra_tag，
            //    INSERT 时忽略 extra_tag 使其保持 null 而非 ""
            EngineFeatureHarness.DbPair createPair = h.postgresToPostgres("fp_pg_007_create");
            String createTable = createPair.table();
            createPair.sourceJdbc().execute("CREATE TABLE \"" + createTable + "\" (id INT PRIMARY KEY, old_name VARCHAR(64), drop_col VARCHAR(64))");
            createPair.sourceJdbc().executeUpdate("INSERT INTO \"" + createTable + "\" (id, old_name, drop_col) VALUES (?, ?, ?)", 1, "alice", "s1");
            createPair.targetJdbc().execute("CREATE TABLE \"" + createTable + "\" (id INT PRIMARY KEY, display_name VARCHAR(64), extra_tag VARCHAR(64))");

            FieldProcessorNode.Operation createExtra = TaskDtoBuilder.fieldOp("CREATE", "extra_tag", null, "String");
            createExtra.setId(null); // 绕过 mergeSchema(schema==null) 启动 NPE
            TaskDto createTask = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fp-pg-007-create",
                            createPair.sourceSpec().id, createTable,
                            createPair.targetSpec().id, createTable)
                    .addFieldEdit("fp-pg-007-create", List.of(
                            TaskDtoBuilder.fieldOp("RENAME", "old_name", "display_name", null),
                            TaskDtoBuilder.fieldOp("REMOVE", "drop_col", null, null),
                            createExtra))
                    .build();
            String createTaskId = h.prepareAndStartCdc(createPair, createTask, pgBasicFields());
            EngineFeatureHarness.awaitRowCount(createPair.targetJdbc(), createTable, 1L, Duration.ofSeconds(60));
            Map<String, Object> createdRow = createPair.targetJdbc().queryRowByPk(createTable, "id", 1);
            assertNotNull(createdRow);
            assertEquals("alice", createdRow.get("display_name"));
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14174",
                    "FieldProcessorNode.java:L70,L121-L130 mergeSchema() CREATE 缺陷导致 PG 目标 TapTable 缺失 extra_tag，落盘值为 null 而非 \"\"",
                    "TAP-14174",
                    () -> assertEquals("", createdRow.get("extra_tag"),
                            "TAP-14174: CREATE extra_tag(String) 应在 PG 目标表落盘默认值 \"\"，实际=" + createdRow.get("extra_tag")));
            h.stopCleanly(createTaskId);
        }
    }

    @Test
    @DisplayName("ENG-09.4-008: PG-to-PG 组合 CONVERT+RENAME 与关系型 DDL 类型映射并锁定 D1 (TAP-14173) 与 D2 (TAP-14174)")
    void shouldConvertAndRenameWithRelationalDdlOnPostgres() throws Exception {
        requirePostgresGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("fp_pg_008");
            String table = pair.table();
            DirectDbVerifiers.DirectJdbcVerifier src = pair.sourceJdbc();
            DirectDbVerifiers.DirectJdbcVerifier tgt = pair.targetJdbc();

            src.execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, old_code VARCHAR(64), amount INT)");
            src.executeUpdate("INSERT INTO \"" + table + "\" (id, old_code, amount) VALUES (?, ?, ?)", 1, "C001", 42);

            FieldProcessorNode.Operation convertOp = TaskDtoBuilder.fieldOp("CONVERT", "amount", "STRING", "String");
            convertOp.setOriginalDataType("integer");
            List<FieldProcessorNode.Operation> ops = List.of(
                    TaskDtoBuilder.fieldOp("RENAME", "old_code", "code", null),
                    convertOp
            );

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fp-pg-008",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addFieldEdit("fp-pg-008", ops)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, pgConvertFields());

            // 自动建表并等待 id=1 同步完成
            EngineFeatureHarness.awaitRowCount(tgt, table, 1L, Duration.ofSeconds(60));

            // 1. 锁定 D2 (TAP-14174): FieldProcessorNode.mergeSchema() CONVERT 分支仅修改 dataType，
            //    未更新 tapType / dataTypeTemp，导致 PG 自动建表 DDL 将 amount 建为 integer 而非 character varying/text
            List<Map<String, Object>> amountColMeta = tgt.queryRows(
                    "SELECT data_type FROM information_schema.columns WHERE table_name = ? AND column_name = 'amount'",
                    table);
            assertFalse(amountColMeta.isEmpty(), "目标 PG 表应包含 amount 列");
            String pgAmountType = String.valueOf(amountColMeta.get(0).get("data_type"));
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14174",
                    "FieldProcessorNode.java:L82-L88 mergeSchema() CONVERT 未更新 tapType/dataTypeTemp，导致 PG 目标表 DDL 仍建为 integer",
                    "TAP-14174",
                    () -> assertTrue(pgAmountType.contains("char") || pgAmountType.contains("text"),
                            "TAP-14174: CONVERT amount->STRING 后 PG 目标列类型应为 varchar/text，实际=" + pgAmountType));

            // 2. 验证 RENAME old_code->code 在 PG 正常落盘，并锁定 D1 (TAP-14173):
            //    HazelcastProcessorNode.needTransformValue() 遗漏 FIELD_PROCESSOR，且目标表 amount 列返回 Integer(42) 而非 String "42"
            Map<String, Object> row = tgt.queryRowByPk(table, "id", 1);
            assertNotNull(row, "目标表应成功落盘 id=1");
            assertEquals("C001", row.get("code"), "RENAME old_code->code 应为 C001");
            Object pgAmountValue = row.get("amount");
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14173",
                    "HazelcastProcessorNode.java:L359-L365 needTransformValue() 遗漏 FIELD_PROCESSOR 且 CONVERT 未将 PG amount 落盘为 String \"42\"",
                    "TAP-14173",
                    () -> assertEquals("42", pgAmountValue,
                            "TAP-14173: CONVERT amount->STRING 后 PG 目标值应为 String \"42\"，实际="
                                    + pgAmountValue + " (" + (pgAmountValue == null ? "null" : pgAmountValue.getClass().getSimpleName()) + ")"));

            h.stopCleanly(taskId);
        }
    }

    private static void requirePostgresGates() {
        DbForgeTestGate.requireOrSkip(DbForgeProvisioner.enabled(), "DBForge",
                "需要配置 DBForge 或本地 Docker PostgreSQL 15 (wal_level=logical) 运行 FieldProcessorPostgresIT");
        RealConnectorGate.require("postgresql");
    }

    private static List<Field> pgBasicFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("old_name", "character varying(64)", "{\"type\":10}", false),
                TaskFixture.field("drop_col", "character varying(64)", "{\"type\":10}", false)
        );
    }

    private static List<Field> pgConvertFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("old_code", "character varying(64)", "{\"type\":10}", false),
                TaskFixture.field("amount", "integer", "{\"type\":8}", false)
        );
    }
}
