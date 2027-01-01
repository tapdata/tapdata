package io.tapdata.engine.it;

import com.tapdata.entity.FieldProcess;
import com.tapdata.entity.TableIndex;
import com.tapdata.entity.TableIndexColumn;
import com.tapdata.processor.FieldProcessUtil;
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
import java.util.Locale;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-09.3（{@code FIELD_ADD_DEL_PROCESSOR}）PostgreSQL 集成测试（2 条原子用例）：
 * <ol>
 *   <li>{@code ENG-09.3-09}：PostgreSQL 全量与逻辑复制增量（{@code INSERT}/{@code UPDATE}/{@code DELETE}）下
 *       删除非主键业务列并新增 {@code String}/{@code Integer} 列，通过 {@code DirectJdbcVerifier} 旁路校验目标表列结构与数据值；</li>
 *   <li>{@code ENG-09.3-10}：PostgreSQL {@code deleteAllFields=true} 仅撤回主键列与指定业务列（含索引传播），
 *       验证全量及增量按主键精准更新与删除，并以 Strict XFAIL 锁定 {@code ENG-09.3-DEF-05} 中
 *       {@code FieldProcessUtil.fieldProcess(TableIndex, ...)} 误弃撤回索引列 {@code CREATE_INDEX} 事件的缺陷。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#175}.</p>
 */
class FieldAddDelPostgresIT {

    @Test
    @DisplayName("ENG-09.3-09: PostgreSQL 全量与逻辑复制增量删非主键列并新增 String/Integer 列，DirectJdbcVerifier 旁路校验")
    void shouldRemoveNonPkAndCreateColumnsAcrossPgInitialAndLogicalCdc() throws Exception {
        requirePostgresGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("fad_pg_rm_add");
            String table = pair.table();
            DirectDbVerifiers.DirectJdbcVerifier src = pair.sourceJdbc();
            DirectDbVerifiers.DirectJdbcVerifier tgt = pair.targetJdbc();

            src.execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128), secret VARCHAR(128))");
            src.execute("ALTER TABLE \"" + table + "\" REPLICA IDENTITY FULL");
            src.executeUpdate("INSERT INTO \"" + table + "\" (id, name, secret) VALUES (?, ?, ?)", 1, "alice", "sec_1");
            src.executeUpdate("INSERT INTO \"" + table + "\" (id, name, secret) VALUES (?, ?, ?)", 2, "bob", "sec_2");

            // 预建目标表（仅包含保留列 + 新增 String/Integer 列，不含被删列 secret）以严格检验目标表列结构与写入值
            tgt.execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128), extra_str VARCHAR(128), extra_int INT)");

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fad-pg-rm-add",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addFieldAddDel("fad-pg-1", false, List.of(
                            TaskDtoBuilder.fieldOp("REMOVE", "secret", "true", null),
                            TaskDtoBuilder.fieldOp("CREATE", "extra_str", null, "String"),
                            TaskDtoBuilder.fieldOp("CREATE", "extra_int", null, "Integer")))
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, pgThreeColFields());

            EngineFeatureHarness.awaitRowCount(tgt, table, 2L, Duration.ofSeconds(60));
            List<String> targetCols = tgt.columnOrder(table).stream()
                    .map(c -> c.toLowerCase(Locale.ROOT))
                    .toList();
            assertFalse(targetCols.contains("secret"), "目标表不应包含被删列 secret，实际列=" + targetCols);
            assertTrue(targetCols.contains("extra_str"), "目标表应包含新增列 extra_str");
            assertTrue(targetCols.contains("extra_int"), "目标表应包含新增列 extra_int");

            EngineFeatureHarness.awaitRowEquals(tgt, table, "id", 1,
                    Map.of("name", "alice", "extra_str", "", "extra_int", 0), Duration.ofSeconds(30));

            // 逻辑复制增量 INSERT / UPDATE / DELETE
            src.executeUpdate("INSERT INTO \"" + table + "\" (id, name, secret) VALUES (?, ?, ?)", 3, "charlie", "sec_3");
            src.executeUpdate("UPDATE \"" + table + "\" SET name = ?, secret = ? WHERE id = ?", "alice_v2", "sec_1_v2", 1);
            src.executeUpdate("DELETE FROM \"" + table + "\" WHERE id = ?", 2);

            EngineFeatureHarness.awaitRowEquals(tgt, table, "id", 1,
                    Map.of("name", "alice_v2", "extra_str", "", "extra_int", 0), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(tgt, table, "id", 3,
                    Map.of("name", "charlie", "extra_str", "", "extra_int", 0), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(tgt, table, 2L, Duration.ofSeconds(60));
            assertNull(tgt.queryRowByPk(table, "id", 2), "CDC DELETE 应删除目标行 id=2");
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-09.3-10: PostgreSQL deleteAllFields=true 仅撤回主键与索引列，并锁定 DEF-05 撤回索引误弃缺陷")
    void shouldRollbackPkAndIndexedColOnPgAndLockCreateIndexDropDefect() throws Exception {
        requirePostgresGates();
        // Part A: 真实 PostgreSQL 全量与逻辑复制增量（deleteAllFields=true + 仅撤回 id 与 code）
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("fad_pg_delall");
            String table = pair.table();
            DirectDbVerifiers.DirectJdbcVerifier src = pair.sourceJdbc();
            DirectDbVerifiers.DirectJdbcVerifier tgt = pair.targetJdbc();

            src.execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, code VARCHAR(64), drop_col VARCHAR(128))");
            src.execute("CREATE INDEX idx_" + table + "_code ON \"" + table + "\" (code)");
            src.execute("ALTER TABLE \"" + table + "\" REPLICA IDENTITY FULL");
            src.executeUpdate("INSERT INTO \"" + table + "\" (id, code, drop_col) VALUES (?, ?, ?)", 1, "C-100", "drop_1");
            src.executeUpdate("INSERT INTO \"" + table + "\" (id, code, drop_col) VALUES (?, ?, ?)", 2, "C-200", "drop_2");

            tgt.execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, code VARCHAR(64))");

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fad-pg-delall-rollback",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addFieldAddDel("fad-pg-rb", true, List.of(
                            TaskDtoBuilder.fieldOp("REMOVE", "id", "false", null),
                            TaskDtoBuilder.fieldOp("REMOVE", "code", "false", null)))
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, pgIndexColFields());

            EngineFeatureHarness.awaitRowCount(tgt, table, 2L, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(tgt, table, "id", 1, Map.of("code", "C-100"), Duration.ofSeconds(30));

            // 逻辑复制增量 UPDATE & DELETE 按主键精准收敛
            src.executeUpdate("UPDATE \"" + table + "\" SET code = ?, drop_col = ? WHERE id = ?", "C-100-V2", "drop_1_v2", 1);
            src.executeUpdate("DELETE FROM \"" + table + "\" WHERE id = ?", 2);

            EngineFeatureHarness.awaitRowEquals(tgt, table, "id", 1, Map.of("code", "C-100-V2"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(tgt, table, 1L, Duration.ofSeconds(60));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(300), () -> {
                try {
                    return tgt.queryRowByPk(table, "id", 2) == null;
                } catch (SQLException e) {
                    return false;
                }
            }, "CDC DELETE 应按撤回主键精准删除 id=2");

            Map<String, Object> row1 = tgt.queryRowByPk(table, "id", 1);
            assertNotNull(row1);
            assertEquals("C-100-V2", row1.get("code"));
            assertFalse(row1.containsKey("drop_col"), "未撤回列 drop_col 不应存在于目标行");
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());

            h.stopCleanly(taskId);
        }

        // Part B: Strict XFAIL 锁定 ENG-09.3-DEF-05：
        // FieldProcessUtil.fieldProcess(TableIndex, List<FieldProcess>) L164-L173 在 OP_REMOVE 分支未检查
        // !"false".equals(process.getOperand())，导致仅撤回索引列 code 时 CREATE_INDEX 事件被误判为已删列并丢弃（返回 false）。
        TableIndex codeIndex = new TableIndex();
        codeIndex.setIndexName("idx_code");
        TableIndexColumn tic = new TableIndexColumn();
        tic.setColumnName("code");
        codeIndex.setColumns(List.of(tic));

        FieldProcess rollbackCodeOp = new FieldProcess();
        rollbackCodeOp.setOp("REMOVE");
        rollbackCodeOp.setField("code");
        rollbackCodeOp.setOperand("false");

        boolean keepIndex = FieldProcessUtil.fieldProcess(codeIndex, List.of(rollbackCodeOp));
        ItAssertions.expectKnownDefectAssertion(
                "TAP-14145",
                "ENG-09.3-DEF-05: FieldProcessUtil.java:L164-L173 fieldProcess(TableIndex, ...) 未排除 REMOVE(operand=\"false\") 撤回标记，误弃撤回索引列 CREATE_INDEX 事件",
                "ENG-09.3-DEF-05",
                () -> assertTrue(keepIndex,
                        "ENG-09.3-DEF-05: 索引列 code 已被 REMOVE(operand=false) 撤回保留，fieldProcess(TableIndex) 应返回 true 保留索引事件"));
    }

    private static void requirePostgresGates() {
        DbForgeTestGate.requireOrSkip(DbForgeProvisioner.enabled(), "DBForge/PostgreSQL",
                "FieldAddDelPostgresIT 需要 DBForge 或本地 Docker PostgreSQL 逻辑复制环境");
        RealConnectorGate.require("postgresql");
    }

    private static List<Field> pgThreeColFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("name", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 2),
                TaskFixture.field("secret", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 3));
    }

    private static List<Field> pgIndexColFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("code", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 2),
                TaskFixture.field("drop_col", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 3));
    }
}
