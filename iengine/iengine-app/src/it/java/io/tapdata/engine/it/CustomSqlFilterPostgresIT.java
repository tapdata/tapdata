package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-03.5 增量流条件过滤（PostgreSQL 真库端到端，覆盖 {@code ENG-03.5-14}、{@code ENG-03.5-15}）。
 *
 * <p>单类共享 {@link EngineFeatureHarness} 复用 DBForge PG 源/目标租约（每条测试独占随机表名，
 * 并在 {@code finally} 中严格优雅停机、回收非活跃复制槽并清理测试表，杜绝串表与复制槽泄漏）。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-03.5 增量流条件过滤（PostgreSQL 真库端到端）")
class CustomSqlFilterPostgresIT {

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
    @DisplayName("ENG-03.5-14 PostgreSQL REPLICA IDENTITY FULL 带 before 的 UPDATE 四象限端到端过滤落库")
    void eng03_5_14_pgReplicaIdentityFullUpdateFourQuadrantsEndToEnd() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("csf14_pg");
        String table = pair.table();
        createScoreTableWithReplicaIdentityFull(pair.sourceJdbc(), table);

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng035-14-pg-quad-" + table,
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDtoBuilder.configureTableFilter(task, true, List.of(
                op("status", "ACTIVE", 5),
                op("score", 60, QueryOperator.GTE)));

        String taskId = prepareAndStartPgCdc(pair, task, pgScoreFields());
        try {
            // 1. CDC 阶段先写入 4 条基线行 + 哨兵行 id=90，确保 T/F 初始落库状态清晰
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, score, status) VALUES (?, ?, ?)", 1, 70, "ACTIVE");
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, score, status) VALUES (?, ?, ?)", 2, 40, "INACTIVE");
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, score, status) VALUES (?, ?, ?)", 3, 50, "ACTIVE");
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, score, status) VALUES (?, ?, ?)", 4, 80, "ACTIVE");
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, score, status) VALUES (?, ?, ?)", 90, 100, "ACTIVE");

            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 90, Map.of("score", 100, "status", "ACTIVE"), Duration.ofSeconds(60));
            assertNotNull(pair.targetJdbc().queryRowByPk(table, "id", 1), "初始命中行 id=1 应落目标 PG");
            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 2), "初始未命中行 id=2 不应落目标 PG");
            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 3), "初始未命中行 id=3 不应落目标 PG");
            assertNotNull(pair.targetJdbc().queryRowByPk(table, "id", 4), "初始命中行 id=4 应落目标 PG");
            assertEquals(3L, pair.targetJdbc().count(table), "基线阶段目标 PG 应仅有 id=1,4,90 共 3 行");

            // 2. 依次执行四象限 UPDATE（REPLICA IDENTITY FULL 使 WAL 携带完整 before）+ 因果屏障哨兵 id=99
            // T→T: (ACTIVE, 70) -> (ACTIVE, 85) 保持原地 UPDATE
            pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET score = ? WHERE id = ?", 85, 1);
            // F→F: (INACTIVE, 40) -> (INACTIVE, 55) 过滤丢弃
            pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET score = ? WHERE id = ?", 55, 2);
            // F→T: (ACTIVE, 50) -> (ACTIVE, 75) 转 INSERT 新增完整行
            pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET score = ? WHERE id = ?", 75, 3);
            // T→F: (ACTIVE, 80) -> (INACTIVE, 80) 转 DELETE 物理删除
            pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET status = ? WHERE id = ?", "INACTIVE", 4);
            // 因果屏障哨兵
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, score, status) VALUES (?, ?, ?)", 99, 100, "ACTIVE");

            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 99, Map.of("score", 100, "status", "ACTIVE"), Duration.ofSeconds(60));

            // 3. 旁路直查目标 PG 表校验四象限最终态
            Map<String, Object> row1 = pair.targetJdbc().queryRowByPk(table, "id", 1);
            assertNotNull(row1, "T→T 原地更新行 id=1 必须存在");
            assertEquals(85, ((Number) row1.get("score")).intValue(), "T→T 行 id=1 score 应更新为 85");
            assertEquals("ACTIVE", row1.get("status"));

            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 2), "F→F 行 id=2 严禁插入目标 PG");

            Map<String, Object> row3 = pair.targetJdbc().queryRowByPk(table, "id", 3);
            assertNotNull(row3, "F→T 行 id=3 必须转为 INSERT 写入完整行");
            assertEquals(75, ((Number) row3.get("score")).intValue(), "F→T 行 id=3 score 应为 75");
            assertEquals("ACTIVE", row3.get("status"), "F→T 行 id=3 status 应完整写入 ACTIVE");

            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 4), "T→F 行 id=4 必须已物理删除");
            assertEquals(4L, pair.targetJdbc().count(table), "四象限收敛后目标 PG 应精确为 4 行（1,3,90,99）");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "PG 四象限过滤不应产生 errorEvents: " + harness.tm().getErrorEvents(taskId));
        } finally {
            harness.stopCleanly(taskId);
            cleanupPgTableAndInactiveSlots(pair, table);
        }
    }

    @Test
    @DisplayName("ENG-03.5-15 PostgreSQL 数值条件 score < 10 等值边界（9/10/11）与跨界 UPDATE 端到端回归")
    void eng03_5_15_pgNumberUtilLtBoundaryAndCrossingUpdatesRegression() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("csf15_pg");
        String table = pair.table();
        createScoreTableWithReplicaIdentityFull(pair.sourceJdbc(), table);

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng035-15-pg-lt-" + table,
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDtoBuilder.configureTableFilter(task, true, List.of(op("score", 10, QueryOperator.LT)));

        String taskId = prepareAndStartPgCdc(pair, task, pgScoreFields());
        try {
            // 1. CDC 阶段插入三点边界 9/10/11 + 正常对照组 id=4(5) + 哨兵 id=90(1)
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, score, status) VALUES (?, ?, ?)", 1, 9, "lt9");
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, score, status) VALUES (?, ?, ?)", 2, 10, "eq10");
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, score, status) VALUES (?, ?, ?)", 3, 11, "gt11");
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, score, status) VALUES (?, ?, ?)", 4, 5, "ctrl5");
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, score, status) VALUES (?, ?, ?)", 90, 1, "sentinel1");

            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 90, Map.of("score", 1, "status", "sentinel1"), Duration.ofSeconds(60));

            // 确定性正常对照组硬断言（防假 XFAIL）：9 必落库、11 必拦截、正常对照 id=4 必落库
            Map<String, Object> initialRow1 = pair.targetJdbc().queryRowByPk(table, "id", 1);
            assertNotNull(initialRow1, "正常对照组：score=9 (< 10) 必须落库目标 PG");
            assertEquals(9, ((Number) initialRow1.get("score")).intValue());
            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 3), "正常对照组：score=11 (> 10) 必须被拦截");
            assertNotNull(pair.targetJdbc().queryRowByPk(table, "id", 4), "正常对照组：score=5 (< 10) 必须落库");

            Map<String, Object> eq10AfterInsert = pair.targetJdbc().queryRowByPk(table, "id", 2);

            // 2. 依次执行跨界 UPDATE：10→11、11→10、9→10，以及正常对照组 UPDATE 5→6 + 哨兵 id=99(2)
            pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET score = ?, status = ? WHERE id = ?", 11, "10to11", 2);
            pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET score = ?, status = ? WHERE id = ?", 10, "11to10", 3);
            pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET score = ?, status = ? WHERE id = ?", 10, "9to10", 1);
            pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET score = ?, status = ? WHERE id = ?", 6, "ctrl6", 4);
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, score, status) VALUES (?, ?, ?)", 99, 2, "sentinel2");

            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 99, Map.of("score", 2, "status", "sentinel2"), Duration.ofSeconds(60));

            // 确定性正常对照组硬断言（防假 XFAIL）：id=4 正常 T→T 更新至 score=6 且 0 errorEvents
            Map<String, Object> ctrlRow4 = pair.targetJdbc().queryRowByPk(table, "id", 4);
            assertNotNull(ctrlRow4, "正常对照组：id=4 (5→6) 应保持存在");
            assertEquals(6, ((Number) ctrlRow4.get("score")).intValue(), "正常对照组：id=4 score 应原地更新为 6");
            assertEquals("ctrl6", ctrlRow4.get("status"));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "数值过滤任务不应产生 errorEvents: " + harness.tm().getErrorEvents(taskId));

            // 3. 采集目标 PG 最终快照，按严格 < 10 数学语义锁定既有缺陷 tapdata/tapdata-baseit#126/ENG-DEF-57
            Map<String, Object> finalRow1 = pair.targetJdbc().queryRowByPk(table, "id", 1);
            Map<String, Object> finalRow2 = pair.targetJdbc().queryRowByPk(table, "id", 2);
            Map<String, Object> finalRow3 = pair.targetJdbc().queryRowByPk(table, "id", 3);
            List<Map<String, Object>> illegalGe10Rows = pair.targetJdbc().queryRows(
                    "SELECT id, score, status FROM \"" + table + "\" WHERE score >= 10 ORDER BY id");

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#126/ENG-DEF-57",
                    "NumberUtil:34 compareResult < 1 导致 PG score < 10 放行等值 10 且 10→11/11→10/9→10 跨界 UPDATE 错转 I/D",
                    "score=10",
                    () -> assertAll(
                            () -> assertNull(eq10AfterInsert, "条件 score < 10 严禁在插入时放行等值 score=10，实际=" + eq10AfterInsert),
                            () -> assertNull(finalRow2, "10→11 跨界 UPDATE 应为 F→F 丢弃，目标不应存在 id=2: " + finalRow2),
                            () -> assertNull(finalRow3, "11→10 跨界 UPDATE 应为 F→F 丢弃，严禁错转 INSERT 写脏行 score=10: " + finalRow3),
                            () -> assertNull(finalRow1, "9→10 跨界 UPDATE 应为 T→F 转 DELETE 物理删除，严禁留脏值 score=10: " + finalRow1),
                            () -> assertTrue(illegalGe10Rows.isEmpty(),
                                    "目标 PG 严禁残留任何 score >= 10 的行（含 score=10），实际=" + illegalGe10Rows)
                    ));
        } finally {
            harness.stopCleanly(taskId);
            cleanupPgTableAndInactiveSlots(pair, table);
        }
    }

    private static void createScoreTableWithReplicaIdentityFull(
            DirectDbVerifiers.DirectJdbcVerifier sourceJdbc, String table) throws SQLException {
        sourceJdbc.execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, score INT, status VARCHAR(32))");
        sourceJdbc.execute("ALTER TABLE \"" + table + "\" REPLICA IDENTITY FULL");
    }

    private static List<Field> pgScoreFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field score = TaskFixture.field("score", "integer", "{\"type\":8}", false, 2);
        Field status = TaskFixture.field("status", "character varying(32)", "{\"type\":10}", false, 3);
        return Arrays.asList(id, score, status);
    }

    private static QueryOperator op(String key, Object value, int operator) {
        QueryOperator qo = new QueryOperator();
        qo.setKey(key);
        qo.setValue(value);
        qo.setOperator(operator);
        return qo;
    }

    private static String prepareAndStartPgCdc(
            EngineFeatureHarness.DbPair pair, TaskDto taskDto, List<Field> fields) {
        String isolatedSourceId = "pg-src-" + pair.table();
        Node<?> srcNode = TaskDtoBuilder.findNode(taskDto, TaskDtoBuilder.SOURCE_NODE_ID);
        srcNode.setId(isolatedSourceId);
        for (Edge edge : taskDto.getDag().getEdges()) {
            if (TaskDtoBuilder.SOURCE_NODE_ID.equals(edge.getSource())) {
                edge.setSource(isolatedSourceId);
            }
        }
        taskDto.setDag(DAG.build(taskDto.getDag().toDag()));
        TaskFixture.prepareCustom(
                harness.runtime(),
                taskDto,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(isolatedSourceId, List.of(TaskFixture.TableModelSpec.table(pair.table(), fields))));
        String taskId = harness.runtime().submitTask(taskDto);
        harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
        harness.runtime().awaitSyncStage(taskId, "CDC", 120);
        return taskId;
    }

    private static void cleanupPgTableAndInactiveSlots(EngineFeatureHarness.DbPair pair, String table) {
        pair.sourceJdbc().dropTableIfExists(table);
        pair.targetJdbc().dropTableIfExists(table);
        pair.sourceJdbc().executeQuietly(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                        + "WHERE active = false AND slot_name LIKE 'tapdata_cdc_%'");
    }
}
