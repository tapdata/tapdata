package io.tapdata.engine.it;

import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-03.4 事务语义（大事务 ROLLBACK、多级 SAVEPOINT 部分回滚、跨表原子可见性、长未提交事务隔离、跨停机提交与状态机守卫，PostgreSQL 真库端到端）。
 *
 * <p>覆盖 {@code ENG-03-08}、{@code ENG-03-09}、{@code ENG-03.4-03}、{@code ENG-03.4-04}、
 * {@code ENG-03.4-05}、{@code ENG-03.4-06}、{@code ENG-03.4-07}、{@code ENG-03.4-08} 共 8 条 PostgreSQL 用例。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-03.4 大事务 ROLLBACK、多级 SAVEPOINT、跨表原子可见性与跨重启事务语义（PostgreSQL 真库端到端）")
class CdcTransactionAndIntegrityPostgresIT {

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
    @DisplayName("ENG-03-08 大事务 ROLLBACK 零泄漏至目标且不阻塞并发健康表同步")
    void eng03_08_largeTransactionRollbackZeroLeakDoesNotBlockHealthyTable() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("tx08_bigrb");
        String healthyTable = pair.table() + "_ok";
        String rollbackTable = pair.table() + "_rb";
        createSimpleTable(pair.sourceJdbc(), healthyTable);
        createSimpleTable(pair.sourceJdbc(), rollbackTable);
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + healthyTable + "\" (id, name) VALUES (?, ?)", 1, "seed_ok");

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng034-08-big-rollback",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(healthyTable, rollbackTable));
        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(
                        TaskFixture.TableModelSpec.table(healthyTable, simplePgFields()),
                        TaskFixture.TableModelSpec.table(rollbackTable, simplePgFields())),
                "pg-src-" + healthyTable);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), healthyTable, 1L, Duration.ofSeconds(60));

            try (HeldJdbcTransaction bigTx = pair.sourceJdbc().beginTransaction()) {
                for (int i = 1; i <= 150; i++) {
                    bigTx.executeUpdate("INSERT INTO \"" + rollbackTable + "\" (id, name) VALUES (?, ?)", i, "rb_row_" + i);
                }

                // 大事务未提交期间，健康表持续并发提交 I/U/D 并低延迟同步至目标
                for (int i = 2; i <= 6; i++) {
                    pair.sourceJdbc().executeUpdate("INSERT INTO \"" + healthyTable + "\" (id, name) VALUES (?, ?)", i, "live_" + i);
                }
                pair.sourceJdbc().executeUpdate("UPDATE \"" + healthyTable + "\" SET name = ? WHERE id = ?", "live_2_upd", 2);
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), healthyTable, "id", 2,
                        Map.of("name", "live_2_upd"), Duration.ofSeconds(60));
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), healthyTable, 6L, Duration.ofSeconds(60));
                assertEquals(0L, pair.targetJdbc().count(rollbackTable), "大事务未提交时目标回滚表必须为 0 行");

                bigTx.rollback();
            }

            // 哨兵行确认因果屏障：大事务回滚后目标仍严格 0 泄漏
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + healthyTable + "\" (id, name) VALUES (?, ?)", 99, "after_rb_sentinel");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), healthyTable, "id", 99,
                    Map.of("name", "after_rb_sentinel"), Duration.ofSeconds(60));
            assertEquals(0L, pair.targetJdbc().count(rollbackTable), "大事务 ROLLBACK 后目标表必须严格 0 泄漏");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopAndCleanupPg(taskId, pair, healthyTable, rollbackTable);
        }
    }

    @Test
    @DisplayName("ENG-03-09 SAVEPOINT 多次部分回滚与停机续跑期未提交长事务隔离")
    void eng03_09_savepointPartialRollbackAndUncommittedLongTxIsolation() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("tx09_sp");
        String table = pair.table();
        createSimpleTable(pair.sourceJdbc(), table);
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "seed");

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng034-09-savepoint-isolation",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        String taskId = harness.prepareAndStartCdc(pair, task, simplePgFields(), "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1L, Duration.ofSeconds(60));

            // 1. 同事务两次 SAVEPOINT 部分回滚后提交剩余操作
            try (HeldJdbcTransaction tx = pair.sourceJdbc().beginTransaction()) {
                tx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 10, "r10_keep");
                tx.savepoint("sp1");
                tx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 11, "r11_rolled_back");
                tx.executeUpdate("UPDATE \"" + table + "\" SET name = ? WHERE id = ?", "r10_dirty_upd", 10);
                tx.rollbackTo("sp1");
                tx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 12, "r12_keep");
                tx.savepoint("sp2");
                tx.executeUpdate("DELETE FROM \"" + table + "\" WHERE id = ?", 10);
                tx.rollbackTo("sp2");
                tx.commit();
            }
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 13, "sentinel_sp");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 13,
                    Map.of("name", "sentinel_sp"), Duration.ofSeconds(60));

            assertEquals("r10_keep", pair.targetJdbc().queryRowByPk(table, "id", 10).get("name"));
            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 11), "sp1 回滚的 id=11 绝不可泄漏");
            assertEquals("r12_keep", pair.targetJdbc().queryRowByPk(table, "id", 12).get("name"));

            // 2. 停机/续跑期未提交长事务按规则隔离，回滚后零泄漏
            try (HeldJdbcTransaction uncommittedTx = pair.sourceJdbc().beginTransaction()) {
                uncommittedTx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 20, "uncommitted_across_restart");
                harness.stopCleanly(taskId);
                harness.runtime().resubmitExistingTask(taskId);
                harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 21, "post_restart_live");
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 21,
                        Map.of("name", "post_restart_live"), Duration.ofSeconds(60));
                assertNull(pair.targetJdbc().queryRowByPk(table, "id", 20), "未提交长事务跨重启不得泄漏");
                uncommittedTx.rollback();
            }
            assertEquals(5L, pair.targetJdbc().count(table));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopAndCleanupPg(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-03.4-03 PG 单事务跨多表（INSERT/UPDATE/DELETE）原子可见性隔离")
    void eng03_4_03_singleTxMultiTableAtomicVisibilityIsolation() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("tx03_atomic");
        String tblA = pair.table() + "_a";
        String tblB = pair.table() + "_b";
        String tblC = pair.table() + "_c";
        String tblBarrier = pair.table() + "_bar";
        createSimpleTable(pair.sourceJdbc(), tblA);
        createSimpleTable(pair.sourceJdbc(), tblB);
        createSimpleTable(pair.sourceJdbc(), tblC);
        createSimpleTable(pair.sourceJdbc(), tblBarrier);

        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + tblB + "\" (id, name) VALUES (?, ?)", 1, "b_before");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + tblC + "\" (id, name) VALUES (?, ?)", 1, "c_before");

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng034-03-multi-table-atomic",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(tblA, tblB, tblC, tblBarrier));
        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(
                        TaskFixture.TableModelSpec.table(tblA, simplePgFields()),
                        TaskFixture.TableModelSpec.table(tblB, simplePgFields()),
                        TaskFixture.TableModelSpec.table(tblC, simplePgFields()),
                        TaskFixture.TableModelSpec.table(tblBarrier, simplePgFields())),
                "pg-src-" + tblA);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tblB, 1L, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tblC, 1L, Duration.ofSeconds(60));

            try (HeldJdbcTransaction tx = pair.sourceJdbc().beginTransaction()) {
                tx.executeUpdate("INSERT INTO \"" + tblA + "\" (id, name) VALUES (?, ?)", 10, "a_inserted");
                tx.executeUpdate("UPDATE \"" + tblB + "\" SET name = ? WHERE id = ?", "b_updated", 1);
                tx.executeUpdate("DELETE FROM \"" + tblC + "\" WHERE id = ?", 1);

                // 提交前写入独立屏障表，确认零脏读
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + tblBarrier + "\" (id, name) VALUES (?, ?)", 1, "before_commit");
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tblBarrier, "id", 1,
                        Map.of("name", "before_commit"), Duration.ofSeconds(60));

                assertEquals(0L, pair.targetJdbc().count(tblA), "提交前目标 A 表不可见未提交 INSERT（零脏读）");
                assertEquals("b_before", pair.targetJdbc().queryRowByPk(tblB, "id", 1).get("name"), "提交前目标 B 表不可见未提交 UPDATE");
                assertNotNull(pair.targetJdbc().queryRowByPk(tblC, "id", 1), "提交前目标 C 表不可见未提交 DELETE");

                // 原子提交
                tx.commit();
            }

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tblA, "id", 10, Map.of("name", "a_inserted"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tblB, "id", 1, Map.of("name", "b_updated"), Duration.ofSeconds(60));
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                try {
                    return pair.targetJdbc().queryRowByPk(tblC, "id", 1) == null;
                } catch (Exception e) {
                    return false;
                }
            }, "commit() 后目标 C 表 DELETE 应生效");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopAndCleanupPg(taskId, pair, tblA, tblB, tblC, tblBarrier);
        }
    }

    @Test
    @DisplayName("ENG-03.4-04 PG 嵌套多级 SAVEPOINT 连续部分回滚再提交精确保留保留点前操作")
    void eng03_4_04_nestedMultiLevelSavepointPartialRollbackPreservesOnlyBeforeSp1() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("tx04_nestedsp");
        String table = pair.table();
        createSimpleTable(pair.sourceJdbc(), table);

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng034-04-nested-sp",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        String taskId = harness.prepareAndStartCdc(pair, task, simplePgFields(), "pg-src-" + table);
        try {
            try (HeldJdbcTransaction tx = pair.sourceJdbc().beginTransaction()) {
                tx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "R1");
                tx.savepoint("sp1");
                tx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "R2");
                tx.savepoint("sp2");
                tx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 3, "R3");
                tx.rollbackTo("sp2");
                tx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 4, "R4");
                tx.rollbackTo("sp1");
                tx.commit();
            }

            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 99, "sentinel");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 99,
                    Map.of("name", "sentinel"), Duration.ofSeconds(60));

            assertEquals("R1", pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"));
            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 2), "R2 已被 sp1 回滚，严禁泄漏");
            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 3), "R3 已被 sp2 回滚，严禁泄漏");
            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 4), "R4 已被 sp1 回滚，严禁泄漏");
            assertEquals(2L, pair.targetJdbc().count(table), "目标表仅应存在 R1 与哨兵行");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopAndCleanupPg(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-03.4-05 PG 长未提交事务挂起期并发健康事务持续提交与位点前移、退出自动回滚")
    void eng03_4_05_longUncommittedTxHealthyCommitAdvancesOffsetAndAutoRollbackOnClose() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("tx05_longtx");
        String uncommittedTable = pair.table() + "_uncomm";
        String healthyTable = pair.table() + "_ok";
        createSimpleTable(pair.sourceJdbc(), uncommittedTable);
        createSimpleTable(pair.sourceJdbc(), healthyTable);

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng034-05-long-uncommitted",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(uncommittedTable, healthyTable));
        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(
                        TaskFixture.TableModelSpec.table(uncommittedTable, simplePgFields()),
                        TaskFixture.TableModelSpec.table(healthyTable, simplePgFields())),
                "pg-src-" + healthyTable);
        try {
            String prevOffset = EngineFeatureHarness.extractLatestStreamOffset(harness.tm(), taskId);

            // try-with-resources 挂起未提交长事务，退出时自动 close() 回滚
            try (HeldJdbcTransaction held = pair.sourceJdbc().beginTransaction()) {
                for (int i = 1; i <= 20; i++) {
                    held.executeUpdate("INSERT INTO \"" + uncommittedTable + "\" (id, name) VALUES (?, ?)", i, "uncommitted_" + i);
                }

                for (int round = 1; round <= 3; round++) {
                    pair.sourceJdbc().executeUpdate("INSERT INTO \"" + healthyTable + "\" (id, name) VALUES (?, ?)", round, "round_" + round);
                    EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), healthyTable, "id", round,
                            Map.of("name", "round_" + round), Duration.ofSeconds(60));
                    String expectedPrev = prevOffset;
                    ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(250), () -> {
                        String cur = EngineFeatureHarness.extractLatestStreamOffset(harness.tm(), taskId);
                        return cur != null && !Objects.equals(expectedPrev, cur);
                    }, "第 " + round + " 轮健康提交后 streamOffset 必须单调前移");
                    prevOffset = EngineFeatureHarness.extractLatestStreamOffset(harness.tm(), taskId);
                }
            } // close() 自动回滚未提交长事务

            String offsetAfterClose = prevOffset;
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + healthyTable + "\" (id, name) VALUES (?, ?)", 4, "post_close_sentinel");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), healthyTable, "id", 4,
                    Map.of("name", "post_close_sentinel"), Duration.ofSeconds(60));
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(250), () -> {
                String cur = EngineFeatureHarness.extractLatestStreamOffset(harness.tm(), taskId);
                return cur != null && !Objects.equals(offsetAfterClose, cur);
            }, "长事务自动回滚后位点应继续前移不回退");

            assertEquals(0L, pair.targetJdbc().count(uncommittedTable), "close() 自动回滚后未提交表必须严格 0 泄漏");
            assertEquals(4L, pair.targetJdbc().count(healthyTable));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopAndCleanupPg(taskId, pair, uncommittedTable, healthyTable);
        }
    }

    @Test
    @DisplayName("ENG-03.4-06 PG 单事务内同主键多步连续 DML 折叠终态一致性（I->U->U->D 与 D->I）")
    void eng03_4_06_singleTxSamePkMultiStepDmlFoldingFinalState() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("tx06_fold");
        String table = pair.table();
        createSimpleTable(pair.sourceJdbc(), table);
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "k2_initial");

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng034-06-dml-folding",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        String taskId = harness.prepareAndStartCdc(pair, task, simplePgFields(), "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1L, Duration.ofSeconds(60));

            try (HeldJdbcTransaction tx = pair.sourceJdbc().beginTransaction()) {
                // k1: INSERT -> UPDATE -> UPDATE -> DELETE
                tx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "k1_v1");
                tx.executeUpdate("UPDATE \"" + table + "\" SET name = ? WHERE id = ?", "k1_v2", 1);
                tx.executeUpdate("UPDATE \"" + table + "\" SET name = ? WHERE id = ?", "k1_v3", 1);
                tx.executeUpdate("DELETE FROM \"" + table + "\" WHERE id = ?", 1);

                // k2: DELETE -> INSERT 新值
                tx.executeUpdate("DELETE FROM \"" + table + "\" WHERE id = ?", 2);
                tx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "k2_reborn");
                tx.commit();
            }

            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 99, "sentinel_fold");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 99,
                    Map.of("name", "sentinel_fold"), Duration.ofSeconds(60));

            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 1), "k1 经 I->U->U->D 后在目标必须不存在");
            assertEquals("k2_reborn", pair.targetJdbc().queryRowByPk(table, "id", 2).get("name"),
                    "k2 经 D->I 重插后必须与源端终态逐列一致");
            assertEquals(2L, pair.targetJdbc().count(table), "总行数应精确为 2（k2 与哨兵行），无中间鬼行");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopAndCleanupPg(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-03.4-07 PG 跨停机重启期间保持未提交事务并在重启后 commit() 完整补齐")
    void eng03_4_07_uncommittedTxSpanningTaskStopRestartCompletesOnCommit() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("tx07_span");
        String table = pair.table();
        createSimpleTable(pair.sourceJdbc(), table);
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "seed");

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng034-07-span-restart",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        String taskId = harness.prepareAndStartCdc(pair, task, simplePgFields(), "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1L, Duration.ofSeconds(60));

            try (HeldJdbcTransaction spanningTx = pair.sourceJdbc().beginTransaction()) {
                spanningTx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 101, "span_1");
                spanningTx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 102, "span_2");
                spanningTx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 103, "span_3");

                // 保持事务未提交状态下停机并重启进入 CDC
                harness.stopCleanly(taskId);
                harness.runtime().resubmitExistingTask(taskId);
                harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

                // 先发一条独立哨兵行确认重启后 CDC 通道就绪，同时核对未提交事务仍未泄漏
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 100, "restarted_ready");
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 100,
                        Map.of("name", "restarted_ready"), Duration.ofSeconds(60));
                assertNull(pair.targetJdbc().queryRowByPk(table, "id", 101), "重启后提交前不得提前可见");

                // 重启完成后提交跨越停机窗的事务
                spanningTx.commit();
            }

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 5L, Duration.ofSeconds(60));
            assertEquals("span_1", pair.targetJdbc().queryRowByPk(table, "id", 101).get("name"));
            assertEquals("span_2", pair.targetJdbc().queryRowByPk(table, "id", 102).get("name"));
            assertEquals("span_3", pair.targetJdbc().queryRowByPk(table, "id", 103).get("name"));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopAndCleanupPg(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-03.4-08 HeldJdbcTransaction 事务状态机与 Savepoint 误用快速失败守卫")
    void eng03_4_08_heldJdbcTransactionStateMachineAndSavepointGuard() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("tx08_guard");
        String table = pair.table();
        createSimpleTable(pair.sourceJdbc(), table);
        try {
            // 1. rollbackTo("missing") 抛 IllegalArgumentException；commit() 后继续执行操作抛 IllegalStateException
            try (HeldJdbcTransaction tx = pair.sourceJdbc().beginTransaction()) {
                assertThrows(IllegalArgumentException.class, () -> tx.rollbackTo("missing"),
                        "不存在的 Savepoint 名应抛 IllegalArgumentException");
                tx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "committed");
                tx.commit();

                assertThrows(IllegalStateException.class, () -> tx.execute("SELECT 1"),
                        "commit() 后再次 execute 应抛 IllegalStateException");
                assertThrows(IllegalStateException.class,
                        () -> tx.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "x"),
                        "commit() 后再次 executeUpdate 应抛 IllegalStateException");
                assertThrows(IllegalStateException.class, () -> tx.savepoint("sp_after_commit"),
                        "commit() 后再次 savepoint 应抛 IllegalStateException");
            }

            // 2. rollback() 后再次执行操作抛 IllegalStateException
            try (HeldJdbcTransaction tx2 = pair.sourceJdbc().beginTransaction()) {
                tx2.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "rolled_back");
                tx2.rollback();

                assertThrows(IllegalStateException.class, () -> tx2.execute("SELECT 1"));
                assertThrows(IllegalStateException.class,
                        () -> tx2.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 3, "x"));
                assertThrows(IllegalStateException.class, () -> tx2.savepoint("sp_after_rb"));
                assertThrows(IllegalStateException.class, tx2::commit);
            }
            assertEquals(1L, pair.sourceJdbc().count(table));
        } finally {
            pair.sourceJdbc().dropTableIfExists(table);
            pair.targetJdbc().dropTableIfExists(table);
        }
    }

    private static EngineFeatureHarness.DbPair newPgPair(String prefix) {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres(prefix);
        pair.sourceSpec().config.put("logPluginName", "pgoutput");
        return pair;
    }

    private static void createSimpleTable(DirectDbVerifiers.DirectJdbcVerifier jdbc, String table) throws Exception {
        jdbc.execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
    }

    private static void stopAndCleanupPg(String taskId, EngineFeatureHarness.DbPair pair, String... tables) {
        try {
            harness.stopCleanly(taskId);
        } finally {
            for (String t : tables) {
                pair.sourceJdbc().dropTableIfExists(t);
                pair.targetJdbc().dropTableIfExists(t);
            }
            pair.sourceJdbc().executeQuietly(
                    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                            + "WHERE active = false AND slot_name LIKE 'tapdata_cdc_%'");
        }
    }

    private static List<Field> simplePgFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(64)", "{\"type\":10}", false, 2);
        return List.of(id, name);
    }
}
