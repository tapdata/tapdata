package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.CheckTaskMemoryParam;
import com.tapdata.tm.commons.task.dto.CheckTaskMemoryResult;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.services.CheckTaskMemoryHeapService;
import io.tapdata.testsupport.DbForgeTestGate;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.RealConnectorGate;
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
 * ENG-14.4（动态内存降级断点持久化与队列缩容防丢事件）PostgreSQL 集成测试（6 条原子用例）：
 * <ol>
 *   <li>{@code ENG-07-03}：PostgreSQL 全量并发写触发动态内存降级后 {@code batchOffset} 持久化与重启不重扫全表（{@code TAP-12770}）；</li>
 *   <li>{@code ENG-07-04}：PostgreSQL CDC 并发写降级后 WAL 断点持久化与停机重启无缝续跑零丢数零重数（{@code TAP-13136}）；</li>
 *   <li>{@code ENG-14.4-09}：PostgreSQL 源端多表跨 100 项边界缩容再扩容旁路逐行对账 100% 一致；</li>
 *   <li>{@code ENG-14.4-10}：{@code dynamicAdjustMemoryUsage=false/null} 对照组不启用动态内存调整且同步正常；</li>
 *   <li>{@code ENG-14.4-11}：多轮 {@code DECREASE <-> INCREASE} 下 {@code HazelcastTargetPdkBaseNode#dynamicAdjustQueueLock}
 *       目标队列重建无死锁与全量+增量零丢失；</li>
 *   <li>{@code ENG-14.4-12}：真实 PostgreSQL 库实时调用 {@code CheckTaskMemoryHeapService#checkTaskMemoryHeap} 堆内存预检。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#205}.</p>
 */
class DynamicMemoryDegradePostgresIT {

    private static final int CROSS_BOUNDARY_ROWS = 120;

    @Test
    @DisplayName("ENG-07-03: PostgreSQL 全量并发写触发动态内存降级后 batchOffset 持久化与停机重启不重扫全表 (TAP-12770)")
    void shouldPersistBatchOffsetAfterPostgresInitialDegradeAndResume() throws Exception {
        requirePostgresGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("eng144_pg_init_deg");
            String table = pair.table();
            createPgTable(pair.sourceJdbc(), table);

            String largePayload = "P".repeat(4096);
            for (int i = 1; i <= CROSS_BOUNDARY_ROWS; i++) {
                pair.sourceJdbc().executeUpdate(
                        "INSERT INTO \"" + table + "\" (id, payload) VALUES (?, ?)", i, largePayload + "_" + i);
            }

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    h.newObjectIdHex(), "it-eng144-pg-initial-degrade-resume",
                    pair.sourceSpec().id, pair.targetSpec().id,
                    List.of(table));
            enableDynamicMemory(task, 1024L, 1.0D);
            configureTargetConcurrency(task, true, 4, false, null);

            String taskId = h.prepareAndStartCdc(pair, task, pgFields());
            EngineRedLineAssertions.assertNodeRuntimeClass(
                    taskId, TaskDtoBuilder.SOURCE_NODE_ID, "HazelcastSourcePdkDataNode");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, CROSS_BOUNDARY_ROWS, Duration.ofSeconds(60));

            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> hasNonEmptyBatchOffset(h.tm().getSyncProgressHistory(taskId)),
                    "全量并发写降级后 MockTM syncProgress 应落盘 batchOffset");

            // 目标表插入哨兵行 id=-1（红线 #11：重启不得清表重扫全量）
            pair.targetJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, payload) VALUES (?, ?)", -1, "sentinel_pg_no_rescan");

            h.stopCleanly(taskId);

            // 停机窗口写入新行
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, payload) VALUES (?, ?)", 5001, "pg_after_restart");

            h.runtime().resubmitExistingTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 5001, Map.of("payload", "pg_after_restart"), Duration.ofSeconds(45));
            EngineRedLineAssertions.assertSentinelRowIntact(pair.targetJdbc(), table, "id", -1);
            assertEquals(CROSS_BOUNDARY_ROWS + 2L, pair.targetJdbc().count(table),
                    "重启续跑后目标表应精确包含 120 全量 + 1 哨兵 + 1 续跑增量");

            h.stopCleanly(taskId);
            EngineRedLineAssertions.assertNoUnexpectedErrors(logs);
        }
    }

    @Test
    @DisplayName("ENG-07-04: PostgreSQL CDC 并发写降级后 WAL 断点持久化与停机重启无缝续跑零丢数零重数 (TAP-13136)")
    void shouldPreservePostgresWalCdcParityAcrossDegradeStopAndRestart() throws Exception {
        requirePostgresGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("eng144_pg_cdc_deg");
            String table = pair.table();
            createPgTable(pair.sourceJdbc(), table);

            String largePayload = "W".repeat(4096);
            for (int i = 1; i <= 20; i++) {
                pair.sourceJdbc().executeUpdate(
                        "INSERT INTO \"" + table + "\" (id, payload) VALUES (?, ?)", i, largePayload + "_" + i);
            }

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    h.newObjectIdHex(), "it-eng144-pg-cdc-degrade-restart",
                    pair.sourceSpec().id, pair.targetSpec().id,
                    List.of(table));
            enableDynamicMemory(task, 1024L, 1.0D);
            configureTargetConcurrency(task, true, 4, true, 4);

            String taskId = h.prepareAndStartCdc(pair, task, pgFields());
            EngineRedLineAssertions.assertNodeRuntimeClass(
                    taskId, TaskDtoBuilder.SOURCE_NODE_ID, "HazelcastSourcePdkDataNode");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 20L, Duration.ofSeconds(60));

            int preCdcCount = h.tm().getSyncProgressHistory(taskId).size();

            // 降级后在线 WAL Insert / Update / Delete
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, payload) VALUES (?, ?)", 21, "wal_live_ins");
            pair.sourceJdbc().executeUpdate(
                    "UPDATE \"" + table + "\" SET payload = ? WHERE id = ?", "wal_live_upd_1", 1);
            pair.sourceJdbc().executeUpdate(
                    "DELETE FROM \"" + table + "\" WHERE id = ?", 2);

            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 21, Map.of("payload", "wal_live_ins"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 1, Map.of("payload", "wal_live_upd_1"), Duration.ofSeconds(45));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> safeQueryRow(pair.targetJdbc(), table, 2) == null,
                    "在线 WAL DELETE id=2 应在目标表生效");

            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> h.tm().getSyncProgressHistory(taskId).size() > preCdcCount,
                    "在线 WAL 变更后 syncProgress 应推进");
            EngineRedLineAssertions.assertStreamOffsetAdvanced(h.tm(), taskId, preCdcCount);

            // 优雅停机 -> 停机窗口写入 WAL Insert / Update / Delete -> 重启续跑
            h.stopCleanly(taskId);
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, payload) VALUES (?, ?)", 22, "wal_offline_ins");
            pair.sourceJdbc().executeUpdate(
                    "UPDATE \"" + table + "\" SET payload = ? WHERE id = ?", "wal_offline_upd_3", 3);
            pair.sourceJdbc().executeUpdate(
                    "DELETE FROM \"" + table + "\" WHERE id = ?", 4);

            h.runtime().resubmitExistingTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 22, Map.of("payload", "wal_offline_ins"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 3, Map.of("payload", "wal_offline_upd_3"), Duration.ofSeconds(45));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> safeQueryRow(pair.targetJdbc(), table, 4) == null,
                    "停机窗口 WAL DELETE id=4 重启后应在目标表生效");
            assertEquals(20L, pair.targetJdbc().count(table),
                    "20 初始 +2 插入 -2 删除后目标表应精确为 20 行");

            h.stopCleanly(taskId);
            EngineRedLineAssertions.assertNoUnexpectedErrors(logs);
        }
    }

    @Test
    @DisplayName("ENG-14.4-09: PostgreSQL 源端多表跨 100 项边界缩容再扩容旁路逐行对账 100% 一致")
    void shouldPreservePostgresRowParityAcrossShrinkAndExpand() throws Exception {
        requirePostgresGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("eng144_pg_shrink");
            String bigTable = pair.table() + "_big";
            String smallTable = pair.table() + "_small";
            registerExtraTableCleanup(h, pair, bigTable, smallTable);

            createPgTable(pair.sourceJdbc(), bigTable);
            createPgTable(pair.sourceJdbc(), smallTable);

            String largePayload = "S".repeat(4096);
            for (int i = 1; i <= CROSS_BOUNDARY_ROWS; i++) {
                pair.sourceJdbc().executeUpdate(
                        "INSERT INTO \"" + bigTable + "\" (id, payload) VALUES (?, ?)", i, largePayload + "_" + i);
                pair.sourceJdbc().executeUpdate(
                        "INSERT INTO \"" + smallTable + "\" (id, payload) VALUES (?, ?)", i, "sm_" + i);
            }

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    h.newObjectIdHex(), "it-eng144-pg-shrink-expand",
                    pair.sourceSpec().id, pair.targetSpec().id,
                    List.of(bigTable, smallTable));
            enableDynamicMemory(task, 1024L, 1.0D);

            List<Field> fields = pgFields();
            String taskId = h.prepareAndStartCdc(
                    pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(
                            TaskFixture.TableModelSpec.table(bigTable, fields),
                            TaskFixture.TableModelSpec.table(smallTable, fields)));

            EngineRedLineAssertions.assertNodeRuntimeClass(
                    taskId, TaskDtoBuilder.SOURCE_NODE_ID, "HazelcastSourcePdkDataNode");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), bigTable, CROSS_BOUNDARY_ROWS, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), smallTable, CROSS_BOUNDARY_ROWS, Duration.ofSeconds(60));

            for (int i = 1; i <= CROSS_BOUNDARY_ROWS; i++) {
                Map<String, Object> bigRow = pair.targetJdbc().queryRowByPk(bigTable, "id", i);
                assertNotNull(bigRow, "大载荷表缺失 id=" + i);
                assertEquals(largePayload + "_" + i, bigRow.get("payload"));

                Map<String, Object> smallRow = pair.targetJdbc().queryRowByPk(smallTable, "id", i);
                assertNotNull(smallRow, "小载荷表缺失 id=" + i);
                assertEquals("sm_" + i, smallRow.get("payload"));
            }

            int preCdcCount = h.tm().getSyncProgressHistory(taskId).size();
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + bigTable + "\" (id, payload) VALUES (?, ?)", 9001, "pg_cdc_big");
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + smallTable + "\" (id, payload) VALUES (?, ?)", 9002, "pg_cdc_small");
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), bigTable, "id", 9001, Map.of("payload", "pg_cdc_big"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), smallTable, "id", 9002, Map.of("payload", "pg_cdc_small"), Duration.ofSeconds(45));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> h.tm().getSyncProgressHistory(taskId).size() > preCdcCount,
                    "多表 WAL CDC 后 syncProgress 应推进");
            EngineRedLineAssertions.assertStreamOffsetAdvanced(h.tm(), taskId, preCdcCount);

            h.stopCleanly(taskId);
            EngineRedLineAssertions.assertNoUnexpectedErrors(logs);
        }
    }

    @Test
    @DisplayName("ENG-14.4-10: PostgreSQL 对照组 dynamicAdjustMemoryUsage=false/null 不启用动态内存调整且同步正常")
    void shouldKeepDynamicMemoryDisabledWhenFlagIsFalseOrNull() throws Exception {
        requirePostgresGates();
        runDisabledControlCase("eng144_pg_ctrl_false", Boolean.FALSE);
        runDisabledControlCase("eng144_pg_ctrl_null", null);
    }

    @Test
    @DisplayName("ENG-14.4-11: 多轮 DECREASE<->INCREASE 下目标节点 dynamicAdjustQueueLock 队列重建无死锁且全量+增量一致")
    void shouldRebuildTargetQueuesUnderDynamicAdjustQueueLockWithoutDeadlock() throws Exception {
        requirePostgresGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("eng144_pg_qrebuild");
            String t1Big = pair.table() + "_1_big";
            String t2Small = pair.table() + "_2_small";
            String t3Big = pair.table() + "_3_big";
            registerExtraTableCleanup(h, pair, t1Big, t2Small, t3Big);

            createPgTable(pair.sourceJdbc(), t1Big);
            createPgTable(pair.sourceJdbc(), t2Small);
            createPgTable(pair.sourceJdbc(), t3Big);

            String largePayload = "Q".repeat(6 * 1024);
            final int rows = 110;
            for (int i = 1; i <= rows; i++) {
                pair.sourceJdbc().executeUpdate(
                        "INSERT INTO \"" + t1Big + "\" (id, payload) VALUES (?, ?)", i, largePayload + "_t1_" + i);
                pair.sourceJdbc().executeUpdate(
                        "INSERT INTO \"" + t2Small + "\" (id, payload) VALUES (?, ?)", i, "tiny_t2_" + i);
                pair.sourceJdbc().executeUpdate(
                        "INSERT INTO \"" + t3Big + "\" (id, payload) VALUES (?, ?)", i, largePayload + "_t3_" + i);
            }

            // 按 big -> small -> big 顺序触发多轮 DECREASE -> INCREASE -> DECREASE 目标队列与消费线程池重建
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    h.newObjectIdHex(), "it-eng144-pg-target-queue-rebuild",
                    pair.sourceSpec().id, pair.targetSpec().id,
                    List.of(t1Big, t2Small, t3Big));
            enableDynamicMemory(task, 1024L, 1.0D);
            configureTargetConcurrency(task, true, 4, true, 4);

            List<Field> fields = pgFields();
            String taskId = h.prepareAndStartCdc(
                    pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(
                            TaskFixture.TableModelSpec.table(t1Big, fields),
                            TaskFixture.TableModelSpec.table(t2Small, fields),
                            TaskFixture.TableModelSpec.table(t3Big, fields)));

            EngineRedLineAssertions.assertNodeRuntimeClass(
                    taskId, TaskDtoBuilder.SOURCE_NODE_ID, "HazelcastSourcePdkDataNode");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t1Big, rows, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t2Small, rows, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t3Big, rows, Duration.ofSeconds(60));

            // 确认队列重建未造成死锁且三表均能正常接收后续 WAL CDC 事件
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + t1Big + "\" (id, payload) VALUES (?, ?)", 9991, "after_rebuild_t1");
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + t2Small + "\" (id, payload) VALUES (?, ?)", 9992, "after_rebuild_t2");
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + t3Big + "\" (id, payload) VALUES (?, ?)", 9993, "after_rebuild_t3");

            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), t1Big, "id", 9991, Map.of("payload", "after_rebuild_t1"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), t2Small, "id", 9992, Map.of("payload", "after_rebuild_t2"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), t3Big, "id", 9993, Map.of("payload", "after_rebuild_t3"), Duration.ofSeconds(45));

            h.stopCleanly(taskId);
            EngineRedLineAssertions.assertNoUnexpectedErrors(logs);
        }
    }

    @Test
    @DisplayName("ENG-14.4-12: 真实 PostgreSQL 库实时调用 CheckTaskMemoryHeapService 堆内存预检")
    void shouldExecuteLivePostgresCheckTaskMemoryHeapPrecheck() throws Exception {
        requirePostgresGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("eng144_pg_heapchk");
            String table = pair.table();
            createPgTable(pair.sourceJdbc(), table);

            String payload = "H".repeat(2048);
            for (int i = 1; i <= CROSS_BOUNDARY_ROWS; i++) {
                pair.sourceJdbc().executeUpdate(
                        "INSERT INTO \"" + table + "\" (id, payload) VALUES (?, ?)", i, payload + "_" + i);
            }
            // 刷新 PostgreSQL 统计信息，使 pg_class.reltuples / pg_relation_size 立即反映真实行数与平均行宽
            pair.sourceJdbc().execute("ANALYZE \"" + table + "\"");

            // 通过启动轻量任务将真实 PG 连接与 PDK 驱动注册至引擎与 MockTM
            TaskDto bootstrapTask = TaskDtoBuilder.buildMigrateTask(
                    h.newObjectIdHex(), "it-eng144-pg-heap-precheck-bootstrap",
                    pair.sourceSpec().id, pair.targetSpec().id,
                    List.of(table));
            String taskId = h.prepareAndStartCdc(pair, bootstrapTask, pgFields());
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, CROSS_BOUNDARY_ROWS, Duration.ofSeconds(60));

            CheckTaskMemoryHeapService service = new CheckTaskMemoryHeapService();

            // 1. 空入参应安全返回 null
            assertNull(service.checkTaskMemoryHeap(List.of()), "空参数列表应返回 null");

            // 2. 真实 PG 连接实时堆内存预检：小批量场景应返回非空评估结果且各项指标合理
            CheckTaskMemoryParam smallParam = CheckTaskMemoryParam.builder()
                    .connectionId(pair.sourceSpec().id)
                    .batchSize(100L)
                    .writeBatchSize(100)
                    .nodeSize(2)
                    .tableMap(Map.of(table, 2048L))
                    .build();
            CheckTaskMemoryResult result = service.checkTaskMemoryHeap(List.of(smallParam));
            assertNotNull(result, "真实 PostgreSQL 有数据表应返回非空 CheckTaskMemoryResult");
            assertEquals(table, result.getTableName(), "高风险表名应为目标表 " + table);
            assertNotNull(result.getInFlightEffective());
            assertTrue(result.getInFlightEffective() > 0L,
                    "inFlightEffective 应大于 0，实际=" + result.getInFlightEffective());
            assertTrue(result.getInFlightEffective() <= CROSS_BOUNDARY_ROWS,
                    "inFlightEffective 应受实际行数钳位，实际=" + result.getInFlightEffective());
            assertNotNull(result.getEstimatedWithOverhead());
            assertFalse(result.getEstimatedWithOverhead().isBlank());
            assertNotNull(result.getSafeThreshold());
            assertFalse(result.getSafeThreshold().isBlank());
            assertNotNull(result.getRealFree());
            assertFalse(result.getRealFree().isBlank());
            assertNotNull(result.getAvgSize());
            assertFalse(result.getAvgSize().isBlank());
            assertEquals(Boolean.TRUE, result.getIsSafe(),
                    "120 行 2 KiB 小表预估内存应处于堆安全水位内，结果=" + result);

            h.stopCleanly(taskId);
            EngineRedLineAssertions.assertNoUnexpectedErrors(logs);
        }
    }

    private static void runDisabledControlCase(String prefix, Boolean dynamicAdjustFlag) throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            String taskIdHex = h.newObjectIdHex();
            try (LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine", "job-file-log-" + taskIdHex)) {
                EngineFeatureHarness.DbPair pair = h.postgresToPostgres(prefix);
                String table = pair.table();
                createPgTable(pair.sourceJdbc(), table);

                String largePayload = "D".repeat(8 * 1024);
                for (int i = 1; i <= 15; i++) {
                    pair.sourceJdbc().executeUpdate(
                            "INSERT INTO \"" + table + "\" (id, payload) VALUES (?, ?)", i, largePayload + "_" + i);
                }

                TaskDto task = TaskDtoBuilder.buildMigrateTask(
                        taskIdHex, "it-" + prefix,
                        pair.sourceSpec().id, pair.targetSpec().id,
                        List.of(table));
                task.setDynamicAdjustMemoryUsage(dynamicAdjustFlag);
                task.setDynamicAdjustMemoryThresholdByte(1024L);
                task.setDynamicAdjustMemorySampleRate(1.0D);

                String taskId = h.prepareAndStartCdc(pair, task, pgFields());
                EngineRedLineAssertions.assertNodeRuntimeClass(
                        taskId, TaskDtoBuilder.SOURCE_NODE_ID, "HazelcastSourcePdkDataNode");
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 15L, Duration.ofSeconds(45));

                pair.sourceJdbc().executeUpdate(
                        "INSERT INTO \"" + table + "\" (id, payload) VALUES (?, ?)", 16, "ctrl_cdc_ok");
                EngineFeatureHarness.awaitRowEquals(
                        pair.targetJdbc(), table, "id", 16, Map.of("payload", "ctrl_cdc_ok"), Duration.ofSeconds(45));

                assertFalse(logs.contains("INFO", "Enable dynamic memory adjustment"),
                        "dynamicAdjustMemoryUsage=" + dynamicAdjustFlag + " 对照组不应启用动态内存调整");
                assertTrue(h.tm().getMonitoringLogs(taskId).stream()
                                .noneMatch(m -> String.valueOf(m).contains("Enable dynamic memory adjustment")),
                        "dynamicAdjustMemoryUsage=" + dynamicAdjustFlag + " 对照组任务监控日志中不应出现启用记录");

                h.stopCleanly(taskId);
                EngineRedLineAssertions.assertNoUnexpectedErrors(logs);
            }
        }
    }

    private static void requirePostgresGates() {
        DbForgeTestGate.requireOrSkip(
                DbForgeTestGate.isDbForgeConfigured(),
                "DBForge",
                "DynamicMemoryDegradePostgresIT 需要真实 PostgreSQL 数据库");
        RealConnectorGate.require("postgresql");
    }

    private static void createPgTable(DirectDbVerifiers.DirectJdbcVerifier jdbc, String table) throws SQLException {
        jdbc.execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, payload TEXT)");
    }

    private static void enableDynamicMemory(TaskDto task, long thresholdBytes, double sampleRate) {
        task.setDynamicAdjustMemoryUsage(true);
        task.setDynamicAdjustMemoryThresholdByte(thresholdBytes);
        task.setDynamicAdjustMemorySampleRate(sampleRate);
    }

    private static void configureTargetConcurrency(
            TaskDto task, boolean initialConcurrent, Integer initialNum,
            boolean cdcConcurrent, Integer cdcNum) {
        Node<?> target = TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        if (target instanceof DataParentNode<?> dpn) {
            dpn.setInitialConcurrent(initialConcurrent);
            if (initialNum != null) {
                dpn.setInitialConcurrentWriteNum(initialNum);
            }
            dpn.setCdcConcurrent(cdcConcurrent);
            if (cdcNum != null) {
                dpn.setCdcConcurrentWriteNum(cdcNum);
            }
        }
    }

    private static void registerExtraTableCleanup(
            EngineFeatureHarness h, EngineFeatureHarness.DbPair pair, String... tables) {
        h.onClose(() -> {
            for (String t : tables) {
                try {
                    pair.sourceJdbc().dropTableIfExists(t);
                } catch (Exception ignored) {
                    // best effort cleanup
                }
                try {
                    pair.targetJdbc().dropTableIfExists(t);
                } catch (Exception ignored) {
                    // best effort cleanup
                }
            }
        });
    }

    private static Map<String, Object> safeQueryRow(
            DirectDbVerifiers.DirectJdbcVerifier jdbc, String table, int id) {
        try {
            return jdbc.queryRowByPk(table, "id", id);
        } catch (SQLException e) {
            return null;
        }
    }

    private static boolean hasNonEmptyBatchOffset(List<Map<String, Object>> history) {
        if (history == null || history.isEmpty()) {
            return false;
        }
        for (Map<String, Object> snap : history) {
            if (snap == null) {
                continue;
            }
            for (Object val : snap.values()) {
                if (val != null && String.valueOf(val).contains("batchOffset")) {
                    return true;
                }
            }
        }
        return false;
    }

    private static List<Field> pgFields() {
        Field id = new Field();
        id.setFieldName("id");
        id.setOriginalFieldName("id");
        id.setDataType("int4");
        id.setPrimaryKey(true);
        id.setPrimaryKeyPosition(1);

        Field payload = new Field();
        payload.setFieldName("payload");
        payload.setOriginalFieldName("payload");
        payload.setDataType("text");

        return List.of(id, payload);
    }
}
