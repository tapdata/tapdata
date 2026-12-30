package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.TaskResetEventDto;
import io.tapdata.flow.engine.V2.entity.PdkStateMap;
import io.tapdata.flow.engine.V2.exactlyonce.ExactlyOnceUtil;
import io.tapdata.flow.engine.V2.exactlyonce.write.ExactlyOnceWriteCleaner;
import io.tapdata.flow.engine.V2.exactlyonce.write.ExactlyOnceWriteCleanerEntity;
import io.tapdata.flow.engine.V2.task.OpType;
import io.tapdata.flow.engine.V2.task.cleaner.NodeResetDesc;
import io.tapdata.flow.engine.V2.task.cleaner.TaskCleanerContext;
import io.tapdata.flow.engine.V2.task.cleaner.TaskCleanerService;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskService;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import io.tapdata.testsupport.util.ItAssertions;
import io.tapdata.websocket.handler.DataSyncEventHandler;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-01.4 PostgreSQL 逻辑复制槽释放与清理回归：删除任务释槽零残留、重置释旧槽并二次重建全量+增量、
 * PG 不可达释槽失败上报 {@code TASK_FAILED} 及恢复连通后重试清槽，以及 PG 目标
 * {@code _TAP_EXACTLY_ONCE_CACHE} 按时间窗清理与同事件身份重放验证（PostgreSQL 真库端到端）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#114} 4 条 PostgreSQL 用例：
 * {@code ENG-01.4-09}、{@code ENG-01.4-10}、{@code ENG-01.4-11}、{@code ENG-01.4-12}。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-01.4 PG 逻辑复制槽清理、断连重试与 ExactlyOnce 时间窗清理（PostgreSQL 真库）")
class TaskCleanerAndReplicationSlotPostgresIT {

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
    @DisplayName("ENG-01.4-09 删除 PostgreSQL CDC 任务通过 TaskDeleteCleaner 释放 PG 逻辑复制槽零残留")
    void eng01_4_09_deletePgCdcTaskDropsReplicationSlotZeroResidue() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("del_slot");
        String table = pair.table();
        String srcNodeId = "pg-src-" + table;
        String srcUrl = pgJdbcUrl(pair.sourceSpec());
        String srcUser = String.valueOf(pair.sourceSpec().config.get("user"));
        String srcPwd = String.valueOf(pair.sourceSpec().config.get("password"));
        String taskId = harness.newObjectIdHex();
        final String[] ownedSlot = new String[1];

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        harness.trackTask(taskId);
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd, ownedSlot[0]));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "slot_seed");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    taskId, "it-eng014-09-del-slot",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.pgIntPkFields(), srcNodeId);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "slot_seed"), Duration.ofSeconds(60));

            // 按 taskId 从本任务 MonitoringLogs 精确获取归属槽名，并验证该槽在 PG 中真实存在且处于活跃状态
            String createdSlot = Stage6ALifecycleSupport.awaitPgSlotForTask(
                    harness.tm(), taskId, Collections.emptySet(), srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));
            ownedSlot[0] = createdSlot;
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200), () -> {
                try {
                    return Stage6ALifecycleSupport.pgSlotActive(srcUrl, srcUser, srcPwd, createdSlot);
                } catch (SQLException e) {
                    return false;
                }
            }, "运行中 PG CDC 任务归属复制槽 " + createdSlot + " 在 pg_replication_slots 中必须处于 active=true");

            // 停机后通过 DataSyncEventHandler#handle 投递 opType=delete 触发 TaskDeleteCleaner
            harness.stopCleanly(taskId);
            DataSyncEventHandler handler = new DataSyncEventHandler();
            handler.initialize(harness.runtime().getBean(ClientMongoOperator.class));
            Map<String, Object> delEvent = new HashMap<>();
            delEvent.put("taskId", taskId);
            delEvent.put("opType", OpType.DELETE.getOp());
            handler.handle(delEvent);

            // 断言 TaskResetLogs 含 external_resource(SUCCEED)、state(SUCCEED) 与 TASK_SUCCEED
            List<Map<String, Object>> logs = findResetLogs(taskId);
            assertTrue(logs.stream().anyMatch(l ->
                            NodeResetDesc.task_reset_pdk_node_external_resource.name().equals(l.get("describe"))
                                    && TaskResetEventDto.ResetStatusEnum.SUCCEED.name().equals(l.get("status"))),
                    "删除 PG CDC 任务必须记录 task_reset_pdk_node_external_resource(SUCCEED)，实际=" + logs);
            assertTrue(logs.stream().anyMatch(l ->
                            NodeResetDesc.task_reset_pdk_node_state.name().equals(l.get("describe"))
                                    && TaskResetEventDto.ResetStatusEnum.SUCCEED.name().equals(l.get("status"))),
                    "删除 PG CDC 任务必须记录 task_reset_pdk_node_state(SUCCEED)");
            assertEquals(TaskResetEventDto.ResetStatusEnum.TASK_SUCCEED.name(),
                    logs.get(logs.size() - 1).get("status"));

            // 旁路直查 PG pg_replication_slots 确认该复制槽已物理删除零残留
            assertFalse(Stage6ALifecycleSupport.pgSlotExists(srcUrl, srcUser, srcPwd, createdSlot),
                    "TaskDeleteCleaner 执行后 PG 复制槽 " + createdSlot + " 必须物理删除零残留");
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-01.4-10 重置 PostgreSQL CDC 任务释放旧复制槽并清零状态后二次全量+增量重建")
    void eng01_4_10_resetPgCdcDropsOldSlotClearsStateAndRebuildsFullPlusCdc() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("rst_slot");
        String table = pair.table();
        String srcNodeId = "pg-src-" + table;
        String srcUrl = pgJdbcUrl(pair.sourceSpec());
        String srcUser = String.valueOf(pair.sourceSpec().config.get("user"));
        String srcPwd = String.valueOf(pair.sourceSpec().config.get("password"));
        String taskId = harness.newObjectIdHex();
        final String[] firstSlotHolder = new String[1];
        final String[] secondSlotHolder = new String[1];

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        harness.trackTask(taskId);
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd,
                firstSlotHolder[0], secondSlotHolder[0]));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "v1_row");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    taskId, "it-eng014-10-reset-rebuild",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            TaskDtoBuilder.configureTargetWrite(task, "dropTable", null, null, null, null, null);
            harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.pgIntPkFields(), srcNodeId);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "v1_row"), Duration.ofSeconds(60));

            String firstSlot = Stage6ALifecycleSupport.awaitPgSlotForTask(
                    harness.tm(), taskId, Collections.emptySet(), srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));
            firstSlotHolder[0] = firstSlot;
            harness.stopCleanly(taskId);

            // 清理前正对照：通过官方 PdkStateMap 接口校验连接器写入的真实槽状态键与连接器无关的哨兵键均存在（避免空键假绿）
            Node<?> srcNode = TaskDtoBuilder.findNode(task, srcNodeId);
            PdkStateMap stateMapBeforeReset = new PdkStateMap(HazelcastTaskService.getHazelcastInstance(), srcNode);
            String probeKey = "it_state_probe_" + taskId.substring(16);
            stateMapBeforeReset.put(probeKey, "alive_before_reset");
            assertEquals("alive_before_reset", stateMapBeforeReset.get(probeKey),
                    "重置前连接器无关的哨兵键必须成功写入 PdkStateMap");
            assertEquals(firstSlot, stateMapBeforeReset.get("tapdata_pg_slot"),
                    "重置前源节点 PdkStateMap 必须保存首轮归属复制槽 " + firstSlot);

            // 执行 opType=reset 触发 TaskResetCleaner
            TaskCleanerService.clean(
                    new TaskCleanerContext(taskId, harness.runtime().getBean(ClientMongoOperator.class)),
                    OpType.RESET.getOp());

            assertFalse(Stage6ALifecycleSupport.pgSlotExists(srcUrl, srcUser, srcPwd, firstSlot),
                    "opType=reset 后旧 PG 逻辑复制槽 " + firstSlot + " 必须已物理释放");

            // 核对清理后连接器无关哨兵键与旧复制槽状态键均已清零
            PdkStateMap stateMapAfterReset = new PdkStateMap(HazelcastTaskService.getHazelcastInstance(), srcNode);
            assertNull(stateMapAfterReset.get(probeKey),
                    "重置后源节点 PdkStateMap 连接器无关哨兵键必须清零");
            assertNull(stateMapAfterReset.get("tapdata_pg_slot"),
                    "重置后源节点 PdkStateMap 旧复制槽状态键 tapdata_pg_slot 必须清零");

            // 清理任务进度并重启，验证二次全量 + 新建复制槽 + 实时增量 I/U/D 全部正常落目标 PG
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "v2_full_row");
            Map<String, Object> taskDoc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
            assertNotNull(taskDoc);
            taskDoc.remove("syncProgress");
            if (taskDoc.get("attrs") instanceof Map<?, ?> attrs) {
                @SuppressWarnings("unchecked")
                Map<String, Object> mutable = new HashMap<>((Map<String, Object>) attrs);
                mutable.remove("syncProgress");
                mutable.remove("milestone");
                mutable.remove("nodeMilestones");
                taskDoc.put("attrs", mutable);
            }
            taskDoc.put("status", TaskDto.STATUS_WAIT_RUN);
            harness.tm().upsert(EngineRuntime.TASK_COLLECTION, taskDoc);

            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 90);
            String secondSlot = Stage6ALifecycleSupport.awaitPgSlotForTask(
                    harness.tm(), taskId, Set.of(firstSlot), srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));
            secondSlotHolder[0] = secondSlot;
            assertNotEquals(firstSlot, secondSlot, "重置重建后必须使用全新逻辑复制槽，不得复用已释放旧槽");

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "v2_full_row"), Duration.ofSeconds(60));

            // 写入实时增量 I/U/D 验证新复制槽畅通无阻
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 3, "v2_cdc_ins");
            pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET name = ? WHERE id = ?", "v2_cdc_upd", 1);
            pair.sourceJdbc().executeUpdate("DELETE FROM \"" + table + "\" WHERE id = ?", 2);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 3, Map.of("name", "v2_cdc_ins"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "v2_cdc_upd"), Duration.ofSeconds(60));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                try {
                    return pair.targetJdbc().queryRowByPk(table, "id", 2) == null;
                } catch (Exception e) {
                    return false;
                }
            }, "重置后新建复制槽的实时 DELETE 必须同步落目标");

            harness.stopCleanly(taskId);
            TaskCleanerService.clean(
                    new TaskCleanerContext(taskId, harness.runtime().getBean(ClientMongoOperator.class)),
                    OpType.DELETE.getOp());
            // 明确校验第二槽已被物理释放，禁止未经确认即清空句柄
            assertFalse(Stage6ALifecycleSupport.pgSlotExists(srcUrl, srcUser, srcPwd, secondSlot),
                    "TaskDeleteCleaner 执行后第二轮新建复制槽 " + secondSlot + " 必须已物理释放");
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-01.4-11 PostgreSQL 不可达致释槽失败上报 TASK_FAILED 及恢复连通后重试清槽")
    void eng01_4_11_unreachablePgReportsTaskFailedOnSlotReleaseAndRecoversOnRetry() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("fail_slot");
        String table = pair.table();
        String srcNodeId = "pg-src-" + table;
        String srcUrl = pgJdbcUrl(pair.sourceSpec());
        String srcUser = String.valueOf(pair.sourceSpec().config.get("user"));
        String srcPwd = String.valueOf(pair.sourceSpec().config.get("password"));
        String taskId = harness.newObjectIdHex();
        final String[] ownedSlot = new String[1];

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        harness.trackTask(taskId);
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd, ownedSlot[0]));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        try (CuttableLink srcLink = CuttableLink.wrap(pair.sourceSpec())) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "retry_slot_1");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    taskId, "it-eng014-11-slot-fail-retry",
                    srcLink.proxiedSpec().id, pair.targetSpec().id, List.of(table));
            harness.prepareAndStartCdc(
                    srcLink.proxiedSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(table, Stage6ALifecycleSupport.pgIntPkFields())),
                    srcNodeId);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "retry_slot_1"), Duration.ofSeconds(60));

            String createdSlot = Stage6ALifecycleSupport.awaitPgSlotForTask(
                    harness.tm(), taskId, Collections.emptySet(), srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));
            ownedSlot[0] = createdSlot;
            harness.stopCleanly(taskId);

            // 清理前正对照：通过官方 PdkStateMap 接口验证真实槽状态键与连接器无关哨兵键均存在
            Node<?> srcNode = TaskDtoBuilder.findNode(task, srcNodeId);
            PdkStateMap stateMapBeforeFail = new PdkStateMap(HazelcastTaskService.getHazelcastInstance(), srcNode);
            String probeKey = "it_fail_probe_" + taskId.substring(16);
            stateMapBeforeFail.put(probeKey, "alive_before_fail");
            assertEquals("alive_before_fail", stateMapBeforeFail.get(probeKey),
                    "断连清理前连接器无关的哨兵键必须存在");
            assertEquals(createdSlot, stateMapBeforeFail.get("tapdata_pg_slot"),
                    "断连清理前源节点 PdkStateMap 必须保存归属槽 " + createdSlot);

            // 1. 切断 PG 源代理模拟网络不可达 → 首次执行 TaskDeleteCleaner 必须报 FAILED + TASK_FAILED
            srcLink.cut();
            ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
            TaskCleanerService.clean(new TaskCleanerContext(taskId, operator), OpType.DELETE.getOp());

            List<Map<String, Object>> logsAfterFail = findResetLogs(taskId);
            assertTrue(logsAfterFail.stream().anyMatch(l ->
                            srcNodeId.equals(l.get("nodeId"))
                                    && NodeResetDesc.task_reset_pdk_node_external_resource.name().equals(l.get("describe"))
                                    && TaskResetEventDto.ResetStatusEnum.FAILED.name().equals(l.get("status"))),
                    "PG 不可达释槽失败必须记录失败源节点 " + srcNodeId + " 的 task_reset_pdk_node_external_resource(FAILED)，实际=" + logsAfterFail);
            assertEquals(TaskResetEventDto.ResetStatusEnum.TASK_FAILED.name(),
                    logsAfterFail.get(logsAfterFail.size() - 1).get("status"),
                    "释槽失败绝不能静默吞错报 TASK_SUCCEED 导致孤儿复制槽残留");
            assertTrue(Stage6ALifecycleSupport.pgSlotExists(srcUrl, srcUser, srcPwd, createdSlot),
                    "断连状态下 PG 复制槽尚未释放");

            // 仅检查失败源节点 srcNodeId 的 stateMap 清理事件（排除健康目标节点 target-db-node 的 state SUCCEED 干扰，保障修复后 XPASS 可达），
            // 并直接读取清理前后失败源节点 PdkStateMap 中哨兵键与槽状态键的变化作为直接证据
            boolean stateCleanRanAfterExternalFail = logsAfterFail.stream().anyMatch(l ->
                    srcNodeId.equals(l.get("nodeId"))
                            && NodeResetDesc.task_reset_pdk_node_state.name().equals(l.get("describe"))
                            && TaskResetEventDto.ResetStatusEnum.SUCCEED.name().equals(l.get("status")));
            PdkStateMap stateMapAfterFail = new PdkStateMap(HazelcastTaskService.getHazelcastInstance(), srcNode);
            Object probeAfterFail = stateMapAfterFail.get(probeKey);
            Object slotAfterFail = stateMapAfterFail.get("tapdata_pg_slot");
            boolean stateEntriesWipedAfterFail = probeAfterFail == null && slotAfterFail == null;
            boolean stateEntriesIntactAfterFail = "alive_before_fail".equals(probeAfterFail) && createdSlot.equals(slotAfterFail);

            // 2. 恢复 PG 连通性后重试 TaskDeleteCleaner → 终态转 TASK_SUCCEED，但孤儿槽是否残留
            srcLink.restore();
            int beforeRetryLogCount = logsAfterFail.size();
            TaskCleanerService.clean(new TaskCleanerContext(taskId, operator), OpType.DELETE.getOp());

            List<Map<String, Object>> logsAfterRetry = findResetLogs(taskId);
            assertTrue(logsAfterRetry.size() > beforeRetryLogCount);
            assertEquals(TaskResetEventDto.ResetStatusEnum.TASK_SUCCEED.name(),
                    logsAfterRetry.get(logsAfterRetry.size() - 1).get("status"),
                    "恢复连通重试 TaskDeleteCleaner 后终态必须转 TASK_SUCCEED");

            boolean slotStillExistsAfterRetry = Stage6ALifecycleSupport.pgSlotExists(srcUrl, srcUser, srcPwd, createdSlot);
            // 仅接纳两种确定签名：
            // (a) 修复后：失败源节点外部释槽失败后不清理 stateMap，原哨兵值与原槽名完整保留，恢复重试后复制槽物理删除；
            // (b) 已知缺陷 6A-09：失败源节点外部释槽失败后仍执行了 stateMap.clear()/reset() 销毁状态（stateCleanRanAfterExternalFail && stateEntriesWipedAfterFail），
            //     恢复连通重试误报 TASK_SUCCEED 但真实 PG 孤儿复制槽残留。
            boolean exactOldDefect = stateCleanRanAfterExternalFail && stateEntriesWipedAfterFail && slotStillExistsAfterRetry;
            boolean exactFixed = !stateCleanRanAfterExternalFail && stateEntriesIntactAfterFail && !slotStillExistsAfterRetry;
            assertTrue(exactOldDefect || exactFixed,
                    "释槽断连重试状态异常：stateCleanRanAfterExternalFail=" + stateCleanRanAfterExternalFail
                            + ", probeAfterFail=" + probeAfterFail + ", slotAfterFail=" + slotAfterFail
                            + ", slotStillExistsAfterRetry=" + slotStillExistsAfterRetry + ", slot=" + createdSlot);

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#114/ENG-DEF-TBD-6A-09",
                    "TaskCleaner#dataNodeDestroy (L214-L233) 在 ReleaseExternalFunction 失败后仍继续执行 stateMap.clear()/reset() 清空持久化状态，致恢复连通重试 TaskDeleteCleaner 误报 TASK_SUCCEED 但孤儿 PG 复制槽永久残留",
                    "orphan PG replication slot still exists after retry",
                    () -> {
                        assertFalse(stateCleanRanAfterExternalFail,
                                "orphan PG replication slot still exists after retry: external release failure must not execute stateMap clear/reset");
                        assertTrue(stateEntriesIntactAfterFail,
                                "orphan PG replication slot still exists after retry: external release failure must preserve probeKey and slotName");
                        assertFalse(slotStillExistsAfterRetry,
                                "orphan PG replication slot still exists after retry: " + createdSlot);
                    });
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-01.4-12 PG 目标 ExactlyOnce 缓存按时间窗清理过期记录与同批增量重放验证")
    void eng01_4_12_pgTargetExactlyOnceCacheWindowCleanAndResetReplayAccuracy() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("eo_pg_clean");
        String table = pair.table();
        String srcNodeId = "pg-src-" + table;
        String srcUrl = pgJdbcUrl(pair.sourceSpec());
        String srcUser = String.valueOf(pair.sourceSpec().config.get("user"));
        String srcPwd = String.valueOf(pair.sourceSpec().config.get("password"));
        String tgtUrl = pgJdbcUrl(pair.targetSpec());
        String tgtUser = String.valueOf(pair.targetSpec().config.get("user"));
        String tgtPwd = String.valueOf(pair.targetSpec().config.get("password"));
        String taskId = harness.newObjectIdHex();
        String expiredCacheId = "exp_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        String freshCacheId = "frsh_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        ExactlyOnceWriteCleanerEntity cleanerEntity = new ExactlyOnceWriteCleanerEntity(
                table, TaskDtoBuilder.TARGET_NODE_ID, 2, pair.targetSpec().id);
        final String[] firstSlotHolder = new String[1];
        final String[] secondSlotHolder = new String[1];

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        harness.trackTask(taskId);
        cleanup.register(() -> ExactlyOnceWriteCleaner.getInstance().unregisterCleaner(cleanerEntity));
        cleanup.register(() -> deleteExactlyOnceRowsForTableStrict(tgtUrl, tgtUser, tgtPwd, table));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd,
                firstSlotHolder[0], secondSlotHolder[0]));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "eo_full_1");

            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    taskId, "it-eng014-12-pg-eo",
                    pair.sourceSpec().id, table, pair.targetSpec().id, table, TaskDto.TYPE_INITIAL_SYNC_CDC);
            Stage6ALifecycleSupport.enableTargetExactlyOnce(task, 2);
            Stage6ALifecycleSupport.isolateSourceNodeId(task, srcNodeId);

            TaskFixture.ConnSpec srcSpec = pair.sourceSpec()
                    .capabilityIds(List.of(ConnectionOptions.CAPABILITY_SOURCE_SUPPORT_EXACTLY_ONCE));
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(srcSpec, pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(table, Stage6ALifecycleSupport.pgIntPkFields()))));
            Stage6ALifecycleSupport.ensureDatabaseTypeCapability(
                    harness.tm(), srcSpec.pdkHash, ConnectionOptions.CAPABILITY_SOURCE_SUPPORT_EXACTLY_ONCE);

            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 90);
            firstSlotHolder[0] = Stage6ALifecycleSupport.awaitPgSlotForTask(
                    harness.tm(), taskId, Collections.emptySet(), srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "eo_full_1"), Duration.ofSeconds(60));

            // 1. 写入真实增量 id=2，并保存写入 id=2 之前的任务断点与实际生成的 _TAP_EXACTLY_ONCE_CACHE 记录
            // 先写一条哨兵更新 id=1 触发一次 CDC 位点刷新并拍下 id=2 之前的 syncProgress 快照
            pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET name = ? WHERE id = ?", "eo_full_1_cdc", 1);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "eo_full_1_cdc"), Duration.ofSeconds(60));
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200), () -> {
                try {
                    return countExactlyOnceRows(tgtUrl, tgtUser, tgtPwd, table) >= 1L;
                } catch (Exception e) {
                    return false;
                }
            }, "首次 CDC 增量写入后 _TAP_EXACTLY_ONCE_CACHE 必须生成真实记录");

            // 再写入增量批次 id=2，核对其真实写入目标并生成新的 _TAP_EXACTLY_ONCE_CACHE 事件身份记录
            long eoCountBeforeId2 = countExactlyOnceRows(tgtUrl, tgtUser, tgtPwd, table);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "eo_cdc_2");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "eo_cdc_2"), Duration.ofSeconds(60));
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200), () -> {
                try {
                    return countExactlyOnceRows(tgtUrl, tgtUser, tgtPwd, table) > eoCountBeforeId2;
                } catch (Exception e) {
                    return false;
                }
            }, "增量 id=2 写入后 _TAP_EXACTLY_ONCE_CACHE 必须新增对应事件身份记录");

            assertTrue(pair.targetJdbc().tableExists(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE),
                    "红线 #3：目标 PG 必须建有物理缓存表 _TAP_EXACTLY_ONCE_CACHE");
            List<String> realEoIds = queryExactlyOnceIdsForTable(tgtUrl, tgtUser, tgtPwd, table);
            assertTrue(realEoIds.size() >= 2, "应存在 id=1 更新与 id=2 插入两条真实 exactly_once_id 记录，实际=" + realEoIds);

            // 2. 预置 1 条超 2 天时间窗过期记录与 1 条窗口内记录，触发 ExactlyOnceWriteCleaner 验证精准按窗口清理
            long now = System.currentTimeMillis();
            long expiredTs = now - TimeUnit.DAYS.toMillis(5);
            long freshTs = now - TimeUnit.HOURS.toMillis(1);
            insertExactlyOnceCacheRow(tgtUrl, tgtUser, tgtPwd, expiredCacheId, TaskDtoBuilder.TARGET_NODE_ID, table, "e1", expiredTs);
            insertExactlyOnceCacheRow(tgtUrl, tgtUser, tgtPwd, freshCacheId, TaskDtoBuilder.TARGET_NODE_ID, table, "f1", freshTs);

            ExactlyOnceWriteCleaner cleaner = ExactlyOnceWriteCleaner.getInstance();
            cleaner.registerCleaner(cleanerEntity);
            invokeExactlyOnceCleanerSweep(cleaner);

            assertFalse(exactlyOnceRowExists(tgtUrl, tgtUser, tgtPwd, expiredCacheId),
                    "超出 timeWindowDay 的过期记录必须被 ExactlyOnceWriteCleaner 删除");
            assertTrue(exactlyOnceRowExists(tgtUrl, tgtUser, tgtPwd, freshCacheId),
                    "时间窗内的缓存记录必须完好保留");

            // 3. 停机、将真实事件身份缓存时间回拨至过期并清掉（模拟过期清缓存后重置重放同一批次数据 id=1、id=2），
            //    且清空目标表后重置重启任务，从零重放包含 id=1、id=2 的同批全量，再对同一主键 id=2 重放同批增量更新，
            //    验证清理与重置后同批数据无误去重、无重复且全部行内容精确一致
            harness.stopCleanly(taskId);
            TaskCleanerService.clean(
                    new TaskCleanerContext(taskId, harness.runtime().getBean(ClientMongoOperator.class)),
                    OpType.RESET.getOp());
            assertFalse(Stage6ALifecycleSupport.pgSlotExists(srcUrl, srcUser, srcPwd, firstSlotHolder[0]),
                    "重置清理必须释放第一轮复制槽");

            // 将首轮真实事件身份缓存条目置为超窗过期并通过 ExactlyOnceWriteCleaner 清理，再清空目标业务表以验证无误去重重放
            markTableExactlyOnceRowsExpired(tgtUrl, tgtUser, tgtPwd, table, expiredTs);
            invokeExactlyOnceCleanerSweep(cleaner);
            assertEquals(0L, countExactlyOnceRows(tgtUrl, tgtUser, tgtPwd, table),
                    "将本表缓存置为超窗过期后 ExactlyOnceWriteCleaner 必须将其全部清除，防止重置重放同事件身份被误去重");

            pair.targetJdbc().execute("DELETE FROM \"" + table + "\"");
            assertEquals(0L, pair.targetJdbc().count(table), "重置重放前目标表已清空以便证明同批数据完整重放落库");

            Map<String, Object> taskDoc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
            assertNotNull(taskDoc);
            taskDoc.remove("syncProgress");
            if (taskDoc.get("attrs") instanceof Map<?, ?> attrs) {
                @SuppressWarnings("unchecked")
                Map<String, Object> mutable = new HashMap<>((Map<String, Object>) attrs);
                mutable.remove("syncProgress");
                mutable.remove("milestone");
                mutable.remove("nodeMilestones");
                taskDoc.put("attrs", mutable);
            }
            taskDoc.put("status", TaskDto.STATUS_WAIT_RUN);
            harness.tm().upsert(EngineRuntime.TASK_COLLECTION, taskDoc);

            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 90);
            secondSlotHolder[0] = Stage6ALifecycleSupport.awaitPgSlotForTask(
                    harness.tm(), taskId, Set.of(firstSlotHolder[0]), srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));

            // 核对同批数据 id=1、id=2 完整重放落目标（无误去重），再对同主键 id=2 写入增量变更并验证新生成去重缓存且无重复行
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "eo_full_1_cdc"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "eo_cdc_2"), Duration.ofSeconds(60));

            pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET name = ? WHERE id = ?", "eo_cdc_2_replayed", 2);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "eo_cdc_2_replayed"), Duration.ofSeconds(60));
            assertEquals(2L, pair.targetJdbc().count(table), "重置重放同批数据与同主键增量后目标 PG 必须精确 2 行，无重复无遗漏");
            assertTrue(countExactlyOnceRows(tgtUrl, tgtUser, tgtPwd, table) >= 1L,
                    "重放后的同主键增量必须写入新的 _TAP_EXACTLY_ONCE_CACHE 记录");

            harness.stopCleanly(taskId);
            TaskCleanerService.clean(
                    new TaskCleanerContext(taskId, harness.runtime().getBean(ClientMongoOperator.class)),
                    OpType.DELETE.getOp());
            assertFalse(Stage6ALifecycleSupport.pgSlotExists(srcUrl, srcUser, srcPwd, secondSlotHolder[0]),
                    "最终删除清理后第二轮复制槽必须物理释放");
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    private static void invokeExactlyOnceCleanerSweep(ExactlyOnceWriteCleaner cleaner) throws Exception {
        for (Method m : ExactlyOnceWriteCleaner.class.getDeclaredMethods()) {
            if (m.getName().startsWith("lambda$new$") && m.getParameterCount() == 0) {
                m.setAccessible(true);
                m.invoke(cleaner);
                return;
            }
        }
        throw new AssertionError("未找到 ExactlyOnceWriteCleaner 定时清理执行方法");
    }

    private static long countExactlyOnceRows(String url, String user, String pwd, String tableName) throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             PreparedStatement ps = c.prepareStatement(
                     "SELECT COUNT(*) FROM \"" + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE
                             + "\" WHERE \"" + ExactlyOnceUtil.TABLE_NAME_COL_NAME + "\" = ?")) {
            ps.setString(1, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    private static List<String> queryExactlyOnceIdsForTable(String url, String user, String pwd, String tableName) throws Exception {
        List<String> ids = new java.util.ArrayList<>();
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             PreparedStatement ps = c.prepareStatement(
                     "SELECT \"" + ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME + "\" FROM \""
                             + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE
                             + "\" WHERE \"" + ExactlyOnceUtil.TABLE_NAME_COL_NAME + "\" = ?")) {
            ps.setString(1, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    ids.add(rs.getString(1));
                }
            }
        }
        return ids;
    }

    private static void markTableExactlyOnceRowsExpired(String url, String user, String pwd, String tableName, long expiredTs) throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             PreparedStatement ps = c.prepareStatement(
                     "UPDATE \"" + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE
                             + "\" SET \"" + ExactlyOnceUtil.TIMESTAMP_COL_NAME + "\" = ? WHERE \""
                             + ExactlyOnceUtil.TABLE_NAME_COL_NAME + "\" = ?")) {
            ps.setLong(1, expiredTs);
            ps.setString(2, tableName);
            ps.executeUpdate();
        }
    }

    private static boolean exactlyOnceRowExists(String url, String user, String pwd, String id) throws Exception {
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             PreparedStatement ps = c.prepareStatement(
                     "SELECT 1 FROM \"" + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE
                             + "\" WHERE \"" + ExactlyOnceUtil.UUID_ID + "\" = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private static void insertExactlyOnceCacheRow(
            String url, String user, String pwd, String id, String nodeId, String tableName, String eoId, long ts) throws Exception {
        String sql = "INSERT INTO \"" + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE + "\" (\""
                + ExactlyOnceUtil.UUID_ID + "\", \""
                + ExactlyOnceUtil.NODE_ID_COL_NAME + "\", \""
                + ExactlyOnceUtil.TABLE_NAME_COL_NAME + "\", \""
                + ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME + "\", \""
                + ExactlyOnceUtil.TIMESTAMP_COL_NAME + "\") VALUES (?, ?, ?, ?, ?)";
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, id);
            ps.setString(2, nodeId);
            ps.setString(3, tableName);
            ps.setString(4, eoId);
            ps.setLong(5, ts);
            ps.executeUpdate();
        }
    }

    private static void deleteExactlyOnceRowsForTableStrict(String url, String user, String pwd, String tableName) throws SQLException {
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             PreparedStatement ps = c.prepareStatement(
                     "DELETE FROM \"" + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE
                             + "\" WHERE \"" + ExactlyOnceUtil.TABLE_NAME_COL_NAME + "\" = ?")) {
            ps.setString(1, tableName);
            ps.executeUpdate();
        } catch (SQLException e) {
            if (!"42P01".equals(e.getSQLState())) {
                throw e;
            }
        }
    }

    private List<Map<String, Object>> findResetLogs(String taskId) {
        return harness.tm().find(ConnectorConstant.TASK_RESET_LOGS_COLLECTION).stream()
                .filter(d -> taskId.equals(String.valueOf(d.get("taskId"))))
                .toList();
    }

    private static String pgJdbcUrl(TaskFixture.ConnSpec spec) {
        return "jdbc:postgresql://" + spec.config.get("host") + ":" + spec.config.get("port") + "/" + spec.config.get("database");
    }
}
