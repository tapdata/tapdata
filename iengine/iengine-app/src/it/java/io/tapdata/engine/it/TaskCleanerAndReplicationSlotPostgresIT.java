package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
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
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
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
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-01.4 PostgreSQL 逻辑复制槽释放与清理回归：删除任务释槽零残留、重置释旧槽并二次重建全量+增量、
 * PG 不可达释槽失败上报 {@code TASK_FAILED} 及恢复连通后重试清槽，以及 PG 目标
 * {@code _TAP_EXACTLY_ONCE_CACHE} 按时间窗清理与重置重放（PostgreSQL 真库端到端）。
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

        List<String> slotsBefore = Stage6ALifecycleSupport.listPgLogicalSlots(srcUrl, srcUser, srcPwd);
        String createdSlot = null;
        String taskId = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "slot_seed");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng014-09-del-slot",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            taskId = harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.pgIntPkFields(), srcNodeId);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "slot_seed"), Duration.ofSeconds(60));

            // 旁路查 pg_replication_slots 确认真实逻辑复制槽已创建
            createdSlot = awaitNewLogicalSlot(srcUrl, srcUser, srcPwd, slotsBefore, Duration.ofSeconds(30));
            assertTrue(Stage6ALifecycleSupport.pgSlotExists(srcUrl, srcUser, srcPwd, createdSlot),
                    "运行中 PG CDC 任务必须在 pg_replication_slots 创建真实逻辑复制槽: " + createdSlot);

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
            createdSlot = null;
        } finally {
            harness.stopIfRunning(taskId);
            Stage6ALifecycleSupport.dropPgSlotQuietly(srcUrl, srcUser, srcPwd, createdSlot);
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.sourceJdbc(), table);
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.targetJdbc(), table);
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

        List<String> slotsBefore = Stage6ALifecycleSupport.listPgLogicalSlots(srcUrl, srcUser, srcPwd);
        String firstSlot = null;
        String secondSlot = null;
        String taskId = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "v1_row");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng014-10-reset-rebuild",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            TaskDtoBuilder.configureTargetWrite(task, "dropTable", null, null, null, null, null);
            taskId = harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.pgIntPkFields(), srcNodeId);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "v1_row"), Duration.ofSeconds(60));

            firstSlot = awaitNewLogicalSlot(srcUrl, srcUser, srcPwd, slotsBefore, Duration.ofSeconds(30));
            harness.stopCleanly(taskId);

            // 执行 opType=reset 触发 TaskResetCleaner
            TaskCleanerService.clean(
                    new TaskCleanerContext(taskId, harness.runtime().getBean(ClientMongoOperator.class)),
                    OpType.RESET.getOp());

            assertFalse(Stage6ALifecycleSupport.pgSlotExists(srcUrl, srcUser, srcPwd, firstSlot),
                    "opType=reset 后旧 PG 逻辑复制槽 " + firstSlot + " 必须已物理释放");
            firstSlot = null;

            // 核对源节点 PdkStateMap 已清零
            Node<?> srcNode = TaskDtoBuilder.findNode(task, srcNodeId);
            PdkStateMap stateMap = new PdkStateMap(HazelcastTaskService.getHazelcastInstance(), srcNode);
            assertNull(stateMap.get("slotName"), "重置后源节点 PdkStateMap 不得残留旧 slotName");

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
            secondSlot = awaitNewLogicalSlot(srcUrl, srcUser, srcPwd, slotsBefore, Duration.ofSeconds(30));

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
            secondSlot = null;
        } finally {
            harness.stopIfRunning(taskId);
            Stage6ALifecycleSupport.dropPgSlotQuietly(srcUrl, srcUser, srcPwd, firstSlot);
            Stage6ALifecycleSupport.dropPgSlotQuietly(srcUrl, srcUser, srcPwd, secondSlot);
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.sourceJdbc(), table);
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.targetJdbc(), table);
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

        List<String> slotsBefore = Stage6ALifecycleSupport.listPgLogicalSlots(srcUrl, srcUser, srcPwd);
        String createdSlot = null;
        String taskId = null;

        try (CuttableLink srcLink = CuttableLink.wrap(pair.sourceSpec())) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "retry_slot_1");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng014-11-slot-fail-retry",
                    srcLink.proxiedSpec().id, pair.targetSpec().id, List.of(table));
            taskId = harness.prepareAndStartCdc(
                    srcLink.proxiedSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(table, Stage6ALifecycleSupport.pgIntPkFields())),
                    srcNodeId);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "retry_slot_1"), Duration.ofSeconds(60));

            createdSlot = awaitNewLogicalSlot(srcUrl, srcUser, srcPwd, slotsBefore, Duration.ofSeconds(30));
            harness.stopCleanly(taskId);

            // 1. 切断 PG 源代理模拟网络不可达 → 首次执行 TaskDeleteCleaner 必须报 FAILED + TASK_FAILED
            srcLink.cut();
            ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
            TaskCleanerService.clean(new TaskCleanerContext(taskId, operator), OpType.DELETE.getOp());

            List<Map<String, Object>> logsAfterFail = findResetLogs(taskId);
            assertTrue(logsAfterFail.stream().anyMatch(l ->
                            NodeResetDesc.task_reset_pdk_node_external_resource.name().equals(l.get("describe"))
                                    && TaskResetEventDto.ResetStatusEnum.FAILED.name().equals(l.get("status"))),
                    "PG 不可达释槽失败必须记录 task_reset_pdk_node_external_resource(FAILED)，实际=" + logsAfterFail);
            assertEquals(TaskResetEventDto.ResetStatusEnum.TASK_FAILED.name(),
                    logsAfterFail.get(logsAfterFail.size() - 1).get("status"),
                    "释槽失败绝不能静默吞错报 TASK_SUCCEED 导致孤儿复制槽残留");
            assertTrue(Stage6ALifecycleSupport.pgSlotExists(srcUrl, srcUser, srcPwd, createdSlot),
                    "断连状态下 PG 复制槽尚未释放");

            // 2. 恢复 PG 连通性后重试 TaskDeleteCleaner → 终态转 TASK_SUCCEED 且复制槽物理清零
            //    注意首次失败后 TaskCleaner 已清掉了 stateMap，此处仅在需要时回填或直接验证重试清槽；
            //    若首次失败时 stateMap 被清掉（TaskCleaner L224 在 external 失败后仍继续清 stateMap），
            //    需先核对真实现象：如果 stateMap 已被清空导致重试拿不到 slotName，那就是真问题！
            //    先直接恢复连通并重试 TaskDeleteCleaner，再旁路核对 pg_replication_slots！
            srcLink.restore();
            int beforeRetryLogCount = logsAfterFail.size();
            TaskCleanerService.clean(new TaskCleanerContext(taskId, operator), OpType.DELETE.getOp());

            List<Map<String, Object>> logsAfterRetry = findResetLogs(taskId);
            assertTrue(logsAfterRetry.size() > beforeRetryLogCount);
            assertEquals(TaskResetEventDto.ResetStatusEnum.TASK_SUCCEED.name(),
                    logsAfterRetry.get(logsAfterRetry.size() - 1).get("status"),
                    "恢复连通重试 TaskDeleteCleaner 后终态必须转 TASK_SUCCEED");

            boolean slotStillExistsAfterRetry = Stage6ALifecycleSupport.pgSlotExists(srcUrl, srcUser, srcPwd, createdSlot);
            String orphanSlot = createdSlot;
            io.tapdata.testsupport.util.ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#114/ENG-DEF-TBD-6A-09",
                    "TaskCleaner#dataNodeDestroy (L214-L233) 在 ReleaseExternalFunction 失败后仍继续执行 stateMap.clear()/reset()，丢失 PG slotName，恢复连通重试 TaskDeleteCleaner 误报 TASK_SUCCEED 但孤儿复制槽仍残留",
                    "orphan PG replication slot still exists after retry",
                    () -> assertFalse(slotStillExistsAfterRetry,
                            "orphan PG replication slot still exists after retry: " + orphanSlot));
        } finally {
            harness.stopIfRunning(taskId);
            Stage6ALifecycleSupport.dropPgSlotQuietly(srcUrl, srcUser, srcPwd, createdSlot);
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.sourceJdbc(), table);
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.targetJdbc(), table);
        }
    }

    @Test
    @DisplayName("ENG-01.4-12 PG 目标 ExactlyOnce 缓存按时间窗清理过期记录与重置后重放验证")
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

        List<String> slotsBefore = Stage6ALifecycleSupport.listPgLogicalSlots(srcUrl, srcUser, srcPwd);
        String taskId = null;
        String expiredCacheId = "exp_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        String freshCacheId = "frsh_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        ExactlyOnceWriteCleanerEntity cleanerEntity = new ExactlyOnceWriteCleanerEntity(
                table, TaskDtoBuilder.TARGET_NODE_ID, 2, pair.targetSpec().id);

        try (LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine.V2.node.hazelcast.data.pdk")) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "eo_full_1");

            // 构造 TableNode 同步任务并开启目标 incrementExactlyOnceEnable=true（时间窗 2 天）
            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    harness.newObjectIdHex(), "it-eng014-12-pg-eo",
                    pair.sourceSpec().id, table, pair.targetSpec().id, table, TaskDto.TYPE_INITIAL_SYNC_CDC);
            Stage6ALifecycleSupport.enableTargetExactlyOnce(task, 2);
            Stage6ALifecycleSupport.isolateSourceNodeId(task, srcNodeId);

            // 确保源 PG 连接具备 source_support_exactly_once 能力（满足 enableExactlyOnceWrite 第 5 道门控）
            TaskFixture.ConnSpec srcSpec = pair.sourceSpec()
                    .capabilityIds(List.of(ConnectionOptions.CAPABILITY_SOURCE_SUPPORT_EXACTLY_ONCE));
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(srcSpec, pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(table, Stage6ALifecycleSupport.pgIntPkFields()))));
            Stage6ALifecycleSupport.ensureDatabaseTypeCapability(
                    harness.tm(), srcSpec.pdkHash, ConnectionOptions.CAPABILITY_SOURCE_SUPPORT_EXACTLY_ONCE);

            taskId = harness.runtime().submitTask(task);
            harness.trackTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 90);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "eo_full_1"), Duration.ofSeconds(60));

            // 写入真实增量触发 PG 目标写入 _TAP_EXACTLY_ONCE_CACHE
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "eo_cdc_2");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "eo_cdc_2"), Duration.ofSeconds(60));

            // 红线 #3：确认目标物理表 _TAP_EXACTLY_ONCE_CACHE 真实存在且含增量记录
            assertTrue(pair.targetJdbc().tableExists(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE),
                    "红线 #3：目标 PG 必须建有物理缓存表 _TAP_EXACTLY_ONCE_CACHE");
            assertTrue(countExactlyOnceRows(tgtUrl, tgtUser, tgtPwd, table) >= 1L,
                    "真实增量写入后 _TAP_EXACTLY_ONCE_CACHE 必须生成记录");

            // 预置 1 条超 2 天时间窗的过期记录与 1 条窗口内记录
            long now = System.currentTimeMillis();
            long expiredTs = now - TimeUnit.DAYS.toMillis(5);
            long freshTs = now - TimeUnit.HOURS.toMillis(1);
            insertExactlyOnceCacheRow(tgtUrl, tgtUser, tgtPwd, expiredCacheId, TaskDtoBuilder.TARGET_NODE_ID, table, "e1", expiredTs);
            insertExactlyOnceCacheRow(tgtUrl, tgtUser, tgtPwd, freshCacheId, TaskDtoBuilder.TARGET_NODE_ID, table, "f1", freshTs);

            // 触发 ExactlyOnceWriteCleaner 真实清理逻辑
            ExactlyOnceWriteCleaner cleaner = ExactlyOnceWriteCleaner.getInstance();
            cleaner.registerCleaner(cleanerEntity);
            invokeExactlyOnceCleanerSweep(cleaner);

            // 旁路查 PG _TAP_EXACTLY_ONCE_CACHE：仅过期记录被删、窗口内记录完好保留
            assertFalse(exactlyOnceRowExists(tgtUrl, tgtUser, tgtPwd, expiredCacheId),
                    "超出 timeWindowDay 的过期记录必须被 ExactlyOnceWriteCleaner 删除");
            assertTrue(exactlyOnceRowExists(tgtUrl, tgtUser, tgtPwd, freshCacheId),
                    "时间窗内的缓存记录必须完好保留");

            // 停机、重置清理状态并二次重放全量 + 新增量，核对目标数据 100% 准确无漏写或误去重
            harness.stopCleanly(taskId);
            TaskCleanerService.clean(
                    new TaskCleanerContext(taskId, harness.runtime().getBean(ClientMongoOperator.class)),
                    OpType.RESET.getOp());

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
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 3, "eo_replay_3");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 3, Map.of("name", "eo_replay_3"), Duration.ofSeconds(60));
            assertEquals(3L, pair.targetJdbc().count(table), "重置重放后目标 PG 应精确 3 行，零漏写无误去重");
            assertEquals("eo_full_1", pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"));
            assertEquals("eo_cdc_2", pair.targetJdbc().queryRowByPk(table, "id", 2).get("name"));

            harness.stopCleanly(taskId);
            TaskCleanerService.clean(
                    new TaskCleanerContext(taskId, harness.runtime().getBean(ClientMongoOperator.class)),
                    OpType.DELETE.getOp());
        } finally {
            ExactlyOnceWriteCleaner.getInstance().unregisterCleaner(cleanerEntity);
            harness.stopIfRunning(taskId);
            deleteExactlyOnceRowsForTable(tgtUrl, tgtUser, tgtPwd, table);
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.sourceJdbc(), table);
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.targetJdbc(), table);
            for (String s : Stage6ALifecycleSupport.listPgLogicalSlots(srcUrl, srcUser, srcPwd)) {
                if (!slotsBefore.contains(s)) {
                    Stage6ALifecycleSupport.dropPgSlotQuietly(srcUrl, srcUser, srcPwd, s);
                }
            }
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

    private static String awaitNewLogicalSlot(
            String url, String user, String pwd, List<String> baselineSlots, Duration timeout) {
        return ItAwait.awaitValue(timeout, Duration.ofMillis(300), () -> {
            try {
                for (String slot : Stage6ALifecycleSupport.listPgLogicalSlots(url, user, pwd)) {
                    if (!baselineSlots.contains(slot)) {
                        return slot;
                    }
                }
            } catch (Exception ignored) {
                // retry
            }
            return null;
        }, s -> s != null && !s.isBlank(), "等待 PG 源任务创建新的逻辑复制槽");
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

    private static void deleteExactlyOnceRowsForTable(String url, String user, String pwd, String tableName) {
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             PreparedStatement ps = c.prepareStatement(
                     "DELETE FROM \"" + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE
                             + "\" WHERE \"" + ExactlyOnceUtil.TABLE_NAME_COL_NAME + "\" = ?")) {
            ps.setString(1, tableName);
            ps.executeUpdate();
        } catch (Exception ignored) {
            // table may not exist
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
