package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.SyncStage;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.vo.SyncObjects;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.exactlyonce.ExactlyOnceUtil;
import io.tapdata.flow.engine.V2.exactlyonce.write.CheckExactlyOnceWriteEnableResult;
import io.tapdata.flow.engine.V2.exactlyonce.write.ExactlyOnceWriteCleaner;
import io.tapdata.flow.engine.V2.exactlyonce.write.ExactlyOnceWriteCleanerEntity;
import io.tapdata.flow.engine.V2.exactlyonce.write.OverflowToRocksDBSet;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.ExactlyOnceWriteCancelledException;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.flow.engine.V2.task.OpType;
import io.tapdata.flow.engine.V2.task.cleaner.TaskCleanerContext;
import io.tapdata.flow.engine.V2.task.cleaner.TaskCleanerService;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.FilterResults;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.target.QueryByAdvanceFilterFunction;
import io.tapdata.pdk.apis.functions.connector.target.TransactionBeginFunction;
import io.tapdata.pdk.apis.functions.connector.target.TransactionCommitFunction;
import io.tapdata.pdk.apis.functions.connector.target.TransactionRollbackFunction;
import io.tapdata.pdk.apis.functions.connector.target.WriteRecordFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.schema.PdkTableMap;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-07.5 Exactly-Once SQL_MODE 正负例、写超时、缓存表不可用、取消回滚与已知缺陷（PostgreSQL 真库）")
class ExactlyOncePostgresIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.open();
        Stage6DEoSupport.registerEoSyntheticPdk(harness.tm());
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-04-11 exactly-once 5 道判定正向启用（info 日志 + _TAP_EXACTLY_ONCE_CACHE 表）vs 缺条件降级对照")
    void eng04_11_exactlyOnceEnabledInfoAndCacheTableVsMissingCapabilityControl() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("eo_gate");
        String table = pair.table();
        String srcUrl = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String tgtUrl = Stage6DEoSupport.pgJdbcUrl(pair.targetSpec());
        String tgtUser = Stage6DEoSupport.pgUser(pair.targetSpec());
        String tgtPwd = Stage6DEoSupport.pgPassword(pair.targetSpec());

        String posTaskId = harness.newObjectIdHex();
        String negTaskId = harness.newObjectIdHex();
        String posSrcNode = "eo11-pos-src-" + posTaskId.substring(16);
        String negSrcNode = "eo11-neg-src-" + negTaskId.substring(16);
        List<String> origCaps = Stage6DEoSupport.getDatabaseTypeCapabilities(harness.tm(), pair.sourceSpec().pdkHash);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6DEoSupport.setDatabaseTypeCapabilities(harness.tm(), pair.sourceSpec().pdkHash, origCaps));
        cleanup.register(() -> Stage6DEoSupport.deleteExactlyOnceRowsStrict(tgtUrl, tgtUser, tgtPwd, table));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), posTaskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), negTaskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(posTaskId));
        cleanup.register(() -> harness.stopIfRunning(negTaskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", 1, "seed");

            // 1. 正向启用
            TaskDto posTask = TaskDtoBuilder.buildTableSyncTask(
                    posTaskId, "it-eng0411-pos", pair.sourceSpec().id, table, pair.targetSpec().id, table,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            Stage6ALifecycleSupport.enableTargetExactlyOnce(posTask, 2);
            Stage6DEoSupport.isolateNodes(posTask, posSrcNode, TaskDtoBuilder.TARGET_NODE_ID);
            TaskFixture.ConnSpec posSrcSpec = pair.sourceSpec()
                    .capabilityIds(List.of(ConnectionOptions.CAPABILITY_SOURCE_SUPPORT_EXACTLY_ONCE));
            TaskFixture.prepareCustom(harness.runtime(), posTask, List.of(posSrcSpec, pair.targetSpec()),
                    Map.of(posSrcNode, List.of(TaskFixture.TableModelSpec.table(table, Stage6DEoSupport.pgIntPkFields()))));
            Stage6ALifecycleSupport.ensureDatabaseTypeCapability(
                    harness.tm(), posSrcSpec.pdkHash, ConnectionOptions.CAPABILITY_SOURCE_SUPPORT_EXACTLY_ONCE);

                Stage6DEoSupport.stampTaskForMetrics(posTask);
                harness.trackTask(posTaskId);
                harness.runtime().submitTask(posTask);
                harness.runtime().awaitTaskStatus(posTaskId, 90, TaskDto.STATUS_RUNNING);
                harness.runtime().awaitSyncStage(posTaskId, "CDC", 90);
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "seed"), Duration.ofSeconds(45));
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                        () -> Stage6DEoSupport.taskLogsContainAny(harness.tm(), posTaskId, "Exactly once write has been enabled"),
                        "正向任务必须记录 Exactly once write has been enabled INFO 日志");
                assertTrue(pair.targetJdbc().tableExists(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE),
                        "正向任务目标 PG 必须存在物理缓存表 _TAP_EXACTLY_ONCE_CACHE");
            harness.stopCleanly(posTaskId);

            // 2. 负例对照：剥离源端 source_support_exactly_once capability 后不打启用 info 日志且不建缓存表
            pair.targetJdbc().execute("DROP TABLE IF EXISTS \"" + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE + "\" CASCADE");
            Stage6DEoSupport.setDatabaseTypeCapabilities(harness.tm(), pair.sourceSpec().pdkHash, Collections.emptyList());

            TaskDto negTask = Stage6DEoSupport.stampTaskForMetrics(TaskDtoBuilder.buildTableSyncTask(
                    negTaskId, "it-eng0411-neg", pair.sourceSpec().id, table, pair.targetSpec().id, table,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC));
            Stage6ALifecycleSupport.enableTargetExactlyOnce(negTask, 2);
            Stage6DEoSupport.isolateNodes(negTask, negSrcNode, TaskDtoBuilder.TARGET_NODE_ID);
            TaskFixture.prepareCustom(harness.runtime(), negTask, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(negSrcNode, List.of(TaskFixture.TableModelSpec.table(table, Stage6DEoSupport.pgIntPkFields()))));
            Stage6DEoSupport.setDatabaseTypeCapabilities(harness.tm(), pair.sourceSpec().pdkHash, Collections.emptyList());

            harness.trackTask(negTaskId);
            harness.runtime().submitTask(negTask);
            harness.runtime().awaitTaskStatus(negTaskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(negTaskId, "CDC", 90);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "seed"), Duration.ofSeconds(45));
            assertFalse(Stage6DEoSupport.taskLogsContainAny(harness.tm(), negTaskId, "Exactly once write has been enabled"),
                    "缺 source_support_exactly_once 时 MonitoringLogs 严禁出现启用 INFO 日志");
            assertFalse(pair.targetJdbc().tableExists(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE),
                    "缺能力负例对照下目标库不得创建 _TAP_EXACTLY_ONCE_CACHE");
            harness.stopCleanly(negTaskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04-13 exactly-once 目标写超时可见且恢复后仍严格精确一次")
    void eng04_13_exactlyOnceTargetTimeoutVisibleAndRecovered() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("eo_timeout");
        String table = pair.table();
        String srcUrl = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String tgtUrl = Stage6DEoSupport.pgJdbcUrl(pair.targetSpec());
        String tgtUser = Stage6DEoSupport.pgUser(pair.targetSpec());
        String tgtPwd = Stage6DEoSupport.pgPassword(pair.targetSpec());
        String taskId = harness.newObjectIdHex();
        String srcNode = "eo13-src-" + taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6DEoSupport.deleteExactlyOnceRowsStrict(tgtUrl, tgtUser, tgtPwd, table));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try (CuttableLink targetLink = CuttableLink.wrap(pair.targetSpec())) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", 1, "init");

            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    taskId, "it-eng0413-timeout", pair.sourceSpec().id, table, targetLink.proxiedSpec().id, table,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            task.setMaxRetryTimeMinute(2L);
            task.setRetryIntervalSecond(1L);
            Stage6ALifecycleSupport.enableTargetExactlyOnce(task, 2);
            Stage6DEoSupport.isolateNodes(task, srcNode, TaskDtoBuilder.TARGET_NODE_ID);
            TaskFixture.ConnSpec srcSpec = pair.sourceSpec()
                    .capabilityIds(List.of(ConnectionOptions.CAPABILITY_SOURCE_SUPPORT_EXACTLY_ONCE));
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(srcSpec, targetLink.proxiedSpec()),
                    Map.of(srcNode, List.of(TaskFixture.TableModelSpec.table(table, Stage6DEoSupport.pgIntPkFields()))));
            Stage6ALifecycleSupport.ensureDatabaseTypeCapability(
                    harness.tm(), srcSpec.pdkHash, ConnectionOptions.CAPABILITY_SOURCE_SUPPORT_EXACTLY_ONCE);

            Stage6DEoSupport.stampTaskForMetrics(task);
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 90);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "init"), Duration.ofSeconds(45));

            // 切断目标代理注入真实写断连/超时
            targetLink.cut();
            cleanup.register(targetLink::restore);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", 2, "during_cut");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", 3, "during_cut_2");

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                String st = harness.runtime().getTaskStatus(taskId);
                return Stage6DEoSupport.taskLogsContainAny(harness.tm(), taskId,
                        "auto retry", "retry operation", "retry times", "connection")
                        || TaskDto.STATUS_ERROR.equals(st) || "runError".equals(st);
            }, "目标写链路断开后必须可见异常/重试信号");

            // 确认断链期间无脏数据写入目标
            assertEquals(1L, pair.targetJdbc().count(table));

            targetLink.restore();
            // 若已进入 error 态则恢复启动
            String statusAfterCut = harness.runtime().getTaskStatus(taskId);
            if (TaskDto.STATUS_ERROR.equals(statusAfterCut) || "runError".equals(statusAfterCut) || TaskDto.STATUS_STOP.equals(statusAfterCut)) {
                Map<String, Object> doc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
                doc.put("status", TaskDto.STATUS_WAIT_RUN);
                harness.tm().upsert(EngineRuntime.TASK_COLLECTION, doc);
                harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            }

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "during_cut"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 3, Map.of("name", "during_cut_2"), Duration.ofSeconds(60));
            assertEquals(3L, pair.targetJdbc().count(table));
            assertTrue(Stage6DEoSupport.countExactlyOnceRows(tgtUrl, tgtUser, tgtPwd, table) >= 1L);

            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04-15 exactly-once 缓存表不可用显式报错不静默跳过")
    void eng04_15_missingCacheTableFailsExplicitlyWithoutSilentSkip() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("eo_nocache");
        String table = pair.table();
        String srcUrl = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String tgtUrl = Stage6DEoSupport.pgJdbcUrl(pair.targetSpec());
        String tgtUser = Stage6DEoSupport.pgUser(pair.targetSpec());
        String tgtPwd = Stage6DEoSupport.pgPassword(pair.targetSpec());
        String taskId = harness.newObjectIdHex();
        String srcNode = "eo15-src-" + taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6DEoSupport.deleteExactlyOnceRowsStrict(tgtUrl, tgtUser, tgtPwd, table));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", 1, "init");

            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    taskId, "it-eng0415-nocache", pair.sourceSpec().id, table, pair.targetSpec().id, table,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            task.setMaxRetryTimeMinute(0L);
            Stage6ALifecycleSupport.enableTargetExactlyOnce(task, 2);
            Stage6DEoSupport.isolateNodes(task, srcNode, TaskDtoBuilder.TARGET_NODE_ID);
            TaskFixture.ConnSpec srcSpec = pair.sourceSpec()
                    .capabilityIds(List.of(ConnectionOptions.CAPABILITY_SOURCE_SUPPORT_EXACTLY_ONCE));
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(srcSpec, pair.targetSpec()),
                    Map.of(srcNode, List.of(TaskFixture.TableModelSpec.table(table, Stage6DEoSupport.pgIntPkFields()))));
            Stage6ALifecycleSupport.ensureDatabaseTypeCapability(
                    harness.tm(), srcSpec.pdkHash, ConnectionOptions.CAPABILITY_SOURCE_SUPPORT_EXACTLY_ONCE);

            Stage6DEoSupport.stampTaskForMetrics(task);
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 90);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "init"), Duration.ofSeconds(45));
            assertTrue(pair.targetJdbc().tableExists(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE));

            // 旁路删除 _TAP_EXACTLY_ONCE_CACHE，再写入 CDC 事件
            pair.targetJdbc().execute("DROP TABLE \"" + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE + "\" CASCADE");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", 2, "must_rollback");

            Map<String, Object> errTask = harness.awaitTaskError(taskId, 60);
            assertNotNull(errTask);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> Stage6DEoSupport.taskLogsContainAny(harness.tm(), taskId,
                            EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE, "22003", "does not exist", "cannot retry"),
                    "缓存表删除后必须显式报错并记录诊断日志");
            assertEquals(1L, pair.targetJdbc().count(table), "缓存表不可用时事务必须回滚，不得静默写入 id=2");
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04-16 exactly-once 先关闭运行→重置→再开启重跑仍保持严格幂等")
    void eng04_16_disableRunResetThenEnableExactlyOnceRemainsIdempotent() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("eo_toggle");
        String table = pair.table();
        String srcUrl = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String tgtUrl = Stage6DEoSupport.pgJdbcUrl(pair.targetSpec());
        String tgtUser = Stage6DEoSupport.pgUser(pair.targetSpec());
        String tgtPwd = Stage6DEoSupport.pgPassword(pair.targetSpec());
        String taskId = harness.newObjectIdHex();
        String srcNode = "eo16-src-" + taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6DEoSupport.deleteExactlyOnceRowsStrict(tgtUrl, tgtUser, tgtPwd, table));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", 1, "r1_init");

            // 第 1 轮：关闭 exactly-once
            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    taskId, "it-eng0416-toggle", pair.sourceSpec().id, table, pair.targetSpec().id, table,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            Stage6DEoSupport.setTargetExactlyOnce(task, TaskDtoBuilder.TARGET_NODE_ID, false, 2);
            Stage6DEoSupport.isolateNodes(task, srcNode, TaskDtoBuilder.TARGET_NODE_ID);
            TaskFixture.ConnSpec srcSpec = pair.sourceSpec()
                    .capabilityIds(List.of(ConnectionOptions.CAPABILITY_SOURCE_SUPPORT_EXACTLY_ONCE));
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(srcSpec, pair.targetSpec()),
                    Map.of(srcNode, List.of(TaskFixture.TableModelSpec.table(table, Stage6DEoSupport.pgIntPkFields()))));
            Stage6ALifecycleSupport.ensureDatabaseTypeCapability(
                    harness.tm(), srcSpec.pdkHash, ConnectionOptions.CAPABILITY_SOURCE_SUPPORT_EXACTLY_ONCE);

            Stage6DEoSupport.stampTaskForMetrics(task);
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 90);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "r1_init"), Duration.ofSeconds(45));
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", 2, "r1_cdc");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "r1_cdc"), Duration.ofSeconds(45));
            harness.stopCleanly(taskId);

            // 重置并开启 exactly-once（保留原 taskDoc 的 agentId 与元数据，避免调度器忽略）
            TaskCleanerService.clean(
                    new TaskCleanerContext(taskId, harness.runtime().getBean(ClientMongoOperator.class)),
                    OpType.RESET.getOp());
            Map<String, Object> doc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
            assertNotNull(doc);
            doc.remove("syncProgress");
            if (doc.get("attrs") instanceof Map<?, ?> attrs) {
                @SuppressWarnings("unchecked")
                Map<String, Object> mutable = new HashMap<>((Map<String, Object>) attrs);
                mutable.remove("syncProgress");
                mutable.remove("milestone");
                mutable.remove("nodeMilestones");
                doc.put("attrs", mutable);
            }
            if (doc.get("dag") instanceof Map<?, ?> dagMap && dagMap.get("nodes") instanceof List<?> nodes) {
                for (Object n : nodes) {
                    if (n instanceof Map<?, ?> nm && TaskDtoBuilder.TARGET_NODE_ID.equals(nm.get("id"))) {
                        @SuppressWarnings("unchecked")
                        Map<String, Object> tgtMap = (Map<String, Object>) nm;
                        tgtMap.put("incrementExactlyOnceEnable", true);
                        tgtMap.put("incrementExactlyOnceEnableTimeWindowDay", 2);
                    }
                }
            }
            Stage6DEoSupport.stampTaskDocForMetrics(doc);
            doc.put("status", TaskDto.STATUS_WAIT_RUN);
            harness.tm().upsert(EngineRuntime.TASK_COLLECTION, doc);

            harness.trackTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 90);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "r1_init"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "r1_cdc"), Duration.ofSeconds(45));
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> Stage6DEoSupport.taskLogsContainAny(harness.tm(), taskId, "Exactly once write has been enabled"),
                    "重开 exactly-once 后必须记录启用 INFO 日志");
            assertTrue(pair.targetJdbc().tableExists(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE));

            pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET name = ? WHERE id = ?", "r2_cdc_updated", 2);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "r2_cdc_updated"), Duration.ofSeconds(45));
            assertEquals(2L, pair.targetJdbc().count(table));
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200), () -> {
                try {
                    return Stage6DEoSupport.countExactlyOnceRows(tgtUrl, tgtUser, tgtPwd, table) >= 1L;
                } catch (SQLException e) {
                    return false;
                }
            }, "重开 exactly-once 后增量事件必须写入 _TAP_EXACTLY_ONCE_CACHE");

            // 经运行中真实 PG 目标 ConnectorNode 回放已提交 exactlyOnceId，实证 cacheExactlyOnceIds 恢复并严格去重
            List<Map<String, Object>> eoRows = Stage6DEoSupport.queryExactlyOnceRows(tgtUrl, tgtUser, tgtPwd, table);
            List<String> committedIds = Stage6DEoSupport.uncompressIds(
                    String.valueOf(eoRows.get(0).get(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME)));
            long committedTs = ((Number) eoRows.get(0).get(ExactlyOnceUtil.TIMESTAMP_COL_NAME)).longValue();
            assertFalse(committedIds.isEmpty());
            ConnectorNode livePgTgt = Stage6DEoSupport.findRunningConnectorNode(
                    cn -> cn.getConnector() != null
                            && cn.getConnector().getClass().getName().contains("PostgresConnector")
                            && cn.getConnectorContext() != null
                            && cn.getConnectorContext().getTableMap() != null
                            && cn.getConnectorContext().getTableMap().get(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE) != null);
            assertNotNull(livePgTgt, "必须找到持有 _TAP_EXACTLY_ONCE_CACHE 模型的运行中真实 PG 目标连接器");
            TableNode replayTgtNode = Stage6DEoSupport.tableNode(TaskDtoBuilder.TARGET_NODE_ID, pair.targetSpec().id, table);
            replayTgtNode.setIncrementExactlyOnceEnable(true);
            TapTableMap<String, TapTable> replayMap = TapTableMap.create(TaskDtoBuilder.TARGET_NODE_ID);
            replayMap.putNew(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE,
                    livePgTgt.getConnectorContext().getTableMap().get(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE),
                    EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE);
            replayMap.putNew(table, new TapTable(table), table);
            DataProcessorContext replayCtx = DataProcessorContext.newBuilder()
                    .withTaskDto(Stage6DEoSupport.stampTaskForMetrics(task))
                    .withNode(replayTgtNode)
                    .withTaskConfig(com.tapdata.entity.task.config.TaskConfig.create()
                            .taskRetryConfig(com.tapdata.entity.task.config.TaskRetryConfig.create().retryIntervalSecond(1L).maxRetryTimeSecond(0L)))
                    .withTapTableMap(replayMap).build();
            HazelcastTargetPdkDataNode replayNode = spy(new HazelcastTargetPdkDataNode(replayCtx));
            OverflowToRocksDBSet replaySet = new OverflowToRocksDBSet(100L, "eo_r16_" + taskId.substring(16));
            cleanup.register(replaySet::close);
            ReflectionTestUtils.setField(replayNode, "obsLogger", mock(ObsLogger.class));
            ReflectionTestUtils.setField(replayNode, "running", new AtomicBoolean(true));
            ReflectionTestUtils.setField(replayNode, "exactlyOncePdkMethodInvokerMap", new ConcurrentHashMap<String, PDKMethodInvoker>());
            ReflectionTestUtils.setField(replayNode, "exactlyOnceCache", replaySet);
            ReflectionTestUtils.setField(replayNode, "checkExactlyOnceWriteEnableResult",
                    CheckExactlyOnceWriteEnableResult.createEnable().mode(CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.SQL_MODE));
            @SuppressWarnings("unchecked")
            List<String> replayTables = (List<String>) ReflectionTestUtils.getField(replayNode, "exactlyOnceWriteTables");
            replayTables.add(table);
            doReturn(livePgTgt).when(replayNode).getConnectorNode();

            TapdataEvent replayed = cdcInsertEvent(table, committedIds.get(0), committedTs + 1000L, Map.of("id", 2, "name", "should_be_skipped"));
            Boolean skipped = ReflectionTestUtils.invokeMethod(replayNode, "skipExactlyOnceEvent",
                    replayed, (TapRecordEvent) replayed.getTapEvent(), new AtomicBoolean(false), new ArrayList<TapRecordEvent>());
            assertTrue(Boolean.TRUE.equals(skipped), "重开 exactly-once 后回放已提交 exactlyOnceId 必须命中真 PG 缓存去重");
            assertEquals(2L, pair.targetJdbc().count(table));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "r2_cdc_updated"), Duration.ofSeconds(15));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.5-07 事务原子提交/回滚与停机 ExactlyOnceWriteCancelledException 不推进位点")
    void eng07_5_07_txAtomicityAndStopCancellationRollsBackWithoutAdvancingOffset() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("eo_cancel");
        String table = pair.table();
        String tgtUrl = Stage6DEoSupport.pgJdbcUrl(pair.targetSpec());
        String tgtUser = Stage6DEoSupport.pgUser(pair.targetSpec());
        String tgtPwd = Stage6DEoSupport.pgPassword(pair.targetSpec());
        String taskId = harness.newObjectIdHex();

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6DEoSupport.deleteExactlyOnceRowsStrict(tgtUrl, tgtUser, tgtPwd, table));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table));

        Throwable primary = null;
        try {
            boolean cacheExisted = pair.targetJdbc().tableExists(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE);
            if (!cacheExisted) {
                cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(
                        pair.targetJdbc(), EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE));
            }
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE IF NOT EXISTS \"" + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE
                    + "\" (\"ID\" VARCHAR(32) PRIMARY KEY, \"NODE_ID\" VARCHAR(50), \"TABLE_NAME\" VARCHAR(200), "
                    + "\"EXACTLY_ONCE_IDS\" TEXT, \"TIMESTAMP\" BIGINT)");

            try (Connection pgConn = DriverManager.getConnection(tgtUrl, tgtUser, tgtPwd)) {
                pgConn.setAutoCommit(false);
                List<String> order = new CopyOnWriteArrayList<>();
                AtomicBoolean runningFlag = new AtomicBoolean(true);
                HazelcastTargetPdkDataNode node = buildPgTxNode(
                        taskId, "eo-cancel-tgt", table, pgConn, order, runningFlag, new AtomicInteger(), () -> {
                            try (PreparedStatement ps = pgConn.prepareStatement(
                                    "INSERT INTO \"" + table + "\" (id, name) VALUES (1, 'tx_row')")) {
                                ps.executeUpdate();
                            }
                            order.add("business");
                        });

                // 1. 正常提交：begin -> business -> cache -> commit
                TapdataEvent okEv = cdcInsertEvent(table, "eo-ok-1", System.currentTimeMillis(), Map.of("id", 1, "name", "tx_row"));
                okEv.setStreamOffset(Map.of("lsn", 1001L));
                invokeSkipAndProcess(node, List.of(okEv));
                assertEquals(List.of("begin", "business", "cache", "commit"), order);
                assertEquals(1L, pair.targetJdbc().count(table));
                assertEquals(1L, Stage6DEoSupport.countExactlyOnceRows(tgtUrl, tgtUser, tgtPwd, table));

                // 2. 业务写完后/cache 写前触发停机 -> 经 handleTapdataEventDML + processTapEvents 抛 ExactlyOnceWriteCancelledException 且位点不推进
                order.clear();
                AtomicInteger flushedOffsets = new AtomicInteger();
                HazelcastTargetPdkDataNode stopNode = buildPgTxNode(
                        taskId, "eo-cancel-tgt", table, pgConn, order, runningFlag, flushedOffsets, () -> {
                            try (PreparedStatement ps = pgConn.prepareStatement(
                                    "INSERT INTO \"" + table + "\" (id, name) VALUES (2, 'rolled_back')")) {
                                ps.executeUpdate();
                            }
                            order.add("business");
                            runningFlag.set(false);
                        });
                TapdataEvent cancelEv = cdcInsertEvent(table, "eo-cancel-2", System.currentTimeMillis(), Map.of("id", 2, "name", "rolled_back"));
                cancelEv.setStreamOffset(Map.of("lsn", 2002L));
                AtomicReference<TapdataEvent> lastOffsetEv = new AtomicReference<>();
                Throwable thrown = null;
                try {
                    Stage6DEoSupport.runWithDirectPdkInvoke(() -> {
                        List<TapEvent> collected = new ArrayList<>();
                        AtomicBoolean hasCache = new AtomicBoolean(false);
                        List<TapRecordEvent> cacheList = new ArrayList<>();
                        ReflectionTestUtils.invokeMethod(stopNode, "handleTapdataEventDML",
                                collected, hasCache, cacheList, lastOffsetEv, cancelEv);
                        ReflectionTestUtils.invokeMethod(stopNode, "processTapEvents", List.of(cancelEv), collected, hasCache);
                        if (lastOffsetEv.get() != null) {
                            ReflectionTestUtils.invokeMethod(stopNode, "flushSyncProgressMap", lastOffsetEv.get());
                        }
                    });
                } catch (Throwable t) {
                    thrown = t;
                }
                assertNotNull(thrown, "业务写后停机必须抛 ExactlyOnceWriteCancelledException");
                assertTrue(ExactlyOnceWriteCancelledException.isCleanCancellation(thrown));
                assertTrue(Boolean.TRUE.equals(ReflectionTestUtils.invokeMethod(stopNode, "isStoppedExactlyOnceWrite", thrown)));
                assertEquals(0, flushedOffsets.get(), "干净取消异常阻断后绝不得调用 flushSyncProgressMap 推进位点");
                assertEquals(List.of("begin", "business", "rollback"), order);
                assertEquals(1L, pair.targetJdbc().count(table), "回滚后业务表不得提交 id=2");
                assertEquals(1L, Stage6DEoSupport.countExactlyOnceRows(tgtUrl, tgtUser, tgtPwd, table));

                // 3. 带 suppressed 异常时 isCleanCancellation 返回 false
                ExactlyOnceWriteCancelledException dirty = new ExactlyOnceWriteCancelledException();
                dirty.addSuppressed(new SQLException("rollback failed"));
                assertFalse(ExactlyOnceWriteCancelledException.isCleanCancellation(dirty));
            }
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.5-08 同批末条事件非 whiteList 表导致 hasExactlyOnceWriteCache 被覆盖为 false 缺陷核查")
    void eng07_5_08_lastNonWhitelistEventOverwritesHasExactlyOnceWriteCacheFlag() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("eo_overwrite");
        String eoTable = pair.table() + "_eo";
        String plainTable = pair.table() + "_plain";
        String tgtUrl = Stage6DEoSupport.pgJdbcUrl(pair.targetSpec());
        String tgtUser = Stage6DEoSupport.pgUser(pair.targetSpec());
        String tgtPwd = Stage6DEoSupport.pgPassword(pair.targetSpec());
        String taskId = harness.newObjectIdHex();

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6DEoSupport.deleteExactlyOnceRowsStrict(tgtUrl, tgtUser, tgtPwd, eoTable, plainTable));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), eoTable, plainTable));

        Throwable primary = null;
        try {
            boolean cacheExisted = pair.targetJdbc().tableExists(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE);
            if (!cacheExisted) {
                cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(
                        pair.targetJdbc(), EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE));
            }
            pair.targetJdbc().execute("CREATE TABLE \"" + eoTable + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.targetJdbc().execute("CREATE TABLE \"" + plainTable + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.targetJdbc().execute("CREATE TABLE IF NOT EXISTS \"" + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE
                    + "\" (\"ID\" VARCHAR(32) PRIMARY KEY, \"NODE_ID\" VARCHAR(50), \"TABLE_NAME\" VARCHAR(200), "
                    + "\"EXACTLY_ONCE_IDS\" TEXT, \"TIMESTAMP\" BIGINT)");

            try (Connection pgConn = DriverManager.getConnection(tgtUrl, tgtUser, tgtPwd)) {
                pgConn.setAutoCommit(false);
                List<String> txOps = new CopyOnWriteArrayList<>();
                AtomicInteger nonTxProcessCalls = new AtomicInteger();
                HazelcastTargetPdkDataNode node = buildOverwriteNode(taskId, eoTable, plainTable, pgConn, txOps, nonTxProcessCalls);

                long ts = System.currentTimeMillis();
                TapdataEvent evEo = cdcInsertEvent(eoTable, "eo-mix-1", ts, Map.of("id", 1, "name", "eo_row"));
                TapdataEvent evPlain = cdcInsertEvent(plainTable, "plain-mix-2", ts + 10L, Map.of("id", 2, "name", "plain_row"));

                List<TapEvent> collected = new ArrayList<>();
                AtomicBoolean hasCache = new AtomicBoolean(false);
                List<TapRecordEvent> cacheList = new ArrayList<>();
                Stage6DEoSupport.runWithDirectPdkInvoke(() -> {
                    ReflectionTestUtils.invokeMethod(node, "handleTapdataEventDML", collected, hasCache, cacheList, new AtomicReference<TapdataEvent>(), evEo);
                    ReflectionTestUtils.invokeMethod(node, "handleTapdataEventDML", collected, hasCache, cacheList, new AtomicReference<TapdataEvent>(), evPlain);
                    ReflectionTestUtils.invokeMethod(node, "processTapEvents", List.of(evEo, evPlain), collected, hasCache);
                });

                boolean actualHasFlag = hasCache.get();
                long eoCacheCount = Stage6DEoSupport.countExactlyOnceRows(tgtUrl, tgtUser, tgtPwd, eoTable);
                boolean txUsed = txOps.contains("begin") && txOps.contains("commit");

                boolean exactOldDefect = !actualHasFlag && !txUsed && nonTxProcessCalls.get() == 1 && eoCacheCount == 0L;
                boolean exactFixed = actualHasFlag && txUsed && eoCacheCount == 1L;
                assertTrue(exactOldDefect || exactFixed,
                        "出现非预期结果: hasFlag=" + actualHasFlag + ", txOps=" + txOps
                                + ", nonTxCalls=" + nonTxProcessCalls.get() + ", eoCacheCount=" + eoCacheCount);

                ItAssertions.expectKnownDefectAssertion(
                        "tapdata/tapdata-baseit#146/ENG-DEF-TBD-6D-01",
                        "HazelcastTargetPdkBaseNode#skipExactlyOnceEvent (L1597) 使用 hasExactlyOnceWriteCache.set(...) 覆盖而非累加，同批末条事件非白名单表时整批退回非事务 processEvents，前条数据失去与缓存表的原子事务保障",
                        "hasExactlyOnceWriteCache 必须保持 true",
                        () -> assertAll("batch containing whitelisted table event must stay transactional",
                                () -> assertTrue(actualHasFlag, "hasExactlyOnceWriteCache 必须保持 true"),
                                () -> assertTrue(txUsed, "必须走事务 begin/commit 原子提交"),
                                () -> assertEquals(1L, eoCacheCount, "白名单表必须写入 1 条 _TAP_EXACTLY_ONCE_CACHE 记录")));
            }
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.5-09 ExactlyOnceWriteCleanerEntity 在 TableNode 参数颠倒、分表漏清与 timeWindowDay 校验缺口核查")
    void eng07_5_09_cleanerEntitySwappedArgsHardcodedSharedTableAndTimeWindowGuard() throws Exception {
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        String taskId = harness.newObjectIdHex();
        String srcConnId = harness.newObjectIdHex();
        String tgtConnId = harness.newObjectIdHex();
        String tableName = "orders_eo_swapped";
        String nodeId = "tgt-node-swapped-09";
        String assocId = "eo-09-" + taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try (Stage6DEoSupport.EoEndpoint srcEp = Stage6DEoSupport.EoEndpoint.create("eo09_src");
             Stage6DEoSupport.EoEndpoint tgtEp = Stage6DEoSupport.EoEndpoint.create("eo09")) {
            String dbAssocId = "eo-09-db-" + taskId.substring(16);
            cleanup.register(() -> PDKIntegration.releaseAssociateId(assocId));
            cleanup.register(() -> PDKIntegration.releaseAssociateId(dbAssocId));
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, srcConnId));
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, tgtConnId));

            Stage6DEoSupport.registerEoConnection(harness.tm(), srcConnId, "eo09-src",
                    Stage6DEoSupport.EO_PDK_ID, Stage6DEoSupport.EO_PDK_HASH, srcEp.hubKey());
            Stage6DEoSupport.registerEoConnection(harness.tm(), tgtConnId, "eo09-tgt",
                    Stage6DEoSupport.EO_PDK_ID, Stage6DEoSupport.EO_PDK_HASH, tgtEp.hubKey());

            TableNode srcNode = Stage6DEoSupport.tableNode("src-09", srcConnId, tableName);
            TableNode tgtNode = Stage6DEoSupport.tableNode(nodeId, tgtConnId, tableName);
            tgtNode.setIncrementExactlyOnceEnable(true);
            tgtNode.setIncrementExactlyOnceEnableTimeWindowDay(3);
            TaskDto task = Stage6DEoSupport.stampTaskForMetrics(TaskDtoBuilder.buildTableSyncTask(
                    taskId, "it-eng07509", srcConnId, tableName, tgtConnId, tableName, ParentTaskDto.TYPE_INITIAL_SYNC_CDC));
            task.setDag(com.tapdata.tm.commons.dag.DAG.build(new com.tapdata.tm.commons.task.dto.Dag(
                    List.of(new com.tapdata.tm.commons.dag.Edge(srcNode.getId(), tgtNode.getId())),
                    List.of(srcNode, tgtNode))));

            ConnectorNode connector = Stage6DEoSupport.buildEoConnector(
                    operator, taskId, assocId, Stage6DEoSupport.EO_PDK_ID, Stage6DEoSupport.EO_PDK_HASH,
                    Stage6DEoSupport.EO_JAR_NAME, tgtEp.hubKey(), tgtNode);

            com.tapdata.entity.Connections targetConn = new com.tapdata.entity.Connections();
            targetConn.setId(tgtConnId);
            DataProcessorContext ctx = DataProcessorContext.newBuilder()
                    .withTaskDto(task).withNode(tgtNode).withTargetConn(targetConn).withTapTableMap(TapTableMap.create(nodeId)).build();
            HazelcastTargetPdkDataNode node = spy(new HazelcastTargetPdkDataNode(ctx));
            ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
            ReflectionTestUtils.setField(node, "clientMongoOperator", operator);
            ReflectionTestUtils.setField(node, "running", new AtomicBoolean(true));
            ReflectionTestUtils.setField(node, "writeStrategy", "updateOrInsert");
            ReflectionTestUtils.setField(node, "everHandleTapTablePrimaryKeysMap", new ConcurrentHashMap<String, Boolean>());
            ReflectionTestUtils.setField(node, "exactlyOncePdkMethodInvokerMap", new ConcurrentHashMap<String, PDKMethodInvoker>());
            doReturn(connector).when(node).getConnectorNode();

            ReflectionTestUtils.invokeMethod(node, "initExactlyOnceWriteIfNeed");
            @SuppressWarnings("unchecked")
            List<ExactlyOnceWriteCleanerEntity> entities =
                    (List<ExactlyOnceWriteCleanerEntity>) ReflectionTestUtils.getField(node, "exactlyOnceWriteCleanerEntities");
            assertNotNull(entities);
            assertEquals(1, entities.size());
            ExactlyOnceWriteCleanerEntity registered = entities.get(0);
            cleanup.register(() -> {
                for (ExactlyOnceWriteCleanerEntity e : new ArrayList<>(entities)) {
                    ExactlyOnceWriteCleaner.getInstance().unregisterCleaner(e);
                }
                entities.clear();
            });

            // 正向对照：DatabaseNode 构造 ExactlyOnceWriteCleanerEntity 参数顺序为 (tableName, nodeId)
            String dbNodeId = "db-tgt-ok-09";
            DatabaseNode dbSrc = Stage6DEoSupport.databaseNode("db-src-09", srcConnId, List.of(tableName));
            DatabaseNode dbTgt = Stage6DEoSupport.databaseNode(dbNodeId, tgtConnId, List.of(tableName));
            dbTgt.setIncrementExactlyOnceEnable(true);
            dbTgt.setIncrementExactlyOnceEnableTimeWindowDay(3);
            SyncObjects dbSyncObj = new SyncObjects();
            dbSyncObj.setType(com.tapdata.entity.dataflow.SyncObjects.TABLE_TYPE);
            dbSyncObj.setObjectNames(new ArrayList<>(List.of(tableName)));
            dbTgt.setSyncObjects(List.of(dbSyncObj));
            TaskDto dbTask = Stage6DEoSupport.stampTaskForMetrics(TaskDtoBuilder.buildMigrateTask(
                    taskId, "it-eng07509-db", srcConnId, tgtConnId, List.of(tableName)));
            dbTask.setDag(com.tapdata.tm.commons.dag.DAG.build(new com.tapdata.tm.commons.task.dto.Dag(
                    List.of(new com.tapdata.tm.commons.dag.Edge(dbSrc.getId(), dbTgt.getId())),
                    List.of(dbSrc, dbTgt))));
            ConnectorNode dbConnector = Stage6DEoSupport.buildEoConnector(
                    operator, taskId, dbAssocId, Stage6DEoSupport.EO_PDK_ID, Stage6DEoSupport.EO_PDK_HASH,
                    Stage6DEoSupport.EO_JAR_NAME, tgtEp.hubKey(), dbTgt);
            DataProcessorContext dbCtx = DataProcessorContext.newBuilder()
                    .withTaskDto(dbTask).withNode(dbTgt).withTargetConn(targetConn).withTapTableMap(TapTableMap.create(dbNodeId)).build();
            HazelcastTargetPdkDataNode dbNode = spy(new HazelcastTargetPdkDataNode(dbCtx));
            ReflectionTestUtils.setField(dbNode, "obsLogger", mock(ObsLogger.class));
            ReflectionTestUtils.setField(dbNode, "clientMongoOperator", operator);
            ReflectionTestUtils.setField(dbNode, "running", new AtomicBoolean(true));
            ReflectionTestUtils.setField(dbNode, "writeStrategy", "updateOrInsert");
            ReflectionTestUtils.setField(dbNode, "everHandleTapTablePrimaryKeysMap", new ConcurrentHashMap<String, Boolean>());
            ReflectionTestUtils.setField(dbNode, "exactlyOncePdkMethodInvokerMap", new ConcurrentHashMap<String, PDKMethodInvoker>());
            doReturn(dbConnector).when(dbNode).getConnectorNode();
            ReflectionTestUtils.invokeMethod(dbNode, "initExactlyOnceWriteIfNeed");
            @SuppressWarnings("unchecked")
            List<ExactlyOnceWriteCleanerEntity> dbEntities =
                    (List<ExactlyOnceWriteCleanerEntity>) ReflectionTestUtils.getField(dbNode, "exactlyOnceWriteCleanerEntities");
            assertNotNull(dbEntities);
            assertEquals(1, dbEntities.size());
            cleanup.register(() -> {
                for (ExactlyOnceWriteCleanerEntity e : new ArrayList<>(dbEntities)) {
                    ExactlyOnceWriteCleaner.getInstance().unregisterCleaner(e);
                }
                dbEntities.clear();
            });
            assertEquals(tableName, dbEntities.get(0).getTableName(), "DatabaseNode 正向对照：tableName 必须为业务表名");
            assertEquals(dbNodeId, dbEntities.get(0).getNodeId(), "DatabaseNode 正向对照：nodeId 必须为节点 ID");

            // 6D-03：对齐 ExactlyOnceUtil.java:42 生产分表命名规则 _TAP_EXACTLY_ONCE_CACHE_<nodeId去横线>
            String shardNodeId = "node-shard-09";
            String shardedTable = "_TAP_EXACTLY_ONCE_CACHE_" + shardNodeId.replace("-", "");
            ExactlyOnceWriteCleanerEntity shardEntity = new ExactlyOnceWriteCleanerEntity(shardedTable, shardNodeId, 2, tgtConnId);
            ExactlyOnceWriteCleaner.getInstance().registerCleaner(shardEntity);
            cleanup.register(() -> ExactlyOnceWriteCleaner.getInstance().unregisterCleaner(shardEntity));
            invokeCleanerSweepOnce();
            List<String> queriedTables = tgtEp.queries().stream()
                    .map(q -> String.valueOf(q.get("table")))
                    .toList();

            // 独立核验 3 个真实生产缺陷：先做外层精确双签名守卫，再使用 assertAll 防短路
            ExactlyOnceWriteCleanerEntity winEntity = new ExactlyOnceWriteCleanerEntity("t", "n", 5, tgtConnId);
            Integer afterZero = winEntity.timeWindowDay(0).getTimeWindowDay();
            Integer afterNull = winEntity.timeWindowDay(null).getTimeWindowDay();

            boolean swappedOld6D02 = nodeId.equals(registered.getTableName()) && tableName.equals(registered.getNodeId());
            boolean fixed6D02 = tableName.equals(registered.getTableName()) && nodeId.equals(registered.getNodeId());
            assertTrue(swappedOld6D02 || fixed6D02, "6D-02 出现非预期参数状态: " + registered);

            boolean sharedOnlyOld6D03 = !queriedTables.contains(shardedTable)
                    && queriedTables.contains(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE);
            boolean fixed6D03 = queriedTables.contains(shardedTable);
            assertTrue(sharedOnlyOld6D03 || fixed6D03, "6D-03 出现非预期清理表集合: " + queriedTables);

            boolean unguardedOld6D04 = Integer.valueOf(0).equals(afterZero) && afterNull == null;
            boolean fixed6D04 = afterZero != null && afterZero > 0 && afterNull != null && afterNull > 0;
            assertTrue(unguardedOld6D04 || fixed6D04,
                    "6D-04 出现非预期 timeWindowDay 状态: afterZero=" + afterZero + ", afterNull=" + afterNull);

            assertAll("ENG-07.5-09 three confirmed cleaner defects",
                    () -> ItAssertions.expectKnownDefectAssertion(
                            "tapdata/tapdata-baseit#146/ENG-DEF-TBD-6D-02",
                            "HazelcastTargetPdkBaseNode (L568-L573) 对 TableNode 构造 ExactlyOnceWriteCleanerEntity 时传入 (tableNode.getId(), tableName)，与构造器签名 (tableName, nodeId) 颠倒",
                            "tableName 应为业务表名而非 nodeId",
                            () -> assertAll(
                                    () -> assertEquals(tableName, registered.getTableName(), "tableName 应为业务表名而非 nodeId"),
                                    () -> assertEquals(nodeId, registered.getNodeId(), "nodeId 应为节点 ID 而非 tableName"))),
                    () -> ItAssertions.expectKnownDefectAssertion(
                            "tapdata/tapdata-baseit#146/ENG-DEF-TBD-6D-03",
                            "ExactlyOnceWriteCleaner (L111) 硬编码 ExactlyOnceUtil.generateExactlyOnceTable(connectorNode)，仅清理共用表 _TAP_EXACTLY_ONCE_CACHE 而漏清分表",
                            "应查询分表 " + shardedTable,
                            () -> assertTrue(queriedTables.contains(shardedTable),
                                    "应查询分表 " + shardedTable + "，实际查询=" + queriedTables)),
                    () -> ItAssertions.expectKnownDefectAssertion(
                            "tapdata/tapdata-baseit#146/ENG-DEF-TBD-6D-04",
                            "ExactlyOnceWriteCleanerEntity#timeWindowDay (L54-L57) 缺少 > 0 防护，传入 0/null 会覆盖构造器默认值导致过期窗失效或 NPE",
                            "timeWindowDay(0) 应保持正数默认窗口",
                            () -> assertAll(
                                    () -> assertTrue(afterZero != null && afterZero > 0, "timeWindowDay(0) 应保持正数默认窗口，实际=" + afterZero),
                                    () -> assertTrue(afterNull != null && afterNull > 0, "timeWindowDay(null) 应保持正数默认窗口，实际=" + afterNull)))
            );
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.5-10 skipExactlyOnceEvent 5 分钟回溯加载与超过 lastCDCTimestamp 自动淘汰释放缓存")
    void eng07_5_10_fiveMinuteLookbackLoadAndAutoEvictionPastLastCdcTimestamp() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("eo_evict");
        String table = pair.table();
        String tgtUrl = Stage6DEoSupport.pgJdbcUrl(pair.targetSpec());
        String tgtUser = Stage6DEoSupport.pgUser(pair.targetSpec());
        String tgtPwd = Stage6DEoSupport.pgPassword(pair.targetSpec());
        String taskId = harness.newObjectIdHex();
        String tgtNodeId = "eo-evict-tgt-" + taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6DEoSupport.deleteExactlyOnceRowsStrict(tgtUrl, tgtUser, tgtPwd, table));

        Throwable primary = null;
        try {
            boolean cacheExisted = pair.targetJdbc().tableExists(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE);
            if (!cacheExisted) {
                cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(
                        pair.targetJdbc(), EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE));
            }
            pair.targetJdbc().execute("CREATE TABLE IF NOT EXISTS \"" + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE
                    + "\" (\"ID\" VARCHAR(32) PRIMARY KEY, \"NODE_ID\" VARCHAR(50), \"TABLE_NAME\" VARCHAR(200), "
                    + "\"EXACTLY_ONCE_IDS\" TEXT, \"TIMESTAMP\" BIGINT)");
            long eventTs = System.currentTimeMillis() - 60_000L;
            long cachedTs = eventTs - 120_000L;
            Stage6DEoSupport.insertExactlyOnceRow(
                    tgtUrl, tgtUser, tgtPwd,
                    UUID.randomUUID().toString().replace("-", ""), tgtNodeId, table,
                    Stage6DEoSupport.compressIds("eo-cached-1", "eo-cached-2"), cachedTs);

            List<TapAdvanceFilter> capturedFilters = new CopyOnWriteArrayList<>();
            String spillDbName = "eo_evict_" + taskId.substring(16);
            String workDir = System.getenv("TAPDATA_WORK_DIR");
            if (org.apache.commons.lang3.StringUtils.isBlank(workDir)) {
                workDir = System.getProperty("user.dir");
            }
            java.io.File spillDir = new java.io.File(workDir + java.io.File.separator + "exactly-once-cache" + java.io.File.separator + spillDbName);
            OverflowToRocksDBSet eoSet = new OverflowToRocksDBSet(1L, spillDbName);
            cleanup.register(eoSet::close);
            cleanup.register(() -> org.apache.commons.io.FileUtils.deleteDirectory(spillDir));

            TableNode tgtNode = Stage6DEoSupport.tableNode(tgtNodeId, pair.targetSpec().id, table);
            tgtNode.setIncrementExactlyOnceEnable(true);
            TaskDto task = new TaskDto();
            task.setId(new ObjectId(taskId));
            task.setName("it-eo-evict");
            task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
            task.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);

            TapTableMap<String, TapTable> tableMap = TapTableMap.create(tgtNodeId);
            tableMap.putNew(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE, new TapTable(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE),
                    EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE);
            tableMap.putNew(table, new TapTable(table), table);
            DataProcessorContext ctx = DataProcessorContext.newBuilder()
                    .withTaskDto(task).withNode(tgtNode)
                    .withTaskConfig(com.tapdata.entity.task.config.TaskConfig.create()
                            .taskRetryConfig(com.tapdata.entity.task.config.TaskRetryConfig.create().retryIntervalSecond(1L).maxRetryTimeSecond(0L)))
                    .withTapTableMap(tableMap).build();
            HazelcastTargetPdkDataNode node = spy(new HazelcastTargetPdkDataNode(ctx));
            ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
            ReflectionTestUtils.setField(node, "running", new AtomicBoolean(true));
            ReflectionTestUtils.setField(node, "exactlyOncePdkMethodInvokerMap", new ConcurrentHashMap<String, PDKMethodInvoker>());
            ReflectionTestUtils.setField(node, "exactlyOnceCache", eoSet);
            ReflectionTestUtils.setField(node, "checkExactlyOnceWriteEnableResult",
                    CheckExactlyOnceWriteEnableResult.createEnable().mode(CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.SQL_MODE));
            @SuppressWarnings("unchecked")
            List<String> eoTables = (List<String>) ReflectionTestUtils.getField(node, "exactlyOnceWriteTables");
            eoTables.add(table);

            ConnectorFunctions funcs = new ConnectorFunctions();
            funcs.supportQueryByAdvanceFilter((QueryByAdvanceFilterFunction) (c, filter, t, consumer) -> {
                capturedFilters.add(filter);
                try {
                    List<Map<String, Object>> all = Stage6DEoSupport.queryExactlyOnceRows(tgtUrl, tgtUser, tgtPwd, table);
                    FilterResults fr = new FilterResults();
                    fr.setResults(all);
                    consumer.accept(fr);
                } catch (SQLException e) {
                    throw new RuntimeException(e);
                }
            });
            ConnectorNode connector = mock(ConnectorNode.class);
            when(connector.getConnectorFunctions()).thenReturn(funcs);
            doReturn(connector).when(node).getConnectorNode();
            doReturn(PDKMethodInvoker.create().retryTimes(0).retryPeriodSeconds(0)).when(node).createPdkMethodInvoker();

            // 1. 首条 CDC 触发 5 分钟回溯查询并命中去重
            TapdataEvent dupEv = cdcInsertEvent(table, "eo-cached-1", eventTs, Map.of("id", 1));
            AtomicBoolean skippedRef = new AtomicBoolean(false);
            Stage6DEoSupport.runWithDirectPdkInvoke(() -> {
                Boolean skipped = ReflectionTestUtils.invokeMethod(
                        node, "skipExactlyOnceEvent", dupEv, (TapRecordEvent) dupEv.getTapEvent(),
                        new AtomicBoolean(false), new ArrayList<TapRecordEvent>());
                skippedRef.set(Boolean.TRUE.equals(skipped));
            });
            assertTrue(skippedRef.get());
            assertTrue(spillDir.exists() && spillDir.isDirectory(), "内存阈值 1 下写入 2 条必须触发真实 RocksDB 溢写目录创建");
            assertEquals(1, capturedFilters.size());
            QueryOperator tsOp = capturedFilters.get(0).getOperators().stream()
                    .filter(op -> ExactlyOnceUtil.TIMESTAMP_COL_NAME.equals(op.getKey()))
                    .findFirst().orElse(null);
            assertNotNull(tsOp);
            assertEquals(QueryOperator.GTE, tsOp.getOperator());
            assertEquals(eventTs - 5 * 60 * 1000L, ((Number) tsOp.getValue()).longValue());

            // 2. 新事件 sourceTime > lastCDCTimestampMap.get(table) 触发自动淘汰与清空缓存
            TapdataEvent newerEv = cdcInsertEvent(table, "eo-fresh-2", cachedTs + 1L, Map.of("id", 2));
            Boolean skippedNew = ReflectionTestUtils.invokeMethod(
                    node, "skipExactlyOnceEvent", newerEv, (TapRecordEvent) newerEv.getTapEvent(),
                    new AtomicBoolean(false), new ArrayList<TapRecordEvent>());
            assertFalse(Boolean.TRUE.equals(skippedNew));
            assertTrue(eoSet.isEmpty(), "超过 lastCDCTimestamp 后 clearExactlyOnceSnapshotIfUnused 必须清空缓存");
            assertFalse(spillDir.exists(), "自动淘汰触发 clear() 后必须释放并删除 RocksDB 溢写目录");
            @SuppressWarnings("unchecked")
            Map<String, Long> firstMap = (Map<String, Long>) ReflectionTestUtils.getField(node, "firstCDCTimestampMap");
            @SuppressWarnings("unchecked")
            Map<String, Long> lastMap = (Map<String, Long>) ReflectionTestUtils.getField(node, "lastCDCTimestampMap");
            assertTrue(firstMap.isEmpty());
            assertTrue(lastMap.isEmpty());
            assertEquals(Long.MAX_VALUE, ReflectionTestUtils.getField(node, "earliestTimestamp"));
            @SuppressWarnings("unchecked")
            Map<String, List<String>> needLookup = (Map<String, List<String>>) ReflectionTestUtils.getField(node, "exactlyOnceWriteNeedLookupTables");
            assertFalse(needLookup.get(Thread.currentThread().getName()).contains(table));
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    private static HazelcastTargetPdkDataNode buildPgTxNode(
            String taskId, String tgtNodeId, String table, Connection pgConn,
            List<String> order, AtomicBoolean runningFlag, AtomicInteger flushedOffsets, ThrowingRunnable businessWrite) {
        TableNode tgtNode = Stage6DEoSupport.tableNode(tgtNodeId, harness.newObjectIdHex(), table);
        tgtNode.setDatabaseType("postgres");
        tgtNode.setIncrementExactlyOnceEnable(true);
        TaskDto task = Stage6DEoSupport.stampTaskForMetrics(new TaskDto());
        task.setId(new ObjectId(taskId));
        task.setName("it-pg-tx");
        task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        task.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TapTableMap<String, TapTable> tableMap = TapTableMap.create(tgtNodeId);
        tableMap.putNew(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE, new TapTable(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE),
                EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE);
        tableMap.putNew(table, new TapTable(table), table);
        DataProcessorContext ctx = DataProcessorContext.newBuilder()
                .withTaskDto(task).withNode(tgtNode).withTapTableMap(tableMap).build();
        HazelcastTargetPdkDataNode node = spy(new HazelcastTargetPdkDataNode(ctx) {
            @Override
            protected void processEvents(List<TapEvent> tapEvents, Boolean async) {
                assertFalse(Boolean.TRUE.equals(async), "Exactly-Once 事务内业务写必须为 isRetry=false/async=false");
                try {
                    businessWrite.run();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }

            @Override
            protected void flushSyncProgressMap(TapdataEvent tapdataEvent) {
                flushedOffsets.incrementAndGet();
            }
        });
        wireCommonPgTxFunctions(node, pgConn, order, runningFlag, List.of(table));
        return node;
    }

    private static HazelcastTargetPdkDataNode buildOverwriteNode(
            String taskId, String eoTable, String plainTable, Connection pgConn,
            List<String> txOps, AtomicInteger nonTxProcessCalls) {
        String tgtNodeId = "eo-overwrite-tgt-" + taskId.substring(16);
        DatabaseNode tgtNode = Stage6DEoSupport.databaseNode(tgtNodeId, harness.newObjectIdHex(), List.of(eoTable, plainTable));
        tgtNode.setDatabaseType("postgres");
        tgtNode.setIncrementExactlyOnceEnable(true);
        SyncObjects so = new SyncObjects();
        so.setType(com.tapdata.entity.dataflow.SyncObjects.TABLE_TYPE);
        so.setObjectNames(new ArrayList<>(List.of(eoTable, plainTable)));
        tgtNode.setSyncObjects(List.of(so));
        TaskDto task = new TaskDto();
        task.setId(new ObjectId(taskId));
        task.setName("it-eo-overwrite");
        task.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        task.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TapTableMap<String, TapTable> tableMap = TapTableMap.create(tgtNodeId);
        tableMap.putNew(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE, new TapTable(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE),
                EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE);
        tableMap.putNew(eoTable, new TapTable(eoTable), eoTable);
        tableMap.putNew(plainTable, new TapTable(plainTable), plainTable);
        DataProcessorContext ctx = DataProcessorContext.newBuilder()
                .withTaskDto(task).withNode(tgtNode).withTapTableMap(tableMap).build();
        HazelcastTargetPdkDataNode node = spy(new HazelcastTargetPdkDataNode(ctx) {
            @Override
            protected void processEvents(List<TapEvent> tapEvents, Boolean isRetry) {
                if (Boolean.TRUE.equals(isRetry)) {
                    nonTxProcessCalls.incrementAndGet();
                    writeBizRows(pgConn, tapEvents, true);
                } else {
                    writeBizRows(pgConn, tapEvents, false);
                }
            }
        });
        wireCommonPgTxFunctions(node, pgConn, txOps, new AtomicBoolean(true), List.of(eoTable));
        return node;
    }

    private static void writeBizRows(Connection pgConn, List<TapEvent> tapEvents, boolean commitImmediately) {
        try {
            for (TapEvent ev : tapEvents) {
                if (ev instanceof TapInsertRecordEvent ins && ins.getAfter() != null) {
                    try (PreparedStatement ps = pgConn.prepareStatement(
                            "INSERT INTO \"" + ins.getTableId() + "\" (id, name) VALUES (?, ?)")) {
                        ps.setInt(1, ((Number) ins.getAfter().get("id")).intValue());
                        ps.setString(2, String.valueOf(ins.getAfter().get("name")));
                        ps.executeUpdate();
                    }
                }
            }
            if (commitImmediately) {
                pgConn.commit();
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private static void wireCommonPgTxFunctions(
            HazelcastTargetPdkDataNode node, Connection pgConn, List<String> order,
            AtomicBoolean runningFlag, List<String> whitelistTables) {
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(node, "running", runningFlag);
        ReflectionTestUtils.setField(node, "exactlyOncePdkMethodInvokerMap", new ConcurrentHashMap<String, PDKMethodInvoker>());
        ReflectionTestUtils.setField(node, "checkExactlyOnceWriteEnableResult",
                CheckExactlyOnceWriteEnableResult.createEnable().mode(CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.SQL_MODE));
        @SuppressWarnings("unchecked")
        List<String> eoTables = (List<String>) ReflectionTestUtils.getField(node, "exactlyOnceWriteTables");
        eoTables.addAll(whitelistTables);

        ConnectorFunctions funcs = new ConnectorFunctions();
        funcs.supportTransactionBeginFunction((TransactionBeginFunction) c -> order.add("begin"));
        funcs.supportTransactionCommitFunction((TransactionCommitFunction) c -> {
            order.add("commit");
            pgConn.commit();
        });
        funcs.supportTransactionRollbackFunction((TransactionRollbackFunction) c -> {
            order.add("rollback");
            pgConn.rollback();
        });
        funcs.supportQueryByAdvanceFilter((QueryByAdvanceFilterFunction) (c, filter, t, consumer) -> {
            FilterResults fr = new FilterResults();
            fr.setResults(Collections.emptyList());
            consumer.accept(fr);
        });
        funcs.supportWriteRecord((WriteRecordFunction) (c, recs, t, consumer) -> {
            order.add("cache");
            for (TapRecordEvent rec : recs) {
                if (rec instanceof TapInsertRecordEvent ins && ins.getAfter() != null) {
                    Map<String, Object> a = ins.getAfter();
                    try (PreparedStatement ps = pgConn.prepareStatement(
                            "INSERT INTO \"" + EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE
                                    + "\" (\"ID\", \"NODE_ID\", \"TABLE_NAME\", \"EXACTLY_ONCE_IDS\", \"TIMESTAMP\") VALUES (?, ?, ?, ?, ?)")) {
                        ps.setString(1, String.valueOf(a.get(ExactlyOnceUtil.UUID_ID)));
                        ps.setString(2, String.valueOf(a.get(ExactlyOnceUtil.NODE_ID_COL_NAME)));
                        ps.setString(3, String.valueOf(a.get(ExactlyOnceUtil.TABLE_NAME_COL_NAME)));
                        ps.setString(4, String.valueOf(a.get(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME)));
                        ps.setLong(5, ((Number) a.get(ExactlyOnceUtil.TIMESTAMP_COL_NAME)).longValue());
                        ps.executeUpdate();
                    }
                }
            }
            WriteListResult<TapRecordEvent> res = new WriteListResult<>();
            res.setInsertedCount(recs.size());
            consumer.accept(res);
        });
        ConnectorNode connector = mock(ConnectorNode.class);
        when(connector.getConnectorFunctions()).thenReturn(funcs);
        doReturn(connector).when(node).getConnectorNode();
        doReturn(PDKMethodInvoker.create().retryTimes(0).retryPeriodSeconds(0)).when(node).createPdkMethodInvoker();
    }

    private static TapdataEvent cdcInsertEvent(String table, String eoId, long ts, Map<String, Object> after) {
        TapInsertRecordEvent rec = TapInsertRecordEvent.create().table(table).after(new LinkedHashMap<>(after));
        rec.setExactlyOnceId(eoId);
        rec.setReferenceTime(ts);
        TapdataEvent td = new TapdataEvent();
        td.setSyncStage(SyncStage.CDC);
        td.setSourceTime(ts);
        td.setTapEvent(rec);
        return td;
    }

    private static void invokeSkipAndProcess(HazelcastTargetPdkDataNode node, List<TapdataEvent> events) throws Exception {
        Stage6DEoSupport.runWithDirectPdkInvoke(() -> {
            List<TapEvent> toWrite = new ArrayList<>();
            AtomicBoolean hasCache = new AtomicBoolean(false);
            List<TapRecordEvent> cacheList = new ArrayList<>();
            for (TapdataEvent ev : events) {
                Boolean skip = ReflectionTestUtils.invokeMethod(
                        node, "skipExactlyOnceEvent", ev, (TapRecordEvent) ev.getTapEvent(), hasCache, cacheList);
                if (!Boolean.TRUE.equals(skip)) {
                    toWrite.add(ev.getTapEvent());
                }
            }
            ReflectionTestUtils.invokeMethod(node, "processExactlyOnceWriteCache", events, toWrite, true);
        });
    }

    private static void invokeCleanerSweepOnce() throws Exception {
        ExactlyOnceWriteCleaner cleaner = ExactlyOnceWriteCleaner.getInstance();
        for (Method m : ExactlyOnceWriteCleaner.class.getDeclaredMethods()) {
            if (m.getName().startsWith("lambda$new$") && m.getParameterCount() == 0) {
                m.setAccessible(true);
                m.invoke(cleaner);
                return;
            }
        }
        throw new AssertionError("未找到 ExactlyOnceWriteCleaner 定时扫描方法");
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }
}
