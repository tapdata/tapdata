package io.tapdata.engine.it;

import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.TapdataShareLogEvent;
import com.tapdata.tm.commons.dag.DmlPolicyEnum;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.ErrorCodeConfig;
import io.tapdata.ErrorCodeEntity;
import io.tapdata.engine.it.Stage6CWriteSupport.CleanupScope;
import io.tapdata.engine.it.Stage6CWriteSupport.WriteEndpoint;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateTimeValue;
import io.tapdata.error.TaskTargetProcessorExCode_15;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.connector.target.WriteRecordFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("Stage 6C [ENG-07.3] 禁分组外键保序、权限故障、NUL 清洗、特殊类型与错误码（PostgreSQL）")
class TargetBatchWriteAndCleanPostgresIT {

    private static EngineFeatureHarness h;

    @BeforeAll
    static void setUpHarness() throws Exception {
        h = EngineFeatureHarness.open();
        Stage6CWriteSupport.registerStage6CSyntheticPdk(h.tm());
    }

    @AfterAll
    static void tearDownHarness() {
        if (h != null) {
            h.close();
        }
    }

    @Test
    @DisplayName("ENG-04-06 禁用按表分组写（writeWithGroupByTableEnable=false）严格保持父子外键事务顺序")
    void shouldPreserveParentChildForeignKeyOrderWhenGroupByTableDisabled() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("fk_ord");
            String parent = pair.table() + "_p";
            String child = pair.table() + "_c";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.dropPgTablesStrict(pair.sourceJdbc(), child, parent));
            cleanup.register(() -> Stage6CWriteSupport.dropPgTablesStrict(pair.targetJdbc(), child, parent));
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + parent + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + child + "\" (id INT PRIMARY KEY, pid INT REFERENCES \"" + parent + "\"(id), name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + parent + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + child + "\" (id INT PRIMARY KEY, pid INT REFERENCES \"" + parent + "\"(id), name VARCHAR(128))");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-04-06",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(parent, child));
            Stage6CWriteSupport.isolateSourceNodeId(task, "src-" + pair.table());
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of("src-" + pair.table(), List.of(
                            TaskFixture.TableModelSpec.table(parent, Stage6CWriteSupport.pgIdNameFields()),
                            TaskFixture.TableModelSpec.table(child, childFields()))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertNotNull(targetNode);
            assertFalse(targetNode.isWriteGroupByTableEnable());

            // 禁用分组写后同批执行 父插(1) -> 子插(10,1) -> 子删(10) -> 父删(1) -> 父插(2) -> 子插(20,2)
            List<TapEvent> txBatch = List.of(
                    TapInsertRecordEvent.create().table(parent).after(Stage6CWriteSupport.row("id", 1, "name", "p1")),
                    TapInsertRecordEvent.create().table(child).after(Stage6CWriteSupport.row("id", 10, "pid", 1, "name", "c10")),
                    TapDeleteRecordEvent.create().table(child).before(Stage6CWriteSupport.row("id", 10, "pid", 1, "name", "c10")),
                    TapDeleteRecordEvent.create().table(parent).before(Stage6CWriteSupport.row("id", 1, "name", "p1")),
                    TapInsertRecordEvent.create().table(parent).after(Stage6CWriteSupport.row("id", 2, "name", "p2")),
                    TapInsertRecordEvent.create().table(child).after(Stage6CWriteSupport.row("id", 20, "pid", 2, "name", "c20"))
            );
            invokeProcessEvents(targetNode, txBatch);

            assertEquals(1L, pair.targetJdbc().count(parent));
            assertEquals(1L, pair.targetJdbc().count(child));
            assertNull(pair.targetJdbc().queryRowByPk(parent, "id", 1));
            assertEquals("p2", pair.targetJdbc().queryRowByPk(parent, "id", 2).get("name"));
            assertEquals(2, pair.targetJdbc().queryRowByPk(child, "id", 20).get("pid"));
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty(), "禁分组严格保序写入不应出现任何外键约束错误");
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-04-08 目标写权限撤销清晰暴露至 errorEvents、监控日志与任务告警")
    void shouldExposeRevokedTargetWritePrivilegeToErrorEventsAndLogs() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("perm_rev");
            String table = pair.table();
            String roUser = "it_s6c_perm_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
            String roPass = "ItPermPass!123";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));
            cleanup.register(() -> Stage6CWriteSupport.dropPgRoleStrict(pair.targetJdbc(), roUser));
            cleanup.register(() -> pair.targetJdbc().setWritePrivilege(roUser, table, true));

            pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
            pair.sourceSpec().config.put("logPluginName", "pgoutput");
            pair.sourceSpec().config.put("ddlTriggerEnable", true);
            pair.sourceSpec().config.put("ddlTriggerSchema", "public");
            cleanup.register(() -> pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl"));
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().createReadOnlyUserForObject(roUser, roPass, table);
            pair.targetJdbc().setWritePrivilege(roUser, table, true);

            TaskFixture.ConnSpec limitedTarget = clonePgSpecWithCreds(pair.targetSpec(), h.newObjectIdHex(), roUser, roPass);
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-04-08",
                    pair.sourceSpec().id, limitedTarget.id, List.of(table));
            Stage6CWriteSupport.isolateSourceNodeId(task, "src-" + table);
            TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), limitedTarget),
                    Map.of("src-" + table, List.of(TaskFixture.TableModelSpec.table(table, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);

            // 验证撤销前正常写入成功
            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'before_revoke')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "before_revoke"), Duration.ofSeconds(30));

            // CDC 期撤销目标账号写权限
            pair.targetJdbc().setWritePrivilege(roUser, table, false);
            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (2, 'after_revoke')");

            h.awaitTaskError(taskId, 60);
            List<Map<String, Object>> errorEvents = h.awaitErrorEvents(taskId, Duration.ofSeconds(15));
            String errText = String.valueOf(errorEvents);
            String logsText = String.valueOf(h.tm().getMonitoringLogs(taskId));
            assertTrue(errText.toLowerCase().contains("permission") || errText.contains("42501"),
                    "errorEvents 必须清晰暴露权限拒绝诊断，实际=" + errText);
            assertTrue(logsText.toLowerCase().contains("permission") || logsText.toLowerCase().contains("error"),
                    "监控日志必须记录目标写权限失败");
        }
    }

    @Test
    @DisplayName("ENG-07.3-07 DatabaseNode 与 TableNode 的 writeWithGroupByTableEnable 生效范围对照")
    void shouldContrastWriteGroupByTableEnableBetweenDatabaseNodeAndTableNode() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            // 1) TableNode: 恒为默认 true
            assertGroupByFlag(h, cleanup, true, null, true, "tbl_default");
            // 2) DatabaseNode: null -> false
            assertGroupByFlag(h, cleanup, false, null, false, "db_null");
            // 3) DatabaseNode: false -> false
            assertGroupByFlag(h, cleanup, false, false, false, "db_false");
            // 4) DatabaseNode: true -> true
            assertGroupByFlag(h, cleanup, false, true, true, "db_true");
        }
    }

    @Test
    @DisplayName("ENG-07.3-08 禁分组外键保序批写叠加 NormalRecordWriter 失败拆批重试收敛")
    void shouldDismantleFailedBatchAndPreserveValidParentChildRows() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("fk_split");
            String parent = pair.table() + "_p";
            String child = pair.table() + "_c";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.dropPgTablesStrict(pair.sourceJdbc(), child, parent));
            cleanup.register(() -> Stage6CWriteSupport.dropPgTablesStrict(pair.targetJdbc(), child, parent));
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + parent + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + child + "\" (id INT PRIMARY KEY, pid INT REFERENCES \"" + parent + "\"(id), name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + parent + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + child + "\" (id INT PRIMARY KEY, pid INT REFERENCES \"" + parent + "\"(id), name VARCHAR(128), CHECK (name <> 'BAD_ROW'))");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-08",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(parent, child));
            Stage6CWriteSupport.isolateSourceNodeId(task, "src-" + pair.table());
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of("src-" + pair.table(), List.of(
                            TaskFixture.TableModelSpec.table(parent, Stage6CWriteSupport.pgIdNameFields()),
                            TaskFixture.TableModelSpec.table(child, childFields()))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.findRunningTargetDataNode(h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID);
            assertNotNull(targetNode);
            // 先写合法父子批
            invokeProcessEvents(targetNode, List.of(
                    TapInsertRecordEvent.create().table(parent).after(Stage6CWriteSupport.row("id", 1, "name", "p1")),
                    TapInsertRecordEvent.create().table(child).after(Stage6CWriteSupport.row("id", 11, "pid", 1, "name", "ok1")),
                    TapInsertRecordEvent.create().table(child).after(Stage6CWriteSupport.row("id", 12, "pid", 1, "name", "ok2"))));
            assertEquals(1L, pair.targetJdbc().count(parent));
            assertEquals(2L, pair.targetJdbc().count(child));

            // 混合批含 1 条违反 CHECK 约束的坏行 -> NormalRecordWriter 拆批定位坏行抛错，同时不破坏已成功写入的父子记录
            List<TapEvent> badBatch = new ArrayList<>();
            badBatch.add(TapInsertRecordEvent.create().table(child).after(Stage6CWriteSupport.row("id", 13, "pid", 1, "name", "ok3")));
            badBatch.add(TapInsertRecordEvent.create().table(child).after(Stage6CWriteSupport.row("id", 14, "pid", 1, "name", "BAD_ROW")));
            badBatch.add(TapInsertRecordEvent.create().table(child).after(Stage6CWriteSupport.row("id", 15, "pid", 1, "name", "ok5")));
            Throwable err = assertThrows(Throwable.class, () -> invokeProcessEvents(targetNode, badBatch));
            String fullMsg = collectThrowableChain(err);
            assertTrue(fullMsg.contains("BAD_ROW") || fullMsg.contains("check constraint") || fullMsg.contains("23514"),
                    "NormalRecordWriter 拆批后应精确定位坏行 CHECK 错误，实际=" + fullMsg);
            assertEquals("ok1", pair.targetJdbc().queryRowByPk(child, "id", 11).get("name"));
            assertNull(pair.targetJdbc().queryRowByPk(child, "id", 14), "坏行不得入库");
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-09 processTargetEvents 遇到 TapDDLEvent 通过 CountDownLatch 栅栏等待前序事件落库")
    void shouldBarrierPreviousDmlBeforeApplyingDdlInProcessTargetEvents() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("ddl_latch");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
            pair.sourceSpec().config.put("logPluginName", "pgoutput");
            pair.sourceSpec().config.put("ddlTriggerEnable", true);
            pair.sourceSpec().config.put("ddlTriggerSchema", "public");
            cleanup.register(() -> pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl"));
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-09",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            TaskDtoBuilder.configureSourceDdl(task, com.tapdata.tm.commons.dag.DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);

            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'old1'), (2, 'old2')");
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ADD COLUMN note VARCHAR(64)");
            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (3, 'new3', 'with_note')");

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 3,
                    Map.of("name", "new3", "note", "with_note"), Duration.ofSeconds(40));
            assertEquals("old1", pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"));
            assertEquals("old2", pair.targetJdbc().queryRowByPk(table, "id", 2).get("name"));
            assertTrue(pair.targetJdbc().columnOrder(table).contains("note"), "DDL 新列必须在后续新结构 DML 前完成落库");
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-10 PostgreSQL allowReplication 关闭外键约束检查无权限降级不阻塞写入")
    void shouldDowngradeGracefullyWhenAllowReplicationLacksPrivilege() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("allow_rep");
            String table = pair.table();
            String nonSuper = "it_s6c_rep_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
            String nonSuperPass = "ItRepPass!123";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));
            cleanup.register(() -> Stage6CWriteSupport.dropPgRoleStrict(pair.targetJdbc(), nonSuper));
            cleanup.register(() -> pair.targetJdbc().setWritePrivilege(nonSuper, table, true));

            pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
            pair.sourceSpec().config.put("logPluginName", "pgoutput");
            pair.sourceSpec().config.put("ddlTriggerEnable", true);
            pair.sourceSpec().config.put("ddlTriggerSchema", "public");
            cleanup.register(() -> pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl"));
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'r1'), (2, 'r2')");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().createReadOnlyUserForObject(nonSuper, nonSuperPass, table);
            pair.targetJdbc().setWritePrivilege(nonSuper, table, true);

            TaskFixture.ConnSpec limitedTarget = clonePgSpecWithCreds(pair.targetSpec(), h.newObjectIdHex(), nonSuper, nonSuperPass);
            limitedTarget.config.put("allowReplication", true);
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-10",
                    pair.sourceSpec().id, limitedTarget.id, List.of(table));
            Stage6CWriteSupport.isolateSourceNodeId(task, "src-" + table);
            TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), limitedTarget),
                    Map.of("src-" + table, List.of(TaskFixture.TableModelSpec.table(table, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);

            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (3, 'after_downgrade')");
            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (4, 'after_cached')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 3, Map.of("name", "after_downgrade"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 4, Map.of("name", "after_cached"), Duration.ofSeconds(30));
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty(), "无 superuser/replication 权限时 closeConstraintCheck 必须内部 rollback 降级，不得阻塞写入");
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-11 PostgreSQL 非法空字符 \\^@ 经写记录器与 SQL 构造器自动清洗落库")
    void shouldStripNulCharacterInPostgresWriteRecorderAndSqlMaker() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("nul_clean");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
            pair.sourceSpec().config.put("logPluginName", "pgoutput");
            pair.sourceSpec().config.put("ddlTriggerEnable", true);
            pair.sourceSpec().config.put("ddlTriggerSchema", "public");
            cleanup.register(() -> pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl"));
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-11",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);

            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
            assertNotNull(cn);
            TapTable tapTable = cn.getConnectorContext().getTableMap().get(table);
            WriteRecordFunction writeFn = cn.getConnectorFunctions().getWriteRecordFunction();

            // 1) 经 PostgresWriteRecorder 预编译写入路径清洗 \u0000
            TapInsertRecordEvent nulEvent = TapInsertRecordEvent.create().table(table)
                    .after(Stage6CWriteSupport.row("id", 1, "name", "abc\u0000def\u0000xyz"));
            try {
                writeFn.writeRecord(cn.getConnectorContext(), List.of(nulEvent), tapTable, res -> {});
            } catch (Throwable t) {
                throw new AssertionError("PostgresWriteRecorder 应自动剔除 \\u0000", t);
            }
            assertEquals("abcdefxyz", pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"),
                    "NUL 字符必须被剔除且其余字符完整保留");

            // 2) 直接用连接器 ClassLoader 校验 PostgresSqlMaker#buildValueString 同样剔除 \u0000
            Class<?> sqlMakerClass = cn.getConnector().getClass().getClassLoader()
                    .loadClass("io.tapdata.connector.postgres.PostgresSqlMaker");
            Object sqlMaker = sqlMakerClass.getDeclaredConstructor().newInstance();
            Method buildValueString = sqlMakerClass.getMethod("buildValueString", Object.class);
            String sqlLiteral = String.valueOf(buildValueString.invoke(sqlMaker, "hello\u0000world"));
            assertFalse(sqlLiteral.contains("\u0000"), "PostgresSqlMaker#buildValueString 必须剔除 NUL 字符");
            assertTrue(sqlLiteral.contains("helloworld"), "其余字符应完整保留，实际=" + sqlLiteral);
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-12 PostgreSQL 特殊类型字段（json/jsonb/xml/timestamptz/bool->int）写入转换校验")
    void shouldConvertSpecialPostgresColumnTypesOnWrite() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("spec_types");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
            pair.sourceSpec().config.put("logPluginName", "pgoutput");
            pair.sourceSpec().config.put("ddlTriggerEnable", true);
            pair.sourceSpec().config.put("ddlTriggerSchema", "public");
            cleanup.register(() -> pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl"));
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" ("
                    + "id INT PRIMARY KEY, "
                    + "j json, "
                    + "jb jsonb, "
                    + "x xml, "
                    + "tstz timestamp with time zone, "
                    + "b_int integer)");

            List<Field> fields = Arrays.asList(
                    pkIdField(),
                    TaskFixture.field("j", "json", "{\"type\":10}", false, 2),
                    TaskFixture.field("jb", "jsonb", "{\"type\":10}", false, 3),
                    TaskFixture.field("x", "xml", "{\"type\":10}", false, 4),
                    TaskFixture.field("tstz", "timestamp with time zone", "{\"type\":1}", false, 5),
                    TaskFixture.field("b_int", "integer", "{\"type\":8}", false, 6));
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-12",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            h.prepareAndStartCdc(pair, task, fields, "src-" + table);

            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
            TapTable tapTable = cn.getConnectorContext().getTableMap().get(table);
            WriteRecordFunction writeFn = cn.getConnectorFunctions().getWriteRecordFunction();

            TapInsertRecordEvent ev = TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row(
                    "id", 1,
                    "j", "{\"k\":\"v1\"}",
                    "jb", "{\"k\":2}",
                    "x", "<root>ok</root>",
                    "tstz", LocalDateTime.of(2026, 5, 1, 12, 30, 0),
                    "b_int", Boolean.TRUE));
            TapInsertRecordEvent evFalse = TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row(
                    "id", 2,
                    "j", "{\"k\":\"v2\"}",
                    "jb", "{\"k\":3}",
                    "x", "<root>no</root>",
                    "tstz", LocalDateTime.of(2026, 5, 2, 12, 30, 0),
                    "b_int", Boolean.FALSE));
            try {
                writeFn.writeRecord(cn.getConnectorContext(), List.of(ev, evFalse), tapTable, res -> {});
            } catch (Throwable t) {
                throw new AssertionError("PG 特殊类型写入转换失败", t);
            }

            List<Map<String, Object>> rows = pair.targetJdbc().queryRows(
                    "SELECT id, j::text AS j_txt, jb::text AS jb_txt, x::text AS x_txt, tstz, b_int FROM \"" + table + "\" ORDER BY id");
            assertEquals(2, rows.size());
            assertTrue(String.valueOf(rows.get(0).get("j_txt")).contains("\"v1\""));
            assertTrue(String.valueOf(rows.get(0).get("jb_txt")).contains("\"k\": 2")
                    || String.valueOf(rows.get(0).get("jb_txt")).contains("\"k\":2"));
            assertEquals("<root>ok</root>", String.valueOf(rows.get(0).get("x_txt")));
            assertNotNull(rows.get(0).get("tstz"));
            assertEquals(1, ((Number) rows.get(0).get("b_int")).intValue());
            assertEquals(0, ((Number) rows.get(1).get("b_int")).intValue());
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-13 removeNotSupportFields 在目标写入前同步剥离 before 与 after 不支持字段")
    void shouldRemoveNotSupportFieldsFromBothBeforeAndAfter() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("rm_nosup");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
            pair.sourceSpec().config.put("logPluginName", "pgoutput");
            pair.sourceSpec().config.put("ddlTriggerEnable", true);
            pair.sourceSpec().config.put("ddlTriggerSchema", "public");
            cleanup.register(() -> pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl"));
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-13",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID)
                    .setNotSupportFieldMap(Map.of(table, List.of("bad_col")));
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.findRunningTargetDataNode(h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID);
            assertNotNull(targetNode);
            TapInsertRecordEvent ins = TapInsertRecordEvent.create().table(table)
                    .after(Stage6CWriteSupport.row("id", 1, "name", "n1", "bad_col", "must_strip"));
            TapUpdateRecordEvent upd = TapUpdateRecordEvent.create().table(table)
                    .before(Stage6CWriteSupport.row("id", 1, "name", "n1", "bad_col", "old_strip"))
                    .after(Stage6CWriteSupport.row("id", 1, "name", "n2", "bad_col", "new_strip"));
            invokeProcessEvents(targetNode, List.of(ins, upd));

            assertFalse(ins.getAfter().containsKey("bad_col"));
            assertFalse(upd.getBefore().containsKey("bad_col"));
            assertFalse(upd.getAfter().containsKey("bad_col"));
            assertEquals("n2", pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-14 源端开启 needFilterEventData 自动屏蔽模式外新增字段不阻断目标写库")
    void shouldFilterOutNewColumnsOnSourceWhenNeedFilterEventDataEnabled() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("src_flt");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
            pair.sourceSpec().config.put("logPluginName", "pgoutput");
            pair.sourceSpec().config.put("ddlTriggerEnable", true);
            pair.sourceSpec().config.put("ddlTriggerSchema", "public");
            cleanup.register(() -> pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl"));
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-14",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            task.setNeedFilterEventData(true);
            TaskDtoBuilder.configureSourceDdl(task, com.tapdata.tm.commons.dag.DDLConfiguration.FILTER,
                    List.of("new_field_event"));
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);

            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ADD COLUMN extra_unsynced VARCHAR(64)");
            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'filtered_ok', 'should_be_dropped')");

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "filtered_ok"), Duration.ofSeconds(30));
            assertFalse(pair.targetJdbc().columnOrder(table).contains("extra_unsynced"));
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty(), "开启 needFilterEventData 后新增未同步列不得阻断目标写入");
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-15 writeRecord 目标写链路核心错误码契约：15007 / 15008 / 15019")
    void shouldThrowCoreWriteErrorCodes15007And15008And15019() throws Exception {
        try (WriteEndpoint tgtEp = WriteEndpoint.create("s6c_073_15")) {
            String table = h.uniqueTable("wr_codes");
            tgtEp.withDefaultTable(table);
            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_073_15").withDefaultTable(table);
            h.onClose(srcEp::close);

            // 15007 & 15019
            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);
            String taskId = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-15", srcSpec.id, tgtSpec.id, List.of(table));
            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, idNameFieldsSimple()))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.findRunningTargetDataNode(h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID);
            assertNotNull(targetNode);
            Method writeRecordMethod = HazelcastTargetPdkDataNode.class.getDeclaredMethod("writeRecord", List.class, boolean.class);
            writeRecordMethod.setAccessible(true);

            // 15007: 目标表名映射为空
            TapInsertRecordEvent emptyTblEv = TapInsertRecordEvent.create().table("").after(Stage6CWriteSupport.row("id", 1));
            InvocationTargetException inv15007 = assertThrows(InvocationTargetException.class, () ->
                    writeRecordMethod.invoke(targetNode, List.of(emptyTblEv), false));
            assertTrue(inv15007.getCause() instanceof TapCodeException);
            assertEquals(TaskTargetProcessorExCode_15.WRITE_RECORD_GET_TARGET_TABLE_NAME_FAILED,
                    ((TapCodeException) inv15007.getCause()).getCode());

            // 15019: 连接器抛非 TapCodeException 未知运行时异常（recoverable=true）
            tgtEp.enqueueWriteError(new IllegalStateException("unknown-write-boom"));
            TapInsertRecordEvent okEv = TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row("id", 2, "name", "x"));
            InvocationTargetException inv15019 = assertThrows(InvocationTargetException.class, () ->
                    writeRecordMethod.invoke(targetNode, List.of(okEv), false));
            Throwable matched15019 = io.tapdata.pdk.core.utils.CommonUtils.matchThrowable(inv15019.getCause(), TapCodeException.class);
            assertNotNull(matched15019,
                    "15019 异常链必须包含 TapCodeException，实际=" + collectThrowableChain(inv15019.getCause()));
            assertEquals(TaskTargetProcessorExCode_15.WRITE_RECORD_COMMON_FAILED,
                    ((TapCodeException) matched15019).getCode());
            ErrorCodeEntity codeEntity = ErrorCodeConfig.getInstance().getErrorCode(TaskTargetProcessorExCode_15.WRITE_RECORD_COMMON_FAILED);
            assertNotNull(codeEntity);
            assertTrue(Boolean.TRUE.equals(codeEntity.isRecoverable()), "15019 必须声明 recoverable=true");
            h.stopCleanly(taskId);

            // 15008: 目标连接器缺失 WriteRecordFunction
            TaskFixture.ConnSpec noWriteSpec = Stage6CWriteSupport.stage6CNoWriteConnSpec(h.newObjectIdHex());
            String nwTaskId = h.newObjectIdHex();
            TaskDto nwTask = TaskDtoBuilder.buildPureCdcTask(nwTaskId, "s6c-073-15-nw", srcSpec.id, noWriteSpec.id, List.of(table));
            TaskFixture.prepareCustom(h.runtime(), nwTask, List.of(srcSpec, noWriteSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, idNameFieldsSimple()))));
            h.runtime().submitTask(nwTask);
            h.trackTask(nwTaskId);
            h.runtime().awaitTaskStatus(nwTaskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(nwTaskId, "CDC", 60);

            HazelcastTargetPdkDataNode nwNode = Stage6CWriteSupport.findRunningTargetDataNode(h.runtime(), nwTaskId, TaskDtoBuilder.TARGET_NODE_ID);
            assertNotNull(nwNode);
            InvocationTargetException inv15008 = assertThrows(InvocationTargetException.class, () ->
                    writeRecordMethod.invoke(nwNode, List.of(okEv), false));
            assertTrue(inv15008.getCause() instanceof TapCodeException);
            assertEquals(TaskTargetProcessorExCode_15.WRITE_RECORD_PDK_NONSUPPORT,
                    ((TapCodeException) inv15008.getCause()).getCode());
            h.stopCleanly(nwTaskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-16 共享挖掘路径 handleTapdataShareLogEvent 同步执行非法日期置 null 与值逆转换")
    void shouldCleanIllegalDateAndAdvanceOffsetOnShareLogEvent() throws Exception {
        try (WriteEndpoint tgtEp = WriteEndpoint.create("s6c_073_16")) {
            String table = h.uniqueTable("share_ill");
            tgtEp.withDefaultTable(table);
            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_073_16").withDefaultTable(table);
            h.onClose(srcEp::close);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);
            String taskId = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-16", srcSpec.id, tgtSpec.id, List.of(table));
            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, idNameFieldsSimple()))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.findRunningTargetDataNode(h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID);
            assertNotNull(targetNode);
            DateTime badDt = Stage6CWriteSupport.illegalDateTime();
            TapUpdateRecordEvent rec = TapUpdateRecordEvent.create().table(table)
                    .before(Stage6CWriteSupport.row("id", 1, "name", "old", "bad_dt", new TapDateTimeValue(badDt)))
                    .after(Stage6CWriteSupport.row("id", 1, "name", "new", "bad_dt", new TapDateTimeValue(badDt)));
            rec.setContainsIllegalDate(true);

            TapdataShareLogEvent shareEv = new TapdataShareLogEvent();
            shareEv.setTapEvent(rec);
            shareEv.setStreamOffset(Map.of("seq", 99L));

            List<TapdataShareLogEvent> collector = new ArrayList<>();
            AtomicReference<TapdataEvent> offsetAcked = new AtomicReference<>();
            Method m = HazelcastTargetPdkBaseNode.class.getDeclaredMethod(
                    "handleTapdataShareLogEvent", List.class, TapdataEvent.class, Consumer.class);
            m.setAccessible(true);
            m.invoke(targetNode, collector, shareEv, (Consumer<TapdataEvent>) offsetAcked::set);

            assertNull(rec.getBefore().get("bad_dt"), "共享挖掘路径 before 非法日期必须置 null");
            assertNull(rec.getAfter().get("bad_dt"), "共享挖掘路径 after 非法日期必须置 null");
            assertEquals("new", rec.getAfter().get("name"));
            assertEquals(1, collector.size());
            assertNotNull(offsetAcked.get(), "携带 streamOffset 的 TapdataShareLogEvent 必须回调 consumer 推进位点");
            h.stopCleanly(taskId);
        }
    }

    private static void assertGroupByFlag(
            EngineFeatureHarness h,
            CleanupScope cleanup,
            boolean useTableNode,
            Boolean configuredFlag,
            boolean expected,
            String prefix) throws Exception {
        EngineFeatureHarness.DbPair pair = h.postgresToPostgres(prefix);
        String table = pair.table();
        String taskId = h.newObjectIdHex();
        cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
        cleanup.register(() -> h.stopIfRunning(taskId));
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
        pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

        TaskDto task = useTableNode
                ? TaskDtoBuilder.buildTableSyncTask(taskId, "s6c-073-07-" + prefix,
                        pair.sourceSpec().id, table, pair.targetSpec().id, table, ParentTaskDto.TYPE_CDC)
                : TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-07-" + prefix,
                        pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        if (!useTableNode) {
            ((DatabaseNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID))
                    .setWriteWithGroupByTableEnable(configuredFlag);
        }
        h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);
        HazelcastTargetPdkDataNode node = Stage6CWriteSupport.findRunningTargetDataNode(h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID);
        assertNotNull(node);
        assertEquals(expected, node.isWriteGroupByTableEnable(), prefix + " writeGroupByTableEnable 预期=" + expected);
        h.stopCleanly(taskId);
    }

    private static TaskFixture.ConnSpec clonePgSpecWithCreds(
            TaskFixture.ConnSpec base, String newId, String user, String pass) {
        Map<String, Object> cfg = new LinkedHashMap<>(base.config);
        cfg.put("user", user);
        cfg.put("password", pass);
        return new TaskFixture.ConnSpec()
                .id(newId)
                .name("pg-limited-" + newId)
                .connectionType("source_target")
                .databaseType(base.databaseType)
                .pdkHash(base.pdkHash)
                .pdkType(base.pdkType)
                .config(cfg);
    }

    private static Field pkIdField() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        return id;
    }

    private static List<Field> childFields() {
        Field id = pkIdField();
        Field pid = TaskFixture.field("pid", "integer", "{\"type\":8}", false, 2);
        Field name = TaskFixture.field("name", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 3);
        return Arrays.asList(id, pid, name);
    }

    private static List<Field> idNameFieldsSimple() {
        Field id = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2);
        return List.of(id, name);
    }

    private static void invokeProcessEvents(HazelcastTargetPdkDataNode node, List<TapEvent> events) throws Exception {
        Method m = HazelcastTargetPdkDataNode.class.getDeclaredMethod("processEvents", List.class, Boolean.class);
        m.setAccessible(true);
        try {
            m.invoke(node, events, Boolean.FALSE);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof Exception ex) {
                throw ex;
            }
            if (e.getCause() instanceof Error err) {
                throw err;
            }
            throw e;
        }
    }

    private static String collectThrowableChain(Throwable t) {
        StringBuilder sb = new StringBuilder();
        Throwable cur = t;
        int depth = 0;
        while (cur != null && depth++ < 10) {
            sb.append(cur.getClass().getSimpleName()).append(": ").append(cur.getMessage()).append(" | ");
            cur = cur.getCause();
        }
        return sb.toString();
    }
}
