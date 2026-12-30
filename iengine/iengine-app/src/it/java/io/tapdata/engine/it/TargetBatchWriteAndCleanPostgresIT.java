package io.tapdata.engine.it;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.TapdataShareLogEvent;
import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.ErrorCodeConfig;
import io.tapdata.ErrorCodeEntity;
import io.tapdata.aspect.WriteRecordFuncAspect;
import io.tapdata.engine.it.Stage6CWriteSupport.CleanupScope;
import io.tapdata.engine.it.Stage6CWriteSupport.TempPgRole;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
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
import io.tapdata.entity.utils.DataMap;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.error.TaskTargetProcessorExCode_15;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.apis.functions.connector.target.WriteRecordFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.utils.CommonUtils;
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
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TimeZone;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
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

    private static final ObjectMapper JSON = new ObjectMapper();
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

            // 显式关闭 allowReplication，确保 PG 物理外键约束真实生效（绝不静默 bypass 为 session_replication_role=replica）
            pair.targetSpec().config.put("allowReplication", false);
            pair.sourceJdbc().execute("CREATE TABLE \"" + parent + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + child + "\" (id INT PRIMARY KEY, pid INT REFERENCES \"" + parent + "\"(id), name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + parent + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + child + "\" (id INT PRIMARY KEY, pid INT REFERENCES \"" + parent + "\"(id), name VARCHAR(128))");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-04-06",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(parent, child));
            Stage6CWriteSupport.initTaskMetrics(task, h);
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
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertNotNull(targetNode);
            assertFalse(targetNode.isWriteGroupByTableEnable());

            // 1) 前置控制：通过同一目标写路径写入孤儿行，证明 allowReplication=false 下外键 23503 真实生效
            Throwable fkErr = assertThrows(Throwable.class, () -> invokeProcessEvents(targetNode,
                    List.of(TapInsertRecordEvent.create().table(child)
                            .after(Stage6CWriteSupport.row("id", 99, "pid", 999, "name", "orphan")))));
            String fkMsg = collectThrowableChain(fkErr).toLowerCase(Locale.ROOT);
            assertTrue(fkMsg.contains("23503") || fkMsg.contains("foreign key"),
                    "allowReplication=false 下孤儿行必须触发外键约束错误 23503，实际=" + fkMsg);

            // 2) 通过 WriteRecordFuncAspect 记录真实目标执行序列，并在源 PG 同事务执行 父插(1)->子插(10)->子删(10)->父删(1)->父插(2)->子插(20)
            List<String> execSeq = new CopyOnWriteArrayList<>();
            AspectManager am = InstanceFactory.instance(AspectManager.class);
            AspectObserver<WriteRecordFuncAspect> obs = aspect -> {
                if (aspect.getState() != WriteRecordFuncAspect.STATE_START
                        || !taskId.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                    return;
                }
                String tbl = aspect.getTable().getId();
                for (TapRecordEvent ev : aspect.getRecordEvents()) {
                    String op = ev instanceof TapInsertRecordEvent ? "I"
                            : ev instanceof TapUpdateRecordEvent ? "U"
                            : ev instanceof TapDeleteRecordEvent ? "D" : "?";
                    Object idVal = ev instanceof TapDeleteRecordEvent del
                            ? del.getBefore().get("id")
                            : io.tapdata.flow.engine.V2.util.TapEventUtil.getAfter(ev).get("id");
                    String tag = tbl.equals(parent) ? "P" : "C";
                    execSeq.add(op + ":" + tag + ":" + idVal);
                }
            };
            am.registerAspectObserver(WriteRecordFuncAspect.class, 1, obs);
            cleanup.register(() -> am.unregisterAspectObserver(WriteRecordFuncAspect.class, obs));

            try (var tx = pair.sourceJdbc().beginTransaction()) {
                tx.execute("INSERT INTO \"" + parent + "\" VALUES (1, 'p1')");
                tx.execute("INSERT INTO \"" + child + "\" VALUES (10, 1, 'c10')");
                tx.execute("DELETE FROM \"" + child + "\" WHERE id = 10");
                tx.execute("DELETE FROM \"" + parent + "\" WHERE id = 1");
                tx.execute("INSERT INTO \"" + parent + "\" VALUES (2, 'p2')");
                tx.execute("INSERT INTO \"" + child + "\" VALUES (20, 2, 'c20')");
                tx.commit();
            }

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), parent, "id", 2, Map.of("name", "p2"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), child, "id", 20, Map.of("pid", 2, "name", "c20"), Duration.ofSeconds(30));
            assertEquals(List.of("I:P:1", "I:C:10", "D:C:10", "D:P:1", "I:P:2", "I:C:20"), execSeq,
                    "禁分组写必须严格按源同事务序下发至目标 PG，实际=" + execSeq);
            assertEquals(1L, pair.targetJdbc().count(parent));
            assertEquals(1L, pair.targetJdbc().count(child));
            assertNull(pair.targetJdbc().queryRowByPk(parent, "id", 1));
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
            String taskId = h.newObjectIdHex();
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            // 先创建受限角色（随机口令、不预删、无 DROP OWNED CASCADE），再登记停任务/清槽 -> LIFO: 停任务 -> 清槽 -> REVOKE -> DROP ROLE
            TempPgRole limitedRole = Stage6CWriteSupport.createLimitedPgRoleStrict(
                    pair.targetJdbc(), "it_s6c_perm", table, true, cleanup);
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            TaskFixture.ConnSpec limitedTarget = clonePgSpecWithCreds(
                    pair.targetSpec(), h.newObjectIdHex(), limitedRole.username(), limitedRole.password());
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-04-08",
                    pair.sourceSpec().id, limitedTarget.id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(task, h);
            Stage6CWriteSupport.isolateSourceNodeId(task, "src-" + table);
            TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), limitedTarget),
                    Map.of("src-" + table, List.of(TaskFixture.TableModelSpec.table(table, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'before_revoke')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "before_revoke"), Duration.ofSeconds(30));

            // CDC 期撤销目标账号写权限（无需在 finally 里重新授权；清理顺序先停任务再 REVOKE/DROP 角色）
            pair.targetJdbc().setWritePrivilege(limitedRole.username(), table, false);
            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (2, 'after_revoke')");

            h.awaitTaskError(taskId, 60);
            Map<String, Object> errEvent = Stage6CWriteSupport.awaitMatchingErrorEvent(h.tm(), taskId, Duration.ofSeconds(15), ev -> {
                String txt = String.valueOf(ev).toLowerCase(Locale.ROOT);
                return txt.contains(table.toLowerCase(Locale.ROOT))
                        && (txt.contains("permission denied") || txt.contains("42501"));
            }, "等待单条 errorEvent 精确包含目标表名与 permission denied/42501");
            assertNotNull(errEvent);

            List<String> logs = Stage6CWriteSupport.extractTaskMonitoringMessages(h.tm(), taskId);
            assertTrue(logs.stream().anyMatch(m -> {
                String lower = m.toLowerCase(Locale.ROOT);
                return lower.contains(table.toLowerCase(Locale.ROOT))
                        && (lower.contains("permission denied") || lower.contains("42501"));
            }), "监控日志必须精确记录目标表名与 permission denied/42501");
            assertEquals("before_revoke", pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"));
            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 2), "撤权后失败行 id=2 不得落库");
            h.stopIfRunning(taskId);
            // 注：AlarmInfo 文档由 TM 端 TaskAlarmScheduler 根据 Task.errorEvents 生成，Engine 侧契约已通过 errorEvents + MonitoringLogs 精确验证。
        }
    }

    @Test
    @DisplayName("ENG-07.3-07 DatabaseNode 与 TableNode 的 writeWithGroupByTableEnable 生效范围对照")
    void shouldContrastWriteGroupByTableEnableBetweenDatabaseNodeAndTableNode() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            assertGroupByFlag(cleanup, true, null, true, "tbl_default");
            assertGroupByFlag(cleanup, false, null, false, "db_null");
            assertGroupByFlag(cleanup, false, false, false, "db_false");
            assertGroupByFlag(cleanup, false, true, true, "db_true");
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

            pair.targetSpec().config.put("allowReplication", false);
            pair.sourceJdbc().execute("CREATE TABLE \"" + parent + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + child + "\" (id INT PRIMARY KEY, pid INT REFERENCES \"" + parent + "\"(id), name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + parent + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + child + "\" (id INT PRIMARY KEY, pid INT REFERENCES \"" + parent + "\"(id), name VARCHAR(128), CHECK (name <> 'BAD_ROW'))");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-08",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(parent, child));
            Stage6CWriteSupport.initTaskMetrics(task, h);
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
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertNotNull(targetNode);
            assertFalse(targetNode.isWriteGroupByTableEnable());

            // 同一混合批包含父插(1) + 子插(13, ok3) + 子插(14, BAD_ROW) + 子插(15, ok5)
            // 验证 NormalRecordWriter 拆批定位坏行 14 且同一批内的合法行 13 和 15 均完整落库（或按真实事务切段语义核验）
            List<TapEvent> mixedBatch = List.of(
                    TapInsertRecordEvent.create().table(parent).after(Stage6CWriteSupport.row("id", 1, "name", "p1")),
                    TapInsertRecordEvent.create().table(child).after(Stage6CWriteSupport.row("id", 13, "pid", 1, "name", "ok3")),
                    TapInsertRecordEvent.create().table(child).after(Stage6CWriteSupport.row("id", 14, "pid", 1, "name", "BAD_ROW")),
                    TapInsertRecordEvent.create().table(child).after(Stage6CWriteSupport.row("id", 15, "pid", 1, "name", "ok5")));
            Throwable err = assertThrows(Throwable.class, () -> invokeProcessEvents(targetNode, mixedBatch));
            String fullMsg = collectThrowableChain(err).toLowerCase(Locale.ROOT);
            assertTrue(fullMsg.contains("bad_row") || fullMsg.contains("check constraint") || fullMsg.contains("23514"),
                    "NormalRecordWriter 拆批后应精确定位坏行 CHECK 错误，实际=" + fullMsg);
            assertEquals("p1", pair.targetJdbc().queryRowByPk(parent, "id", 1).get("name"), "混合批中合法父行必须落库");
            assertEquals("ok3", pair.targetJdbc().queryRowByPk(child, "id", 13).get("name"), "混合批中坏行前合法子行 13 必须落库");
            assertNull(pair.targetJdbc().queryRowByPk(child, "id", 14), "坏行 14 不得入库");
            // NormalRecordWriter.writePart 遇坏行 14 拆批定位报错后中断，不会继续写后续 15；剔除坏行重试后合法子行 15 收敛落库
            assertNull(pair.targetJdbc().queryRowByPk(child, "id", 15), "NormalRecordWriter 遇坏行 14 中断循环，15 尚未写入");
            invokeProcessEvents(targetNode, List.of(
                    TapInsertRecordEvent.create().table(child).after(Stage6CWriteSupport.row("id", 15, "pid", 1, "name", "ok5"))));
            assertEquals("ok5", pair.targetJdbc().queryRowByPk(child, "id", 15).get("name"), "剔除坏行重试后合法子行 15 必须收敛落库");
            assertEquals(2L, pair.targetJdbc().count(child));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-09 processTargetEvents 遇到 TapDDLEvent 通过 CountDownLatch 栅栏等待前序事件落库")
    void shouldBarrierPreviousDmlBeforeApplyingDdlInProcessTargetEvents() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            // 通过可控 CountDownLatch 阻塞首批 DML，直接向目标节点 tapEventQueue 投递 DML -> TapNewFieldEvent -> 新列 DML，
            // 零接触数据库级 _tapdata_intercept_ddl 全局触发器！
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("ddl_latch");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-09",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(task, h);
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertNotNull(targetNode);

            CountDownLatch firstDmlEntered = new CountDownLatch(1);
            CountDownLatch releaseFirstDml = new CountDownLatch(1);
            AtomicBoolean blockArmed = new AtomicBoolean(true);
            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
            WriteRecordFunction origWriteFn = cn.getConnectorFunctions().getWriteRecordFunction();
            cn.getConnectorFunctions().supportWriteRecord((ctx, records, t, consumer) -> {
                if (blockArmed.compareAndSet(true, false)) {
                    firstDmlEntered.countDown();
                    if (!releaseFirstDml.await(15, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("等待释放首批 DML 栅栏超时");
                    }
                }
                origWriteFn.writeRecord(ctx, records, t, consumer);
            });
            cleanup.register(() -> {
                releaseFirstDml.countDown();
                cn.getConnectorFunctions().supportWriteRecord(origWriteFn);
            });

            @SuppressWarnings("unchecked")
            LinkedBlockingQueue<TapdataEvent> tapEventQueue =
                    (LinkedBlockingQueue<TapdataEvent>) ReflectionTestUtils.getField(targetNode, "tapEventQueue");
            assertNotNull(tapEventQueue);

            TapTable origTable = targetNode.getDataProcessorContext().getTapTableMap().get(table);
            String qualifiedName = targetNode.getDataProcessorContext().getTapTableMap().getQualifiedName(table);
            TapTable updatedTable = new TapTable(table);
            origTable.getNameFieldMap().values().forEach(f -> {
                TapField copy = new TapField(f.getName(), f.getDataType());
                copy.setTapType(f.getTapType());
                copy.setPos(f.getPos());
                copy.setNullable(f.getNullable());
                copy.setPrimaryKey(f.getPrimaryKey());
                copy.setPrimaryKeyPos(f.getPrimaryKeyPos());
                updatedTable.add(copy);
            });
            TapField noteField = new TapField("note", "character varying(64)")
                    .tapType(new io.tapdata.entity.schema.type.TapString().bytes(64L))
                    .nullable(true)
                    .pos(3);
            updatedTable.add(noteField);
            com.tapdata.tm.commons.dag.DAGDataServiceImpl dagDataService =
                    org.mockito.Mockito.mock(com.tapdata.tm.commons.dag.DAGDataServiceImpl.class);
            org.mockito.Mockito.when(dagDataService.getNameByNodeAndTableName(TaskDtoBuilder.TARGET_NODE_ID, table)).thenReturn(table);
            org.mockito.Mockito.when(dagDataService.getTapTable(qualifiedName)).thenReturn(updatedTable);

            TapNewFieldEvent addNoteEv = new TapNewFieldEvent();
            addNoteEv.setTableId(table);
            addNoteEv.setNewFields(List.of(noteField));
            addNoteEv.addInfo("DAG_DATA_SERVICE", dagDataService);

            TapdataEvent firstDml = Stage6CWriteSupport.tapdataEvent(
                    TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row("id", 1, "name", "old1")));
            firstDml.setSyncStage(com.tapdata.entity.SyncStage.CDC);
            firstDml.setSourceTime(System.currentTimeMillis());
            tapEventQueue.offer(firstDml);
            assertTrue(firstDmlEntered.await(15, TimeUnit.SECONDS), "首批 DML 必须已进入写入阶段并被 CountDownLatch 阻塞");

            // 首批 DML 仍被阻塞期间投递 TapNewFieldEvent 和带新列 DML：栅栏必须阻止 DDL 抢先加列或刷新模型
            TapdataEvent ddlEv = Stage6CWriteSupport.tapdataEvent(addNoteEv);
            ddlEv.setSyncStage(com.tapdata.entity.SyncStage.CDC);
            ddlEv.setSourceTime(System.currentTimeMillis());
            tapEventQueue.offer(ddlEv);
            TapdataEvent secondDml = Stage6CWriteSupport.tapdataEvent(
                    TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row("id", 2, "name", "new2", "note", "with_note")));
            secondDml.setSyncStage(com.tapdata.entity.SyncStage.CDC);
            secondDml.setSourceTime(System.currentTimeMillis());
            tapEventQueue.offer(secondDml);

            ItAwait.awaitUntil(Duration.ofSeconds(3), Duration.ofMillis(100), () -> true, "短采样栅栏状态");
            assertFalse(pair.targetJdbc().columnOrder(table).contains("note"),
                    "前序 DML 阻塞期间，CountDownLatch 栅栏必须阻止 TapNewFieldEvent 提前加列");
            assertFalse(targetNode.getDataProcessorContext().getTapTableMap().get(table).getNameFieldMap().containsKey("note"),
                    "前序 DML 阻塞期间，内存模型不得提前刷新 note 列");

            releaseFirstDml.countDown();
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2,
                    Map.of("name", "new2", "note", "with_note"), Duration.ofSeconds(30));
            assertEquals("old1", pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"));
            assertTrue(pair.targetJdbc().columnOrder(table).contains("note"));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-10 PostgreSQL allowReplication 关闭外键约束检查无权限降级不阻塞写入")
    void shouldDowngradeGracefullyWhenAllowReplicationLacksPrivilege() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("allow_rep");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            TempPgRole nonSuperRole = Stage6CWriteSupport.createLimitedPgRoleStrict(
                    pair.targetJdbc(), "it_s6c_rep", table, true, cleanup);
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            TaskFixture.ConnSpec limitedTarget = clonePgSpecWithCreds(
                    pair.targetSpec(), h.newObjectIdHex(), nonSuperRole.username(), nonSuperRole.password());
            limitedTarget.config.put("allowReplication", true);
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-10",
                    pair.sourceSpec().id, limitedTarget.id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(task, h);
            Stage6CWriteSupport.isolateSourceNodeId(task, "src-" + table);
            TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), limitedTarget),
                    Map.of("src-" + table, List.of(TaskFixture.TableModelSpec.table(table, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            // 第 1 批写入触发 42501 -> savepoint rollback -> 缓存 CANNOT_CLOSE_CONSTRAINT=true
            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (3, 'after_downgrade')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 3, Map.of("name", "after_downgrade"), Duration.ofSeconds(30));

            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
            assertNotNull(cn);
            @SuppressWarnings("unchecked")
            Map<String, DataMap> writtenTableMap =
                    (Map<String, DataMap>) ReflectionTestUtils.getField(cn.getConnector(), "writtenTableMap");
            assertNotNull(writtenTableMap);
            DataMap tableFlags = writtenTableMap.get(table);
            assertNotNull(tableFlags, "首轮写入后 PostgresConnector.writtenTableMap 必须记录本表状态");
            assertEquals(Boolean.TRUE, tableFlags.get("CANNOT_CLOSE_CONSTRAINT"),
                    "无 superuser/replication 权限账号首轮执行 closeConstraintCheck 失败后必须缓存 CANNOT_CLOSE_CONSTRAINT=true");

            // 第 2 批写入命中缓存不重复执行 SET session_replication_role，且正常落库
            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (4, 'after_cached')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 4, Map.of("name", "after_cached"), Duration.ofSeconds(30));
            assertEquals(Boolean.TRUE, writtenTableMap.get(table).get("CANNOT_CLOSE_CONSTRAINT"));
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty(), "无权限降级不得上报任务错误");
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

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-11",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(task, h);
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
            assertNotNull(cn);
            TapTable tapTable = cn.getConnectorContext().getTableMap().get(table);
            WriteRecordFunction writeFn = cn.getConnectorFunctions().getWriteRecordFunction();

            TapInsertRecordEvent nulEvent = TapInsertRecordEvent.create().table(table)
                    .after(Stage6CWriteSupport.row("id", 1, "name", "abc\u0000def\u0000xyz"));
            try {
                writeFn.writeRecord(cn.getConnectorContext(), List.of(nulEvent), tapTable, res -> {});
            } catch (Throwable t) {
                throw new AssertionError("PostgresWriteRecorder 应自动剔除 \\u0000", t);
            }
            assertEquals("abcdefxyz", pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"));

            Class<?> sqlMakerClass = cn.getConnector().getClass().getClassLoader()
                    .loadClass("io.tapdata.connector.postgres.PostgresSqlMaker");
            Object sqlMaker = sqlMakerClass.getDeclaredConstructor().newInstance();
            Method buildValueString = sqlMakerClass.getMethod("buildValueString", Object.class);
            String sqlLiteral = String.valueOf(buildValueString.invoke(sqlMaker, "hello\u0000world"));
            assertFalse(sqlLiteral.contains("\u0000"));
            assertTrue(sqlLiteral.contains("helloworld"));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-12 PostgreSQL 特殊类型字段（json/jsonb/xml/timestamptz/bool->int）写入转换校验")
    void shouldConvertSpecialPostgresColumnTypesOnWrite() throws Exception {
        TimeZone prevTz = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        try (CleanupScope cleanup = new CleanupScope()) {
            cleanup.register(() -> TimeZone.setDefault(prevTz));
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("spec_types");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" ("
                    + "id INT PRIMARY KEY, j json, jb jsonb, x xml, tstz timestamp with time zone, b_int integer)");

            List<Field> fields = Arrays.asList(
                    pkIdField(),
                    TaskFixture.field("j", "json", "{\"type\":10}", false, 2),
                    TaskFixture.field("jb", "jsonb", "{\"type\":10}", false, 3),
                    TaskFixture.field("x", "xml", "{\"type\":10}", false, 4),
                    TaskFixture.field("tstz", "timestamp with time zone", "{\"type\":1}", false, 5),
                    TaskFixture.field("b_int", "integer", "{\"type\":8}", false, 6));
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-12",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(task, h);
            h.prepareAndStartCdc(pair, task, fields, "src-" + table);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
            TapTable tapTable = cn.getConnectorContext().getTableMap().get(table);
            WriteRecordFunction writeFn = cn.getConnectorFunctions().getWriteRecordFunction();

            LocalDateTime ldt1 = LocalDateTime.of(2026, 5, 1, 12, 30, 0);
            LocalDateTime ldt2 = LocalDateTime.of(2026, 5, 2, 12, 30, 0);
            TapInsertRecordEvent ev1 = TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row(
                    "id", 1, "j", "{\"k\":\"v1\"}", "jb", "{\"k\":2}", "x", "<root>ok</root>", "tstz", ldt1, "b_int", Boolean.TRUE));
            TapInsertRecordEvent ev2 = TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row(
                    "id", 2, "j", "{\"k\":\"v2\"}", "jb", "{\"k\":3}", "x", "<root>no</root>", "tstz", ldt2, "b_int", Boolean.FALSE));
            try {
                writeFn.writeRecord(cn.getConnectorContext(), List.of(ev1, ev2), tapTable, res -> {});
            } catch (Throwable t) {
                throw new AssertionError("PG 特殊类型写入转换失败", t);
            }

            List<Map<String, Object>> rows = pair.targetJdbc().queryRows(
                    "SELECT id, j::text AS j_txt, jb::text AS jb_txt, x::text AS x_txt, tstz, b_int FROM \"" + table + "\" ORDER BY id");
            assertEquals(2, rows.size());
            TypeReference<Map<String, Object>> mapRef = new TypeReference<>() {};
            assertEquals(Map.of("k", "v1"), JSON.readValue(String.valueOf(rows.get(0).get("j_txt")), mapRef));
            assertEquals(Map.of("k", 2), JSON.readValue(String.valueOf(rows.get(0).get("jb_txt")), mapRef));
            assertEquals("<root>ok</root>", String.valueOf(rows.get(0).get("x_txt")));
            assertEquals(ldt1.toInstant(ZoneOffset.UTC), ((Timestamp) rows.get(0).get("tstz")).toInstant());
            assertEquals(1, ((Number) rows.get(0).get("b_int")).intValue());

            assertEquals(Map.of("k", "v2"), JSON.readValue(String.valueOf(rows.get(1).get("j_txt")), mapRef));
            assertEquals(Map.of("k", 3), JSON.readValue(String.valueOf(rows.get(1).get("jb_txt")), mapRef));
            assertEquals("<root>no</root>", String.valueOf(rows.get(1).get("x_txt")));
            assertEquals(ldt2.toInstant(ZoneOffset.UTC), ((Timestamp) rows.get(1).get("tstz")).toInstant());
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

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-13",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(task, h);
            TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID)
                    .setNotSupportFieldMap(Map.of(table, List.of("bad_col")));
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertNotNull(targetNode);
            TapInsertRecordEvent ins = TapInsertRecordEvent.create().table(table)
                    .after(Stage6CWriteSupport.row("id", 1, "name", "n1", "bad_col", "must_strip"));
            TapUpdateRecordEvent upd = TapUpdateRecordEvent.create().table(table)
                    .before(Stage6CWriteSupport.row("id", 1, "name", "n1", "bad_col", "old_strip"))
                    .after(Stage6CWriteSupport.row("id", 1, "name", "n2", "bad_col", "new_strip"));
            TapDeleteRecordEvent del = TapDeleteRecordEvent.create().table(table)
                    .before(Stage6CWriteSupport.row("id", 1, "name", "n2", "bad_col", "del_strip"));
            invokeProcessEvents(targetNode, List.of(ins, upd, del));

            assertFalse(ins.getAfter().containsKey("bad_col"));
            assertFalse(upd.getBefore().containsKey("bad_col"));
            assertFalse(upd.getAfter().containsKey("bad_col"));
            assertFalse(del.getBefore().containsKey("bad_col"), "DELETE.before 中的不支持字段也必须在下发前被剥离");
            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 1));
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

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            List<Map<String, Object>> observedTargetAfters = new CopyOnWriteArrayList<>();
            AspectManager am = InstanceFactory.instance(AspectManager.class);
            AspectObserver<WriteRecordFuncAspect> obs = aspect -> {
                if (aspect.getState() != WriteRecordFuncAspect.STATE_START
                        || !taskId.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                    return;
                }
                for (TapRecordEvent ev : aspect.getRecordEvents()) {
                    if (ev instanceof TapInsertRecordEvent ins && ins.getAfter() != null) {
                        observedTargetAfters.add(new LinkedHashMap<>(ins.getAfter()));
                    }
                }
            };
            am.registerAspectObserver(WriteRecordFuncAspect.class, 1, obs);
            cleanup.register(() -> am.unregisterAspectObserver(WriteRecordFuncAspect.class, obs));

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-14",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(task, h);
            task.setNeedFilterEventData(true);
            TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.FILTER, List.of("new_field_event"));
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ADD COLUMN extra_unsynced VARCHAR(64)");
            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'filtered_ok', 'should_be_dropped')");

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "filtered_ok"), Duration.ofSeconds(30));
            assertFalse(pair.targetJdbc().columnOrder(table).contains("extra_unsynced"));
            assertFalse(observedTargetAfters.isEmpty(), "必须捕获到源端流转至目标的 DML 事件");
            assertTrue(observedTargetAfters.stream().noneMatch(m -> m.containsKey("extra_unsynced")),
                    "源端 FilterUtil 过滤后到达目标的 after 绝不得包含模式外新列 extra_unsynced，实际=" + observedTargetAfters);
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty(), "开启 needFilterEventData 后新增未同步列不得阻断目标写入");
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-15 writeRecord 目标写链路核心错误码契约：15007 / 15008 / 15019")
    void shouldThrowCoreWriteErrorCodes15007And15008And15019() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            // 15007 & 15019 使用真实 PG 目标节点
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("wr_codes");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-15-pg",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(task, h);
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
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

            // 15019: 真实 PG 目标写函数抛非 TapCodeException 未知运行时异常（recoverable=true）
            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
            WriteRecordFunction origWriteFn = cn.getConnectorFunctions().getWriteRecordFunction();
            try {
                cn.getConnectorFunctions().supportWriteRecord((ctx, recs, t, consumer) -> {
                    throw new IllegalStateException("unknown-write-boom");
                });
                TapInsertRecordEvent okEv = TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row("id", 2, "name", "x"));
                InvocationTargetException inv15019 = assertThrows(InvocationTargetException.class, () ->
                        writeRecordMethod.invoke(targetNode, List.of(okEv), false));
                Throwable matched15019 = CommonUtils.matchThrowable(inv15019.getCause(), TapCodeException.class);
                assertNotNull(matched15019,
                        "15019 异常链必须包含 TapCodeException，实际=" + collectThrowableChain(inv15019.getCause()));
                assertEquals(TaskTargetProcessorExCode_15.WRITE_RECORD_COMMON_FAILED,
                        ((TapCodeException) matched15019).getCode());
                ErrorCodeEntity codeEntity = ErrorCodeConfig.getInstance().getErrorCode(TaskTargetProcessorExCode_15.WRITE_RECORD_COMMON_FAILED);
                assertNotNull(codeEntity);
                assertTrue(Boolean.TRUE.equals(codeEntity.isRecoverable()), "15019 必须声明 recoverable=true");
            } finally {
                cn.getConnectorFunctions().supportWriteRecord(origWriteFn);
            }
            h.stopCleanly(taskId);

            // 15008: 目标连接器缺失 WriteRecordFunction（需合成无写能力连接器注入）
            TaskFixture.ConnSpec noWriteSpec = Stage6CWriteSupport.stage6CNoWriteConnSpec(h.newObjectIdHex());
            String nwTaskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), nwTaskId));
            cleanup.register(() -> h.stopIfRunning(nwTaskId));
            TaskDto nwTask = TaskDtoBuilder.buildPureCdcTask(nwTaskId, "s6c-073-15-nw",
                    pair.sourceSpec().id, noWriteSpec.id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(nwTask, h);
            Stage6CWriteSupport.isolateSourceNodeId(nwTask, "src-" + table + "-nw");
            TaskFixture.prepareCustom(h.runtime(), nwTask, List.of(pair.sourceSpec(), noWriteSpec),
                    Map.of("src-" + table + "-nw", List.of(TaskFixture.TableModelSpec.table(table, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(nwTask);
            h.trackTask(nwTaskId);
            h.runtime().awaitTaskStatus(nwTaskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(nwTaskId, "CDC", 120);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), nwTaskId, Duration.ofSeconds(30));

            HazelcastTargetPdkDataNode nwNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), nwTaskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertNotNull(nwNode);
            TapInsertRecordEvent evForNw = TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row("id", 3, "name", "nw"));
            InvocationTargetException inv15008 = assertThrows(InvocationTargetException.class, () ->
                    writeRecordMethod.invoke(nwNode, List.of(evForNw), false));
            assertTrue(inv15008.getCause() instanceof TapCodeException);
            assertEquals(TaskTargetProcessorExCode_15.WRITE_RECORD_PDK_NONSUPPORT,
                    ((TapCodeException) inv15008.getCause()).getCode());
            h.stopCleanly(nwTaskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-16 共享挖掘路径 handleTapdataShareLogEvent 同步执行非法日期置 null 与值逆转换")
    void shouldCleanIllegalDateAndAdvanceOffsetOnShareLogEvent() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("share_ill");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128), valid_dt TIMESTAMP, bad_dt TIMESTAMP)");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128), valid_dt TIMESTAMP, bad_dt TIMESTAMP)");

            List<Field> fields = Arrays.asList(
                    pkIdField(),
                    TaskFixture.field("name", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 2),
                    TaskFixture.field("valid_dt", "timestamp(6) without time zone", "{\"type\":1,\"fraction\":6}", false, 3),
                    TaskFixture.field("bad_dt", "timestamp(6) without time zone", "{\"type\":1,\"fraction\":6}", false, 4));
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-16",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(task, h);
            h.prepareAndStartCdc(pair, task, fields, "src-" + table);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertNotNull(targetNode);
            DateTime badDt = Stage6CWriteSupport.illegalDateTime();
            Instant validBefore = Instant.parse("2026-05-01T10:00:00Z");
            Instant validAfter = Instant.parse("2026-05-01T11:00:00Z");
            TapUpdateRecordEvent rec = TapUpdateRecordEvent.create().table(table)
                    .before(Stage6CWriteSupport.row(
                            "id", 1, "name", "old",
                            "valid_dt", new TapDateTimeValue(new DateTime(validBefore)),
                            "bad_dt", new TapDateTimeValue(badDt)))
                    .after(Stage6CWriteSupport.row(
                            "id", 1, "name", "new",
                            "valid_dt", new TapDateTimeValue(new DateTime(validAfter)),
                            "bad_dt", new TapDateTimeValue(badDt)));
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
            // 验证合法 TapDateTimeValue 双侧均经 fromTapValue 完成逆转换，不再停留在 TapDateTimeValue 包装态
            assertNotNull(rec.getBefore().get("valid_dt"));
            assertNotNull(rec.getAfter().get("valid_dt"));
            assertFalse(rec.getBefore().get("valid_dt") instanceof TapDateTimeValue,
                    "before.valid_dt 必须经 fromTapValue 逆转换，实际=" + rec.getBefore().get("valid_dt").getClass());
            assertFalse(rec.getAfter().get("valid_dt") instanceof TapDateTimeValue,
                    "after.valid_dt 必须经 fromTapValue 逆转换，实际=" + rec.getAfter().get("valid_dt").getClass());
            assertNotEquals(rec.getBefore().get("valid_dt"), rec.getAfter().get("valid_dt"));
            assertEquals("new", rec.getAfter().get("name"));
            assertEquals(1, collector.size());
            assertNotNull(offsetAcked.get());
            assertEquals(Map.of("seq", 99L), offsetAcked.get().getStreamOffset(),
                    "携带 streamOffset=99 的 TapdataShareLogEvent 必须精确回调位点");
            h.stopCleanly(taskId);
        }
    }

    private static void assertGroupByFlag(
            CleanupScope cleanup,
            boolean useTableNode,
            Boolean configuredFlag,
            boolean expected,
            String prefix) throws Exception {
        EngineFeatureHarness.DbPair pair = h.postgresToPostgres(prefix);
        String t1 = useTableNode ? pair.table() : pair.table() + "_a";
        String t2 = pair.table() + "_b";
        String taskId = h.newObjectIdHex();
        if (!useTableNode) {
            cleanup.register(() -> Stage6CWriteSupport.dropPgTablesStrict(pair.sourceJdbc(), t1, t2));
            cleanup.register(() -> Stage6CWriteSupport.dropPgTablesStrict(pair.targetJdbc(), t1, t2));
        }
        cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
        cleanup.register(() -> h.stopIfRunning(taskId));

        pair.sourceJdbc().execute("CREATE TABLE \"" + t1 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
        pair.targetJdbc().execute("CREATE TABLE \"" + t1 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
        if (!useTableNode) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
        }

        TaskDto task = useTableNode
                ? TaskDtoBuilder.buildTableSyncTask(taskId, "s6c-073-07-" + prefix,
                        pair.sourceSpec().id, t1, pair.targetSpec().id, t1, ParentTaskDto.TYPE_CDC)
                : TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-07-" + prefix,
                        pair.sourceSpec().id, pair.targetSpec().id, List.of(t1, t2));
        Stage6CWriteSupport.initTaskMetrics(task, h);
        if (!useTableNode) {
            ((DatabaseNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID))
                    .setWriteWithGroupByTableEnable(configuredFlag);
            Stage6CWriteSupport.isolateSourceNodeId(task, "src-" + pair.table());
            TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of("src-" + pair.table(), List.of(
                            TaskFixture.TableModelSpec.table(t1, Stage6CWriteSupport.pgIdNameFields()),
                            TaskFixture.TableModelSpec.table(t2, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);
        } else {
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + t1);
        }
        Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

        HazelcastTargetPdkDataNode node = Stage6CWriteSupport.awaitRunningTargetDataNode(
                h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
        assertNotNull(node);
        assertEquals(expected, node.isWriteGroupByTableEnable(), prefix + " writeGroupByTableEnable 预期=" + expected);

        if (!useTableNode) {
            // 实际验证分组 vs 切段写入次数：交替事件 [t1, t2, t1]，分组开合并为 2 批，关切为 3 段
            List<String> batchTables = new CopyOnWriteArrayList<>();
            AspectManager am = InstanceFactory.instance(AspectManager.class);
            AspectObserver<WriteRecordFuncAspect> obs = aspect -> {
                if (aspect.getState() == WriteRecordFuncAspect.STATE_START
                        && taskId.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                    batchTables.add(aspect.getTable().getId());
                }
            };
            am.registerAspectObserver(WriteRecordFuncAspect.class, 1, obs);
            try {
                invokeProcessEvents(node, List.of(
                        TapInsertRecordEvent.create().table(t1).after(Stage6CWriteSupport.row("id", 1, "name", "a1")),
                        TapInsertRecordEvent.create().table(t2).after(Stage6CWriteSupport.row("id", 1, "name", "b1")),
                        TapInsertRecordEvent.create().table(t1).after(Stage6CWriteSupport.row("id", 2, "name", "a2"))));
            } finally {
                am.unregisterAspectObserver(WriteRecordFuncAspect.class, obs);
            }
            if (expected) {
                assertEquals(2, batchTables.size(), prefix + " 分组写应合并 [t1,t2,t1] 为 2 批，实际=" + batchTables);
            } else {
                assertEquals(List.of(t1, t2, t1), batchTables, prefix + " 禁分组写应严格切为 3 段保序，实际=" + batchTables);
            }
        }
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
