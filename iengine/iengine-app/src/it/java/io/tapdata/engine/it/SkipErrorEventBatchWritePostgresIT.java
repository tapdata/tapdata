package io.tapdata.engine.it;

import com.tapdata.entity.SyncStage;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.PDKExCode_10;
import io.tapdata.aspect.SkipErrorDataAspect;
import io.tapdata.aspect.TaskStartAspect;
import io.tapdata.aspect.TaskStopAspect;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.error.TaskTargetProcessorExCode_15;
import io.tapdata.exception.TapCodeException;
import io.tapdata.exception.TapPdkWriteLengthEx;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.apis.functions.connection.RetryOptions;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.pdk.core.utils.RetryUtils;
import io.tapdata.task.skiperrorevent.SkipErrorEventAspectTask;
import io.tapdata.task.skiperrortable.SkipErrorTable;
import io.tapdata.task.skiperrortable.SkipErrorTableStorage;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.BatchUpdateException;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLWarning;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-08.3 PostgreSQL 批写遇 {@code 08xxx} 连接错禁跳禁降级、{@code isEnableSkipErrorEvent=true} 零重试让渡、
 * PG 真实批写 3 脏行 × {@code SkipByLimit=2} 精准隔离停机，与 {@link SkipErrorTable#isSkippableException} 分流（PostgreSQL 真库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#150} 4 条 PostgreSQL 用例：
 * {@code ENG-08.3-11}、{@code ENG-08.3-12}、{@code ENG-08.3-13}、{@code ENG-08.3-14}。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-08.3 PG 批写 08xxx 禁跳、零重试让渡、3 脏行 SkipByLimit=2 与异常分流（PostgreSQL 真库）")
class SkipErrorEventBatchWritePostgresIT {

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
    @DisplayName("ENG-08.3-11 批写遇 SQLState=08xxx 网络/连接异常严禁降级逐条与禁跳")
    void eng08_3_11_sqlState08ConnectionErrorsNeverDegradeOrSkip() throws Exception {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setName("it-eng083-11-sql08");
        task.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        TaskDtoBuilder.configureSkipErrorEvent(
                task, TaskDto.SkipErrorEvent.ErrorMode.SkipData, TaskDto.SkipErrorEvent.LimitMode.SkipByLimit, 10L, null);

        SkipErrorEventAspectTask aspectTask = new SkipErrorEventAspectTask();
        aspectTask.setTask(task);
        aspectTask.setLog(new io.tapdata.entity.logger.TapLog());
        aspectTask.onStart(new TaskStartAspect().task(task));

        SkipErrorTable skipErrorTable = newSkipErrorTable(task.getId().toHexString());
        Method isSkippableSql = SkipErrorTable.class.getDeclaredMethod("isSkippableSQLException", SQLException.class);
        isSkippableSql.setAccessible(true);

        try {
            List<String> connStates = List.of("08001", "08003", "08006", "08S01");
            TapTable tapTable = new TapTable("pg_conn_err");
            for (String state : connStates) {
                SQLException sqlEx = new BatchUpdateException("PG connection broken (" + state + ")", state, new int[0]);
                assertFalse((Boolean) isSkippableSql.invoke(skipErrorTable, sqlEx),
                        "SkipErrorTable#isSkippableSQLException 必须拒绝跳过 SQLState=" + state);

                SQLNonTransientConnectionException connEx = new SQLNonTransientConnectionException("conn lost", state);
                assertFalse((Boolean) isSkippableSql.invoke(skipErrorTable, connEx),
                        "SkipErrorTable#isSkippableSQLException 必须拒绝跳过连接异常 " + state);

                // 验证 SkipErrorEventAspectTask 遇到 08* 连接异常（非可跳 TapCodeException）直接重抛且不降级逐条写
                AtomicInteger attempts = new AtomicInteger(0);
                RuntimeException thrown = assertThrows(RuntimeException.class,
                        () -> aspectTask.skipErrorDataNoeAspectHandle(new SkipErrorDataAspect()
                                .tapTable(tapTable)
                                .tapRecordEvents(List.of(insertRow("pg_conn_err", 1, "a"), insertRow("pg_conn_err", 2, "b")))
                                .pdkMethodInvoker(PDKMethodInvoker.create())
                                .writeOneFunction(evts -> {
                                    attempts.incrementAndGet();
                                    throw new RuntimeException(sqlEx);
                                })));
                assertSame(sqlEx, thrown.getCause());
                assertEquals(1, attempts.get(), "SQLState=" + state + " 严禁降级为逐条写（仅允许 1 次批写调用）");
            }

            // 同时验证不可跳 TapCodeException（如 WRITE_RECORD_COMMON_FAILED 15019）同样直接重抛不逐条降级
            AtomicInteger nonSkipCodeAttempts = new AtomicInteger(0);
            TapCodeException nonSkipCodeEx = new TapCodeException(TaskTargetProcessorExCode_15.WRITE_RECORD_COMMON_FAILED, "conn reset");
            TapCodeException rethrown = assertThrows(TapCodeException.class,
                    () -> aspectTask.skipErrorDataNoeAspectHandle(new SkipErrorDataAspect()
                            .tapTable(tapTable)
                            .tapRecordEvents(List.of(insertRow("pg_conn_err", 3, "c"), insertRow("pg_conn_err", 4, "d")))
                            .pdkMethodInvoker(PDKMethodInvoker.create())
                            .writeOneFunction(evts -> {
                                nonSkipCodeAttempts.incrementAndGet();
                                throw nonSkipCodeEx;
                            })));
            assertSame(nonSkipCodeEx, rethrown);
            assertEquals(1, nonSkipCodeAttempts.get(), "不可跳 TapCodeException 严禁降级逐条试写");
        } finally {
            aspectTask.onStop(new TaskStopAspect());
        }
    }

    @Test
    @DisplayName("ENG-08.3-12 启用 isEnableSkipErrorEvent=true 时 RetryUtils 对可跳错 0 次重试即刻让渡切面")
    void eng08_3_12_enableSkipErrorEventBypassesRetryUtilsImmediatelyWithZeroRetry() {
        ConnectorNode mockNode = mock(ConnectorNode.class);
        ConnectorFunctions funcs = new ConnectorFunctions();
        funcs.supportErrorHandleFunction((ctx, method, err) -> RetryOptions.create().needRetry(true));
        when(mockNode.getConnectorFunctions()).thenReturn(funcs);
        when(mockNode.getConnectorContext()).thenReturn(mock(io.tapdata.pdk.apis.context.TapConnectorContext.class));

        AtomicInteger attempts = new AtomicInteger(0);
        AtomicInteger resetRetryCalls = new AtomicInteger(0);
        AtomicInteger startRetryCalls = new AtomicInteger(0);
        TapPdkWriteLengthEx lengthEx = new TapPdkWriteLengthEx("postgres", "val", "varchar(5)", "OVERFLOW_VALUE", new RuntimeException("too long"));

        PDKMethodInvoker invoker = PDKMethodInvoker.create()
                .retryTimes(5)
                .retryPeriodSeconds(30)
                .startRetry(startRetryCalls::incrementAndGet)
                .resetRetry(resetRetryCalls::incrementAndGet)
                .runnable(() -> {
                    attempts.incrementAndGet();
                    throw lengthEx;
                });
        invoker.setEnableSkipErrorEvent(true);

        long startMs = System.currentTimeMillis();
        TapCodeException thrown = assertThrows(TapCodeException.class,
                () -> RetryUtils.autoRetry(mockNode, PDKMethod.TARGET_WRITE_RECORD, invoker));
        long elapsedMs = System.currentTimeMillis() - startMs;

        assertSame(lengthEx, thrown, "RetryUtils:81-91 必须原样抛出可跳且不可恢复 TapCodeException");
        assertEquals(1, attempts.get(), "启用 SkipErrorEvent 时可跳错必须 0 次重试（仅执行 1 次）");
        assertEquals(1, resetRetryCalls.get(), "不可恢复可跳错必须调用 invoker.getResetRetry()");
        assertEquals(0, startRetryCalls.get(), "不得启动任务重试计时器");
        assertTrue(elapsedMs < 5_000L, "绝不得消耗 30s 重试等待周期，实际耗时=" + elapsedMs + "ms");
    }

    @Test
    @DisplayName("ENG-08.3-13 PG 批写混入 3 条超长脏行且配置 SkipByLimit=2 精准跳过前 2 条并在第 3 条停机")
    void eng08_3_13_pgBatchWrite3DirtyRowsWithSkipLimit2SkipsFirst2AndStopsOn3rd() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("skip_limit2");
        String table = pair.table();

        // 源 PG 宽列 VARCHAR(64)，目标 PG 预建窄列 VARCHAR(5) 并设为 keepData，制造真实 PG value too long 脏行
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(5))");

        // 预置 2 条正常行 + 3 条超长脏行 + 1 条正常行（按主键序：id=1 ok, id=2 bad1, id=3 ok, id=4 bad2, id=5 ok, id=6 bad3）
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "ok1");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "BAD_LEN_OVERFLOW_1");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 3, "ok3");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 4, "BAD_LEN_OVERFLOW_2");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 5, "ok5");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 6, "BAD_LEN_OVERFLOW_3");

        TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                harness.newObjectIdHex(), "it-eng083-13-pg-limit2",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        task.setRetryIntervalSecond(1L);
        task.setMaxRetryTimeMinute(0L);
        TaskDtoBuilder.configureTargetWrite(task, "keepData", null, null, null, 1, null);
        TaskDtoBuilder.configureBatchAndConcurrency(task, 50, 50, 200L, 1, 1);
        TaskDtoBuilder.configureSkipErrorEvent(
                task, TaskDto.SkipErrorEvent.ErrorMode.SkipData, TaskDto.SkipErrorEvent.LimitMode.SkipByLimit, 2L, null);

        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(table, simplePgFields()))));

        String taskId = harness.runtime().submitTask(task);
        harness.trackTask(taskId);
        try {
            // 前 2 条超长坏行被跳过、正常行落库 PG，第 3 条超长坏行超过 SkipByLimit=2 触发任务 error 停机
            harness.awaitTaskError(taskId, 90);

            assertEquals(3L, pair.targetJdbc().count(table),
                    "目标 PG 应精准落库 3 条正常行（id=1,3,5），且无重复无遗漏");
            assertEquals("ok1", pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"));
            assertEquals("ok3", pair.targetJdbc().queryRowByPk(table, "id", 3).get("name"));
            assertEquals("ok5", pair.targetJdbc().queryRowByPk(table, "id", 5).get("name"));
            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 2));
            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 4));
            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 6));

            // 切分日志必须精确记录前 2 条被跳过的脏行
            Path splitLog = Path.of(System.getProperty("user.dir"), "logs", "jobs", taskId + "-skipErrorEvent.log");
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(100), () -> {
                if (!Files.isRegularFile(splitLog)) {
                    return false;
                }
                try {
                    String content = Files.readString(splitLog, StandardCharsets.UTF_8);
                    long skippedEvents = content.lines().filter(l -> l.contains("task-" + taskId + " skip event:")).count();
                    return skippedEvents == 2L
                            && content.contains("BAD_LEN_OVERFLOW_1")
                            && content.contains("BAD_LEN_OVERFLOW_2")
                            && !content.contains("BAD_LEN_OVERFLOW_3");
                } catch (Exception e) {
                    return false;
                }
            }, "切分日志必须精确记录前 2 条被跳过的脏行，第 3 条超限停机不得被标记为跳过");
        } finally {
            stopAndCleanupPg(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-08.3-14 SkipErrorTable#isSkippableException 对 SQLDataException/BatchUpdateException 与可恢复码分流")
    void eng08_3_14_skipErrorTableIsSkippableExceptionMatrix() throws Exception {
        SkipErrorTable skipErrorTable = newSkipErrorTable(harness.newObjectIdHex());
        skipErrorTable.setSyncStage(SyncStage.INITIAL_SYNC);
        Method isSkippableEx = SkipErrorTable.class.getDeclaredMethod("isSkippableException", Throwable.class);
        isSkippableEx.setAccessible(true);

        // 1. TapCodeException：仅 isSkippable==true && isRecoverable==false 允许跳表
        assertTrue((Boolean) isSkippableEx.invoke(skipErrorTable,
                new TapCodeException(PDKExCode_10.WRITE_TYPE, "type mismatch")),
                "PDKExCode_10.WRITE_TYPE (skippable=true, recoverable=false) 必须允许跳过");
        assertTrue((Boolean) isSkippableEx.invoke(skipErrorTable,
                new TapCodeException(PDKExCode_10.WRITE_LENGTH_INVALID, "length overflow")),
                "PDKExCode_10.WRITE_LENGTH_INVALID 必须允许跳过");
        assertFalse((Boolean) isSkippableEx.invoke(skipErrorTable,
                new TapCodeException(TaskTargetProcessorExCode_15.WRITE_RECORD_COMMON_FAILED, "recoverable write err")),
                "可恢复码 15019 必须拒跳保重试");
        assertFalse((Boolean) isSkippableEx.invoke(skipErrorTable,
                new TapCodeException(PDKExCode_10.RETRYABLE_ERROR, "pdk retryable")),
                "PDKExCode_10.RETRYABLE_ERROR (recoverable=true) 必须拒跳");
        assertFalse((Boolean) isSkippableEx.invoke(skipErrorTable,
                new TapCodeException(PDKExCode_10.USERNAME_PASSWORD_INVALID, "auth err")),
                "不可跳过且不可恢复的鉴权码必须拒跳");

        // 2. 原生 SQLDataException / SQLWarning / BatchUpdateException（非 08*）直接与单层 getCause() 均判为可跳过
        assertTrue((Boolean) isSkippableEx.invoke(skipErrorTable, new SQLDataException("invalid numeric", "22003")));
        assertTrue((Boolean) isSkippableEx.invoke(skipErrorTable, new SQLWarning("truncation warning", "01004")));
        assertTrue((Boolean) isSkippableEx.invoke(skipErrorTable, new BatchUpdateException("batch data error", "22001", new int[0])));
        assertTrue((Boolean) isSkippableEx.invoke(skipErrorTable,
                new RuntimeException("wrapper", new SQLDataException("wrapped data error", "22P02"))));
        assertTrue((Boolean) isSkippableEx.invoke(skipErrorTable,
                new RuntimeException("wrapper", new BatchUpdateException("wrapped batch error", "22001", new int[0]))));

        // 3. 08* SQLState 与普通 RuntimeException 均拒绝跳过
        assertFalse((Boolean) isSkippableEx.invoke(skipErrorTable,
                new BatchUpdateException("conn dropped", "08006", new int[0])));
        assertFalse((Boolean) isSkippableEx.invoke(skipErrorTable,
                new RuntimeException("wrapper", new BatchUpdateException("conn dropped", "08S01", new int[0]))));
        assertFalse((Boolean) isSkippableEx.invoke(skipErrorTable, new RuntimeException("generic runtime err")));
    }

    private static SkipErrorTable newSkipErrorTable(String taskId) throws Exception {
        Constructor<SkipErrorTable> ctor = SkipErrorTable.class.getDeclaredConstructor(
                String.class, ObsLogger.class, SkipErrorTableStorage.class);
        ctor.setAccessible(true);
        return ctor.newInstance(taskId, mock(ObsLogger.class), mock(SkipErrorTableStorage.class));
    }

    private static TapInsertRecordEvent insertRow(String table, int id, String name) {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("id", id);
        after.put("name", name);
        return TapInsertRecordEvent.create().table(table).after(after).referenceTime(System.currentTimeMillis());
    }

    private static EngineFeatureHarness.DbPair newPgPair(String prefix) {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres(prefix);
        pair.sourceSpec().config.put("logPluginName", "pgoutput");
        return pair;
    }

    private static void stopAndCleanupPg(String taskId, EngineFeatureHarness.DbPair pair, String... tables) {
        try {
            harness.stopIfRunning(taskId);
        } finally {
            for (String t : tables) {
                pair.sourceJdbc().dropTableIfExists(t);
                pair.targetJdbc().dropTableIfExists(t);
            }
            EngineFeatureHarness.cleanupPgReplicationSlotsForTask(pair.sourceJdbc(), harness.tm(), taskId);
        }
    }

    private static List<Field> simplePgFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(64)", "{\"type\":10}", false, 2);
        return List.of(id, name);
    }
}
