package io.tapdata.engine.it;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.constant.StringCompression;
import com.tapdata.entity.SyncStage;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.cdcdelay.CdcDelayDisable;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import io.tapdata.dbforge.sdk.model.DbType;
import io.tapdata.engine.it.fakepdk.FakePdkConnector;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.flow.engine.V2.sharecdc.exception.ShareCdcReaderExCode_13;
import io.tapdata.flow.engine.V2.throttle.TaskRunKey;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntime;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.consumer.TapStreamReadConsumer;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.testsupport.DbForgeLeasePool;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.RealConnectorGate;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-03.2 多模式增量起点、{@code sourceTime==null} 位点防御、{@code pointType} 三分支、超长位点压缩解压、共享挖掘降级/强失败与节流多切片位点提交（PostgreSQL 真库端到端）。
 *
 * <p>覆盖 {@code ENG-03-05}、{@code ENG-03-10}、{@code ENG-03.2-12}、{@code ENG-03.2-13}、
 * {@code ENG-03.2-14}、{@code ENG-03.2-15} 共 6 条 PostgreSQL 用例。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-03.2 纯增量起点、位点单调前移、compressV2 压缩续跑、共享挖掘降级与节流多切片提交（PostgreSQL 真库端到端）")
class CdcOffsetAndSnapshotPostgresIT {

    private static final ObjectMapper JSON_MAPPER = new ObjectMapper();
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
    @DisplayName("ENG-03-05 纯增量时间戳起点（不拉历史、无 SNAPSHOT 里程碑闪现）与缺 timestampToStreamOffset 快败守卫（红线 #10）")
    void eng03_05_pureCdcTimestampPointAndMissingTimestampToStreamOffsetGuard() throws Exception {
        // 1. 真 PG 纯增量（pointType=localTZ）：不重拉启动前历史数据，只捕获之后增量，且全生命周期无 SNAPSHOT=RUNNING 闪现（红线 #10）
        EngineFeatureHarness.DbPair pair = newPgPair("off05_pure");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "pre_history_skip");

        String sourceNodeId = "pg-src-" + table;
        TaskDto pureTask = TaskDtoBuilder.buildPureCdcTask(
                harness.newObjectIdHex(), "it-eng032-05-pg-pure",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        long pastTs = System.currentTimeMillis() - 5_000L;
        TaskDto.SyncPoint sp = pureTask.getSyncPoints().get(0);
        sp.setNodeId(sourceNodeId);
        sp.setPointType("localTZ");
        sp.setDateTime(pastTs);

        String taskId = harness.prepareAndStartCdc(pair, pureTask, simplePgFields(), sourceNodeId);
        try {
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "after_pure_start");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2,
                    Map.of("name", "after_pure_start"), Duration.ofSeconds(60));

            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 1), "纯增量不得重拉启动前历史行 id=1");
            assertEquals(1L, pair.targetJdbc().count(table));

            // 审计全生命周期 milestone 快照序列：先验证里程碑历史非空且进入 CDC，再严禁出现 SNAPSHOT=RUNNING（红线 #10）
            List<Map<String, Object>> milestones = harness.tm().getMilestoneSnapshots(taskId);
            assertFalse(milestones.isEmpty(), "红线 #10：纯增量任务里程碑快照历史不得为空");
            boolean sawCdcMilestone = false;
            for (Map<String, Object> snap : milestones) {
                Object snapshotStage = snap.get("SNAPSHOT");
                if (snapshotStage instanceof Map<?, ?> m) {
                    assertFalse("RUNNING".equals(String.valueOf(m.get("status"))),
                            "红线 #10：纯增量任务严禁闪现 SNAPSHOT=RUNNING，实际=" + snap);
                }
                if (snap.get("CDC") instanceof Map<?, ?>) {
                    sawCdcMilestone = true;
                }
            }
            assertTrue(sawCdcMilestone, "纯增量任务里程碑快照中应包含真实 CDC 阶段记录，实际=" + milestones);
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopAndCleanupPg(taskId, pair, table);
        }

        // 2. 红线 #10 缺 timestampToStreamOffset 快败守卫
        String prevDisabled = System.getProperty(FakePdkConnector.DISABLED_CAPS_PROP);
        System.setProperty(FakePdkConnector.DISABLED_CAPS_PROP, "timestampToStreamOffset");
        try {
            EngineFeatureHarness.FakePdkPair noTsPair = harness.fakePdkToFakePdk("off05_nots");
            String noTsTable = noTsPair.table();
            TaskDto noTsTask = TaskDtoBuilder.buildPureCdcTask(
                    harness.newObjectIdHex(), "it-eng032-05-nots",
                    noTsPair.sourceSpec().id, noTsPair.targetSpec().id, List.of(noTsTable));
            TaskFixture.prepareCustom(
                    harness.runtime(), noTsTask,
                    List.of(noTsPair.sourceSpec(), noTsPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID,
                            List.of(TaskFixture.TableModelSpec.table(noTsTable, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));
            String noTsTaskId = harness.runtime().submitTask(noTsTask);
            try {
                harness.awaitTaskError(noTsTaskId, 60);
                String errText = String.valueOf(harness.awaitErrorEvents(noTsTaskId, Duration.ofSeconds(15)));
                assertTrue(errText.contains("start point offset is null"),
                        "红线 #10：缺 timestampToStreamOffset 纯增量必须显式报错快败，实际=" + errText);
            } finally {
                harness.stopIfRunning(noTsTaskId);
            }
        } finally {
            restoreProp(FakePdkConnector.DISABLED_CAPS_PROP, prevDisabled);
        }
    }

    @Test
    @DisplayName("ENG-03-10 CDC 事件 sourceTime==null 位点推进防御与 PG syncProgress.streamOffset 单调前移（红线 #9）")
    void eng03_10_sourceTimeNullGuardAndPgStreamOffsetMonotonicAdvance() throws Exception {
        // 1. 精确验证 HazelcastTargetPdkBaseNode#flushOffsetCallbackLocked:2218 对 CDC sourceTime==null 的防御
        DataProcessorContext cbCtx = mock(DataProcessorContext.class);
        TaskDto cbTask = new TaskDto();
        cbTask.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TableNode cbNode = new TableNode();
        cbNode.setId("tgt-cb-probe");
        when(cbCtx.getTaskDto()).thenReturn(cbTask);
        doReturn(cbNode).when(cbCtx).getNode();
        TestableTargetCallbackNode targetNode = new TestableTargetCallbackNode(cbCtx);
        AtomicBoolean flushFlag = new AtomicBoolean(false);
        ReflectionTestUtils.setField(targetNode, "saveSnapshotLock", new Object());
        ReflectionTestUtils.setField(targetNode, "flushOffset", flushFlag);

        SyncProgress progress = new SyncProgress();
        progress.setStreamOffsetObj("old-offset");

        TapdataEvent nullSourceTimeEvent = new TapdataEvent();
        nullSourceTimeEvent.setSyncStage(SyncStage.CDC);
        nullSourceTimeEvent.setStreamOffset("dirty-offset-null-time");
        nullSourceTimeEvent.setSourceTime(null);
        targetNode.invokeFlushOffsetCallback(nullSourceTimeEvent, progress);
        assertEquals("old-offset", progress.getStreamOffsetObj(), "CDC 事件 sourceTime==null 不得覆盖推进 streamOffsetObj");
        assertFalse(flushFlag.get(), "CDC 事件 sourceTime==null 不得置 flushOffset=true");

        TapdataEvent validEvent = new TapdataEvent();
        validEvent.setSyncStage(SyncStage.CDC);
        validEvent.setStreamOffset("advanced-offset");
        validEvent.setSourceTime(System.currentTimeMillis());
        targetNode.invokeFlushOffsetCallback(validEvent, progress);
        assertEquals("advanced-offset", progress.getStreamOffsetObj());
        assertTrue(flushFlag.get(), "携带非空 sourceTime 的 CDC 事件应正常推进位点并置 flushOffset=true");

        // 2. 端到端真 PG CDC 多轮写入验证 MockTM 上报的真实解码 PG WAL LSN 严格单调递增（红线 #9）
        EngineFeatureHarness.DbPair pair = newPgPair("off10_mono");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "init");

        String sourceNodeId = "pg-src-" + table;
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng032-10-pg-monotonic",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        String taskId = harness.prepareAndStartCdc(pair, task, simplePgFields(), sourceNodeId);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1L, Duration.ofSeconds(60));

            // 第 0 轮基线增量写入并解码得到真实 PG WAL LSN_0 (> 0)
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 9, "baseline_0");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 9, Map.of("name", "baseline_0"), Duration.ofSeconds(60));
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(250), () -> {
                Long lsn = EngineFeatureHarness.extractPgStreamLsn(harness.tm(), taskId, sourceNodeId, TaskDtoBuilder.TARGET_NODE_ID);
                return lsn != null && lsn > 0L;
            }, "基线 PG CDC 写入后应上报可解码的有效 WAL LSN");
            long lsn0 = EngineFeatureHarness.extractPgStreamLsn(harness.tm(), taskId, sourceNodeId, TaskDtoBuilder.TARGET_NODE_ID);

            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 10, "round_1");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 10, Map.of("name", "round_1"), Duration.ofSeconds(60));
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(250), () -> {
                Long cur = EngineFeatureHarness.extractPgStreamLsn(harness.tm(), taskId, sourceNodeId, TaskDtoBuilder.TARGET_NODE_ID);
                return cur != null && Long.compareUnsigned(cur, lsn0) > 0;
            }, "第 1 轮 PG CDC 写入后解码 WAL LSN 必须严格大于 lsn0=" + lsn0);
            long lsn1 = EngineFeatureHarness.extractPgStreamLsn(harness.tm(), taskId, sourceNodeId, TaskDtoBuilder.TARGET_NODE_ID);

            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 11, "round_2");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 11, Map.of("name", "round_2"), Duration.ofSeconds(60));
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(250), () -> {
                Long cur = EngineFeatureHarness.extractPgStreamLsn(harness.tm(), taskId, sourceNodeId, TaskDtoBuilder.TARGET_NODE_ID);
                return cur != null && Long.compareUnsigned(cur, lsn1) > 0;
            }, "第 2 轮 PG CDC 写入后解码 WAL LSN 必须严格大于 lsn1=" + lsn1);
            long lsn2 = EngineFeatureHarness.extractPgStreamLsn(harness.tm(), taskId, sourceNodeId, TaskDtoBuilder.TARGET_NODE_ID);
            assertTrue(Long.compareUnsigned(lsn1, lsn0) > 0 && Long.compareUnsigned(lsn2, lsn1) > 0,
                    "PG WAL LSN 必须严格单调递增: lsn0=" + lsn0 + ", lsn1=" + lsn1 + ", lsn2=" + lsn2);
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopAndCleanupPg(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-03.2-12 PG pointType 三分支（localTZ / connTZ / current）起止时间初始化与 offsetStartTime 落库")
    void eng03_2_12_pgPointTypeThreeBranchesLocalTzConnTzCurrentAndOffsetStartTime() throws Exception {
        long localTzDate = System.currentTimeMillis() - 12_000L;
        long connTzDate = System.currentTimeMillis() - 8_000L;

        // 1. localTZ：dateTime 写入 offsetStartTime 并正常捕获增量
        verifyPgPointTypeBranch("off12_local", "localTZ", localTzDate);
        // 2. connTZ：dateTime 写入 offsetStartTime 并正常捕获增量
        verifyPgPointTypeBranch("off12_conn", "connTZ", connTzDate);
        // 3. current：offsetStartTime 为 null，从当前 WAL 起步并正常捕获增量
        verifyPgPointTypeBranch("off12_curr", "current", null);
    }

    @Test
    @DisplayName("ENG-03.2-13 PG 超长 streamOffset 触发 compressV2 压缩上报并在停机重启时无损解压续跑")
    void eng03_2_13_pgLongStreamOffsetCompressV2AndLosslessUncompressRestart() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("off13_comp");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "seed_1");

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng032-13-pg-compress-v2",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        String taskId = harness.prepareAndStartCdc(pair, task, simplePgFields(), "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1L, Duration.ofSeconds(60));
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "live_before_compress");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2,
                    Map.of("name", "live_before_compress"), Duration.ofSeconds(60));

            // PG 的 PostgresOffset 编码长度超过 COMPRESS_STREAM_OFFSET_STRING_LENGTH_THRESHOLD (100)，持久化必带 _v2_tap_zip_ 前缀
            String compressV2Prefix = "_v2_tap_zip_";
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(250), () -> {
                String encoded = EngineFeatureHarness.extractLatestStreamOffset(harness.tm(), taskId);
                return encoded != null && encoded.startsWith(compressV2Prefix);
            }, "PG 超长 streamOffset 应触发 StringCompression.compressV2 并携带 STREAM_OFFSET_COMPRESS_PREFIX_V2 前缀");

            String compressedOffset = EngineFeatureHarness.extractLatestStreamOffset(harness.tm(), taskId);
            String uncompressed = StringCompression.uncompressV2(
                    compressedOffset.substring(compressV2Prefix.length()));
            assertNotNull(uncompressed);
            assertTrue(uncompressed.length() > HazelcastTargetPdkDataNode.COMPRESS_STREAM_OFFSET_STRING_LENGTH_THRESHOLD,
                    "解压后的原始编码位点长度应超过压缩阈值 100，实际=" + uncompressed.length());

            // 优雅停机 -> 无重置重启经 uncompressStreamOffsetIfNeed 无损解压并携带真实 PostgresOffset 续跑
            long slotReuseLogsBeforeRestart = countMonitoringLogs(taskId, "Using an existing logical replication slot");
            String slotName = extractPgSlotNameFromLogs(taskId);
            assertNotNull(slotName, "停机前 MonitoringLogs 应记录本任务创建的 PG 复制槽名");
            harness.stopCleanly(taskId);

            try (LogCapture restartLogs = LogCapture.startByNames("job-file-log-" + taskId, "")) {
                harness.runtime().resubmitExistingTask(taskId);
                harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

                // 1. 强断言引擎 INFO 日志证实读取并无损解压了压缩断点（Use existing stream offset 含真实 sourceOffset/lsn）、
                // 复用原逻辑复制槽、PG 系统视图 active=true，且精确等到 Debezium 输出 Connector PostgreSQL incremental start succeed 后再写增量行
                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(250),
                        () -> harness.tm().getMonitoringLogs(taskId).stream().anyMatch(log -> {
                            String s = String.valueOf(log);
                            return s.contains("Use existing stream offset") && s.contains("sourceOffset") && s.contains("lsn");
                        })
                                && countMonitoringLogs(taskId, "Using an existing logical replication slot") > slotReuseLogsBeforeRestart
                                && isPgReplicationSlotActive(pair.sourceJdbc(), slotName)
                                && restartLogs.contains("Connector PostgreSQL incremental start succeed"),
                        "无重置重启必须无损解压 _v2_tap_zip_ 并还原包含 sourceOffset/lsn 的 PostgresOffset、复用原复制槽 "
                                + slotName + " 且完成 Connector PostgreSQL incremental start succeed");
            }

            // 2. 写入重启后增量行并验证续跑精确落库且不重拉历史
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 3, "after_uncompress_restart");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 3,
                    Map.of("name", "after_uncompress_restart"), Duration.ofSeconds(60));
            assertEquals(3L, pair.targetJdbc().count(table));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopAndCleanupPg(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-03.2-14 PG 共享挖掘不可用时 enforceShareCdc=false 自动降级普通 CDC vs true 强制报 13001")
    void eng03_2_14_pgShareCdcUnavailableFallbackNormalVsEnforceFail() throws Exception {
        String settingId = "setting-global_share_cdc_enable";
        Map<String, Object> prevSetting = harness.tm().findById("Settings", settingId);
        harness.tm().upsert("Settings", new LinkedHashMap<>(Map.of(
                "_id", settingId,
                "key", "global_share_cdc_enable",
                "value", "true",
                "default_value", "true"
        )));
        try {
            // 1. enforceShareCdc=false：ensureShareCdcTablesReady 抛 ENSURE_TABLES_FAILED -> ShareCdcUnsupportedException(continueWithNormalCdc=true) -> 自动降级 doNormalCDC
            EngineFeatureHarness.DbPair fallbackPair = newPgPair("off14_fb");
            String fbTable = fallbackPair.table();
            fallbackPair.sourceJdbc().execute("CREATE TABLE \"" + fbTable + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            fallbackPair.sourceJdbc().executeUpdate("INSERT INTO \"" + fbTable + "\" (id, name) VALUES (?, ?)", 1, "fb_init");

            TaskDto fbTask = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng032-14-pg-share-fallback",
                    fallbackPair.sourceSpec().id, fallbackPair.targetSpec().id, List.of(fbTable));
            TaskDtoBuilder.configureShareCdc(fbTask, true, false);

            harness.tm().injectHttpFault(ConnectorConstant.LOG_COLLECTOR_ENSURE_TABLES, 400, 100_000);
            String fbTaskId = null;
            try {
                fbTaskId = harness.prepareAndStartCdc(fallbackPair, fbTask, simplePgFields(), "pg-src-" + fbTable);
                EngineFeatureHarness.awaitRowCount(fallbackPair.targetJdbc(), fbTable, 1L, Duration.ofSeconds(60));
                // RestTemplateOperator 对 400 重试耗尽后才触发降级普通 CDC 并创建新逻辑复制槽；等待 INFO 级建槽与增量启动日志后再写 CDC 行
                String finalFbTaskId = fbTaskId;
                ItAwait.awaitUntil(Duration.ofSeconds(90), Duration.ofMillis(300),
                        () -> countMonitoringLogs(finalFbTaskId, "new logical replication slot created") > 0
                                && countMonitoringLogs(finalFbTaskId, "Starting incremental sync using database log parser") > 0,
                        "enforceShareCdc=false 应在共享挖掘不可用时降级普通 CDC 并创建逻辑复制槽");
                int progressAfterFallback = harness.tm().getSyncProgressHistory(finalFbTaskId).size();
                ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(250),
                        () -> harness.tm().getSyncProgressHistory(finalFbTaskId).size() > progressAfterFallback,
                        "降级普通 CDC 后应产出心跳确认 PG 复制流已就绪");
                fallbackPair.sourceJdbc().executeUpdate("INSERT INTO \"" + fbTable + "\" (id, name) VALUES (?, ?)", 2, "fb_cdc_normal");
                EngineFeatureHarness.awaitRowEquals(fallbackPair.targetJdbc(), fbTable, "id", 2,
                        Map.of("name", "fb_cdc_normal"), Duration.ofSeconds(60));
                assertTrue(harness.tm().getErrorEvents(fbTaskId).isEmpty(), "降级普通 CDC 后不应产生错误事件");
            } finally {
                harness.tm().clearHttpFaults();
                if (fbTaskId != null) {
                    stopAndCleanupPg(fbTaskId, fallbackPair, fbTable);
                } else {
                    fallbackPair.sourceJdbc().dropTableIfExists(fbTable);
                    fallbackPair.targetJdbc().dropTableIfExists(fbTable);
                }
            }

            // 2. enforceShareCdc=true：禁止降级，直接抛 ShareCdcReaderExCode_13.UNKNOWN_ERROR (13001)
            EngineFeatureHarness.DbPair enforcePair = newPgPair("off14_enf");
            String enfTable = enforcePair.table();
            enforcePair.sourceJdbc().execute("CREATE TABLE \"" + enfTable + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            enforcePair.sourceJdbc().executeUpdate("INSERT INTO \"" + enfTable + "\" (id, name) VALUES (?, ?)", 1, "enf_init");

            String enfSrcNodeId = "pg-src-" + enfTable;
            TaskDto enfTask = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng032-14-pg-share-enforce",
                    enforcePair.sourceSpec().id, enforcePair.targetSpec().id, List.of(enfTable));
            TaskDtoBuilder.configureShareCdc(enfTask, true, true);
            TaskDtoBuilder.findNode(enfTask, TaskDtoBuilder.SOURCE_NODE_ID).setId(enfSrcNodeId);
            enfTask.getDag().getEdges().forEach(e -> {
                if (TaskDtoBuilder.SOURCE_NODE_ID.equals(e.getSource())) {
                    e.setSource(enfSrcNodeId);
                }
            });
            enfTask.setDag(com.tapdata.tm.commons.dag.DAG.build(enfTask.getDag().toDag()));

            harness.tm().injectHttpFault(ConnectorConstant.LOG_COLLECTOR_ENSURE_TABLES, 400, 100_000);
            String enfTaskId = null;
            try {
                TaskFixture.prepareCustom(
                        harness.runtime(), enfTask,
                        List.of(enforcePair.sourceSpec(), enforcePair.targetSpec()),
                        Map.of(enfSrcNodeId, List.of(TaskFixture.TableModelSpec.table(enfTable, simplePgFields()))));
                enfTaskId = harness.runtime().submitTask(enfTask);
                harness.awaitTaskError(enfTaskId, 90);
                String errors = String.valueOf(harness.awaitErrorEvents(enfTaskId, Duration.ofSeconds(15)));
                assertTrue(errors.contains(ShareCdcReaderExCode_13.UNKNOWN_ERROR),
                        "enforceShareCdc=true 时共享挖掘不可用应精确报 13001，实际=" + errors);
            } finally {
                harness.tm().clearHttpFaults();
                try {
                    harness.stopIfRunning(enfTaskId);
                } finally {
                    enforcePair.sourceJdbc().dropTableIfExists(enfTable);
                    enforcePair.targetJdbc().dropTableIfExists(enfTable);
                    EngineFeatureHarness.cleanupPgReplicationSlotsForTask(enforcePair.sourceJdbc(), harness.tm(), enfTaskId);
                }
            }
        } finally {
            if (prevSetting != null) {
                harness.tm().upsert("Settings", new LinkedHashMap<>(prevSetting));
            } else {
                harness.tm().deleteById("Settings", settingId);
            }
        }
    }

    @Test
    @DisplayName("ENG-03.2-15 PG 节流多切片下仅 finalSlice && anyEnqueued 提交 streamOffsetObj 防超前提交丢数")
    void eng03_2_15_pgThrottledMultiSliceCommitsOffsetOnlyOnFinalSliceAndNoLossOnCancel() throws Exception {
        // 1. 精准验证 generateStreamReadConsumer:1360-1377 节流多切片行为（含中途停止防超前提交）
        String unitTaskId = new ObjectId().toHexString();
        Map<ThrottlePhase, ThrottlePhaseLimit> limits = new EnumMap<>(ThrottlePhase.class);
        // eventsPerSec=20 -> normalBurst=2，6 条事件切成 3 个切片（2+2+2）
        limits.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder()
                .enabled(true)
                .eventsPerSec(20L)
                .bytesPerSec(10_000_000L)
                .build());
        TaskThrottlePolicyDto policy = TaskThrottlePolicyDto.builder()
                .tenantId("it-tenant")
                .taskKind(TaskDto.SYNC_TYPE_MIGRATE)
                .taskId(unitTaskId)
                .desiredVersion(1L)
                .phases(limits)
                .build();
        TaskThrottleRuntimeRegistry registry = TaskThrottleRuntimeRegistry.getInstance();
        registry.openRuntime(
                new TaskRunKey("it-tenant", TaskDto.SYNC_TYPE_MIGRATE, unitTaskId, 1L), policy, true);
        try {
            // 1a. 完整 3 切片：前 2 切片 sliceOffset==null 且 syncProgress 不变，仅末切片提交新 offset
            List<TapdataEvent> enqueued = new CopyOnWriteArrayList<>();
            List<Object> offsetsAtEnqueue = new CopyOnWriteArrayList<>();
            SyncProgress sp = new SyncProgress();
            sp.setStreamOffsetObj("offset-old");
            AtomicBoolean running = new AtomicBoolean(true);

            TestableThrottledSourceNode node = buildThrottledSourceProbe(unitTaskId, sp, running, ev -> {
                enqueued.add(ev);
                offsetsAtEnqueue.add(sp.getStreamOffsetObj());
            });
            ConnectorNode connNode = mock(ConnectorNode.class);
            when(connNode.getConnectorFunctions()).thenReturn(new ConnectorFunctions());
            TapStreamReadConsumer<?, Object> rawConsumer = invokeGenerateStreamReadConsumer(node, connNode);
            @SuppressWarnings("unchecked")
            StreamReadConsumer streamConsumer = (StreamReadConsumer) rawConsumer;

            List<TapEvent> sixEvents = new ArrayList<>();
            for (int i = 1; i <= 6; i++) {
                sixEvents.add(TapInsertRecordEvent.create().table("t_slice").after(row(i, "v" + i))
                        .referenceTime(System.currentTimeMillis()));
            }
            streamConsumer.accept(sixEvents, "offset-batch-6");

            assertEquals(6, enqueued.size(), "3 个切片共应入队 6 条事件");
            // 至少前 2 条（非末切片）事件自身 streamOffset 必为 null，且入队时 syncProgress 仍为 offset-old
            assertNull(enqueued.get(0).getStreamOffset(), "第 1 切片事件不得提前携带 batch streamOffset");
            assertEquals("offset-old", offsetsAtEnqueue.get(0), "第 1 切片入队时 syncProgress.streamOffsetObj 不得前移");
            assertEquals("offset-batch-6", enqueued.get(5).getStreamOffset(), "末切片事件应携带 batch streamOffset");
            assertEquals("offset-batch-6", sp.getStreamOffsetObj(), "仅末切片完成后 syncProgress.streamOffsetObj 推进至 offset-batch-6");

            // 1b. 中途停机取消：在第 1 切片入队后置 running=false，验证绝不超前提交 offset-cancelled
            sp.setStreamOffsetObj("offset-before-cancel");
            AtomicInteger sliceEventsCount = new AtomicInteger(0);
            AtomicBoolean cancelRunning = new AtomicBoolean(true);
            TestableThrottledSourceNode cancelNode = buildThrottledSourceProbe(unitTaskId, sp, cancelRunning, ev -> {
                if (sliceEventsCount.incrementAndGet() >= 2) {
                    cancelRunning.set(false);
                }
            });
            @SuppressWarnings("unchecked")
            StreamReadConsumer cancelConsumer = (StreamReadConsumer) invokeGenerateStreamReadConsumer(cancelNode, connNode);
            cancelConsumer.accept(sixEvents, "offset-must-not-commit");
            assertEquals("offset-before-cancel", sp.getStreamOffsetObj(),
                    "中途停止取消切片时严禁超前提交 streamOffsetObj");
        } finally {
            registry.closeRuntime(unitTaskId, true, "it-unit-cleanup");
        }

        // 2. 端到端节流多切片落真 PG 目标：通过 task.attrs + MockTM.ThrottleMock 由启动流程真实建立生效限速 runtime 并触发多切片
        harness.tm().enableThrottleMock();
        FakePdkToPgPair pgPair = newFakePdkToPgPair("off15_slice_pg");
        String table = pgPair.table();
        String e2eTaskIdHex = harness.newObjectIdHex();
        TaskDto e2eTask = TaskDtoBuilder.buildTableSyncTask(
                e2eTaskIdHex, "it-eng032-15-pg-throttle",
                pgPair.sourceSpec().id, table,
                pgPair.targetSpec().id, table,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        // 显式设置 increaseReadSize=20 (>= 6)，确保单批 6 条事件由连接器一次性经 1 次 consumer.accept 交付给限速切片器
        TableNode e2eSourceNode = (TableNode) TaskDtoBuilder.findNode(e2eTask, TaskDtoBuilder.SOURCE_NODE_ID);
        e2eSourceNode.setIncreaseReadSize(20);
        TaskThrottlePolicyDto e2ePolicy = TaskThrottlePolicyDto.builder()
                .tenantId("it-tenant")
                .taskKind(TaskDto.SYNC_TYPE_SYNC)
                .taskId(e2eTaskIdHex)
                .desiredVersion(5L)
                .phases(limits)
                .build();
        Map<String, Object> e2eAttrs = new LinkedHashMap<>();
        e2eAttrs.put("throttlePolicy", e2ePolicy);
        e2eAttrs.put("throttleRunEpoch", 9L);
        e2eAttrs.put("throttleProtected", true);
        e2eTask.setAttrs(e2eAttrs);

        String taskId = null;
        try {
            taskId = harness.prepareAndStartCdc(
                    pgPair.sourceSpec(), pgPair.targetSpec(), e2eTask,
                    List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));

            TaskThrottleRuntime activeRt = registry.getActive(taskId);
            assertNotNull(activeRt, "端到端启动后必须存在由 task.attrs 建立的 active throttle runtime");
            assertEquals(9L, activeRt.getRunKey().getRunEpoch(),
                    "activeRuntime epoch 应等于 task.attrs.throttleRunEpoch=9，未被启动流程覆盖为 0");
            assertTrue(activeRt.isProtectedRun(), "activeRuntime 应保持 protectedRun=true");
            assertNotNull(activeRt.getLatestPolicyDto(), "activeRuntime 必须加载生效 throttlePolicy");
            assertEquals(5L, activeRt.getLatestPolicyDto().getDesiredVersion());
            assertTrue(activeRt.getController().isPhaseEnabled(ThrottlePhase.CDC),
                    "CDC 阶段主动限速策略必须生效");

            int consumerBatchesBefore = pgPair.source().streamReadConsumerBatches();
            long batchSeqBefore = activeRt.currentBatchSeq();
            List<Map<String, Object>> singleBatch = new ArrayList<>(6);
            for (int i = 1; i <= 6; i++) {
                singleBatch.add(row(i, "sliced_" + i));
            }
            // 单批次投递 6 条事件，在 increaseReadSize=20 下经 1 次回调交付并在 eventsPerSec=20 (normalBurst=2) 策略下切分为 >= 3 个独立切片
            pgPair.source().emitInsertBatch(table, singleBatch);

            EngineFeatureHarness.awaitRowCount(pgPair.targetJdbc(), table, 6L, Duration.ofSeconds(60));
            int consumerBatchesDelta = pgPair.source().streamReadConsumerBatches() - consumerBatchesBefore;
            long slicesDispatched = activeRt.currentBatchSeq() - batchSeqBefore;
            System.out.println("[eng03_2_15] consumerBatchesDelta=" + consumerBatchesDelta + ", slicesDispatched=" + slicesDispatched);
            assertEquals(1, consumerBatchesDelta,
                    "单批 6 条事件在 increaseReadSize=20 下应经恰好 1 次 streamRead consumer.accept 回调交付，实际=" + consumerBatchesDelta);
            assertTrue(slicesDispatched >= 3L,
                    "单批 6 条在 eventsPerSec=20 策略下应真实切分为 >= 3 个限速切片，实际 slicesDispatched=" + slicesDispatched);
            assertEquals("sliced_6", pgPair.targetJdbc().queryRowByPk(table, "id", 6).get("name"));
            String finalTaskId = taskId;
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200),
                    () -> Long.valueOf(6L).equals(EngineFeatureHarness.extractFakePdkStreamSeq(harness.tm(), finalTaskId)),
                    "多切片全部落真 PG 后 TM streamOffset seq 应精确推进至 6");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            try {
                if (taskId != null) {
                    harness.stopCleanly(taskId);
                }
            } finally {
                registry.closeRuntime(e2eTaskIdHex, true, "it-e2e-cleanup");
                harness.tm().clearCustomEndpoints();
                pgPair.targetJdbc().dropTableIfExists(table);
            }
        }
    }

    private void verifyPgPointTypeBranch(String prefix, String pointType, Long dateTime) throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair(prefix);
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        String sourceNodeId = "pg-src-" + table;

        TaskDto task = TaskDtoBuilder.buildPureCdcTask(
                harness.newObjectIdHex(), "it-eng032-12-" + pointType,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDto.SyncPoint sp = task.getSyncPoints().get(0);
        sp.setNodeId(sourceNodeId);
        sp.setPointType(pointType);
        sp.setDateTime(dateTime);

        // 1. 精确校验源端 initBatchAndStreamOffsetFirstTime(825-831) 对 eventTime/sourceTime/offsetStartTime 的写入及 timestampToStreamOffset 入参
        Long[] capturedTsArg = new Long[1];
        SyncProgress initSp = runInitFirstTimeProbe(task, sourceNodeId, ts -> capturedTsArg[0] = ts);
        if (dateTime != null) {
            assertEquals(dateTime, capturedTsArg[0], "pointType=" + pointType + " 应将 dateTime 传给 timestampToStreamOffset");
            assertEquals(dateTime, initSp.getOffsetStartTime(), "pointType=" + pointType + " 应写入 syncProgress.offsetStartTime");
            assertEquals(dateTime, initSp.getEventTime(), "pointType=" + pointType + " 应写入 syncProgress.eventTime");
            assertEquals(dateTime, initSp.getSourceTime(), "pointType=" + pointType + " 应写入 syncProgress.sourceTime");
        } else {
            assertNull(capturedTsArg[0], "pointType=current 应传 null 给 timestampToStreamOffset");
            assertNull(initSp.getOffsetStartTime(), "pointType=current 的 offsetStartTime 应为 null");
        }

        // 2. 端到端真 PG 纯增量启动：首条心跳快照携带启动时间且实时 WAL 增量精准落库
        String taskId = harness.prepareAndStartCdc(pair, task, simplePgFields(), sourceNodeId);
        try {
            if (dateTime != null) {
                ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                        () -> hasSyncProgressTimestamp(taskId, dateTime),
                        "pointType=" + pointType + " 首条心跳 syncProgress 快照应携带 dateTime=" + dateTime);
            }
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "pt_" + pointType);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1,
                    Map.of("name", "pt_" + pointType), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopAndCleanupPg(taskId, pair, table);
        }
    }

    private SyncProgress runInitFirstTimeProbe(
            TaskDto task, String sourceNodeId, java.util.function.Consumer<Long> capturedArg) {
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        when(ctx.getTaskDto()).thenReturn(task);
        TableNode srcNode = new TableNode();
        srcNode.setId(sourceNodeId);
        srcNode.setName("source-db");
        doReturn(srcNode).when(ctx).getNode();

        ConnectorNode connNode = mock(ConnectorNode.class);
        ConnectorFunctions funcs = new ConnectorFunctions();
        funcs.supportTimestampToStreamOffset((c, ts) -> {
            capturedArg.accept(ts);
            return Map.of("ts", ts != null ? ts : 0L);
        });
        when(connNode.getConnectorFunctions()).thenReturn(funcs);
        when(connNode.getConnectorContext()).thenReturn(mock(io.tapdata.pdk.apis.context.TapConnectorContext.class));
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(connNode).applyClassLoaderContext(any(Runnable.class));

        TestableInitOffsetSourceNode node = new TestableInitOffsetSourceNode(ctx, connNode);
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(node, "syncType", io.tapdata.flow.engine.V2.util.SyncTypeEnum.CDC);
        node.invokeInitFirstTime(task);
        return (SyncProgress) ReflectionTestUtils.getField(node, "syncProgress");
    }

    private boolean hasSyncProgressTimestamp(String taskId, long expectedDateTime) {
        for (Map<String, Object> snap : harness.tm().getSyncProgressHistory(taskId)) {
            for (Object val : snap.values()) {
                if (val == null) {
                    continue;
                }
                try {
                    JsonNode node = JSON_MAPPER.readTree(String.valueOf(val));
                    JsonNode st = node.get("sourceTime");
                    JsonNode et = node.get("eventTime");
                    if ((st != null && !st.isNull() && st.asLong() == expectedDateTime)
                            || (et != null && !et.isNull() && et.asLong() == expectedDateTime)) {
                        return true;
                    }
                } catch (Exception ignored) {
                    // ignore
                }
            }
        }
        return false;
    }

    private long countMonitoringLogs(String taskId, String substring) {
        return harness.tm().getMonitoringLogs(taskId).stream()
                .filter(log -> String.valueOf(log).contains(substring))
                .count();
    }

    private String extractPgSlotNameFromLogs(String taskId) {
        java.util.regex.Pattern pattern = java.util.regex.Pattern.compile("slotName:([A-Za-z0-9_]+)");
        for (Map<String, Object> log : harness.tm().getMonitoringLogs(taskId)) {
            java.util.regex.Matcher m = pattern.matcher(String.valueOf(log));
            if (m.find()) {
                return m.group(1);
            }
        }
        return null;
    }

    private static boolean isPgReplicationSlotActive(DirectDbVerifiers.DirectJdbcVerifier sourceJdbc, String slotName) {
        try {
            List<Map<String, Object>> rows = sourceJdbc.queryRows(
                    "SELECT active FROM pg_replication_slots WHERE slot_name = ?", slotName);
            return !rows.isEmpty() && Boolean.TRUE.equals(rows.get(0).get("active"));
        } catch (Exception e) {
            return false;
        }
    }

    private static TestableThrottledSourceNode buildThrottledSourceProbe(
            String taskIdHex, SyncProgress syncProgress, AtomicBoolean running, java.util.function.Consumer<TapdataEvent> onEnqueue) {
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId(taskIdHex));
        taskDto.setName("it-slice-probe");
        taskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TableNode srcNode = new TableNode();
        srcNode.setId("src-slice");
        srcNode.setName("src-slice");
        when(ctx.getTaskDto()).thenReturn(taskDto);
        doReturn(srcNode).when(ctx).getNode();

        TestableThrottledSourceNode node = new TestableThrottledSourceNode(ctx, running, onEnqueue);
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(node, "syncProgress", syncProgress);
        ReflectionTestUtils.setField(node, "cdcDelayCalculation", new CdcDelayDisable());
        ReflectionTestUtils.setField(node, "sourceRunnerLock", new ReentrantLock(true));
        ReflectionTestUtils.setField(node, "streamReadCallbackLock", new ReentrantLock(true));
        ReflectionTestUtils.setField(node, "needAdjustBatchSize", false);
        return node;
    }

    private static final class TestableInitOffsetSourceNode extends HazelcastSourcePdkDataNode {
        private final ConnectorNode connectorNode;

        TestableInitOffsetSourceNode(DataProcessorContext ctx, ConnectorNode connectorNode) {
            super(ctx);
            this.connectorNode = connectorNode;
        }

        @Override
        public ConnectorNode getConnectorNode() {
            return connectorNode;
        }

        @Override
        public void enqueue(TapdataEvent tapdataEvent) {
            // no-op for offset init probe
        }

        void invokeInitFirstTime(TaskDto taskDto) {
            initBatchAndStreamOffsetFirstTime(taskDto);
        }
    }

    private static final class TestableTargetCallbackNode extends HazelcastTargetPdkDataNode {
        TestableTargetCallbackNode(DataProcessorContext ctx) {
            super(ctx);
        }

        boolean invokeFlushOffsetCallback(TapdataEvent event, SyncProgress sp) {
            return flushOffsetCallback(event, sp);
        }
    }

    private static final class TestableThrottledSourceNode extends HazelcastSourcePdkDataNode {
        private final AtomicBoolean running;
        private final java.util.function.Consumer<TapdataEvent> onEnqueue;

        TestableThrottledSourceNode(
                DataProcessorContext ctx,
                AtomicBoolean running,
                java.util.function.Consumer<TapdataEvent> onEnqueue) {
            super(ctx);
            this.running = running;
            this.onEnqueue = onEnqueue;
        }

        @Override
        public boolean isRunning() {
            return running.get();
        }

        @Override
        public Integer getIncreaseReadSize() {
            return 100;
        }

        @Override
        public void enqueue(TapdataEvent tapdataEvent) {
            onEnqueue.accept(tapdataEvent);
        }

        @Override
        protected List<TapdataEvent> wrapTapdataEvent(List<TapEvent> events, SyncStage syncStage, Object offsetObj) {
            List<TapdataEvent> out = new ArrayList<>(events.size());
            for (TapEvent e : events) {
                TapdataEvent td = new TapdataEvent();
                td.setTapEvent(e);
                td.setSyncStage(syncStage);
                td.setStreamOffset(offsetObj);
                td.setSourceTime(e.getTime());
                out.add(td);
            }
            return out;
        }
    }

    @SuppressWarnings("unchecked")
    private static TapStreamReadConsumer<?, Object> invokeGenerateStreamReadConsumer(
            HazelcastSourcePdkDataNode node, ConnectorNode connNode) throws Exception {
        java.lang.reflect.Method m = HazelcastSourcePdkDataNode.class.getDeclaredMethod(
                "generateStreamReadConsumer", ConnectorNode.class, PDKMethodInvoker.class);
        m.setAccessible(true);
        return (TapStreamReadConsumer<?, Object>) m.invoke(node, connNode, null);
    }

    private static EngineFeatureHarness.DbPair newPgPair(String prefix) {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres(prefix);
        pair.sourceSpec().config.put("logPluginName", "pgoutput");
        return pair;
    }

    private static FakePdkToPgPair newFakePdkToPgPair(String prefix) {
        RealConnectorGate.require("postgresql");
        String table = harness.uniqueTable(prefix);
        FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_" + prefix).withDefaultTable(table);
        harness.onClose(srcEp::close);
        TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(harness.newObjectIdHex(), srcEp.hubKey())
                .name("fake-src-" + table);

        DbForgeLeasePool.LeaseEndpoint tgt = DbForgeProvisioner.acquireSlot("pg_tgt", DbType.POSTGRESQL);
        String schema = (tgt.schema() != null && !tgt.schema().isBlank()) ? tgt.schema() : "public";
        TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.postgresql(
                harness.newObjectIdHex(), tgt.host(), tgt.port(), tgt.username(), tgt.password(), tgt.database(), schema)
                .name("pg-tgt-" + table);
        DirectDbVerifiers.DirectJdbcVerifier tgtJdbc = DirectDbVerifiers.jdbc(
                "jdbc:postgresql://" + tgt.host() + ":" + tgt.port() + "/" + tgt.database(),
                tgt.username(), tgt.password());
        harness.onClose(() -> tgtJdbc.dropTableIfExists(table));
        return new FakePdkToPgPair(table, srcSpec, tgtSpec, srcEp, tgtJdbc);
    }

    private static void stopAndCleanupPg(String taskId, EngineFeatureHarness.DbPair pair, String... tables) {
        try {
            harness.stopCleanly(taskId);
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

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }

    private static void restoreProp(String key, String prev) {
        if (prev == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, prev);
        }
    }

    private record FakePdkToPgPair(
            String table,
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            FakePdkHub.Endpoint source,
            DirectDbVerifiers.DirectJdbcVerifier targetJdbc) {
    }
}
