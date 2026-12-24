package io.tapdata.engine.it;

import com.tapdata.entity.SyncStage;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.error.TaskTargetProcessorExCode_15;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.concurrent.BarrierEvent;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.concurrent.PartitionConcurrentProcessor;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.concurrent.partitioner.KeysPartitioner;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.concurrent.selector.PartitionKeySelector;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-03.4 镜像完整性告警（TAP-12467 / TAP-13233）与 {@link PartitionConcurrentProcessor} 并发分片守卫（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code ENG-03-11}、{@code ENG-03-12}、{@code ENG-03.4-01}、{@code ENG-03.4-02} 共 4 条零外库用例。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-03.4 缺失 before-image 告警、稀疏 UPDATE_AFTER 完整性开关与并发分片 15023/屏障退化（Fake-PDK 零外库）")
class CdcTransactionAndIntegrityFakePdkIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithoutDbForge();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-03-11 引擎透传缺 before-image 的 UPDATE 及连接器 Log.alert 数据完整性告警链路不中断任务（TAP-12467）")
    void eng03_11_missingBeforeImageLogsErrorAndEmitsDataIntegrityAlertWithoutStoppingTask() {
        // 职责边界说明：由模拟目标连接器检测 before==null 并调用 TapConnectorContext.getLog().alert(...)，
        // 本用例端到端验证引擎透传 before==null 事件，以及 TaskLogger -> ObsHttpTMLog4jAppender + HttpTaskAlertPublisher 告警链路不中断任务
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("tx11_alert");
        String table = pair.table();
        pair.source().seedBatchRow(table, row(1, "init_v1"));
        pair.target().alertOnMissingBefore(true);

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng034-11-missing-before",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        String taskId = harness.prepareAndStartCdc(
                pair, task, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        try {
            pair.target().awaitTargetRowValue(table, 1, "name", "init_v1", Duration.ofSeconds(30));

            // 投递缺失 before-image 的增量 UPDATE
            pair.source().emitUpdate(table, null, row(1, "no_before_v2"));
            pair.target().awaitTargetRowValue(table, 1, "name", "no_before_v2", Duration.ofSeconds(30));

            // 1. 验证目标真实收到 before == null 的 TapUpdateRecordEvent
            boolean sawNullBeforeUpdate = pair.target().writtenRecords().stream()
                    .filter(TapUpdateRecordEvent.class::isInstance)
                    .map(TapUpdateRecordEvent.class::cast)
                    .anyMatch(u -> u.getBefore() == null && "no_before_v2".equals(u.getAfter().get("name")));
            assertTrue(sawNullBeforeUpdate, "引擎应透传缺失 before-image 的 UPDATE 事件至目标连接器");

            // 2. 验证 HttpTaskAlertPublisher 向 MockTM POST alarm/task-alerts 上报 DATA_INTEGRITY 告警
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> !harness.tm().getTaskAlerts(taskId).isEmpty(),
                    "MockTM 应收到 alarm/task-alerts 数据完整性告警");
            Map<String, Object> alertPayload = harness.tm().getTaskAlerts(taskId).get(0);
            assertEquals(taskId, String.valueOf(alertPayload.get("taskId")));
            assertTrue(String.valueOf(alertPayload.get("message")).contains("Missing before-image"),
                    "告警消息应包含 Missing before-image，实际=" + alertPayload);

            // 3. 验证 MonitoringLogs 记入 ERROR 级日志并携带 alert=true 标签
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> harness.tm().getMonitoringLogs(taskId).stream().anyMatch(log ->
                            "ERROR".equalsIgnoreCase(String.valueOf(log.get("level")))
                                    && String.valueOf(log.get("message")).contains("Missing before-image")
                                    && String.valueOf(log.get("logTags")).contains("alert=true")),
                    "MonitoringLogs 应记录 ERROR 级 alert=true 日志");

            // 4. 验证 alert() 不中断任务，后续完整 UPDATE 持续正常落库
            pair.source().emitUpdate(table, row(1, "no_before_v2"), row(1, "healthy_v3"));
            pair.target().awaitTargetRowValue(table, 1, "name", "healthy_v3", Duration.ofSeconds(30));
            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId));
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03-12 引擎 JS 删除 UPDATE_AFTER 字段后透传稀疏 after、removedFields 与完整表元数据契约（TAP-13233 源码纠偏）")
    void eng03_12_sparseUpdateAfterIntegrityToggleLenientVsStrict() {
        // 源码纠偏：经查外部连接器仓 tapdata-connectors，TAP-13233 目标侧稀疏 UPDATE_AFTER 完整性校验开关归属 paimon-connector
        // （PaimonConfig + PaimonDmlImageValidator），本仓 tapdata 引擎不存在该开关；
        // 本 L1 用例聚焦验证本仓真实引擎职责：JS 加工节点从 UPDATE_AFTER 删除字段后，引擎原样透传稀疏 after（不静默补齐缺字段）、
        // 完整保留源端 removedFields 与 before，并保持目标完整表结构元数据供下游连接器校验
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("tx12_sparse_pass");
        String table = pair.table();
        pair.source().withTable(threeColTapTable(table));
        pair.target().withTable(threeColTapTable(table));
        pair.source().seedBatchRow(table, threeColRow(1, "init", "keep_orig"));

        TaskDto task = TaskDtoBuilder.syncPipeline(
                        harness.newObjectIdHex(), "it-eng034-12-sparse-passthrough",
                        pair.sourceSpec().id, table,
                        pair.targetSpec().id, table)
                .addStandardJs("js-drop-extra",
                        "if (context.op === 'u' && record.name === 'updated_sparse') { delete record.extra; } return record;")
                .build();
        String taskId = harness.prepareAndStartCdc(pair, task, threeColFields());
        try {
            pair.target().awaitTargetRowValue(table, 1, "extra", "keep_orig", Duration.ofSeconds(30));

            // 1. 投递携带源端 removedFields=["legacy_col"] 的增量 UPDATE，由 JS 删除 extra 字段
            TapUpdateRecordEvent updateEv = TapUpdateRecordEvent.create()
                    .table(table)
                    .before(threeColRow(1, "init", "keep_orig"))
                    .after(threeColRow(1, "updated_sparse", "dropped_by_js"))
                    .removedFields(List.of("legacy_col"))
                    .referenceTime(System.currentTimeMillis());
            pair.source().emitEvent(updateEv);

            // 2. 投递对照组 INSERT（JS 不删字段），验证仅 UPDATE 的 after 保持稀疏
            pair.source().emitInsert(table, threeColRow(2, "sentinel_full", "full_ok"));
            pair.target().awaitTargetRowValue(table, 1, "name", "updated_sparse", Duration.ofSeconds(30));
            pair.target().awaitTargetRowValue(table, 2, "extra", "full_ok", Duration.ofSeconds(30));

            // 验证目标 writeRecord 真实收到的 TapUpdateRecordEvent：稀疏 after 不含 extra（引擎未静默补齐）、before 完整、removedFields 透传
            TapUpdateRecordEvent capturedUpdate = pair.target().writtenRecords().stream()
                    .filter(TapUpdateRecordEvent.class::isInstance)
                    .map(TapUpdateRecordEvent.class::cast)
                    .filter(u -> u.getAfter() != null && "updated_sparse".equals(u.getAfter().get("name")))
                    .findFirst()
                    .orElse(null);
            assertNotNull(capturedUpdate, "目标 writeRecord 应收到经 JS 加工后的增量 UPDATE 事件");
            assertFalse(capturedUpdate.getAfter().containsKey("extra"),
                    "引擎必须透传 JS 删除后的稀疏 UPDATE_AFTER（不得静默补齐 extra），实际 after=" + capturedUpdate.getAfter());
            assertEquals(1, ((Number) capturedUpdate.getAfter().get("id")).intValue());
            assertEquals("keep_orig", capturedUpdate.getBefore().get("extra"), "UPDATE before 应保持原值完整");
            assertEquals(List.of("legacy_col"), capturedUpdate.getRemovedFields(),
                    "引擎必须完整透传 TapUpdateRecordEvent.removedFields 给目标连接器");

            // 验证目标落盘行与对照组 INSERT 行、以及完整 3 列元数据均未被意外破坏
            Map<String, Object> sparseTargetRow = pair.target().targetRow(table, 1);
            assertNotNull(sparseTargetRow);
            assertFalse(sparseTargetRow.containsKey("extra"), "目标落盘稀疏行不含被删列 extra");
            Map<String, Object> fullTargetRow = pair.target().targetRow(table, 2);
            assertNotNull(fullTargetRow);
            assertEquals("full_ok", fullTargetRow.get("extra"), "对照组 INSERT 应保持完整 3 列");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.4-01 并发增量写遇 TapDeleteRecordEvent 且 partitionValue == null 快败抛 15023")
    void eng03_4_01_concurrentDeleteWithNullPartitionValueFailsFastWith15023() {
        // 1. 端到端真实引擎任务：开启 cdcConcurrentWriteNum=4，投递 before==null 的 DELETE 触发 15023 快败
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("tx01_15023");
        String table = pair.table();
        pair.source().seedBatchRow(table, row(1, "init_concurrent"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng034-01-15023",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureTargetWrite(task, null, null, null, null, 4, null);

        String taskId = harness.prepareAndStartCdc(
                pair, task, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        try {
            pair.target().awaitTargetRowCount(table, 1L, Duration.ofSeconds(30));

            // 构造 before == null 的 TapDeleteRecordEvent -> TapEventPartitionKeySelector 返回 null -> 抛 15023
            TapDeleteRecordEvent nullBeforeDelete = TapDeleteRecordEvent.create()
                    .table(table)
                    .referenceTime(System.currentTimeMillis());
            nullBeforeDelete.setBefore(null);
            pair.source().emitEvent(nullBeforeDelete);

            harness.awaitTaskError(taskId, 60);
            // 15023 使用单参 TapCodeException(code) 构造（message==null），saveErrorEvent:1122 跳过空 message 不写入 Task.errorEvents，
            // 端到端真实错误码与堆栈记录在 MonitoringLogs 中
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> harness.tm().getMonitoringLogs(taskId).stream().anyMatch(log -> {
                        String text = String.valueOf(log);
                        return text.contains(TaskTargetProcessorExCode_15.CONCURRENT_PROCESSOR_PARTITION_VALUE_NULL)
                                || text.contains("toSingleMode");
                    }),
                    "并发增量写遇 partitionValue==null 的 DELETE 应在 MonitoringLogs 中记录 15023 / toSingleMode 失败日志");
        } finally {
            harness.stopIfRunning(taskId);
        }

        // 2. 精确核对 PartitionConcurrentProcessor#process 遇 partitionValue==null 向 errorHandle 交付精确 TapCodeException(15023)
        DataProcessorContext mockCtx = mock(DataProcessorContext.class);
        TaskDto mockTask = new TaskDto();
        mockTask.setId(new ObjectId());
        mockTask.setName("it-15023-direct");
        when(mockCtx.getTaskDto()).thenReturn(mockTask);
        PartitionConcurrentProcessor directProc = new PartitionConcurrentProcessor(
                4, 16, new KeysPartitioner(),
                new PartitionKeySelector<TapEvent, Object, Map<String, Object>>() {
                    @Override
                    public List<Object> select(TapEvent event, Map<String, Object> r) {
                        return null;
                    }

                    @Override
                    public List<Object> convert2OriginValue(List<Object> values) {
                        return values;
                    }
                },
                events -> { }, ev -> { }, (t, msg) -> { }, () -> true, mockCtx);
        try {
            RuntimeException wrapped = assertThrows(RuntimeException.class,
                    () -> directProc.process(List.of(wrapCdcDelete(table, null)), true));
            Throwable root = wrapped;
            TapCodeException found = null;
            while (root != null) {
                if (root instanceof TapCodeException tce) {
                    found = tce;
                    break;
                }
                root = root.getCause();
            }
            assertNotNull(found, "process 遇 partitionValue==null 抛出的异常链应包含 TapCodeException，实际=" + wrapped);
            assertEquals(TaskTargetProcessorExCode_15.CONCURRENT_PROCESSOR_PARTITION_VALUE_NULL, found.getCode());
        } finally {
            directProc.forceStop();
        }
    }

    @Test
    @DisplayName("ENG-03.4-02 并发增量写遇分片键含 null 元素的 DELETE 经屏障切单线程并在后续事件恢复并发")
    void eng03_4_02_concurrentDeleteWithNullElementSwitchesToSingleModeViaBarrierAndRecovers() {
        // 1. 精确验证 PartitionConcurrentProcessor 屏障状态机：并发 -> [k1, null] DELETE 触发第 1 次屏障切单线程 -> 非空键触发第 2 次屏障恢复并发
        DataProcessorContext mockCtx = mock(DataProcessorContext.class);
        TaskDto mockTask = new TaskDto();
        mockTask.setId(new ObjectId());
        mockTask.setName("it-eng034-02-barrier");
        when(mockCtx.getTaskDto()).thenReturn(mockTask);

        AtomicInteger barrierCount = new AtomicInteger(0);
        List<String> processedSequence = new CopyOnWriteArrayList<>();
        AtomicReference<Throwable> procErr = new AtomicReference<>();

        PartitionKeySelector<TapEvent, Object, Map<String, Object>> compositeSelector =
                new PartitionKeySelector<>() {
                    @Override
                    public List<Object> select(TapEvent event, Map<String, Object> r) {
                        if (r == null) {
                            return null;
                        }
                        return Arrays.asList(r.get("k1"), r.get("k2"));
                    }

                    @Override
                    public List<Object> convert2OriginValue(List<Object> values) {
                        return values;
                    }
                };

        PartitionConcurrentProcessor processor = new PartitionConcurrentProcessor(
                4, 16, new KeysPartitioner(), compositeSelector,
                batch -> {
                    for (TapdataEvent td : batch) {
                        TapEvent te = td.getTapEvent();
                        if (te instanceof TapInsertRecordEvent ins) {
                            processedSequence.add("I:" + ins.getAfter().get("k1") + ":" + ins.getAfter().get("k2"));
                        } else if (te instanceof TapDeleteRecordEvent del) {
                            processedSequence.add("D:" + del.getBefore().get("k1") + ":" + del.getBefore().get("k2"));
                        }
                    }
                },
                ev -> { },
                (t, msg) -> procErr.set(t),
                () -> true,
                mockCtx) {
            @Override
            protected BarrierEvent generateBarrierEvent() throws InterruptedException {
                barrierCount.incrementAndGet();
                return super.generateBarrierEvent();
            }
        };
        processor.start();
        try {
            Map<String, Object> r1 = compositeRow(1, 10, "a");
            Map<String, Object> r2 = compositeRow(2, 20, "b");
            Map<String, Object> delPartialNull = new LinkedHashMap<>();
            delPartialNull.put("k1", 1);
            delPartialNull.put("k2", null);
            Map<String, Object> r3 = compositeRow(3, 30, "c");
            Map<String, Object> r4 = compositeRow(4, 40, "d");

            List<TapdataEvent> events = List.of(
                    wrapCdcInsert("t_comp", r1),
                    wrapCdcInsert("t_comp", r2),
                    wrapCdcDelete("t_comp", delPartialNull),
                    wrapCdcInsert("t_comp", r3),
                    wrapCdcInsert("t_comp", r4)
            );
            processor.process(events, false);

            assertNull(procErr.get(), "含 null 元素的 DELETE 不应报错，实际=" + procErr.get());
            // 2 次来自 toSingleMode（切单线程 + 恢复并发）+ 1 次来自 process(..., async=false) 末尾 waitingForProcessToCurrent() 排空屏障 = 3
            assertEquals(3, barrierCount.get(),
                    "遇含 null 元素的 DELETE 应触发 2 次 toSingleMode 屏障（切单线程+恢复并发）及 1 次同步收尾屏障（共 3 次）");
            assertEquals(5, processedSequence.size());
            int delIdx = processedSequence.indexOf("D:1:null");
            assertTrue(delIdx >= 2, "屏障应确保前置并发事件先于单线程 DELETE 执行，序列=" + processedSequence);
            assertTrue(processedSequence.indexOf("I:3:30") > delIdx && processedSequence.indexOf("I:4:40") > delIdx,
                    "屏障应确保后续并发事件在单线程 DELETE 完成后执行，序列=" + processedSequence);
        } finally {
            processor.stop();
        }

        // 2. 端到端 Fake-PDK 复合主键并发增量写任务，穿插部分键为 null 的 DELETE 后继续并发写入零报错
        EngineFeatureHarness.FakePdkPair e2ePair = harness.fakePdkToFakePdk("tx02_e2e_barrier");
        String table = e2ePair.table();
        e2ePair.source().withTable(compositeTapTable(table));
        e2ePair.target().withTable(compositeTapTable(table));

        TaskDto e2eTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng034-02-e2e",
                e2ePair.sourceSpec().id, e2ePair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureTargetWrite(e2eTask, null, null, null, null, 4, null);
        String taskId = harness.prepareAndStartCdc(e2ePair, e2eTask, compositeFields());
        try {
            e2ePair.source().emitInsert(table, compositeRow(1, 10, "v1"));
            e2ePair.source().emitInsert(table, compositeRow(2, 20, "v2"));
            Map<String, Object> partialDelete = new LinkedHashMap<>();
            partialDelete.put("k1", 1);
            partialDelete.put("k2", null);
            e2ePair.source().emitDelete(table, partialDelete);
            e2ePair.source().emitInsert(table, compositeRow(3, 30, "v3"));

            e2ePair.target().awaitTargetRowCount(table, 3L, Duration.ofSeconds(30));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "端到端穿插部分空键 DELETE 不应触发 15023 或错误事件");
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    private static TapdataEvent wrapCdcInsert(String table, Map<String, Object> after) {
        TapdataEvent td = new TapdataEvent();
        td.setSyncStage(SyncStage.CDC);
        td.setSourceTime(System.currentTimeMillis());
        td.setTapEvent(TapInsertRecordEvent.create().table(table).after(after).referenceTime(System.currentTimeMillis()));
        return td;
    }

    private static TapdataEvent wrapCdcDelete(String table, Map<String, Object> before) {
        TapdataEvent td = new TapdataEvent();
        td.setSyncStage(SyncStage.CDC);
        td.setSourceTime(System.currentTimeMillis());
        TapDeleteRecordEvent del = TapDeleteRecordEvent.create().table(table).referenceTime(System.currentTimeMillis());
        del.setBefore(before);
        td.setTapEvent(del);
        return td;
    }

    private static TapTable threeColTapTable(String tableName) {
        TapTable t = new TapTable(tableName);
        TapField id = new TapField("id", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(Integer.MIN_VALUE))
                        .maxValue(BigDecimal.valueOf(Integer.MAX_VALUE)))
                .primaryKeyPos(1).nullable(false);
        id.setPrimaryKey(true);
        t.add(id);
        t.add(new TapField("name", "STRING").tapType(new TapString().bytes(65535L)).nullable(true));
        t.add(new TapField("extra", "STRING").tapType(new TapString().bytes(65535L)).nullable(true));
        return t;
    }

    private static List<Field> threeColFields() {
        Field id = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10}", false, 2);
        Field extra = TaskFixture.field("extra", "STRING", "{\"type\":10}", false, 3);
        return List.of(id, name, extra);
    }

    private static TapTable compositeTapTable(String tableName) {
        TapTable t = new TapTable(tableName);
        TapField k1 = new TapField("k1", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(Integer.MIN_VALUE))
                        .maxValue(BigDecimal.valueOf(Integer.MAX_VALUE)))
                .primaryKeyPos(1).nullable(false);
        k1.setPrimaryKey(true);
        TapField k2 = new TapField("k2", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(Integer.MIN_VALUE))
                        .maxValue(BigDecimal.valueOf(Integer.MAX_VALUE)))
                .primaryKeyPos(2).nullable(false);
        k2.setPrimaryKey(true);
        t.add(k1);
        t.add(k2);
        t.add(new TapField("val", "STRING").tapType(new TapString().bytes(65535L)).nullable(true));
        return t;
    }

    private static List<Field> compositeFields() {
        Field k1 = TaskFixture.field("k1", "INT", "{\"type\":8}", true, 1);
        k1.setPrimaryKeyPosition(1);
        Field k2 = TaskFixture.field("k2", "INT", "{\"type\":8}", true, 2);
        k2.setPrimaryKeyPosition(2);
        Field val = TaskFixture.field("val", "STRING", "{\"type\":10}", false, 3);
        return List.of(k1, k2, val);
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }

    private static Map<String, Object> threeColRow(int id, String name, String extra) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        m.put("extra", extra);
        return m;
    }

    private static Map<String, Object> compositeRow(int k1, int k2, String val) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("k1", k1);
        m.put("k2", k2);
        m.put("val", val);
        return m;
    }
}
