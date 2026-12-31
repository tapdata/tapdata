package io.tapdata.engine.it.codec;

import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.entity.task.context.ProcessorBaseContext;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.process.DateProcessorNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import io.tapdata.common.concurrent.SimpleConcurrentProcessorImpl;
import io.tapdata.common.concurrent.TapExecutors;
import io.tapdata.engine.it.EngineFeatureHarness;
import io.tapdata.engine.it.TaskDtoBuilder;
import io.tapdata.engine.it.TaskFixture;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.type.TapMap;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateTimeValue;
import io.tapdata.flow.engine.V2.node.hazelcast.data.batch.DynamicLinkedBlockingQueue;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastDateProcessorNode;
import io.tapdata.flow.engine.V2.util.TapCodecUtil;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-18.2 Fake-PDK 零外库并发编解码与 DateTime 集成测试套件（4 条 PR 必跑）。
 *
 * <p>Refs tapdata/tapdata-baseit#224
 */
@EngineFakePdk
@DisplayName("ENG-18.2 Fake-PDK 并发编解码与 DateTime 完整性套件")
class ConcurrentCodecAndDateTimeFakePdkIT {

    @Test
    @DisplayName("ENG-18.2-001: SOURCE_TO_TAP_VALUE_CONCURRENT=true 多批次全量与 CDC 真实编解码零异常保真")
    void shouldPreserveOrderAndDataUnderConcurrentSourceToTapValue() throws Exception {
        String prevConcurrent = System.getProperty(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_PROP_KEY);
        String prevNum = System.getProperty(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_NUM_PROP_KEY);
        System.setProperty(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_PROP_KEY, "true");
        System.setProperty(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_NUM_PROP_KEY, "4");
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("eng182_conc");
            String table = pair.table();
            registerRichFakeTable(pair, table);

            int totalFullRows = 40;
            Instant baseInstant = Instant.parse("2026-06-15T08:30:00.123Z");
            for (int i = 1; i <= totalFullRows; i++) {
                pair.source().seedBatchRow(table, richRow(
                        i,
                        "user_" + i,
                        new BigDecimal(i + ".25"),
                        baseInstant.plusSeconds(i * 60L),
                        "tier_" + (i % 3),
                        i * 10));
            }

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    h.newObjectIdHex(),
                    "it-eng182-001-concurrent-totapvalue",
                    pair.sourceSpec().id,
                    pair.targetSpec().id,
                    List.of(table));
            TaskDtoBuilder.configureBatchAndConcurrency(task, 8, 8, 200L, null, null);

            String taskId = h.prepareAndStartCdc(pair, task, richFields());

            pair.target().awaitTargetRowCount(table, totalFullRows, Duration.ofSeconds(45));
            for (int i = 1; i <= totalFullRows; i++) {
                Map<String, Object> row = pair.target().targetRow(table, i);
                assertNotNull(row, "全量目标端缺少主键 id=" + i);
                assertEquals("user_" + i, row.get("name"));
                assertNumericEquals(new BigDecimal(i + ".25"), row.get("amount"), "全量 amount 应精确一致 id=" + i);
                assertInstantEquals(baseInstant.plusSeconds(i * 60L), row.get("event_time"), "全量 event_time 应精确一致 id=" + i);
                assertNestedMeta(row.get("meta"), "tier_" + (i % 3), i * 10);
            }

            // CDC Insert / Update / Delete
            Instant cdcInstant = Instant.parse("2026-06-16T12:00:00.456Z");
            pair.source()
                    .emitInsert(table, richRow(41, "cdc_ins_41", new BigDecimal("41.75"), cdcInstant, "cdc_tier", 410))
                    .emitUpdate(table,
                            richRow(1, "user_1", new BigDecimal("1.25"), baseInstant.plusSeconds(60L), "tier_1", 10),
                            richRow(1, "user_1_updated", new BigDecimal("99.50"), cdcInstant.plusSeconds(30L), "vip", 999))
                    .emitDelete(table,
                            richRow(2, "user_2", new BigDecimal("2.25"), baseInstant.plusSeconds(120L), "tier_2", 20));

            pair.target().awaitTargetRowValue(table, 41, "name", "cdc_ins_41", Duration.ofSeconds(30));
            pair.target().awaitTargetRowValue(table, 1, "name", "user_1_updated", Duration.ofSeconds(30));
            pair.target().awaitTargetRowCount(table, totalFullRows, Duration.ofSeconds(30));

            Map<String, Object> row41 = pair.target().targetRow(table, 41);
            assertNotNull(row41);
            assertNumericEquals(new BigDecimal("41.75"), row41.get("amount"), "CDC 新增 amount 应精确一致");
            assertInstantEquals(cdcInstant, row41.get("event_time"), "CDC 新增 event_time 应精确一致");
            assertNestedMeta(row41.get("meta"), "cdc_tier", 410);

            Map<String, Object> row1 = pair.target().targetRow(table, 1);
            assertNotNull(row1);
            assertNumericEquals(new BigDecimal("99.50"), row1.get("amount"), "CDC 更新 amount 应精确一致");
            assertInstantEquals(cdcInstant.plusSeconds(30L), row1.get("event_time"), "CDC 更新 event_time 应精确一致");
            assertNestedMeta(row1.get("meta"), "vip", 999);
            assertNull(pair.target().targetRow(table, 2), "CDC 删除行 id=2 不应残留");

            assertFalse(logs.contains("Concurrent transform to tap value failed"), "不应出现并发转换失败日志");
            logs.assertNoErrors();

            h.stopCleanly(taskId);
        } finally {
            restoreProp(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_PROP_KEY, prevConcurrent);
            restoreProp(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_NUM_PROP_KEY, prevNum);
        }
    }

    @Test
    @DisplayName("ENG-18.2-002: 并发 toTapValue 停机 complete() 漏判 pendingEvents 与在途批次导致尾部事件丢失（Strict XFAIL ENG-DEF-01）")
    void shouldDrainPendingEventsOnConcurrentToTapValueComplete() throws Exception {
        // 构造真实 HazelcastSourcePdkBaseNode（仅用于配置运行字段，不 mock complete() 本体）
        HazelcastSourcePdkBaseNode sourceNode = Mockito.mock(HazelcastSourcePdkBaseNode.class, Mockito.CALLS_REAL_METHODS);
        Node<?> dagNode = Mockito.mock(Node.class);
        Mockito.when(dagNode.getId()).thenReturn("eng182-src-node");
        Mockito.when(dagNode.getName()).thenReturn("eng182-src-node");
        Mockito.when(dagNode.disabledNode()).thenReturn(false);

        DataProcessorContext ctx = Mockito.mock(DataProcessorContext.class);
        Mockito.when(ctx.getNode()).thenReturn((Node) dagNode);
        Mockito.when(ctx.getTaskDto()).thenReturn(null);

        SimpleConcurrentProcessorImpl<List<TapdataEvent>, List<TapdataEvent>> processor =
                TapExecutors.createSimple(2, 4, "eng182-complete-sentinel");
        processor.start();

        CountDownLatch inFlightEntered = new CountDownLatch(1);
        CountDownLatch releaseInFlight = new CountDownLatch(1);
        List<TapdataEvent> offeredEvents = Collections.synchronizedList(new ArrayList<>());

        try {
            ReflectionTestUtils.setField(sourceNode, "dataProcessorContext", ctx);
            ReflectionTestUtils.setField(sourceNode, "processorBaseContext", ctx);
            ReflectionTestUtils.setField(sourceNode, "firstComplete", false);
            ReflectionTestUtils.setField(sourceNode, "running", new AtomicBoolean(true));
            ReflectionTestUtils.setField(sourceNode, "toTapValueConcurrent", Boolean.TRUE);
            ReflectionTestUtils.setField(sourceNode, "toTapValueConcurrentProcessor", processor);
            ReflectionTestUtils.setField(sourceNode, "eventQueue", new DynamicLinkedBlockingQueue<TapdataEvent>(16));
            ReflectionTestUtils.setField(sourceNode, "sourceRunnerFuture", CompletableFuture.completedFuture(null));
            ReflectionTestUtils.setField(sourceNode, "sourceRunnerFirstTime", new AtomicBoolean(true));
            ReflectionTestUtils.setField(sourceNode, "pendingEvent", null);
            ReflectionTestUtils.setField(sourceNode, "pendingEvents", null);
            ReflectionTestUtils.setField(sourceNode, "targetDataNodes", null);
            ReflectionTestUtils.setField(sourceNode, "hazelcastTaskNodeOffer",
                    (io.tapdata.HazelcastTaskNodeOffer) event -> {
                        offeredEvents.add((TapdataEvent) event);
                        return true;
                    });

            // 1. 注入受控延迟哨兵批次：确认停机检查时该批次确已在途（>1s 超出 complete() 内 get(1L, SECONDS)）
            TapdataEvent tailEvent = new TapdataEvent();
            tailEvent.setTapEvent(TapInsertRecordEvent.create().table("t_tail").after(new LinkedHashMap<>(Map.of("id", 999))));
            tailEvent.setSyncStage(com.tapdata.entity.SyncStage.INITIAL_SYNC);
            processor.runAsync(List.of(tailEvent), batch -> {
                inFlightEntered.countDown();
                try {
                    releaseInFlight.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return batch;
            });
            assertTrue(inFlightEntered.await(5, TimeUnit.SECONDS), "受控延迟哨兵批次应已进入并发转换工作线程");

            // 2. 触发真实 complete()：此时 sourceRunnerFuture.isDone()==true、eventQueue.isEmpty()==true、pendingEvent==null，
            //    但 toTapValueConcurrentProcessor 中仍有在途尾部批次未返回！
            sourceNode.complete();
            AtomicBoolean runningAfterComplete = (AtomicBoolean) ReflectionTestUtils.getField(sourceNode, "running");
            assertNotNull(runningAfterComplete);

            // 3. 释放哨兵并再尝试排空：若 running 已被提前置 false，下一次 complete() 直接 return true 丢弃尾部事件
            releaseInFlight.countDown();
            boolean stoppedPrematurely = !runningAfterComplete.get();
            sourceNode.complete();

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#224/ENG-DEF-01",
                    "HazelcastSourcePdkBaseNode.complete() (L1030-L1033) 仅判 pendingEvent 与 eventQueue.isEmpty()，"
                            + "漏判并发模式 pendingEvents 与 toTapValueConcurrentProcessor 在途批次，导致 running 提前置 false 丢失尾部事件",
                    "在途尾部事件未排空前",
                    () -> {
                        assertFalse(stoppedPrematurely,
                                "在途尾部事件未排空前 running 不应被 complete() 提前置 false，实际 offeredEvents=" + offeredEvents.size());
                        assertEquals(1, offeredEvents.size(),
                                "在途尾部事件未排空前应完整送达下游，实际 offeredEvents=" + offeredEvents.size());
                    });
        } finally {
            releaseInFlight.countDown();
            processor.close();
        }
    }

    @Test
    @DisplayName("ENG-18.2-003: StandardJs+AddDateField+DateProcessor 编解码保真(TAP-12251) 及锁定 DateProcessor 非线程安全 HashMap 缺陷（Strict XFAIL ENG-DEF-02）")
    void shouldEncodeJsDateTimeAndLockDateProcessorConcurrentHashMapDefect() throws Exception {
        // Part A: 端到端 Fake-PDK 链路串联 StandardJs(DateTime/TapNumber) -> AddDateField -> DateProcessor(+8h)
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("eng182_jsdate");
            String table = pair.table();

            TapTable tapTable = new TapTable(table);
            TapField idField = new TapField("id", "INT")
                    .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                            .maxValue(BigDecimal.valueOf(2147483647L)))
                    .primaryKeyPos(1).nullable(false);
            idField.setPrimaryKey(true);
            tapTable.add(idField);
            tapTable.add(new TapField("name", "STRING").tapType(new TapString().bytes(255L)).nullable(true));
            tapTable.add(new TapField("biz_time", "DATETIME").tapType(new TapDateTime().fraction(6)).nullable(true));
            tapTable.add(new TapField("js_time", "DATETIME").tapType(new TapDateTime().fraction(6)).nullable(true));
            tapTable.add(new TapField("js_amount", "DOUBLE").tapType(new TapNumber().precision(18).scale(4)).nullable(true));
            tapTable.add(new TapField("added_at", "DATETIME").tapType(new TapDateTime().fraction(6)).nullable(true));
            pair.source().withTable(tapTable);
            pair.target().withTable(tapTable);

            Instant originTime = Instant.parse("2026-05-01T02:00:00.000Z");
            Map<String, Object> seed = new LinkedHashMap<>();
            seed.put("id", 1);
            seed.put("name", "order_1");
            seed.put("biz_time", new DateTime(originTime));
            pair.source().seedBatchRow(table, seed);

            long jsEpochMillis = Instant.parse("2026-05-01T04:00:00.000Z").toEpochMilli();
            String jsScript = "record.js_time = new Date(" + jsEpochMillis + ");\n"
                    + "record.js_amount = 123.45;\n"
                    + "return record;";
            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(),
                            "it-eng182-003-js-adddate-dateproc",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addStandardJs("js-dt", jsScript)
                    .addDateField("add-dt", "added_at")
                    .addDateProcess("shift-dt", List.of("DATETIME"), true, 8)
                    .build();

            Field pk = TaskFixture.field("id", "INT", JsonUtil.toJson(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L)).maxValue(BigDecimal.valueOf(2147483647L))), true, 1);
            pk.setPrimaryKeyPosition(1);
            List<Field> fields = List.of(
                    pk,
                    TaskFixture.field("name", "STRING", JsonUtil.toJson(new TapString().bytes(255L)), false, 2),
                    TaskFixture.field("biz_time", "DATETIME", JsonUtil.toJson(new TapDateTime().fraction(6)), false, 3));

            String taskId = h.prepareAndStartCdc(pair, task, fields);
            pair.target().awaitTargetRowCount(table, 1, Duration.ofSeconds(45));

            Map<String, Object> targetRow = pair.target().targetRow(table, 1);
            assertNotNull(targetRow);
            assertEquals("order_1", targetRow.get("name"));
            assertNotNull(targetRow.get("js_time"), "StandardJs 返回的 DateTime 应成功写入目标");
            assertNumericEquals(new BigDecimal("123.45"), targetRow.get("js_amount"), "StandardJs 返回的数值应成功写入目标");
            assertNotNull(targetRow.get("added_at"), "AddDateField 新增日期字段应写入目标");
            assertInstantEquals(originTime.plus(Duration.ofHours(8)), targetRow.get("biz_time"),
                    "DateProcessor +8h 偏移应准确生效");
            assertFalse(logs.contains("Can't find a codec"), "TAP-12251: 不应出现 Can't find a codec 日志");
            logs.assertNoErrors();

            h.stopCleanly(taskId);
        }

        // Part B: 多线程压测 HazelcastDateProcessorNode.tableFieldMap (HashMap) 竞态缺陷 (L54-L108)
        DateProcessorNode dateNodeDto = new DateProcessorNode();
        dateNodeDto.setId("date-proc-concurrent-race");
        dateNodeDto.setName("date-proc-concurrent-race");
        dateNodeDto.setDataTypes(List.of("DATETIME"));
        dateNodeDto.setAdd(true);
        dateNodeDto.setHours(1);
        dateNodeDto.setEnableConcurrentProcess(true);
        dateNodeDto.setConcurrentNum(8);

        TapTable raceTable = new TapTable(dateNodeDto.getId());
        raceTable.add(new TapField("ts", "DATETIME").tapType(new TapDateTime().fraction(6)));
        TapTableMap<String, TapTable> tableMap = TapTableMap.create(dateNodeDto.getId());
        tableMap.putNew(dateNodeDto.getId(), raceTable, dateNodeDto.getId());

        TaskDto raceTaskDto = new TaskDto();
        raceTaskDto.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        ProcessorBaseContext procCtx = Mockito.mock(ProcessorBaseContext.class);
        Mockito.when(procCtx.getNode()).thenReturn((Node) dateNodeDto);
        Mockito.when(procCtx.getTapTableMap()).thenReturn(tableMap);
        Mockito.when(procCtx.getTaskDto()).thenReturn(raceTaskDto);

        HazelcastDateProcessorNode dateProcessorNode = new HazelcastDateProcessorNode(procCtx);
        assertTrue(dateProcessorNode.supportConcurrentProcess(),
                "HazelcastDateProcessorNode 声明 supportConcurrentProcess() = true");

        Object rawTableFieldMap = ReflectionTestUtils.getField(dateProcessorNode, "tableFieldMap");
        assertNotNull(rawTableFieldMap);

        // 单线程正常对照：验证夹具与真实 tryProcess 链路可正常完成 +1h 运算并写入 1 条线程缓存
        Map<String, Object> baselineAfter = new LinkedHashMap<>();
        Instant baselineOrigin = Instant.parse("2026-05-01T00:00:00Z");
        baselineAfter.put("ts", new TapDateTimeValue(new DateTime(baselineOrigin)));
        TapdataEvent baselineEv = new TapdataEvent();
        baselineEv.setTapEvent(TapInsertRecordEvent.create().table(dateNodeDto.getId()).after(baselineAfter));
        baselineEv.setSyncStage(com.tapdata.entity.SyncStage.INITIAL_SYNC);
        ReflectionTestUtils.invokeMethod(
                dateProcessorNode,
                "tryProcess",
                baselineEv,
                (java.util.function.BiConsumer<TapdataEvent, Object>) (e, res) -> {
                });
        assertEquals(1, ((Map<?, ?>) rawTableFieldMap).size(), "单线程正常对照应向 tableFieldMap 写入 1 个线程键");
        assertEquals(baselineOrigin.plus(Duration.ofHours(1)).toEpochMilli(),
                ((TapDateTimeValue) baselineAfter.get("ts")).getValue().toInstant().toEpochMilli(),
                "单线程正常对照应完成 +1h 时间运算");

        int threads = 24;
        int rounds = 6;
        ConcurrentLinkedQueue<Throwable> raceErrors = new ConcurrentLinkedQueue<>();
        AtomicInteger distinctThreadKeysSubmitted = new AtomicInteger(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            for (int r = 0; r < rounds; r++) {
                final int round = r;
                CyclicBarrier barrier = new CyclicBarrier(threads);
                CountDownLatch done = new CountDownLatch(threads);
                for (int t = 0; t < threads; t++) {
                    final int idx = t;
                    pool.submit(() -> {
                        String prevName = Thread.currentThread().getName();
                        String uniqueName = "date-race-r" + round + "-t" + idx;
                        Thread.currentThread().setName(uniqueName);
                        distinctThreadKeysSubmitted.incrementAndGet();
                        try {
                            barrier.await(5, TimeUnit.SECONDS);
                            Map<String, Object> after = new LinkedHashMap<>();
                            after.put("ts", new TapDateTimeValue(new DateTime(Instant.parse("2026-05-01T00:00:00Z"))));
                            TapdataEvent ev = new TapdataEvent();
                            ev.setTapEvent(TapInsertRecordEvent.create().table(dateNodeDto.getId()).after(after));
                            ev.setSyncStage(com.tapdata.entity.SyncStage.INITIAL_SYNC);
                            ReflectionTestUtils.invokeMethod(
                                    dateProcessorNode,
                                    "tryProcess",
                                    ev,
                                    (java.util.function.BiConsumer<TapdataEvent, Object>) (e, res) -> {
                                    });
                        } catch (Throwable ex) {
                            raceErrors.add(ex);
                        } finally {
                            Thread.currentThread().setName(prevName);
                            done.countDown();
                        }
                    });
                }
                assertTrue(done.await(15, TimeUnit.SECONDS), "并发压测轮次应在超时前完成");
            }
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
        }

        int finalMapSize = ((Map<?, ?>) rawTableFieldMap).size();
        boolean isConcurrentMap = rawTableFieldMap instanceof java.util.concurrent.ConcurrentMap;
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#224/ENG-DEF-02",
                "HazelcastDateProcessorNode (L54-L108) 声明 supportConcurrentProcess()=true，"
                        + "但 tableFieldMap 初始化为非线程安全 HashMap 并在多线程中调用 computeIfAbsent",
                "tableFieldMap 应为线程安全并发容器且并发写入零丢失/零异常",
                () -> {
                    assertTrue(isConcurrentMap && raceErrors.isEmpty() && finalMapSize == distinctThreadKeysSubmitted.get(),
                            "tableFieldMap 应为线程安全并发容器且并发写入零丢失/零异常，实际类型="
                                    + rawTableFieldMap.getClass().getName()
                                    + ", raceErrors=" + raceErrors.size()
                                    + ", observedSize=" + finalMapSize
                                    + "/" + distinctThreadKeysSubmitted.get());
                });
    }

    @Test
    @DisplayName("ENG-18.2-004: TapCodecUtil DateTime 多精度截断与非法日期 V2 标记编码及锁定 Target replaceIllegalDateTime2Null 空指针（Strict XFAIL ENG-DEF-03）")
    void shouldHandleDateTimeScaleIllegalDateAndLockNullDateTimeNpe() {
        // 1. TapCodecUtil.convertForPhysicalTarget 多精度截断 (scale 0 / 3 / 6 / 9)
        LocalDateTime highPrecision = LocalDateTime.of(2026, 7, 1, 10, 20, 30, 123456789);
        int[] scales = {0, 3, 6, 9};
        int[] expectedNanos = {0, 123000000, 123456000, 123456789};
        for (int i = 0; i < scales.length; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ts", new TapDateTimeValue(new DateTime(highPrecision)));
            TapField physical = new TapField("ts", "datetime(" + scales[i] + ")").scale(scales[i]);
            TapCodecUtil.convertForPhysicalTarget(row, null, Map.of("ts", physical), TapCodecsRegistry.create());
            Object converted = row.get("ts");
            assertInstanceOf(LocalDateTime.class, converted, "scale=" + scales[i] + " 应转换为 LocalDateTime");
            assertEquals(expectedNanos[i], ((LocalDateTime) converted).getNano(),
                    "scale=" + scales[i] + " 纳秒截断结果不匹配");
        }

        // 2. 非法日期 V2 字节标记编码往返（TapCodecUtil.createEngineCodecsFilterManger）
        TapCodecsFilterManager engineCodec = TapCodecUtil.createEngineCodecsFilterManger();
        DateTime illegalDt = new DateTime("0000-00-00 00:00:00", DateTime.DATETIME_TYPE);
        Map<String, Object> illegalRow = new LinkedHashMap<>();
        illegalRow.put("bad_dt", new TapDateTimeValue(illegalDt));
        engineCodec.transformFromTapValueMap(illegalRow);
        assertInstanceOf(byte[].class, illegalRow.get("bad_dt"), "非法 DateTime 应编码为 V2 字节数组标记");

        engineCodec.transformToTapValueMap(illegalRow, Map.of("bad_dt", new TapField("bad_dt", "DATETIME")));
        Object restored = illegalRow.get("bad_dt");
        assertInstanceOf(TapDateTimeValue.class, restored, "V2 非法日期字节应还原为 TapDateTimeValue");
        assertTrue(((TapDateTimeValue) restored).getValue().isContainsIllegal(), "还原后的 DateTime 应保留 containsIllegal=true");

        // 3. Target 真实入口 replaceIllegalDateWithNullIfNeed：合法非法日期置 null + 空内部 DateTime 包装触发 NPE
        HazelcastTargetPdkBaseNode targetNode = Mockito.mock(HazelcastTargetPdkBaseNode.class, Mockito.CALLS_REAL_METHODS);
        ReflectionTestUtils.setField(targetNode, "illegalDateAcceptable", false);

        Map<String, Object> illegalAfter = new LinkedHashMap<>();
        illegalAfter.put("bad_dt", new TapDateTimeValue(illegalDt));
        TapInsertRecordEvent illegalEvent = TapInsertRecordEvent.create().table("t_illegal").after(illegalAfter);
        illegalEvent.setContainsIllegalDate(true);
        ReflectionTestUtils.invokeMethod(targetNode, "replaceIllegalDateWithNullIfNeed", illegalEvent);
        assertNull(illegalEvent.getAfter().get("bad_dt"), "目标不支持非法日期时应将非法 TapDateTimeValue 置 null");

        // 构造真实事件：containsIllegalDate=true 且包含 TapDateTimeValue(null) 包装值
        Map<String, Object> nullWrappedAfter = new LinkedHashMap<>();
        nullWrappedAfter.put("nullable_dt", new TapDateTimeValue(null));
        TapInsertRecordEvent nullWrappedEvent = TapInsertRecordEvent.create().table("t_null_dt").after(nullWrappedAfter);
        nullWrappedEvent.setContainsIllegalDate(true);

        ItAssertions.expectKnownDefectException(
                "tapdata/tapdata-baseit#224/ENG-DEF-03",
                "HazelcastTargetPdkBaseNode.replaceIllegalDateTime2Null() (L2065-L2070) 未对 tapDateValue 判空即调用 isContainsIllegal()，触发 NPE",
                NullPointerException.class,
                "isContainsIllegal",
                () -> ReflectionTestUtils.invokeMethod(targetNode, "replaceIllegalDateWithNullIfNeed", nullWrappedEvent));
    }

    private static void registerRichFakeTable(EngineFeatureHarness.FakePdkPair pair, String table) {
        TapTable t = new TapTable(table);
        TapField id = new TapField("id", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                        .maxValue(BigDecimal.valueOf(2147483647L)))
                .primaryKeyPos(1).nullable(false);
        id.setPrimaryKey(true);
        t.add(id);
        t.add(new TapField("name", "STRING").tapType(new TapString().bytes(65535L)).nullable(true));
        t.add(new TapField("amount", "DOUBLE").tapType(new TapNumber().precision(18).scale(4)).nullable(true));
        t.add(new TapField("event_time", "DATETIME").tapType(new TapDateTime().fraction(6)).nullable(true));
        t.add(new TapField("meta", "MAP").tapType(new TapMap()).nullable(true));
        pair.source().withTable(t);
        pair.target().withTable(t);
    }

    private static List<Field> richFields() {
        Field id = TaskFixture.field("id", "INT",
                JsonUtil.toJson(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L)).maxValue(BigDecimal.valueOf(2147483647L))),
                true, 1);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("name", "STRING", JsonUtil.toJson(new TapString().bytes(65535L)), false, 2),
                TaskFixture.field("amount", "DOUBLE", JsonUtil.toJson(new TapNumber().precision(18).scale(4)), false, 3),
                TaskFixture.field("event_time", "DATETIME", JsonUtil.toJson(new TapDateTime().fraction(6)), false, 4),
                TaskFixture.field("meta", "MAP", JsonUtil.toJson(new TapMap()), false, 5));
    }

    private static Map<String, Object> richRow(int id, String name, BigDecimal amount, Instant eventTime, String tier, int score) {
        Map<String, Object> nested = new LinkedHashMap<>();
        nested.put("tier", tier);
        nested.put("score", score);
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("name", name);
        row.put("amount", amount);
        row.put("event_time", new DateTime(eventTime));
        row.put("meta", nested);
        return row;
    }

    private static void assertNumericEquals(BigDecimal expected, Object actual, String msg) {
        assertNotNull(actual, msg + " (actual is null)");
        BigDecimal actualBd = new BigDecimal(String.valueOf(actual));
        assertEquals(0, expected.compareTo(actualBd), msg + ": expected=" + expected + ", actual=" + actual);
    }

    private static void assertInstantEquals(Instant expected, Object actual, String msg) {
        assertNotNull(actual, msg + " (actual is null)");
        Instant actualInstant;
        if (actual instanceof Instant ins) {
            actualInstant = ins;
        } else if (actual instanceof Date d) {
            actualInstant = d.toInstant();
        } else if (actual instanceof DateTime dt) {
            actualInstant = dt.toInstant();
        } else if (actual instanceof TapDateTimeValue v && v.getValue() != null) {
            actualInstant = v.getValue().toInstant();
        } else {
            throw new AssertionError(msg + ": unexpected date type " + actual.getClass().getName() + " = " + actual);
        }
        assertEquals(expected.toEpochMilli(), actualInstant.toEpochMilli(), msg);
    }

    @SuppressWarnings("unchecked")
    private static void assertNestedMeta(Object actual, String expectedTier, int expectedScore) {
        assertNotNull(actual, "嵌套 Map meta 不应为 null");
        assertInstanceOf(Map.class, actual, "meta 应保持 Map 类型");
        Map<String, Object> map = (Map<String, Object>) actual;
        assertEquals(expectedTier, map.get("tier"));
        assertEquals(expectedScore, ((Number) map.get("score")).intValue());
    }

    private static void restoreProp(String key, String previous) {
        if (previous == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, previous);
        }
    }
}
