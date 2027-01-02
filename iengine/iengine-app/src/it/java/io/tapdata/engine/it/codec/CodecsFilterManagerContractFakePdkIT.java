package io.tapdata.engine.it.codec;

import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.entity.task.context.ProcessorBaseContext;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import io.tapdata.engine.it.EngineFeatureHarness;
import io.tapdata.engine.it.TaskDtoBuilder;
import io.tapdata.engine.it.TaskFixture;
import io.tapdata.engine.it.fakepdk.FakePdkConnector;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.codec.filter.TapCodecsFilterManagerSchemaEnforced;
import io.tapdata.entity.error.UnknownCodecException;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapBinary;
import io.tapdata.entity.schema.type.TapBoolean;
import io.tapdata.entity.schema.type.TapDate;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapRaw;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.schema.type.TapTime;
import io.tapdata.entity.schema.type.TapType;
import io.tapdata.entity.schema.type.TapYear;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapBinaryValue;
import io.tapdata.entity.schema.value.TapBooleanValue;
import io.tapdata.entity.schema.value.TapDateTimeValue;
import io.tapdata.entity.schema.value.TapDateValue;
import io.tapdata.entity.schema.value.TapNumberValue;
import io.tapdata.entity.schema.value.TapRawValue;
import io.tapdata.entity.schema.value.TapStringValue;
import io.tapdata.entity.schema.value.TapTimeValue;
import io.tapdata.entity.schema.value.TapValue;
import io.tapdata.entity.schema.value.TapYearValue;
import io.tapdata.flow.engine.V2.node.hazelcast.HazelcastBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastProcessorBaseNode;
import io.tapdata.flow.engine.V2.util.TapCodecUtil;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.ConnectorCapabilities;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.spec.TapNodeSpecification;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-18.1 Fake-PDK 零外库 TapCodecsFilterManager 通用编解码契约集成测试套件（4 条 PR 必跑）。
 *
 * <p>Refs tapdata/tapdata-baseit#223
 */
@EngineFakePdk
@DisplayName("ENG-18.1 Fake-PDK TapCodecsFilterManager 通用编解码契约套件")
class CodecsFilterManagerContractFakePdkIT {

    @Test
    @DisplayName("ENG-18.1-001: FakePdkConnector 自定义 ToTapValueCodec / FromTapValueCodec 优先级覆盖默认编解码且不影响无关字段")
    void shouldOverrideDefaultCodecsWithCustomFakePdkHooksWithoutAffectingUnrelatedFields() throws Exception {
        AtomicInteger toCodecHits = new AtomicInteger();
        AtomicInteger fromCodecHits = new AtomicInteger();
        Consumer<TapCodecsRegistry> codecHook = registry -> {
            registry.registerToTapValue(BigDecimal.class, (value, tapType) -> {
                toCodecHits.incrementAndGet();
                BigDecimal bd = (BigDecimal) value;
                return new TapNumberValue(bd.add(new BigDecimal("1000.00")).doubleValue());
            });
            registry.registerToTapValue(Boolean.class, (value, tapType) -> new TapBooleanValue((Boolean) value));
            registry.registerFromTapValue(TapBooleanValue.class, tapValue -> {
                fromCodecHits.incrementAndGet();
                return Boolean.TRUE.equals(tapValue.getValue()) ? "CUSTOM_BOOL_TRUE" : "CUSTOM_BOOL_FALSE";
            });
        };

        Object prevHook = System.getProperties().put(FakePdkConnector.CUSTOM_CODEC_HOOK_PROP, codecHook);
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("eng181_custom");
            String table = pair.table();

            TapTable tapTable = new TapTable(table);
            tapTable.add(pkIntField("id"));
            tapTable.add(new TapField("plain_name", "STRING").tapType(new TapString().bytes(255L)).nullable(true));
            tapTable.add(new TapField("plain_count", "BIGINT")
                    .tapType(new TapNumber().minValue(BigDecimal.valueOf(Long.MIN_VALUE))
                            .maxValue(BigDecimal.valueOf(Long.MAX_VALUE)))
                    .nullable(true));
            tapTable.add(new TapField("amount", "DOUBLE").tapType(new TapNumber().precision(18).scale(4)).nullable(true));
            tapTable.add(new TapField("active", "BOOLEAN").tapType(new TapBoolean()).nullable(true));
            pair.source().withTable(tapTable);
            pair.target().withTable(tapTable);

            pair.source().seedBatchRow(table, customCodecRow(1, "plain_alice", 42L, new BigDecimal("12.34"), true));

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    h.newObjectIdHex(),
                    "it-eng181-001-custom-codec-priority",
                    pair.sourceSpec().id,
                    pair.targetSpec().id,
                    List.of(table));

            List<Field> fields = List.of(
                    pkIntDto("id"),
                    TaskFixture.field("plain_name", "STRING", JsonUtil.toJson(new TapString().bytes(255L)), false, 2),
                    TaskFixture.field("plain_count", "BIGINT",
                            JsonUtil.toJson(new TapNumber().minValue(BigDecimal.valueOf(Long.MIN_VALUE))
                                    .maxValue(BigDecimal.valueOf(Long.MAX_VALUE))),
                            false, 3),
                    TaskFixture.field("amount", "DOUBLE", JsonUtil.toJson(new TapNumber().precision(18).scale(4)), false, 4),
                    TaskFixture.field("active", "BOOLEAN", JsonUtil.toJson(new TapBoolean()), false, 5));

            String taskId = h.prepareAndStartCdc(pair, task, fields);
            pair.target().awaitTargetRowCount(table, 1, Duration.ofSeconds(45));

            // CDC 增量覆盖验证
            pair.source().emitInsert(table, customCodecRow(2, "plain_bob", 99L, new BigDecimal("56.78"), false));
            pair.target().awaitTargetRowValue(table, 2, "plain_name", "plain_bob", Duration.ofSeconds(30));

            Map<String, Object> row1 = pair.target().targetRow(table, 1);
            assertNotNull(row1, "全量目标行 id=1 应存在");
            assertEquals("plain_alice", row1.get("plain_name"), "无关 STRING 字段不应受自定义 Codec 影响");
            assertEquals(42L, ((Number) row1.get("plain_count")).longValue(), "无关 BIGINT 字段不应受自定义 Codec 影响");
            assertNumericEquals(new BigDecimal("1012.34"), row1.get("amount"),
                    "自定义 ToTapValueCodec 应覆盖默认 BigDecimal 编解码 (+1000)");
            assertEquals("CUSTOM_BOOL_TRUE", row1.get("active"),
                    "自定义 FromTapValueCodec 应覆盖默认 TapBooleanValue 编解码");

            Map<String, Object> row2 = pair.target().targetRow(table, 2);
            assertNotNull(row2, "CDC 目标行 id=2 应存在");
            assertEquals("plain_bob", row2.get("plain_name"), "CDC 无关 STRING 字段不应受影响");
            assertEquals(99L, ((Number) row2.get("plain_count")).longValue(), "CDC 无关 BIGINT 字段不应受影响");
            assertNumericEquals(new BigDecimal("1056.78"), row2.get("amount"),
                    "CDC 自定义 ToTapValueCodec 应覆盖默认 BigDecimal 编解码 (+1000)");
            assertEquals("CUSTOM_BOOL_FALSE", row2.get("active"),
                    "CDC 自定义 FromTapValueCodec 应覆盖默认 TapBooleanValue 编解码");

            assertTrue(toCodecHits.get() >= 2, "自定义 ToTapValueCodec 应至少命中 2 次，实际=" + toCodecHits.get());
            assertTrue(fromCodecHits.get() >= 2, "自定义 FromTapValueCodec 应至少命中 2 次，实际=" + fromCodecHits.get());
            logs.assertNoErrors();

            h.stopCleanly(taskId);
        } finally {
            restoreObjectProp(FakePdkConnector.CUSTOM_CODEC_HOOK_PROP, prevHook);
        }

        // 清理后验证新实例不残留自定义 Codec
        TapCodecsRegistry cleanRegistry = TapCodecsRegistry.create();
        new FakePdkConnector().registerCapabilities(new ConnectorFunctions(), cleanRegistry);
        assertNull(cleanRegistry.getCustomToTapValueCodec(BigDecimal.class),
                "清理系统属性后 FakePdkConnector 不应残留自定义 ToTapValueCodec");
        assertNull(cleanRegistry.getCustomFromTapValueCodec(TapBooleanValue.class),
                "清理系统属性后 FakePdkConnector 不应残留自定义 FromTapValueCodec");
    }

    @Test
    @DisplayName("ENG-18.1-002: 空值/未注册自定义对象/原始 byte[] 优雅降级及锁定 TapCodecUtil 异常缺陷（Strict XFAIL TAP-14178）")
    void shouldDegradeNullUnknownAndRawBytesGracefullyAndLockTapCodecUtilDefects() throws Exception {
        // Part A: 端到端 Fake-PDK 链路验证 null、正常 byte[] 与未注册自定义对象优雅降级
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("eng181_degrade");
            String table = pair.table();

            TapTable tapTable = new TapTable(table);
            tapTable.add(pkIntField("id"));
            tapTable.add(new TapField("nullable_str", "STRING").tapType(new TapString().bytes(255L)).nullable(true));
            tapTable.add(new TapField("raw_bytes", "BINARY").tapType(new TapBinary().bytes(1024L)).nullable(true));
            tapTable.add(new TapField("custom_obj", "RAW").tapType(new TapRaw()).nullable(true));
            pair.source().withTable(tapTable);
            pair.target().withTable(tapTable);

            byte[] plainBytes = "normal-binary-payload".getBytes(StandardCharsets.UTF_8);
            UnregisteredPayload customObj = new UnregisteredPayload("opaque-token-1");

            Map<String, Object> row1Seed = new LinkedHashMap<>();
            row1Seed.put("id", 1);
            row1Seed.put("nullable_str", null);
            row1Seed.put("raw_bytes", plainBytes);
            row1Seed.put("custom_obj", customObj);
            pair.source().seedBatchRow(table, row1Seed);

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    h.newObjectIdHex(),
                    "it-eng181-002-degrade",
                    pair.sourceSpec().id,
                    pair.targetSpec().id,
                    List.of(table));

            List<Field> fields = List.of(
                    pkIntDto("id"),
                    TaskFixture.field("nullable_str", "STRING", JsonUtil.toJson(new TapString().bytes(255L)), false, 2),
                    TaskFixture.field("raw_bytes", "BINARY", JsonUtil.toJson(new TapBinary().bytes(1024L)), false, 3),
                    TaskFixture.field("custom_obj", "RAW", JsonUtil.toJson(new TapRaw()), false, 4));

            String taskId = h.prepareAndStartCdc(pair, task, fields);
            pair.target().awaitTargetRowCount(table, 1, Duration.ofSeconds(45));

            Map<String, Object> targetRow = pair.target().targetRow(table, 1);
            assertNotNull(targetRow, "目标端应成功落盘含 null/byte[]/未注册对象的记录");
            assertNull(targetRow.get("nullable_str"), "null 字段应保持 null");
            assertInstanceOf(byte[].class, targetRow.get("raw_bytes"), "普通 byte[] 应无损到达目标端");
            assertArrayEquals(plainBytes, (byte[]) targetRow.get("raw_bytes"), "普通 byte[] 内容应完全一致");
            assertNotNull(targetRow.get("custom_obj"), "未注册自定义对象应优雅降级透传而非崩溃");
            logs.assertNoErrors();

            h.stopCleanly(taskId);
        }

        // Part B: TapCodecUtil.toTapValueV1 畸形 $tapDate$ / $tapYear$ 前缀 byte[] 崩溃缺陷
        TapCodecsFilterManager engineCodec = TapCodecUtil.createEngineCodecsFilterManger();
        Map<String, TapField> binFields = Map.of("payload", new TapField("payload", "BINARY").tapType(new TapBinary()));

        // 正常对照：普通 byte[] 转为 TapBinaryValue
        Map<String, Object> normalBinRow = new LinkedHashMap<>();
        normalBinRow.put("payload", "safe-bytes".getBytes(StandardCharsets.UTF_8));
        engineCodec.transformToTapValueMap(normalBinRow, binFields);
        assertInstanceOf(TapBinaryValue.class, normalBinRow.get("payload"), "普通 byte[] 应正常转为 TapBinaryValue");

        // 畸形 $tapDate$ 前缀 byte[]
        Map<String, Object> malformedDateRow = new LinkedHashMap<>();
        malformedDateRow.put("payload", "$tapDate$not-a-valid-date".getBytes(StandardCharsets.UTF_8));
        ItAssertions.expectKnownDefectException(
                "TAP-14178",
                "TapCodecUtil.toTapValueV1 (L251-L255) 遇到畸形 $tapDate$ 前缀 byte[] 直接抛出包装 ParseException 的 RuntimeException 而非降级为 TapBinaryValue",
                RuntimeException.class,
                "ParseException",
                () -> engineCodec.transformToTapValueMap(malformedDateRow, binFields));

        // 畸形 $tapYear$ 前缀 byte[]
        Map<String, Object> malformedYearRow = new LinkedHashMap<>();
        malformedYearRow.put("payload", "$tapYear$not-a-year".getBytes(StandardCharsets.UTF_8));
        ItAssertions.expectKnownDefectException(
                "TAP-14178",
                "TapCodecUtil.toTapValueV1 (L234-L238) 遇到畸形 $tapYear$ 前缀 byte[] 直接抛出包装 ParseException 的 RuntimeException 而非降级为 TapBinaryValue",
                RuntimeException.class,
                "ParseException",
                () -> engineCodec.transformToTapValueMap(malformedYearRow, binFields));

        // Part C: TapCodecUtil.registerFromTapValue (L48-L54) 经真实 TapCodecsFilterManager 入口处理空内部值 TapYearValue(null) / TapTimeValue(null) 不触发 NPE
        Map<String, Object> nullYearRow = new LinkedHashMap<>();
        nullYearRow.put("y", new TapYearValue((DateTime) null));
        nullYearRow.put("t", new TapTimeValue(null));
        engineCodec.transformFromTapValueMap(nullYearRow);
        Object yOut = nullYearRow.get("y");
        Object tOut = nullYearRow.get("t");
        assertTrue(yOut == null || (yOut instanceof TapYearValue tv && tv.getValue() == null),
                "TapYearValue(null) 经 transformFromTapValueMap 应优雅处理且无 NPE，实际=" + yOut);
        assertTrue(tOut == null || (tOut instanceof TapTimeValue tv && tv.getValue() == null),
                "TapTimeValue(null) 经 transformFromTapValueMap 应优雅处理且无 NPE，实际=" + tOut);
    }

    @Test
    @DisplayName("ENG-18.1-003: 缺失 Schema 清晰报错及锁定 HazelcastPdkBaseNode / HazelcastSourcePdkBaseNode 空指针缺陷（Strict XFAIL TAP-14179, TAP-14180）")
    void shouldReportClearMissingSchemaDiagnosticsAndLockNodeNullGuardDefects() {
        // Part A: 正向契约 — HazelcastBaseNode.transformToTapValue 缺失 tapTableMap / table schema 时抛出清晰 IllegalArgumentException
        HazelcastBaseNode baseNode = Mockito.mock(HazelcastBaseNode.class, Mockito.CALLS_REAL_METHODS);
        ProcessorBaseContext procCtx = Mockito.mock(ProcessorBaseContext.class);
        TaskDto normalTask = new TaskDto();
        Mockito.when(procCtx.getTaskDto()).thenReturn(normalTask);
        ReflectionTestUtils.setField(baseNode, "processorBaseContext", procCtx);

        TapdataEvent recordEvent = new TapdataEvent();
        recordEvent.setTapEvent(TapInsertRecordEvent.create().table("missing_tbl").after(new LinkedHashMap<>(Map.of("id", 1))));

        IllegalArgumentException missingMapEx = assertThrows(IllegalArgumentException.class,
                () -> ReflectionTestUtils.invokeMethod(baseNode, "transformToTapValue", recordEvent, null, "missing_tbl"));
        assertTrue(missingMapEx.getMessage().contains("tapTableMap is empty"),
                "缺失 tapTableMap 应返回清晰诊断，实际=" + missingMapEx.getMessage());

        TapTableMap<String, TapTable> emptyTableMap = TapTableMap.create("eng181-node");
        IllegalArgumentException missingTableEx = assertThrows(IllegalArgumentException.class,
                () -> ReflectionTestUtils.invokeMethod(baseNode, "transformToTapValue", recordEvent, emptyTableMap, "missing_tbl"));
        assertTrue(missingTableEx.getMessage().contains("table schema is empty"),
                "缺失 table schema 应返回清晰诊断，实际=" + missingTableEx.getMessage());

        // Part B: 未注册自定义 TapValue 子类在 TapCodecsFilterManager.transformFromTapValueMap 中抛出清晰 UnknownCodecException
        TapCodecsFilterManager defaultManager = TapCodecsFilterManager.create(TapCodecsRegistry.create());
        Map<String, Object> customTapValueRow = new LinkedHashMap<>();
        customTapValueRow.put("custom_tv", new UnregisteredCustomTapValue("custom-val"));
        UnknownCodecException missingCodecEx = assertThrows(UnknownCodecException.class,
                () -> defaultManager.transformFromTapValueMap(customTapValueRow));
        assertTrue(missingCodecEx.getMessage().contains("UnregisteredCustomTapValue"),
                "缺失 FromTapValueCodec 应明确指出未注册的 TapValue 类型名，实际=" + missingCodecEx.getMessage());

        // Part C: HazelcastPdkBaseNode.toTapValue (L412-L417) schema-enforced 分支缺少 tapTableMap 判空触发 NPE
        HazelcastPdkBaseNode pdkNode = Mockito.mock(HazelcastPdkBaseNode.class, Mockito.CALLS_REAL_METHODS);
        DataProcessorContext nullMapDataCtx = Mockito.mock(DataProcessorContext.class);
        Mockito.when(nullMapDataCtx.getTapTableMap()).thenReturn(null);
        ReflectionTestUtils.setField(pdkNode, "dataProcessorContext", nullMapDataCtx);

        // 非 schema-enforced 对照：走 getTableFiledMap(tableName) 有完整判空保护，不抛 NPE
        Map<String, Object> nonEnforcedRow = new LinkedHashMap<>(Map.of("id", 1));
        TapCodecsFilterManager nonEnforcedMgr = TapCodecsFilterManager.create(TapCodecsRegistry.create());
        ReflectionTestUtils.invokeMethod(pdkNode, "toTapValue", nonEnforcedRow, "t_npe", nonEnforcedMgr);
        assertNotNull(nonEnforcedRow.get("id"),
                "非 schema-enforced 分支在 tapTableMap==null 时应通过 getTableFiledMap 判空保护安全返回而不抛 NPE");

        // schema-enforced 分支：直接调用 dataProcessorContext.getTapTableMap().get(tableName) 触发 NPE
        Map<String, Object> enforcedRow = new LinkedHashMap<>(Map.of("id", 1));
        TapCodecsFilterManagerSchemaEnforced enforcedMgr = new TapCodecsFilterManagerSchemaEnforced(TapCodecsRegistry.create());
        ItAssertions.expectKnownDefectException(
                "TAP-14179",
                "HazelcastPdkBaseNode.toTapValue (L412-L417) 在 TapCodecsFilterManagerSchemaEnforced 分支直接调用 dataProcessorContext.getTapTableMap().get(tableName) 缺少判空保护，触发 NPE",
                NullPointerException.class,
                "get",
                () -> ReflectionTestUtils.invokeMethod(pdkNode, "toTapValue", enforcedRow, "t_npe", enforcedMgr));

        // Part D: HazelcastSourcePdkBaseNode.initTapCodecsFilterManager (L457-L464) 对 spec.getTags()==null 未判空触发 NPE
        HazelcastSourcePdkBaseNode sourceNode = Mockito.mock(HazelcastSourcePdkBaseNode.class, Mockito.CALLS_REAL_METHODS);
        ReflectionTestUtils.setField(sourceNode, "defaultCodecsRegistry", TapCodecsRegistry.create());

        ConnectorNode connectorNode = Mockito.mock(ConnectorNode.class);
        TapConnectorContext connectorContext = Mockito.mock(TapConnectorContext.class);
        TapNodeSpecification spec = new TapNodeSpecification();
        Mockito.when(connectorNode.getConnectorContext()).thenReturn(connectorContext);
        Mockito.when(connectorContext.getSpecification()).thenReturn(spec);
        Mockito.when(connectorNode.getCodecsFilterManager()).thenReturn(nonEnforcedMgr);
        Mockito.when(connectorNode.getCodecsFilterManagerSchemaEnforced()).thenReturn(enforcedMgr);
        Mockito.doReturn(connectorNode).when(sourceNode).getConnectorNode();

        // 正常对照：tags 非空时初始化成功
        spec.setTags(List.of("schema-free"));
        ReflectionTestUtils.invokeMethod(sourceNode, "initTapCodecsFilterManager");
        assertEquals(Boolean.TRUE, ReflectionTestUtils.getField(sourceNode, "connectorNodeSchemaFree"),
                "spec.tags 包含 schema-free 时 connectorNodeSchemaFree 应为 true");

        // 缺陷复现：spec.tags == null 时 tags.contains("schema-free") 直接抛 NPE
        spec.setTags(null);
        ItAssertions.expectKnownDefectException(
                "TAP-14180",
                "HazelcastSourcePdkBaseNode.initTapCodecsFilterManager (L457-L464) 未对 specification.getTags() 判空即调用 tags.contains(\"schema-free\")，触发 NPE",
                NullPointerException.class,
                "contains",
                () -> ReflectionTestUtils.invokeMethod(sourceNode, "initTapCodecsFilterManager"));
    }

    @Test
    @DisplayName("ENG-18.1-004: Source->Processor->Target 时间类型同步及锁定 HazelcastProcessorBaseNode.initFilterCodec 遗漏 registerFromTapValue 缺陷（Strict XFAIL TAP-14181）")
    void shouldSyncTemporalTapValuesAcrossSourceProcessorTargetAndLockProcessorV2TagLoss() throws Exception {
        // Part A: 端到端 Fake-PDK Source -> StandardJs Processor -> Fake-PDK Target 同步时间类型字段
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("eng181_temporal");
            String table = pair.table();

            TapTable tapTable = new TapTable(table);
            tapTable.add(pkIntField("id"));
            tapTable.add(new TapField("d_date", "DATE").tapType(new TapDate()).nullable(true));
            tapTable.add(new TapField("d_time", "TIME").tapType(new TapTime()).nullable(true));
            tapTable.add(new TapField("d_year", "YEAR").tapType(new TapYear()).nullable(true));
            tapTable.add(new TapField("d_datetime", "DATETIME").tapType(new TapDateTime().fraction(6)).nullable(true));
            pair.source().withTable(tapTable);
            pair.target().withTable(tapTable);

            DateTime dateDt = new DateTime(java.sql.Date.valueOf(LocalDate.of(2026, 6, 15)));
            DateTime timeDt = DateTime.withTimeStr("14:30:45");
            DateTime yearDt = new TapYearValue(2026).getValue();
            Instant dtInstant = Instant.parse("2026-06-15T14:30:45.123Z");

            Map<String, Object> seed = new LinkedHashMap<>();
            seed.put("id", 1);
            seed.put("d_date", dateDt);
            seed.put("d_time", timeDt);
            seed.put("d_year", yearDt);
            seed.put("d_datetime", new DateTime(dtInstant));
            pair.source().seedBatchRow(table, seed);

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(),
                            "it-eng181-004-temporal-processor",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addStandardJs("js-pass", "return record;")
                    .build();

            List<Field> fields = List.of(
                    pkIntDto("id"),
                    TaskFixture.field("d_date", "DATE", JsonUtil.toJson(new TapDate()), false, 2),
                    TaskFixture.field("d_time", "TIME", JsonUtil.toJson(new TapTime()), false, 3),
                    TaskFixture.field("d_year", "YEAR", JsonUtil.toJson(new TapYear()), false, 4),
                    TaskFixture.field("d_datetime", "DATETIME", JsonUtil.toJson(new TapDateTime().fraction(6)), false, 5));

            String taskId = h.prepareAndStartCdc(pair, task, fields);
            pair.target().awaitTargetRowCount(table, 1, Duration.ofSeconds(45));

            Map<String, Object> targetRow = pair.target().targetRow(table, 1);
            assertNotNull(targetRow, "经过 StandardJs 加工节点后目标端应收到时间类型记录");
            assertNotNull(targetRow.get("d_date"), "d_date 应到达目标端");
            assertNotNull(targetRow.get("d_time"), "d_time 应到达目标端");
            assertNotNull(targetRow.get("d_year"), "d_year 应到达目标端");
            assertNotNull(targetRow.get("d_datetime"), "d_datetime 应到达目标端");
            logs.assertNoErrors();

            h.stopCleanly(taskId);
        }

        // Part B: 对照 HazelcastBaseNode.initFilterCodec vs HazelcastProcessorBaseNode.initFilterCodec 的 V2 字节标记对称性
        DateTime dateDt = new DateTime(java.sql.Date.valueOf(LocalDate.of(2026, 6, 15)));
        DateTime timeDt = DateTime.withTimeStr("14:30:45");
        DateTime yearDt = new TapYearValue(2026).getValue();
        DateTime illegalDt = new DateTime("0000-00-00 00:00:00", DateTime.DATETIME_TYPE);

        Map<String, TapField> temporalFields = new LinkedHashMap<>();
        temporalFields.put("d_date", new TapField("d_date", "DATE").tapType(new TapDate()));
        temporalFields.put("d_time", new TapField("d_time", "TIME").tapType(new TapTime()));
        temporalFields.put("d_year", new TapField("d_year", "YEAR").tapType(new TapYear()));
        temporalFields.put("d_illegal_dt", new TapField("d_illegal_dt", "DATETIME").tapType(new TapDateTime()));

        // 正常基准：HazelcastBaseNode.initFilterCodec() (TapCodecUtil.createEngineCodecsFilterManger) 完整保留 V2 字节标记
        HazelcastBaseNode baseNode = Mockito.mock(HazelcastBaseNode.class, Mockito.CALLS_REAL_METHODS);
        TapCodecsFilterManager baseCodec = ReflectionTestUtils.invokeMethod(baseNode, "initFilterCodec");
        assertNotNull(baseCodec);
        Map<String, Object> baseRow = temporalTapValueRow(dateDt, timeDt, yearDt, illegalDt);
        baseCodec.transformFromTapValueMap(baseRow);
        assertInstanceOf(byte[].class, baseRow.get("d_date"), "基类编解码器应将 TapDateValue 编码为 V2 byte[] 标记");
        assertInstanceOf(byte[].class, baseRow.get("d_time"), "基类编解码器应将 TapTimeValue 编码为 V2 byte[] 标记");
        assertInstanceOf(byte[].class, baseRow.get("d_year"), "基类编解码器应将 TapYearValue 编码为 V2 byte[] 标记");
        assertInstanceOf(byte[].class, baseRow.get("d_illegal_dt"), "基类编解码器应将非法 TapDateTimeValue 编码为 V2 byte[] 标记");
        baseCodec.transformToTapValueMap(baseRow, temporalFields);
        assertInstanceOf(TapDateValue.class, baseRow.get("d_date"));
        assertInstanceOf(TapTimeValue.class, baseRow.get("d_time"));
        assertInstanceOf(TapYearValue.class, baseRow.get("d_year"));
        assertInstanceOf(TapDateTimeValue.class, baseRow.get("d_illegal_dt"));
        assertTrue(((TapDateTimeValue) baseRow.get("d_illegal_dt")).getValue().isContainsIllegal());

        // 缺陷复现：HazelcastProcessorBaseNode.initFilterCodec() (L244-L249) 遗漏 registerFromTapValue，导致 V2 标记丢失
        HazelcastProcessorBaseNode procNode = Mockito.mock(HazelcastProcessorBaseNode.class, Mockito.CALLS_REAL_METHODS);
        TapCodecsFilterManager procCodec = ReflectionTestUtils.invokeMethod(procNode, "initFilterCodec");
        assertNotNull(procCodec);
        Map<String, Object> procRow = temporalTapValueRow(dateDt, timeDt, yearDt, illegalDt);
        procCodec.transformFromTapValueMap(procRow);

        boolean allV2Tagged = procRow.get("d_date") instanceof byte[]
                && procRow.get("d_time") instanceof byte[]
                && procRow.get("d_year") instanceof byte[]
                && procRow.get("d_illegal_dt") instanceof byte[];

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14181",
                "HazelcastProcessorBaseNode.initFilterCodec (L244-L249) 仅调用 TapCodecUtil.registerToTapValue 而遗漏 registerFromTapValue，破坏 TapDateValue/TapTimeValue/TapYearValue 及非法 TapDateTimeValue 的 V2 字节标记对称性",
                "Processor 节点编解码器应保留 V2 字节标记",
                () -> assertTrue(allV2Tagged,
                        "Processor 节点编解码器应保留 V2 字节标记，实际类型: d_date="
                                + typeOf(procRow.get("d_date"))
                                + ", d_time=" + typeOf(procRow.get("d_time"))
                                + ", d_year=" + typeOf(procRow.get("d_year"))
                                + ", d_illegal_dt=" + typeOf(procRow.get("d_illegal_dt"))));
    }

    private static TapField pkIntField(String name) {
        TapField id = new TapField(name, "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                        .maxValue(BigDecimal.valueOf(2147483647L)))
                .primaryKeyPos(1)
                .nullable(false);
        id.setPrimaryKey(true);
        return id;
    }

    private static Field pkIntDto(String name) {
        Field id = TaskFixture.field(name, "INT",
                JsonUtil.toJson(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                        .maxValue(BigDecimal.valueOf(2147483647L))),
                true, 1);
        id.setPrimaryKeyPosition(1);
        return id;
    }

    private static Map<String, Object> customCodecRow(int id, String plainName, long plainCount, BigDecimal amount, boolean active) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("plain_name", plainName);
        row.put("plain_count", plainCount);
        row.put("amount", amount);
        row.put("active", active);
        return row;
    }

    private static Map<String, Object> temporalTapValueRow(DateTime dateDt, DateTime timeDt, DateTime yearDt, DateTime illegalDt) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("d_date", new TapDateValue(dateDt));
        row.put("d_time", new TapTimeValue(timeDt));
        row.put("d_year", new TapYearValue(yearDt));
        row.put("d_illegal_dt", new TapDateTimeValue(illegalDt));
        return row;
    }

    private static void assertNumericEquals(BigDecimal expected, Object actual, String msg) {
        assertNotNull(actual, msg + " (actual is null)");
        BigDecimal actualBd = new BigDecimal(String.valueOf(actual));
        assertEquals(0, expected.compareTo(actualBd), msg + ": expected=" + expected + ", actual=" + actual);
    }

    private static String typeOf(Object obj) {
        return obj == null ? "null" : obj.getClass().getName();
    }

    private static void restoreObjectProp(String key, Object previous) {
        if (previous == null) {
            System.getProperties().remove(key);
        } else {
            System.getProperties().put(key, previous);
        }
    }

    /** 未在 TapCodecsRegistry 注册的自定义对象，用于验证优雅降级。 */
    static final class UnregisteredPayload {
        private final String token;

        UnregisteredPayload(String token) {
            this.token = token;
        }

        public String getToken() {
            return token;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof UnregisteredPayload that)) {
                return false;
            }
            return Objects.equals(token, that.token);
        }

        @Override
        public int hashCode() {
            return Objects.hash(token);
        }

        @Override
        public String toString() {
            return "UnregisteredPayload{" + token + "}";
        }
    }

    /** 未注册 FromTapValueCodec 的自定义 TapValue 子类。 */
    static final class UnregisteredCustomTapValue extends TapValue<String, TapString> {
        UnregisteredCustomTapValue(String value) {
            this.value = value;
        }

        @Override
        public Class<? extends TapType> tapTypeClass() {
            return TapString.class;
        }

        @Override
        public TapString createDefaultTapType() {
            return new TapString();
        }
    }
}
