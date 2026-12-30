package io.tapdata.engine.it;

import com.tapdata.entity.TapdataEvent;
import com.tapdata.tm.commons.dag.DAGDataServiceImpl;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.NoPrimaryKeyVirtualField;
import io.tapdata.engine.it.Stage6CWriteSupport.CleanupScope;
import io.tapdata.engine.it.Stage6CWriteSupport.WriteEndpoint;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateTimeValue;
import io.tapdata.entity.schema.value.TapDateValue;
import io.tapdata.entity.schema.value.TapTimeValue;
import io.tapdata.entity.schema.value.TapYearValue;
import io.tapdata.flow.engine.V2.filter.FilterUtil;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.annotation.ItTags;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@Tag("engine-l1-lite")
@Tag(ItTags.CARRIER_FAKE_PDK)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("Stage 6C [ENG-07.3] 批写分组/DDL 切段、非法日期置 null 与 FilterUtil（Fake-PDK）")
class TargetBatchWriteAndCleanFakePdkIT {

    private static EngineFeatureHarness h;

    @BeforeAll
    static void setUpHarness() throws Exception {
        h = EngineFeatureHarness.openWithoutDbForge();
        Stage6CWriteSupport.registerStage6CSyntheticPdk(h.tm());
    }

    @AfterAll
    static void tearDownHarness() {
        if (h != null) {
            h.close();
        }
    }

    @Test
    @DisplayName("ENG-07.3-01 writeWithGroupByTableEnable=true 且批内无 DDL 时按目标表名聚合写入")
    void shouldGroupDmlEventsByTargetTableWhenEnabledAndNoDdl() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            String t1 = h.uniqueTable("grp_t1");
            String t2 = h.uniqueTable("grp_t2");
            WriteEndpoint tgtEp = WriteEndpoint.create("s6c_073_01").withDefaultTable(t1).withDefaultTable(t2);
            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_073_01").withDefaultTable(t1).withDefaultTable(t2);
            cleanup.register(tgtEp::close);
            cleanup.register(srcEp::close);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);
            String taskId = h.newObjectIdHex();
            TaskDto task = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-01", srcSpec.id, tgtSpec.id, List.of(t1, t2)), h);
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert", null, false, 1, true);
            cleanup.register(() -> h.stopIfRunning(taskId));
            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                            TaskFixture.TableModelSpec.table(t1, idNameFields()),
                            TaskFixture.TableModelSpec.table(t2, idNameFields()))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertTrue(targetNode.isWriteGroupByTableEnable());

            tgtEp.clearWriteCalls();
            List<TapEvent> interleaved = List.of(
                    TapInsertRecordEvent.create().table(t1).after(Stage6CWriteSupport.row("id", 1, "name", "a1")),
                    TapInsertRecordEvent.create().table(t2).after(Stage6CWriteSupport.row("id", 1, "name", "b1")),
                    TapInsertRecordEvent.create().table(t1).after(Stage6CWriteSupport.row("id", 2, "name", "a2")),
                    TapInsertRecordEvent.create().table(t2).after(Stage6CWriteSupport.row("id", 2, "name", "b2"))
            );
            invokeProcessEvents(targetNode, interleaved);

            List<Map<String, Object>> calls = tgtEp.writeCalls();
            assertEquals(2, calls.size());
            Map<String, Integer> sizeByTable = new LinkedHashMap<>();
            for (Map<String, Object> c : calls) {
                sizeByTable.put(String.valueOf(c.get("tableId")), ((Number) c.get("size")).intValue());
            }
            assertEquals(Map.of(t1, 2, t2, 2), sizeByTable);
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-02 批内混入 TapDDLEvent 强制退回逐段切分与 DDL 独立成批")
    void shouldFallbackToSequentialSegmentsAndIsolateDdlInMixedBatch() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            String t1 = h.uniqueTable("ddl_t1");
            String t2 = h.uniqueTable("ddl_t2");
            WriteEndpoint tgtEp = WriteEndpoint.create("s6c_073_02").withDefaultTable(t1).withDefaultTable(t2);
            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_073_02").withDefaultTable(t1).withDefaultTable(t2);
            cleanup.register(tgtEp::close);
            cleanup.register(srcEp::close);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);
            String taskId = h.newObjectIdHex();
            TaskDto task = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-02", srcSpec.id, tgtSpec.id, List.of(t1, t2)), h);
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert", null, false, 1, true);
            cleanup.register(() -> h.stopIfRunning(taskId));
            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                            TaskFixture.TableModelSpec.table(t1, idNameFields()),
                            TaskFixture.TableModelSpec.table(t2, idNameFields()))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            TapTable model = targetNode.getDataProcessorContext().getTapTableMap().get(t1);
            model.add(new TapField("extra", "STRING"));

            TapNewFieldEvent ddl = new TapNewFieldEvent();
            ddl.setTableId(t1);
            ddl.setNewFields(List.of(new TapField("extra", "STRING")));

            TapInsertRecordEvent d1 = TapInsertRecordEvent.create().table(t1).after(Stage6CWriteSupport.row("id", 1, "name", "before_ddl"));
            TapInsertRecordEvent d2 = TapInsertRecordEvent.create().table(t2).after(Stage6CWriteSupport.row("id", 2, "name", "t2_before_ddl"));
            TapInsertRecordEvent d3 = TapInsertRecordEvent.create().table(t1).after(Stage6CWriteSupport.row("id", 3, "name", "after_ddl"));

            tgtEp.clearTimeline();
            invokeProcessEvents(targetNode, List.of(d1, d2, ddl, d3));
            // 统一时间线精确验证：DML(t1) -> DML(t2) -> NEW_FIELD(t1) -> DML(t1)，不得越过 DDL 屏障
            assertEquals(List.of(
                    "DML:" + t1 + ":1",
                    "DML:" + t2 + ":1",
                    "NEW_FIELD:" + t1,
                    "DML:" + t1 + ":1"),
                    tgtEp.timeline(),
                    "批内混入 DDL 后必须严格按相对顺序执行，DDL 独立成批");

            // 对同一批事件核验 splitDDL2NewBatch 切分结果
            Method splitMethod = HazelcastTargetPdkBaseNode.class.getDeclaredMethod(
                    "splitDDL2NewBatch", List.class, Consumer.class);
            splitMethod.setAccessible(true);
            TapdataEvent te1 = Stage6CWriteSupport.tapdataEvent(d1);
            TapdataEvent te2 = Stage6CWriteSupport.tapdataEvent(d2);
            TapdataEvent teDdl = Stage6CWriteSupport.tapdataEvent(ddl);
            TapdataEvent te3 = Stage6CWriteSupport.tapdataEvent(d3);
            List<List<TapdataEvent>> batches = new ArrayList<>();
            splitMethod.invoke(targetNode, List.of(te1, te2, teDdl, te3),
                    (Consumer<List<TapdataEvent>>) batch -> batches.add(new ArrayList<>(batch)));
            assertEquals(3, batches.size());
            assertEquals(List.of(te1, te2), batches.get(0));
            assertEquals(List.of(teDdl), batches.get(1));
            assertEquals(List.of(te3), batches.get(2));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-03 dispatchTapRecordEvents 按源 tableId 切段在多表合并/改名下的边界核查")
    void shouldSplitBySourceTableIdWhenMultipleSourcesMapToSameTargetTable() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            String s1 = h.uniqueTable("src_m1");
            String s2 = h.uniqueTable("src_m2");
            String merged = h.uniqueTable("tgt_merged");
            WriteEndpoint tgtEp = WriteEndpoint.create("s6c_073_03").withDefaultTable(merged);
            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_073_03").withDefaultTable(s1).withDefaultTable(s2);
            cleanup.register(tgtEp::close);
            cleanup.register(srcEp::close);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);
            String taskId = h.newObjectIdHex();
            TaskDto task = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.migratePipeline(taskId, "s6c-073-03", srcSpec.id, tgtSpec.id, List.of(s1, s2))
                            .addMigrateUnion("union-1", merged)
                            .build(), h);
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert", null, false, 1, false);
            cleanup.register(() -> h.stopIfRunning(taskId));
            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                            TaskFixture.TableModelSpec.table(s1, idNameFields()),
                            TaskFixture.TableModelSpec.table(s2, idNameFields()))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertFalse(targetNode.isWriteGroupByTableEnable());

            TapTableMap<String, TapTable> tapTableMap = targetNode.getDataProcessorContext().getTapTableMap();
            if (!tapTableMap.containsKey(merged)) {
                tapTableMap.putNew(merged, new TapTable(merged), merged);
            }
            // 通过真实 DAG_DATA_SERVICE 映射将两个源表 s1/s2 均解析到同一目标表 merged
            DAGDataServiceImpl mappingService = mock(DAGDataServiceImpl.class);
            when(mappingService.getNameByNodeAndTableName(TaskDtoBuilder.TARGET_NODE_ID, s1)).thenReturn(merged);
            when(mappingService.getNameByNodeAndTableName(TaskDtoBuilder.TARGET_NODE_ID, s2)).thenReturn(merged);

            TapInsertRecordEvent ev1 = TapInsertRecordEvent.create().table(s1).after(Stage6CWriteSupport.row("id", 1, "name", "from_s1"));
            TapInsertRecordEvent ev2 = TapInsertRecordEvent.create().table(s2).after(Stage6CWriteSupport.row("id", 2, "name", "from_s2"));
            ev1.addInfo("DAG_DATA_SERVICE", mappingService);
            ev2.addInfo("DAG_DATA_SERVICE", mappingService);
            assertEquals(merged, targetNode.getTgtTableNameFromTapEvent(ev1));
            assertEquals(merged, targetNode.getTgtTableNameFromTapEvent(ev2));

            tgtEp.clearWriteCalls();
            invokeProcessEvents(targetNode, List.of(ev1, ev2));

            List<Map<String, Object>> calls = tgtEp.writeCalls();
            assertEquals(2, calls.size(),
                    "processEvents 比较的是源 getTableId() 而非目标表名，s1/s2 连续事件会切分为 2 批而非合并为 1 批");
            assertEquals(merged, calls.get(0).get("tableId"));
            assertEquals(merged, calls.get(1).get("tableId"));
            assertEquals(1, ((Number) calls.get(0).get("size")).intValue());
            assertEquals(1, ((Number) calls.get(1).get("size")).intValue());
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-04 replaceIllegalDateWithNullIfNeed 能力开关双向对照")
    void shouldNullifyOrPreserveIllegalDateByCapabilitySwitch() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            String table = h.uniqueTable("ill_cap");
            WriteEndpoint epWithout = WriteEndpoint.create("s6c_073_04a").withDefaultTable(table);
            WriteEndpoint epWith = WriteEndpoint.create("s6c_073_04b").withDefaultTable(table);
            cleanup.register(epWithout::close);
            cleanup.register(epWith::close);

            HazelcastTargetPdkDataNode nodeWithout = startTargetWithCaps(cleanup, epWithout, table, null);
            assertEquals(Boolean.FALSE, ReflectionTestUtils.getField(nodeWithout, "illegalDateAcceptable"));
            TapInsertRecordEvent ev1 = illegalDateEvent(table);
            invokeReplaceIllegalDate(nodeWithout, ev1);
            assertTrue(ev1.getAfter().containsKey("dt_illegal"));
            assertNull(ev1.getAfter().get("dt_illegal"));
            h.stopCleanly(nodeWithout.getDataProcessorContext().getTaskDto().getId().toHexString());

            HazelcastTargetPdkDataNode nodeWith = startTargetWithCaps(cleanup, epWith, table,
                    List.of(ConnectionOptions.DML_ILLEGAL_DATE_ACCEPTABLE));
            assertEquals(Boolean.TRUE, ReflectionTestUtils.getField(nodeWith, "illegalDateAcceptable"));
            TapInsertRecordEvent ev2 = illegalDateEvent(table);
            Object origValue = ev2.getAfter().get("dt_illegal");
            invokeReplaceIllegalDate(nodeWith, ev2);
            assertSame(origValue, ev2.getAfter().get("dt_illegal"));
            h.stopCleanly(nodeWith.getDataProcessorContext().getTaskDto().getId().toHexString());
        }
    }

    @Test
    @DisplayName("ENG-07.3-05 replaceIllegalDate 四类时间包装类型与 illegalField 列表双向清洗")
    void shouldCleanAllFourTapDateTypesAndIllegalFieldListInBeforeAndAfter() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            String table = h.uniqueTable("ill_four");
            WriteEndpoint tgtEp = WriteEndpoint.create("s6c_073_05").withDefaultTable(table);
            cleanup.register(tgtEp::close);
            HazelcastTargetPdkDataNode node = startTargetWithCaps(cleanup, tgtEp, table, null);

            TapDateTimeValue dtValidBefore = new TapDateTimeValue(new DateTime(Instant.parse("2026-01-01T00:00:00Z")));
            TapDateTimeValue dtValidAfter = new TapDateTimeValue(new DateTime(Instant.parse("2026-02-02T00:00:00Z")));

            Map<String, Object> before = Stage6CWriteSupport.row(
                    "dt_bad", new TapDateTimeValue(illegalDateTime()),
                    "dt_ok", dtValidBefore,
                    "d_bad", new TapDateValue(illegalDateTime()),
                    "t_bad", new TapTimeValue(illegalDateTime()),
                    "y_bad", new TapYearValue(illegalDateTime()),
                    "listed_bad", "2020-00-00",
                    "normal_ok", "keep_before");
            Map<String, Object> after = Stage6CWriteSupport.row(
                    "dt_bad", new TapDateTimeValue(illegalDateTime()),
                    "dt_ok", dtValidAfter,
                    "d_bad", new TapDateValue(illegalDateTime()),
                    "t_bad", new TapTimeValue(illegalDateTime()),
                    "y_bad", new TapYearValue(illegalDateTime()),
                    "listed_bad", "0000-00-00",
                    "normal_ok", "keep_after");

            TapUpdateRecordEvent upd = TapUpdateRecordEvent.create().table(table).before(before).after(after);
            upd.setContainsIllegalDate(true);
            upd.setBeforeIllegalDateFieldName(List.of("listed_bad"));
            upd.setAfterIllegalDateFieldName(List.of("listed_bad"));

            invokeReplaceIllegalDate(node, upd);

            for (Map<String, Object> side : List.of(upd.getBefore(), upd.getAfter())) {
                for (String key : List.of("dt_bad", "d_bad", "t_bad", "y_bad", "listed_bad")) {
                    assertTrue(side.containsKey(key), "字段 " + key + " 必须保留键名而非被删除");
                    assertNull(side.get(key), "非法字段 " + key + " 必须被置为 null");
                }
            }
            assertSame(dtValidBefore, upd.getBefore().get("dt_ok"), "before 合法时间对象必须保持原值");
            assertSame(dtValidAfter, upd.getAfter().get("dt_ok"), "after 合法时间对象必须保持原值");
            assertEquals("keep_before", upd.getBefore().get("normal_ok"));
            assertEquals("keep_after", upd.getAfter().get("normal_ok"));
            h.stopCleanly(node.getDataProcessorContext().getTaskDto().getId().toHexString());
        }
    }

    @Test
    @DisplayName("ENG-07.3-06 FilterUtil#filterEventData 保留 _no_pk_hash 且模型为空时直通")
    void shouldRetainNoPkHashAndPassThroughWhenModelFieldsEmpty() {
        TapTable table = new TapTable("t_filter");
        table.add(new TapField("id", "INT"));
        table.add(new TapField("name", "STRING"));

        Map<String, Object> before = Stage6CWriteSupport.row(
                "id", 1, "name", "old", "extra_col", "drop_me", NoPrimaryKeyVirtualField.FIELD_NAME.toUpperCase(), "HASH_BEFORE");
        Map<String, Object> after = Stage6CWriteSupport.row(
                "id", 1, "name", "new", "extra_col", "drop_me", NoPrimaryKeyVirtualField.FIELD_NAME, "hash_after");
        TapUpdateRecordEvent ev = TapUpdateRecordEvent.create().table("t_filter").before(before).after(after);

        FilterUtil.filterEventData(table, ev);
        assertFalse(ev.getBefore().containsKey("extra_col"));
        assertFalse(ev.getAfter().containsKey("extra_col"));
        assertEquals("HASH_BEFORE", ev.getBefore().get(NoPrimaryKeyVirtualField.FIELD_NAME.toUpperCase()));
        assertEquals("hash_after", ev.getAfter().get(NoPrimaryKeyVirtualField.FIELD_NAME));

        Map<String, Object> raw = Stage6CWriteSupport.row("id", 1, "keep", "yes");
        assertSame(raw, FilterUtil.processTableFields(raw, Collections.emptySet()));
        assertSame(raw, FilterUtil.processTableFields(raw, null));
        assertEquals(2, raw.size());
    }

    private static HazelcastTargetPdkDataNode startTargetWithCaps(
            CleanupScope cleanup, WriteEndpoint tgtEp, String table, List<String> caps) {
        FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_" + table).withDefaultTable(table);
        cleanup.register(srcEp::close);
        TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
        TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), caps);
        String taskId = h.newObjectIdHex();
        TaskDto task = Stage6CWriteSupport.initTaskMetrics(
                TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-" + table, srcSpec.id, tgtSpec.id, List.of(table)), h);
        cleanup.register(() -> h.stopIfRunning(taskId));
        TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, idNameFields()))));
        h.runtime().submitTask(task);
        h.trackTask(taskId);
        h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
        h.runtime().awaitSyncStage(taskId, "CDC", 60);
        return Stage6CWriteSupport.awaitRunningTargetDataNode(
                h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
    }

    private static TapInsertRecordEvent illegalDateEvent(String table) {
        TapInsertRecordEvent ev = TapInsertRecordEvent.create()
                .table(table)
                .after(Stage6CWriteSupport.row("id", 1, "dt_illegal", new TapDateTimeValue(illegalDateTime())));
        ev.setContainsIllegalDate(true);
        return ev;
    }

    private static DateTime illegalDateTime() {
        return Stage6CWriteSupport.illegalDateTime();
    }

    private static void invokeProcessEvents(HazelcastTargetPdkDataNode node, List<TapEvent> events) throws Exception {
        Method m = HazelcastTargetPdkDataNode.class.getDeclaredMethod("processEvents", List.class, Boolean.class);
        m.setAccessible(true);
        m.invoke(node, events, Boolean.FALSE);
    }

    private static void invokeReplaceIllegalDate(HazelcastTargetPdkBaseNode node, TapRecordEvent ev) throws Exception {
        Method m = HazelcastTargetPdkBaseNode.class.getDeclaredMethod("replaceIllegalDateWithNullIfNeed", TapRecordEvent.class);
        m.setAccessible(true);
        m.invoke(node, ev);
    }

    private static List<Field> idNameFields() {
        Field id = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2);
        return List.of(id, name);
    }
}
