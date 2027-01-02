package io.tapdata.engine.it;

import com.tapdata.constant.DateUtil;
import com.tapdata.tm.commons.dag.process.JsProcessorNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.ProcessorNodeType;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-10.1（{@code STANDARD_JS} / {@code STANDARD_MIGRATE_JS} / {@code ScriptStandardizationUtil}）
 * Fake-PDK 零外库集成测试（6 条原子用例：{@code ENG-10-1-01} ~ {@code ENG-10-1-06}）：
 * <ol>
 *   <li>{@code ENG-10-1-01}（种子 {@code ENG-09-09} / {@code TAP-10677} / {@code TAP-14160}）：
 *       标准 JS 字段增删改、{@code return null} 过滤、{@code DateUtil}/{@code DateTime} 方法校验，
 *       并锁定 {@code DateUtil.getMilliSeconds(Instant)} 返回纳秒缺陷；</li>
 *   <li>{@code ENG-10-1-02}：1→N {@code List} 裂变输出独立事件，无跨事件 {@code after} 引用污染或元数据串改；</li>
 *   <li>{@code ENG-10-1-03}（{@code TAP-14157}）：标准 JS 沙箱隔离校验（{@code source}/{@code target}/{@code storage}/
 *       {@code ScriptExecutorsManager}/{@code rest}/{@code httpUtil} 为 {@code undefined}，拒绝 {@code Runtime}/{@code File}），
 *       并锁定 {@code Java.type("com.tapdata.processor.util.CustomRest")} 逃逸与 {@code CacheService} 泄漏缺陷；</li>
 *   <li>{@code ENG-10-1-04}（{@code TAP-14159}）：锁定标准 JS {@code UPDATE} 在 {@code process(after)} 返回 {@code null} 后仍调用
 *       {@code process(before)}、1→N {@code before} 尾部错配与非 {@code Map}/空元素强转异常缺陷；</li>
 *   <li>{@code ENG-10-1-05}：{@code STANDARD_MIGRATE_JS} 按 {@code context.tableName} 多表路由且零跨表泄漏；</li>
 *   <li>{@code ENG-10-1-06}（{@code TAP-14160}）：{@code JsProcessorNode(jsType=1)} 内置工具（{@code csvUtils}/{@code arrayUtils}/
 *       {@code stringUtils}/{@code mapUtils}）校验，并锁定 {@code dateUtils.formatDateTime}/{@code nowDateTime()} 恒返
 *       {@code '9999-12-31 23:59:59'} 缺陷。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#184}.</p>
 */
@Tag("engine-l1-lite")
@EngineFakePdk
class StandardJsProcessorFakePdkIT {

    @Test
    @DisplayName("ENG-10-1-01 (Seed ENG-09-09 / TAP-10677): 标准 JS 字段增删改、return null 过滤、DateUtil/DateTime 与锁定 DEF-04b (TAP-14160)")
    void shouldTransformFieldsFilterNullAndVerifyDateUtilLockDef04b() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("stdjs_basic");
            String table = pair.table();
            List<Field> fields = fieldsForColumns("id", "name", "temp_col", "derived_tag", "parsed_year", "dt_seconds", "date_ms", "instant_ms");
            registerFakeTable(pair, table, "id", "name", "temp_col", "derived_tag", "parsed_year", "dt_seconds", "date_ms", "instant_ms");

            pair.source()
                    .seedBatchRow(table, mapOf("id", 1, "name", "alice", "temp_col", "remove_me"))
                    .seedBatchRow(table, mapOf("id", 2, "name", "DROP_ME", "temp_col", "gone"))
                    .seedBatchRow(table, mapOf("id", 3, "name", "bob", "temp_col", "remove_me_2"));

            String script = """
                    function process(record) {
                        if (record.name === 'DROP_ME') {
                            return null;
                        }
                        record.name = String(record.name).toUpperCase();
                        record.derived_tag = 'TAG_' + record.id + '_' + record.name;
                        delete record.temp_col;
                        var parsed = DateUtil.parse('2025-03-15 08:30:45', 0);
                        record.parsed_year = String(DateUtil.getYear(parsed));
                        var dt = DateUtil.parse('2023-11-14 22:13:20.123', 0);
                        record.dt_seconds = String(Math.floor(dt.getTime() / 1000));
                        record.date_ms = String(DateUtil.getMilliSeconds(dt));
                        record.instant_ms = String(DateUtil.getMilliSeconds(dt.toInstant()));
                        return record;
                    }
                    """;

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-stdjs-basic-dateutil",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addStandardJs("stdjs-1", script)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, fields);

            pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));
            Map<String, Object> row1 = pair.target().targetRow(table, 1);
            assertNotNull(row1);
            assertEquals("ALICE", row1.get("name"));
            assertEquals("TAG_1_ALICE", row1.get("derived_tag"));
            assertFalse(row1.containsKey("temp_col"), "JS delete record.temp_col 应移除该字段");
            assertEquals("2025", String.valueOf(row1.get("parsed_year")));
            assertEquals("1700000000", String.valueOf(row1.get("dt_seconds")));
            assertEquals("123", String.valueOf(row1.get("date_ms")), "DateUtil.getMilliSeconds(Date) 应返回 123 毫秒");
            assertNull(pair.target().targetRow(table, 2), "return null 的记录 id=2 应被过滤");

            // CDC 阶段验证同样生效
            pair.source()
                    .emitInsert(table, mapOf("id", 4, "name", "DROP_ME", "temp_col", "cdc_drop"))
                    .emitInsert(table, mapOf("id", 5, "name", "charlie", "temp_col", "cdc_rm"));
            pair.target().awaitTargetRowValue(table, 5, "name", "CHARLIE", Duration.ofSeconds(30));
            assertEquals(3L, pair.target().targetRowCount(table), "全量+增量应精确保留 3 行 (1, 3, 5)");
            assertNull(pair.target().targetRow(table, 4));
            assertFalse(pair.target().targetRow(table, 5).containsKey("temp_col"));

            // Strict XFAIL 锁定 DEF-04b (TAP-14160): DateUtil.java:L257-L262 getMilliSeconds(Instant) 返回纳秒 (123000000) 而非毫秒 (123)
            String actualInstantMsFromJs = String.valueOf(row1.get("instant_ms"));
            int actualInstantMsDirect = DateUtil.getMilliSeconds(Instant.ofEpochMilli(1700000000123L));
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14160",
                    "DateUtil.java:L257-L262 DateUtil.getMilliSeconds(Instant) 返回 getNano() 纳秒值而非毫秒值",
                    "TAP-14160",
                    () -> {
                        assertEquals("123", actualInstantMsFromJs,
                                "TAP-14160: JS 内 DateUtil.getMilliSeconds(dt.toInstant()) 应返回毫秒 123，实际=" + actualInstantMsFromJs);
                        assertEquals(123, actualInstantMsDirect,
                                "TAP-14160: DateUtil.getMilliSeconds(Instant) 应返回毫秒 123，实际=" + actualInstantMsDirect);
                    });

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-10-1-02: 标准 JS 1→N List 裂变输出独立事件且无跨事件 after 或元数据污染")
    void shouldSplitOneToManyListWithoutCrossEventMutation() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("stdjs_split");
            String table = pair.table();
            List<Field> fields = fieldsForColumns("id", "name", "seq", "origin_id");
            registerFakeTable(pair, table, "id", "name", "seq", "origin_id");

            pair.source().seedBatchRow(table, mapOf("id", 1, "name", "batch_order"));

            String script = """
                    function process(record) {
                        var out = [];
                        for (var i = 1; i <= 3; i++) {
                            out.push({
                                id: record.id * 10 + i,
                                name: record.name + '_part_' + i,
                                seq: String(i),
                                origin_id: String(record.id)
                            });
                        }
                        return out;
                    }
                    """;

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-stdjs-split-1-to-n",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addStandardJs("stdjs-split", script)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, fields);

            pair.target().awaitTargetRowCount(table, 3, Duration.ofSeconds(30));
            for (int i = 1; i <= 3; i++) {
                Map<String, Object> row = pair.target().targetRow(table, 10 + i);
                assertNotNull(row, "裂变子行 id=" + (10 + i) + " 应落目标");
                assertEquals("batch_order_part_" + i, row.get("name"));
                assertEquals(String.valueOf(i), String.valueOf(row.get("seq")));
                assertEquals("1", String.valueOf(row.get("origin_id")));
            }

            // CDC 阶段再触发一次 1→3 裂变
            pair.source().emitInsert(table, mapOf("id", 2, "name", "cdc_order"));
            pair.target().awaitTargetRowCount(table, 6, Duration.ofSeconds(30));
            assertEquals("cdc_order_part_1", pair.target().targetRow(table, 21).get("name"));
            assertEquals("cdc_order_part_2", pair.target().targetRow(table, 22).get("name"));
            assertEquals("cdc_order_part_3", pair.target().targetRow(table, 23).get("name"));

            // 验证捕获的 TapRecordEvent 实例彼此独立、after Map 无共享引用污染
            List<TapRecordEvent> written = pair.target().writtenRecords();
            assertTrue(written.size() >= 6, "目标应收到至少 6 条独立写事件，实际=" + written.size());
            List<Map<String, Object>> afterMaps = new ArrayList<>();
            for (TapRecordEvent ev : written) {
                Map<String, Object> after = io.tapdata.flow.engine.V2.util.TapEventUtil.getAfter(ev);
                if (after != null) {
                    for (Map<String, Object> prev : afterMaps) {
                        assertNotSame(prev, after, "裂变输出的 TapRecordEvent 不应共享同一 after Map 引用");
                    }
                    afterMaps.add(after);
                }
            }

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-10-1-03: 标准 JS 沙箱隔离校验并锁定 ALLOWED_HOST_CLASSES 逃逸与 CacheService 泄漏缺陷 (TAP-14157)")
    void shouldEnforceStandardJsSandboxIsolationAndLockDef01() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("stdjs_sandbox");
            String table = pair.table();
            List<Field> fields = fieldsForColumns(
                    "id", "name", "src_t", "tgt_t", "storage_t", "sem_t", "rest_t", "http_t",
                    "runtime_blocked", "file_blocked", "cache_t", "custom_rest_allowed");
            registerFakeTable(pair, table,
                    "id", "name", "src_t", "tgt_t", "storage_t", "sem_t", "rest_t", "http_t",
                    "runtime_blocked", "file_blocked", "cache_t", "custom_rest_allowed");

            pair.source().seedBatchRow(table, mapOf("id", 1, "name", "probe"));

            String script = """
                    function process(record) {
                        record.src_t = typeof source;
                        record.tgt_t = typeof target;
                        record.storage_t = typeof storage;
                        record.sem_t = typeof ScriptExecutorsManager;
                        record.rest_t = typeof rest;
                        record.http_t = typeof httpUtil;
                        record.cache_t = typeof CacheService;
                        try {
                            Java.type('java.lang.Runtime');
                            record.runtime_blocked = 'false';
                        } catch (e) {
                            record.runtime_blocked = 'true';
                        }
                        try {
                            Java.type('java.io.File');
                            record.file_blocked = 'false';
                        } catch (e) {
                            record.file_blocked = 'true';
                        }
                        try {
                            var cr = Java.type('com.tapdata.processor.util.CustomRest');
                            record.custom_rest_allowed = cr ? 'true' : 'false';
                        } catch (e) {
                            record.custom_rest_allowed = 'false';
                        }
                        return record;
                    }
                    """;

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-stdjs-sandbox-isolation",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addStandardJs("stdjs-sandbox", script)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, fields);

            pair.target().awaitTargetRowCount(table, 1, Duration.ofSeconds(30));
            Map<String, Object> row = pair.target().targetRow(table, 1);
            assertNotNull(row);

            // 验证标准 JS 正常隔离项
            assertEquals("undefined", row.get("src_t"), "标准 JS 中 source 必须为 undefined");
            assertEquals("undefined", row.get("tgt_t"), "标准 JS 中 target 必须为 undefined");
            assertEquals("undefined", row.get("storage_t"), "标准 JS 中 storage 必须为 undefined");
            assertEquals("undefined", row.get("sem_t"), "标准 JS 中 ScriptExecutorsManager 必须为 undefined");
            assertEquals("undefined", row.get("rest_t"), "标准 JS 中 rest 必须为 undefined");
            assertEquals("undefined", row.get("http_t"), "标准 JS 中 httpUtil 必须为 undefined");
            assertEquals("true", row.get("runtime_blocked"), "标准 JS 必须拒绝 Java.type('java.lang.Runtime')");
            assertEquals("true", row.get("file_blocked"), "标准 JS 必须拒绝 Java.type('java.io.File')");

            // Strict XFAIL 锁定 DEF-01 (TAP-14157):
            // 1. ScriptUtil.java:L109-L128 ALLOWED_HOST_CLASSES 无条件放行 CustomRest
            // 2. HazelcastJavaScriptProcessorNode.java:L178,L227 & ScriptUtil.java:L308-L310 无条件注入 CacheService
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14157",
                    "ScriptUtil.java:L109-L128 允许标准 JS 通过 Java.type(CustomRest) 绕过隔离，且 L308-L310 泄漏 CacheService",
                    "TAP-14157",
                    () -> {
                        assertEquals("false", row.get("custom_rest_allowed"),
                                "TAP-14157: 标准 JS 应拒绝 Java.type('com.tapdata.processor.util.CustomRest')，实际放行=" + row.get("custom_rest_allowed"));
                        assertEquals("undefined", row.get("cache_t"),
                                "TAP-14157: 标准 JS 不应注入 CacheService，实际 typeof CacheService=" + row.get("cache_t"));
                    });

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-10-1-04: 锁定标准 JS UPDATE 双重调用 process()、1→N before 尾部错配及非 Map 返回值强转异常 (TAP-14159)")
    void shouldLockStandardJsUpdateDoubleInvokeBeforeMismatchAndCastErrorsDef03() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            // Sub-check A: process(after) 返回 null 过滤后，UPDATE 仍继续调用 process(before)
            EngineFeatureHarness.FakePdkPair pairA = h.fakePdkToFakePdk("stdjs_def03a");
            String tableA = pairA.table();
            List<Field> fieldsA = fieldsForColumns("id", "name", "call_count");
            registerFakeTable(pairA, tableA, "id", "name", "call_count");

            pairA.source().seedBatchRow(tableA, mapOf("id", 1, "name", "init", "call_count", "0"));

            String scriptA = """
                    function process(record) {
                        context.global.calls = (context.global.calls || 0) + 1;
                        if (record.name === 'DROP_AFTER') {
                            return null;
                        }
                        record.call_count = String(context.global.calls);
                        return record;
                    }
                    """;

            TaskDto taskA = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-stdjs-def03a",
                            pairA.sourceSpec().id, tableA,
                            pairA.targetSpec().id, tableA)
                    .addStandardJs("stdjs-def03a", scriptA)
                    .build();

            String taskIdA = h.prepareAndStartCdc(pairA, taskA, fieldsA);
            pairA.target().awaitTargetRowCount(tableA, 1, Duration.ofSeconds(30));
            assertEquals("1", String.valueOf(pairA.target().targetRow(tableA, 1).get("call_count")));

            // 发送 UPDATE（after 命中 DROP_AFTER 返回 null），再发哨兵 INSERT 读出 context.global.calls
            pairA.source()
                    .emitUpdate(tableA, mapOf("id", 1, "name", "OLD_BEFORE"), mapOf("id", 1, "name", "DROP_AFTER"))
                    .emitInsert(tableA, mapOf("id", 2, "name", "sentinel"));
            pairA.target().awaitTargetRowValue(tableA, 2, "name", "sentinel", Duration.ofSeconds(30));
            int callsAfterFilteredUpdate = Integer.parseInt(String.valueOf(pairA.target().targetRow(tableA, 2).get("call_count")));
            // 预期：1(batch) + 1(update after->null 不再调 before) + 1(sentinel) = 3；实际因 L332-334 额外调 process(before) 变成 4
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14159",
                    "HazelcastJavaScriptProcessorNode.java:L330-L334 在 process(after) 返回 null 后仍执行 process(before)",
                    "TAP-14159",
                    () -> assertEquals(3, callsAfterFilteredUpdate,
                            "TAP-14159: after 返回 null 后不应再调用 process(before)，预期累计调用 3 次，实际=" + callsAfterFilteredUpdate));
            h.stopCleanly(taskIdA);

            // Sub-check B: 1→N 裂变中 processedBefore 长度 < processedAfter，flushBeforeIfNeed(L389-L390) 提前 return 致尾部保留未变换原始 before
            EngineFeatureHarness.FakePdkPair pairB = h.fakePdkToFakePdk("stdjs_def03b");
            String tableB = pairB.table();
            List<Field> fieldsB = fieldsForColumns("id", "name", "flag", "transformed");
            registerFakeTable(pairB, tableB, "id", "name", "flag", "transformed");

            pairB.source().seedBatchRow(tableB, mapOf("id", 1, "name", "seed", "flag", "ONE", "transformed", "no"));

            String scriptB = """
                    function process(record) {
                        if (record.flag === 'TWO') {
                            return [
                                { id: record.id * 10 + 1, name: record.name + '_1', flag: 'DONE', transformed: 'yes' },
                                { id: record.id * 10 + 2, name: record.name + '_2', flag: 'DONE', transformed: 'yes' }
                            ];
                        }
                        return [
                            { id: record.id * 10 + 1, name: record.name + '_1', flag: 'DONE', transformed: 'yes' }
                        ];
                    }
                    """;

            TaskDto taskB = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-stdjs-def03b",
                            pairB.sourceSpec().id, tableB,
                            pairB.targetSpec().id, tableB)
                    .addStandardJs("stdjs-def03b", scriptB)
                    .build();

            String taskIdB = h.prepareAndStartCdc(pairB, taskB, fieldsB);
            pairB.target().awaitTargetRowCount(tableB, 1, Duration.ofSeconds(30));

            // before(flag=ONE -> 1 元素) / after(flag=TWO -> 2 元素)
            pairB.source().emitUpdate(
                    tableB,
                    mapOf("id", 1, "name", "raw_before", "flag", "ONE", "transformed", "raw"),
                    mapOf("id", 1, "name", "new_after", "flag", "TWO", "transformed", "raw"));
            pairB.target().awaitTargetRowValue(tableB, 12, "name", "new_after_2", Duration.ofSeconds(30));

            TapUpdateRecordEvent secondSplitUpdate = pairB.target().writtenRecords().stream()
                    .filter(ev -> ev instanceof TapUpdateRecordEvent)
                    .map(ev -> (TapUpdateRecordEvent) ev)
                    .filter(ev -> ev.getAfter() != null && "12".equals(String.valueOf(ev.getAfter().get("id"))))
                    .findFirst()
                    .orElse(null);
            assertNotNull(secondSplitUpdate, "应捕获到第 2 条裂变 TapUpdateRecordEvent (id=12)");
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14159",
                    "HazelcastJavaScriptProcessorNode.java:L387-L402 flushBeforeIfNeed 索引越界直接 return 导致尾部事件残留未变换原始 before",
                    "TAP-14159",
                    () -> {
                        Map<String, Object> beforeMap = secondSplitUpdate.getBefore();
                        assertTrue(beforeMap == null || "yes".equals(beforeMap.get("transformed")),
                                "TAP-14159: 第 2 条裂变事件不应残留未变换的原始 before，实际 before=" + beforeMap);
                    });
            h.stopCleanly(taskIdB);

            // Sub-check C: 脚本返回非 Map 原始值触发未校验强转 ClassCastException (L367)
            EngineFeatureHarness.FakePdkPair pairC = h.fakePdkToFakePdk("stdjs_def03c");
            String tableC = pairC.table();
            List<Field> fieldsC = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
            pairC.source().seedBatchRow(tableC, mapOf("id", 1, "name", "trigger_cce"));

            TaskDto taskC = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-stdjs-def03c-cce",
                            pairC.sourceSpec().id, tableC,
                            pairC.targetSpec().id, tableC)
                    .addStandardJs("stdjs-def03c", "function process(record) { return 'not_a_map_string'; }")
                    .build();
            taskC.setRetryIntervalSecond(1L);
            taskC.setMaxRetryTimeMinute(0L);

            TaskFixture.prepareCustom(
                    h.runtime(), taskC,
                    List.of(pairC.sourceSpec(), pairC.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(tableC, fieldsC))));
            String taskIdC = h.runtime().submitTask(taskC);
            h.runtime().awaitTaskStatus(taskIdC, 60, TaskDto.STATUS_ERROR, "runError");
            Map<String, Object> taskDoc = h.tm().findById("Task", taskIdC);
            String taskJson = String.valueOf(taskDoc);
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14159",
                    "HazelcastJavaScriptProcessorNode.java:L355,L367 对非 Map/null 返回值直接强转抛 ClassCastException/NullPointerException",
                    "TAP-14159",
                    () -> assertFalse(
                            taskJson.contains("ClassCastException") || TaskDto.STATUS_ERROR.equals(taskDoc.get("status")),
                            "TAP-14159: 非 Map 返回值应由标准 JS 节点优雅校验报错而非未检查强转崩溃，实际 status=" + taskDoc.get("status")));
        }
    }

    @Test
    @DisplayName("ENG-10-1-05: STANDARD_MIGRATE_JS 按 context.tableName 多表路由且零跨表泄漏")
    void shouldRouteStandardMigrateJsMultiTableByTableNameWithoutLeakage() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            String tblOrders = h.uniqueTable("mig_orders");
            String tblUsers = h.uniqueTable("mig_users");

            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_mig");
            FakePdkHub.Endpoint tgtEp = FakePdkHub.createEndpoint("tgt_mig");
            h.onClose(srcEp::close);
            h.onClose(tgtEp::close);

            List<Field> orderFields = fieldsForColumns("id", "name", "order_tag");
            List<Field> userFields = fieldsForColumns("id", "name", "user_tag");
            srcEp.withTable(fakeTable(tblOrders, "id", "name", "order_tag"))
                    .withTable(fakeTable(tblUsers, "id", "name", "user_tag"));
            tgtEp.withTable(fakeTable(tblOrders, "id", "name", "order_tag"))
                    .withTable(fakeTable(tblUsers, "id", "name", "user_tag"));

            srcEp.seedBatchRow(tblOrders, mapOf("id", 1, "name", "o1"))
                    .seedBatchRow(tblUsers, mapOf("id", 10, "name", "u10"));

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey()).name("fake-mig-src");
            TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), tgtEp.hubKey()).name("fake-mig-tgt");

            String script = """
                    function process(record) {
                        if (context.tableName === '%s') {
                            record.order_tag = 'ORD_' + record.name;
                        } else if (context.tableName === '%s') {
                            record.user_tag = 'USR_' + record.name;
                        }
                        return record;
                    }
                    """.formatted(tblOrders, tblUsers);

            TaskDto task = TaskDtoBuilder.migratePipeline(
                            h.newObjectIdHex(), "it-stdjs-migrate-routing",
                            srcSpec.id, tgtSpec.id, List.of(tblOrders, tblUsers))
                    .addStandardJs("std-mig-js", script)
                    .build();

            String taskId = h.prepareAndStartCdc(
                    srcSpec, tgtSpec, task,
                    List.of(
                            TaskFixture.TableModelSpec.table(tblOrders, orderFields),
                            TaskFixture.TableModelSpec.table(tblUsers, userFields)));

            tgtEp.awaitTargetRowCount(tblOrders, 1, Duration.ofSeconds(30));
            tgtEp.awaitTargetRowCount(tblUsers, 1, Duration.ofSeconds(30));

            Map<String, Object> orderRow = tgtEp.targetRow(tblOrders, 1);
            Map<String, Object> userRow = tgtEp.targetRow(tblUsers, 10);
            assertEquals("ORD_o1", orderRow.get("order_tag"));
            assertFalse(orderRow.containsKey("user_tag"), "orders 表不应泄漏 user_tag 字段");
            assertEquals("USR_u10", userRow.get("user_tag"));
            assertFalse(userRow.containsKey("order_tag"), "users 表不应泄漏 order_tag 字段");

            // CDC 增量交叉写入验证零跨表串写
            srcEp.emitInsert(tblOrders, mapOf("id", 2, "name", "o2"))
                    .emitInsert(tblUsers, mapOf("id", 20, "name", "u20"));
            tgtEp.awaitTargetRowValue(tblOrders, 2, "order_tag", "ORD_o2", Duration.ofSeconds(30));
            tgtEp.awaitTargetRowValue(tblUsers, 20, "user_tag", "USR_u20", Duration.ofSeconds(30));
            assertEquals(2L, tgtEp.targetRowCount(tblOrders));
            assertEquals(2L, tgtEp.targetRowCount(tblUsers));
            assertNull(tgtEp.targetRow(tblOrders, 20), "users 行不应串写到 orders 表");
            assertNull(tgtEp.targetRow(tblUsers, 2), "orders 行不应串写到 users 表");

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-10-1-06: JsProcessorNode(jsType=1) 标准化工具库校验并锁定 dateUtils.js DEF-04a (TAP-14160)")
    void shouldExecuteStandardizedJsType1HelpersAndLockDateUtilsDef04a() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("stdjs_type1");
            String table = pair.table();
            List<Field> fields = fieldsForColumns("id", "name", "csv_out", "arr_first", "str_fmt", "map_val", "fmt_dt", "now_dt");
            registerFakeTable(pair, table, "id", "name", "csv_out", "arr_first", "str_fmt", "map_val", "fmt_dt", "now_dt");

            pair.source().seedBatchRow(table, mapOf("id", 1, "name", "helper_check"));

            String script = """
                    function process(record) {
                        record.csv_out = csvUtils.format([{a: 1, b: 'x'}]).trim();
                        record.arr_first = String(arrayUtils.firstElement(['alpha', 'beta']));
                        record.str_fmt = stringUtils.format('hello {}', ['tapdata']);
                        var m = mapUtils.asMap({k: 'v1'});
                        record.map_val = String(m.k);
                        record.fmt_dt = String(dateUtils.formatDateTime(1700000000000));
                        record.now_dt = String(dateUtils.nowDateTime());
                        return record;
                    }
                    """;

            JsProcessorNode jsType1Node = new JsProcessorNode();
            jsType1Node.setId("js-type1-std");
            jsType1Node.setName("js-type1-std");
            jsType1Node.setJsType(ProcessorNodeType.Standard_JS.type());
            jsType1Node.setScript(script);

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-stdjs-jstype1-helpers",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addNode(jsType1Node)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, fields);

            pair.target().awaitTargetRowCount(table, 1, Duration.ofSeconds(30));
            Map<String, Object> row = pair.target().targetRow(table, 1);
            assertNotNull(row);
            assertTrue(String.valueOf(row.get("csv_out")).contains("a,b") && String.valueOf(row.get("csv_out")).contains("1,x"),
                    "csvUtils.format 应输出标准 CSV 内容，实际=" + row.get("csv_out"));
            assertEquals("alpha", row.get("arr_first"), "arrayUtils.firstElement 应返回首元素");
            assertEquals("hello tapdata", row.get("str_fmt"), "stringUtils.format 应替换占位符");
            assertEquals("v1", row.get("map_val"), "mapUtils.asMap 应正确保留键值");

            // Strict XFAIL 锁定 DEF-04a (TAP-14160): dateUtils.js:L76-L96 formatDateTime/nowDateTime 恒定返回 '9999-12-31 23:59:59'
            String fmtDt = String.valueOf(row.get("fmt_dt"));
            String nowDt = String.valueOf(row.get("now_dt"));
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14160",
                    "dateUtils.js:L76-L96 formatDateTime 忽略入参 time 且判断 date.length > 10 恒真导致恒返 '9999-12-31 23:59:59'",
                    "TAP-14160",
                    () -> {
                        assertFalse("9999-12-31 23:59:59".equals(fmtDt),
                                "TAP-14160: dateUtils.formatDateTime(1700000000000) 不应恒返 '9999-12-31 23:59:59'");
                        assertFalse("9999-12-31 23:59:59".equals(nowDt),
                                "TAP-14160: dateUtils.nowDateTime() 不应恒返 '9999-12-31 23:59:59'");
                    });

            h.stopCleanly(taskId);
        }
    }

    private static List<Field> fieldsForColumns(String... columns) {
        List<Field> fields = new ArrayList<>();
        int pos = 1;
        for (String col : columns) {
            boolean isPk = "id".equals(col);
            Field f = TaskFixture.field(
                    col,
                    isPk ? "INT" : "STRING",
                    isPk ? "{\"type\":8}" : "{\"type\":10}",
                    isPk,
                    pos++);
            if (isPk) {
                f.setPrimaryKeyPosition(1);
            }
            fields.add(f);
        }
        return fields;
    }

    private static void registerFakeTable(EngineFeatureHarness.FakePdkPair pair, String table, String... columns) {
        TapTable t = fakeTable(table, columns);
        pair.source().withTable(t);
        pair.target().withTable(fakeTable(table, columns));
    }

    private static TapTable fakeTable(String table, String... columns) {
        TapTable t = new TapTable(table);
        for (String col : columns) {
            if ("id".equals(col)) {
                TapField id = new TapField("id", "INT")
                        .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                                .maxValue(BigDecimal.valueOf(2147483647L)))
                        .primaryKeyPos(1).nullable(false);
                id.setPrimaryKey(true);
                t.add(id);
            } else {
                t.add(new TapField(col, "STRING").tapType(new TapString().bytes(65535L)).nullable(true));
            }
        }
        return t;
    }

    private static Map<String, Object> mapOf(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(String.valueOf(kv[i]), kv[i + 1]);
        }
        return m;
    }
}
