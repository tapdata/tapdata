package io.tapdata.engine.it;

import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.testsupport.DbForgeTestGate;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RealConnectorGate;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-10.1（{@code STANDARD_JS} / {@code STANDARD_MIGRATE_JS}）MongoDB 副本集集成测试
 * （4 条原子用例：{@code ENG-10-1-07} ~ {@code ENG-10-1-10}）：
 * <ol>
 *   <li>{@code ENG-10-1-07}（种子 {@code ENG-09-09} / {@code TAP-10677}）：Mongo→Mongo 全量与 Change Stream 字段变换、
 *       {@code return null} 过滤与 BSON {@code Date} 输出；</li>
 *   <li>{@code ENG-10-1-08}：Mongo→Mongo 嵌套 {@code items[]} 数组 1→N 裂变为独立目标文档；</li>
 *   <li>{@code ENG-10-1-09}（种子 {@code ENG-09-10} / {@code TAP-14158}）：Mongo CDC {@code DELETE} 经
 *       {@code context.op = 'u'} 转为软删除 {@code UPDATE} 落盘保留目标文档，并锁定 {@code TapUpdateRecordEvent.before == null} 缺陷；</li>
 *   <li>{@code ENG-10-1-10}：Mongo→Mongo {@code STANDARD_MIGRATE_JS} 并发多集合全量与 Change Stream 变换。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#184}.</p>
 */
class StandardJsProcessorMongoIT {

    @Test
    @DisplayName("ENG-10-1-07 (Seed ENG-09-09 / TAP-10677): Mongo→Mongo 全量与增量字段变换、return null 过滤与 BSON Date 输出")
    void shouldTransformFilterAndEmitBsonDateInMongoBatchAndCdc() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("stdjs_mongo_basic");
            String col = pair.table();

            pair.sourceMongo().collection(col).insertMany(List.of(
                    new Document("_id", 1).append("name", "alice").append("temp", "drop_field"),
                    new Document("_id", 2).append("name", "SKIP_ME").append("temp", "ignored"),
                    new Document("_id", 3).append("name", "bob").append("temp", "drop_field_2")
            ));

            String script = """
                    function process(record) {
                        if (record.name === 'SKIP_ME') {
                            return null;
                        }
                        record.name = String(record.name).toUpperCase();
                        record.tag = 'M_' + record._id;
                        delete record.temp;
                        record.event_date = DateUtil.parse('2025-06-15 12:00:00', 0);
                        return record;
                    }
                    """;

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-stdjs-mongo-basic",
                            pair.sourceSpec().id, col,
                            pair.targetSpec().id, col)
                    .addStandardJs("stdjs-mongo-basic", script)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, mongoBasicFields());

            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), col, 2L, Duration.ofSeconds(45));
            Document doc1 = pair.targetMongo().findById(col, 1);
            assertNotNull(doc1);
            assertEquals("ALICE", doc1.getString("name"));
            assertEquals("M_1", doc1.getString("tag"));
            assertFalse(doc1.containsKey("temp"), "JS delete record.temp 应移除字段");
            assertInstanceOf(Date.class, doc1.get("event_date"), "DateUtil.parse 产出应写入为 BSON Date");
            assertNull(pair.targetMongo().findById(col, 2), "return null 的文档 _id=2 应过滤");

            // Change Stream 增量插入与过滤
            pair.sourceMongo().collection(col).insertOne(new Document("_id", 4).append("name", "SKIP_ME"));
            pair.sourceMongo().collection(col).insertOne(new Document("_id", 5).append("name", "charlie").append("temp", "x"));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findById(col, 5) != null,
                    "增量文档 _id=5 应经过标准 JS 写入目标集合");
            Document doc5 = pair.targetMongo().findById(col, 5);
            assertEquals("CHARLIE", doc5.getString("name"));
            assertEquals("M_5", doc5.getString("tag"));
            assertFalse(doc5.containsKey("temp"));
            assertInstanceOf(Date.class, doc5.get("event_date"));
            assertEquals(3L, pair.targetMongo().count(col), "全量+增量应精确保留 3 条 (_id=1,3,5)");
            assertNull(pair.targetMongo().findById(col, 4));

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-10-1-08: Mongo→Mongo 嵌套 items[] 数组 1→N 裂变为独立目标文档")
    void shouldSplitMongoNestedItemsArrayOneToManyIntoIsolatedDocs() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("stdjs_mongo_split");
            String col = pair.table();

            pair.sourceMongo().collection(col).insertOne(new Document("_id", 100)
                    .append("orderNo", "ORD-100")
                    .append("items", List.of(
                            new Document("sku", "SKU-A").append("qty", 2),
                            new Document("sku", "SKU-B").append("qty", 5),
                            new Document("sku", "SKU-C").append("qty", 1)
                    )));

            String script = """
                    function process(record) {
                        var items = record.items;
                        if (!items || items.length === 0) {
                            return null;
                        }
                        var out = [];
                        for (var i = 0; i < items.length; i++) {
                            var it = items[i];
                            out.push({
                                _id: record._id * 10 + (i + 1),
                                orderNo: record.orderNo,
                                sku: it.sku,
                                qty: it.qty
                            });
                        }
                        return out;
                    }
                    """;

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-stdjs-mongo-split",
                            pair.sourceSpec().id, col,
                            pair.targetSpec().id, col)
                    .addStandardJs("stdjs-mongo-split", script)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, mongoSplitFields());

            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), col, 3L, Duration.ofSeconds(45));
            assertEquals("SKU-A", pair.targetMongo().findById(col, 1001).getString("sku"));
            assertEquals("SKU-B", pair.targetMongo().findById(col, 1002).getString("sku"));
            assertEquals("SKU-C", pair.targetMongo().findById(col, 1003).getString("sku"));
            assertEquals(5, ((Number) pair.targetMongo().findById(col, 1002).get("qty")).intValue());

            // Change Stream 增量写入新嵌套数组订单
            pair.sourceMongo().collection(col).insertOne(new Document("_id", 200)
                    .append("orderNo", "ORD-200")
                    .append("items", List.of(
                            new Document("sku", "SKU-X").append("qty", 7),
                            new Document("sku", "SKU-Y").append("qty", 9)
                    )));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), col, 5L, Duration.ofSeconds(45));
            assertEquals("SKU-X", pair.targetMongo().findById(col, 2001).getString("sku"));
            assertEquals("SKU-Y", pair.targetMongo().findById(col, 2002).getString("sku"));

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-10-1-09 (Seed ENG-09-10): Mongo CDC DELETE 转软删除 UPDATE 保留目标文档并锁定 before==null 缺陷 (TAP-14158)")
    void shouldConvertMongoCdcDeleteToSoftDeleteUpdateAndLockDef02() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            // 1. 真实 Mongo→Mongo 端到端软删除验证
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("stdjs_mongo_softdel");
            String col = pair.table();

            pair.sourceMongo().collection(col).insertMany(List.of(
                    new Document("_id", 1).append("name", "keep_alive").append("is_deleted", 0),
                    new Document("_id", 2).append("name", "to_soft_delete").append("is_deleted", 0)
            ));

            String script = """
                    function process(record) {
                        if (context.op === 'd') {
                            context.op = 'u';
                            context.before = { id: record.id || record._id, name: 'custom_before_marker' };
                            record.is_deleted = 1;
                            record.deleted_tag = 'SOFT_DELETED';
                        } else {
                            record.is_deleted = 0;
                        }
                        return record;
                    }
                    """;

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-stdjs-mongo-softdel",
                            pair.sourceSpec().id, col,
                            pair.targetSpec().id, col)
                    .addStandardJs("stdjs-mongo-softdel", script)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, mongoSoftDelFields());
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), col, 2L, Duration.ofSeconds(45));

            // 删除源端 _id=2，经 JS context.op='u' 转为软删除 UPDATE
            pair.sourceMongo().collection(col).deleteOne(Filters.eq("_id", 2));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                Document d = pair.targetMongo().findById(col, 2);
                return d != null && Integer.valueOf(1).equals(d.getInteger("is_deleted"))
                        && "SOFT_DELETED".equals(d.getString("deleted_tag"));
            }, "源端 DELETE 经 context.op='u' 转换后应在目标端保留文档 _id=2 并打上软删除标记");
            assertEquals(2L, pair.targetMongo().count(col), "软删除不应减少目标文档总数");
            assertEquals(0, pair.targetMongo().findById(col, 1).getInteger("is_deleted"));
            h.stopCleanly(taskId);

            // 2. 旁路事件级验证：用同一标准 JS 软删除脚本检查输出的 TapUpdateRecordEvent.getBefore()，
            //    锁定 DEF-02 (TAP-14158): HazelcastJavaScriptProcessorNode.java:L419-L429 getTapEvent 将 before 错写到 after 致 before == null
            EngineFeatureHarness.FakePdkPair inspectPair = h.fakePdkToFakePdk("stdjs_def02_inspect");
            String inspectTable = inspectPair.table();
            List<Field> inspectFields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
            inspectPair.source().seedBatchRow(inspectTable, Map.of("id", 1, "name", "origin_row"));

            TaskDto inspectTask = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-stdjs-def02-inspect",
                            inspectPair.sourceSpec().id, inspectTable,
                            inspectPair.targetSpec().id, inspectTable)
                    .addStandardJs("stdjs-def02-inspect", script)
                    .build();
            String inspectTaskId = h.prepareAndStartCdc(inspectPair, inspectTask, inspectFields);
            inspectPair.target().awaitTargetRowCount(inspectTable, 1, Duration.ofSeconds(30));

            inspectPair.source().emitDelete(inspectTable, Map.of("id", 1, "name", "origin_row"));
            inspectPair.target().awaitTargetRowValue(inspectTable, 1, "deleted_tag", "SOFT_DELETED", Duration.ofSeconds(30));

            TapUpdateRecordEvent softDeleteEvent = inspectPair.target().writtenRecords().stream()
                    .filter(ev -> ev instanceof TapUpdateRecordEvent)
                    .map(ev -> (TapUpdateRecordEvent) ev)
                    .findFirst()
                    .orElse(null);
            assertNotNull(softDeleteEvent, "应捕获到 DELETE 转换后的 TapUpdateRecordEvent");
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14158",
                    "HazelcastJavaScriptProcessorNode.java:L419-L429 DELETE 转 UPDATE 时 getTapEvent 走 else 分支误调 setAfter(result, before) 致 context.before 丢失",
                    "TAP-14158",
                    () -> {
                        assertNotNull(softDeleteEvent.getBefore(),
                                "TAP-14158: DELETE 转软删除 UPDATE 后的 TapUpdateRecordEvent.before 不应为 null");
                        assertEquals("custom_before_marker", softDeleteEvent.getBefore().get("name"),
                                "TAP-14158: DELETE 转 UPDATE 时 context.before 应写入 TapUpdateRecordEvent.before，而非误写入 after 后被覆盖");
                    });

            h.stopCleanly(inspectTaskId);
        }
    }

    @Test
    @DisplayName("ENG-10-1-10: Mongo→Mongo STANDARD_MIGRATE_JS 并发多集合全量与 Change Stream 变换")
    void shouldRunStandardMigrateJsAcrossMultipleMongoCollectionsBatchAndCdc() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("stdjs_mig_mongo");
            String colA = pair.table();
            String colB = h.uniqueTable("stdjs_mig_mongo_b");
            h.onClose(() -> {
                pair.sourceMongo().dropCollection(colB);
                pair.targetMongo().dropCollection(colB);
            });

            pair.sourceMongo().collection(colA).insertMany(List.of(
                    new Document("_id", 1).append("name", "a1"),
                    new Document("_id", 2).append("name", "a2")
            ));
            pair.sourceMongo().collection(colB).insertMany(List.of(
                    new Document("_id", 10).append("name", "b10"),
                    new Document("_id", 20).append("name", "b20")
            ));

            String script = """
                    function process(record) {
                        record.col_tag = context.tableName + ':' + String(record.name).toUpperCase();
                        return record;
                    }
                    """;

            TaskDto task = TaskDtoBuilder.migratePipeline(
                            h.newObjectIdHex(), "it-stdjs-mongo-migrate-multi",
                            pair.sourceSpec().id, pair.targetSpec().id, List.of(colA, colB))
                    .addStandardJs("stdjs-mig-mongo", script)
                    .build();

            List<Field> fields = mongoBasicFields();
            String taskId = h.prepareAndStartCdc(
                    pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(
                            new TaskFixture.TableModelSpec(colA, "collection", fields, List.of()),
                            new TaskFixture.TableModelSpec(colB, "collection", fields, List.of())));

            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), colA, 2L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), colB, 2L, Duration.ofSeconds(45));
            assertEquals(colA + ":A1", pair.targetMongo().findById(colA, 1).getString("col_tag"));
            assertEquals(colB + ":B10", pair.targetMongo().findById(colB, 10).getString("col_tag"));

            // Change Stream 并发增量写入与更新两个集合
            pair.sourceMongo().collection(colA).insertOne(new Document("_id", 3).append("name", "a3"));
            pair.sourceMongo().collection(colB).updateOne(Filters.eq("_id", 20), Updates.set("name", "b20_upd"));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findById(colA, 3) != null
                            && (colB + ":B20_UPD").equals(
                            pair.targetMongo().findById(colB, 20) != null
                                    ? pair.targetMongo().findById(colB, 20).getString("col_tag")
                                    : null),
                    "多集合 STANDARD_MIGRATE_JS 增量事件应收敛至各自目标集合");
            assertEquals(3L, pair.targetMongo().count(colA));
            assertEquals(2L, pair.targetMongo().count(colB));
            assertEquals(colA + ":A3", pair.targetMongo().findById(colA, 3).getString("col_tag"));
            assertEquals(colB + ":B20_UPD", pair.targetMongo().findById(colB, 20).getString("col_tag"));

            h.stopCleanly(taskId);
        }
    }

    private static void requireMongoGates() {
        DbForgeTestGate.requireOrSkip(DbForgeProvisioner.enabled(), "DBForge/MongoDB",
                "StandardJsProcessorMongoIT 需要 DBForge 或本地 Docker MongoDB 副本集环境");
        RealConnectorGate.require("mongodb");
    }

    private static List<Field> mongoBasicFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10}", false, 2);
        Field temp = TaskFixture.field("temp", "STRING", "{\"type\":10}", false, 3);
        return List.of(id, name, temp);
    }

    private static List<Field> mongoSplitFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field orderNo = TaskFixture.field("orderNo", "STRING", "{\"type\":10}", false, 2);
        Field items = TaskFixture.field("items", "ARRAY", "{\"type\":2}", false, 3);
        return List.of(id, orderNo, items);
    }

    private static List<Field> mongoSoftDelFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10}", false, 2);
        Field isDeleted = TaskFixture.field("is_deleted", "INT32", "{\"type\":8}", false, 3);
        return List.of(id, name, isDeleted);
    }
}
