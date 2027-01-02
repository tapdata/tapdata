package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.dag.process.StandardJsProcessorNode;
import com.tapdata.tm.commons.dag.process.StandardMigrateJsProcessorNode;
import com.tapdata.tm.commons.dag.process.script.ScriptNewFieldOrderHelper;
import com.tapdata.tm.commons.dag.vo.FieldPostion;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.testsupport.DbForgeTestGate;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RealConnectorGate;
import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-10.1（{@code STANDARD_JS} / {@code STANDARD_MIGRATE_JS} / {@code ScriptNewFieldOrderHelper}）
 * PostgreSQL（含 Mongo→PG 跨模型）集成测试（6 条原子用例：{@code ENG-10-1-11} ~ {@code ENG-10-1-16}）：
 * <ol>
 *   <li>{@code ENG-10-1-11}（种子 {@code ENG-09-08} / {@code TAP-13432}）：单表 {@code STANDARD_JS} {@code newFieldOrder}
 *       物理列序经 PostgreSQL {@code INFORMATION_SCHEMA.COLUMNS} {@code ordinal_position} 精确验证；</li>
 *   <li>{@code ENG-10-1-12}（种子 {@code ENG-09-08} / {@code TAP-13432}）：多表 {@code STANDARD_MIGRATE_JS} 共享
 *       {@code newFieldOrder} 排序且不为未产出清单列的表补列；</li>
 *   <li>{@code ENG-10-1-13}（种子 {@code ENG-09-08} / {@code TAP-13432} / {@code TAP-11390}）：目标 PostgreSQL 节点
 *       {@code fieldsAfter} 覆盖 {@code newFieldOrder} 并在 {@code INFORMATION_SCHEMA.COLUMNS} 生效；</li>
 *   <li>{@code ENG-10-1-14}（种子 {@code ENG-09-10} / {@code TAP-7345}/{@code 8450}/{@code 8613}）：Mongo→PG 嵌套对象与数组
 *       经标准 JS 变换落入 PostgreSQL {@code JSON} / {@code JSONB} 列（全量 + 增量）；</li>
 *   <li>{@code ENG-10-1-15}（种子 {@code ENG-09-10} / {@code TAP-7345}/{@code 8450}/{@code 8613}）：PG→PG CDC {@code DELETE}
 *       经 {@code context.op = 'u'} 转为软删除 {@code UPDATE} 保留目标存量行；</li>
 *   <li>{@code ENG-10-1-16}：PG→PG {@code STANDARD_JS} 1→N 独立主键裂变与 {@code return null} 过滤（全量 + 增量）。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#184}.</p>
 */
class StandardJsProcessorPostgresIT {

    @Test
    @DisplayName("ENG-10-1-11 (Seed ENG-09-08 / TAP-13432): 单表 STANDARD_JS newFieldOrder 物理列序在 PG INFORMATION_SCHEMA.COLUMNS 精确保真")
    void shouldCreatePhysicalColumnsInNewFieldOrderForSingleTableStandardJs() throws Exception {
        requirePostgresGates(false);
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("stdjs_pg_order");
            String table = pair.table();

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "row1");

            List<String> desiredNewOrder = List.of("cdc_create_time", "cdc_update_time", "is_delete");
            String script = """
                    function process(record) {
                        record.is_delete = 0;
                        record.cdc_update_time = '2025-01-02';
                        record.cdc_create_time = '2025-01-01';
                        return record;
                    }
                    """;

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-stdjs-pg-new-field-order",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addStandardJs("stdjs-order", script)
                    .build();
            StandardJsProcessorNode jsNode = (StandardJsProcessorNode) TaskDtoBuilder.findNode(task, "stdjs-order");
            jsNode.setNewFieldOrder(desiredNewOrder);

            // 使用生产 ScriptNewFieldOrderHelper 对乱序 JS 输出字段应用 newFieldOrder，驱动 PG 目标真实建表
            List<Field> unorderedOutputFields = new ArrayList<>(List.of(
                    pgIntPk("id", 1),
                    pgVarchar("name", 2),
                    pgInt("is_delete", 3),
                    pgVarchar("cdc_update_time", 4),
                    pgVarchar("cdc_create_time", 5)
            ));
            Schema deducedSchema = new Schema();
            deducedSchema.setOriginalName(table);
            deducedSchema.setFields(unorderedOutputFields);
            ScriptNewFieldOrderHelper.applyNewFieldOrder(deducedSchema, List.of("id", "name"), jsNode.getNewFieldOrder());

            String taskId = prepareAndStartWithSeparateSchemas(
                    h, pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(table, List.of(pgIntPk("id", 1), pgVarchar("name", 2)))),
                    List.of(TaskFixture.TableModelSpec.table(table, deducedSchema.getFields())));

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1L, Duration.ofSeconds(45));
            List<String> actualColumnOrder = pair.targetJdbc().columnOrder(table);
            assertEquals(
                    List.of("id", "name", "cdc_create_time", "cdc_update_time", "is_delete"),
                    actualColumnOrder,
                    "PG 目标表 INFORMATION_SCHEMA.COLUMNS 物理列序应严格遵循 newFieldOrder");

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of(
                    "name", "row1",
                    "cdc_create_time", "2025-01-01",
                    "cdc_update_time", "2025-01-02",
                    "is_delete", 0
            ), Duration.ofSeconds(30));

            // 增量写入验证列映射准确
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "row2_cdc");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of(
                    "name", "row2_cdc",
                    "cdc_create_time", "2025-01-01",
                    "cdc_update_time", "2025-01-02",
                    "is_delete", 0
            ), Duration.ofSeconds(45));

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-10-1-12 (Seed ENG-09-08 / TAP-13432): 多表 STANDARD_MIGRATE_JS 共享 newFieldOrder 且不为未产出清单列的表补列")
    void shouldApplySharedNewFieldOrderAcrossMigrateTablesWithoutAddingAbsentColumns() throws Exception {
        requirePostgresGates(false);
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("stdjs_pg_mig_a");
            String tableA = pair.table();
            String tableB = h.uniqueTable("stdjs_pg_mig_b");
            h.onClose(() -> {
                pair.sourceJdbc().dropTableIfExists(tableB);
                pair.targetJdbc().dropTableIfExists(tableB);
            });

            pair.sourceJdbc().execute("CREATE TABLE \"" + tableA + "\" (id INT PRIMARY KEY, amount INT)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tableB + "\" (id INT PRIMARY KEY, title VARCHAR(64))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + tableA + "\" (id, amount) VALUES (?, ?)", 1, 100);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + tableB + "\" (id, title) VALUES (?, ?)", 10, "doc_b");

            List<String> sharedOrder = List.of("cdc_create_time", "ghost_only_in_order", "cdc_update_time", "is_delete");
            String script = """
                    function process(record) {
                        if (context.tableName === '%s') {
                            record.is_delete = 0;
                            record.cdc_update_time = '2025-02-02';
                            record.cdc_create_time = '2025-02-01';
                        } else if (context.tableName === '%s') {
                            record.cdc_update_time = '2025-02-09';
                        }
                        return record;
                    }
                    """.formatted(tableA, tableB);

            TaskDto task = TaskDtoBuilder.migratePipeline(
                            h.newObjectIdHex(), "it-stdjs-pg-mig-new-field-order",
                            pair.sourceSpec().id, pair.targetSpec().id, List.of(tableA, tableB))
                    .addStandardJs("stdjs-mig-order", script)
                    .build();
            StandardMigrateJsProcessorNode jsNode =
                    (StandardMigrateJsProcessorNode) TaskDtoBuilder.findNode(task, "stdjs-mig-order");
            jsNode.setNewFieldOrder(sharedOrder);

            Schema schemaA = new Schema();
            schemaA.setOriginalName(tableA);
            schemaA.setFields(new ArrayList<>(List.of(
                    pgIntPk("id", 1),
                    pgInt("amount", 2),
                    pgInt("is_delete", 3),
                    pgVarchar("cdc_update_time", 4),
                    pgVarchar("cdc_create_time", 5)
            )));
            ScriptNewFieldOrderHelper.applyNewFieldOrder(schemaA, List.of("id", "amount"), jsNode.getNewFieldOrder());

            Schema schemaB = new Schema();
            schemaB.setOriginalName(tableB);
            schemaB.setFields(new ArrayList<>(List.of(
                    pgIntPk("id", 1),
                    pgVarchar("title", 2),
                    pgVarchar("cdc_update_time", 3)
            )));
            ScriptNewFieldOrderHelper.applyNewFieldOrder(schemaB, List.of("id", "title"), jsNode.getNewFieldOrder());
            assertEquals(
                    List.of("id", "title", "cdc_update_time"),
                    schemaB.getFields().stream().map(Field::getFieldName).toList(),
                    "ScriptNewFieldOrderHelper.applyNewFieldOrder 绝不应为未产出清单列的表补列");

            String taskId = prepareAndStartWithSeparateSchemas(
                    h, pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(
                            TaskFixture.TableModelSpec.table(tableA, List.of(pgIntPk("id", 1), pgInt("amount", 2))),
                            TaskFixture.TableModelSpec.table(tableB, List.of(pgIntPk("id", 1), pgVarchar("title", 2)))),
                    List.of(
                            TaskFixture.TableModelSpec.table(tableA, schemaA.getFields()),
                            TaskFixture.TableModelSpec.table(tableB, schemaB.getFields())));

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tableA, 1L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tableB, 1L, Duration.ofSeconds(45));

            List<String> orderA = pair.targetJdbc().columnOrder(tableA);
            List<String> orderB = pair.targetJdbc().columnOrder(tableB);
            assertEquals(
                    List.of("id", "amount", "cdc_create_time", "cdc_update_time", "is_delete"),
                    orderA,
                    "tableA 应按共享 newFieldOrder 排列全部 3 个新增列且不补出 ghost_only_in_order");
            assertTrue(!orderB.contains("ghost_only_in_order"),
                    "tableB 绝不应补出仅出现在 newFieldOrder 清单中的 ghost_only_in_order 列");
            assertEquals("id", orderB.get(0));
            assertEquals("title", orderB.get(1));
            assertTrue(orderB.contains("cdc_update_time"), "tableB 应包含其产出的 cdc_update_time 列");

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tableA, "id", 1, Map.of(
                    "amount", 100, "cdc_create_time", "2025-02-01", "cdc_update_time", "2025-02-02", "is_delete", 0
            ), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tableB, "id", 10, Map.of(
                    "title", "doc_b", "cdc_update_time", "2025-02-09"
            ), Duration.ofSeconds(30));

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-10-1-13 (Seed ENG-09-08 / TAP-13432 / TAP-11390): 目标 PG fieldsAfter 覆盖 newFieldOrder 并在 INFORMATION_SCHEMA 生效")
    void shouldOverrideNewFieldOrderWithTargetFieldsAfterInPostgres() throws Exception {
        requirePostgresGates(false);
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("stdjs_pg_fa");
            String table = pair.table();

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "override_test");

            String script = """
                    function process(record) {
                        record.is_delete = 0;
                        record.cdc_update_time = '2025-03-02';
                        record.cdc_create_time = '2025-03-01';
                        return record;
                    }
                    """;

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-stdjs-pg-fields-after-override",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addStandardJs("stdjs-fa", script)
                    .build();

            StandardJsProcessorNode jsNode = (StandardJsProcessorNode) TaskDtoBuilder.findNode(task, "stdjs-fa");
            jsNode.setNewFieldOrder(List.of("cdc_create_time", "cdc_update_time", "is_delete"));

            // 在目标 PG 节点显式配置 TAP-11390 fieldsAfter，将 is_delete 置顶、cdc_update_time 排在 cdc_create_time 之前
            DataParentNode<?> targetNode = (DataParentNode<?>) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
            targetNode.setFieldsAfter(List.of(fieldPosition(
                    table,
                    List.of("is_delete", "id", "name", "cdc_update_time", "cdc_create_time"))));

            Schema deducedSchema = new Schema();
            deducedSchema.setOriginalName(table);
            deducedSchema.setFields(new ArrayList<>(List.of(
                    pgIntPk("id", 1),
                    pgVarchar("name", 2),
                    pgInt("is_delete", 3),
                    pgVarchar("cdc_update_time", 4),
                    pgVarchar("cdc_create_time", 5)
            )));
            ScriptNewFieldOrderHelper.applyNewFieldOrder(deducedSchema, List.of("id", "name"), jsNode.getNewFieldOrder());

            String taskId = prepareAndStartWithSeparateSchemas(
                    h, pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(table, List.of(pgIntPk("id", 1), pgVarchar("name", 2)))),
                    List.of(TaskFixture.TableModelSpec.table(table, deducedSchema.getFields())));

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1L, Duration.ofSeconds(45));
            List<String> actualColumnOrder = pair.targetJdbc().columnOrder(table);
            assertEquals(
                    List.of("is_delete", "id", "name", "cdc_update_time", "cdc_create_time"),
                    actualColumnOrder,
                    "目标 PG 节点显式配置的 fieldsAfter 应覆盖 JS 的 newFieldOrder 物理列序");

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of(
                    "name", "override_test",
                    "is_delete", 0,
                    "cdc_create_time", "2025-03-01",
                    "cdc_update_time", "2025-03-02"
            ), Duration.ofSeconds(30));

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-10-1-14 (Seed ENG-09-10 / TAP-7345/8450/8613): Mongo→PG 嵌套对象与数组经标准 JS 落入 PG JSON/JSONB 列（全量+增量）")
    void shouldTransformMongoNestedObjectAndArrayToPostgresJsonAndJsonb() throws Exception {
        requirePostgresGates(true);
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.mongoToPostgres("stdjs_m2pg_json");
            String table = pair.table();

            // 预建带真实 json 与 jsonb 列的目标 PG 表
            pair.targetJdbc().execute(
                    "CREATE TABLE \"" + table + "\" (\"_id\" INT PRIMARY KEY, profile_json JSON, tags_jsonb JSONB, summary VARCHAR(64))");

            pair.sourceMongo().collection(table).insertOne(new Document("_id", 1)
                    .append("profile", new Document("city", "Shanghai").append("tier", "vip"))
                    .append("tags", List.of("fast", "reliable")));

            String script = """
                    function process(record) {
                        var prof = record.profile || {};
                        var tags = record.tags || [];
                        return {
                            _id: record._id,
                            profile_json: JSON.stringify({ city: prof.city, tier: String(prof.tier).toUpperCase() }),
                            tags_jsonb: JSON.stringify(tags),
                            summary: prof.city + ':' + tags.length
                        };
                    }
                    """;

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-stdjs-mongo-to-pg-json",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addStandardJs("stdjs-m2pg-json", script)
                    .build();

            Field srcId = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
            srcId.setPrimaryKeyPosition(1);
            Field srcProfile = TaskFixture.field("profile", "DOCUMENT", "{\"type\":9}", false, 2);
            Field srcTags = TaskFixture.field("tags", "ARRAY", "{\"type\":1}", false, 3);

            Field tgtId = TaskFixture.field("_id", "integer", "{\"type\":8}", true, 1);
            tgtId.setPrimaryKeyPosition(1);
            Field profileJson = TaskFixture.field("profile_json", "json", "{\"type\":10}", false, 2);
            Field tagsJsonb = TaskFixture.field("tags_jsonb", "jsonb", "{\"type\":10}", false, 3);
            Field summary = TaskFixture.field("summary", "character varying(64)", "{\"type\":10}", false, 4);

            String taskId = prepareAndStartWithSeparateSchemas(
                    h, pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(new TaskFixture.TableModelSpec(table, "collection", List.of(srcId, srcProfile, srcTags), List.of())),
                    List.of(TaskFixture.TableModelSpec.table(table, List.of(tgtId, profileJson, tagsJsonb, summary))));

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1L, Duration.ofSeconds(45));
            Map<String, String> colTypes = pair.targetJdbc().columnTypes(table);
            assertEquals("json", colTypes.get("profile_json"));
            assertEquals("jsonb", colTypes.get("tags_jsonb"));

            Map<String, Object> row1 = pair.targetJdbc().queryRowByPk(table, "_id", 1);
            assertNotNull(row1);
            assertTrue(String.valueOf(row1.get("profile_json")).contains("Shanghai")
                    && String.valueOf(row1.get("profile_json")).contains("VIP"));
            assertTrue(String.valueOf(row1.get("tags_jsonb")).contains("fast")
                    && String.valueOf(row1.get("tags_jsonb")).contains("reliable"));
            assertEquals("Shanghai:2", row1.get("summary"));

            // Change Stream 增量写入嵌套对象与数组
            pair.sourceMongo().collection(table).insertOne(new Document("_id", 2)
                    .append("profile", new Document("city", "Shenzhen").append("tier", "gold"))
                    .append("tags", List.of("cdc", "jsonb", "v2")));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "_id", 2, Map.of("summary", "Shenzhen:3"), Duration.ofSeconds(45));
            Map<String, Object> row2 = pair.targetJdbc().queryRowByPk(table, "_id", 2);
            assertTrue(String.valueOf(row2.get("profile_json")).contains("GOLD"));
            assertTrue(String.valueOf(row2.get("tags_jsonb")).contains("jsonb"));

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-10-1-15 (Seed ENG-09-10 / TAP-7345/8450/8613): PG→PG CDC DELETE 经 context.op='u' 转为软删除 UPDATE 保留目标行")
    void shouldConvertPostgresCdcDeleteToSoftDeleteUpdatePreservingRow() throws Exception {
        requirePostgresGates(false);
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("stdjs_pg_softdel");
            String table = pair.table();

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64), is_deleted INT DEFAULT 0)");
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" REPLICA IDENTITY FULL");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name, is_deleted) VALUES (?, ?, ?)", 1, "stay", 0);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name, is_deleted) VALUES (?, ?, ?)", 2, "soft_del_me", 0);

            String script = """
                    function process(record) {
                        if (context.op === 'd') {
                            context.op = 'u';
                            record.is_deleted = 1;
                            record.name = (record.name || 'deleted') + '_SOFT_DEL';
                        } else {
                            record.is_deleted = 0;
                        }
                        return record;
                    }
                    """;

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-stdjs-pg-softdel",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addStandardJs("stdjs-pg-softdel", script)
                    .build();

            List<Field> fields = List.of(pgIntPk("id", 1), pgVarchar("name", 2), pgInt("is_deleted", 3));
            String taskId = h.prepareAndStartCdc(pair, task, fields);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 2L, Duration.ofSeconds(45));

            // 源端执行真实 DELETE，验证目标端保留该行并更新为软删除状态
            pair.sourceJdbc().executeUpdate("DELETE FROM \"" + table + "\" WHERE id = ?", 2);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of(
                    "is_deleted", 1,
                    "name", "soft_del_me_SOFT_DEL"
            ), Duration.ofSeconds(45));
            assertEquals(2L, pair.targetJdbc().count(table), "PG 目标表应保留原有 2 行不被物理删除");
            assertEquals(0, ((Number) pair.targetJdbc().queryRowByPk(table, "id", 1).get("is_deleted")).intValue());

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-10-1-16: PG→PG STANDARD_JS 1→N 独立主键裂变与 return null 过滤（全量+增量）")
    void shouldSplitOneToManyAndFilterNullInPostgresBatchAndCdc() throws Exception {
        requirePostgresGates(false);
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("stdjs_pg_split");
            String table = pair.table();

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "split_batch");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "DROP_ROW");

            String script = """
                    function process(record) {
                        if (record.name === 'DROP_ROW') {
                            return null;
                        }
                        return [
                            { id: record.id * 100 + 1, name: record.name + '_a' },
                            { id: record.id * 100 + 2, name: record.name + '_b' }
                        ];
                    }
                    """;

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-stdjs-pg-split-filter",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addStandardJs("stdjs-pg-split", script)
                    .build();

            List<Field> fields = List.of(pgIntPk("id", 1), pgVarchar("name", 2));
            String taskId = h.prepareAndStartCdc(pair, task, fields);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 2L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 101, Map.of("name", "split_batch_a"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 102, Map.of("name", "split_batch_b"), Duration.ofSeconds(30));
            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 201), "return null 的 id=2 不应裂变写入目标");

            // CDC 增量再插入 1 条过滤行与 1 条裂变行
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 3, "DROP_ROW");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 4, "split_cdc");

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 401, Map.of("name", "split_cdc_a"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 402, Map.of("name", "split_cdc_b"), Duration.ofSeconds(45));
            assertEquals(4L, pair.targetJdbc().count(table), "全量+增量裂变后目标表应精确为 4 行 (101,102,401,402)");
            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 301));

            h.stopCleanly(taskId);
        }
    }

    private static String prepareAndStartWithSeparateSchemas(
            EngineFeatureHarness h,
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            TaskDto task,
            List<TaskFixture.TableModelSpec> sourceSpecs,
            List<TaskFixture.TableModelSpec> targetSpecs) {
        TaskFixture.prepareCustom(
                h.runtime(), task, List.of(sourceSpec, targetSpec),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, sourceSpecs,
                        TaskDtoBuilder.TARGET_NODE_ID, targetSpecs));
        String taskId = h.runtime().submitTask(task);
        h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
        h.runtime().awaitSyncStage(taskId, "CDC", 120);
        return taskId;
    }

    private static void requirePostgresGates(boolean alsoRequireMongo) {
        DbForgeTestGate.requireOrSkip(DbForgeProvisioner.enabled(), "DBForge/PostgreSQL",
                "StandardJsProcessorPostgresIT 需要 DBForge 或本地 Docker PostgreSQL 15 环境");
        if (alsoRequireMongo) {
            RealConnectorGate.require("postgresql", "mongodb");
        } else {
            RealConnectorGate.require("postgresql");
        }
    }

    private static Field pgIntPk(String name, int pos) {
        Field f = TaskFixture.field(name, "integer", "{\"type\":8}", true, pos);
        f.setPrimaryKeyPosition(1);
        return f;
    }

    private static Field pgInt(String name, int pos) {
        return TaskFixture.field(name, "integer", "{\"type\":8}", false, pos);
    }

    private static Field pgVarchar(String name, int pos) {
        return TaskFixture.field(name, "character varying(64)", "{\"type\":10}", false, pos);
    }

    private static FieldPostion fieldPosition(String tableName, List<String> orderedFieldNames) {
        FieldPostion fp = new FieldPostion();
        fp.setTableName(tableName);
        List<FieldPostion.Postion> positions = new ArrayList<>();
        int idx = 1;
        for (String name : orderedFieldNames) {
            FieldPostion.Postion p = new FieldPostion.Postion();
            p.setFieldName(name);
            p.setColumnPosition(idx++);
            positions.add(p);
        }
        fp.setFields(positions);
        return fp;
    }
}
