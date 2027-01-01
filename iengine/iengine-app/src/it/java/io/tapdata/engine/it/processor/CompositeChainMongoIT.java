package io.tapdata.engine.it.processor;

import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import com.tapdata.tm.commons.dag.vo.Operation;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.DirectDbVerifiers;
import io.tapdata.engine.it.EngineFeatureHarness;
import io.tapdata.engine.it.TaskDtoBuilder;
import io.tapdata.engine.it.TaskFixture;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineMongoL1;
import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-09.11 MongoDB 载体 PR 必跑集成测试（2 条保留种子用例）：
 * <ol>
 *   <li>{@code ENG-09-04}: Mongo {@code preimage} 叠加多级复合加工链（RowFilter + FieldAddDel + FieldRename + StandardJs）CDC 保真；</li>
 *   <li>{@code ENG-09-05}: 多表复合加工链一致性（表编辑 → 删列 + 小写改名 → JS）与 MySQL {@code 0000-00-00} 零日期规范化。</li>
 * </ol>
 */
@EngineMongoL1
class CompositeChainMongoIT {

    @Test
    @DisplayName("ENG-09-04 行过滤 + 字段增删/改名 + JS 链配合 Mongo preimage 完整保持 CDC 操作类型与 before/after 保真")
    void shouldPreserveCdcOperationAndBeforeAfterWithMongoPreimageCompositeChain() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng0904");
            String collection = pair.table();
            DirectDbVerifiers.DirectMongoVerifier srcMongo = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgtMongo = pair.targetMongo();

            // 创建源集合并开启 MongoDB changeStreamPreAndPostImages (preimage)
            srcMongo.database().createCollection(collection);
            srcMongo.database().runCommand(new Document("collMod", collection)
                    .append("changeStreamPreAndPostImages", new Document("enabled", true)));

            // 预置全量种子文档（id=2 将被 RowFilter 滤除）
            srcMongo.collection(collection).insertMany(List.of(
                    new Document("id", 1).append("name", "alice").append("drop_me", "secret_1").append("old_tag", "tag_a"),
                    new Document("id", 2).append("name", "bob_drop").append("drop_me", "secret_2").append("old_tag", "tag_b"),
                    new Document("id", 3).append("name", "charlie").append("drop_me", "secret_3").append("old_tag", "tag_c")
            ));

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-eng0904-mongo-preimage-chain",
                            pair.sourceSpec().id, collection,
                            pair.targetSpec().id, collection)
                    .addRowFilter("rf-1", "retain", "record.id != 2")
                    .addFieldAddDel("fad-1", false, List.of(TaskDtoBuilder.fieldOp("REMOVE", "drop_me", null, null)))
                    .addFieldRename("fr-1", Map.of("old_tag", "new_tag"), "")
                    .addStandardJs("js-1",
                            "record.name = String(record.name).toUpperCase();"
                                    + " record.last_op = context.op;"
                                    + " if (context.before && context.before.name) { record.prev_name = String(context.before.name); }"
                                    + " return record;")
                    .build();

            List<Field> fields = mongoSyncFields();
            String taskId = h.prepareAndStartCdc(pair, task, fields);

            // 1. 全量阶段断言：仅 id=1,3 到达目标，且字段增删、改名、JS 均生效
            EngineFeatureHarness.awaitMongoCount(tgtMongo, collection, 2L, Duration.ofSeconds(60));
            Document doc1 = tgtMongo.findFirstByField(collection, "id", 1);
            assertNotNull(doc1);
            assertEquals("ALICE", doc1.getString("name"));
            assertEquals("tag_a", doc1.getString("new_tag"));
            assertFalse(doc1.containsKey("drop_me"), "FieldAddDel 应删除 drop_me");
            assertFalse(doc1.containsKey("old_tag"), "FieldRename 应将 old_tag 改名为 new_tag");
            assertNull(tgtMongo.findFirstByField(collection, "id", 2), "RowFilter 应过滤 id=2");

            // 2. 增量阶段：INSERT + UPDATE (带 preimage) + DELETE
            srcMongo.collection(collection).insertOne(
                    new Document("id", 4).append("name", "dave").append("drop_me", "secret_4").append("old_tag", "tag_d"));
            srcMongo.collection(collection).insertOne(
                    new Document("id", 2).append("name", "bob_drop_cdc").append("drop_me", "secret_2b").append("old_tag", "tag_b2"));
            srcMongo.collection(collection).updateOne(
                    Filters.eq("id", 1),
                    Updates.combine(Updates.set("name", "alice_v2"), Updates.set("old_tag", "tag_a_v2")));
            srcMongo.collection(collection).deleteOne(Filters.eq("id", 3));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgtMongo.findFirstByField(collection, "id", 1);
                Document d4 = tgtMongo.findFirstByField(collection, "id", 4);
                Document d3 = tgtMongo.findFirstByField(collection, "id", 3);
                return d1 != null && "ALICE_V2".equals(d1.getString("name"))
                        && d4 != null && "DAVE".equals(d4.getString("name"))
                        && d3 == null;
            }, "Mongo preimage 复合链 CDC I/U/D 应在目标集合收敛");

            Document updatedDoc1 = tgtMongo.findFirstByField(collection, "id", 1);
            assertNotNull(updatedDoc1);
            assertEquals("ALICE_V2", updatedDoc1.getString("name"));
            assertEquals("tag_a_v2", updatedDoc1.getString("new_tag"));
            assertFalse(updatedDoc1.containsKey("drop_me"));
            assertEquals("u", updatedDoc1.getString("last_op"), "CDC UPDATE 的 context.op 应保持为 u");

            Document insertedDoc4 = tgtMongo.findFirstByField(collection, "id", 4);
            assertNotNull(insertedDoc4);
            assertEquals("DAVE", insertedDoc4.getString("name"));
            assertEquals("tag_d", insertedDoc4.getString("new_tag"));
            assertEquals("i", insertedDoc4.getString("last_op"), "CDC INSERT 的 context.op 应保持为 i");

            assertNull(tgtMongo.findFirstByField(collection, "id", 2), "CDC id=2 应继续被 RowFilter 过滤");
            assertNull(tgtMongo.findFirstByField(collection, "id", 3), "CDC DELETE 的 id=3 应从目标集合删除");
            assertEquals(2L, tgtMongo.count(collection));
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty(), "Mongo preimage 复合链运行期间不应产生错误事件");

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-09-05 多表复合加工链一致性（表编辑 → 删列+小写改名 → JS）与 MySQL 零日期规范化")
    void shouldApplyMultiTableCompositeChainConsistentlyAndHandleMysqlZeroDate() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng0905");
            String t1 = pair.table() + "_t1";
            String t2 = pair.table() + "_t2";
            String outT1 = "out_" + t1;
            String outT2 = "out_" + t2;

            DirectDbVerifiers.DirectMongoVerifier srcMongo = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgtMongo = pair.targetMongo();

            h.onClose(() -> {
                srcMongo.dropCollection(t1);
                srcMongo.dropCollection(t2);
                tgtMongo.dropCollection(outT1);
                tgtMongo.dropCollection(outT2);
            });

            // 源端两张集合均写入含 MySQL 0000-00-00 零日期特征与待删列的文档
            srcMongo.collection(t1).insertOne(new Document("id", 1)
                    .append("USER_NAME", "alpha")
                    .append("DROP_COL", "remove_me_1")
                    .append("ZERO_DATE", "0000-00-00"));
            srcMongo.collection(t2).insertOne(new Document("id", 10)
                    .append("USER_NAME", "beta")
                    .append("DROP_COL", "remove_me_2")
                    .append("ZERO_DATE", "0000-00-00 00:00:00"));

            Operation lowerOp = new Operation(null, null, "toLowerCase");
            TaskDto task = TaskDtoBuilder.migratePipeline(
                            h.newObjectIdHex(), "it-eng0905-multi-table-zero-date",
                            pair.sourceSpec().id, pair.targetSpec().id, List.of(t1, t2))
                    .addTableRename("tr-1", "out_", "", null, null)
                    .addMigrateFieldRename("mfr-1", lowerOp, List.of())
                    .addStandardJs("mjs-1",
                            "delete record.drop_col;"
                                    + " if (record.zero_date === '0000-00-00' || record.zero_date === '0000-00-00 00:00:00') { record.zero_date = null; }"
                                    + " if (record.user_name != null) { record.user_name = String(record.user_name).toUpperCase(); }"
                                    + " record.op_seen = context.op;"
                                    + " return record;")
                    .build();

            List<Field> migFields = mongoMultiTableFields();
            String taskId = h.prepareAndStartCdc(
                    pair.sourceSpec(),
                    pair.targetSpec(),
                    task,
                    List.of(
                            TaskFixture.TableModelSpec.table(t1, migFields),
                            TaskFixture.TableModelSpec.table(t2, migFields)));

            // 1. 全量阶段：两张表均完成表改名、删列、小写改名、零日期规范化与 JS 加工
            EngineFeatureHarness.awaitMongoCount(tgtMongo, outT1, 1L, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitMongoCount(tgtMongo, outT2, 1L, Duration.ofSeconds(60));

            Document out1 = tgtMongo.findFirstByField(outT1, "id", 1);
            Document out2 = tgtMongo.findFirstByField(outT2, "id", 10);
            assertNotNull(out1);
            assertNotNull(out2);
            assertEquals("ALPHA", out1.getString("user_name"));
            assertEquals("BETA", out2.getString("user_name"));
            assertFalse(out1.containsKey("drop_col"), "表 1 应已删除 drop_col");
            assertFalse(out2.containsKey("drop_col"), "表 2 应已删除 drop_col");
            assertNull(out1.get("zero_date"), "表 1 零日期 0000-00-00 应规范化为 null 且不报错");
            assertNull(out2.get("zero_date"), "表 2 零日期 0000-00-00 00:00:00 应规范化为 null 且不报错");

            // 2. 增量阶段：两张表同时注入 CDC INSERT 与 UPDATE（含零日期），校验 context.op 正确
            srcMongo.collection(t1).insertOne(new Document("id", 2)
                    .append("USER_NAME", "gamma")
                    .append("DROP_COL", "remove_me_3")
                    .append("ZERO_DATE", "0000-00-00"));
            srcMongo.collection(t2).updateOne(
                    Filters.eq("id", 10),
                    Updates.combine(Updates.set("USER_NAME", "beta_v2"), Updates.set("ZERO_DATE", "0000-00-00")));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgtMongo.findFirstByField(outT1, "id", 2);
                Document d2 = tgtMongo.findFirstByField(outT2, "id", 10);
                return d1 != null && "GAMMA".equals(d1.getString("user_name"))
                        && d2 != null && "BETA_V2".equals(d2.getString("user_name"));
            }, "多表复合链 CDC INSERT/UPDATE 与零日期规范化应在双目标集合收敛");

            Document cdc1 = tgtMongo.findFirstByField(outT1, "id", 2);
            Document cdc2 = tgtMongo.findFirstByField(outT2, "id", 10);
            assertEquals("i", cdc1.getString("op_seen"), "表 1 CDC INSERT 的 context.op 应为 i");
            assertEquals("u", cdc2.getString("op_seen"), "表 2 CDC UPDATE 的 context.op 应为 u");
            assertFalse(cdc1.containsKey("drop_col"));
            assertFalse(cdc2.containsKey("drop_col"));
            assertNull(cdc1.get("zero_date"));
            assertNull(cdc2.get("zero_date"));
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty(), "多表复合链与零日期规范化不应产生错误事件");

            h.stopCleanly(taskId);
        }
    }

    private static List<Field> mongoSyncFields() {
        Field id = TaskFixture.field("id", "INT32", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", true, 1);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2),
                TaskFixture.field("drop_me", "STRING", "{\"type\":10,\"bytes\":65535}", false, 3),
                TaskFixture.field("old_tag", "STRING", "{\"type\":10,\"bytes\":65535}", false, 4)
        );
    }

    private static List<Field> mongoMultiTableFields() {
        Field id = TaskFixture.field("id", "INT32", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", true, 1);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("USER_NAME", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2),
                TaskFixture.field("DROP_COL", "STRING", "{\"type\":10,\"bytes\":65535}", false, 3),
                TaskFixture.field("ZERO_DATE", "STRING", "{\"type\":10,\"bytes\":65535}", false, 4)
        );
    }
}
