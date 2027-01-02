package io.tapdata.engine.it;

import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.testsupport.DbForgeTestGate;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RealConnectorGate;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-09.4（{@code FIELD_PROCESSOR}）MongoDB 副本集集成测试（2 条原子用例）：
 * <ol>
 *   <li>{@code ENG-09.4-005}：Mongo-to-Mongo 全量与 Change Stream（开启 preimage）下
 *       {@code RENAME}/{@code REMOVE}/{@code CREATE} 与嵌套 BSON 路径（{@code user.profile.email}）；</li>
 *   <li>{@code ENG-09.4-006}：Mongo-to-Mongo 组合 {@code RENAME} 与 {@code CONVERT} 叠加空值与缺失字段，
 *       并锁定 D1（{@code TAP-14173}）。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#176}.</p>
 */
class FieldProcessorMongoIT {

    @Test
    @DisplayName("ENG-09.4-005: Mongo-to-Mongo 全量与 ChangeStream(preimage) RENAME/REMOVE/CREATE 及嵌套 BSON 路径")
    void shouldSyncAndStreamCompositeFieldEditWithNestedBsonAndPreimageOnMongo() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            // 1. 全量与 ChangeStream (preimage) 增量 I/U/D：验证 RENAME + REMOVE + CREATE 在 MongoDB 6 端到端收敛
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("fp_mongo_005");
            String col = pair.table();
            DirectDbVerifiers.DirectMongoVerifier srcMongo = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgtMongo = pair.targetMongo();

            // 开启 MongoDB 6 changeStreamPreAndPostImages (preimage)
            srcMongo.database().createCollection(col);
            srcMongo.database().runCommand(new Document("collMod", col)
                    .append("changeStreamPreAndPostImages", new Document("enabled", true)));

            srcMongo.collection(col).insertMany(List.of(
                    new Document("_id", 1)
                            .append("old_name", "alice")
                            .append("secret_field", "s1")
                            .append("user", new Document("profile", new Document("email", "alice@mongo.test"))),
                    new Document("_id", 2)
                            .append("old_name", "bob")
                            .append("secret_field", "s2")
                            .append("user", new Document("profile", new Document("email", "bob@mongo.test")))
            ));

            FieldProcessorNode.Operation createAudit = TaskDtoBuilder.fieldOp("CREATE", "audit_tag", null, "String");
            createAudit.setId(null); // 绕过 D2 (TAP-14174) mergeSchema(schema==null) 启动 NPE，确保运行期 CREATE 生效
            List<FieldProcessorNode.Operation> ops = List.of(
                    TaskDtoBuilder.fieldOp("RENAME", "old_name", "display_name", null),
                    TaskDtoBuilder.fieldOp("REMOVE", "secret_field", null, null),
                    createAudit
            );

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fp-mongo-005",
                            pair.sourceSpec().id, col,
                            pair.targetSpec().id, col)
                    .addFieldEdit("fp-mongo-005", ops)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, mongoNestedFields());

            EngineFeatureHarness.awaitMongoCount(tgtMongo, col, 2L, Duration.ofSeconds(60));
            Document d1 = tgtMongo.findFirstByField(col, "_id", 1);
            assertNotNull(d1);
            assertEquals("alice", d1.getString("display_name"));
            assertFalse(d1.containsKey("old_name"), "RENAME 后旧字段 old_name 应移除");
            assertFalse(d1.containsKey("secret_field"), "REMOVE 后 secret_field 应移除");
            assertEquals("", d1.getString("audit_tag"), "CREATE String 默认值应落盘");

            // ChangeStream (preimage) 增量 INSERT / UPDATE / DELETE
            srcMongo.collection(col).insertOne(new Document("_id", 3)
                    .append("old_name", "charlie")
                    .append("secret_field", "s3")
                    .append("user", new Document("profile", new Document("email", "charlie@mongo.test"))));
            srcMongo.collection(col).updateOne(
                    Filters.eq("_id", 1),
                    Updates.set("old_name", "alice_v2"));
            srcMongo.collection(col).deleteOne(Filters.eq("_id", 2));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document u1 = tgtMongo.findFirstByField(col, "_id", 1);
                Document i3 = tgtMongo.findFirstByField(col, "_id", 3);
                Document del2 = tgtMongo.findFirstByField(col, "_id", 2);
                return u1 != null && "alice_v2".equals(u1.getString("display_name"))
                        && i3 != null && "charlie".equals(i3.getString("display_name"))
                        && del2 == null;
            }, "Mongo ChangeStream (preimage) I/U/D 应在目标集合收敛");

            Document updated1 = tgtMongo.findFirstByField(col, "_id", 1);
            assertNotNull(updated1);
            assertFalse(updated1.containsKey("old_name"));
            assertFalse(updated1.containsKey("secret_field"));
            assertEquals("", updated1.getString("audit_tag"));

            Document inserted3 = tgtMongo.findFirstByField(col, "_id", 3);
            assertNotNull(inserted3);
            assertFalse(inserted3.containsKey("old_name"));
            assertFalse(inserted3.containsKey("secret_field"));
            assertEquals("", inserted3.getString("audit_tag"));
            assertNull(tgtMongo.findFirstByField(col, "_id", 2));
            assertEquals(2L, tgtMongo.count(col));
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty(), "Mongo ENG-09.4-005 运行期间不应有错误事件");
            h.stopCleanly(taskId);

            // 2. 锁定 D1 (TAP-14173): MongoDB 真实 PDK 下嵌套 BSON 路径 RENAME/REMOVE 因 TapMapValue 未解包静默失效
            EngineFeatureHarness.DbPair nestedPair = h.mongoToMongo("fp_mongo_005_nested");
            String nestedCol = nestedPair.table();
            nestedPair.sourceMongo().collection(nestedCol).insertOne(new Document("_id", 1)
                    .append("old_name", "alice")
                    .append("secret_field", "s1")
                    .append("user", new Document("profile", new Document("email", "alice@mongo.test")
                            .append("drop_nested", "gone1"))));

            TaskDto nestedTask = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fp-mongo-005-nested",
                            nestedPair.sourceSpec().id, nestedCol,
                            nestedPair.targetSpec().id, nestedCol)
                    .addFieldEdit("fp-mongo-005-nested", List.of(
                            TaskDtoBuilder.fieldOp("RENAME", "user.profile.email", "contact_email", null),
                            TaskDtoBuilder.fieldOp("REMOVE", "user.profile.drop_nested", null, null)))
                    .build();

            String nestedTaskId = h.prepareAndStartCdc(nestedPair, nestedTask, mongoNestedFields());
            EngineFeatureHarness.awaitMongoCount(nestedPair.targetMongo(), nestedCol, 1L, Duration.ofSeconds(60));
            Document nestedDoc = nestedPair.targetMongo().findFirstByField(nestedCol, "_id", 1);
            assertNotNull(nestedDoc);
            Document d1Profile = nestedDoc.get("user", Document.class).get("profile", Document.class);
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14173",
                    "HazelcastProcessorNode.java:L359-L365 needTransformValue() 遗漏 FIELD_PROCESSOR 导致 Mongo 嵌套 BSON (TapMapValue) RENAME/REMOVE 失效",
                    "TAP-14173",
                    () -> {
                        assertEquals("alice@mongo.test", d1Profile.getString("contact_email"),
                                "TAP-14173: 嵌套 BSON 路径 user.profile.email 应改名为 contact_email");
                        assertFalse(d1Profile.containsKey("email"));
                        assertFalse(d1Profile.containsKey("drop_nested"));
                    });
            h.stopCleanly(nestedTaskId);
        }
    }

    @Test
    @DisplayName("ENG-09.4-006: Mongo-to-Mongo 组合 RENAME+CONVERT 叠加空值与缺失字段并锁定 D1 (TAP-14173)")
    void shouldConvertAndRenameWithNullAndMissingFieldsOnMongo() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("fp_mongo_006");
            String col = pair.table();
            DirectDbVerifiers.DirectMongoVerifier srcMongo = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgtMongo = pair.targetMongo();

            srcMongo.collection(col).insertMany(List.of(
                    new Document("_id", 1).append("old_label", "alpha").append("raw_count", "42")
                            .append("metrics", new Document("score", "99")),
                    new Document("_id", 2).append("old_label", null).append("raw_count", null),
                    new Document("_id", 3).append("old_label", "missing_count") // 缺失 raw_count
            ));

            FieldProcessorNode.Operation convertOp = TaskDtoBuilder.fieldOp("CONVERT", "raw_count", "INTEGER", "Integer");
            convertOp.setOriginalDataType("STRING");
            FieldProcessorNode.Operation nestedConvertOp = TaskDtoBuilder.fieldOp("CONVERT", "metrics.score", "INTEGER", "Integer");
            nestedConvertOp.setOriginalDataType("STRING");
            List<FieldProcessorNode.Operation> ops = List.of(
                    TaskDtoBuilder.fieldOp("RENAME", "old_label", "label", null),
                    convertOp,
                    nestedConvertOp
            );

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fp-mongo-006",
                            pair.sourceSpec().id, col,
                            pair.targetSpec().id, col)
                    .addFieldEdit("fp-mongo-006", ops)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, mongoConvertFields());

            EngineFeatureHarness.awaitMongoCount(tgtMongo, col, 3L, Duration.ofSeconds(60));
            Document d1 = tgtMongo.findFirstByField(col, "_id", 1);
            Document d2 = tgtMongo.findFirstByField(col, "_id", 2);
            Document d3 = tgtMongo.findFirstByField(col, "_id", 3);
            assertNotNull(d1);
            assertNotNull(d2);
            assertNotNull(d3);

            assertEquals("alpha", d1.getString("label"));
            assertFalse(d1.containsKey("old_label"));
            assertEquals(42, d1.get("raw_count"), "顶层 raw_count=\"42\" 经 CONVERT->INTEGER 应转换为 Integer(42)");
            assertTrue(d2.containsKey("label"));
            assertNull(d2.get("label"), "null 字段 RENAME 后应保持 null");
            assertNull(d2.get("raw_count"), "null 字段 CONVERT 后应保持 null 不 NPE");
            assertEquals("missing_count", d3.getString("label"));
            assertFalse(d3.containsKey("raw_count"), "缺失字段 CONVERT 后不应凭空生成");

            // 锁定 D1 (TAP-14173): MongoDB 真实 PDK 下 HazelcastProcessorNode.needTransformValue() 遗漏 FIELD_PROCESSOR，
            // 嵌套文档 metrics 以 TapMapValue 进入 FieldDataFlowProcessor，导致嵌套 CONVERT metrics.score->INTEGER 静默失效
            Object actualNestedScore = d1.get("metrics", Document.class).get("score");
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14173",
                    "HazelcastProcessorNode.java:L359-L365 needTransformValue() 遗漏 FIELD_PROCESSOR 导致 Mongo 嵌套 TapMapValue CONVERT->INTEGER 静默失效",
                    "TAP-14173",
                    () -> assertEquals(99, actualNestedScore,
                            "TAP-14173: Mongo metrics.score=\"99\" 经 FIELD_PROCESSOR CONVERT->INTEGER 应为 Integer(99)，实际="
                                    + actualNestedScore + " (" + (actualNestedScore == null ? "null" : actualNestedScore.getClass().getSimpleName()) + ")"));

            // 增量写入含空值与正常值的文档，验证持续运行不报错
            srcMongo.collection(col).insertOne(new Document("_id", 4).append("old_label", "cdc_ok").append("raw_count", null));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300),
                    () -> tgtMongo.findFirstByField(col, "_id", 4) != null,
                    "CDC 含 null 字段文档 _id=4 应落入目标集合");
            assertEquals("cdc_ok", tgtMongo.findFirstByField(col, "_id", 4).getString("label"));
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());

            h.stopCleanly(taskId);
        }
    }

    private static void requireMongoGates() {
        DbForgeTestGate.requireOrSkip(DbForgeProvisioner.enabled(), "DBForge",
                "需要配置 DBForge 或本地 Docker MongoDB 副本集运行 FieldProcessorMongoIT");
        RealConnectorGate.require("mongodb");
    }

    private static List<Field> mongoNestedFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("old_name", "STRING", "{\"type\":10}", false),
                TaskFixture.field("secret_field", "STRING", "{\"type\":10}", false),
                TaskFixture.field("user", "DOCUMENT", "{\"type\":6}", false)
        );
    }

    private static List<Field> mongoConvertFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("old_label", "STRING", "{\"type\":10}", false),
                TaskFixture.field("raw_count", "STRING", "{\"type\":10}", false),
                TaskFixture.field("metrics", "DOCUMENT", "{\"type\":6}", false)
        );
    }
}
