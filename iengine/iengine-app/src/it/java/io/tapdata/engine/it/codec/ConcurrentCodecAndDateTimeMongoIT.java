package io.tapdata.engine.it.codec;

import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.process.ProcessorNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import io.tapdata.engine.it.DirectDbVerifiers;
import io.tapdata.engine.it.EngineFeatureHarness;
import io.tapdata.engine.it.TaskDtoBuilder;
import io.tapdata.engine.it.TaskFixture;
import io.tapdata.entity.schema.type.TapArray;
import io.tapdata.entity.schema.type.TapBinary;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.type.TapMap;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-18.2 MongoDB 真实副本集并发编解码与 DateTime 集成测试套件（4 条 PR 必跑）。
 *
 * <p>Refs tapdata/tapdata-baseit#224
 */
@Tag("engine-l1")
@DisplayName("ENG-18.2 MongoDB 副本集并发编解码与 DateTime 完整性套件")
class ConcurrentCodecAndDateTimeMongoIT {

    @Test
    @DisplayName("ENG-18.2-005: MongoDB 经 StandardJs+EnhancedJs 加工多层嵌套子文档、对象数组与空子文档防坍缩为 null (TAP-12246)")
    void shouldPreserveNestedSubDocumentsWithoutNullCollapseThroughJs() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng182_nested");
            String coll = pair.table();
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            Document doc1 = new Document("_id", new ObjectId())
                    .append("biz_id", "nested-1")
                    .append("profile", new Document("name", "alice")
                            .append("address", new Document("city", "Shanghai")
                                    .append("geo", new Document("lat", 31.2304).append("lng", 121.4737))))
                    .append("items", List.of(
                            new Document("sku", "SKU-1").append("meta", new Document("tag", "hot")),
                            new Document("sku", "SKU-2").append("meta", new Document())))
                    .append("emptyObj", new Document())
                    .append("explicitNull", null);
            src.collection(coll).insertOne(doc1);

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(),
                            "it-eng182-005-mongo-nested-js",
                            pair.sourceSpec().id, coll,
                            pair.targetSpec().id, coll)
                    .addStandardJs("std-js", "record.std_marker = 'STD_OK'; return record;")
                    .addEnhancedJs("enh-js", "record.enh_marker = 'ENH_OK'; return record;")
                    .build();

            List<Field> fields = List.of(
                    mongoPkField(),
                    TaskFixture.field("biz_id", "STRING", JsonUtil.toJson(new TapString().bytes(255L)), false, 2),
                    TaskFixture.field("profile", "DOCUMENT", JsonUtil.toJson(new TapMap()), false, 3),
                    TaskFixture.field("items", "ARRAY", JsonUtil.toJson(new TapArray()), false, 4),
                    TaskFixture.field("emptyObj", "DOCUMENT", JsonUtil.toJson(new TapMap()), false, 5),
                    TaskFixture.field("explicitNull", "STRING", JsonUtil.toJson(new TapString().bytes(255L)), false, 6));

            String taskId = h.prepareAndStartCdc(pair, task, fields);

            EngineFeatureHarness.awaitMongoCount(tgt, coll, 1L, Duration.ofSeconds(60));
            Document tgtDoc1 = tgt.findFirstByField(coll, "biz_id", "nested-1");
            assertNestedDocumentFidelity(tgt, tgtDoc1, "Shanghai", 31.2304, "STD_OK", "ENH_OK");

            // CDC 新增一条同样包含多层嵌套与空子文档的记录
            Document doc2 = new Document("_id", new ObjectId())
                    .append("biz_id", "nested-2")
                    .append("profile", new Document("name", "bob")
                            .append("address", new Document("city", "Shenzhen")
                                    .append("geo", new Document("lat", 22.5431).append("lng", 114.0579))))
                    .append("items", List.of(
                            new Document("sku", "SKU-3").append("meta", new Document("tag", "new")),
                            new Document("sku", "SKU-4").append("meta", new Document())))
                    .append("emptyObj", new Document())
                    .append("explicitNull", null);
            src.collection(coll).insertOne(doc2);

            EngineFeatureHarness.awaitMongoCount(tgt, coll, 2L, Duration.ofSeconds(60));
            Document tgtDoc2 = tgt.findFirstByField(coll, "biz_id", "nested-2");
            assertNestedDocumentFidelity(tgt, tgtDoc2, "Shenzhen", 22.5431, "STD_OK", "ENH_OK");

            assertFalse(logs.contains("Can't find a codec"), "不应出现 Codec 异常日志");
            logs.assertNoErrors();

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-18.2-006: MongoDB 开启 SOURCE_TO_TAP_VALUE_CONCURRENT=true 同步混合 BSON 类型全量与 CDC 增删改")
    void shouldSyncMixedBsonTypesInFullAndCdcWithConcurrentToTapValue() throws Exception {
        String prevConcurrent = System.getProperty(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_PROP_KEY);
        String prevNum = System.getProperty(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_NUM_PROP_KEY);
        System.setProperty(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_PROP_KEY, "true");
        System.setProperty(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_NUM_PROP_KEY, "4");
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng182_bson");
            String coll = pair.table();
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            Instant baseInstant = Instant.parse("2026-08-01T06:15:30.250Z");
            ObjectId oid1 = new ObjectId();
            ObjectId oid2 = new ObjectId();
            byte[] bin1 = "bson-payload-1".getBytes(StandardCharsets.UTF_8);
            byte[] bin2 = "bson-payload-2".getBytes(StandardCharsets.UTF_8);

            src.collection(coll).insertMany(List.of(
                    new Document("_id", oid1)
                            .append("k", 1)
                            .append("dt", Date.from(baseInstant))
                            .append("dec", Decimal128.parse("1234567890.12345678"))
                            .append("i64", 9007199254740993L)
                            .append("ref_oid", oid2)
                            .append("bin", new Binary(bin1)),
                    new Document("_id", oid2)
                            .append("k", 2)
                            .append("dt", Date.from(baseInstant.plusSeconds(120)))
                            .append("dec", Decimal128.parse("987654.321"))
                            .append("i64", 9007199254740994L)
                            .append("ref_oid", oid1)
                            .append("bin", new Binary(bin2))));

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    h.newObjectIdHex(),
                    "it-eng182-006-mongo-bson-concurrent",
                    pair.sourceSpec().id,
                    pair.targetSpec().id,
                    List.of(coll));
            TaskDtoBuilder.configureBatchAndConcurrency(task, 4, 4, 200L, null, null);

            List<Field> fields = List.of(
                    mongoPkField(),
                    TaskFixture.field("k", "INT32", JsonUtil.toJson(new TapNumber()), false, 2),
                    TaskFixture.field("dt", "DATE_TIME", JsonUtil.toJson(new TapDateTime().fraction(3)), false, 3),
                    TaskFixture.field("dec", "DECIMAL128", JsonUtil.toJson(new TapNumber().precision(34).scale(8)), false, 4),
                    TaskFixture.field("i64", "INT64", JsonUtil.toJson(new TapNumber()), false, 5),
                    TaskFixture.field("ref_oid", "OBJECT_ID", JsonUtil.toJson(new TapString().bytes(64L)), false, 6),
                    TaskFixture.field("bin", "BINARY", JsonUtil.toJson(new TapBinary()), false, 7));

            String taskId = h.prepareAndStartCdc(pair, task, fields);

            EngineFeatureHarness.awaitMongoCount(tgt, coll, 2L, Duration.ofSeconds(60));
            Document tgt1 = tgt.findFirstByField(coll, "k", 1);
            assertNotNull(tgt1);
            assertEquals(oid1, tgt1.get("_id"));
            assertInstanceOf(Date.class, tgt1.get("dt"));
            assertEquals(baseInstant.toEpochMilli(), ((Date) tgt1.get("dt")).getTime());
            assertBsonDecimalEquals("1234567890.12345678", tgt1.get("dec"));
            assertEquals(9007199254740993L, ((Number) tgt1.get("i64")).longValue());
            assertEquals(oid2.toHexString(), String.valueOf(tgt1.get("ref_oid")));
            assertBsonBinaryEquals(bin1, tgt1.get("bin"));

            // CDC Insert / Update / Delete
            ObjectId oid3 = new ObjectId();
            byte[] bin3 = "bson-cdc-insert-3".getBytes(StandardCharsets.UTF_8);
            Instant cdcInstant = Instant.parse("2026-08-02T10:00:00.500Z");
            src.collection(coll).insertOne(new Document("_id", oid3)
                    .append("k", 3)
                    .append("dt", Date.from(cdcInstant))
                    .append("dec", Decimal128.parse("55555.0001"))
                    .append("i64", 9007199254740999L)
                    .append("ref_oid", oid1)
                    .append("bin", new Binary(bin3)));
            src.collection(coll).updateOne(
                    new Document("_id", oid1),
                    new Document("$set", new Document("i64", 9007199254741111L)
                            .append("dec", Decimal128.parse("777.888"))));
            src.collection(coll).deleteOne(new Document("_id", oid2));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250), () -> {
                Document d1 = tgt.findFirstByField(coll, "k", 1);
                Document d2 = tgt.findFirstByField(coll, "k", 2);
                Document d3 = tgt.findFirstByField(coll, "k", 3);
                return tgt.count(coll) == 2L
                        && d1 != null && d1.get("i64") instanceof Number n && n.longValue() == 9007199254741111L
                        && d2 == null
                        && d3 != null;
            }, "等待 MongoDB CDC 增删改收敛至目标集合");

            Document tgt1After = tgt.findFirstByField(coll, "k", 1);
            assertBsonDecimalEquals("777.888", tgt1After.get("dec"));
            Document tgt3 = tgt.findFirstByField(coll, "k", 3);
            assertNotNull(tgt3);
            assertEquals(oid3, tgt3.get("_id"));
            assertEquals(cdcInstant.toEpochMilli(), ((Date) tgt3.get("dt")).getTime());
            assertBsonDecimalEquals("55555.0001", tgt3.get("dec"));
            assertBsonBinaryEquals(bin3, tgt3.get("bin"));

            assertFalse(logs.contains("Can't find a codec"), "不应出现 Codec 异常日志");
            assertFalse(logs.contains("CodecConfigurationException"), "不应出现 BSON CodecConfigurationException");
            logs.assertNoErrors();

            h.stopCleanly(taskId);
        } finally {
            restoreProp(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_PROP_KEY, prevConcurrent);
            restoreProp(HazelcastSourcePdkBaseNode.SOURCE_TO_TAP_VALUE_CONCURRENT_NUM_PROP_KEY, prevNum);
        }
    }

    @Test
    @DisplayName("ENG-18.2-007: MongoDB 串联 StandardJs+AddDateField+DateProcessor 写入真实 BSON Date 与数值零 Codec 异常 (TAP-12251)")
    void shouldWriteJsAndDateProcessorDateTimeToRealMongoBson() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng182_jsbson");
            String coll = pair.table();
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            Instant origin = Instant.parse("2026-09-10T01:00:00.000Z");
            src.collection(coll).insertOne(new Document("_id", new ObjectId())
                    .append("biz_key", "tap12251-1")
                    .append("created_at", Date.from(origin)));

            long jsCreatedMillis = Instant.parse("2026-09-10T03:00:00.000Z").toEpochMilli();
            String jsScript = "record.js_created = new Date(" + jsCreatedMillis + ");\n"
                    + "record.js_score = 98.75;\n"
                    + "return record;";
            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(),
                            "it-eng182-007-mongo-js-dateproc",
                            pair.sourceSpec().id, coll,
                            pair.targetSpec().id, coll)
                    .addStandardJs("std-js-dt", jsScript)
                    .addDateField("add-date-field", "added_date")
                    .addDateProcess("date-shift", List.of("DATE_TIME"), true, 8)
                    .build();

            List<Field> fields = List.of(
                    mongoPkField(),
                    TaskFixture.field("biz_key", "STRING", JsonUtil.toJson(new TapString().bytes(128L)), false, 2),
                    TaskFixture.field("created_at", "DATE_TIME", JsonUtil.toJson(new TapDateTime().fraction(3)), false, 3));

            String taskId = h.prepareAndStartCdc(pair, task, fields);

            EngineFeatureHarness.awaitMongoCount(tgt, coll, 1L, Duration.ofSeconds(60));
            Document tgtDoc = tgt.findFirstByField(coll, "biz_key", "tap12251-1");
            assertNotNull(tgtDoc);

            Object shiftedCreatedAt = tgtDoc.get("created_at");
            assertInstanceOf(Date.class, shiftedCreatedAt, "目标 created_at 应为真实 BSON Date");
            assertEquals(origin.plus(Duration.ofHours(8)).toEpochMilli(), ((Date) shiftedCreatedAt).getTime(),
                    "DateProcessor +8h 偏移应准确写入目标 BSON Date");

            Object addedDate = tgtDoc.get("added_date");
            assertInstanceOf(Date.class, addedDate, "AddDateField 新增字段应写入真实 BSON Date");

            Object jsCreated = tgtDoc.get("js_created");
            assertInstanceOf(Date.class, jsCreated, "StandardJs 返回的 DateTime 应写入真实 BSON Date (TAP-12251)");
            assertEquals(Instant.parse("2026-09-10T03:00:00.000Z").plus(Duration.ofHours(8)).toEpochMilli(),
                    ((Date) jsCreated).getTime(),
                    "StandardJs 新增的 DateTime 经下游 DateProcessor +8h 偏移后应精确写入 BSON Date");

            Object jsScore = tgtDoc.get("js_score");
            assertNotNull(jsScore, "StandardJs 返回数值不应为空");
            assertEquals(0, new BigDecimal("98.75").compareTo(new BigDecimal(String.valueOf(jsScore))));

            assertFalse(logs.contains("Can't find a codec"), "TAP-12251: 严禁出现 Can't find a codec 错误");
            logs.assertNoErrors();

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-18.2-008: MongoDB 并发 JS 加工任务优雅停止触发 doClose 且跨运行无 processContextThreadLocal 污染")
    void shouldCleanlyStopConcurrentJsProcessorAndAvoidContextLeakAcrossRuns() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            // Run 1: 并发 StandardJs 加工多批次文档后优雅停机
            EngineFeatureHarness.DbPair pair1 = h.mongoToMongo("eng182_jsrun1");
            String coll1 = pair1.table();
            for (int i = 1; i <= 15; i++) {
                pair1.sourceMongo().collection(coll1).insertOne(new Document("_id", new ObjectId())
                        .append("seq", i)
                        .append("val", "r1_" + i));
            }

            TaskDto task1 = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(),
                            "it-eng182-008-run1",
                            pair1.sourceSpec().id, coll1,
                            pair1.targetSpec().id, coll1)
                    .addStandardJs("js-conc-1",
                            "context.run1_secret = 'LEAK_FROM_RUN1';\n"
                                    + "record.run_tag = 'RUN_1';\n"
                                    + "record.ctx_seen = String(context.run1_secret);\n"
                                    + "return record;")
                    .build();
            enableConcurrentJs(task1, "js-conc-1", 4);

            List<Field> fields = List.of(
                    mongoPkField(),
                    TaskFixture.field("seq", "INT32", JsonUtil.toJson(new TapNumber()), false, 2),
                    TaskFixture.field("val", "STRING", JsonUtil.toJson(new TapString().bytes(128L)), false, 3));

            String taskId1 = h.prepareAndStartCdc(pair1, task1, fields);
            EngineFeatureHarness.awaitMongoCount(pair1.targetMongo(), coll1, 15L, Duration.ofSeconds(60));
            Document r1Sample = pair1.targetMongo().findFirstByField(coll1, "seq", 1);
            assertNotNull(r1Sample);
            assertEquals("RUN_1", r1Sample.getString("run_tag"));
            assertEquals("LEAK_FROM_RUN1", r1Sample.getString("ctx_seen"));

            // 优雅停止 Run 1，触发 HazelcastJavaScriptProcessorNode.doClose()
            h.stopCleanly(taskId1);
            logs.assertNoErrors();

            // Run 2: 同引擎内启动第二条独立并发 JS 任务，验证无 processContextThreadLocal 污染
            EngineFeatureHarness.DbPair pair2 = h.mongoToMongo("eng182_jsrun2");
            String coll2 = pair2.table();
            for (int i = 1; i <= 15; i++) {
                pair2.sourceMongo().collection(coll2).insertOne(new Document("_id", new ObjectId())
                        .append("seq", i)
                        .append("val", "r2_" + i));
            }

            TaskDto task2 = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(),
                            "it-eng182-008-run2",
                            pair2.sourceSpec().id, coll2,
                            pair2.targetSpec().id, coll2)
                    .addStandardJs("js-conc-2",
                            "record.run_tag = 'RUN_2';\n"
                                    + "record.leaked_from_run1 = (typeof context !== 'undefined' && context.run1_secret != null) ? String(context.run1_secret) : 'CLEAN';\n"
                                    + "return record;")
                    .build();
            enableConcurrentJs(task2, "js-conc-2", 4);

            String taskId2 = h.prepareAndStartCdc(pair2, task2, fields);
            EngineFeatureHarness.awaitMongoCount(pair2.targetMongo(), coll2, 15L, Duration.ofSeconds(60));

            for (int i = 1; i <= 15; i++) {
                Document r2Doc = pair2.targetMongo().findFirstByField(coll2, "seq", i);
                assertNotNull(r2Doc, "Run 2 目标集合缺少 seq=" + i);
                assertEquals("RUN_2", r2Doc.getString("run_tag"));
                assertEquals("CLEAN", r2Doc.getString("leaked_from_run1"),
                        "Run 2 不应观察到 Run 1 的 processContextThreadLocal 状态污染");
            }

            h.stopCleanly(taskId2);
            logs.assertNoErrors();
        }
    }

    private static Field mongoPkField() {
        Field id = TaskFixture.field("_id", "OBJECT_ID", JsonUtil.toJson(new TapString().bytes(64L)), true, 1);
        id.setPrimaryKeyPosition(1);
        return id;
    }

    private static void enableConcurrentJs(TaskDto task, String nodeId, int threads) {
        if (task.getDag() == null || task.getDag().getNodes() == null) {
            return;
        }
        for (Node<?> node : task.getDag().getNodes()) {
            if (nodeId.equals(node.getId()) && node instanceof ProcessorNode proc) {
                proc.setEnableConcurrentProcess(true);
                proc.setConcurrentNum(threads);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static void assertNestedDocumentFidelity(
            DirectDbVerifiers.DirectMongoVerifier verifier,
            Document doc,
            String expectedCity,
            double expectedLat,
            String expectedStdMarker,
            String expectedEnhMarker) {
        assertNotNull(doc, "目标文档不应为空");
        assertEquals(expectedStdMarker, doc.getString("std_marker"));
        assertEquals(expectedEnhMarker, doc.getString("enh_marker"));

        Object profileObj = doc.get("profile");
        assertInstanceOf(Document.class, profileObj, "profile 子文档不得坍缩为 null");
        Document profile = (Document) profileObj;
        Object addressObj = profile.get("address");
        assertInstanceOf(Document.class, addressObj, "profile.address 子文档不得坍缩为 null");
        Document address = (Document) addressObj;
        assertEquals(expectedCity, address.getString("city"));
        Object geoObj = address.get("geo");
        assertInstanceOf(Document.class, geoObj, "profile.address.geo 子文档不得坍缩为 null");
        assertEquals(expectedLat, ((Number) ((Document) geoObj).get("lat")).doubleValue(), 1e-6);

        Object emptyObj = doc.get("emptyObj");
        assertInstanceOf(Document.class, emptyObj, "TAP-12246: 空子文档 {} 不得坍缩为 null");
        assertTrue(((Document) emptyObj).isEmpty(), "空子文档应保持空对象 {}");

        Object itemsObj = doc.get("items");
        assertInstanceOf(List.class, itemsObj, "items 对象数组应保真");
        List<Document> items = (List<Document>) itemsObj;
        assertEquals(2, items.size());
        assertInstanceOf(Document.class, items.get(0).get("meta"));
        assertInstanceOf(Document.class, items.get(1).get("meta"), "数组内空子文档 {} 不得坍缩为 null");
        assertTrue(((Document) items.get(1).get("meta")).isEmpty());

        assertTrue(verifier.hasNestedField(doc, "explicitNull"), "显式 null 字段键应保留");
        assertNull(doc.get("explicitNull"), "显式 null 字段语义应保持 null");
    }

    private static void assertBsonDecimalEquals(String expected, Object actual) {
        assertNotNull(actual, "Decimal128 字段不应为 null");
        BigDecimal expectedBd = new BigDecimal(expected);
        BigDecimal actualBd = (actual instanceof Decimal128 d)
                ? d.bigDecimalValue()
                : new BigDecimal(String.valueOf(actual));
        assertEquals(0, expectedBd.compareTo(actualBd),
                "Decimal128 数值应精确一致: expected=" + expected + ", actual=" + actual);
    }

    private static void assertBsonBinaryEquals(byte[] expected, Object actual) {
        assertNotNull(actual, "Binary 字段不应为 null");
        byte[] actualBytes = (actual instanceof Binary b) ? b.getData() : (byte[]) actual;
        assertArrayEquals(expected, actualBytes, "Binary 字节内容应精确一致");
    }

    private static void restoreProp(String key, String previous) {
        if (previous == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, previous);
        }
    }
}
