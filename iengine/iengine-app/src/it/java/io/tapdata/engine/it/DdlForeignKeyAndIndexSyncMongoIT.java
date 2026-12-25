package io.tapdata.engine.it;

import com.mongodb.client.model.IndexOptions;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TableIndexColumn;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-06.5 MongoDB 同构 sink {@code syncIndex} 保留源索引名与 {@code syncIndexEnable} 复合索引方向判等（MongoDB 副本集真库端到端）。
 *
 * <p>覆盖 {@code ENG-04-18}、{@code ENG-06.5-10} 共 2 条 MongoDB 原子用例。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-06.5 Mongo 同构 sink syncIndex 保留原索引名与 syncIndexEnable 复合方向判等（MongoDB 副本集真库）")
class DdlForeignKeyAndIndexSyncMongoIT {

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
    @DisplayName("ENG-04-18 Mongo 同构关闭 syncIndexEnable 仅开 sink nodeConfig.syncIndex=true 保留源索引名（TAP-11887，含双关对照组）")
    void eng04_18_mongoSinkSyncIndexPreservesOriginalIndexNameWithOffControl() {
        // 1. 正向：syncIndexEnable=false，仅开 Mongo 目标节点 nodeConfig.syncIndex=true -> 保留自定义源索引名
        EngineFeatureHarness.DbPair onPair = harness.mongoToMongoWithGate("idx18_on");
        String onColl = onPair.table();
        String customIndexName = "idx_custom_biz_tap11887";
        onPair.sourceMongo().collection(onColl).insertOne(new Document("_id", 1).append("code", "C1").append("seq", 10));
        onPair.sourceMongo().collection(onColl).createIndex(
                new Document("code", 1).append("seq", -1),
                new IndexOptions().name(customIndexName).unique(true));

        List<Field> fields = mongoFields();
        // 对齐 MongodbConnector#discoverSchema 同构索引编码契约：以 "__t__" + 原生 listIndexes JSON 传递完整索引元数据（TAP-11887）
        Document rawSrcIdxDoc = findIndexDoc(onPair.sourceMongo(), onColl, customIndexName);
        assertNotNull(rawSrcIdxDoc, "源 Mongo 集合应存在自定义索引 " + customIndexName);
        TableIndex srcIdx = tableIndex("__t__" + rawSrcIdxDoc.toJson(), true,
                indexCol("code", 1, true), indexCol("seq", 2, false));

        TaskDto onTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng04-18-on-" + onColl,
                onPair.sourceSpec().id, onPair.targetSpec().id, List.of(onColl));
        DatabaseNode onTgt = (DatabaseNode) TaskDtoBuilder.findNode(onTask, TaskDtoBuilder.TARGET_NODE_ID);
        onTgt.setSyncIndexEnable(false);
        onTgt.setNodeConfig(new LinkedHashMap<>(Map.of("syncIndex", true)));

        String onTaskId = harness.prepareAndStartCdc(
                onPair.sourceSpec(), onPair.targetSpec(), onTask,
                List.of(TaskFixture.TableModelSpec.table(onColl, fields, List.of(srcIdx))));
        try {
            EngineFeatureHarness.awaitMongoCount(onPair.targetMongo(), onColl, 1L, Duration.ofSeconds(60));
            Document syncedIdx = findIndexDoc(onPair.targetMongo(), onColl, customIndexName);
            assertNotNull(syncedIdx,
                    "仅开 Mongo sink nodeConfig.syncIndex=true 必须保留源索引名 " + customIndexName
                            + "，实际=" + onPair.targetMongo().indexNames(onColl));
            assertEquals(Boolean.TRUE, syncedIdx.get("unique"), "保留索引的 unique 属性应一致");
            Document key = (Document) syncedIdx.get("key");
            assertEquals(1, key.get("code"));
            assertEquals(-1, key.get("seq"));
            assertTrue(harness.tm().getErrorEvents(onTaskId).isEmpty());
        } finally {
            harness.stopCleanly(onTaskId);
        }

        // 2. 对照组：syncIndexEnable=false 且 nodeConfig.syncIndex=false -> 不创建该业务索引（防假绿）
        EngineFeatureHarness.DbPair offPair = harness.mongoToMongoWithGate("idx18_off");
        String offColl = offPair.table();
        offPair.sourceMongo().collection(offColl).insertOne(new Document("_id", 1).append("code", "C1").append("seq", 10));
        offPair.sourceMongo().collection(offColl).createIndex(
                new Document("code", 1).append("seq", -1),
                new IndexOptions().name(customIndexName).unique(true));

        TaskDto offTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng04-18-off-" + offColl,
                offPair.sourceSpec().id, offPair.targetSpec().id, List.of(offColl));
        DatabaseNode offTgt = (DatabaseNode) TaskDtoBuilder.findNode(offTask, TaskDtoBuilder.TARGET_NODE_ID);
        offTgt.setSyncIndexEnable(false);
        offTgt.setNodeConfig(new LinkedHashMap<>(Map.of("syncIndex", false)));

        String offTaskId = harness.prepareAndStartCdc(
                offPair.sourceSpec(), offPair.targetSpec(), offTask,
                List.of(TaskFixture.TableModelSpec.table(offColl, fields, List.of(srcIdx))));
        try {
            EngineFeatureHarness.awaitMongoCount(offPair.targetMongo(), offColl, 1L, Duration.ofSeconds(60));
            assertFalse(offPair.targetMongo().indexNames(offColl).contains(customIndexName),
                    "对照组：syncIndexEnable=false 且 nodeConfig.syncIndex=false 时不应创建业务索引 " + customIndexName);
            assertTrue(harness.tm().getErrorEvents(offTaskId).isEmpty());
        } finally {
            harness.stopCleanly(offTaskId);
        }
    }

    @Test
    @DisplayName("ENG-06.5-10 MongoDB syncIndexEnable=true 复合索引方向判等（{a:1,b:1} vs {a:1,b:-1}）与真实物理索引验证")
    void eng06_5_10_mongoSyncIndexCompoundDirectionEqualityCreatesBothIndexes() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("idx65_10_dir");
        String coll = pair.table();
        String ascIdxName = "idx_ab_asc_asc";
        String descIdxName = "idx_ab_asc_desc";

        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("a", "A1").append("b", 100));

        // 源模型同时含两个不同名、同列但第二列方向相反的复合索引：{a:1, b:1} 与 {a:1, b:-1}
        // （首次建表 syncIndex 逐个下发：第一个建 {a:1,b:1} 后，第二个经 tapIndexEquals:641-643 因 fieldAsc 不同判为不等并补建 {a:1,b:-1}）
        List<Field> fields = Arrays.asList(
                pkStringField("_id", 1),
                stringField("a", 2),
                intField("b", 3));
        TableIndex ascIdx = tableIndex(ascIdxName, false,
                indexCol("a", 1, true), indexCol("b", 2, true));
        TableIndex descIdx = tableIndex(descIdxName, false,
                indexCol("a", 1, true), indexCol("b", 2, false));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng065-10-" + coll,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        DatabaseNode tgt = (DatabaseNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        tgt.setSyncIndexEnable(true);
        tgt.setNodeConfig(new LinkedHashMap<>(Map.of("syncIndex", false)));

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(coll, fields, List.of(ascIdx, descIdx))));
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(60));

            Document ascDoc = findIndexDoc(pair.targetMongo(), coll, ascIdxName);
            Document descDoc = findIndexDoc(pair.targetMongo(), coll, descIdxName);
            assertNotNull(ascDoc, "目标 Mongo 集合应存在 {a:1, b:1} 索引 " + ascIdxName
                    + "，实际=" + pair.targetMongo().indexNames(coll));
            assertNotNull(descDoc, "目标 Mongo 集合因 fieldAsc 差异应同步创建 {a:1, b:-1} 索引 " + descIdxName
                    + "，实际=" + pair.targetMongo().indexNames(coll));

            Document ascKey = (Document) ascDoc.get("key");
            assertEquals(List.of("a", "b"), List.copyOf(ascKey.keySet()), "asc 索引键序应为 [a, b]");
            assertEquals(1, ascKey.get("a"));
            assertEquals(1, ascKey.get("b"));

            Document descKey = (Document) descDoc.get("key");
            assertEquals(List.of("a", "b"), List.copyOf(descKey.keySet()), "desc 索引键序应为 [a, b]");
            assertEquals(1, descKey.get("a"));
            assertEquals(-1, descKey.get("b"));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    private static Document findIndexDoc(
            DirectDbVerifiers.DirectMongoVerifier mongo, String coll, String indexName) {
        for (Document doc : mongo.collection(coll).listIndexes()) {
            if (indexName.equals(doc.getString("name"))) {
                return doc;
            }
        }
        return null;
    }

    private static List<Field> mongoFields() {
        return Arrays.asList(
                pkStringField("_id", 1),
                stringField("code", 2),
                intField("seq", 3));
    }

    private static Field pkStringField(String name, int pos) {
        Field f = TaskFixture.field(name, "STRING", "{\"type\":10,\"bytes\":16777216}", true, pos);
        f.setPrimaryKeyPosition(1);
        return f;
    }

    private static Field stringField(String name, int pos) {
        return TaskFixture.field(name, "STRING", "{\"type\":10,\"bytes\":16777216}", false, pos);
    }

    private static Field intField(String name, int pos) {
        return TaskFixture.field(name, "INT32", "{\"type\":8,\"minValue\":-2147483648,\"maxValue\":2147483647}", false, pos);
    }

    private static TableIndexColumn indexCol(String colName, int pos, boolean asc) {
        TableIndexColumn c = new TableIndexColumn();
        c.setColumnName(colName);
        c.setColumnPosition(pos);
        c.setColumnIsAsc(asc);
        return c;
    }

    private static TableIndex tableIndex(String name, boolean unique, TableIndexColumn... cols) {
        TableIndex idx = new TableIndex();
        idx.setIndexName(name);
        idx.setUnique(unique);
        idx.setColumns(Arrays.asList(cols));
        return idx;
    }
}
