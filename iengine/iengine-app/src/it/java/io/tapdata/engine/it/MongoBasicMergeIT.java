package io.tapdata.engine.it;

import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineMongoL1;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-11.1 主从合并基础嵌套与数组合并统一 MongoDB 副本集集成测试套件（16 条原子用例，
 * 对应 {@code tapdata/tapdata-baseit#191} 与 {@code ENG-11.yaml}）。
 *
 * <p>严格遵守：
 * <ul>
 *   <li>全量使用 {@link EngineFeatureHarness#openWithMongoExternalStorage()} + {@link EngineFeatureHarness#mongoToMongo(String)}，
 *       确保真实 MongoDB 副本集外部存储写入 {@code _ts} 元数据；</li>
 *   <li>所有合并 DAG 统一使用 {@link TaskDtoBuilder#buildMergeTreeTask}，严禁调用 {@code buildMergeTask}
 *       （其 {@code subProp.setArray(subIsArray)} 与 {@code HazelcastMergeNode.selfCheckMergeTableProperties} 语义冲突）；</li>
 *   <li>已确认生产缺陷 D1（{@code TAP-14191}）、D2（{@code TAP-14190}）与 D3（{@code TAP-14196}）通过 {@link ItAssertions#expectKnownDefectAssertion}
 *       严格锁定（Strict XFAIL），不修改 {@code src/main/java}。</li>
 * </ul>
 */
@EngineMongoL1
class MongoBasicMergeIT {

    private static final Duration TIMEOUT = Duration.ofSeconds(60);
    private static final Duration POLL = Duration.ofMillis(250);
    private static final Duration STABLE_WINDOW = Duration.ofSeconds(3);

    private static final String INT32_TAP_TYPE = "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}";
    private static final String DOUBLE_TAP_TYPE = "{\"type\":8,\"min\":-1.7976931348623157E308,\"max\":1.7976931348623157E308,\"fixed\":false}";
    private static final String STRING_TAP_TYPE = "{\"type\":10,\"bytes\":65535}";

    private static EngineFeatureHarness sharedHarness;

    @BeforeAll
    static void openSharedHarness() throws Exception {
        sharedHarness = EngineFeatureHarness.openWithMongoExternalStorage();
    }

    @AfterAll
    static void closeSharedHarness() throws Exception {
        if (sharedHarness != null) {
            sharedHarness.close();
            sharedHarness = null;
        }
    }

    // ==================== 1. ENG-08-01 ====================

    @Test
    @DisplayName("ENG-08-01 1-1 内嵌对象合并（updateWrite + targetPath）全量与增量 CRUD 及子表删除清空内嵌对象")
    void shouldMergeOneToOneEmbeddedObjectAcrossInitialAndCdcCrud() throws Exception {
        EngineFeatureHarness h = sharedHarness;
        {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng0801");
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            String mainTbl = pair.table() + "_main";
            String subTbl = pair.table() + "_sub";
            String tgtTbl = pair.table() + "_tgt";
            createSourceCollection(h, src, mainTbl);
            createSourceCollection(h, src, subTbl);
            registerTargetCleanup(h, tgt, tgtTbl);

            src.collection(mainTbl).insertOne(new Document("id", 1).append("name", "order_1"));
            src.collection(subTbl).insertOne(new Document("sub_id", 101).append("order_id", 1).append("detail", "init_detail"));

            TableNode mainNode = makeTableNode("l1-main", mainTbl, pair.sourceSpec().id);
            TableNode subNode = makeTableNode("l2-sub", subTbl, pair.sourceSpec().id);
            TableNode tgtNode = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTbl, pair.targetSpec().id);

            MergeTableProperties subProp = mergeProp(
                    subNode.getId(), subTbl, pair.sourceSpec().id, mainNode.getId(),
                    MergeTableProperties.MergeType.updateWrite, "profile", false,
                    List.of(joinKey("order_id", "id")), null);
            MergeTableProperties mainProp = rootProp(mainNode.getId(), mainTbl, pair.sourceSpec().id, List.of(subProp));

            TaskDto task = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng0801-1to1-embedded",
                    List.of(mainNode, subNode), List.of(mainProp), tgtNode);

            Map<String, List<TaskFixture.TableModelSpec>> models = new LinkedHashMap<>();
            models.put(mainNode.getId(), List.of(TaskFixture.TableModelSpec.table(mainTbl, List.of(
                    pkInt("id", 1), strField("name", 2)))));
            models.put(subNode.getId(), List.of(TaskFixture.TableModelSpec.table(subTbl, List.of(
                    pkInt("sub_id", 1), intField("order_id", 2), strField("detail", 3)))));

            String taskId = startMergeTask(h, pair, task, models);

            // 全量阶段
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "id", 1);
                return doc != null && "order_1".equals(doc.getString("name"))
                        && doc.get("profile") instanceof Document p
                        && "init_detail".equals(p.getString("detail"));
            }, "ENG-08-01 全量阶段应合并 1-1 内嵌对象 profile");

            // CDC UPDATE 主表与子表
            src.collection(mainTbl).updateOne(Filters.eq("id", 1), Updates.set("name", "order_1_v2"));
            src.collection(subTbl).updateOne(Filters.eq("sub_id", 101), Updates.set("detail", "detail_v2"));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "id", 1);
                return doc != null && "order_1_v2".equals(doc.getString("name"))
                        && doc.get("profile") instanceof Document p
                        && "detail_v2".equals(p.getString("detail"));
            }, "ENG-08-01 CDC UPDATE 应实时更新主表与内嵌子对象");

            // CDC INSERT 新主子对
            src.collection(mainTbl).insertOne(new Document("id", 2).append("name", "order_2"));
            src.collection(subTbl).insertOne(new Document("sub_id", 102).append("order_id", 2).append("detail", "detail_2"));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "id", 2);
                return doc != null && "order_2".equals(doc.getString("name"))
                        && doc.get("profile") instanceof Document p
                        && "detail_2".equals(p.getString("detail"));
            }, "ENG-08-01 CDC INSERT 应合并新主子表记录");

            // CDC DELETE 子表：应清空对应内嵌子对象，主表文档保留
            // 已知生产缺陷 D3（TAP-14196）：mongodb-connector-2.12.2.jar MongodbMergeOperate#recursiveMerge
            // 在 updateWrite + 非空 targetPath DELETE 时同时向 $unset 写入 "profile.*" 与 "profile": true，触发 MongoDB code=40 路径冲突
            src.collection(subTbl).deleteOne(Filters.eq("sub_id", 101));
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14196",
                    "Defect D3: mongodb-connector MongodbMergeOperate#appendDescendantUnsetOnParentDelete 在 updateWrite 非空 targetPath 子表 DELETE 时产生 $unset 路径冲突（code=40）",
                    "D3-UNSET-PATH-CONFLICT",
                    () -> {
                        try {
                            ItAwait.awaitUntil(Duration.ofSeconds(10), POLL, () -> {
                                Document doc = tgt.findFirstByField(tgtTbl, "id", 1);
                                if (doc == null || !"order_1_v2".equals(doc.getString("name"))) {
                                    return false;
                                }
                                Object prof = doc.get("profile");
                                if (prof == null) {
                                    return true;
                                }
                                if (prof instanceof Map<?, ?> m) {
                                    return m.get("detail") == null && m.get("sub_id") == null && m.get("order_id") == null;
                                }
                                return false;
                            }, "ENG-08-01 子表 DELETE 应清空内嵌对象 profile 且保留主文档");
                        } catch (AssertionError e) {
                            Document actual = tgt.findFirstByField(tgtTbl, "id", 1);
                            throw new AssertionError("D3-UNSET-PATH-CONFLICT: profile 未在子表 DELETE 后清空（MongoDB code=40 $unset 冲突）: "
                                    + (actual == null ? "null" : actual.toJson()), e);
                        }
                    });

            h.stopCleanly(taskId);
        }
    }

    // ==================== 2. ENG-11-1-02 ====================

    @Test
    @DisplayName("ENG-11-1-02 1-1 扁平化合并（targetPath 为空）子表删除仅清除子表字段且保留主表字段")
    void shouldMergeOneToOneFlattenedAndCleanOnlySubtableFieldsOnDelete() throws Exception {
        EngineFeatureHarness h = sharedHarness;
        {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng11102");
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            String mainTbl = pair.table() + "_main";
            String subTbl = pair.table() + "_sub";
            String tgtTbl = pair.table() + "_tgt";
            createSourceCollection(h, src, mainTbl);
            createSourceCollection(h, src, subTbl);
            registerTargetCleanup(h, tgt, tgtTbl);

            src.collection(mainTbl).insertOne(new Document("id", 1).append("main_name", "alice"));
            src.collection(subTbl).insertOne(new Document("sub_id", 11).append("main_id", 1).append("sub_email", "alice@tap.io").append("sub_tier", "gold"));

            TableNode mainNode = makeTableNode("l1-main", mainTbl, pair.sourceSpec().id);
            TableNode subNode = makeTableNode("l2-sub", subTbl, pair.sourceSpec().id);
            TableNode tgtNode = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTbl, pair.targetSpec().id);

            MergeTableProperties subProp = mergeProp(
                    subNode.getId(), subTbl, pair.sourceSpec().id, mainNode.getId(),
                    MergeTableProperties.MergeType.updateWrite, "", false,
                    List.of(joinKey("main_id", "id")), null);
            MergeTableProperties mainProp = rootProp(mainNode.getId(), mainTbl, pair.sourceSpec().id, List.of(subProp));

            TaskDto task = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng11102-1to1-flattened",
                    List.of(mainNode, subNode), List.of(mainProp), tgtNode);

            Map<String, List<TaskFixture.TableModelSpec>> models = new LinkedHashMap<>();
            models.put(mainNode.getId(), List.of(TaskFixture.TableModelSpec.table(mainTbl, List.of(
                    pkInt("id", 1), strField("main_name", 2)))));
            models.put(subNode.getId(), List.of(TaskFixture.TableModelSpec.table(subTbl, List.of(
                    pkInt("sub_id", 1), intField("main_id", 2), strField("sub_email", 3), strField("sub_tier", 4)))));

            String taskId = startMergeTask(h, pair, task, models);

            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "id", 1);
                return doc != null && "alice".equals(doc.getString("main_name"))
                        && "alice@tap.io".equals(doc.getString("sub_email"))
                        && "gold".equals(doc.getString("sub_tier"));
            }, "ENG-11-1-02 全量扁平化合并应将主子表字段合并至顶层文档");

            // 子表 DELETE：仅清除子表字段，主表 id 与 main_name 保持不变
            src.collection(subTbl).deleteOne(Filters.eq("sub_id", 11));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "id", 1);
                return doc != null && "alice".equals(doc.getString("main_name"))
                        && doc.get("sub_email") == null && doc.get("sub_tier") == null;
            }, "ENG-11-1-02 扁平化子表 DELETE 应仅清除子表字段并保留主表字段");

            Document afterDel = tgt.findFirstByField(tgtTbl, "id", 1);
            assertNotNull(afterDel);
            assertEquals("alice", afterDel.getString("main_name"));
            assertEquals(1, afterDel.getInteger("id"));
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    // ==================== 3. ENG-11-1-03 ====================

    @Test
    @DisplayName("ENG-11-1-03 1-1 sub_table_first 与 main_table_first 模式验证子表先到达（全量+增量）的合并语义")
    void shouldHandleSubTableFirstAndMainTableFirstOutOfOrderArrival() throws Exception {
        EngineFeatureHarness h = sharedHarness;
        {
            // Part A: sub_table_first —— 子表全量/增量先于主表到达时，后续主表到达通过缓存反查自动拼齐
            runMergeModeCase(h, "eng11103a", MergeTableNode.SUB_TABLE_FIRST_MERGE_MODE);
            // Part B: main_table_first —— 同样验证乱序到达（CDC 子表先写、主表后写）后最终一致收敛
            runMergeModeCase(h, "eng11103b", MergeTableNode.MAIN_TABLE_FIRST_MERGE_MODE);
        }
    }

    private void runMergeModeCase(EngineFeatureHarness h, String prefix, String mergeMode) {
        EngineFeatureHarness.DbPair pair = h.mongoToMongo(prefix);
        DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
        DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

        String mainTbl = pair.table() + "_main";
        String subTbl = pair.table() + "_sub";
        String tgtTbl = pair.table() + "_tgt";
        createSourceCollection(h, src, mainTbl);
        createSourceCollection(h, src, subTbl);
        registerTargetCleanup(h, tgt, tgtTbl);

        // 全量阶段：仅在子表预置 id=10（主表暂缺），以及一对完整 id=1
        src.collection(mainTbl).insertOne(new Document("id", 1).append("title", "m1"));
        src.collection(subTbl).insertMany(List.of(
                new Document("sid", 101).append("mid", 1).append("note", "s1"),
                new Document("sid", 110).append("mid", 10).append("note", "s10_early")
        ));

        TableNode mainNode = makeTableNode("l1-main", mainTbl, pair.sourceSpec().id);
        TableNode subNode = makeTableNode("l2-sub", subTbl, pair.sourceSpec().id);
        TableNode tgtNode = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTbl, pair.targetSpec().id);

        MergeTableProperties subProp = mergeProp(
                subNode.getId(), subTbl, pair.sourceSpec().id, mainNode.getId(),
                MergeTableProperties.MergeType.updateWrite, "ext", false,
                List.of(joinKey("mid", "id")), null);
        MergeTableProperties mainProp = rootProp(mainNode.getId(), mainTbl, pair.sourceSpec().id, List.of(subProp));

        TaskDto task = TaskDtoBuilder.buildMergeTreeTask(
                h.newObjectIdHex(), "it-" + prefix + "-" + mergeMode,
                List.of(mainNode, subNode), List.of(mainProp), tgtNode);
        setMergeMode(task, mergeMode);

        Map<String, List<TaskFixture.TableModelSpec>> models = new LinkedHashMap<>();
        models.put(mainNode.getId(), List.of(TaskFixture.TableModelSpec.table(mainTbl, List.of(
                pkInt("id", 1), strField("title", 2)))));
        models.put(subNode.getId(), List.of(TaskFixture.TableModelSpec.table(subTbl, List.of(
                pkInt("sid", 1), intField("mid", 2), strField("note", 3)))));

        String taskId = startMergeTask(h, pair, task, models);

        // id=1 完整合并
        ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
            Document doc = tgt.findFirstByField(tgtTbl, "id", 1);
            return doc != null && "m1".equals(doc.getString("title"))
                    && doc.get("ext") instanceof Document ext && "s1".equals(ext.getString("note"));
        }, mergeMode + " 全量 id=1 应完整合并");

        // 全量遗留的孤儿子表 id=10 在主表迟到后应反查子表缓存拼齐
        src.collection(mainTbl).insertOne(new Document("id", 10).append("title", "m10_late"));
        ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
            Document doc = tgt.findFirstByField(tgtTbl, "id", 10);
            return doc != null && "m10_late".equals(doc.getString("title"))
                    && doc.get("ext") instanceof Document ext && "s10_early".equals(ext.getString("note"));
        }, mergeMode + " 主表迟到后应反查已缓存的全量子表 s10_early");

        // CDC 乱序：先插入子表 mid=3020 并等待子表缓存落盘，再插入主表 id=3020，确保严格子先主后
        int cdcId = MergeTableNode.SUB_TABLE_FIRST_MERGE_MODE.equals(mergeMode) ? 3021 : 3022;
        src.collection(subTbl).insertOne(new Document("sid", 120).append("mid", cdcId).append("note", "s20_cdc_early"));
        String encodedCdcKey = java.util.Base64.getEncoder()
                .encodeToString(String.valueOf(cdcId).getBytes(java.nio.charset.StandardCharsets.UTF_8));
        DirectDbVerifiers.DirectMongoVerifier ext = h.externalStorageMongo();
        if (ext != null) {
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> findExternalCacheDocByKey(ext, taskId, encodedCdcKey) != null,
                    mergeMode + " CDC 子表记录应先进入外存合并缓存");
        }
        src.collection(mainTbl).insertOne(new Document("id", cdcId).append("title", "m20_cdc_late"));
        ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
            Document doc = tgt.findFirstByField(tgtTbl, "id", cdcId);
            return doc != null && "m20_cdc_late".equals(doc.getString("title"))
                    && doc.get("ext") instanceof Document extDoc && "s20_cdc_early".equals(extDoc.getString("note"));
        }, mergeMode + " CDC 乱序子表先到主表后到应完整合并");

        assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
        h.stopCleanly(taskId);
    }

    // ==================== 4. ENG-11-1-04 ====================

    @Test
    @DisplayName("ENG-11-1-04 1-1 复合关联键与数值规范化（1 vs 1.0）通过 convertJoinKeyValue2String 精准匹配")
    void shouldNormalizeNumericCompositeJoinKeysOneVsOnePointZero() throws Exception {
        EngineFeatureHarness h = sharedHarness;
        {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng11104");
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            String mainTbl = pair.table() + "_main";
            String subTbl = pair.table() + "_sub";
            String tgtTbl = pair.table() + "_tgt";
            createSourceCollection(h, src, mainTbl);
            createSourceCollection(h, src, subTbl);
            registerTargetCleanup(h, tgt, tgtTbl);

            // 主表使用整型 1，子表使用浮点 1.0，联合租户键 tenant="tA"
            src.collection(mainTbl).insertOne(new Document("id", 1).append("tenant", "tA").append("label", "main_one"));
            src.collection(subTbl).insertOne(new Document("sub_id", 101).append("ref_id", 1.0d).append("tenant_code", "tA").append("extra", "matched_float"));

            TableNode mainNode = makeTableNode("l1-main", mainTbl, pair.sourceSpec().id);
            TableNode subNode = makeTableNode("l2-sub", subTbl, pair.sourceSpec().id);
            TableNode tgtNode = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTbl, pair.targetSpec().id);

            MergeTableProperties subProp = mergeProp(
                    subNode.getId(), subTbl, pair.sourceSpec().id, mainNode.getId(),
                    MergeTableProperties.MergeType.updateWrite, "meta", false,
                    List.of(joinKey("ref_id", "id"), joinKey("tenant_code", "tenant")), null);
            MergeTableProperties mainProp = rootProp(mainNode.getId(), mainTbl, pair.sourceSpec().id, List.of(subProp));

            TaskDto task = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng11104-composite-numeric-key",
                    List.of(mainNode, subNode), List.of(mainProp), tgtNode);

            Map<String, List<TaskFixture.TableModelSpec>> models = new LinkedHashMap<>();
            models.put(mainNode.getId(), List.of(TaskFixture.TableModelSpec.table(mainTbl, List.of(
                    pkInt("id", 1), pkStr("tenant", 2), strField("label", 3)))));
            models.put(subNode.getId(), List.of(TaskFixture.TableModelSpec.table(subTbl, List.of(
                    pkInt("sub_id", 1), doubleField("ref_id", 2), strField("tenant_code", 3), strField("extra", 4)))));

            String taskId = startMergeTask(h, pair, task, models);

            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "id", 1);
                return doc != null && "main_one".equals(doc.getString("label"))
                        && doc.get("meta") instanceof Document m
                        && "matched_float".equals(m.getString("extra"));
            }, "ENG-11-1-04 整型 1 与浮点 1.0 复合键全量阶段应精准合并");

            // CDC 阶段：主表 2 vs 子表 2.00
            src.collection(mainTbl).insertOne(new Document("id", 2).append("tenant", "tB").append("label", "main_two"));
            src.collection(subTbl).insertOne(new Document("sub_id", 102).append("ref_id", 2.00d).append("tenant_code", "tB").append("extra", "matched_cdc"));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "id", 2);
                return doc != null && "main_two".equals(doc.getString("label"))
                        && doc.get("meta") instanceof Document m
                        && "matched_cdc".equals(m.getString("extra"));
            }, "ENG-11-1-04 CDC 阶段整型 2 与浮点 2.00 复合键应精准合并");

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    // ==================== 5. ENG-08-02 ====================

    @Test
    @DisplayName("ENG-08-02 1-N 内嵌数组合并（单/联合 arrayKeys + addToSet 去重 + 1-5 宽数组 + 定向 CDC 改删）")
    void shouldMergeOneToManyEmbeddedArrayWithCompositeArrayKeysAndFiveElements() throws Exception {
        EngineFeatureHarness h = sharedHarness;
        {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng0802");
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            String mainTbl = pair.table() + "_order";
            String subTbl = pair.table() + "_item";
            String tgtTbl = pair.table() + "_tgt";
            createSourceCollection(h, src, mainTbl);
            createSourceCollection(h, src, subTbl);
            registerTargetCleanup(h, tgt, tgtTbl);

            src.collection(mainTbl).insertOne(new Document("id", 1).append("customer", "bob"));
            // 1-5 宽数组，联合 arrayKeys = [sku, seq]
            List<Document> initialItems = new ArrayList<>();
            for (int i = 1; i <= 5; i++) {
                initialItems.add(new Document("item_id", i)
                        .append("order_id", 1)
                        .append("sku", "SKU-" + i)
                        .append("seq", i)
                        .append("qty", i * 10));
            }
            src.collection(subTbl).insertMany(initialItems);

            TableNode mainNode = makeTableNode("l1-order", mainTbl, pair.sourceSpec().id);
            TableNode subNode = makeTableNode("l2-item", subTbl, pair.sourceSpec().id);
            TableNode tgtNode = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTbl, pair.targetSpec().id);

            // 注意：L2 updateIntoArray 的 isArray 必须为 false（isArray 表示父级是否为数组）
            MergeTableProperties subProp = mergeProp(
                    subNode.getId(), subTbl, pair.sourceSpec().id, mainNode.getId(),
                    MergeTableProperties.MergeType.updateIntoArray, "items", false,
                    List.of(joinKey("order_id", "id")), List.of("sku", "seq"));
            MergeTableProperties mainProp = rootProp(mainNode.getId(), mainTbl, pair.sourceSpec().id, List.of(subProp));

            TaskDto task = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng0802-1toN-array",
                    List.of(mainNode, subNode), List.of(mainProp), tgtNode);

            Map<String, List<TaskFixture.TableModelSpec>> models = new LinkedHashMap<>();
            models.put(mainNode.getId(), List.of(TaskFixture.TableModelSpec.table(mainTbl, List.of(
                    pkInt("id", 1), strField("customer", 2)))));
            models.put(subNode.getId(), List.of(TaskFixture.TableModelSpec.table(subTbl, List.of(
                    pkInt("item_id", 1), intField("order_id", 2), strField("sku", 3), intField("seq", 4), intField("qty", 5)))));

            String taskId = startMergeTask(h, pair, task, models);

            // 全量 5 元素到达且无重复
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "id", 1);
                List<Document> items = getDocList(doc, "items");
                return items.size() == 5;
            }, "ENG-08-02 全量阶段应合并 5 个数组元素");

            // CDC 定向 UPDATE (SKU-3, seq=3) -> qty=999
            src.collection(subTbl).updateOne(Filters.eq("item_id", 3), Updates.set("qty", 999));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                List<Document> items = getDocList(tgt.findFirstByField(tgtTbl, "id", 1), "items");
                if (items.size() != 5) {
                    return false;
                }
                return items.stream().anyMatch(d -> "SKU-3".equals(d.getString("sku")) && Integer.valueOf(999).equals(d.getInteger("qty")));
            }, "ENG-08-02 联合 arrayKeys 定向 UPDATE 应精确更新 SKU-3 且不产生重复元素");

            // CDC 定向 DELETE (SKU-2, seq=2) -> 剩余 4 元素
            src.collection(subTbl).deleteOne(Filters.eq("item_id", 2));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                List<Document> items = getDocList(tgt.findFirstByField(tgtTbl, "id", 1), "items");
                return items.size() == 4 && items.stream().noneMatch(d -> "SKU-2".equals(d.getString("sku")));
            }, "ENG-08-02 联合 arrayKeys 定向 DELETE 应仅移除 SKU-2 保留其余 4 元素");

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    // ==================== 6. ENG-11-1-06 ====================

    @Test
    @DisplayName("ENG-11-1-06 1-N 数组重复键幂等写入（isArrayMergeInsert）与 $pull 后 CDC 重插恢复")
    void shouldMaintainArrayIdempotencyAndSupportReinsertAfterPull() throws Exception {
        EngineFeatureHarness h = sharedHarness;
        {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng11106");
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            String mainTbl = pair.table() + "_order";
            String subTbl = pair.table() + "_item";
            String tgtTbl = pair.table() + "_tgt";
            createSourceCollection(h, src, mainTbl);
            createSourceCollection(h, src, subTbl);
            registerTargetCleanup(h, tgt, tgtTbl);

            src.collection(mainTbl).insertOne(new Document("id", 1).append("code", "ORD-1"));
            src.collection(subTbl).insertMany(List.of(
                    new Document("item_id", 10).append("order_id", 1).append("val", "v1"),
                    new Document("item_id", 20).append("order_id", 1).append("val", "v2")
            ));

            TableNode mainNode = makeTableNode("l1-order", mainTbl, pair.sourceSpec().id);
            TableNode subNode = makeTableNode("l2-item", subTbl, pair.sourceSpec().id);
            TableNode tgtNode = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTbl, pair.targetSpec().id);

            MergeTableProperties subProp = mergeProp(
                    subNode.getId(), subTbl, pair.sourceSpec().id, mainNode.getId(),
                    MergeTableProperties.MergeType.updateIntoArray, "items", false,
                    List.of(joinKey("order_id", "id")), List.of("item_id"));
            MergeTableProperties mainProp = rootProp(mainNode.getId(), mainTbl, pair.sourceSpec().id, List.of(subProp));

            TaskDto task = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng11106-array-idempotency",
                    List.of(mainNode, subNode), List.of(mainProp), tgtNode);

            Map<String, List<TaskFixture.TableModelSpec>> models = new LinkedHashMap<>();
            models.put(mainNode.getId(), List.of(TaskFixture.TableModelSpec.table(mainTbl, List.of(
                    pkInt("id", 1), strField("code", 2)))));
            models.put(subNode.getId(), List.of(TaskFixture.TableModelSpec.table(subTbl, List.of(
                    pkInt("item_id", 1), intField("order_id", 2), strField("val", 3)))));

            String taskId = startMergeTask(h, pair, task, models);

            ItAwait.awaitUntil(TIMEOUT, POLL, () -> getDocList(tgt.findFirstByField(tgtTbl, "id", 1), "items").size() == 2,
                    "ENG-11-1-06 全量应合并 2 个数组元素");

            // 删除 item_id=10（$pull）
            src.collection(subTbl).deleteOne(Filters.eq("item_id", 10));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                List<Document> items = getDocList(tgt.findFirstByField(tgtTbl, "id", 1), "items");
                return items.size() == 1 && Integer.valueOf(20).equals(items.get(0).getInteger("item_id"));
            }, "ENG-11-1-06 删除 item_id=10 后数组应仅剩 item_id=20");

            // 相同 arrayKey (item_id=10) CDC 重插
            src.collection(subTbl).insertOne(new Document("item_id", 10).append("order_id", 1).append("val", "v1_reinserted"));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                List<Document> items = getDocList(tgt.findFirstByField(tgtTbl, "id", 1), "items");
                return items.size() == 2 && items.stream().anyMatch(
                        d -> Integer.valueOf(10).equals(d.getInteger("item_id")) && "v1_reinserted".equals(d.getString("val")));
            }, "ENG-11-1-06 $pull 后重插相同 item_id=10 应幂等恢复且无重复元素");

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    // ==================== 7. ENG-11-1-07 (Defect D2 -> TAP-14190) ====================

    @Test
    @DisplayName("ENG-11-1-07 1-N 数组删除最后一条子记录后外存缓存清理与主表重插反查（Strict XFAIL 锁定 Defect D2 / TAP-14190）")
    void shouldCleanArrayCacheOnLastElementDeleteAndLockDefectD2() throws Exception {
        EngineFeatureHarness h = sharedHarness;
        {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng11107");
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();
            DirectDbVerifiers.DirectMongoVerifier extStorage = h.externalStorageMongo();
            assertNotNull(extStorage, "必须使用真实 MongoDB 外部存储以复现 _ts 幽灵文档缺陷 D2");

            String mainTbl = pair.table() + "_order";
            String subTbl = pair.table() + "_item";
            String tgtTbl = pair.table() + "_tgt";
            createSourceCollection(h, src, mainTbl);
            createSourceCollection(h, src, subTbl);
            registerTargetCleanup(h, tgt, tgtTbl);

            src.collection(mainTbl).insertOne(new Document("id", 7071).append("title", "o1"));
            src.collection(subTbl).insertOne(new Document("item_id", 7101).append("order_id", 7071).append("name", "only_item"));

            TableNode mainNode = makeTableNode("l1-order", mainTbl, pair.sourceSpec().id);
            TableNode subNode = makeTableNode("l2-item", subTbl, pair.sourceSpec().id);
            TableNode tgtNode = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTbl, pair.targetSpec().id);

            MergeTableProperties subProp = mergeProp(
                    subNode.getId(), subTbl, pair.sourceSpec().id, mainNode.getId(),
                    MergeTableProperties.MergeType.updateIntoArray, "items", false,
                    List.of(joinKey("order_id", "id")), List.of("item_id"));
            MergeTableProperties mainProp = rootProp(mainNode.getId(), mainTbl, pair.sourceSpec().id, List.of(subProp));

            TaskDto task = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng11107-d2-last-elem-delete",
                    List.of(mainNode, subNode), List.of(mainProp), tgtNode);

            Map<String, List<TaskFixture.TableModelSpec>> models = new LinkedHashMap<>();
            models.put(mainNode.getId(), List.of(TaskFixture.TableModelSpec.table(mainTbl, List.of(
                    pkInt("id", 1), strField("title", 2)))));
            models.put(subNode.getId(), List.of(TaskFixture.TableModelSpec.table(subTbl, List.of(
                    pkInt("item_id", 1), intField("order_id", 2), strField("name", 3)))));

            String taskId = startMergeTask(h, pair, task, models);

            ItAwait.awaitUntil(TIMEOUT, POLL, () -> getDocList(tgt.findFirstByField(tgtTbl, "id", 7071), "items").size() == 1,
                    "ENG-11-1-07 全量阶段应写入唯一数组元素 item_id=7101");

            // 等待 Hazelcast write-behind 将子表缓存（key=Base64("7071")）刷盘到 MongoDB 外存，
            // 再从 Hazelcast 内存逐出该 key，模拟生产 LRU 淘汰后从 MongoDB 回读带 _ts 的真实场景
            String encodedJoinKey = java.util.Base64.getEncoder().encodeToString("7071".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> findExternalCacheDocByKey(extStorage, taskId, encodedJoinKey) != null,
                    "ENG-11-1-07 应将子表合并缓存刷盘至 MongoDB 外存");
            evictFromAllHazelcastMaps(encodedJoinKey);

            // 删除唯一子记录 item_id=7101：触发 HazelcastMergeNode.deleteCache 从 MongoDB 回读并删除唯一元素
            src.collection(subTbl).deleteOne(Filters.eq("item_id", 7101));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> getDocList(tgt.findFirstByField(tgtTbl, "id", 7071), "items").isEmpty(),
                    "ENG-11-1-07 目标数组应在删除最后一条子记录后变空");

            // 等待 write-behind 将 deleteCache 的结果（正常应删除整条文档；D2 缺陷会写回仅含 _ts 的幽灵文档）刷盘到 MongoDB
            String encodedItemPk = java.util.Base64.getEncoder().encodeToString("7101".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document cached = findExternalCacheDocByKey(extStorage, taskId, encodedJoinKey);
                if (cached == null) {
                    return true;
                }
                Document val = cached.get("value", Document.class);
                return val == null || !val.containsKey(encodedItemPk);
            }, "ENG-11-1-07 删除最后一条子记录后外存应移除 item_id=7101 缓存条目");

            // 定位外存 MongoDB 中该子表的合并缓存集合并检查是否残留仅含 {_ts} 的幽灵文档
            // HazelcastMergeNode.deleteCache(L1584-L1598) 未排除 _ts 导致 MapUtils.isEmpty 为 false，upsert 写回 {_ts: ...} 幽灵文档
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14190",
                    "Defect D2: HazelcastMergeNode#deleteCache 未忽略 MongoDB 外存 _ts 键，删除最后一条子记录后残留 {_ts} 幽灵缓存文档",
                    "D2-GHOST-TS-CACHE",
                    () -> {
                        Document ghost = findExternalCacheDocByKey(extStorage, taskId, encodedJoinKey);
                        if (ghost != null) {
                            throw new AssertionError("D2-GHOST-TS-CACHE: 删除最后一条子记录后外存仍残留 _ts 幽灵文档: " + ghost.toJson());
                        }
                    });

            // 进一步验证主表重插后目标文档仍可收敛（主表不崩溃、数组不出现脏元素）
            src.collection(mainTbl).deleteOne(Filters.eq("id", 7071));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> tgt.findFirstByField(tgtTbl, "id", 7071) == null,
                    "ENG-11-1-07 删除主表后目标文档应移除");
            src.collection(mainTbl).insertOne(new Document("id", 7071).append("title", "o1_reinserted"));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "id", 7071);
                return doc != null && "o1_reinserted".equals(doc.getString("title"));
            }, "ENG-11-1-07 主表重插后应正常写入目标");

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    // ==================== 8. ENG-11-1-08 ====================

    @Test
    @DisplayName("ENG-11-1-08 1-N 数组合并自动在目标集合创建 joinKeys.target 与 <targetPath>.<arrayKey> 索引")
    void shouldAutoCreateTargetIndexesForJoinKeyAndArrayKey() throws Exception {
        EngineFeatureHarness h = sharedHarness;
        {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng11108");
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            String mainTbl = pair.table() + "_order";
            String subTbl = pair.table() + "_item";
            String tgtTbl = pair.table() + "_tgt";
            createSourceCollection(h, src, mainTbl);
            createSourceCollection(h, src, subTbl);
            registerTargetCleanup(h, tgt, tgtTbl);

            src.collection(mainTbl).insertOne(new Document("id", 1).append("order_no", "NO-1"));
            src.collection(subTbl).insertOne(new Document("item_id", 101).append("order_no", "NO-1").append("sku", "S1"));

            TableNode mainNode = makeTableNode("l1-order", mainTbl, pair.sourceSpec().id);
            TableNode subNode = makeTableNode("l2-item", subTbl, pair.sourceSpec().id);
            TableNode tgtNode = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTbl, pair.targetSpec().id);

            MergeTableProperties subProp = mergeProp(
                    subNode.getId(), subTbl, pair.sourceSpec().id, mainNode.getId(),
                    MergeTableProperties.MergeType.updateIntoArray, "lines", false,
                    List.of(joinKey("order_no", "order_no")), List.of("sku"));
            MergeTableProperties mainProp = rootProp(mainNode.getId(), mainTbl, pair.sourceSpec().id, List.of(subProp));

            TaskDto task = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng11108-auto-index",
                    List.of(mainNode, subNode), List.of(mainProp), tgtNode);

            Map<String, List<TaskFixture.TableModelSpec>> models = new LinkedHashMap<>();
            models.put(mainNode.getId(), List.of(TaskFixture.TableModelSpec.table(mainTbl, List.of(
                    pkInt("id", 1), strField("order_no", 2)))));
            models.put(subNode.getId(), List.of(TaskFixture.TableModelSpec.table(subTbl, List.of(
                    pkInt("item_id", 1), strField("order_no", 2), strField("sku", 3)))));

            String taskId = startMergeTask(h, pair, task, models);

            ItAwait.awaitUntil(TIMEOUT, POLL, () -> getDocList(tgt.findFirstByField(tgtTbl, "id", 1), "lines").size() == 1,
                    "ENG-11-1-08 全量合并应完成");

            // 校验目标集合索引中存在 order_no 与 lines.sku
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                List<Document> indexes = new ArrayList<>();
                tgt.collection(tgtTbl).listIndexes().into(indexes);
                boolean hasJoinKeyIdx = indexes.stream().anyMatch(idx -> {
                    Document key = idx.get("key", Document.class);
                    return key != null && key.containsKey("order_no");
                });
                boolean hasArrayKeyIdx = indexes.stream().anyMatch(idx -> {
                    Document key = idx.get("key", Document.class);
                    return key != null && key.containsKey("lines.sku");
                });
                return hasJoinKeyIdx && hasArrayKeyIdx;
            }, "ENG-11-1-08 目标集合应自动创建 joinKeys.target (order_no) 与 lines.sku 索引");

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    // ==================== 9. ENG-08-03 ====================

    @Test
    @DisplayName("ENG-08-03 1-1-1 三级嵌套合并（L1->L2 updateWrite->L3 updateWrite & L3 updateIntoArray）CRUD 及 L2 DELETE 级联 $unset/$pull")
    void shouldMergeThreeLevelAndCascadeUnsetPullOnLevel2Delete() throws Exception {
        EngineFeatureHarness h = sharedHarness;
        {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng0803");
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            String l1Tbl = pair.table() + "_l1";
            String l2Tbl = pair.table() + "_l2";
            String l3ObjTbl = pair.table() + "_l3obj";
            String l3ArrTbl = pair.table() + "_l3arr";
            String tgtTbl = pair.table() + "_tgt";
            createSourceCollection(h, src, l1Tbl);
            createSourceCollection(h, src, l2Tbl);
            createSourceCollection(h, src, l3ObjTbl);
            createSourceCollection(h, src, l3ArrTbl);
            registerTargetCleanup(h, tgt, tgtTbl);

            src.collection(l1Tbl).insertOne(new Document("l1_id", 1).append("l1_name", "root_1"));
            src.collection(l2Tbl).insertOne(new Document("l2_id", 10).append("l1_id", 1).append("l2_name", "mid_1"));
            src.collection(l3ObjTbl).insertOne(new Document("l3o_id", 100).append("l2_id", 10).append("l3_val", "leaf_obj_1"));
            src.collection(l3ArrTbl).insertOne(new Document("l3a_id", 200).append("l2_id", 10).append("tag", "leaf_arr_1"));

            TableNode l1Node = makeTableNode("l1-node", l1Tbl, pair.sourceSpec().id);
            TableNode l2Node = makeTableNode("l2-node", l2Tbl, pair.sourceSpec().id);
            TableNode l3ObjNode = makeTableNode("l3-obj-node", l3ObjTbl, pair.sourceSpec().id);
            TableNode l3ArrNode = makeTableNode("l3-arr-node", l3ArrTbl, pair.sourceSpec().id);
            TableNode tgtNode = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTbl, pair.targetSpec().id);

            // 按 TAP-13201 经典三级拓扑：L1 主表 -> L2 平铺 updateWrite（targetPath=""）-> L3 内嵌对象（l3obj）与内嵌数组（l3arr）
            MergeTableProperties l3ObjProp = mergeProp(
                    l3ObjNode.getId(), l3ObjTbl, pair.sourceSpec().id, l2Node.getId(),
                    MergeTableProperties.MergeType.updateWrite, "l3obj", false,
                    List.of(joinKey("l2_id", "l2_id")), null);
            MergeTableProperties l3ArrProp = mergeProp(
                    l3ArrNode.getId(), l3ArrTbl, pair.sourceSpec().id, l2Node.getId(),
                    MergeTableProperties.MergeType.updateIntoArray, "l3arr", false,
                    List.of(joinKey("l2_id", "l2_id")), List.of("l3a_id"));
            MergeTableProperties l2Prop = mergeProp(
                    l2Node.getId(), l2Tbl, pair.sourceSpec().id, l1Node.getId(),
                    MergeTableProperties.MergeType.updateWrite, "", false,
                    List.of(joinKey("l1_id", "l1_id")), null);
            l2Prop.setChildren(List.of(l3ObjProp, l3ArrProp));
            MergeTableProperties l1Prop = rootProp(l1Node.getId(), l1Tbl, pair.sourceSpec().id, List.of(l2Prop));

            TaskDto task = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng0803-3level-cascade",
                    List.of(l1Node, l2Node, l3ObjNode, l3ArrNode), List.of(l1Prop), tgtNode);

            Map<String, List<TaskFixture.TableModelSpec>> models = new LinkedHashMap<>();
            models.put(l1Node.getId(), List.of(TaskFixture.TableModelSpec.table(l1Tbl, List.of(
                    pkInt("l1_id", 1), strField("l1_name", 2)))));
            models.put(l2Node.getId(), List.of(TaskFixture.TableModelSpec.table(l2Tbl, List.of(
                    pkInt("l2_id", 1), intField("l1_id", 2), strField("l2_name", 3)))));
            models.put(l3ObjNode.getId(), List.of(TaskFixture.TableModelSpec.table(l3ObjTbl, List.of(
                    pkInt("l3o_id", 1), intField("l2_id", 2), strField("l3_val", 3)))));
            models.put(l3ArrNode.getId(), List.of(TaskFixture.TableModelSpec.table(l3ArrTbl, List.of(
                    pkInt("l3a_id", 1), intField("l2_id", 2), strField("tag", 3)))));

            String taskId = startMergeTask(h, pair, task, models);

            // 全量：三层完整嵌套到位
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "l1_id", 1);
                if (doc == null) {
                    return false;
                }
                Document l3o = doc.get("l3obj", Document.class);
                List<Document> l3a = getDocList(doc, "l3arr");
                return "mid_1".equals(doc.getString("l2_name"))
                        && l3o != null && "leaf_obj_1".equals(l3o.getString("l3_val"))
                        && l3a.size() == 1 && "leaf_arr_1".equals(l3a.get(0).getString("tag"));
            }, "ENG-08-03 三级全量嵌套合并应到位");

            // 各层 CDC UPDATE
            src.collection(l3ObjTbl).updateOne(Filters.eq("l3o_id", 100), Updates.set("l3_val", "leaf_obj_v2"));
            src.collection(l3ArrTbl).updateOne(Filters.eq("l3a_id", 200), Updates.set("tag", "leaf_arr_v2"));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "l1_id", 1);
                if (doc == null) {
                    return false;
                }
                Document l3o = doc.get("l3obj", Document.class);
                List<Document> l3a = getDocList(doc, "l3arr");
                return l3o != null && "leaf_obj_v2".equals(l3o.getString("l3_val"))
                        && l3a.size() == 1 && "leaf_arr_v2".equals(l3a.get(0).getString("tag"));
            }, "ENG-08-03 三级子表 CDC UPDATE 应穿透更新");

            // L2 DELETE 级联清理（TAP-13251 / TAP-13201）：应级联 $unset L2 与 L3 对象并 $pull L3 数组，L1 保留
            src.collection(l2Tbl).deleteOne(Filters.eq("l2_id", 10));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "l1_id", 1);
                if (doc == null || !"root_1".equals(doc.getString("l1_name"))) {
                    return false;
                }
                boolean noL2Name = doc.get("l2_name") == null;
                boolean noL3Obj = doc.get("l3obj") == null;
                boolean noL3Arr = getDocList(doc, "l3arr").isEmpty();
                return noL2Name && noL3Obj && noL3Arr;
            }, "ENG-08-03 L2 DELETE 应级联清理 L2 与 L3 对象/数组且保留 L1");

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    // ==================== 10. ENG-11-1-10 ====================

    @Test
    @DisplayName("ENG-11-1-10 三级合并（L1->L2 updateIntoArray->L3 updateWrite）验证 isArray=true 传播在全量与 CDC 中正确生效")
    void shouldPropagateIsArrayTrueInThreeLevelArrayToObjectMerge() throws Exception {
        EngineFeatureHarness h = sharedHarness;
        {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng11110");
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            String l1Tbl = pair.table() + "_order";
            String l2Tbl = pair.table() + "_item";
            String l3Tbl = pair.table() + "_detail";
            String tgtTbl = pair.table() + "_tgt";
            createSourceCollection(h, src, l1Tbl);
            createSourceCollection(h, src, l2Tbl);
            createSourceCollection(h, src, l3Tbl);
            registerTargetCleanup(h, tgt, tgtTbl);

            src.collection(l1Tbl).insertOne(new Document("order_id", 1).append("buyer", "carol"));
            src.collection(l2Tbl).insertMany(List.of(
                    new Document("item_id", 101).append("order_id", 1).append("sku", "A"),
                    new Document("item_id", 102).append("order_id", 1).append("sku", "B")
            ));
            src.collection(l3Tbl).insertMany(List.of(
                    new Document("det_id", 1001).append("item_id", 101).append("spec", "spec_A"),
                    new Document("det_id", 1002).append("item_id", 102).append("spec", "spec_B")
            ));

            TableNode l1Node = makeTableNode("l1-order", l1Tbl, pair.sourceSpec().id);
            TableNode l2Node = makeTableNode("l2-item", l2Tbl, pair.sourceSpec().id);
            TableNode l3Node = makeTableNode("l3-detail", l3Tbl, pair.sourceSpec().id);
            TableNode tgtNode = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTbl, pair.targetSpec().id);

            // L2 updateIntoArray: isArray = false; L3 under array: isArray = true, targetPath = "items.detail", arrayPath = "items"
            MergeTableProperties l3Prop = mergeProp(
                    l3Node.getId(), l3Tbl, pair.sourceSpec().id, l2Node.getId(),
                    MergeTableProperties.MergeType.updateWrite, "items.detail", true,
                    List.of(joinKey("item_id", "items.item_id")), null);
            l3Prop.setArrayPath("items");
            MergeTableProperties l2Prop = mergeProp(
                    l2Node.getId(), l2Tbl, pair.sourceSpec().id, l1Node.getId(),
                    MergeTableProperties.MergeType.updateIntoArray, "items", false,
                    List.of(joinKey("order_id", "order_id")), List.of("item_id"));
            l2Prop.setChildren(List.of(l3Prop));
            MergeTableProperties l1Prop = rootProp(l1Node.getId(), l1Tbl, pair.sourceSpec().id, List.of(l2Prop));

            TaskDto task = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng11110-l2-array-l3-obj",
                    List.of(l1Node, l2Node, l3Node), List.of(l1Prop), tgtNode);

            Map<String, List<TaskFixture.TableModelSpec>> models = new LinkedHashMap<>();
            models.put(l1Node.getId(), List.of(TaskFixture.TableModelSpec.table(l1Tbl, List.of(
                    pkInt("order_id", 1), strField("buyer", 2)))));
            models.put(l2Node.getId(), List.of(TaskFixture.TableModelSpec.table(l2Tbl, List.of(
                    pkInt("item_id", 1), intField("order_id", 2), strField("sku", 3)))));
            models.put(l3Node.getId(), List.of(TaskFixture.TableModelSpec.table(l3Tbl, List.of(
                    pkInt("det_id", 1), intField("item_id", 2), strField("spec", 3)))));

            String taskId = startMergeTask(h, pair, task, models);

            // 全量验证：items 数组含 2 元素且每个元素内嵌各自 detail 对象
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                List<Document> items = getDocList(tgt.findFirstByField(tgtTbl, "order_id", 1), "items");
                if (items.size() != 2) {
                    return false;
                }
                boolean hasA = items.stream().anyMatch(it -> Integer.valueOf(101).equals(it.getInteger("item_id"))
                        && it.get("detail") instanceof Document d && "spec_A".equals(d.getString("spec")));
                boolean hasB = items.stream().anyMatch(it -> Integer.valueOf(102).equals(it.getInteger("item_id"))
                        && it.get("detail") instanceof Document d && "spec_B".equals(d.getString("spec")));
                return hasA && hasB;
            }, "ENG-11-1-10 全量阶段 L2 数组各元素应内嵌对应 L3 detail 对象");

            // CDC 更新 L3 detail
            src.collection(l3Tbl).updateOne(Filters.eq("det_id", 1001), Updates.set("spec", "spec_A_v2"));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                List<Document> items = getDocList(tgt.findFirstByField(tgtTbl, "order_id", 1), "items");
                return items.stream().anyMatch(it -> Integer.valueOf(101).equals(it.getInteger("item_id"))
                        && it.get("detail") instanceof Document d && "spec_A_v2".equals(d.getString("spec")));
            }, "ENG-11-1-10 CDC 更新 L3 detail 应精准落入数组元素 item_id=101");

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    // ==================== 11. ENG-11-1-11 (Defect D1 -> TAP-14191) ====================

    @Test
    @DisplayName("ENG-11-1-11 三级合并（L1->L2 updateIntoArray->L3 updateWrite）L2 缓存未命中时 Strict XFAIL 锁定 Defect D1 / TAP-14191")
    void shouldLockDefectD1WhenL2ArrayMissesCacheInThreeLevelMerge() throws Exception {
        EngineFeatureHarness h = sharedHarness;
        {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng11111");
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            String l1Tbl = pair.table() + "_order";
            String l2Tbl = pair.table() + "_item";
            String l3Tbl = pair.table() + "_detail";
            String tgtTbl = pair.table() + "_tgt";
            createSourceCollection(h, src, l1Tbl);
            createSourceCollection(h, src, l2Tbl);
            createSourceCollection(h, src, l3Tbl);
            registerTargetCleanup(h, tgt, tgtTbl);

            // 仅在 L3 预置 shared_group_id=99 的记录（L2 故意留空，制造 L2 updateIntoArray 缓存未命中）
            // 同时放入一组正常完整数据 order_id=1 用于确认流水线已进入 CDC
            src.collection(l1Tbl).insertOne(new Document("order_id", 1).append("shared_group_id", 1).append("buyer", "ready"));
            src.collection(l2Tbl).insertOne(new Document("item_id", 101).append("order_id", 1).append("sku", "S1"));
            src.collection(l3Tbl).insertMany(List.of(
                    new Document("det_id", 1001).append("shared_group_id", 1).append("note", "ok_1"),
                    new Document("det_id", 1099).append("shared_group_id", 99).append("note", "leaked_l3_without_l2")
            ));

            TableNode l1Node = makeTableNode("l1-order", l1Tbl, pair.sourceSpec().id);
            TableNode l2Node = makeTableNode("l2-item", l2Tbl, pair.sourceSpec().id);
            TableNode l3Node = makeTableNode("l3-detail", l3Tbl, pair.sourceSpec().id);
            TableNode tgtNode = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTbl, pair.targetSpec().id);

            // L3 关联键引用 L1 的 shared_group_id（不在 L2 schema 中）：当 L2 缓存未命中时，
            // mergeLookupData(mockDataMap, l1Data) 会将 l1Data.shared_group_id=99 复制到结果中；
            // HazelcastMergeNode.java:L1971 硬编码 lookupDataExists=true 导致 L3 误查缓存并命中 det_id=1099！
            MergeTableProperties l3Prop = mergeProp(
                    l3Node.getId(), l3Tbl, pair.sourceSpec().id, l2Node.getId(),
                    MergeTableProperties.MergeType.updateWrite, "detail", true,
                    List.of(joinKey("shared_group_id", "shared_group_id")), null);
            l3Prop.setArrayPath("items");
            MergeTableProperties l2Prop = mergeProp(
                    l2Node.getId(), l2Tbl, pair.sourceSpec().id, l1Node.getId(),
                    MergeTableProperties.MergeType.updateIntoArray, "items", false,
                    List.of(joinKey("order_id", "order_id")), List.of("item_id"));
            l2Prop.setChildren(List.of(l3Prop));
            MergeTableProperties l1Prop = rootProp(l1Node.getId(), l1Tbl, pair.sourceSpec().id, List.of(l2Prop));

            TaskDto task = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng11111-d1-l2-cache-miss",
                    List.of(l1Node, l2Node, l3Node), List.of(l1Prop), tgtNode);

            Map<String, List<TaskFixture.TableModelSpec>> models = new LinkedHashMap<>();
            models.put(l1Node.getId(), List.of(TaskFixture.TableModelSpec.table(l1Tbl, List.of(
                    pkInt("order_id", 1), intField("shared_group_id", 2), strField("buyer", 3)))));
            models.put(l2Node.getId(), List.of(TaskFixture.TableModelSpec.table(l2Tbl, List.of(
                    pkInt("item_id", 1), intField("order_id", 2), strField("sku", 3)))));
            models.put(l3Node.getId(), List.of(TaskFixture.TableModelSpec.table(l3Tbl, List.of(
                    pkInt("det_id", 1), intField("shared_group_id", 2), strField("note", 3)))));

            String taskId = startMergeTask(h, pair, task, models);

            ItAwait.awaitUntil(TIMEOUT, POLL, () -> tgt.findFirstByField(tgtTbl, "order_id", 1) != null,
                    "ENG-11-1-11 基准记录 order_id=1 应完成同步");

            // CDC 插入 L1 order_id=99, shared_group_id=99（L2 缓存缺失，但 L3 缓存有 shared_group_id=99）
            src.collection(l1Tbl).insertOne(new Document("order_id", 99).append("shared_group_id", 99).append("buyer", "no_l2_buyer"));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> tgt.findFirstByField(tgtTbl, "order_id", 99) != null,
                    "ENG-11-1-11 order_id=99 主表文档应落目标");

            // 严格预期：L2 不存在时，目标文档不应被 L3 缓存误查结果污染（detail 不应出现 leaked_l3_without_l2）
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14191",
                    "Defect D1: HazelcastMergeNode#recursiveLookup L1971 在 updateIntoArray 缓存未命中时硬编码 lookupDataExists=true 导致 L3 误查缓存",
                    "D1-L3-LEAKED-ON-L2-MISS",
                    () -> {
                        Document doc99 = tgt.findFirstByField(tgtTbl, "order_id", 99);
                        assertNotNull(doc99);
                        String json = doc99.toJson();
                        if (json.contains("leaked_l3_without_l2")) {
                            throw new AssertionError("D1-L3-LEAKED-ON-L2-MISS: L2 缓存未命中但目标文档被 L3 实时缓存结果污染: " + json);
                        }
                    });

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    // ==================== 12. ENG-11-1-12 ====================

    @Test
    @DisplayName("ENG-11-1-12 三级合并 L1 主表删除级联移除整条目标文档，无孤儿嵌套对象或数组残留")
    void shouldCascadeFullTargetDocumentRemovalOnLevel1MasterDelete() throws Exception {
        EngineFeatureHarness h = sharedHarness;
        {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng11112");
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            String l1Tbl = pair.table() + "_l1";
            String l2Tbl = pair.table() + "_l2";
            String l3Tbl = pair.table() + "_l3";
            String tgtTbl = pair.table() + "_tgt";
            createSourceCollection(h, src, l1Tbl);
            createSourceCollection(h, src, l2Tbl);
            createSourceCollection(h, src, l3Tbl);
            registerTargetCleanup(h, tgt, tgtTbl);

            src.collection(l1Tbl).insertMany(List.of(
                    new Document("l1_id", 1).append("name", "delete_me"),
                    new Document("l1_id", 2).append("name", "keep_me")
            ));
            src.collection(l2Tbl).insertMany(List.of(
                    new Document("l2_id", 10).append("l1_id", 1).append("mid", "m1"),
                    new Document("l2_id", 20).append("l1_id", 2).append("mid", "m2")
            ));
            src.collection(l3Tbl).insertMany(List.of(
                    new Document("l3_id", 100).append("l2_id", 10).append("leaf", "f1"),
                    new Document("l3_id", 200).append("l2_id", 20).append("leaf", "f2")
            ));

            TableNode l1Node = makeTableNode("l1-node", l1Tbl, pair.sourceSpec().id);
            TableNode l2Node = makeTableNode("l2-node", l2Tbl, pair.sourceSpec().id);
            TableNode l3Node = makeTableNode("l3-node", l3Tbl, pair.sourceSpec().id);
            TableNode tgtNode = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTbl, pair.targetSpec().id);

            MergeTableProperties l3Prop = mergeProp(
                    l3Node.getId(), l3Tbl, pair.sourceSpec().id, l2Node.getId(),
                    MergeTableProperties.MergeType.updateIntoArray, "l2.l3list", false,
                    List.of(joinKey("l2_id", "l2.l2_id")), List.of("l3_id"));
            MergeTableProperties l2Prop = mergeProp(
                    l2Node.getId(), l2Tbl, pair.sourceSpec().id, l1Node.getId(),
                    MergeTableProperties.MergeType.updateWrite, "l2", false,
                    List.of(joinKey("l1_id", "l1_id")), null);
            l2Prop.setChildren(List.of(l3Prop));
            MergeTableProperties l1Prop = rootProp(l1Node.getId(), l1Tbl, pair.sourceSpec().id, List.of(l2Prop));

            TaskDto task = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng11112-l1-delete-cascade",
                    List.of(l1Node, l2Node, l3Node), List.of(l1Prop), tgtNode);

            Map<String, List<TaskFixture.TableModelSpec>> models = new LinkedHashMap<>();
            models.put(l1Node.getId(), List.of(TaskFixture.TableModelSpec.table(l1Tbl, List.of(
                    pkInt("l1_id", 1), strField("name", 2)))));
            models.put(l2Node.getId(), List.of(TaskFixture.TableModelSpec.table(l2Tbl, List.of(
                    pkInt("l2_id", 1), intField("l1_id", 2), strField("mid", 3)))));
            models.put(l3Node.getId(), List.of(TaskFixture.TableModelSpec.table(l3Tbl, List.of(
                    pkInt("l3_id", 1), intField("l2_id", 2), strField("leaf", 3)))));

            String taskId = startMergeTask(h, pair, task, models);

            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document d1 = tgt.findFirstByField(tgtTbl, "l1_id", 1);
                Document d2 = tgt.findFirstByField(tgtTbl, "l1_id", 2);
                return d1 != null && d2 != null
                        && d1.get("l2") instanceof Document l2a && !getDocList(l2a, "l3list").isEmpty()
                        && d2.get("l2") instanceof Document l2b && !getDocList(l2b, "l3list").isEmpty();
            }, "ENG-11-1-12 两条三级嵌套文档均应完成全量合并");

            // 删除 L1 主表 l1_id=1
            src.collection(l1Tbl).deleteOne(Filters.eq("l1_id", 1));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> tgt.findFirstByField(tgtTbl, "l1_id", 1) == null && tgt.count(tgtTbl) == 1L,
                    "ENG-11-1-12 删除 L1 主表后整条目标文档应彻底移除，无孤儿残留");

            // 哨兵记录 l1_id=2 完整存活
            Document sentinel = tgt.findFirstByField(tgtTbl, "l1_id", 2);
            assertNotNull(sentinel);
            assertEquals("keep_me", sentinel.getString("name"));
            assertEquals(1, getDocList(sentinel.get("l2", Document.class), "l3list").size());
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    // ==================== 13. ENG-08-07 ====================

    @Test
    @DisplayName("ENG-08-07 子表 ignoreUpdateEvent=true 仅丢弃子表 CDC UPDATE，仍应用子表 INSERT/DELETE 与主表 UPDATE")
    void shouldDropSubtableCdcUpdatesWhenIgnoreUpdateEventEnabled() throws Exception {
        EngineFeatureHarness h = sharedHarness;
        {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng0807");
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            String mainTbl = pair.table() + "_main";
            String subTbl = pair.table() + "_sub";
            String tgtTbl = pair.table() + "_tgt";
            createSourceCollection(h, src, mainTbl);
            createSourceCollection(h, src, subTbl);
            registerTargetCleanup(h, tgt, tgtTbl);

            src.collection(mainTbl).insertOne(new Document("id", 1).append("title", "m_init"));
            src.collection(subTbl).insertOne(new Document("sub_id", 10).append("main_id", 1).append("remark", "sub_init"));

            TableNode mainNode = makeTableNode("l1-main", mainTbl, pair.sourceSpec().id);
            TableNode subNode = makeTableNode("l2-sub", subTbl, pair.sourceSpec().id);
            TableNode tgtNode = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTbl, pair.targetSpec().id);

            MergeTableProperties subProp = mergeProp(
                    subNode.getId(), subTbl, pair.sourceSpec().id, mainNode.getId(),
                    MergeTableProperties.MergeType.updateWrite, "", false,
                    List.of(joinKey("main_id", "id")), null);
            subProp.setIgnoreUpdateEvent(true);
            MergeTableProperties mainProp = rootProp(mainNode.getId(), mainTbl, pair.sourceSpec().id, List.of(subProp));

            TaskDto task = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng0807-ignore-sub-update",
                    List.of(mainNode, subNode), List.of(mainProp), tgtNode);

            Map<String, List<TaskFixture.TableModelSpec>> models = new LinkedHashMap<>();
            models.put(mainNode.getId(), List.of(TaskFixture.TableModelSpec.table(mainTbl, List.of(
                    pkInt("id", 1), strField("title", 2)))));
            models.put(subNode.getId(), List.of(TaskFixture.TableModelSpec.table(subTbl, List.of(
                    pkInt("sub_id", 1), intField("main_id", 2), strField("remark", 3)))));

            String taskId = startMergeTask(h, pair, task, models);

            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "id", 1);
                return doc != null && "m_init".equals(doc.getString("title"))
                        && "sub_init".equals(doc.getString("remark"));
            }, "ENG-08-07 全量合并应到位");

            // 1. 子表 CDC UPDATE 应被丢弃（不进缓存也不进目标），主表 CDC UPDATE 正常生效
            src.collection(subTbl).updateOne(Filters.eq("sub_id", 10), Updates.set("remark", "SHOULD_BE_IGNORED"));
            src.collection(mainTbl).updateOne(Filters.eq("id", 1), Updates.set("title", "m_updated"));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "id", 1);
                return doc != null && "m_updated".equals(doc.getString("title"));
            }, "ENG-08-07 主表 CDC UPDATE 应正常生效");

            ItAssertions.assertRemainsTrue(STABLE_WINDOW, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "id", 1);
                return doc != null && "sub_init".equals(doc.getString("remark"));
            }, "ENG-08-07 子表 CDC UPDATE 应持续保持被忽略（remark 维持 sub_init）");

            // 2. 子表 CDC INSERT 正常生效
            src.collection(mainTbl).insertOne(new Document("id", 2).append("title", "m2"));
            src.collection(subTbl).insertOne(new Document("sub_id", 20).append("main_id", 2).append("remark", "sub2_inserted"));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "id", 2);
                return doc != null && "sub2_inserted".equals(doc.getString("remark"));
            }, "ENG-08-07 子表 CDC INSERT 应正常生效");

            // 3. 子表 CDC DELETE 正常生效
            src.collection(subTbl).deleteOne(Filters.eq("sub_id", 10));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "id", 1);
                return doc != null && "m_updated".equals(doc.getString("title"))
                        && doc.get("remark") == null && doc.get("sub_id") == null;
            }, "ENG-08-07 子表 CDC DELETE 应正常清空子表字段");

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    // ==================== 14. ENG-11-1-14 ====================

    @Test
    @DisplayName("ENG-11-1-14 三级合并选择性开启 L3 ignoreUpdateEvent=true（L2 为 false）验证仅隔离抑制 L3 更新")
    void shouldSelectivelySuppressOnlyLevel3CdcUpdates() throws Exception {
        EngineFeatureHarness h = sharedHarness;
        {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng11114");
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            String l1Tbl = pair.table() + "_l1";
            String l2Tbl = pair.table() + "_l2";
            String l3Tbl = pair.table() + "_l3";
            String tgtTbl = pair.table() + "_tgt";
            createSourceCollection(h, src, l1Tbl);
            createSourceCollection(h, src, l2Tbl);
            createSourceCollection(h, src, l3Tbl);
            registerTargetCleanup(h, tgt, tgtTbl);

            src.collection(l1Tbl).insertOne(new Document("l1_id", 1).append("l1_val", "r1"));
            src.collection(l2Tbl).insertOne(new Document("l2_id", 10).append("l1_id", 1).append("l2_val", "m_init"));
            src.collection(l3Tbl).insertOne(new Document("l3_id", 100).append("l2_id", 10).append("l3_val", "leaf_init"));

            TableNode l1Node = makeTableNode("l1-node", l1Tbl, pair.sourceSpec().id);
            TableNode l2Node = makeTableNode("l2-node", l2Tbl, pair.sourceSpec().id);
            TableNode l3Node = makeTableNode("l3-node", l3Tbl, pair.sourceSpec().id);
            TableNode tgtNode = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTbl, pair.targetSpec().id);

            MergeTableProperties l3Prop = mergeProp(
                    l3Node.getId(), l3Tbl, pair.sourceSpec().id, l2Node.getId(),
                    MergeTableProperties.MergeType.updateWrite, "l2.l3", false,
                    List.of(joinKey("l2_id", "l2.l2_id")), null);
            l3Prop.setIgnoreUpdateEvent(true);

            MergeTableProperties l2Prop = mergeProp(
                    l2Node.getId(), l2Tbl, pair.sourceSpec().id, l1Node.getId(),
                    MergeTableProperties.MergeType.updateWrite, "l2", false,
                    List.of(joinKey("l1_id", "l1_id")), null);
            l2Prop.setIgnoreUpdateEvent(false);
            l2Prop.setChildren(List.of(l3Prop));

            MergeTableProperties l1Prop = rootProp(l1Node.getId(), l1Tbl, pair.sourceSpec().id, List.of(l2Prop));

            TaskDto task = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng11114-selective-l3-ignore",
                    List.of(l1Node, l2Node, l3Node), List.of(l1Prop), tgtNode);

            Map<String, List<TaskFixture.TableModelSpec>> models = new LinkedHashMap<>();
            models.put(l1Node.getId(), List.of(TaskFixture.TableModelSpec.table(l1Tbl, List.of(
                    pkInt("l1_id", 1), strField("l1_val", 2)))));
            models.put(l2Node.getId(), List.of(TaskFixture.TableModelSpec.table(l2Tbl, List.of(
                    pkInt("l2_id", 1), intField("l1_id", 2), strField("l2_val", 3)))));
            models.put(l3Node.getId(), List.of(TaskFixture.TableModelSpec.table(l3Tbl, List.of(
                    pkInt("l3_id", 1), intField("l2_id", 2), strField("l3_val", 3)))));

            String taskId = startMergeTask(h, pair, task, models);

            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "l1_id", 1);
                return doc != null && doc.get("l2") instanceof Document l2
                        && "m_init".equals(l2.getString("l2_val"))
                        && l2.get("l3") instanceof Document l3
                        && "leaf_init".equals(l3.getString("l3_val"));
            }, "ENG-11-1-14 三级全量合并应到位");

            // 同时更新 L3（应忽略）与 L2（应生效）
            src.collection(l3Tbl).updateOne(Filters.eq("l3_id", 100), Updates.set("l3_val", "L3_MUST_BE_DROPPED"));
            src.collection(l2Tbl).updateOne(Filters.eq("l2_id", 10), Updates.set("l2_val", "m_updated"));

            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "l1_id", 1);
                return doc != null && doc.get("l2") instanceof Document l2
                        && "m_updated".equals(l2.getString("l2_val"));
            }, "ENG-11-1-14 L2 CDC UPDATE 应正常生效");

            ItAssertions.assertRemainsTrue(STABLE_WINDOW, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "l1_id", 1);
                return doc != null && doc.get("l2") instanceof Document l2
                        && l2.get("l3") instanceof Document l3
                        && "leaf_init".equals(l3.getString("l3_val"));
            }, "ENG-11-1-14 L3 CDC UPDATE 应被精准抑制（l3_val 维持 leaf_init）");

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    // ==================== 15. ENG-08-08 ====================

    @Test
    @DisplayName("ENG-08-08 扁平化子表保留源 _id 时 CDC $unset 业务字段绝不误改目标 MongoDB _id（TAP-9297）")
    void shouldNotMutateTargetIdOnFlattenedSubtableUnsetWithSourceId() throws Exception {
        EngineFeatureHarness h = sharedHarness;
        {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng0808");
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            String mainTbl = pair.table() + "_main";
            String subTbl = pair.table() + "_sub";
            String tgtTbl = pair.table() + "_tgt";
            createSourceCollection(h, src, mainTbl);
            createSourceCollection(h, src, subTbl);
            registerTargetCleanup(h, tgt, tgtTbl);

            // 主表与子表拥有不同源 _id
            src.collection(mainTbl).insertOne(new Document("_id", "main_oid_1").append("biz_id", 1).append("owner", "dave"));
            src.collection(subTbl).insertOne(new Document("_id", "sub_oid_1").append("biz_id", 1).append("optional_note", "hello"));

            TableNode mainNode = makeTableNode("l1-main", mainTbl, pair.sourceSpec().id);
            TableNode subNode = makeTableNode("l2-sub", subTbl, pair.sourceSpec().id);
            TableNode tgtNode = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTbl, pair.targetSpec().id);

            // 扁平化（targetPath=""）且保留源 _id
            MergeTableProperties subProp = mergeProp(
                    subNode.getId(), subTbl, pair.sourceSpec().id, mainNode.getId(),
                    MergeTableProperties.MergeType.updateWrite, "", false,
                    List.of(joinKey("biz_id", "biz_id")), null);
            MergeTableProperties mainProp = rootProp(mainNode.getId(), mainTbl, pair.sourceSpec().id, List.of(subProp));

            TaskDto task = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng0808-flattened-unset-id",
                    List.of(mainNode, subNode), List.of(mainProp), tgtNode);

            Map<String, List<TaskFixture.TableModelSpec>> models = new LinkedHashMap<>();
            models.put(mainNode.getId(), List.of(TaskFixture.TableModelSpec.table(mainTbl, List.of(
                    pkStr("_id", 1), intField("biz_id", 2), strField("owner", 3)))));
            models.put(subNode.getId(), List.of(TaskFixture.TableModelSpec.table(subTbl, List.of(
                    pkStr("_id", 1), intField("biz_id", 2), strField("optional_note", 3)))));

            String taskId = startMergeTask(h, pair, task, models);

            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "biz_id", 1);
                return doc != null && "dave".equals(doc.getString("owner"))
                        && "hello".equals(doc.getString("optional_note"));
            }, "ENG-08-08 全量扁平化合并应写入 optional_note");

            Document beforeUnset = tgt.findFirstByField(tgtTbl, "biz_id", 1);
            assertNotNull(beforeUnset);
            Object originalTargetId = beforeUnset.get("_id");
            assertNotNull(originalTargetId);

            // 子表执行 CDC $unset 业务字段 optional_note
            src.collection(subTbl).updateOne(Filters.eq("_id", "sub_oid_1"), Updates.unset("optional_note"));
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "biz_id", 1);
                return doc != null && !doc.containsKey("optional_note");
            }, "ENG-08-08 子表 $unset 应仅移除目标业务字段 optional_note");

            Document afterUnset = tgt.findFirstByField(tgtTbl, "biz_id", 1);
            assertNotNull(afterUnset);
            assertEquals(originalTargetId, afterUnset.get("_id"), "目标文档 _id 必须保持原值不变");
            assertEquals("dave", afterUnset.getString("owner"));
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty(), "子表 $unset 不应触发目标 _id 不可变错误");
            h.stopCleanly(taskId);
        }
    }

    // ==================== 16. ENG-11-1-16 ====================

    @Test
    @DisplayName("ENG-11-1-16 配置守卫：孤儿属性剪枝（TAP-11889）、缺失 arrayKeys/PK 拦截与 targetPath 点深度校验")
    void shouldEnforceConfigGuardsForOrphanPruningMissingKeysAndTargetPathDepth() throws Exception {
        // Part A: MergeTableNode.validate() 点深度校验（MergeTableNode.java:L202-L230）
        MergeTableNode validDepthNode = new MergeTableNode();
        MergeTableProperties p1 = new MergeTableProperties();
        p1.setTargetPath("a.b");
        validDepthNode.setMergeProperties(List.of(p1));
        assertTrue(validDepthNode.validate(), "targetPath='a.b' (1 个点) 应通过校验");

        MergeTableNode invalidDepthNode = new MergeTableNode();
        MergeTableProperties p2 = new MergeTableProperties();
        p2.setTargetPath("a.b.c");
        invalidDepthNode.setMergeProperties(List.of(p2));
        assertFalse(invalidDepthNode.validate(), "targetPath='a.b.c' (>=2 个点) 必须被 validate() 拒绝");

        EngineFeatureHarness h = sharedHarness;
        {
            // Part B: 孤儿属性剪枝（TAP-11889，HazelcastMergeNode.java:L236-L257）
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng11116_orphan");
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();

            String mainTbl = pair.table() + "_main";
            String subTbl = pair.table() + "_sub";
            String tgtTbl = pair.table() + "_tgt";
            createSourceCollection(h, src, mainTbl);
            createSourceCollection(h, src, subTbl);
            registerTargetCleanup(h, tgt, tgtTbl);

            src.collection(mainTbl).insertOne(new Document("id", 1).append("name", "alive"));
            src.collection(subTbl).insertOne(new Document("sid", 10).append("mid", 1).append("tag", "kept"));

            TableNode mainNode = makeTableNode("l1-main", mainTbl, pair.sourceSpec().id);
            TableNode subNode = makeTableNode("l2-sub", subTbl, pair.sourceSpec().id);
            TableNode tgtNode = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTbl, pair.targetSpec().id);

            MergeTableProperties validSub = mergeProp(
                    subNode.getId(), subTbl, pair.sourceSpec().id, mainNode.getId(),
                    MergeTableProperties.MergeType.updateWrite, "sub", false,
                    List.of(joinKey("mid", "id")), null);
            // 故意混入指向已删除 DAG 节点的孤儿 MergeTableProperties
            MergeTableProperties orphanSub = mergeProp(
                    "deleted-orphan-node-id", "ghost_table", pair.sourceSpec().id, mainNode.getId(),
                    MergeTableProperties.MergeType.updateWrite, "ghost", false,
                    List.of(joinKey("mid", "id")), null);
            MergeTableProperties mainProp = rootProp(mainNode.getId(), mainTbl, pair.sourceSpec().id, List.of(validSub, orphanSub));

            TaskDto orphanTask = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng11116-orphan-prune",
                    List.of(mainNode, subNode), List.of(mainProp), tgtNode);

            Map<String, List<TaskFixture.TableModelSpec>> models = new LinkedHashMap<>();
            models.put(mainNode.getId(), List.of(TaskFixture.TableModelSpec.table(mainTbl, List.of(
                    pkInt("id", 1), strField("name", 2)))));
            models.put(subNode.getId(), List.of(TaskFixture.TableModelSpec.table(subTbl, List.of(
                    pkInt("sid", 1), intField("mid", 2), strField("tag", 3)))));

            String orphanTaskId = startMergeTask(h, pair, orphanTask, models);
            ItAwait.awaitUntil(TIMEOUT, POLL, () -> {
                Document doc = tgt.findFirstByField(tgtTbl, "id", 1);
                return doc != null && "alive".equals(doc.getString("name"))
                        && doc.get("sub") instanceof Document s && "kept".equals(s.getString("tag"));
            }, "ENG-11-1-16 孤儿合并配置剪枝后剩余有效节点应正常合并");
            assertTrue(h.tm().getErrorEvents(orphanTaskId).isEmpty());
            h.stopCleanly(orphanTaskId);

            // Part C: updateIntoArray 缺少 arrayKeys 必须报 TAP_MERGE_TABLE_NO_ARRAY_KEY 进入 error
            String errMainTbl = pair.table() + "_err_main";
            String errSubTbl = pair.table() + "_err_sub";
            String errTgtTbl = pair.table() + "_err_tgt";
            createSourceCollection(h, src, errMainTbl);
            createSourceCollection(h, src, errSubTbl);
            registerTargetCleanup(h, tgt, errTgtTbl);

            TableNode errMain = makeTableNode("err-l1", errMainTbl, pair.sourceSpec().id);
            TableNode errSub = makeTableNode("err-l2", errSubTbl, pair.sourceSpec().id);
            TableNode errTgt = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, errTgtTbl, pair.targetSpec().id);

            MergeTableProperties noArrayKeyProp = mergeProp(
                    errSub.getId(), errSubTbl, pair.sourceSpec().id, errMain.getId(),
                    MergeTableProperties.MergeType.updateIntoArray, "items", false,
                    List.of(joinKey("mid", "id")), Collections.emptyList());
            MergeTableProperties errMainProp = rootProp(errMain.getId(), errMainTbl, pair.sourceSpec().id, List.of(noArrayKeyProp));

            TaskDto noArrayKeyTask = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng11116-no-array-keys",
                    List.of(errMain, errSub), List.of(errMainProp), errTgt);

            Map<String, List<TaskFixture.TableModelSpec>> errModels = new LinkedHashMap<>();
            errModels.put(errMain.getId(), List.of(TaskFixture.TableModelSpec.table(errMainTbl, List.of(
                    pkInt("id", 1), strField("name", 2)))));
            errModels.put(errSub.getId(), List.of(TaskFixture.TableModelSpec.table(errSubTbl, List.of(
                    pkInt("sid", 1), intField("mid", 2)))));

            TaskFixture.prepareCustom(h.runtime(), noArrayKeyTask, List.of(pair.sourceSpec(), pair.targetSpec()), errModels);
            String noArrayKeyTaskId = h.runtime().submitTask(noArrayKeyTask);
            h.runtime().awaitTaskStatus(noArrayKeyTaskId, 60, TaskDto.STATUS_ERROR, "runError");
            assertFalse(h.tm().getErrorEvents(noArrayKeyTaskId).isEmpty(), "缺少 arrayKeys 应上报错误事件");

            // Part D: 无主键且无 arrayKeys 必须报 TAP_MERGE_TABLE_NO_PRIMARY_KEY 进入 error
            TableNode noPkMain = makeTableNode("nopk-l1", errMainTbl, pair.sourceSpec().id);
            TableNode noPkSub = makeTableNode("nopk-l2", errSubTbl, pair.sourceSpec().id);
            TableNode noPkTgt = makeTableNode(TaskDtoBuilder.TARGET_NODE_ID, errTgtTbl, pair.targetSpec().id);

            MergeTableProperties noPkSubProp = mergeProp(
                    noPkSub.getId(), errSubTbl, pair.sourceSpec().id, noPkMain.getId(),
                    MergeTableProperties.MergeType.updateWrite, "sub", false,
                    List.of(joinKey("mid", "id")), null);
            MergeTableProperties noPkMainProp = rootProp(noPkMain.getId(), errMainTbl, pair.sourceSpec().id, List.of(noPkSubProp));

            TaskDto noPkTask = TaskDtoBuilder.buildMergeTreeTask(
                    h.newObjectIdHex(), "it-eng11116-no-pk",
                    List.of(noPkMain, noPkSub), List.of(noPkMainProp), noPkTgt);

            Map<String, List<TaskFixture.TableModelSpec>> noPkModels = new LinkedHashMap<>();
            noPkModels.put(noPkMain.getId(), List.of(TaskFixture.TableModelSpec.table(errMainTbl, List.of(
                    pkInt("id", 1), strField("name", 2)))));
            // 子表无任何主键字段
            noPkModels.put(noPkSub.getId(), List.of(TaskFixture.TableModelSpec.table(errSubTbl, List.of(
                    intField("sid", 1), intField("mid", 2)))));

            TaskFixture.prepareCustom(h.runtime(), noPkTask, List.of(pair.sourceSpec(), pair.targetSpec()), noPkModels);
            String noPkTaskId = h.runtime().submitTask(noPkTask);
            h.runtime().awaitTaskStatus(noPkTaskId, 60, TaskDto.STATUS_ERROR, "runError");
            assertFalse(h.tm().getErrorEvents(noPkTaskId).isEmpty(), "无主键且无 arrayKeys 应上报错误事件");
        }
    }

    // ==================== 公共辅助方法 ====================

    private static String startMergeTask(
            EngineFeatureHarness h,
            EngineFeatureHarness.DbPair pair,
            TaskDto task,
            Map<String, List<TaskFixture.TableModelSpec>> sourceNodeModels) {
        // 开启 MongoDB 6 preImage，使 Change Stream DELETE 事件携带完整 before 镜像，供 HazelcastMergeNode 删除级联与缓存清理使用
        pair.sourceSpec().config.put("preImage", true);
        Node<?> tgtRaw = TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        if (tgtRaw instanceof TableNode tgtNode
                && (tgtNode.getUpdateConditionFields() == null || tgtNode.getUpdateConditionFields().isEmpty())) {
            List<String> pkFields = resolveRootPrimaryKeys(task, sourceNodeModels);
            if (!pkFields.isEmpty()) {
                tgtNode.setUpdateConditionFields(pkFields);
            }
        }
        TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()), sourceNodeModels);
        String taskId = h.runtime().submitTask(task);
        h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
        h.runtime().awaitSyncStage(taskId, "CDC", 120);
        return taskId;
    }

    private static List<String> resolveRootPrimaryKeys(
            TaskDto task, Map<String, List<TaskFixture.TableModelSpec>> sourceNodeModels) {
        Node<?> mergeRaw = TaskDtoBuilder.findNode(task, "merge-processor-node");
        if (mergeRaw instanceof MergeTableNode mergeNode && mergeNode.getMergeProperties() != null) {
            for (MergeTableProperties root : mergeNode.getMergeProperties()) {
                List<TaskFixture.TableModelSpec> specs = sourceNodeModels.get(root.getId());
                if (specs != null && !specs.isEmpty()) {
                    List<String> pks = new ArrayList<>();
                    for (Field f : specs.get(0).fields) {
                        if (Boolean.TRUE.equals(f.getPrimaryKey())) {
                            pks.add(f.getFieldName());
                        }
                    }
                    if (!pks.isEmpty()) {
                        return pks;
                    }
                }
            }
        }
        return Collections.emptyList();
    }

    private static void createSourceCollection(
            EngineFeatureHarness h, DirectDbVerifiers.DirectMongoVerifier src, String collection) {
        src.database().createCollection(collection);
        src.database().runCommand(new Document("collMod", collection)
                .append("changeStreamPreAndPostImages", new Document("enabled", true)));
        h.onClose(() -> src.dropCollection(collection));
    }

    private static void registerTargetCleanup(
            EngineFeatureHarness h, DirectDbVerifiers.DirectMongoVerifier tgt, String collection) {
        h.onClose(() -> tgt.dropCollection(collection));
    }

    private static TableNode makeTableNode(String id, String tableName, String connId) {
        TableNode node = new TableNode();
        node.setId(id);
        node.setName(tableName);
        node.setConnectionId(connId);
        node.setTableName(tableName);
        return node;
    }

    private static MergeTableProperties rootProp(
            String id, String tableName, String connId, List<MergeTableProperties> children) {
        MergeTableProperties p = new MergeTableProperties();
        p.setId(id);
        p.setTableName(tableName);
        p.setConnectionId(connId);
        p.setMergeType(MergeTableProperties.MergeType.updateOrInsert);
        p.setArray(false);
        p.setChildren(children);
        return p;
    }

    private static MergeTableProperties mergeProp(
            String id,
            String tableName,
            String connId,
            String parentId,
            MergeTableProperties.MergeType mergeType,
            String targetPath,
            boolean isArray,
            List<Map<String, String>> joinKeys,
            List<String> arrayKeys) {
        MergeTableProperties p = new MergeTableProperties();
        p.setId(id);
        p.setTableName(tableName);
        p.setConnectionId(connId);
        p.setParentId(parentId);
        p.setMergeType(mergeType);
        p.setTargetPath(targetPath);
        p.setArray(isArray);
        p.setJoinKeys(joinKeys);
        if (arrayKeys != null) {
            p.setArrayKeys(arrayKeys);
        }
        return p;
    }

    private static Map<String, String> joinKey(String source, String target) {
        Map<String, String> m = new LinkedHashMap<>();
        m.put("source", source);
        m.put("target", target);
        return m;
    }

    private static void setMergeMode(TaskDto task, String mergeMode) {
        Node<?> node = TaskDtoBuilder.findNode(task, "merge-processor-node");
        assertTrue(node instanceof MergeTableNode, "未找到 merge-processor-node");
        ((MergeTableNode) node).setMergeMode(mergeMode);
    }

    @SuppressWarnings("unchecked")
    private static List<Document> getDocList(Document doc, String field) {
        if (doc == null) {
            return Collections.emptyList();
        }
        Object val = doc.get(field);
        if (!(val instanceof List<?> rawList)) {
            return Collections.emptyList();
        }
        List<Document> result = new ArrayList<>();
        for (Object item : rawList) {
            if (item instanceof Document d) {
                result.add(d);
            } else if (item instanceof Map<?, ?> m) {
                result.add(new Document((Map<String, Object>) m));
            }
        }
        return result;
    }

    private static void evictFromAllHazelcastMaps(String key) {
        for (com.hazelcast.core.HazelcastInstance hz : com.hazelcast.core.Hazelcast.getAllHazelcastInstances()) {
            for (com.hazelcast.core.DistributedObject obj : hz.getDistributedObjects()) {
                if (obj instanceof com.hazelcast.map.IMap<?, ?> rawMap) {
                    @SuppressWarnings("unchecked")
                    com.hazelcast.map.IMap<Object, Object> map = (com.hazelcast.map.IMap<Object, Object>) rawMap;
                    if (map.containsKey(key)) {
                        map.evict(key);
                    }
                }
            }
        }
    }

    /**
     * 在 MongoDB 外存数据库中查找包含指定编码 key 的合并缓存文档（MongoDBIMap 存储结构为
     * {@code { key: <encodedKey>, value: { _ts: <epochSec>, ... } }}）。
     */
    private static Document findExternalCacheDocByKey(
            DirectDbVerifiers.DirectMongoVerifier extStorage, String taskId, String encodedKey) {
        for (String collName : extStorage.database().listCollectionNames()) {
            if (!collName.startsWith("ExternalStorage_") || collName.contains("PdkStateMap")) {
                continue;
            }
            Document doc = extStorage.findFirstByField(collName, "key", encodedKey);
            if (doc != null && doc.get("value") instanceof Document val && val.containsKey("_ts")) {
                return doc;
            }
        }
        return null;
    }

    private static Field pkInt(String name, int pos) {
        Field f = TaskFixture.field(name, "INT32", INT32_TAP_TYPE, true, pos);
        f.setPrimaryKeyPosition(pos);
        return f;
    }

    private static Field pkStr(String name, int pos) {
        Field f = TaskFixture.field(name, "STRING", STRING_TAP_TYPE, true, pos);
        f.setPrimaryKeyPosition(pos);
        return f;
    }

    private static Field intField(String name, int pos) {
        return TaskFixture.field(name, "INT32", INT32_TAP_TYPE, false, pos);
    }

    private static Field doubleField(String name, int pos) {
        return TaskFixture.field(name, "DOUBLE", DOUBLE_TAP_TYPE, false, pos);
    }

    private static Field strField(String name, int pos) {
        return TaskFixture.field(name, "STRING", STRING_TAP_TYPE, false, pos);
    }
}
