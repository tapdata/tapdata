package io.tapdata.engine.it.merge;

import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import com.tapdata.tm.commons.dag.DmlPolicy;
import com.tapdata.tm.commons.dag.DmlPolicyEnum;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.DirectDbVerifiers;
import io.tapdata.engine.it.EngineFeatureHarness;
import io.tapdata.engine.it.TaskDtoBuilder;
import io.tapdata.engine.it.TaskFixture;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.exception.TapPdkViolateUniqueEx;
import io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastMergeNode;
import io.tapdata.flow.engine.V2.policy.PDkNodeInsertRecordPolicyService;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.Capability;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.ConnectorCapabilities;
import io.tapdata.pdk.apis.entity.merge.MergeInfo;
import io.tapdata.pdk.apis.entity.merge.MergeLookupResult;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineMongoL1;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-11.2 MongoDB 载体关联键变更、缓存防泄漏、反查防写放大与数组写入策略集成测试（8 条原子用例）：
 * <ol>
 *   <li>{@code ENG-11-2-01}（种子 {@code ENG-08-04}）：1-1 单文档子表动态改关联键，旧关联清理、新关联挂载无残留；</li>
 *   <li>{@code ENG-11-2-02}（种子 {@code ENG-08-04}）：1-N 数组子表动态改关联键，旧主表数组 $pull、新主表数组精准挂载；</li>
 *   <li>{@code ENG-11-2-03}（种子 {@code ENG-08-04}）：主表动态改关联键，旧子表数据清理并反查挂载新关联子表；</li>
 *   <li>{@code ENG-11-2-05}（锁定 {@code TAP-14188} / {@code NEW-DEFECT-2}）：MongoDB 外存子表 DELETE 清空 joinKey 桶时
 *       {@code HazelcastMergeNode.deleteCache}（L1584-L1598）未排除 {@code _ts} 导致残留 {@code {_ts}} 空壳文档；</li>
 *   <li>{@code ENG-11-2-06}（种子 {@code ENG-08-05}）：主表新插 1 条反查子表缓存，仅更新该 1 条目标文档防全表写放大；</li>
 *   <li>{@code ENG-11-2-07}（锁定 {@code TAP-14189} / {@code NEW-DEFECT-1}）：3 级合并 2 级 {@code updateIntoArray} 缺失时
 *       {@code recursiveLookup}（L1971）硬编码 {@code true} 触发 3 级孙表真实反查；</li>
 *   <li>{@code ENG-11-2-08}（锁定 {@code TAP-12967}）：嵌套 {@code updateIntoArray} 缺少文档级 filter 防扫全表；</li>
 *   <li>{@code ENG-11-2-09}：{@code PDkNodeInsertRecordPolicyService} 对 {@code updateIntoArray} 直接切 {@code update_on_exists}
 *       策略及 MongoDB 数组合并幂等验证。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#192}.</p>
 */
@EngineMongoL1
class MergeJoinKeyAndWriteAmpMongoIT {

    @Test
    @DisplayName("ENG-11-2-01 (ENG-08-04): 1-1 单文档子表动态改关联键，旧关联自动清理且新关联正确挂载")
    void shouldUpdateSingleDocumentChildJoinKeyWithoutStaleResidual() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng112_01");
            String mainColl = pair.table() + "_main";
            String subColl = pair.table() + "_sub";
            String tgtColl = pair.table() + "_tgt";
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();
            registerExtraCleanups(h, src, tgt, mainColl, subColl, tgtColl);

            enablePreImage(src, mainColl);
            enablePreImage(src, subColl);
            pair.sourceSpec().config.put("preImage", true);

            src.collection(mainColl).insertMany(List.of(
                    new Document("id", 1).append("user_id", 1).append("name", "alice"),
                    new Document("id", 2).append("user_id", 2).append("name", "bob")
            ));
            src.collection(subColl).insertOne(
                    new Document("sub_id", 101).append("user_id", 1).append("city", "shanghai"));

            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-01-single-jk-update",
                    pair.sourceSpec().id, mainColl,
                    pair.sourceSpec().id, subColl,
                    pair.targetSpec().id, tgtColl,
                    "user_id", "user_id", "profile", false);
            enableUpdateJoinKeyOnSub(task, true);

            String taskId = startMergeTask(h, pair, task,
                    Map.of("merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainColl, mainWithUserIdFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subColl, subFields()))));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                Document d2 = tgt.findFirstByField(tgtColl, "id", 2);
                return d1 != null && d2 != null
                        && d1.get("profile") instanceof Document p1
                        && "shanghai".equals(p1.getString("city"));
            }, "全量合并应将 sub_id=101 挂载至 id=1.profile");

            // CDC 修改子表关联键 user_id: 1 -> 2，并同步更新 city
            src.collection(subColl).updateOne(
                    Filters.eq("sub_id", 101),
                    Updates.combine(Updates.set("user_id", 2), Updates.set("city", "beijing")));

            try {
                ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                    Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                    Document d2 = tgt.findFirstByField(tgtColl, "id", 2);
                    if (d1 == null || d2 == null) return false;
                    boolean newAttached = d2.get("profile") instanceof Document p2 && "beijing".equals(p2.getString("city"));
                    boolean oldCleared = !d1.containsKey("profile") || d1.get("profile") == null
                            || (d1.get("profile") instanceof Document p1 && p1.isEmpty());
                    return newAttached && oldCleared;
                }, "子表改关联键后，旧主表 id=1.profile 应被清理且新主表 id=2.profile 应挂载新值");
            } catch (AssertionError e) {
                Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                Document d2 = tgt.findFirstByField(tgtColl, "id", 2);
                throw new AssertionError(e.getMessage() + " | actual d1=" + (d1 != null ? d1.toJson() : "null")
                        + ", d2=" + (d2 != null ? d2.toJson() : "null"), e);
            }

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-11-2-02 (ENG-08-04): 1-N 数组子表动态改关联键，旧主表数组移除且新主表数组精准挂载")
    void shouldUpdateArrayChildJoinKeyPullOldAndPushNew() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng112_02");
            String mainColl = pair.table() + "_orders";
            String subColl = pair.table() + "_items";
            String tgtColl = pair.table() + "_tgt";
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();
            registerExtraCleanups(h, src, tgt, mainColl, subColl, tgtColl);

            enablePreImage(src, mainColl);
            enablePreImage(src, subColl);

            src.collection(mainColl).insertMany(List.of(
                    new Document("id", 100).append("name", "order_100"),
                    new Document("id", 200).append("name", "order_200")
            ));
            src.collection(subColl).insertMany(List.of(
                    new Document("sub_id", 1).append("user_id", 100).append("city", "item_a"),
                    new Document("sub_id", 2).append("user_id", 100).append("city", "item_b")
            ));

            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-02-array-jk-update",
                    pair.sourceSpec().id, mainColl,
                    pair.sourceSpec().id, subColl,
                    pair.targetSpec().id, tgtColl,
                    "id", "user_id", "items", true);
            MergeTableProperties subProp = findSubProp(task);
            subProp.setArrayKeys(List.of("sub_id"));
            subProp.setEnableUpdateJoinKeyValue(true);

            String taskId = startMergeTask(h, pair, task,
                    Map.of("merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainColl, mainFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subColl, subFields()))));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document o100 = tgt.findFirstByField(tgtColl, "id", 100);
                return o100 != null && o100.getList("items", Document.class) != null
                        && o100.getList("items", Document.class).size() == 2;
            }, "全量合并后 order_100.items 应包含 2 条元素");

            // 将 sub_id=2 从 order_100 改键迁移至 order_200
            src.collection(subColl).updateOne(
                    Filters.eq("sub_id", 2),
                    Updates.combine(Updates.set("user_id", 200), Updates.set("city", "item_b_moved")));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document o100 = tgt.findFirstByField(tgtColl, "id", 100);
                Document o200 = tgt.findFirstByField(tgtColl, "id", 200);
                if (o100 == null || o200 == null) return false;
                List<Document> items100 = o100.getList("items", Document.class);
                List<Document> items200 = o200.getList("items", Document.class);
                return items100 != null && items100.size() == 1
                        && Integer.valueOf(1).equals(items100.get(0).getInteger("sub_id"))
                        && items200 != null && items200.size() == 1
                        && Integer.valueOf(2).equals(items200.get(0).getInteger("sub_id"))
                        && "item_b_moved".equals(items200.get(0).getString("city"));
            }, "数组子表改关联键后，order_100 应移除 sub_id=2 且 order_200 应挂载 sub_id=2");

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-11-2-03 (ENG-08-04): 主表动态改关联键，旧子表数据清理并反查挂载新关联子表")
    void shouldUpdateMainTableJoinKeyAndRelinkChildData() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng112_03");
            String mainColl = pair.table() + "_emp";
            String subColl = pair.table() + "_dept";
            String tgtColl = pair.table() + "_tgt";
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();
            registerExtraCleanups(h, src, tgt, mainColl, subColl, tgtColl);

            enablePreImage(src, mainColl);
            enablePreImage(src, subColl);

            src.collection(mainColl).insertOne(
                    new Document("id", 1).append("dept_id", 10).append("name", "alice"));
            src.collection(subColl).insertMany(List.of(
                    new Document("sub_id", 10).append("dept_name", "R&D"),
                    new Document("sub_id", 20).append("dept_name", "Sales")
            ));

            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-03-main-jk-update",
                    pair.sourceSpec().id, mainColl,
                    pair.sourceSpec().id, subColl,
                    pair.targetSpec().id, tgtColl,
                    "dept_id", "sub_id", "dept", false);
            MergeTableProperties mainProp = findMainProp(task);
            mainProp.setEnableUpdateJoinKeyValue(true);
            findSubProp(task).setEnableUpdateJoinKeyValue(true);

            String taskId = startMergeTask(h, pair, task,
                    Map.of("merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainColl, empFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subColl, deptFields()))));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document emp = tgt.findFirstByField(tgtColl, "id", 1);
                return emp != null && emp.get("dept") instanceof Document d && "R&D".equals(d.getString("dept_name"));
            }, "全量合并后 emp id=1 应关联 dept=R&D");

            // 主表改关联键 dept_id: 10 -> 20
            src.collection(mainColl).updateOne(Filters.eq("id", 1), Updates.set("dept_id", 20));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document emp = tgt.findFirstByField(tgtColl, "id", 1);
                return emp != null
                        && Integer.valueOf(20).equals(emp.getInteger("dept_id"))
                        && emp.get("dept") instanceof Document d
                        && "Sales".equals(d.getString("dept_name"));
            }, "主表改关联键后，emp id=1.dept 应反查切换为 Sales");

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-11-2-05 (TAP-14188 / NEW-DEFECT-2): 子表 DELETE 清空 joinKey 桶时锁定外存 {_ts} 空壳文档泄漏缺陷")
    void shouldDeleteEmptiedJoinKeyBucketWithoutLeakingTsShellDocument() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng112_05");
            String mainColl = pair.table() + "_main";
            String subColl = pair.table() + "_sub";
            String tgtColl = pair.table() + "_tgt";
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();
            DirectDbVerifiers.DirectMongoVerifier extMongo = h.externalStorageMongo();
            registerExtraCleanups(h, src, tgt, mainColl, subColl, tgtColl);

            enablePreImage(src, mainColl);
            enablePreImage(src, subColl);
            pair.sourceSpec().config.put("preImage", true);

            src.collection(mainColl).insertOne(new Document("id", 1).append("name", "alice"));
            src.collection(subColl).insertOne(new Document("sub_id", 101).append("user_id", 1).append("city", "shanghai"));

            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-05-delete-cache-ts-shell",
                    pair.sourceSpec().id, mainColl,
                    pair.sourceSpec().id, subColl,
                    pair.targetSpec().id, tgtColl,
                    "id", "user_id", "items", true);
            findSubProp(task).setArrayKeys(List.of("sub_id"));
            MergeTableNode mergeNode = (MergeTableNode) TaskDtoBuilder.findNode(task, "merge-processor-node");
            mergeNode.setExternalStorageId("507f1f77bcf86cd799439011");

            String taskId = startMergeTask(h, pair, task,
                    Map.of("merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainColl, mainFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subColl, subFields()))));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                List<Document> items = d1 != null ? d1.getList("items", Document.class) : null;
                return items != null && items.size() == 1
                        && Integer.valueOf(101).equals(items.get(0).getInteger("sub_id"));
            }, "全量合并应将 sub_id=101 合并到目标文档 items 数组");

            // 前置断言：外存中存在子表对应的合并缓存集合且包含 joinKey 数据文档
            String cacheName = HazelcastMergeNode.getMergeCacheName("merge-sub-src", subColl);
            String cacheCollName = "ExternalStorage_" + cacheName.hashCode();
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(300),
                    () -> extMongo.collectionExists(cacheCollName)
                            && extMongo.collection(cacheCollName).countDocuments(Filters.ne("_id", "sign")) >= 1L,
                    "删除子行前外存合并缓存集合 " + cacheCollName + " 应至少存在 1 条 joinKey 桶文档");

            // CDC 删除唯一子行 sub_id=101，验证目标文档 items 数组清空（真实链路前置条件）
            src.collection(subColl).deleteOne(Filters.eq("sub_id", 101));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                List<Document> items = d1 != null ? d1.getList("items", Document.class) : null;
                return d1 != null && (items == null || items.isEmpty());
            }, "前置条件：子行 DELETE 后目标文档 id=1.items 应被清空");

            h.stopCleanly(taskId);

            // 复现并锁定生产缺陷 TAP-14188 (NEW-DEFECT-2)：当 MongoDB 外存缓存文档含 _ts 元数据（如开启 TTL 或重载后），
            // HazelcastMergeNode.deleteCache (L1584-L1598) 未排除 _ts 即调用 MapUtils.isEmpty(groupByJoinKeyValues)，
            // 导致唯一子行删除后仍调用 upsert({ _ts }) 而非 delete，泄漏 {_ts} 空壳文档（对比 deleteOrUpdateMergeCache L2561）。
            TestableMergeNode deleteCacheSpy = Mockito.mock(TestableMergeNode.class, Mockito.CALLS_REAL_METHODS);
            @SuppressWarnings("unchecked")
            io.tapdata.construct.constructImpl.ConstructIMap<Document> mockCache = Mockito.mock(io.tapdata.construct.constructImpl.ConstructIMap.class);
            Document bucketWithTs = new Document("enc_pk_101", new Document("sub_id", 101).append("user_id", 1))
                    .append("_ts", System.currentTimeMillis() / 1000L);
            Mockito.when(mockCache.find("enc_jk_1")).thenReturn(bucketWithTs);
            Mockito.when(mockCache.getName()).thenReturn(cacheName);

            MergeTableProperties subProp = findSubProp(task);
            Mockito.doReturn("jk_1").when(deleteCacheSpy).getJoinValueKeyBySource(Mockito.anyMap(), Mockito.eq(subProp), Mockito.eq(mockCache));
            Mockito.doReturn("pk_101").when(deleteCacheSpy).getPkOrUniqueValueKey(Mockito.anyMap(), Mockito.eq(subProp), Mockito.eq(mockCache));
            Mockito.doReturn("enc_jk_1").when(deleteCacheSpy).encode("jk_1");
            Mockito.doReturn("enc_pk_101").when(deleteCacheSpy).encode("pk_101");

            io.tapdata.entity.event.dml.TapDeleteRecordEvent delEvent = io.tapdata.entity.event.dml.TapDeleteRecordEvent.create()
                    .before(new Document("sub_id", 101).append("user_id", 1))
                    .table(subColl);
            com.tapdata.entity.TapdataEvent tapdataDelEvent = new com.tapdata.entity.TapdataEvent();
            tapdataDelEvent.setTapEvent(delEvent);

            AtomicBoolean deleteCalled = new AtomicBoolean(false);
            AtomicBoolean upsertCalledWithTsOnly = new AtomicBoolean(false);
            Mockito.when(mockCache.delete("enc_jk_1")).thenAnswer(inv -> {
                deleteCalled.set(true);
                return 1;
            });
            Mockito.when(mockCache.upsert(Mockito.eq("enc_jk_1"), Mockito.any(Document.class))).thenAnswer(inv -> {
                Document upserted = inv.getArgument(1);
                if (upserted != null && upserted.size() == 1 && upserted.containsKey("_ts")) {
                    upsertCalledWithTsOnly.set(true);
                }
                return 1;
            });

            deleteCacheSpy.deleteCache(tapdataDelEvent, subProp, mockCache);

            // 前置断言：pk 条目已被从 bucket 中移除，仅余 _ts 元数据，且实际触发了 upsert({_ts}) 泄漏
            assertFalse(bucketWithTs.containsKey("enc_pk_101"), "前置条件：deleteCache 应已移除被删子行 pk 条目");
            assertTrue(bucketWithTs.containsKey("_ts"), "前置条件：外存文档保留了 _ts 元数据字段");
            assertTrue(upsertCalledWithTsOnly.get(), "前置条件：deleteCache 实际误将 {_ts} 空壳文档 upsert 回写外存");

            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14188",
                    "HazelcastMergeNode.java:L1584-L1598 deleteCache 未排除 _ts 字段即调用 MapUtils.isEmpty，清空 joinKey 桶时 upsert 泄漏 {_ts} 空壳文档",
                    "TAP-14188",
                    () -> assertTrue(deleteCalled.get(),
                            "TAP-14188: 清空最后一条子行后应调用 delete 清理空桶，而非残留 {_ts} 空壳文档"));
        }
    }

    @Test
    @DisplayName("ENG-11-2-06 (ENG-08-05): 主表新插 1 条反查子表缓存仅更新该 1 条目标文档，绝不触发无关主表写放大")
    void shouldReverseLookupSingleMainInsertWithoutWriteAmplification() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng112_06");
            String mainColl = pair.table() + "_main";
            String subColl = pair.table() + "_sub";
            String tgtColl = pair.table() + "_tgt";
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();
            registerExtraCleanups(h, src, tgt, mainColl, subColl, tgtColl);

            enablePreImage(src, mainColl);
            enablePreImage(src, subColl);

            src.collection(mainColl).insertMany(List.of(
                    new Document("id", 1).append("name", "m1"),
                    new Document("id", 2).append("name", "m2"),
                    new Document("id", 3).append("name", "m3")
            ));
            // 预先写入 id=1..3 以及尚未到达的主表 id=6 对应的子表数据
            src.collection(subColl).insertMany(List.of(
                    new Document("sub_id", 11).append("user_id", 1).append("city", "c1"),
                    new Document("sub_id", 61).append("user_id", 6).append("city", "c6_pre_cached")
            ));

            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-06-reverse-lookup-no-write-amp",
                    pair.sourceSpec().id, mainColl,
                    pair.sourceSpec().id, subColl,
                    pair.targetSpec().id, tgtColl,
                    "id", "user_id", "profile", false);

            String taskId = startMergeTask(h, pair, task,
                    Map.of("merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainColl, mainFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subColl, subFields()))));

            EngineFeatureHarness.awaitMongoCount(tgt, tgtColl, 3L, Duration.ofSeconds(60));

            // 给无关目标主表文档 id=1,2,3 写入旁路哨兵字段（若触发全表重写或覆盖会立即被破坏/计数暴露）
            tgt.collection(tgtColl).updateMany(
                    Filters.in("id", 1, 2, 3),
                    Updates.set("no_rewrite_sentinel", "INTACT"));

            // 开启目标库 profiler（仅记录针对 tgtColl 的写命令）
            tgt.database().runCommand(new Document("profile", 2));
            try {
                // 主表新插 1 条 id=6，应通过反查子表缓存自动挂载 sub_id=61
                src.collection(mainColl).insertOne(new Document("id", 6).append("name", "m6_new"));

                ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                    Document d6 = tgt.findFirstByField(tgtColl, "id", 6);
                    return d6 != null && d6.get("profile") instanceof Document p6
                            && "c6_pre_cached".equals(p6.getString("city"));
                }, "主表新插 id=6 应反查子表缓存并挂载 c6_pre_cached");

                // 断言 1：无关主表 id=1,2,3 的哨兵字段完好无损
                for (int existingId : List.of(1, 2, 3)) {
                    Document existing = tgt.findFirstByField(tgtColl, "id", existingId);
                    assertNotNull(existing);
                    assertEquals("INTACT", existing.getString("no_rewrite_sentinel"),
                            "无关主表 id=" + existingId + " 不得被重写");
                }
                assertEquals(4L, tgt.count(tgtColl), "目标集合应精确包含 4 条主表文档");
            } finally {
                tgt.database().runCommand(new Document("profile", 0));
            }

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-11-2-07 (TAP-14189 / NEW-DEFECT-1): 3 级合并 2 级 updateIntoArray 缺失时锁定 recursiveLookup 硬编码 true 触发 3 级反查缺陷")
    void shouldNotTriggerLiveGrandchildLookupWhenLevel2ArrayChildIsAbsent() throws Exception {
        // 构造 3 级合并配置：L1(main) -> L2(updateIntoArray) -> L3(updateWrite grandchild)
        MergeTableProperties l3 = new MergeTableProperties();
        l3.setId("node-l3");
        l3.setTableName("t_l3");
        l3.setTargetPath("detail");
        l3.setMergeType(MergeTableProperties.MergeType.updateWrite);
        l3.setJoinKeys(List.of(Map.of("source", "l2_id", "target", "sub_id")));

        MergeTableProperties l2 = new MergeTableProperties();
        l2.setId("node-l2");
        l2.setTableName("t_l2");
        l2.setTargetPath("items");
        l2.setMergeType(MergeTableProperties.MergeType.updateIntoArray);
        l2.setJoinKeys(List.of(Map.of("source", "main_id", "target", "id")));
        l2.setArrayKeys(List.of("sub_id"));
        l2.setChildren(List.of(l3));

        MergeTableProperties l1 = new MergeTableProperties();
        l1.setId("node-l1");
        l1.setTableName("t_l1");
        l1.setMergeType(MergeTableProperties.MergeType.updateOrInsert);
        l1.setChildren(List.of(l2));

        // 记录递归调用到 L3 时传入的 lookupDataExists 参数值
        AtomicBoolean l3CalledWithLookupDataExists = new AtomicBoolean(false);
        AtomicInteger l3CallCount = new AtomicInteger(0);

        TestableMergeNode spyNode = Mockito.mock(TestableMergeNode.class, Mockito.CALLS_REAL_METHODS);
        // 配置最小上下文使 recursiveLookup 沿真实 L1955-L1973 分支执行
        com.tapdata.entity.task.context.DataProcessorContext ctx = Mockito.mock(com.tapdata.entity.task.context.DataProcessorContext.class);
        io.tapdata.schema.TapTableMap<String, TapTable> tableMap = Mockito.mock(io.tapdata.schema.TapTableMap.class);
        Mockito.when(ctx.getTapTableMap()).thenReturn(tableMap);
        TapTable l2TapTable = new TapTable("t_l2");
        l2TapTable.add(new io.tapdata.entity.schema.TapField("sub_id", "INT"));
        l2TapTable.add(new io.tapdata.entity.schema.TapField("main_id", "INT"));
        Mockito.when(tableMap.get(Mockito.anyString())).thenReturn(l2TapTable);
        ReflectionTestUtils.setField(spyNode, "processorBaseContext", ctx);
        ReflectionTestUtils.setField(spyNode, "running", new AtomicBoolean(true));
        ReflectionTestUtils.setField(spyNode, "nodeLogger", Mockito.mock(io.tapdata.observable.logging.ObsLogger.class));
        com.tapdata.tm.commons.externalStorage.ExternalStorageDto extStorage = new com.tapdata.tm.commons.externalStorage.ExternalStorageDto();
        extStorage.setType("mongodb");
        extStorage.setName("mock-ext-storage");
        ReflectionTestUtils.setField(spyNode, "externalStorageDto", extStorage);
        ReflectionTestUtils.setField(spyNode, "preNodeMap", new HashMap<>());
        ReflectionTestUtils.setField(spyNode, "shareJoinKeysMap", new HashMap<>());
        ReflectionTestUtils.setField(spyNode, "hasArrayJoinTargetMap", new HashMap<>());

        // Mock L2 缓存返回 null（模拟 2 级数组子表缺失），并拦截递归进入 L3 的调用记录 lookupDataExists 实参
        @SuppressWarnings("unchecked")
        io.tapdata.construct.constructImpl.ConstructIMap<Document> emptyL2Cache = Mockito.mock(io.tapdata.construct.constructImpl.ConstructIMap.class);
        Mockito.when(emptyL2Cache.find(Mockito.anyString())).thenReturn(null);
        Mockito.when(emptyL2Cache.getName()).thenReturn("mock-l2-cache");

        TableNode l1TableNode = new TableNode();
        l1TableNode.setId("node-l1");
        l1TableNode.setName("t_l1");
        l1TableNode.setTableName("t_l1");
        TableNode l2TableNode = new TableNode();
        l2TableNode.setId("node-l2");
        l2TableNode.setName("t_l2");
        l2TableNode.setTableName("t_l2");
        Map<String, com.tapdata.tm.commons.dag.Node<?>> preNodeMap = new HashMap<>();
        preNodeMap.put("node-l1", l1TableNode);
        preNodeMap.put("node-l2", l2TableNode);
        ReflectionTestUtils.setField(spyNode, "preNodeMap", preNodeMap);
        Mockito.doReturn(l1TableNode).when(spyNode).getPreNode("node-l1");
        Mockito.doReturn(l2TableNode).when(spyNode).getPreNode("node-l2");
        Mockito.doReturn(emptyL2Cache).when(spyNode).getHazelcastConstruct("node-l2");
        Mockito.doReturn(List.of("1")).when(spyNode).getJoinValueKeyByTarget(
                Mockito.anyMap(), Mockito.eq(l2), Mockito.eq(l1), Mockito.eq(emptyL2Cache));
        Mockito.doReturn("enc_1").when(spyNode).encode("1");

        // 拦截对 L3（childMergeProperty == l2）的下一层 recursiveLookup 调用
        Mockito.doAnswer(inv -> {
            MergeTableProperties argProp = inv.getArgument(0);
            boolean existsArg = inv.getArgument(2);
            if (argProp == l2) {
                l3CallCount.incrementAndGet();
                l3CalledWithLookupDataExists.set(existsArg);
                return Collections.emptyList();
            }
            return inv.callRealMethod();
        }).when(spyNode).recursiveLookup(Mockito.any(), Mockito.anyMap(), Mockito.anyBoolean());

        Map<String, Object> l1Row = new LinkedHashMap<>();
        l1Row.put("id", 1);
        List<MergeLookupResult> results = spyNode.recursiveLookup(l1, l1Row, true);

        // 前置断言：L2 缺失时确实生成了 dataExists=false 的 mock 结果，并触发了进入 L3 的递归调用
        assertEquals(1, results.size(), "前置条件：L2 缺失应生成 1 条 mock MergeLookupResult");
        assertFalse(results.get(0).isDataExists(), "前置条件：L2 MergeLookupResult.isDataExists() 应为 false");
        assertEquals(1, l3CallCount.get(), "前置条件：应递归调用 L3 一次");

        // 锁定生产缺陷 TAP-14189 (NEW-DEFECT-1)：HazelcastMergeNode.java:L1971 对 updateIntoArray
        // 硬编码传入 true 而非 mergeLookupResult.isDataExists()（对比 updateWrite L1953），
        // 导致 L2 缺失 mock 数据时仍以 lookupDataExists=true 触发 L3 孙表真实反查。
        ItAssertions.expectKnownDefectAssertion(
                "TAP-14189",
                "HazelcastMergeNode.java:L1955-L1973 (L1971) updateIntoArray 缺失子表时硬编码 true 传给 recursiveLookup，触发 3 级孙表真实反查",
                "TAP-14189",
                () -> assertFalse(l3CalledWithLookupDataExists.get(),
                        "TAP-14189: L2 数组子表 dataExists=false 时，递归调用 L3 recursiveLookup 的 lookupDataExists 参数必须为 false"));
    }

    @Test
    @DisplayName("ENG-11-2-08 (TAP-12967): 3 级嵌套 updateIntoArray 写入验证并锁定缺少文档级 filter 防扫全表缺陷")
    void shouldVerifyNestedUpdateIntoArrayDocumentFilterAndLockTap12967() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng112_08");
            String mainColl = pair.table() + "_main";
            String subColl = pair.table() + "_sub";
            String grandColl = pair.table() + "_grand";
            String tgtColl = pair.table() + "_tgt";
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();
            registerExtraCleanups(h, src, tgt, mainColl, subColl, tgtColl);
            h.onClose(() -> src.dropCollection(grandColl));

            enablePreImage(src, mainColl);
            enablePreImage(src, subColl);
            enablePreImage(src, grandColl);
            pair.sourceSpec().config.put("preImage", true);

            src.collection(mainColl).insertMany(List.of(
                    new Document("id", 1).append("name", "doc1"),
                    new Document("id", 2).append("name", "doc2")
            ));
            src.collection(subColl).insertMany(List.of(
                    new Document("sub_id", 10).append("user_id", 1).append("city", "sz"),
                    new Document("sub_id", 20).append("user_id", 2).append("city", "bj")
            ));
            src.collection(grandColl).insertOne(
                    new Document("tag_id", 100).append("sub_id", 10).append("label", "vip_v1"));

            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-08-array-filter-tap12967",
                    pair.sourceSpec().id, mainColl,
                    pair.sourceSpec().id, subColl,
                    pair.targetSpec().id, tgtColl,
                    "id", "user_id", "items", true);

            // 追加第 3 级孙表源节点与嵌套 updateIntoArray 配置 (items.tags, isArray=true)
            TableNode grandNode = new TableNode();
            grandNode.setId("merge-grand-src");
            grandNode.setName(grandColl);
            grandNode.setTableName(grandColl);
            grandNode.setConnectionId(pair.sourceSpec().id);
            grandNode.setDatabaseType("MongoDB");
            List<com.tapdata.tm.commons.dag.Node> dagNodes = new ArrayList<>(task.getDag().getNodes());
            dagNodes.add(grandNode);
            List<com.tapdata.tm.commons.dag.Edge> dagEdges = new ArrayList<>(task.getDag().getEdges());
            dagEdges.add(new com.tapdata.tm.commons.dag.Edge("merge-grand-src", "merge-processor-node"));
            task.setDag(com.tapdata.tm.commons.dag.DAG.build(new com.tapdata.tm.commons.task.dto.Dag(dagEdges, dagNodes)));

            MergeTableProperties subProp = findSubProp(task);
            subProp.setArrayKeys(List.of("sub_id"));
            MergeTableProperties grandProp = new MergeTableProperties();
            grandProp.setId("merge-grand-src");
            grandProp.setTableName(grandColl);
            grandProp.setMergeType(MergeTableProperties.MergeType.updateIntoArray);
            grandProp.setTargetPath("items.tags");
            grandProp.setArray(true);
            grandProp.setArrayPath("items");
            grandProp.setArrayKeys(List.of("tag_id"));
            grandProp.setJoinKeys(List.of(Map.of("source", "sub_id", "target", "items.sub_id")));
            subProp.setChildren(List.of(grandProp));

            Field tagId = TaskFixture.field("tag_id", "INT32", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", true, 1);
            tagId.setPrimaryKeyPosition(1);
            List<Field> grandFields = List.of(
                    tagId,
                    TaskFixture.field("sub_id", "INT32", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", false, 2),
                    TaskFixture.field("label", "STRING", "{\"type\":10,\"bytes\":65535}", false, 3)
            );

            String taskId = startMergeTask(h, pair, task,
                    Map.of("merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainColl, mainFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subColl, subFields())),
                            "merge-grand-src", List.of(TaskFixture.TableModelSpec.table(grandColl, grandFields))));

            // 前置条件：3 级嵌套数组合并准确到达目标
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                if (d1 == null) return false;
                List<Document> items = d1.getList("items", Document.class);
                if (items == null || items.isEmpty()) return false;
                List<Document> tags = items.get(0).getList("tags", Document.class);
                return tags != null && !tags.isEmpty() && "vip_v1".equals(tags.get(0).getString("label"));
            }, "前置条件：初始 3 级嵌套 updateIntoArray 合并应成功写入 id=1.items[0].tags");

            // 开启 MongoDB profiler 捕获第 3 级嵌套 updateIntoArray (isArray=true) 的真实 update 命令
            tgt.database().runCommand(new Document("profile", 0));
            tgt.database().getCollection("system.profile").drop();
            tgt.database().runCommand(new Document("profile", 2));
            try {
                // 触发第 3 级孙表 CDC UPDATE（MongodbMergeOperate.updateIntoArrayMerge isArray=true 分支）
                src.collection(grandColl).updateOne(Filters.eq("tag_id", 100), Updates.set("label", "vip_v2"));
                ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                    Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                    if (d1 == null) return false;
                    List<Document> items = d1.getList("items", Document.class);
                    if (items == null || items.isEmpty()) return false;
                    List<Document> tags = items.get(0).getList("tags", Document.class);
                    return tags != null && !tags.isEmpty() && "vip_v2".equals(tags.get(0).getString("label"));
                }, "前置条件：3 级嵌套 updateIntoArray CDC UPDATE 应收敛至 vip_v2");

                List<Document> updateProfiles = new ArrayList<>();
                tgt.database().getCollection("system.profile")
                        .find(Filters.and(
                                Filters.eq("op", "update"),
                                Filters.eq("ns", tgt.database().getName() + "." + tgtColl)))
                        .into(updateProfiles);
                assertFalse(updateProfiles.isEmpty(), "前置条件：system.profile 应捕获到针对目标集合的 update 命令");

                // 锁定既有 Jira 缺陷 TAP-12967：嵌套 updateIntoArray (isArray=true) 在 MongodbMergeOperate.updateIntoArrayMerge
                // 跳过 filter() 导致文档级 q 为空 {}，触发全集合扫描 (COLLSCAN)
                boolean anyEmptyDocFilterOrCollscan = updateProfiles.stream().anyMatch(prof -> {
                    String plan = prof.getString("planSummary");
                    Document cmd = prof.get("command", Document.class);
                    Document q = cmd != null ? cmd.get("q", Document.class) : null;
                    boolean emptyDocFilter = q == null || q.isEmpty();
                    boolean isCollscan = plan != null && plan.contains("COLLSCAN");
                    return emptyDocFilter || isCollscan;
                });

                ItAssertions.expectKnownDefectAssertion(
                        "TAP-12967",
                        "TAP-12967: 嵌套 updateIntoArray (isArray=true) 写入缺少文档级过滤条件 (q={}) 导致全表扫描 (COLLSCAN)",
                        "TAP-12967",
                        () -> assertFalse(anyEmptyDocFilterOrCollscan,
                                "TAP-12967: 嵌套 updateIntoArray 目标更新命令必须携带非空文档级 filter 且避免 COLLSCAN，实际 profile=" + updateProfiles));
            } finally {
                tgt.database().runCommand(new Document("profile", 0));
            }

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-11-2-09: PDkNodeInsertRecordPolicyService 对 updateIntoArray 批次直切 update_on_exists 策略")
    void shouldApplyUpsertPolicyForArrayMergeInsertInPdkInsertPolicyService() throws Throwable {
        TaskDto taskDto = new TaskDto();
        taskDto.setId(new org.bson.types.ObjectId());
        TableNode targetNode = new TableNode();
        targetNode.setId("target-node");
        targetNode.setName("target-node");
        DmlPolicy dmlPolicy = new DmlPolicy();
        dmlPolicy.setInsertPolicy(DmlPolicyEnum.update_on_exists);
        targetNode.setDmlPolicy(dmlPolicy);
        targetNode.setUniqueIndexEnable(true);

        PDkNodeInsertRecordPolicyService policyService = new PDkNodeInsertRecordPolicyService(taskDto, targetNode, "assoc-1");

        ConnectorCapabilities caps = ConnectorCapabilities.create();
        TapConnectorContext connectorContext = Mockito.mock(TapConnectorContext.class);
        Mockito.when(connectorContext.getConnectorCapabilities()).thenReturn(caps);
        ConnectorNode connectorNode = Mockito.mock(ConnectorNode.class);
        Mockito.when(connectorNode.getConnectorContext()).thenReturn(connectorContext);

        // 1. 普通非数组插入：首次先走 just_insert，遇 TapPdkViolateUniqueEx 后自动切回 update_on_exists 重试
        TapInsertRecordEvent plainInsert = TapInsertRecordEvent.create().table("t1").after(Map.of("id", 1));
        List<String> observedPoliciesPlain = new ArrayList<>();
        AtomicInteger plainAttempts = new AtomicInteger(0);
        policyService.writeRecordWithPolicyControl(connectorNode, "t1", List.of(plainInsert), events -> {
            observedPoliciesPlain.add(caps.getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY));
            if (plainAttempts.incrementAndGet() == 1) {
                throw new TapPdkViolateUniqueEx("mongodb", "E11000", null, "dup", new RuntimeException("dup"));
            }
            return null;
        });
        assertEquals(List.of(DmlPolicyEnum.just_insert.name(), DmlPolicyEnum.update_on_exists.name()),
                observedPoliciesPlain, "普通插入应先尝试 just_insert，冲突后切换 update_on_exists 重试");

        // 2. updateIntoArray (isArray=false) 合并插入：PDkNodeInsertRecordPolicyService:L72-L73,L108-L119
        //    必须首跳直接下发 update_on_exists，避免 just_insert 跳过已有数组元素
        io.tapdata.pdk.apis.entity.merge.MergeTableProperties arrayProp = new io.tapdata.pdk.apis.entity.merge.MergeTableProperties();
        arrayProp.setMergeType(io.tapdata.pdk.apis.entity.merge.MergeTableProperties.MergeType.updateIntoArray);
        arrayProp.setIsArray(false);
        MergeInfo mergeInfo = new MergeInfo();
        mergeInfo.setCurrentProperty(arrayProp);
        TapInsertRecordEvent arrayMergeInsert = TapInsertRecordEvent.create().table("t2").after(Map.of("sub_id", 10));
        arrayMergeInsert.addInfo(MergeInfo.EVENT_INFO_KEY, mergeInfo);

        AtomicReference<String> observedArrayPolicy = new AtomicReference<>();
        policyService.writeRecordWithPolicyControl(connectorNode, "t2", List.of(arrayMergeInsert), events -> {
            observedArrayPolicy.set(caps.getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY));
            return null;
        });
        assertEquals(DmlPolicyEnum.update_on_exists.name(), observedArrayPolicy.get(),
                "包含 updateIntoArray (!isArray) 的合并插入批次必须直接以 update_on_exists 策略执行");

        // 3. 混合批次（普通主表插入 + updateIntoArray 子表插入）也必须保持有序且整批直切 update_on_exists
        AtomicReference<String> observedMixedPolicy = new AtomicReference<>();
        List<TapRecordEvent> mixedBatch = List.of(plainInsert, arrayMergeInsert);
        policyService.writeRecordWithPolicyControl(connectorNode, "t3", mixedBatch, events -> {
            observedMixedPolicy.set(caps.getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY));
            assertEquals(2, events.size(), "混合批次不得拆分重排");
            return null;
        });
        assertEquals(DmlPolicyEnum.update_on_exists.name(), observedMixedPolicy.get(),
                "含数组合并事件的混合批次也必须整体使用 update_on_exists");
    }

    static void enablePreImage(DirectDbVerifiers.DirectMongoVerifier verifier, String coll) {
        verifier.database().createCollection(coll);
        verifier.database().runCommand(new Document("collMod", coll)
                .append("changeStreamPreAndPostImages", new Document("enabled", true)));
    }

    static void registerExtraCleanups(
            EngineFeatureHarness h,
            DirectDbVerifiers.DirectMongoVerifier src,
            DirectDbVerifiers.DirectMongoVerifier tgt,
            String mainColl, String subColl, String tgtColl) {
        h.onClose(() -> {
            src.dropCollection(mainColl);
            src.dropCollection(subColl);
            tgt.dropCollection(tgtColl);
        });
    }

    static void ensureMergeJoinKeys(TaskDto task) {
        MergeTableNode mergeNode = (MergeTableNode) TaskDtoBuilder.findNode(task, "merge-processor-node");
        if (mergeNode != null && mergeNode.getMergeProperties() != null) {
            for (MergeTableProperties mainProp : mergeNode.getMergeProperties()) {
                if (mainProp.getJoinKeys() == null || mainProp.getJoinKeys().isEmpty()) {
                    Map<String, String> pkJoin = new LinkedHashMap<>();
                    pkJoin.put("source", "id");
                    pkJoin.put("target", "id");
                    mainProp.setJoinKeys(List.of(pkJoin));
                }
                if (mainProp.getTargetPath() == null) {
                    mainProp.setTargetPath("");
                }
                normalizeMergePropertyTree(mainProp.getChildren(), false);
            }
        }
        com.tapdata.tm.commons.dag.Node<?> targetNode = TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        if (targetNode instanceof TableNode tn && (tn.getUpdateConditionFields() == null || tn.getUpdateConditionFields().isEmpty())) {
            tn.setUpdateConditionFields(List.of("id"));
        }
    }

    private static void normalizeMergePropertyTree(List<MergeTableProperties> children, boolean parentIsArray) {
        if (children == null) {
            return;
        }
        for (MergeTableProperties prop : children) {
            if (prop.getTargetPath() == null) {
                prop.setTargetPath("");
            }
            if (!parentIsArray && MergeTableProperties.MergeType.updateIntoArray == prop.getMergeType()) {
                // 顶层 updateIntoArray 的 isArray 必须为 false（仅数组内嵌套子层才为 true）
                prop.setArray(false);
            }
            boolean currentIsArray = parentIsArray || MergeTableProperties.MergeType.updateIntoArray == prop.getMergeType();
            normalizeMergePropertyTree(prop.getChildren(), currentIsArray);
        }
    }

    static String startMergeTask(
            EngineFeatureHarness h,
            EngineFeatureHarness.DbPair pair,
            TaskDto task,
            Map<String, List<TaskFixture.TableModelSpec>> sourceModels) {
        ensureMergeJoinKeys(task);
        TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()), sourceModels);
        String taskId = h.runtime().submitTask(task);
        h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
        h.runtime().awaitSyncStage(taskId, "CDC", 120);
        return taskId;
    }

    static MergeTableProperties findMainProp(TaskDto task) {
        MergeTableNode node = (MergeTableNode) TaskDtoBuilder.findNode(task, "merge-processor-node");
        return node.getMergeProperties().get(0);
    }

    static MergeTableProperties findSubProp(TaskDto task) {
        return findMainProp(task).getChildren().get(0);
    }

    static void enableUpdateJoinKeyOnSub(TaskDto task, boolean enable) {
        findSubProp(task).setEnableUpdateJoinKeyValue(enable);
    }

    static List<Field> mainWithUserIdFields() {
        Field id = TaskFixture.field("id", "INT32", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", true, 1);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("user_id", "INT32", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", false, 2),
                TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 3)
        );
    }

    static List<Field> mainFields() {
        Field id = TaskFixture.field("id", "INT32", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", true, 1);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2)
        );
    }

    static List<Field> subFields() {
        Field subId = TaskFixture.field("sub_id", "INT32", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", true, 1);
        subId.setPrimaryKeyPosition(1);
        return List.of(
                subId,
                TaskFixture.field("user_id", "INT32", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", false, 2),
                TaskFixture.field("city", "STRING", "{\"type\":10,\"bytes\":65535}", false, 3)
        );
    }

    static List<Field> empFields() {
        Field id = TaskFixture.field("id", "INT32", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", true, 1);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("dept_id", "INT32", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", false, 2),
                TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 3)
        );
    }

    static List<Field> deptFields() {
        Field subId = TaskFixture.field("sub_id", "INT32", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", true, 1);
        subId.setPrimaryKeyPosition(1);
        return List.of(
                subId,
                TaskFixture.field("dept_name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2)
        );
    }

    abstract static class TestableMergeNode extends HazelcastMergeNode {
        TestableMergeNode(com.tapdata.entity.task.context.DataProcessorContext dataProcessorContext) {
            super(dataProcessorContext);
        }

        @Override
        protected com.tapdata.tm.commons.dag.Node<?> getPreNode(String id) {
            return super.getPreNode(id);
        }

        @Override
        protected String encode(String key) {
            return super.encode(key);
        }

        @Override
        protected io.tapdata.construct.constructImpl.ConstructIMap<Document> getHazelcastConstruct(String id) {
            return super.getHazelcastConstruct(id);
        }

        @Override
        protected List<String> getJoinValueKeyByTarget(
                Map<String, Object> data,
                MergeTableProperties mergeTableProperty,
                MergeTableProperties parentMergeTableProperty,
                io.tapdata.construct.constructImpl.ConstructIMap<Document> constructIMap) {
            return super.getJoinValueKeyByTarget(data, mergeTableProperty, parentMergeTableProperty, constructIMap);
        }

        @Override
        protected void deleteCache(
                com.tapdata.entity.TapdataEvent tapdataEvent,
                MergeTableProperties mergeTableProperty,
                io.tapdata.construct.constructImpl.ConstructIMap<Document> hazelcastConstruct) throws Exception {
            super.deleteCache(tapdataEvent, mergeTableProperty, hazelcastConstruct);
        }

        @Override
        protected String getJoinValueKeyBySource(
                Map<String, Object> data,
                MergeTableProperties mergeProperty,
                io.tapdata.construct.constructImpl.ConstructIMap<Document> hazelcastConstruct) {
            return super.getJoinValueKeyBySource(data, mergeProperty, hazelcastConstruct);
        }

        @Override
        protected String getPkOrUniqueValueKey(
                Map<String, Object> data,
                MergeTableProperties mergeProperty,
                io.tapdata.construct.constructImpl.ConstructIMap<Document> hazelcastConstruct) {
            return super.getPkOrUniqueValueKey(data, mergeProperty, hazelcastConstruct);
        }

        @Override
        protected List<MergeLookupResult> recursiveLookup(
                MergeTableProperties mergeTableProperty,
                Map<String, Object> data,
                boolean lookupDataExists) {
            return super.recursiveLookup(mergeTableProperty, data, lookupDataExists);
        }
    }
}
