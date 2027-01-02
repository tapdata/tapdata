package io.tapdata.engine.it.merge;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.TapdataPreviewCompleteEvent;
import com.tapdata.entity.task.context.ProcessorBaseContext;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.task.dto.CacheRebuildStatus;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.exception.TapCodeException;
import io.tapdata.engine.it.DirectDbVerifiers;
import io.tapdata.engine.it.EngineFeatureHarness;
import io.tapdata.engine.it.TaskDtoBuilder;
import io.tapdata.engine.it.TaskFixture;
import io.tapdata.flow.engine.V2.cleaner.CleanResult;
import io.tapdata.flow.engine.V2.cleaner.impl.MergeNodeCleaner;
import io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastMergeNode;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskService;
import io.tapdata.flow.engine.V2.task.preview.MemoryMergeException;
import io.tapdata.flow.engine.V2.task.preview.TaskPreviewNodeMergeResultVO;
import io.tapdata.flow.engine.V2.task.preview.node.HazelcastPreviewMergeNode;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineMongoL1;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.tapdata.engine.it.merge.MergeJoinKeyAndWriteAmpMongoIT.enablePreImage;
import static io.tapdata.engine.it.merge.MergeJoinKeyAndWriteAmpMongoIT.mainFields;
import static io.tapdata.engine.it.merge.MergeJoinKeyAndWriteAmpMongoIT.registerExtraCleanups;
import static io.tapdata.engine.it.merge.MergeJoinKeyAndWriteAmpMongoIT.startMergeTask;
import static io.tapdata.engine.it.merge.MergeJoinKeyAndWriteAmpMongoIT.subFields;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-11.2 MongoDB 载体外存缓存重建、清理、切换、物化视图与预览合并集成测试（6 条原子用例）：
 * <ol>
 *   <li>{@code ENG-11-2-17}（种子 {@code ENG-08-10} / {@code TAP-10714}）：真实 Mongo 外存局部缓存重建
 *       （{@code CacheRebuildStatus.PENDING} + {@code MockTM} {@code mergeTablePropertiesRebuildStatus}）；</li>
 *   <li>{@code ENG-11-2-18}（种子 {@code ENG-08-10} / {@code TAP-9343}）：{@link MergeNodeCleaner#cleanTaskNode}
 *       清理旧外存 A 后切换至新外存 B 重建，外存 A 零残留；</li>
 *   <li>{@code ENG-11-2-19}（锁定 {@code TAP-13963}）：外存断链清理失败时 {@code clearAndDestroyCacheErrorMessage}
 *       二次访问 {@code cache.exists("sign")} 掩盖 {@code 16058}；</li>
 *   <li>{@code ENG-11-2-20}（锁定 {@code TAP-14186}）：{@link HazelcastTaskService#checkMergeTaskReBuildCache}
 *       在 {@code taskDto.getAttrs() == null} 且存在 {@code CacheRebuildStatus.PENDING} 时于 L1294 抛出 NPE；</li>
 *   <li>{@code ENG-11-2-21}：MongoDB 外存物化视图全量+增量 CDC + {@link HazelcastPreviewMergeNode} 合法数据预览；</li>
 *   <li>{@code ENG-11-2-22}（锁定 {@code TAP-14187}）：{@link HazelcastPreviewMergeNode#memoryMerge}
 *       打平 {@code updateWrite} 未匹配子表 {@code putAll(null)} NPE 及 {@code updateIntoArray} 异常分支
 *       {@code (TapMapValue)} {@link ClassCastException}。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#192}.</p>
 */
@EngineMongoL1
class MergeRebuildAndPreviewMongoIT {

    private static final String DEFAULT_EXT_STORAGE_ID = "507f1f77bcf86cd799439011";

    @Test
    @DisplayName("ENG-11-2-17 (ENG-08-10 / TAP-10714): Mongo 外存局部缓存重建 (CacheRebuildStatus.PENDING + MockTM 回调)")
    void shouldRebuildPartialMergeCacheViaMockTmRebuildStatus() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng112_17");
            String mainColl = pair.table() + "_main";
            String subColl = pair.table() + "_sub";
            String tgtColl = pair.table() + "_tgt";
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();
            registerExtraCleanups(h, src, tgt, mainColl, subColl, tgtColl);

            enablePreImage(src, mainColl);
            enablePreImage(src, subColl);

            src.collection(mainColl).insertOne(new Document("id", 1).append("name", "alice"));
            src.collection(subColl).insertOne(new Document("sub_id", 10).append("user_id", 1).append("city", "shanghai"));

            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-17-partial-rebuild",
                    pair.sourceSpec().id, mainColl,
                    pair.sourceSpec().id, subColl,
                    pair.targetSpec().id, tgtColl,
                    "id", "user_id", "profile", false);
            MergeTableNode mergeNode = findMergeNode(task);
            mergeNode.setExternalStorageId(DEFAULT_EXT_STORAGE_ID);

            Map<String, List<TaskFixture.TableModelSpec>> models = Map.of(
                    "merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainColl, mainFields())),
                    "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subColl, subFields())));

            String taskId = startMergeTask(h, pair, task, models);

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                if (d1 == null) {
                    return false;
                }
                Document profile = d1.get("profile", Document.class);
                return profile != null && "shanghai".equals(profile.getString("city"));
            }, "首轮全量合并应将 shanghai 写入目标文档并填充 Mongo 外存缓存");

            h.stopCleanly(taskId);

            // 在源子表直接修改数据，并仅将子表 MergeTableProperties 标记为 CacheRebuildStatus.PENDING 触发局部缓存重建
            src.collection(subColl).updateOne(Filters.eq("sub_id", 10), Updates.set("city", "rebuilt-shenzhen"));
            MergeTableProperties subProp = mergeNode.getMergeProperties().get(0).getChildren().get(0);
            subProp.setCacheRebuildStatus(CacheRebuildStatus.PENDING);
            Map<String, Object> attrs = task.getAttrs() != null ? new HashMap<>(task.getAttrs()) : new HashMap<>();
            attrs.put("snapshotOrderList", List.of("merge-main-src", "merge-sub-src"));
            task.setAttrs(attrs);

            String restartedTaskId = startMergeTask(h, pair, task, models);

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                if (d1 == null) {
                    return false;
                }
                Document profile = d1.get("profile", Document.class);
                return profile != null && "rebuilt-shenzhen".equals(profile.getString("city"));
            }, "局部缓存重建重启后，目标文档 profile.city 应刷新为 rebuilt-shenzhen");

            // 验证 MockTM 中的 Task 记录存在（mergeTablePropertiesRebuildStatus 回调已处理）
            assertNotNull(h.tm().findById("Task", restartedTaskId), "MockTM 应保留重启后的 Task 状态");
            h.stopCleanly(restartedTaskId);
        }
    }

    @Test
    @DisplayName("ENG-11-2-18 (ENG-08-10 / TAP-9343): MergeNodeCleaner 清理旧外存 A 后切换至外存 B 重建且外存 A 零残留")
    void shouldCleanOldCacheViaMergeNodeCleanerAndSwitchExternalStorage() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng112_18");
            String mainColl = pair.table() + "_main";
            String subColl = pair.table() + "_sub";
            String tgtColl = pair.table() + "_tgt";
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();
            registerExtraCleanups(h, src, tgt, mainColl, subColl, tgtColl);

            String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
            String extDbA = "it_ext_a_" + suffix;
            String extDbB = "it_ext_b_" + suffix;
            Map<String, Object> defaultExtDoc = h.tm().findById("ExternalStorage", DEFAULT_EXT_STORAGE_ID);
            assertNotNull(defaultExtDoc, "默认 MongoDB 外存应已注册在 MockTM");
            String baseUri = String.valueOf(defaultExtDoc.get("uri"));
            String uriA = replaceMongoDb(baseUri, extDbA);
            String uriB = replaceMongoDb(baseUri, extDbB);
            String storageIdA = new ObjectId().toHexString();
            String storageIdB = new ObjectId().toHexString();
            h.tm().registerExternalStorage(storageIdA, uriA);
            h.tm().registerExternalStorage(storageIdB, uriB);

            try (MongoClient extClient = MongoClients.create(baseUri)) {
                MongoDatabase dbA = extClient.getDatabase(extDbA);
                MongoDatabase dbB = extClient.getDatabase(extDbB);
                try {
                    src.collection(mainColl).insertOne(new Document("id", 1).append("name", "alice"));
                    src.collection(subColl).insertOne(new Document("sub_id", 10).append("user_id", 1).append("city", "shanghai"));

                    TaskDto task = TaskDtoBuilder.buildMergeTask(
                            h.newObjectIdHex(), "it-eng11-2-18-cleaner-switch",
                            pair.sourceSpec().id, mainColl,
                            pair.sourceSpec().id, subColl,
                            pair.targetSpec().id, tgtColl,
                            "id", "user_id", "profile", false);
                    MergeTableNode mergeNode = findMergeNode(task);
                    mergeNode.setExternalStorageId(storageIdA);

                    Map<String, List<TaskFixture.TableModelSpec>> models = Map.of(
                            "merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainColl, mainFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subColl, subFields())));

                    String taskId = startMergeTask(h, pair, task, models);

                    ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                        Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                        Document profile = d1 != null ? d1.get("profile", Document.class) : null;
                        return profile != null && "shanghai".equals(profile.getString("city"));
                    }, "使用外存 A 启动合并任务应同步成功");

                    ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(300),
                            () -> totalDocumentsInDatabase(dbA) > 0,
                            "外存 A 应已落盘合并缓存文档");

                    h.stopCleanly(taskId);

                    // 调用真实 MergeNodeCleaner.cleanTaskNode 清理外存 A 的合并缓存
                    CleanResult cleanResult = new MergeNodeCleaner().cleanTaskNode(taskId, mergeNode.getId());
                    assertNotNull(cleanResult, "MergeNodeCleaner.cleanTaskNode 应返回 CleanResult");
                    assertTrue(cleanResult.toString().contains("result=1") || !cleanResult.toString().contains("errorMessage='"),
                            "MergeNodeCleaner.cleanTaskNode 应清理成功，实际=" + cleanResult);

                    long docsInAAfterClean = totalDocumentsInDatabase(dbA);
                    assertEquals(0L, docsInAAfterClean, "MergeNodeCleaner 清理后外存 A 必须零残留文档");

                    // 切换外存至 B，更新源子表并重启合并任务
                    mergeNode.setExternalStorageId(storageIdB);
                    src.collection(subColl).updateOne(Filters.eq("sub_id", 10), Updates.set("city", "beijing-ext-b"));

                    String taskIdB = startMergeTask(h, pair, task, models);
                    ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                        Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                        Document profile = d1 != null ? d1.get("profile", Document.class) : null;
                        return profile != null && "beijing-ext-b".equals(profile.getString("city"));
                    }, "切换外存 B 重启后目标文档应更新为 beijing-ext-b");

                    ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(300),
                            () -> totalDocumentsInDatabase(dbB) > 0,
                            "新外存 B 应建立新的合并缓存文档");
                    assertEquals(0L, totalDocumentsInDatabase(dbA), "切换至外存 B 后旧外存 A 仍必须保持零残留");
                    h.stopCleanly(taskIdB);
                } finally {
                    dbA.drop();
                    dbB.drop();
                }
            }
        }
    }

    @Test
    @DisplayName("ENG-11-2-19 (锁 TAP-13963): 外存断链清理失败时 clearAndDestroyCacheErrorMessage 掩盖 16058")
    void shouldWrapDisconnectedCacheCleanupFailureWith16058AndLockTap13963() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            String unreachableStorageId = new ObjectId().toHexString();
            // 指向不可达本地端口 1，短超时快速触发 Mongo 断链异常
            h.tm().registerExternalStorage(
                    unreachableStorageId,
                    "mongodb://127.0.0.1:1/it_unreachable?serverSelectionTimeoutMS=1000&connectTimeoutMS=1000&socketTimeoutMS=1000");

            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-19-tap13963",
                    new ObjectId().toHexString(), "main_t",
                    new ObjectId().toHexString(), "sub_t",
                    new ObjectId().toHexString(), "tgt_t",
                    "id", "user_id", "profile", false);
            MergeTableNode mergeNode = findMergeNode(task);
            mergeNode.setExternalStorageId(unreachableStorageId);

            Throwable caught = null;
            try {
                HazelcastMergeNode.clearCache(mergeNode);
            } catch (Throwable t) {
                caught = t;
            }
            assertNotNull(caught, "外存不可达时 HazelcastMergeNode.clearCache 应抛出异常");

            Throwable finalCaught = caught;
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-13963",
                    "HazelcastMergeNode.java:L2120-L2129 clearAndDestroyCacheErrorMessage 在 catch 中未捕获 cache.exists(\"sign\") 二次异常导致掩盖 16058",
                    "16058",
                    () -> {
                        TapCodeException tapEx = findTapCodeException(finalCaught);
                        assertNotNull(tapEx,
                                "期望外层/异常链包含 TapCodeException(16058)，实际抛出: "
                                        + finalCaught.getClass().getName() + ": " + finalCaught.getMessage());
                        assertEquals("16058", tapEx.getCode(),
                                "期望错误码 16058 (CLEAR_AND_DESTROY_CACHE_FAILED)，实际=" + tapEx.getCode());
                    });
        }
    }

    @Test
    @DisplayName("ENG-11-2-20 (锁 TAP-14186): checkMergeTaskReBuildCache 在 taskDto.attrs 为 null 且存在 PENDING 时抛出 NPE")
    void shouldHandleNullTaskAttrsDuringPartialCacheRebuildAndLockNewDefect4() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-20-null-attrs-npe",
                    new ObjectId().toHexString(), "main_t",
                    new ObjectId().toHexString(), "sub_t",
                    new ObjectId().toHexString(), "tgt_t",
                    "id", "user_id", "profile", false);
            MergeTableNode mergeNode = findMergeNode(task);
            mergeNode.setExternalStorageId(DEFAULT_EXT_STORAGE_ID);
            MergeTableProperties subProp = mergeNode.getMergeProperties().get(0).getChildren().get(0);
            subProp.setCacheRebuildStatus(CacheRebuildStatus.PENDING);
            // 触发条件：taskDto.getAttrs() == null，L1252 已做空安全判空，但 L1294 直接调用 taskDto.getAttrs().remove(...)
            task.setAttrs(null);

            HazelcastTaskService taskService = new HazelcastTaskService(null, null);
            Method checkMethod = HazelcastTaskService.class.getDeclaredMethod("checkMergeTaskReBuildCache", TaskDto.class);
            checkMethod.setAccessible(true);

            ItAssertions.expectKnownDefectException(
                    "TAP-14186",
                    "HazelcastTaskService.java:L1294 checkMergeTaskReBuildCache 未判空 taskDto.getAttrs() 导致局部缓存重建抛 NPE",
                    NullPointerException.class,
                    "Cannot invoke",
                    () -> {
                        try {
                            checkMethod.invoke(taskService, task);
                        } catch (java.lang.reflect.InvocationTargetException ite) {
                            if (ite.getCause() instanceof RuntimeException re) {
                                throw re;
                            }
                            throw new RuntimeException(ite.getCause());
                        }
                    });
        }
    }

    @Test
    @DisplayName("ENG-11-2-21: Mongo 外存物化视图全量+增量 CDC + HazelcastPreviewMergeNode 合法数据预览")
    void shouldSyncMaterializedViewWithExternalStorageCdcAndPreview() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng112_21");
            String mainColl = pair.table() + "_main";
            String subColl = pair.table() + "_sub";
            String tgtColl = pair.table() + "_mv_tgt";
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();
            registerExtraCleanups(h, src, tgt, mainColl, subColl, tgtColl);

            enablePreImage(src, mainColl);
            enablePreImage(src, subColl);

            src.collection(mainColl).insertOne(new Document("id", 1).append("name", "alice"));
            src.collection(subColl).insertOne(new Document("sub_id", 10).append("user_id", 1).append("city", "shanghai"));
            src.collection(subColl).insertOne(new Document("sub_id", 11).append("user_id", 1).append("city", "suzhou"));

            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-21-mv-and-preview",
                    pair.sourceSpec().id, mainColl,
                    pair.sourceSpec().id, subColl,
                    pair.targetSpec().id, tgtColl,
                    "id", "user_id", "items", true);
            MergeTableNode mergeNode = findMergeNode(task);
            mergeNode.setExternalStorageId(DEFAULT_EXT_STORAGE_ID);
            mergeNode.getMergeProperties().get(0).getChildren().get(0).setArrayKeys(List.of("sub_id"));

            String taskId = startMergeTask(h, pair, task,
                    Map.of("merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainColl, mainFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subColl, subFields()))));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                if (d1 == null) {
                    return false;
                }
                List<Document> items = d1.getList("items", Document.class);
                return items != null && items.size() == 2;
            }, "物化视图全量阶段应聚合 2 条子表元素至 items");

            // 增量新增第 3 条子表记录并删除第 1 条，验证物化视图外存 CDC 同步保真
            src.collection(subColl).insertOne(new Document("sub_id", 12).append("user_id", 1).append("city", "nanjing"));
            src.collection(subColl).deleteOne(Filters.eq("sub_id", 10));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                if (d1 == null) {
                    return false;
                }
                List<Document> items = d1.getList("items", Document.class);
                return items != null && items.size() == 2
                        && items.stream().noneMatch(it -> Integer.valueOf(10).equals(it.getInteger("sub_id")))
                        && items.stream().anyMatch(it -> Integer.valueOf(12).equals(it.getInteger("sub_id")));
            }, "物化视图 CDC 增量应准确反映子表新增 sub_id=12 且删除 sub_id=10");

            h.stopCleanly(taskId);

            // 验证 HazelcastPreviewMergeNode 在合法匹配主子数据下的内存预览合并输出
            TaskDto previewTask = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-21-preview",
                    pair.sourceSpec().id, mainColl,
                    pair.sourceSpec().id, subColl,
                    pair.targetSpec().id, tgtColl,
                    "id", "user_id", "profile", false);
            previewTask.setSyncType(TaskDto.SYNC_TYPE_TEST_RUN);
            MergeTableNode previewMergeNode = findMergeNode(previewTask);

            TestPreviewMergeNode previewNode = createPreviewNode(previewTask, previewMergeNode);
            previewNode.feedRecord("merge-main-src", new LinkedHashMap<>(Map.of("id", 1, "name", "alice")));
            previewNode.feedRecord("merge-sub-src", new LinkedHashMap<>(Map.of("sub_id", 11, "user_id", 1, "city", "suzhou")));

            List<Map<String, Object>> merged = previewNode.invokeMemoryMerge();
            assertEquals(1, merged.size(), "合法预览合并应产出 1 条主表结果");
            @SuppressWarnings("unchecked")
            Map<String, Object> profile = (Map<String, Object>) merged.get(0).get("profile");
            assertNotNull(profile, "预览结果应包含嵌套 profile");
            assertEquals("suzhou", profile.get("city"));
        }
    }

    @Test
    @DisplayName("ENG-11-2-22 (锁 TAP-14187): HazelcastPreviewMergeNode 打平未匹配子表 NPE 与 updateIntoArray 异常分支 ClassCastException")
    void shouldHandleUnmatchedFlatUpdateWriteAndArrayErrorInPreviewMergeAndLockNewDefect3() throws Exception {
        // 路径 1：打平 updateWrite (targetPath="") 且无匹配子表 -> childData == null -> parentMergeDatum.putAll(null) NPE
        TaskDto flatTask = TaskDtoBuilder.buildMergeTask(
                new ObjectId().toHexString(), "it-eng11-2-22-flat-null",
                new ObjectId().toHexString(), "main_t",
                new ObjectId().toHexString(), "sub_t",
                new ObjectId().toHexString(), "tgt_t",
                "id", "user_id", "", false);
        MergeTableNode flatMergeNode = findMergeNode(flatTask);
        TestPreviewMergeNode flatPreview = createPreviewNode(flatTask, flatMergeNode);
        flatPreview.feedRecord("merge-main-src", new LinkedHashMap<>(Map.of("id", 1, "name", "alice")));
        flatPreview.feedRecord("merge-sub-src", new LinkedHashMap<>(Map.of("sub_id", 99, "user_id", 999, "city", "unmatched")));

        // 路径 2：updateIntoArray 在 MapUtilV2.putValueInMap 抛异常时，catch 分支强转 (TapMapValue) 触发 ClassCastException
        TaskDto arrayTask = TaskDtoBuilder.buildMergeTask(
                new ObjectId().toHexString(), "it-eng11-2-22-array-cce",
                new ObjectId().toHexString(), "main_t",
                new ObjectId().toHexString(), "sub_t",
                new ObjectId().toHexString(), "tgt_t",
                "id", "user_id", "items.nested", true);
        MergeTableNode arrayMergeNode = findMergeNode(arrayTask);
        TestPreviewMergeNode arrayPreview = createPreviewNode(arrayTask, arrayMergeNode);
        // 主表 items 是标量字符串而非 Map，触发 putValueInMap("items.nested", ...) 进入 L178 catch 分支
        arrayPreview.feedRecord("merge-main-src", new LinkedHashMap<>(Map.of("id", 1, "name", "alice", "items", "scalar-conflict")));
        arrayPreview.feedRecord("merge-sub-src", new LinkedHashMap<>(Map.of("sub_id", 10, "user_id", 1, "city", "shanghai")));

        // 先验证路径 2 同样会命中 L179 的 ClassCastException（强转 HashMap 为 TapMapValue）
        Throwable arrayThrown = null;
        try {
            arrayPreview.invokeMemoryMerge();
        } catch (Throwable t) {
            arrayThrown = t;
        }
        Throwable finalArrayThrown = arrayThrown;

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14187",
                "HazelcastPreviewMergeNode.java:L155-L163 打平 updateWrite 未匹配子表抛 NPE；L178-L180 updateIntoArray catch 强转 TapMapValue 抛 ClassCastException",
                "TAP-14187",
                () -> {
                    // 断言 1：打平 updateWrite 未匹配子表时应优雅保留主表行而不抛 MemoryMergeException(NPE)
                    try {
                        List<Map<String, Object>> flatResult = flatPreview.invokeMemoryMerge();
                        assertEquals(1, flatResult.size(), "TAP-14187: 未匹配子表打平合并不应崩溃");
                    } catch (MemoryMergeException e) {
                        org.junit.jupiter.api.Assertions.fail(
                                "TAP-14187: 打平 updateWrite 未匹配子表时不应抛 MemoryMergeException(NPE): " + e.getCause(), e);
                    }
                    // 断言 2：updateIntoArray 路径冲突时应抛出 MemoryMergeException，严禁抛出 ClassCastException
                    assertFalse(finalArrayThrown instanceof ClassCastException,
                            "TAP-14187: updateIntoArray 异常处理不应抛出 ClassCastException，实际: " + finalArrayThrown);
                });
    }

    private static MergeTableNode findMergeNode(TaskDto task) {
        for (Node<?> node : task.getDag().getNodes()) {
            if (node instanceof MergeTableNode mtn) {
                return mtn;
            }
        }
        throw new IllegalStateException("Task DAG does not contain a MergeTableNode");
    }

    private static String replaceMongoDb(String uri, String newDb) {
        int queryIdx = uri.indexOf('?');
        String base = queryIdx >= 0 ? uri.substring(0, queryIdx) : uri;
        String query = queryIdx >= 0 ? uri.substring(queryIdx) : "";
        int schemeEnd = base.indexOf("://");
        int slashIdx = base.indexOf('/', schemeEnd + 3);
        if (slashIdx < 0) {
            return base + "/" + newDb + query;
        }
        return base.substring(0, slashIdx + 1) + newDb + query;
    }

    private static long totalDocumentsInDatabase(MongoDatabase db) {
        long total = 0L;
        for (String name : db.listCollectionNames()) {
            if (name.startsWith("system.")) {
                continue;
            }
            total += db.getCollection(name).countDocuments();
        }
        return total;
    }

    private static TapCodeException findTapCodeException(Throwable t) {
        Throwable cur = t;
        int depth = 0;
        while (cur != null && depth < 16) {
            if (cur instanceof TapCodeException tce) {
                return tce;
            }
            cur = cur.getCause();
            depth++;
        }
        return null;
    }

    private static TestPreviewMergeNode createPreviewNode(TaskDto taskDto, MergeTableNode mergeTableNode) throws Exception {
        ProcessorBaseContext ctx = ProcessorBaseContext.newBuilder()
                .withTaskDto(taskDto)
                .withNode(mergeTableNode)
                .build();
        TestPreviewMergeNode node = new TestPreviewMergeNode(ctx);
        node.initForTest(mergeTableNode);
        return node;
    }

    /**
     * 轻量测试子类：复用真实 {@link HazelcastPreviewMergeNode#initMergeCache()} 与
     * {@link HazelcastPreviewMergeNode#memoryMerge()} 逻辑，无需启动完整 Jet Preview 上下文。
     */
    private static final class TestPreviewMergeNode extends HazelcastPreviewMergeNode {
        TestPreviewMergeNode(ProcessorBaseContext processorBaseContext) {
            super(processorBaseContext);
        }

        void initForTest(MergeTableNode mergeTableNode) throws Exception {
            Field mergeNodeField = HazelcastPreviewMergeNode.class.getDeclaredField("mergeTableNode");
            mergeNodeField.setAccessible(true);
            mergeNodeField.set(this, mergeTableNode);

            Field resultVoField = HazelcastPreviewMergeNode.class.getDeclaredField("taskPreviewNodeMergeResultVO");
            resultVoField.setAccessible(true);
            resultVoField.set(this, TaskPreviewNodeMergeResultVO.create());

            initMergeCache();
        }

        @Override
        public boolean isRunning() {
            return true;
        }

        void feedRecord(String preNodeId, Map<String, Object> record) {
            TapInsertRecordEvent insertEvent = TapInsertRecordEvent.create().after(record);
            TapdataEvent tapdataEvent = new TapdataEvent();
            tapdataEvent.setTapEvent(insertEvent);
            tapdataEvent.setNodeIds(new ArrayList<>(List.of(preNodeId)));
            tryProcess(tapdataEvent, (e, r) -> {
            });
        }

        List<Map<String, Object>> invokeMemoryMerge() throws MemoryMergeException {
            return memoryMerge();
        }
    }
}
