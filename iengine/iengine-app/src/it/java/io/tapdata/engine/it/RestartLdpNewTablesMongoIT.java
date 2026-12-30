package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.flow.engine.V2.sharecdc.exception.ShareCdcReaderExCode_13;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.testsupport.ItAwait;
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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-04.5 MongoDB 停机加集合（ldpNewTables）与共享挖掘协同")
class RestartLdpNewTablesMongoIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithoutDbForge();
        Map<String, Object> shareCdcSetting = new LinkedHashMap<>();
        shareCdcSetting.put("_id", "setting-global-share-cdc-enable");
        shareCdcSetting.put("key", "global_share_cdc_enable");
        shareCdcSetting.put("value", "false");
        shareCdcSetting.put("default_value", "false");
        harness.tm().upsert("Settings", shareCdcSetting);
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-04.5-13 MongoDB 副本集手动选表停机加新集合重启：旧集合哨兵存活与新集合补全量入 Change Stream")
    void eng04_5_13_mongoManualStopAddNewCollectionsPreservesSentinels() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("ldp13");
        String prefix = "ldp13_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        List<String> oldCols = List.of(prefix + "_o1", prefix + "_o2", prefix + "_o3");
        List<String> newCols = List.of(prefix + "_n1", prefix + "_n2", prefix + "_n3");
        List<String> allCols = List.of(oldCols.get(0), oldCols.get(1), oldCols.get(2), newCols.get(0), newCols.get(1), newCols.get(2));
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "mgldp13-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.targetMongo(), allCols.toArray(new String[0])));
        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.sourceMongo(), allCols.toArray(new String[0])));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            for (String c : oldCols) {
                pair.sourceMongo().collection(c).insertOne(new Document("_id", 1).append("name", "init_" + c));
            }
            TaskDto task1 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-13-r1",
                    pair.sourceSpec().id, pair.targetSpec().id, oldCols);
            TaskDtoBuilder.configureTargetWrite(task1, "dropTable", "updateOrInsert", null, false, 1, false);
            Stage7ADynTableSupport.isolateSourceNodeId(task1, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task1);
            List<TaskFixture.TableModelSpec> oldSpecs = oldCols.stream()
                    .map(c -> TaskFixture.TableModelSpec.table(c, Stage7ADynTableSupport.mongoIntPkFields())).toList();
            TaskFixture.prepareCustom(harness.runtime(), task1, List.of(pair.sourceSpec(), pair.targetSpec()), Map.of(srcNodeId, oldSpecs));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task1);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            for (String c : oldCols) {
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), c, 1L, Duration.ofSeconds(45));
                pair.targetMongo().collection(c).insertOne(new Document("_id", -1).append("name", "sentinel_" + c));
            }
            harness.stopCleanly(taskId);

            // 抓取真实持久化 syncProgress
            Map<String, Object> savedTask = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
            @SuppressWarnings("unchecked")
            Map<String, Object> savedAttrs = new HashMap<>((Map<String, Object>) savedTask.getOrDefault("attrs", Map.of()));

            // 停机窗写入旧集合变更与新集合初始数据
            for (String c : oldCols) {
                pair.sourceMongo().collection(c).insertOne(new Document("_id", 2).append("name", "gap_" + c));
            }
            for (String c : newCols) {
                pair.sourceMongo().collection(c).insertOne(new Document("_id", 10).append("name", "snap_" + c));
            }

            TaskDto task2 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-13-r2",
                    pair.sourceSpec().id, pair.targetSpec().id, allCols);
            TaskDtoBuilder.configureTargetWrite(task2, "dropTable", "updateOrInsert", null, false, 1, false);
            TaskDtoBuilder.configureLdpNewTables(task2, newCols);
            Map<String, String> rel = new LinkedHashMap<>();
            for (String c : allCols) {
                rel.put(c, c);
            }
            Stage7ADynTableSupport.configureTargetTableNameRelation(task2, rel);
            task2.setAttrs(savedAttrs);
            Stage7ADynTableSupport.isolateSourceNodeId(task2, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task2);
            List<TaskFixture.TableModelSpec> allSpecs = allCols.stream()
                    .map(c -> TaskFixture.TableModelSpec.table(c, Stage7ADynTableSupport.mongoIntPkFields())).toList();
            TaskFixture.prepareCustom(harness.runtime(), task2, List.of(pair.sourceSpec(), pair.targetSpec()), Map.of(srcNodeId, allSpecs));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task2);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);

            for (String c : oldCols) {
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), c, 3L, Duration.ofSeconds(45));
                assertNotNull(pair.targetMongo().findFirstByField(c, "_id", -1), "旧集合哨兵文档必须 100% 存活: " + c);
                assertNotNull(pair.targetMongo().findFirstByField(c, "_id", 2), "停机窗旧集合变更必须零丢失: " + c);
            }
            for (String c : newCols) {
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), c, 1L, Duration.ofSeconds(45));
                pair.sourceMongo().collection(c).insertOne(new Document("_id", 11).append("name", "cdc_" + c));
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), c, 2L, Duration.ofSeconds(45));
            }
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.5-14 MongoDB 副本集修改正则停机扩容集合与二次停启 resumeToken 连续推进")
    void eng04_5_14_mongoExpandRegexAndSecondRestartAdvancesResumeToken() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("ldp14");
        String tag = pair.table().substring(Math.max(0, pair.table().length() - 6));
        String colA = "c_a_" + tag;
        String colB = "c_b_" + tag;
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "mgldp14-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.targetMongo(), colA, colB));
        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.sourceMongo(), colA, colB));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceMongo().collection(colA).insertOne(new Document("_id", 1).append("name", "a1"));
            TaskDto task1 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-14-r1",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(colA));
            TaskDtoBuilder.configureDynamicExpressionTable(task1, "^c_a_" + tag + ".*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task1, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task1);
            TaskFixture.prepareCustom(harness.runtime(), task1, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(colA, Stage7ADynTableSupport.mongoIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task1);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), colA, 1L, Duration.ofSeconds(45));
            harness.stopCleanly(taskId);

            // 停机修改正则并携带 ldpNewTables=[colB] 重启
            Map<String, Object> attrs1 = copyAttrs(taskId);
            pair.sourceMongo().collection(colB).insertOne(new Document("_id", 1).append("name", "b1"));
            TaskDto task2 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-14-r2",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(colA, colB));
            TaskDtoBuilder.configureDynamicExpressionTable(task2, "^c_(a|b)_" + tag + ".*", true, "All");
            TaskDtoBuilder.configureLdpNewTables(task2, List.of(colB));
            Stage7ADynTableSupport.configureTargetTableNameRelation(task2, Map.of(colA, colA, colB, colB));
            task2.setAttrs(attrs1);
            Stage7ADynTableSupport.isolateSourceNodeId(task2, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task2);
            TaskFixture.prepareCustom(harness.runtime(), task2, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(
                            TaskFixture.TableModelSpec.table(colA, Stage7ADynTableSupport.mongoIntPkFields()),
                            TaskFixture.TableModelSpec.table(colB, Stage7ADynTableSupport.mongoIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task2);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), colB, 1L, Duration.ofSeconds(45));
            pair.sourceMongo().collection(colA).insertOne(new Document("_id", 2).append("name", "a2"));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), colA, 2L, Duration.ofSeconds(45));
            pair.targetMongo().collection(colA).insertOne(new Document("_id", -1).append("name", "sa"));
            pair.targetMongo().collection(colB).insertOne(new Document("_id", -1).append("name", "sb"));
            EngineFeatureHarness.MongoStreamPosition posBefore =
                    EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId, srcNodeId, TaskDtoBuilder.TARGET_NODE_ID);
            harness.stopCleanly(taskId);

            // 二次停启（模拟 TM 进入 RUNNING 后已清除 ldpNewTables）
            Map<String, Object> attrs2 = copyAttrs(taskId);
            TaskDto task3 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-14-r3",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(colA, colB));
            TaskDtoBuilder.configureDynamicExpressionTable(task3, "^c_(a|b)_" + tag + ".*", true, "All");
            TaskDtoBuilder.configureTargetWrite(task3, "dropTable", "updateOrInsert", null, false, 1, false);
            task3.setAttrs(attrs2);
            Stage7ADynTableSupport.isolateSourceNodeId(task3, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task3);
            TaskFixture.prepareCustom(harness.runtime(), task3, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(
                            TaskFixture.TableModelSpec.table(colA, Stage7ADynTableSupport.mongoIntPkFields()),
                            TaskFixture.TableModelSpec.table(colB, Stage7ADynTableSupport.mongoIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task3);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);

            pair.sourceMongo().collection(colA).insertOne(new Document("_id", 3).append("name", "a3"));
            pair.sourceMongo().collection(colB).insertOne(new Document("_id", 2).append("name", "b2"));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), colA, 4L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), colB, 3L, Duration.ofSeconds(45));
            assertNotNull(pair.targetMongo().findFirstByField(colA, "_id", -1), "二次停启不得重扫 colA 清除哨兵");
            assertNotNull(pair.targetMongo().findFirstByField(colB, "_id", -1), "二次停启不得重扫 colB 清除哨兵");
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(250), () -> {
                EngineFeatureHarness.MongoStreamPosition posAfter =
                        EngineFeatureHarness.extractMongoStreamPosition(harness.tm(), taskId, srcNodeId, TaskDtoBuilder.TARGET_NODE_ID);
                return posBefore == null ? posAfter != null : (posAfter != null && posAfter.compareTo(posBefore) > 0);
            }, "二次停启后 MongoDB streamOffset resumeToken 必须持续前移");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.5-15 停机加表叠加共享挖掘（shareCdcEnable=true）触发 ensureShareCdcTablesReady 协同续传")
    void eng04_5_15_mongoShareCdcLdpNewTablesCallsEnsureTablesReady() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("ldp15");
        String prefix = "ldp15_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        List<String> oldCols = List.of(prefix + "_o1", prefix + "_o2", prefix + "_o3");
        List<String> newCols = List.of(prefix + "_n1", prefix + "_n2");
        List<String> allCols = List.of(oldCols.get(0), oldCols.get(1), oldCols.get(2), newCols.get(0), newCols.get(1));
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "mgldp15-src-" + taskId.substring(16);

        AtomicInteger ensureHits = new AtomicInteger(0);
        List<String> ensuredPayloads = new CopyOnWriteArrayList<>();
        harness.tm().registerCustomEndpoint("POST", "logcollector/ensureTables", (method, resource, query, body) -> {
            ensureHits.incrementAndGet();
            ensuredPayloads.add(new String(body, java.nio.charset.StandardCharsets.UTF_8));
            return "{\"code\":\"ok\",\"data\":{\"ready\":true}}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        });
        cleanup.register(() -> harness.tm().clearCustomEndpoints());
        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.targetMongo(), allCols.toArray(new String[0])));
        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.sourceMongo(), allCols.toArray(new String[0])));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            for (String c : allCols) {
                pair.sourceMongo().collection(c).insertOne(new Document("_id", 1).append("name", "init_" + c));
            }
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-15",
                    pair.sourceSpec().id, pair.targetSpec().id, allCols);
            TaskDtoBuilder.configureShareCdc(task, true, false);
            TaskDtoBuilder.configureLdpNewTables(task, newCols);
            Map<String, String> rel = new LinkedHashMap<>();
            for (String c : allCols) {
                rel.put(c, c);
            }
            Stage7ADynTableSupport.configureTargetTableNameRelation(task, rel);
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            List<TaskFixture.TableModelSpec> allSpecs = allCols.stream()
                    .map(c -> TaskFixture.TableModelSpec.table(c, Stage7ADynTableSupport.mongoIntPkFields())).toList();
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()), Map.of(srcNodeId, allSpecs));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> ensureHits.get() >= 1,
                    "共享挖掘停机加表必须调用 logcollector/ensureTables");
            String payloadJoined = String.join("\n", ensuredPayloads);
            assertTrue(payloadJoined.contains(newCols.get(0)) && payloadJoined.contains(newCols.get(1)),
                    "ensureTables 请求体必须包含新增集合，实际=" + payloadJoined);
            assertTrue(payloadJoined.contains("\"waitReady\":true"),
                    "ensureTables 请求体必须包含 waitReady=true，实际=" + payloadJoined);

            // OSS 开源版无商业版 ShareCdc 模块，ensureTables 成功后 ShareCdcFactory 按设计报 33001 且拒绝静默降级普通 CDC
            harness.awaitTaskError(taskId, 60);
            String errors = String.valueOf(harness.awaitErrorEvents(taskId, Duration.ofSeconds(15)));
            assertTrue(errors.contains(io.tapdata.error.EngineExCode_33.UNABLE_SUPPORT_FUNCTION_EXCEPTION),
                    "OSS 装配下共享挖掘必须报 33001 且拒绝静默降级，实际=" + errors);
            harness.stopIfRunning(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.5-16 共享挖掘停机加表 ensureShareCdcTablesReady 失败时 enforceShareCdc 回落与硬拦截对照")
    void eng04_5_16_mongoShareCdcEnsureFailureFallbackVsEnforce() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("ldp16");
        String prefix = "ldp16_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String fbCol = prefix + "_fb";
        String enfCol = prefix + "_enf";
        String fbTaskId = harness.newObjectIdHex();
        String enfTaskId = harness.newObjectIdHex();
        String fbSrcNode = "mgldp16-fb-" + fbTaskId.substring(16);
        String enfSrcNode = "mgldp16-enf-" + enfTaskId.substring(16);

        cleanup.register(() -> harness.tm().clearHttpFaults());
        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.targetMongo(), fbCol, enfCol));
        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.sourceMongo(), fbCol, enfCol));
        cleanup.register(() -> harness.stopIfRunning(enfTaskId));
        cleanup.register(() -> harness.stopIfRunning(fbTaskId));

        Throwable primary = null;
        try {
            pair.sourceMongo().collection(fbCol).insertOne(new Document("_id", 1).append("name", "fb_init"));
            pair.sourceMongo().collection(enfCol).insertOne(new Document("_id", 1).append("name", "enf_init"));
            harness.tm().injectHttpFault(ConnectorConstant.LOG_COLLECTOR_ENSURE_TABLES, 400, 100_000);

            // 1. enforceShareCdc=false 回落普通 CDC 继续同步新旧集合
            TaskDto fbTask = TaskDtoBuilder.buildMigrateTask(fbTaskId, "it-eng045-16-fb",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(fbCol));
            TaskDtoBuilder.configureShareCdc(fbTask, true, false);
            TaskDtoBuilder.configureLdpNewTables(fbTask, List.of(fbCol));
            Stage7ADynTableSupport.configureTargetTableNameRelation(fbTask, Map.of(fbCol, fbCol));
            Stage7ADynTableSupport.isolateSourceNodeId(fbTask, fbSrcNode);
            Stage7ADynTableSupport.stampTaskForMetrics(fbTask);
            TaskFixture.prepareCustom(harness.runtime(), fbTask, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(fbSrcNode, List.of(TaskFixture.TableModelSpec.table(fbCol, Stage7ADynTableSupport.mongoIntPkFields()))));
            harness.trackTask(fbTaskId);
            harness.runtime().submitTask(fbTask);
            harness.runtime().awaitTaskStatus(fbTaskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(fbTaskId, "CDC", 120);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), fbCol, 1L, Duration.ofSeconds(60));
            // 等待 ensureTables HTTP 400 重试耗尽并真正回落普通 CDC Change Stream 就绪后再写入增量文档
            ItAwait.awaitUntil(Duration.ofSeconds(90), Duration.ofMillis(300),
                    () -> Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), fbTaskId)
                            .contains("Starting incremental sync using database log parser"),
                    "enforceShareCdc=false 应在 ensureTables 400 重试耗尽后回落普通 CDC 并启动 Change Stream");
            pair.sourceMongo().collection(fbCol).insertOne(new Document("_id", 2).append("name", "fb_cdc"));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), fbCol, 2L, Duration.ofSeconds(60));
            harness.stopCleanly(fbTaskId);

            // 2. enforceShareCdc=true 硬拦截报 ShareCdcReaderExCode_13.UNKNOWN_ERROR (13001)
            TaskDto enfTask = TaskDtoBuilder.buildMigrateTask(enfTaskId, "it-eng045-16-enf",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(enfCol));
            TaskDtoBuilder.configureShareCdc(enfTask, true, true);
            TaskDtoBuilder.configureLdpNewTables(enfTask, List.of(enfCol));
            Stage7ADynTableSupport.configureTargetTableNameRelation(enfTask, Map.of(enfCol, enfCol));
            Stage7ADynTableSupport.isolateSourceNodeId(enfTask, enfSrcNode);
            Stage7ADynTableSupport.stampTaskForMetrics(enfTask);
            TaskFixture.prepareCustom(harness.runtime(), enfTask, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(enfSrcNode, List.of(TaskFixture.TableModelSpec.table(enfCol, Stage7ADynTableSupport.mongoIntPkFields()))));
            harness.trackTask(enfTaskId);
            harness.runtime().submitTask(enfTask);
            harness.awaitTaskError(enfTaskId, 90);
            String errors = String.valueOf(harness.awaitErrorEvents(enfTaskId, Duration.ofSeconds(15)));
            assertTrue(errors.contains(ShareCdcReaderExCode_13.UNKNOWN_ERROR),
                    "enforceShareCdc=true 时必须报 13001，实际=" + errors);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> copyAttrs(String taskId) {
        Map<String, Object> doc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
        if (doc == null || !(doc.get("attrs") instanceof Map<?, ?> m)) {
            return new HashMap<>();
        }
        return new HashMap<>((Map<String, Object>) m);
    }
}
