package com.tapdata.tm.task.service;

import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.MetadataTransformerDto;
import com.tapdata.tm.commons.schema.MetadataTransformerItemDto;
import com.tapdata.tm.commons.schema.TransformerWsMessageResult;
import com.tapdata.tm.commons.task.dto.Message;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.schedule.TransformerSchedule;
import com.tapdata.tm.transform.service.MetadataTransformerService;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.TmMongoL1;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * TM-02.6（tapdata/tapdata-baseit#12，PR 改动触发，L1 真 Mongo 4 条原子用例）：
 * MetadataTransformerService#updateVersion 幂等与 stageId 隔离、TransformerSchedule#error 超时方向缺陷、
 * TransformerSchedule#completeJsTransformer 兜底触发与节点遗漏/提前 return 边界、
 * persistTransformResult 旧项清理/错误清零哈希与字符串 $lte 字典序比较缺陷。
 */
@TmMongoL1
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("TM-02.6 推演版本控制、兜底调度与持久化边界（L1 真 Mongo）")
class TransformScheduleAndPersistenceMongoIT extends AbstractTmIntegrationTest {

    private static final String COLL_METADATA_TRANSFORMER = "MetadataTransformer";
    private static final String COLL_METADATA_TRANSFORMER_ITEM = "MetadataTransformerItem";
    private static final String LOCK_TRANSFORM_RETRY = "task_transform_retry";
    private static final String MYSQL_EXPRESSION = """
            {
              "bigint": {"to": "TapNumber"},
              "varchar($byte)": {"byte": 65535, "to": "TapString"}
            }
            """;

    @Autowired
    private MetadataTransformerService metadataTransformerService;

    @Autowired
    private TransformSchemaService transformSchemaService;

    @Autowired
    private TransformerSchedule transformerSchedule;

    @Autowired
    private TaskService taskService;

    private MultiTenantAuthFixture.Identity adminId;
    private String dbType;
    private ObjectId srcConnId;
    private ObjectId tgtConnId;
    private final List<String> trackedDataFlowIds = new ArrayList<>();

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        // 占住后台 @Scheduled 锁，避免 5s 周期线程与测试显式调用产生竞态
        holdScheduleLock(LOCK_TRANSFORM_RETRY, 30_000L);
        adminId = auth.admin("tm026l1-" + shortId());
        dbType = "MysqlTr_" + shortId();
        String pdkHash = "pdk-tr-" + shortId();
        ObjectId dbTypeId = seed.seedDatabaseType("mysql-tr-" + shortId(), pdkHash, dbType, MYSQL_EXPRESSION);
        mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).updateOne(
                new Document("_id", dbTypeId), new Document("$set", new Document("scope", "public")));
        seed.evictAllCaches();
        srcConnId = seed.seedConnection(seed.uniqueName("tr-src"), dbType, pdkHash, Map.of(), adminId.user());
        tgtConnId = seed.seedConnection(seed.uniqueName("tr-tgt"), dbType, pdkHash, Map.of(), adminId.user());
        seedDatabaseMeta(srcConnId);
        seedDatabaseMeta(tgtConnId);
    }

    @AfterEach
    void tearDownExtras() {
        for (String flowId : trackedDataFlowIds) {
            mongoTemplate.getCollection(COLL_METADATA_TRANSFORMER).deleteMany(new Document("dataFlowId", flowId));
            mongoTemplate.getCollection(COLL_METADATA_TRANSFORMER_ITEM).deleteMany(new Document("dataFlowId", flowId));
        }
        trackedDataFlowIds.clear();
        seed.clearScheduleLock(LOCK_TRANSFORM_RETRY);
    }

    // ==================== TM-02.6-01 ====================

    @Test
    @DisplayName("TM-02.6-01 MetadataTransformerService#updateVersion 幂等 Upsert 与多目标 stageId 隔离")
    void tm02_6_01_updateVersionIdempotentUpsertAndMultiTargetStageIsolation() {
        String flowId = new ObjectId().toHexString();
        trackedDataFlowIds.add(flowId);

        // 1. 同一 (dataFlowId, stageId) 多次调用 updateVersion -> 仅保留 1 条文档并更新为最新 version
        metadataTransformerService.updateVersion(flowId, "stage-A", "1001");
        metadataTransformerService.updateVersion(flowId, "stage-A", "1002");
        metadataTransformerService.updateVersion(flowId, "stage-A", "1003");

        List<Document> stageADocs = mongoTemplate.getCollection(COLL_METADATA_TRANSFORMER)
                .find(new Document("dataFlowId", flowId).append("stageId", "stage-A"))
                .into(new ArrayList<>());
        assertEquals(1, stageADocs.size(), "同一 (dataFlowId, stageId) 多次 updateVersion 必须幂等只保留 1 条文档");
        assertEquals("1003", stageADocs.get(0).getString("version"));

        // 2. 多目标任务通过真实 getTransformParam -> updateTransformerVersions 按各自 stageId 独立维护版本号
        ObjectId multiTargetTaskId = seedMultiTargetTask("tm02601-multi");
        trackedDataFlowIds.add(multiTargetTaskId.toHexString());
        TaskDto taskDto = taskService.findById(multiTargetTaskId, adminId.user());

        var param1 = transformSchemaService.getTransformParam(taskDto, adminId.user());
        String v1 = param1.getOptions().getUuid();
        assertNotNull(v1);

        // 单独推进 tgt-1 的版本，确认 tgt-2 不受覆盖
        metadataTransformerService.updateVersion(multiTargetTaskId.toHexString(), "tgt-1", "9999999999999");

        Document tgt1Doc = mongoTemplate.getCollection(COLL_METADATA_TRANSFORMER)
                .find(new Document("dataFlowId", multiTargetTaskId.toHexString()).append("stageId", "tgt-1")).first();
        Document tgt2Doc = mongoTemplate.getCollection(COLL_METADATA_TRANSFORMER)
                .find(new Document("dataFlowId", multiTargetTaskId.toHexString()).append("stageId", "tgt-2")).first();

        assertNotNull(tgt1Doc);
        assertNotNull(tgt2Doc);
        assertEquals("9999999999999", tgt1Doc.getString("version"), "tgt-1 应独立更新为新版本");
        assertEquals(v1, tgt2Doc.getString("version"), "tgt-2 版本号必须保持独立不被 tgt-1 覆盖");
    }

    // ==================== TM-02.6-02 ====================

    @Test
    @DisplayName("TM-02.6-02 TransformerSchedule#error 超时判定方向缺陷验证（pingTime.gte 误伤活跃记录）")
    void tm02_6_02_transformerScheduleErrorInvertedTimeoutDirectionDefect() {
        long now = System.currentTimeMillis();
        String activeFlowId = new ObjectId().toHexString();
        String staleFlowId = new ObjectId().toHexString();
        trackedDataFlowIds.add(activeFlowId);
        trackedDataFlowIds.add(staleFlowId);

        ObjectId activeId = seedTransformerRecord(activeFlowId, "stage-active", MetadataTransformerDto.StatusEnum.running.name(), now - 1_000L);
        ObjectId staleId = seedTransformerRecord(staleFlowId, "stage-stale", MetadataTransformerDto.StatusEnum.running.name(), now - 30_000L);

        transformerSchedule.error();

        String activeStatus = seed.findDocById(COLL_METADATA_TRANSFORMER, activeId).getString("status");
        String staleStatus = seed.findDocById(COLL_METADATA_TRANSFORMER, staleId).getString("status");

        // 前置哨兵：确认定时方法确实扫描并修改了库中状态
        assertTrue(MetadataTransformerDto.StatusEnum.error.name().equals(activeStatus)
                        || MetadataTransformerDto.StatusEnum.error.name().equals(staleStatus),
                "前置哨兵：TransformerSchedule#error 必须真实执行 MongoDB 状态更新");

        // 真生产缺陷（TM-DEF-60）：TransformerSchedule#error:L63 误用 pingTime.gte(now - 12000)，
        // 把正常心跳中的活跃记录误改为 error，而真正超时 30s 的记录反而继续保持 running
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#12/TM-DEF-60",
                "TransformerSchedule#error:L63 比较方向写反（误用 .gte(now-12000)），误将活跃记录标为 error 且漏判超时记录",
                "活跃推演记录必须保持 running",
                () -> {
                    assertEquals(MetadataTransformerDto.StatusEnum.running.name(), activeStatus,
                            "活跃推演记录必须保持 running，但实际被改成了 " + activeStatus);
                    assertEquals(MetadataTransformerDto.StatusEnum.error.name(), staleStatus,
                            "超时 30s 的推演记录必须转为 error，但实际仍为 " + staleStatus);
                });
    }

    // ==================== TM-02.6-03 ====================

    @Test
    @DisplayName("TM-02.6-03 TransformerSchedule#completeJsTransformer 兜底触发与 L141 遗漏节点 / L155 提前 return 边界")
    void tm02_6_03_completeJsTransformerFallbackAndMissedNodesOrEarlyReturnDefects() {
        seedSourceTableMeta(srcConnId, "orders");
        long now = System.currentTimeMillis();

        // 1. 合法兜底路径：超时 45s 的 js_processor 同步任务 + 1 张表超时 45s 的 migrate_js_processor 任务应被兜底推演置 transformed=true；
        //    而 500 张表（需要 200*500=100s）仅过去 45s 的 migrate_js_processor 不应提前触发
        ObjectId syncJsTaskId = seedJsSyncTask("tm02603-sync-js", "js_processor", String.valueOf(now - 45_000L));
        ObjectId migJsDueTaskId = seedJsMigrateTask("tm02603-mig-due", "migrate_js_processor",
                Collections.singletonList("orders"), String.valueOf(now - 45_000L));
        List<String> manyTables = new ArrayList<>();
        for (int i = 0; i < 500; i++) {
            manyTables.add("t_" + i);
        }
        ObjectId migJsNotDueTaskId = seedJsMigrateTask("tm02603-mig-notdue", "migrate_js_processor",
                manyTables, String.valueOf(now - 45_000L));

        // 同时播种 standard_js_processor 与 python_processor 超时任务（验证 L141 遗漏缺陷）
        ObjectId stdJsTaskId = seedJsSyncTask("tm02603-std-js", "standard_js_processor", String.valueOf(now - 45_000L));
        ObjectId pyTaskId = seedJsSyncTask("tm02603-py", "python_processor", String.valueOf(now - 45_000L));

        transformerSchedule.completeJsTransformer();

        assertEquals(Boolean.TRUE, seed.findTaskDoc(syncJsTaskId).getBoolean("transformed"),
                "超时 45s 的 js_processor 同步任务必须被兜底推演完成");
        assertEquals(Boolean.TRUE, seed.findTaskDoc(migJsDueTaskId).getBoolean("transformed"),
                "满足 200*tableSize 超时阈值的 migrate_js_processor 任务必须被兜底推演完成");
        assertNotEquals(Boolean.TRUE, seed.findTaskDoc(migJsNotDueTaskId).getBoolean("transformed"),
                "500 表需要 100s 等待窗口，仅过 45s 的迁移任务不得提前兜底");

        // 真生产缺陷（TM-DEF-61）：L141 查询条件仅含 migrate_js_processor/js_processor，遗漏 standard_*/python 节点
        Boolean stdTransformed = seed.findTaskDoc(stdJsTaskId).getBoolean("transformed");
        Boolean pyTransformed = seed.findTaskDoc(pyTaskId).getBoolean("transformed");
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#12/TM-DEF-61",
                "TransformerSchedule#completeJsTransformer:L141 查询条件仅包含 js_processor/migrate_js_processor，遗漏 standard_*/python 节点",
                "standard_js_processor",
                () -> {
                    assertEquals(Boolean.TRUE, stdTransformed, "standard_js_processor 超时任务应被兜底推演完成");
                    assertEquals(Boolean.TRUE, pyTransformed, "python_processor 超时任务应被兜底推演完成");
                });

        // 2. 真生产缺陷（TM-DEF-62）：L155 遇到无 sourceNode 的迁移任务直接 return 中断整个循环，阻断排在后面的合法任务兜底
        // 先插入空 sourceNode 的迁移任务（_id 更小确保排在前面），再插入合法 js_processor 任务
        ObjectId brokenMigTaskId = seedBrokenMigrateTaskWithoutSource("tm02603-empty-src", String.valueOf(now - 50_000L));
        ObjectId victimSyncJsTaskId = seedJsSyncTask("tm02603-victim-js", "js_processor", String.valueOf(now - 45_000L));

        transformerSchedule.completeJsTransformer();

        assertNotNull(seed.findTaskDoc(brokenMigTaskId), "前置哨兵：空 sourceNode 迁移任务存在于库中");
        Boolean victimTransformed = seed.findTaskDoc(victimSyncJsTaskId).getBoolean("transformed");
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#12/TM-DEF-62",
                "TransformerSchedule#completeJsTransformer:L155 空 sourceNode 误用 return 而非 continue，中断后续合法任务兜底",
                "后续合法任务不应被空 sourceNode 迁移任务中断",
                () -> assertEquals(Boolean.TRUE, victimTransformed,
                        "后续合法任务不应被空 sourceNode 迁移任务中断，必须完成兜底推演"));
    }

    // ==================== TM-02.6-04 ====================

    @Test
    @DisplayName("TM-02.6-04 persistTransformResult 清理旧项、错误清零哈希与 $lte 字符串字典序比较边界")
    void tm02_6_04_persistTransformResultCleansOldItemsClearsHashOnErrorAndLexicographicalLteDefect() {
        // 1. 清理旧 MetadataTransformerItem + 正常结果更新 transformed=true
        ObjectId taskId = seedSimpleSyncTask("tm02604-persist", "1000000000001", 987654, false);
        trackedDataFlowIds.add(taskId.toHexString());

        // 预插旧 uuid 的 MetadataTransformerItem
        ObjectId staleItemId = new ObjectId();
        mongoTemplate.getCollection(COLL_METADATA_TRANSFORMER_ITEM).insertOne(new Document("_id", staleItemId)
                .append("dataFlowId", taskId.toHexString())
                .append("uuid", "1000000000001")
                .append("sourceNodeId", "src-node")
                .append("sinkNodeId", "tgt-node")
                .append("sourceObjectName", "old_tbl")
                .append("sinkObjectName", "old_tbl"));

        MetadataTransformerItemDto newItem = new MetadataTransformerItemDto();
        newItem.setDataFlowId(taskId.toHexString());
        newItem.setUuid("1000000000002");
        newItem.setSourceNodeId("src-node");
        newItem.setSinkNodeId("tgt-node");
        newItem.setSourceObjectName("orders");
        newItem.setSinkObjectName("orders");

        MetadataInstancesDto virtualMeta = buildVirtualMeta(taskId, "tgt-node", "orders", "col_v2");

        TransformerWsMessageResult errResult = new TransformerWsMessageResult();
        errResult.setTaskId(taskId.toHexString());
        errResult.setTransformUuid("1000000000002");
        // 非空 transformSchema 错误 map -> 触发 L989 transformDagHash 置 0 且仍执行 persistMetadataChanges
        errResult.setTransformSchema(Map.of(taskId.toHexString(),
                Collections.singletonList(new Message("error", "deduce warning", null, null))));
        errResult.setBatchInsertMetaDataList(new ArrayList<>(List.of(virtualMeta)));
        errResult.setUpsertItems(Collections.singletonList(newItem));

        transformSchemaService.transformerResult(adminId.user(), errResult, false);

        // 旧 uuid 项必须被清理，新 uuid 项保留
        List<Document> items = mongoTemplate.getCollection(COLL_METADATA_TRANSFORMER_ITEM)
                .find(new Document("dataFlowId", taskId.toHexString()))
                .into(new ArrayList<>());
        assertEquals(1, items.size(), "同 dataFlowId 且 uuid != newUuid 的旧 MetadataTransformerItem 必须被删除");
        assertEquals("1000000000002", items.get(0).getString("uuid"));

        // 非空错误 map 仍执行 persistMetadataChanges 落盘虚拟模型，且将 transformDagHash 置 0
        Document savedMeta = mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .find(new Document("qualified_name", virtualMeta.getQualifiedName())).first();
        assertNotNull(savedMeta, "非空 transformSchema 错误 map 仍应执行 persistMetadataChanges");
        Document taskAfterErr = seed.findTaskDoc(taskId);
        assertEquals(0, taskAfterErr.getInteger("transformDagHash"), "非空 transformSchema 错误必须将 transformDagHash 置为 0");
        assertEquals(Boolean.TRUE, taskAfterErr.getBoolean("transformed"));
        assertEquals("1000000000002", taskAfterErr.getString("transformUuid"));

        // 2. 真生产缺陷（TM-DEF-63）：MongoDB $lte 对字符串 transformUuid 做字典序比较，
        //    "999999999999"(12位) 字典序大于 "1000000000000"(13位)，尽管数值 1000000000000 > 999999999999 却无法置 transformed=true
        ObjectId crossDigitTaskId = seedSimpleSyncTask("tm02604-lex", "999999999999", 111, false);
        TransformerWsMessageResult crossDigitResult = new TransformerWsMessageResult();
        crossDigitResult.setTaskId(crossDigitTaskId.toHexString());
        crossDigitResult.setTransformUuid("1000000000000");

        transformSchemaService.transformerResult(adminId.user(), crossDigitResult, false);

        Document afterCrossDigit = seed.findTaskDoc(crossDigitTaskId);
        assertEquals("999999999999", afterCrossDigit.getString("transformUuid"),
                "前置哨兵：跨位数版本被 L1021 字符串 $lte 字典序拒绝后 transformUuid 仍停留在旧值");

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#12/TM-DEF-63",
                "TransformSchemaService#persistTransformResult:L1021 MongoDB $lte 对字符串 transformUuid 按字典序比较，跨位数新版本 1000000000000 无法覆盖 999999999999",
                "跨位数更大版本号",
                () -> {
                    assertEquals(Boolean.TRUE, afterCrossDigit.getBoolean("transformed"),
                            "跨位数更大版本号 1000000000000 > 999999999999 必须将 transformed 置为 true");
                    assertEquals("1000000000000", afterCrossDigit.getString("transformUuid"));
                });
    }

    private ObjectId seedMultiTargetTask(String prefix) {
        Document src = new Document("id", "src-1").append("type", "table").append("name", "src")
                .append("connectionId", srcConnId.toHexString()).append("databaseType", dbType).append("tableName", "orders");
        Document tgt1 = new Document("id", "tgt-1").append("type", "table").append("name", "tgt1")
                .append("connectionId", tgtConnId.toHexString()).append("databaseType", dbType).append("tableName", "orders_1");
        Document tgt2 = new Document("id", "tgt-2").append("type", "table").append("name", "tgt2")
                .append("connectionId", tgtConnId.toHexString()).append("databaseType", dbType).append("tableName", "orders_2");
        Document dag = new Document("nodes", Arrays.asList(src, tgt1, tgt2))
                .append("edges", Arrays.asList(
                        new Document("source", "src-1").append("target", "tgt-1"),
                        new Document("source", "src-1").append("target", "tgt-2")));
        return seed.seedTask(new Document()
                .append("name", seed.uniqueName(prefix))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("dag", dag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
    }

    private ObjectId seedTransformerRecord(String dataFlowId, String stageId, String status, long pingTime) {
        ObjectId id = new ObjectId();
        mongoTemplate.getCollection(COLL_METADATA_TRANSFORMER).insertOne(new Document("_id", id)
                .append("dataFlowId", dataFlowId)
                .append("stageId", stageId)
                .append("status", status)
                .append("pingTime", pingTime)
                .append("beginTimestamp", 1000)
                .append("finished", 1)
                .append("total", 2)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        seed.track(COLL_METADATA_TRANSFORMER, id);
        return id;
    }

    private ObjectId seedJsSyncTask(String prefix, String jsNodeType, String transformUuid) {
        Document src = new Document("id", "src-node").append("type", "table").append("name", "orders")
                .append("connectionId", srcConnId.toHexString()).append("databaseType", dbType).append("tableName", "orders");
        Document js = new Document("id", "js-node").append("type", jsNodeType).append("name", "js")
                .append("script", "function process(r){ return r; }");
        Document tgt = new Document("id", "tgt-node").append("type", "table").append("name", "orders_out")
                .append("connectionId", tgtConnId.toHexString()).append("databaseType", dbType).append("tableName", "orders_out");
        Document dag = new Document("nodes", Arrays.asList(src, js, tgt))
                .append("edges", Arrays.asList(
                        new Document("source", "src-node").append("target", "js-node"),
                        new Document("source", "js-node").append("target", "tgt-node")));
        return seed.seedTask(new Document()
                .append("name", seed.uniqueName(prefix))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("transformed", false)
                .append("transformUuid", transformUuid)
                .append("transformTaskId", new ObjectId().toHexString())
                .append("dag", dag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
    }

    private ObjectId seedJsMigrateTask(String prefix, String jsNodeType, List<String> tables, String transformUuid) {
        Document src = new Document("id", "src-node").append("type", "database").append("name", "src-db")
                .append("connectionId", srcConnId.toHexString()).append("databaseType", dbType)
                .append("migrateTableSelectType", "custom").append("tableNames", tables);
        Document js = new Document("id", "js-node").append("type", jsNodeType).append("name", "js")
                .append("script", "function process(r){ return r; }");
        Document tgt = new Document("id", "tgt-node").append("type", "database").append("name", "tgt-db")
                .append("connectionId", tgtConnId.toHexString()).append("databaseType", dbType);
        Document dag = new Document("nodes", Arrays.asList(src, js, tgt))
                .append("edges", Arrays.asList(
                        new Document("source", "src-node").append("target", "js-node"),
                        new Document("source", "js-node").append("target", "tgt-node")));
        return seed.seedTask(new Document()
                .append("name", seed.uniqueName(prefix))
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("transformed", false)
                .append("transformUuid", transformUuid)
                .append("transformTaskId", new ObjectId().toHexString())
                .append("dag", dag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
    }

    private ObjectId seedBrokenMigrateTaskWithoutSource(String prefix, String transformUuid) {
        // 仅含 migrate_js_processor -> target(database)，无源 DatabaseNode，使得 dag.getSourceNode() 为空
        Document js = new Document("id", "js-orphan").append("type", "migrate_js_processor").append("name", "js-orphan")
                .append("script", "function process(r){ return r; }");
        Document tgt = new Document("id", "tgt-orphan").append("type", "database").append("name", "tgt-orphan")
                .append("connectionId", tgtConnId.toHexString()).append("databaseType", dbType);
        Document dag = new Document("nodes", Arrays.asList(js, tgt))
                .append("edges", Collections.singletonList(new Document("source", "js-orphan").append("target", "tgt-orphan")));
        return seed.seedTask(new Document()
                .append("name", seed.uniqueName(prefix))
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("transformed", false)
                .append("transformUuid", transformUuid)
                .append("dag", dag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
    }

    private ObjectId seedSimpleSyncTask(String prefix, String transformUuid, int hash, boolean transformed) {
        Document src = new Document("id", "src-node").append("type", "table").append("name", "orders")
                .append("connectionId", srcConnId.toHexString()).append("databaseType", dbType).append("tableName", "orders");
        Document tgt = new Document("id", "tgt-node").append("type", "table").append("name", "orders")
                .append("connectionId", tgtConnId.toHexString()).append("databaseType", dbType).append("tableName", "orders");
        Document dag = new Document("nodes", Arrays.asList(src, tgt))
                .append("edges", Collections.singletonList(new Document("source", "src-node").append("target", "tgt-node")));
        return seed.seedTask(new Document()
                .append("name", seed.uniqueName(prefix))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("transformed", transformed)
                .append("transformUuid", transformUuid)
                .append("transformDagHash", hash)
                .append("dag", dag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
    }

    private MetadataInstancesDto buildVirtualMeta(ObjectId taskId, String nodeId, String tableName, String extraField) {
        MetadataInstancesDto dto = new MetadataInstancesDto();
        dto.setTaskId(taskId.toHexString());
        dto.setNodeId(nodeId);
        dto.setName(tableName);
        dto.setOriginalName(tableName);
        dto.setAncestorsName(tableName);
        dto.setMetaType("table");
        dto.setSourceType("VIRTUAL");
        dto.setQualifiedName("T_" + dbType + "_" + tableName + "_" + tgtConnId.toHexString() + "_" + taskId.toHexString());
        dto.setLastUpdate(System.currentTimeMillis());
        Field f = new Field();
        f.setFieldName(extraField);
        f.setOriginalFieldName(extraField);
        f.setDataType("varchar(64)");
        f.setColumnPosition(1);
        dto.setFields(Collections.singletonList(f));
        return dto;
    }

    private void seedDatabaseMeta(ObjectId connId) {
        ObjectId id = new ObjectId();
        Document connDoc = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        String connName = connDoc.getString("name");
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(new Document("_id", id)
                .append("original_name", connName)
                .append("name", connName)
                .append("meta_type", "database")
                .append("sourceType", "SOURCE")
                .append("qualified_name", "D_" + dbType + "_" + connName + "_" + connId.toHexString())
                .append("source", new Document("_id", connId.toHexString()).append("name", connName).append("database_type", dbType))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date()));
        seed.track(TmTestData.COLL_METADATA_INSTANCES, id);
    }

    private void seedSourceTableMeta(ObjectId connId, String tableName) {
        ObjectId id = new ObjectId();
        Document connDoc = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        String connName = connDoc.getString("name");
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(new Document("_id", id)
                .append("original_name", tableName)
                .append("name", tableName)
                .append("ancestorsName", tableName)
                .append("meta_type", "table")
                .append("sourceType", "SOURCE")
                .append("qualified_name", "T_" + dbType + "_" + connName + "_" + tableName + "_" + connId.toHexString())
                .append("source", new Document("_id", connId.toHexString()).append("name", connName).append("database_type", dbType))
                .append("fields", List.of(
                        new Document("field_name", "id").append("original_field_name", "id")
                                .append("previousFieldName", "id").append("data_type", "bigint")
                                .append("primary_key_position", 1).append("primaryKey", true).append("columnPosition", 1)))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date()));
        seed.track(TmTestData.COLL_METADATA_INSTANCES, id);
    }

    private void holdScheduleLock(String lockName, long millis) {
        Date now = new Date();
        Date until = new Date(now.getTime() + millis);
        mongoTemplate.getCollection(TmTestData.COLL_SCHEDULE_LOCK).deleteMany(new Document("_id", lockName));
        mongoTemplate.getCollection(TmTestData.COLL_SCHEDULE_LOCK).insertOne(new Document("_id", lockName)
                .append("lockUntil", until)
                .append("lockedAt", now)
                .append("lockedBy", "it-test-guard"));
    }

    private static String shortId() {
        return new ObjectId().toHexString().substring(16);
    }
}
