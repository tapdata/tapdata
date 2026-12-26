package com.tapdata.tm.task.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.HuaweiDrsKafkaConvertorNode;
import com.tapdata.tm.commons.dag.process.JsProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateJsProcessorNode;
import com.tapdata.tm.commons.dag.process.script.py.MigratePyProcessNode;
import com.tapdata.tm.commons.dag.process.script.py.PyProcessNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.MetadataTransformerDto;
import com.tapdata.tm.commons.schema.TransformerWsMessageDto;
import com.tapdata.tm.commons.schema.TransformerWsMessageResult;
import com.tapdata.tm.commons.schema.bean.SourceDto;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.Message;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.commons.util.MetaDataBuilderUtils;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.lock.constant.LockType;
import com.tapdata.tm.lock.service.LockService;
import com.tapdata.tm.schedule.TransformerSchedule;
import com.tapdata.tm.utils.GZIPUtil;
import com.tapdata.tm.ws.dto.TransformCache;
import com.tapdata.tm.ws.dto.WebSocketInfo;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
import com.tapdata.tm.ws.enums.MessageType;
import com.tapdata.tm.ws.handler.TransformerStatusPushHandler;
import io.tapdata.entity.schema.type.TapDate;
import io.tapdata.entity.schema.type.TapType;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * TM-02.6（tapdata/tapdata-baseit#12，PR 改动触发，L2 跨组件 8 条原子用例）：
 * 完整 DAG 异步推演与 resultV2 防乱序覆盖、resultWithHistory/V2 权限与共享缓存护栏及 DDlTaskHistories、
 * saveHistory=true 绕过 rv<tv 边界、TransformSchemaAsyncService 分布式锁与异常清零哈希、
 * sendTransformer 5 类脚本节点路由与脱敏剥离、TransformerSchedule#ws 实时推送与除零缺陷、
 * 文件源刷新操作隔离与状态收敛、普通文件推演单调 UUID/409 冲突/运行时 DDL 发布。
 */
@Tag(ItTags.TM_L2)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("TM-02.6 异步推演回调、WS 推送与文件源刷新跨组件闭环（L2 真 Mongo）")
class TransformAsyncCallbackAndFileRefreshCrossComponentMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String COLL_DDL_TASK_HISTORIES = "DDlTaskHistories";
    private static final String COLL_METADATA_TRANSFORMER = "MetadataTransformer";
    private static final String COLL_METADATA_TRANSFORMER_ITEM = "MetadataTransformerItem";
    private static final String COLL_FILE_REFRESH_OP = "FileSchemaRefreshOperation";
    private static final String COLL_MONGO_LOCK = "Mongo_lock_doc";
    private static final String LOCK_TRANSFORM_RETRY = "task_transform_retry";
    private static final String MYSQL_EXPRESSION = """
            {
              "bigint": {"to": "TapNumber"},
              "int": {"to": "TapNumber"},
              "varchar($byte)": {"byte": 65535, "to": "TapString"},
              "date": {"to": "TapDate"},
              "datetime": {"to": "TapDateTime"}
            }
            """;

    @Autowired
    private TransformSchemaService transformSchemaService;

    @Autowired
    private TransformSchemaAsyncService transformSchemaAsyncService;

    @Autowired
    private TaskService taskService;

    @Autowired
    private FileSchemaRefreshStore fileSchemaRefreshStore;

    @Autowired
    private LockService lockService;

    @Autowired
    private TransformerSchedule transformerSchedule;

    private MultiTenantAuthFixture.Identity adminId;
    private String dbType;
    private String dbPdkId;
    private ObjectId srcConnId;
    private ObjectId tgtConnId;
    private final List<String> registeredWsSessions = new ArrayList<>();
    private final List<String> trackedTaskIds = new ArrayList<>();
    private final List<String> trackedOpIds = new ArrayList<>();
    private final List<String> trackedLockKeys = new ArrayList<>();
    private final List<String> trackedAgentIds = new ArrayList<>();
    private final List<Object> trackedMessageQueueIds = new ArrayList<>();

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        holdScheduleLock(LOCK_TRANSFORM_RETRY, 30_000L);
        adminId = auth.admin("tm026l2-" + shortId());
        dbType = "MysqlTrL2_" + shortId();
        dbPdkId = "mysql-trl2-" + shortId();
        String pdkHash = "pdk-trl2-" + shortId();
        seedPublicDatabaseType(dbPdkId, pdkHash, dbType, MYSQL_EXPRESSION);
        srcConnId = seedPdkConnection(seed.uniqueName("trl2-src"), dbType, dbPdkId, pdkHash);
        tgtConnId = seedPdkConnection(seed.uniqueName("trl2-tgt"), dbType, dbPdkId, pdkHash);
        seedDatabaseMeta(srcConnId, dbType, dbPdkId);
        seedDatabaseMeta(tgtConnId, dbType, dbPdkId);
    }

    private ObjectId seedPdkConnection(String name, String type, String pdkIdVal, String hash) {
        ObjectId id = seed.seedConnection(name, type, hash, Map.of("host", "127.0.0.1"), adminId.user());
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", id),
                new Document("$set", new Document("definitionPdkId", pdkIdVal)
                        .append("definitionGroup", "tapdata")
                        .append("definitionVersion", "1.0-SNAPSHOT")));
        return id;
    }

    @AfterEach
    void tearDownCrossComponentResources() {
        for (String sid : registeredWsSessions) {
            TransformerStatusPushHandler.removeSession(sid);
            WebSocketManager.removeSession(sid);
        }
        registeredWsSessions.clear();
        for (String tid : trackedTaskIds) {
            mongoTemplate.getCollection(COLL_DDL_TASK_HISTORIES).deleteMany(new Document("taskId", tid));
            mongoTemplate.getCollection(COLL_METADATA_TRANSFORMER).deleteMany(new Document("dataFlowId", tid));
            mongoTemplate.getCollection(COLL_METADATA_TRANSFORMER_ITEM).deleteMany(new Document("dataFlowId", tid));
            mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).deleteMany(new Document("taskId", tid));
        }
        trackedTaskIds.clear();
        for (String agentId : trackedAgentIds) {
            mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE).deleteMany(new Document("$or", Arrays.asList(
                    new Document("receiver", agentId),
                    new Document("sender", agentId))));
        }
        trackedAgentIds.clear();
        for (Object mqId : trackedMessageQueueIds) {
            mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE).deleteOne(new Document("_id", mqId));
        }
        trackedMessageQueueIds.clear();
        for (String opId : trackedOpIds) {
            mongoTemplate.getCollection(COLL_FILE_REFRESH_OP).deleteOne(new Document("_id", opId));
        }
        trackedOpIds.clear();
        for (String lockKey : trackedLockKeys) {
            mongoTemplate.getCollection(COLL_MONGO_LOCK).deleteOne(new Document("_id", lockKey));
        }
        trackedLockKeys.clear();
        seed.clearScheduleLock(LOCK_TRANSFORM_RETRY);
    }

    // ==================== TM-05-17 ====================

    @Test
    @DisplayName("TM-05-17 完整 DAG 推演落 VIRTUAL 模型与 resultV2 防迟到旧 transformUuid 乱序覆盖")
    void tm05_17_fullDagTransformAndResultV2PreventsStaleUuidOverwrite() throws Exception {
        seedSourceTableMeta(srcConnId, dbType, "orders");

        // 1. 构造含 FieldModTypeProcessorNode（将 order_date 转为 DateOnly -> TapDate）的真实 sync 任务执行推演
        ObjectId taskId = seedFieldModTypeSyncTask("tm0517-full");
        trackedTaskIds.add(taskId.toHexString());
        TaskDto taskDto = taskService.findById(taskId, adminId.user());

        transformSchemaService.transformSchema(taskDto, adminId.user(), false);

        Document taskAfterTransform = seed.findTaskDoc(taskId);
        assertEquals(Boolean.TRUE, taskAfterTransform.getBoolean("transformed"), "完整 DAG 推演后 transformed 必须置为 true");
        String currentUuid = taskAfterTransform.getString("transformUuid");
        assertNotNull(currentUuid);

        Document tgtVirtualMeta = mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .find(new Document("taskId", taskId.toHexString())
                        .append("nodeId", "tgt-node")
                        .append("sourceType", "VIRTUAL"))
                .first();
        assertNotNull(tgtVirtualMeta, "推演必须在 MetadataInstances 落库 VIRTUAL 目标模型");
        List<Document> targetFields = tgtVirtualMeta.getList("fields", Document.class);
        Document dateFieldDoc = targetFields.stream()
                .filter(d -> "order_date".equals(d.getString("field_name")))
                .findFirst().orElseThrow();
        TapType deducedTapType = JsonUtil.parseJsonUseJackson(dateFieldDoc.getString("tapType"), TapType.class);
        assertInstanceOf(TapDate.class, deducedTapType, "FieldModTypeProcessorNode DateOnly 改型推演必须产出 TapDate");

        // 2. 通过真实 POST /api/Task/transformer/resultV2（GZIP+Base64）先推送更新版本（含 JS 新字段序），再推送迟到旧版本
        String newerUuid = String.valueOf(Long.parseLong(currentUuid) + 100);
        String staleUuid = String.valueOf(Long.parseLong(currentUuid) - 100);
        String qn = tgtVirtualMeta.getString("qualified_name");

        TransformerWsMessageResult newerResult = new TransformerWsMessageResult();
        newerResult.setTaskId(taskId.toHexString());
        newerResult.setTransformUuid(newerUuid);
        newerResult.setBatchInsertMetaDataList(new ArrayList<>(List.of(
                virtualMetaWithOrderedFields(taskId, "tgt-node", qn, "orders_out", Arrays.asList("id", "order_date", "js_first", "js_second")))));

        postGzipV2("/api/Task/transformer/resultV2", newerResult);

        assertEquals(newerUuid, seed.findTaskDoc(taskId).getString("transformUuid"));
        assertEquals(Arrays.asList("id", "order_date", "js_first", "js_second"), readOrderedFieldNames(qn));

        // 迟到旧版本回执通过 resultV2 到达 -> 必须被丢弃，绝不覆写新模型与新版本号
        TransformerWsMessageResult staleResult = new TransformerWsMessageResult();
        staleResult.setTaskId(taskId.toHexString());
        staleResult.setTransformUuid(staleUuid);
        staleResult.setBatchInsertMetaDataList(new ArrayList<>(List.of(
                virtualMetaWithOrderedFields(taskId, "tgt-node", qn, "orders_out", Arrays.asList("stale_col")))));

        postGzipV2("/api/Task/transformer/resultV2", staleResult);

        assertEquals(newerUuid, seed.findTaskDoc(taskId).getString("transformUuid"), "迟到旧 transformUuid 不可回退任务版本号");
        assertEquals(Arrays.asList("id", "order_date", "js_first", "js_second"), readOrderedFieldNames(qn),
                "迟到旧 transformUuid 回执必须丢弃，不得覆写已落库的 JS 新字段序模型");
    }

    // ==================== TM-02.6-05 ====================

    @Test
    @DisplayName("TM-02.6-05 resultWithHistory 与 resultWithHistoryV2 权限校验、共享缓存护栏及 DDlTaskHistories 差异")
    void tm02_6_05_resultWithHistoryAndV2PermissionsShareCacheGuardAndDdlHistoryDiff() throws Exception {
        ObjectId taskId = seedSimpleSyncTask("tm02605-hist", "2000000000001");
        trackedTaskIds.add(taskId.toHexString());
        seedInitialTaskVirtualMeta(taskId, "src-node", "2000000000001", "orders");
        String qn = "T_" + dbType + "_orders_" + tgtConnId.toHexString() + "_" + taskId.toHexString();

        // 1. 异租户普通用户无任务编辑权限 -> 两接口均被 withTaskEditPermission / checkDagWrite 精准拒绝且无任何库副作用
        MultiTenantAuthFixture.Identity outsider = auth.regularUser("other-tenant-" + shortId());
        TransformerWsMessageResult unauthReq = new TransformerWsMessageResult();
        unauthReq.setTaskId(taskId.toHexString());
        unauthReq.setTransformUuid("2000000000002");
        unauthReq.setDag(taskService.findById(taskId, adminId.user()).getDag());
        unauthReq.setBatchInsertMetaDataList(new ArrayList<>(List.of(
                virtualMetaWithOrderedFields(taskId, "tgt-node", qn, "orders", Collections.singletonList("unauth_col")))));

        Set<String> expectedAuthDenyCodes = Set.of("Task.NotFound", "DataPermission.NotAuth");

        MvcResult unauthV1 = mockMvc.perform(asUser(post("/api/Task/transformer/resultWithHistory")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JsonUtil.toJsonUseJackson(unauthReq)), outsider.user()))
                .andExpect(status().isOk())
                .andReturn();
        String unauthV1Code = MAPPER.readTree(unauthV1.getResponse().getContentAsString()).path("code").asText();
        assertNotEquals("SystemError", unauthV1Code, "无权限访问 resultWithHistory 不得退化为 SystemError");
        assertTrue(expectedAuthDenyCodes.contains(unauthV1Code),
                "无编辑权限访问 resultWithHistory 必须返回合法拒绝码（Task.NotFound/DataPermission.NotAuth），实际=" + unauthV1Code);

        MvcResult unauthV2 = mockMvc.perform(asUser(post("/api/Task/transformer/resultWithHistoryV2")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(gzipBase64JsonString(unauthReq)), outsider.user()))
                .andExpect(status().isOk())
                .andReturn();
        String unauthV2Code = MAPPER.readTree(unauthV2.getResponse().getContentAsString()).path("code").asText();
        assertNotEquals("SystemError", unauthV2Code, "无权限访问 resultWithHistoryV2 不得退化为 SystemError");
        assertTrue(expectedAuthDenyCodes.contains(unauthV2Code),
                "无编辑权限访问 resultWithHistoryV2 必须返回合法拒绝码（Task.NotFound/DataPermission.NotAuth），实际=" + unauthV2Code);

        assertEquals(0L, mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                        .countDocuments(new Document("qualified_name", qn)),
                "无权限请求被拒后不得向 MetadataInstances 写入任何元数据");
        assertEquals(0L, mongoTemplate.getCollection(COLL_DDL_TASK_HISTORIES)
                        .countDocuments(new Document("taskId", taskId.toHexString())),
                "无权限请求被拒后不得向 DDlTaskHistories 写入任何历史");

        // 2. 含 CacheNode 的通用共享缓存 DAG 写入 -> checkDagWrite 拒绝抛 Task.ShareCacheUseDedicatedUpdate
        CacheNode cacheNode = new CacheNode();
        cacheNode.setId("cache-1");
        cacheNode.setName("mem-cache");
        cacheNode.setCacheName("shared_cache_1");
        Dag cacheRawDag = new Dag();
        cacheRawDag.setNodes(Collections.singletonList(cacheNode));
        cacheRawDag.setEdges(Collections.emptyList());

        TransformerWsMessageResult shareCachePayload = new TransformerWsMessageResult();
        shareCachePayload.setTaskId(taskId.toHexString());
        shareCachePayload.setTransformUuid("2000000000003");
        shareCachePayload.setDag(DAG.build(cacheRawDag));

        MvcResult shareCacheV1 = mockMvc.perform(asUser(post("/api/Task/transformer/resultWithHistory")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JsonUtil.toJsonUseJackson(shareCachePayload)), adminId.user()))
                .andReturn();
        assertTrue(shareCacheV1.getResponse().getContentAsString().contains("Task.ShareCacheUseDedicatedUpdate"),
                "resultWithHistory 必须拒绝通用 shareCache 写入: " + shareCacheV1.getResponse().getContentAsString());

        MvcResult shareCacheV2 = mockMvc.perform(asUser(post("/api/Task/transformer/resultWithHistoryV2")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(gzipBase64JsonString(shareCachePayload)), adminId.user()))
                .andReturn();
        assertTrue(shareCacheV2.getResponse().getContentAsString().contains("Task.ShareCacheUseDedicatedUpdate"),
                "resultWithHistoryV2 必须拒绝通用 shareCache 写入: " + shareCacheV2.getResponse().getContentAsString());

        // 3. resultWithHistory (saveDagHistory=false)：存元数据历史，不写 DDlTaskHistories
        TaskDto currentTask = taskService.findById(taskId, adminId.user());
        TransformerWsMessageResult v1Payload = new TransformerWsMessageResult();
        v1Payload.setTaskId(taskId.toHexString());
        v1Payload.setTransformUuid("2000000000004");
        v1Payload.setDag(currentTask.getDag());
        v1Payload.setBatchInsertMetaDataList(new ArrayList<>(List.of(
                virtualMetaWithOrderedFields(taskId, "tgt-node", qn, "orders", Arrays.asList("id", "v1_col")))));

        MvcResult okV1 = mockMvc.perform(asUser(post("/api/Task/transformer/resultWithHistory")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JsonUtil.toJsonUseJackson(v1Payload)), adminId.user()))
                .andExpect(status().isOk())
                .andReturn();
        assertEquals("ok", MAPPER.readTree(okV1.getResponse().getContentAsString()).path("code").asText());
        assertEquals(0L, mongoTemplate.getCollection(COLL_DDL_TASK_HISTORIES)
                .countDocuments(new Document("taskId", taskId.toHexString())),
                "resultWithHistory (saveDagHistory=false) 不得写入 DDlTaskHistories");
        assertEquals(Arrays.asList("id", "v1_col"), readOrderedFieldNames(qn));

        // 4. resultWithHistoryV2 (saveDagHistory=true)：经 GZIP+Base64 解压并额外将写前 DAG 快照写入 DDlTaskHistories
        TransformerWsMessageResult v2Payload = new TransformerWsMessageResult();
        v2Payload.setTaskId(taskId.toHexString());
        v2Payload.setTransformUuid("2000000000005");
        v2Payload.setDag(currentTask.getDag());
        v2Payload.setBatchInsertMetaDataList(new ArrayList<>(List.of(
                virtualMetaWithOrderedFields(taskId, "tgt-node", qn, "orders", Arrays.asList("id", "v1_col", "v2_col")))));

        postGzipV2("/api/Task/transformer/resultWithHistoryV2", v2Payload);

        assertEquals(1L, mongoTemplate.getCollection(COLL_DDL_TASK_HISTORIES)
                .countDocuments(new Document("taskId", taskId.toHexString())),
                "resultWithHistoryV2 必须将写前 DAG 快照写入 DDlTaskHistories");
        assertNotNull(seed.findTaskDoc(taskId).get("tmCurrentTime"), "resultWithHistoryV2 必须更新 tmCurrentTime");
        assertEquals(Arrays.asList("id", "v1_col", "v2_col"), readOrderedFieldNames(qn));
    }

    // ==================== TM-02.6-06 ====================

    @Test
    @DisplayName("TM-02.6-06 saveHistory=true 路径绕过 rv < tv 迟到版本丢弃的边界行为")
    void tm02_6_06_saveHistoryTrueBypassesLateVersionDiscardWhileTaskDocRemainsGuardedByLte() {
        ObjectId taskId = seedSimpleSyncTask("tm02606-bypass", "3000000000500");
        trackedTaskIds.add(taskId.toHexString());
        seedInitialTaskVirtualMeta(taskId, "src-node", "3000000000500", "orders");
        String qn = "T_" + dbType + "_orders_" + tgtConnId.toHexString() + "_" + taskId.toHexString();

        // 1. saveHistory=false 收到迟到回执 (rv < tv) -> 直接丢弃，不写元数据
        TransformerWsMessageResult lateNoHist = new TransformerWsMessageResult();
        lateNoHist.setTaskId(taskId.toHexString());
        lateNoHist.setTransformUuid("3000000000100");
        lateNoHist.setBatchInsertMetaDataList(new ArrayList<>(List.of(
                virtualMetaWithOrderedFields(taskId, "tgt-node", qn, "orders", Collections.singletonList("dropped_col")))));
        transformSchemaService.transformerResult(adminId.user(), lateNoHist, false);
        assertNull(mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .find(new Document("qualified_name", qn)).first(), "saveHistory=false 必须丢弃迟到回执");

        // 2. saveHistory=true（transformerResultWithHistoryV2）收到同样迟到回执 (rv < tv)：
        //    跳过 L884-891 数值比较，仍执行 persistTransformResult 落库元数据与 saveLegacyDag 回调，
        //    但任务文档 transformUuid 仍受 L1021 $lte 约束不被旧版本覆盖
        AtomicBoolean saveLegacyDagCalled = new AtomicBoolean(false);
        TransformerWsMessageResult lateWithHist = new TransformerWsMessageResult();
        lateWithHist.setTaskId(taskId.toHexString());
        lateWithHist.setTransformUuid("3000000000100");
        lateWithHist.setBatchInsertMetaDataList(new ArrayList<>(List.of(
                virtualMetaWithOrderedFields(taskId, "tgt-node", qn, "orders", Collections.singletonList("persisted_by_history")))));

        transformSchemaService.transformerResultWithHistoryV2(adminId.user(), lateWithHist,
                () -> saveLegacyDagCalled.set(true));

        assertTrue(saveLegacyDagCalled.get(), "saveHistory=true 绕过 rv<tv 检查后必须调用 saveLegacyDag");
        assertEquals(Collections.singletonList("persisted_by_history"), readOrderedFieldNames(qn),
                "saveHistory=true 绕过 rv<tv 后仍须执行 persistTransformResult 写入元数据");
        Document taskDoc = seed.findTaskDoc(taskId);
        assertEquals("3000000000500", taskDoc.getString("transformUuid"),
                "任务文档 transformUuid 更新仍受 L1021 $lte 约束，不得被旧版本 3000000000100 覆盖");
        assertNotEquals(Boolean.TRUE, taskDoc.getBoolean("transformed"),
                "由于 L1021 $lte 条件未匹配，任务文档 transformed 保持原状未被误置为 true");
    }

    // ==================== TM-02.6-07 ====================

    @Test
    @DisplayName("TM-02.6-07 TransformSchemaAsyncService 按 taskId 分布式锁串行与异常重置 transformDagHash")
    void tm02_6_07_asyncServiceDistributedLockSerializationAndErrorResetsDagHash() throws Exception {
        seedSourceTableMeta(srcConnId, dbType, "orders");

        // 1. 验证真实 @Lock(value="taskId", type=TRANSFORM_SCHEMA) 通过 Mongo_lock_doc 串行保护：
        //    先由测试线程持有同 taskId 分布式锁，再异步调用 TransformSchemaAsyncService#transformSchema，
        //    确认异步调用在锁释放前无法完成推演；释放锁后立即获得锁并完成推演置 transformed=true
        ObjectId lockTaskId = seedSimpleSyncTask("tm02607-lock", "4000000000001");
        trackedTaskIds.add(lockTaskId.toHexString());
        TaskDto lockTask = taskService.findById(lockTaskId, adminId.user());
        String lockKey = LockType.TRANSFORM_SCHEMA.name() + "_" + lockTaskId.toHexString();
        trackedLockKeys.add(lockKey);

        assertTrue(lockService.lock(lockKey, 15, 100), "测试线程应先成功持有 Mongo_lock_doc 分布式锁");
        try {
            transformSchemaAsyncService.transformSchema(lockTask, adminId.user(), lockTaskId);
            // 验证锁依然被测试线程持有，且在远超单次推演耗时（~17ms）的 500ms 持续观察窗口内异步推演始终被阻塞
            awaitUntil(Duration.ofSeconds(3), () -> mongoTemplate.getCollection(COLL_MONGO_LOCK)
                    .countDocuments(new Document("_id", lockKey)) == 1, "Mongo_lock_doc 中应存在活跃分布式锁");
            ItAssertions.assertRemainsTrue(Duration.ofMillis(500),
                    () -> !Boolean.TRUE.equals(seed.findTaskDoc(lockTaskId).getBoolean("transformed")),
                    "持有分布式锁 500ms 窗口内，同 taskId 的异步推演必须持续阻塞不得提前推进 transformed=true");
        } finally {
            lockService.release(lockKey);
        }

        // 释放锁后，异步推演立即获取锁并执行落库
        awaitUntil(Duration.ofSeconds(10),
                () -> Boolean.TRUE.equals(seed.findTaskDoc(lockTaskId).getBoolean("transformed")),
                "释放分布式锁后，TransformSchemaAsyncService 必须完成推演并置 transformed=true");
        awaitUntil(Duration.ofSeconds(5),
                () -> mongoTemplate.getCollection(COLL_MONGO_LOCK).countDocuments(new Document("_id", lockKey)) == 0,
                "异步推演完成后分布式锁必须已释放");

        // 2. 底层 transformSchema(taskDto, user) 抛异常时捕获并将任务 transformDagHash 重置为 0
        ObjectId errTaskId = seedSimpleSyncTask("tm02607-err", "4000000000002");
        trackedTaskIds.add(errTaskId.toHexString());
        String errLockKey = LockType.TRANSFORM_SCHEMA.name() + "_" + errTaskId.toHexString();
        trackedLockKeys.add(errLockKey);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", errTaskId),
                new Document("$set", new Document("transformDagHash", 778899)));

        // 传入 dag=null 使 transformSchema(taskDto, user) 内部触发异常，验证 catch 块重置 transformDagHash=0
        transformSchemaAsyncService.transformSchema((DAG) null, adminId.user(), errTaskId);

        awaitUntil(Duration.ofSeconds(10), () -> {
            Document doc = seed.findTaskDoc(errTaskId);
            return doc != null && Integer.valueOf(0).equals(doc.getInteger("transformDagHash"));
        }, "底层 transformSchema 抛异常时必须捕获并将任务 transformDagHash 重置为 0");
        awaitUntil(Duration.ofSeconds(5),
                () -> mongoTemplate.getCollection(COLL_MONGO_LOCK).countDocuments(new Document("_id", errLockKey)) == 0,
                "异常分支异步推演退出后分布式锁必须已释放");
    }

    // ==================== TM-02.6-08 ====================

    @Test
    @DisplayName("TM-02.6-08 sendTransformer 识别 5 类脚本/转换节点路由引擎、剥离 definition.properties 及无引擎边界")
    void tm02_6_08_sendTransformerRoutesAllFiveScriptNodesStripsPropertiesAndHandlesNoEngine() throws Exception {
        seedSourceTableMeta(srcConnId, dbType, "orders");

        // 1. 验证 checkTaskContainJs 精确识别全部 5 类脚本/转换节点
        List<Node<?>> fiveScriptNodes = Arrays.asList(
                new JsProcessorNode(),
                new MigrateJsProcessorNode(),
                new PyProcessNode(),
                new MigratePyProcessNode(),
                new HuaweiDrsKafkaConvertorNode());
        for (Node<?> scriptNode : fiveScriptNodes) {
            scriptNode.setId("n-script");
            Dag d = new Dag();
            d.setNodes(Collections.singletonList(scriptNode));
            d.setEdges(Collections.emptyList());
            TaskDto t = new TaskDto();
            t.setDag(DAG.build(d));
            assertTrue(transformSchemaService.checkTaskContainJs(t),
                    "checkTaskContainJs 必须识别节点类型: " + scriptNode.getClass().getSimpleName());
        }

        // 2. 播种两个在线引擎（autoAgent 与 manualAgent），给 DatabaseTypes 注入 properties 字段，
        //    经真实 transformSchema(taskDto, user, true) -> sendTransformer 验证：
        //    (a) 自动模式路由到可用在线引擎且 MessageQueue.type="pipe" / MessageType.TRANSFORMER，properties 已剥离
        //    (b) 手动模式精准路由到指定的 manualAgent，properties 已剥离
        String autoAgent = "agent-auto-" + shortId();
        String manualAgent = "agent-manual-" + shortId();
        trackedAgentIds.add(autoAgent);
        trackedAgentIds.add(manualAgent);
        seed.seedOnlineWorker(autoAgent, adminId.user());
        seed.seedOnlineWorker(manualAgent, adminId.user());

        mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).updateMany(
                new Document("type", dbType),
                new Document("$set", new Document("properties", new Document("connection.host.ip", "secret"))));
        seed.evictAllCaches();

        // (a) 自动分配模式（AUTOMATIC_PLATFORM_ALLOCATION）
        ObjectId autoTaskId = seedJsSyncTaskForRouting("tm02608-auto",
                AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name(), Collections.emptyList(), false);
        trackedTaskIds.add(autoTaskId.toHexString());
        TaskDto autoTask = taskService.findById(autoTaskId, adminId.user());
        transformSchemaService.transformSchema(autoTask, adminId.user(), true);

        List<Document> autoRouteCandidates = new ArrayList<>();
        autoRouteCandidates.addAll(seed.findMessageQueueDocs(autoAgent));
        autoRouteCandidates.addAll(seed.findMessageQueueDocs(manualAgent));
        Document autoMqDoc = autoRouteCandidates.stream()
                .filter(d -> "pipe".equals(d.getString("type")))
                .filter(d -> {
                    Document data = d.get("data", Document.class);
                    if (data == null || !MessageType.TRANSFORMER.getType().equals(data.getString("type"))) {
                        return false;
                    }
                    TransformerWsMessageDto dto = decodeTransformerPayload(data.getString("data"));
                    return dto.getTaskDto() != null && autoTaskId.equals(dto.getTaskDto().getId());
                })
                .findFirst()
                .orElse(null);
        assertNotNull(autoMqDoc, "自动模式必须将 type=pipe / MessageType.TRANSFORMER 消息投递至可用在线引擎");
        trackedMessageQueueIds.add(autoMqDoc.get("_id"));
        TransformerWsMessageDto autoDecodedDto = decodeTransformerPayload(autoMqDoc.get("data", Document.class).getString("data"));
        assertNotNull(autoDecodedDto.getDefinitionDtoMap().get(dbType));
        assertNull(autoDecodedDto.getDefinitionDtoMap().get(dbType).getProperties(),
                "自动模式 sendTransformer 必须剥离 definitionDtoMap.*.properties");

        // (b) 手动指定模式（MANUALLY_SPECIFIED_BY_THE_USER -> manualAgent）
        int manualCountBefore = seed.findMessageQueueDocs(manualAgent).size();
        ObjectId manualTaskId = seedJsSyncTaskForRouting("tm02608-manual", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name(),
                Collections.singletonList(manualAgent), false);
        trackedTaskIds.add(manualTaskId.toHexString());
        TaskDto manualTask = taskService.findById(manualTaskId, adminId.user());
        transformSchemaService.transformSchema(manualTask, adminId.user(), true);

        List<Document> manualQueueDocs = seed.findMessageQueueDocs(manualAgent);
        assertEquals(manualCountBefore + 1, manualQueueDocs.size(), "手动指定模式必须精准向 manualAgent 队列投递 1 条消息");
        Document mqDoc = manualQueueDocs.get(manualQueueDocs.size() - 1);
        trackedMessageQueueIds.add(mqDoc.get("_id"));
        assertEquals("pipe", mqDoc.getString("type"));
        Document dataDoc = mqDoc.get("data", Document.class);
        assertEquals(MessageType.TRANSFORMER.getType(), dataDoc.getString("type"));

        TransformerWsMessageDto decodedDto = decodeTransformerPayload(dataDoc.getString("data"));
        assertEquals(manualTaskId, decodedDto.getTaskDto().getId(), "手动模式投递载荷必须属于 manualTaskId");
        assertNotNull(decodedDto.getDefinitionDtoMap().get(dbType));
        assertNull(decodedDto.getDefinitionDtoMap().get(dbType).getProperties(),
                "sendTransformer 必须剥离 definitionDtoMap 中各 DataSourceDefinitionDto.properties");

        // 3. 无可用引擎边界（手动指定离线/不存在引擎）：
        //    (a) 非文件源 -> 静默返回不抛异常且不发 MessageQueue
        String ghostAgent = "agent-offline-" + shortId();
        trackedAgentIds.add(ghostAgent);
        ObjectId nonFileNoEngineTaskId = seedJsSyncTaskForRouting("tm02608-noeng-db",
                AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name(), Collections.singletonList(ghostAgent), false);
        trackedTaskIds.add(nonFileNoEngineTaskId.toHexString());
        TaskDto nonFileNoEngineTask = taskService.findById(nonFileNoEngineTaskId, adminId.user());
        assertDoesNotThrow(() -> transformSchemaService.transformSchema(nonFileNoEngineTask, adminId.user(), true));
        assertTrue(seed.findMessageQueueDocs(ghostAgent).isEmpty(), "无可用引擎时非文件源应静默返回不投递消息");

        //    (b) 文件源（excel） -> 抛出 IllegalStateException
        ObjectId fileNoEngineTaskId = seedJsSyncTaskForRouting("tm02608-noeng-file",
                AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name(), Collections.singletonList(ghostAgent), true);
        trackedTaskIds.add(fileNoEngineTaskId.toHexString());
        TaskDto fileNoEngineTask = taskService.findById(fileNoEngineTaskId, adminId.user());
        IllegalStateException fileEx = assertThrows(IllegalStateException.class,
                () -> transformSchemaService.transformSchema(fileNoEngineTask, adminId.user(), true));
        assertTrue(fileEx.getMessage().contains("No available engine"), "文件源无可用引擎必须抛 IllegalStateException: " + fileEx.getMessage());
    }

    // ==================== TM-02.6-09 ====================

    @Test
    @DisplayName("TM-02.6-09 TransformerSchedule#ws 监听过滤、objectNames 不一致跳过与 progress=1.0 除零边界")
    void tm02_6_09_transformerScheduleWsFilteringObjectNamesMismatchAndDivisionByZeroDefect() throws Exception {
        long now = System.currentTimeMillis();
        List<String> capturedPayloads = new CopyOnWriteArrayList<>();
        String sessionId = "ws-it-" + shortId();
        registerCapturingWebSocketSession(sessionId, capturedPayloads);

        // 准备 4 个迁移任务（DatabaseNode 目标带 syncObjects）
        ObjectId activeNormalTaskId = seedMigrateTaskWithSyncObjects("tm02609-active", "tgt-a", Arrays.asList("t1", "t2", "t3", "t4"));
        ObjectId stalePingTaskId = seedMigrateTaskWithSyncObjects("tm02609-stale", "tgt-s", Arrays.asList("t1", "t2"));
        ObjectId mismatchObjTaskId = seedMigrateTaskWithSyncObjects("tm02609-mismatch", "tgt-m", Arrays.asList("t1", "t2", "t3"));
        ObjectId unregisteredTaskId = seedMigrateTaskWithSyncObjects("tm02609-unreg", "tgt-u", Arrays.asList("t1", "t2"));
        ObjectId completedTaskId = seedMigrateTaskWithSyncObjects("tm02609-done", "tgt-d", Arrays.asList("t1", "t2"));

        for (ObjectId id : Arrays.asList(activeNormalTaskId, stalePingTaskId, mismatchObjTaskId, unregisteredTaskId, completedTaskId)) {
            trackedTaskIds.add(id.toHexString());
        }

        // 仅注册前 3 个与 completedTaskId 到 TransformerStatusPushHandler.transformMap（unregisteredTaskId 不注册）
        registerTransformPushListener(activeNormalTaskId.toHexString(), sessionId);
        registerTransformPushListener(stalePingTaskId.toHexString(), sessionId);
        registerTransformPushListener(mismatchObjTaskId.toHexString(), sessionId);
        registerTransformPushListener(completedTaskId.toHexString(), sessionId);

        // 播种 MetadataTransformer 记录
        seedWsTransformer(activeNormalTaskId.toHexString(), "tgt-a", 2, 4, now - 1_000L);
        seedWsTransformer(stalePingTaskId.toHexString(), "tgt-s", 1, 2, now - 20_000L);        // pingTime < now - 8000 -> 不推送
        seedWsTransformer(mismatchObjTaskId.toHexString(), "tgt-m", 1, 2, now - 1_000L);       // objectNames(3) != total(2) -> 跳过
        seedWsTransformer(unregisteredTaskId.toHexString(), "tgt-u", 1, 2, now - 1_000L);      // 未注册 -> 不推送
        seedWsTransformer(completedTaskId.toHexString(), "tgt-d", 2, 2, now - 1_000L);         // finished == total -> progress=1.0

        transformerSchedule.ws();

        Map<String, JsonNode> pushedByFlowId = new HashMap<>();
        for (String payload : capturedPayloads) {
            JsonNode root = MAPPER.readTree(payload);
            pushedByFlowId.put(root.path("dataFlowId").asText(), root.path("data"));
        }

        // 1. 过滤规则验证
        assertTrue(pushedByFlowId.containsKey(activeNormalTaskId.toHexString()), "已注册且活跃且 objectNames 匹配的任务必须收到推送");
        assertFalse(pushedByFlowId.containsKey(stalePingTaskId.toHexString()), "pingTime < now-8000 的任务不得推送");
        assertFalse(pushedByFlowId.containsKey(mismatchObjTaskId.toHexString()), "objectNames.size() != total 时必须跳过推送");
        assertFalse(pushedByFlowId.containsKey(unregisteredTaskId.toHexString()), "未在 transformMap 注册的任务不得推送");

        JsonNode activeData = pushedByFlowId.get(activeNormalTaskId.toHexString());
        assertEquals(0.5d, activeData.path("progress").asDouble(), 0.001d);
        assertEquals(2, activeData.path("finished").asInt());
        assertEquals(4, activeData.path("total").asInt());
        assertEquals("tgt-a", activeData.path("stageId").asText());

        // 2. 真生产缺陷（TM-DEF-63）：当 finished == total (progress == 1.0) 时，
        //    L117 (int)(useTime / (1 - 1.0)) 除零产生 Double.POSITIVE_INFINITY 强转为 Integer.MAX_VALUE (2147483647)
        JsonNode doneData = pushedByFlowId.get(completedTaskId.toHexString());
        assertNotNull(doneData, "前置哨兵：finished==total 任务必须收到 WS 进度消息");
        assertEquals(1.0d, doneData.path("progress").asDouble(), 0.001d);
        int actualRemainingTime = doneData.path("remainingTime").asInt();

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#12/TM-DEF-63",
                "TransformerSchedule#ws:L117 在 finished==total(progress=1.0) 时除零溢出为 Integer.MAX_VALUE(" + actualRemainingTime + ") 而非 0",
                "进度 100% 时 remainingTime 应为 0",
                () -> assertEquals(0, actualRemainingTime,
                        "进度 100% 时 remainingTime 应为 0，实际溢出为 " + actualRemainingTime));
    }

    // ==================== TM-02.6-10 ====================

    @Test
    @DisplayName("TM-02.6-10 文件源刷新推演 fileRefreshOperationId 隔离与超时/失败/被替代/成功状态收敛")
    void tm02_6_10_fileRefreshOperationIsolationAndAllTerminalStateTransitions() {
        String excelType = "excel";
        String excelPdkHash = "pdk-excel-" + shortId();
        seedPublicDatabaseType("excel", excelPdkHash, excelType, MYSQL_EXPRESSION);
        ObjectId excelConnId = seedPdkConnection(seed.uniqueName("excel-src"), excelType, "excel", excelPdkHash);
        seedDatabaseMeta(excelConnId, excelType, "excel");

        // 场景 A：transformUuid 不匹配或 state != RUNNING 时忽略不改状态
        ObjectId taskA = seedFileSyncTask("tm02610-a", excelConnId, "report.xlsx", "v1");
        trackedTaskIds.add(taskA.toHexString());
        FileSchemaRefreshStore.Operation opA = createPendingFileOp(taskA, "file-src", "v1", Date.from(Instant.now().plusSeconds(60)));
        assertTrue(fileSchemaRefreshStore.begin(opA, "5000000000001", fileSourceModel(taskA, "file-src", excelConnId, "col_a")));
        opA.setTransformId("5000000000001");

        TransformerWsMessageResult wrongUuidRes = new TransformerWsMessageResult();
        wrongUuidRes.setTaskId(taskA.toHexString());
        wrongUuidRes.setFileRefreshOperationId(opA.getId());
        wrongUuidRes.setTransformUuid("5000000009999");
        transformSchemaService.transformerResult(adminId.user(), wrongUuidRes, false);
        assertEquals("RUNNING", fileSchemaRefreshStore.find(opA.getId()).getState(), "transformUuid 不匹配必须忽略");

        // 场景 B：过期收敛为 FAILED / REFRESH_TIMEOUT
        mongoTemplate.getCollection(COLL_FILE_REFRESH_OP).updateOne(
                new Document("_id", opA.getId()),
                new Document("$set", new Document("deadline", new Date(System.currentTimeMillis() - 5_000L))));
        TransformerWsMessageResult expiredRes = new TransformerWsMessageResult();
        expiredRes.setTaskId(taskA.toHexString());
        expiredRes.setFileRefreshOperationId(opA.getId());
        expiredRes.setTransformUuid("5000000000001");
        transformSchemaService.transformerResult(adminId.user(), expiredRes, false);
        FileSchemaRefreshStore.Operation afterExpired = fileSchemaRefreshStore.find(opA.getId());
        assertEquals("FAILED", afterExpired.getState());
        assertEquals("REFRESH_TIMEOUT", afterExpired.getErrorCode());

        // 场景 B2：state 已非 RUNNING（FAILED/REFRESH_TIMEOUT）后，即使再收到合法 transformUuid 的正常回调也必须忽略且保持终态不变
        TransformerWsMessageResult afterTerminalRes = new TransformerWsMessageResult();
        afterTerminalRes.setTaskId(taskA.toHexString());
        afterTerminalRes.setFileRefreshOperationId(opA.getId());
        afterTerminalRes.setTransformUuid("5000000000001");
        afterTerminalRes.setTransformedFileNodes(List.of("file-src"));
        afterTerminalRes.setDag(taskService.findById(taskA, adminId.user()).getDag());
        afterTerminalRes.setBatchInsertMetaDataList(new ArrayList<>(List.of(
                fileSourceModel(taskA, "file-src", excelConnId, "late_after_terminal_col"))));
        transformSchemaService.transformerResult(adminId.user(), afterTerminalRes, false);
        FileSchemaRefreshStore.Operation afterTerminalCallback = fileSchemaRefreshStore.find(opA.getId());
        assertEquals("FAILED", afterTerminalCallback.getState(), "state != RUNNING 时正常回调必须被忽略不得变更状态");
        assertEquals("REFRESH_TIMEOUT", afterTerminalCallback.getErrorCode(), "state != RUNNING 时正常回调不得改写 errorCode");
        assertNull(mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                        .find(new Document("taskId", taskA.toHexString()).append("transformUuid", "5000000000001")).first(),
                "已终态操作收到迟到正常回调不得发布源模型");

        // 场景 C：transformedFileNodes 缺目标 nodeId 或 transformSchema 含非空错误 map 均收敛为 FAILED / TRANSFORM_FAILED
        ObjectId taskC = seedFileSyncTask("tm02610-c", excelConnId, "report_c.xlsx", "v1");
        trackedTaskIds.add(taskC.toHexString());
        FileSchemaRefreshStore.Operation opC = createPendingFileOp(taskC, "file-src", "v1", Date.from(Instant.now().plusSeconds(60)));
        assertTrue(fileSchemaRefreshStore.begin(opC, "5000000000002", fileSourceModel(taskC, "file-src", excelConnId, "col_c")));
        TransformerWsMessageResult missingNodeRes = new TransformerWsMessageResult();
        missingNodeRes.setTaskId(taskC.toHexString());
        missingNodeRes.setFileRefreshOperationId(opC.getId());
        missingNodeRes.setTransformUuid("5000000000002");
        missingNodeRes.setTransformedFileNodes(List.of("other-node"));
        transformSchemaService.transformerResult(adminId.user(), missingNodeRes, false);
        FileSchemaRefreshStore.Operation afterMissingNode = fileSchemaRefreshStore.find(opC.getId());
        assertEquals("FAILED", afterMissingNode.getState());
        assertEquals("TRANSFORM_FAILED", afterMissingNode.getErrorCode());

        // 场景 C2：transformedFileNodes 含目标 nodeId，但 result.getTransformSchema() 含非空错误 map -> 收敛为 FAILED / TRANSFORM_FAILED
        ObjectId taskC2 = seedFileSyncTask("tm02610-c2", excelConnId, "report_c2.xlsx", "v1");
        trackedTaskIds.add(taskC2.toHexString());
        FileSchemaRefreshStore.Operation opC2 = createPendingFileOp(taskC2, "file-src", "v1", Date.from(Instant.now().plusSeconds(60)));
        assertTrue(fileSchemaRefreshStore.begin(opC2, "5000000000022", fileSourceModel(taskC2, "file-src", excelConnId, "col_c2")));
        TransformerWsMessageResult errorMapRes = new TransformerWsMessageResult();
        errorMapRes.setTaskId(taskC2.toHexString());
        errorMapRes.setFileRefreshOperationId(opC2.getId());
        errorMapRes.setTransformUuid("5000000000022");
        errorMapRes.setTransformedFileNodes(List.of("file-src"));
        errorMapRes.setTransformSchema(Map.of(taskC2.toHexString(),
                Collections.singletonList(new Message("error", "file refresh transform error", null, null))));
        transformSchemaService.transformerResult(adminId.user(), errorMapRes, false);
        FileSchemaRefreshStore.Operation afterErrorMap = fileSchemaRefreshStore.find(opC2.getId());
        assertEquals("FAILED", afterErrorMap.getState(), "非空 transformSchema 错误 map 必须收敛为 FAILED");
        assertEquals("TRANSFORM_FAILED", afterErrorMap.getErrorCode(), "非空 transformSchema 错误 map 必须产出 TRANSFORM_FAILED");

        // 场景 D：并发发布冲突（任务 editVersion 变更导致 publish 返回 false）收敛为 SUPERSEDED / REFRESH_SUPERSEDED
        ObjectId taskD = seedFileSyncTask("tm02610-d", excelConnId, "report_d.xlsx", "v1");
        trackedTaskIds.add(taskD.toHexString());
        FileSchemaRefreshStore.Operation opD = createPendingFileOp(taskD, "file-src", "v1", Date.from(Instant.now().plusSeconds(60)));
        assertTrue(fileSchemaRefreshStore.begin(opD, "5000000000003", fileSourceModel(taskD, "file-src", excelConnId, "col_d")));
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskD), new Document("$set", new Document("editVersion", "v2-concurrent")));
        TransformerWsMessageResult supersededRes = new TransformerWsMessageResult();
        supersededRes.setTaskId(taskD.toHexString());
        supersededRes.setFileRefreshOperationId(opD.getId());
        supersededRes.setTransformUuid("5000000000003");
        supersededRes.setTransformedFileNodes(List.of("file-src"));
        supersededRes.setDag(taskService.findById(taskD, adminId.user()).getDag());
        supersededRes.setBatchInsertMetaDataList(new ArrayList<>(List.of(
                fileSourceModel(taskD, "file-src", excelConnId, "col_d"))));
        transformSchemaService.transformerResult(adminId.user(), supersededRes, false);
        FileSchemaRefreshStore.Operation afterSuperseded = fileSchemaRefreshStore.find(opD.getId());
        assertEquals("SUPERSEDED", afterSuperseded.getState());
        assertEquals("REFRESH_SUPERSEDED", afterSuperseded.getErrorCode());

        // 场景 E：正常通过 transformRefreshedFileModel 完整本地推演成功收敛为 SUCCEEDED 并盖章 fileModelInputFingerprint
        ObjectId taskE = seedFileSyncTask("tm02610-e", excelConnId, "report_e.xlsx", "v1");
        trackedTaskIds.add(taskE.toHexString());
        TaskDto taskDtoE = taskService.findById(taskE, adminId.user());
        TableNode fileSourceNodeE = (TableNode) taskDtoE.getDag().getNode("file-src");
        String expectedFingerprint = FileSchemaRefreshStore.inputFingerprint(fileSourceNodeE);

        FileSchemaRefreshStore.Operation opE = createPendingFileOp(taskE, "file-src", "v1", Date.from(Instant.now().plusSeconds(60)));
        opE.setModel(fileSourceModel(taskE, "file-src", excelConnId, "fresh_excel_col"));
        opE.setInputFingerprint(expectedFingerprint);
        mongoTemplate.getCollection(COLL_FILE_REFRESH_OP).updateOne(
                new Document("_id", opE.getId()),
                new Document("$set", new Document("inputFingerprint", expectedFingerprint)));

        assertTrue(transformSchemaService.transformRefreshedFileModel(taskDtoE, opE, adminId.user()));

        FileSchemaRefreshStore.Operation afterSuccess = fileSchemaRefreshStore.find(opE.getId());
        assertEquals("SUCCEEDED", afterSuccess.getState(), "完整文件刷新推演必须收敛为 SUCCEEDED");
        assertNotNull(afterSuccess.getPublishedModel());
        Document stampedMeta = mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .find(new Document("taskId", taskE.toHexString()).append("nodeId", "file-src")
                        .append("transformUuid", afterSuccess.getTransformId()))
                .first();
        assertNotNull(stampedMeta, "成功发布后源节点模型必须已持久化");
        assertEquals(expectedFingerprint, stampedMeta.getString("fileModelInputFingerprint"),
                "成功发布后必须在源节点模型上盖章 fileModelInputFingerprint");
    }

    // ==================== TM-02.6-11 ====================

    @Test
    @DisplayName("TM-02.6-11 文件源普通推演单调 UUID、重载 409 冲突、空白 UUID 运行时 DDL 发布与错误释放租约")
    void tm02_6_11_fileOrdinaryMonotonicUuidReload409ConflictRuntimeDdlAndErrorRelease() {
        String excelType = "excel";
        String excelPdkHash = "pdk-excel2-" + shortId();
        seedPublicDatabaseType("excel", excelPdkHash, excelType, MYSQL_EXPRESSION);
        ObjectId excelConnId = seedPdkConnection(seed.uniqueName("excel-src2"), excelType, "excel", excelPdkHash);
        seedDatabaseMeta(excelConnId, excelType, "excel");

        // 1. nextFileTransformId 严格大于 task.transformUuid 且连续调用单调递增
        TaskDto dummy = new TaskDto();
        long highBase = System.currentTimeMillis() + 86_400_000L;
        dummy.setTransformUuid(String.valueOf(highBase));
        String id1 = TransformSchemaService.nextFileTransformId(dummy, System.currentTimeMillis());
        String id2 = TransformSchemaService.nextFileTransformId(dummy, System.currentTimeMillis());
        assertTrue(Long.parseLong(id1) > highBase, "nextFileTransformId 必须严格大于 task.transformUuid");
        assertTrue(Long.parseLong(id2) > Long.parseLong(id1), "连续调用 nextFileTransformId 必须严格单调递增");

        // 2. 并发重载触发 HTTP 409 FILE_SCHEMA_RELOAD_CONFLICT
        ObjectId conflictTaskId = seedFileSyncTask("tm02611-409", excelConnId, "c.xlsx", "v1");
        trackedTaskIds.add(conflictTaskId.toHexString());
        TaskDto conflictTask = taskService.findById(conflictTaskId, adminId.user());
        // 先占住同任务的重载租约（令第二次 beginOrdinaryTransform 失败且 savingFileEdit=false，直接触发 409）
        String activeReloadId = TransformSchemaService.nextFileTransformId(conflictTask, System.currentTimeMillis());
        assertTrue(fileSchemaRefreshStore.beginOrdinaryTransform(conflictTask, activeReloadId, Set.of("file-src")));

        FileSchemaRefreshService.RefreshRequestException ex409 = assertThrows(
                FileSchemaRefreshService.RefreshRequestException.class,
                () -> transformSchemaService.transformReloadedFileSchema(conflictTask, adminId.user(),
                        Set.of("file-src"), System.currentTimeMillis() + 5_000L));
        assertEquals(HttpStatus.CONFLICT, ex409.getStatusCode());
        assertEquals("FILE_SCHEMA_RELOAD_CONFLICT", ex409.getReason());

        // 3. 回调 transformUuid 为空且 saveLegacyDag != null 并含运行时增量 -> 走 publishRuntimeDdl 落库并记录当前 DAG 历史
        ObjectId ddlTaskId = seedFileSyncTask("tm02611-ddl", excelConnId, "ddl.xlsx", "v1");
        trackedTaskIds.add(ddlTaskId.toHexString());
        seedInitialTaskVirtualMeta(ddlTaskId, "tgt-node", "6000000000001", "tgt_ddl.xlsx");
        String ddlQn = "T_excel_ddl_" + excelConnId.toHexString() + "_" + ddlTaskId.toHexString();
        TransformerWsMessageResult runtimeDdl = new TransformerWsMessageResult();
        runtimeDdl.setTaskId(ddlTaskId.toHexString());
        runtimeDdl.setTransformUuid("   ");
        runtimeDdl.setBatchInsertMetaDataList(new ArrayList<>(List.of(
                virtualMetaWithOrderedFields(ddlTaskId, "file-src", ddlQn, "ddl.xlsx", Arrays.asList("id", "runtime_added")))));

        transformSchemaService.transformerResultWithHistoryV2(adminId.user(), runtimeDdl, () -> { });

        assertEquals(Arrays.asList("id", "runtime_added"), readOrderedFieldNames(ddlQn),
                "空白 UUID + saveLegacyDag!=null + 运行时增量必须通过 publishRuntimeDdl 落库元数据");
        assertEquals(1L, mongoTemplate.getCollection(COLL_DDL_TASK_HISTORIES)
                .countDocuments(new Document("taskId", ddlTaskId.toHexString())),
                "publishRuntimeDdl 必须针对当前已保存 DAG 写入 DDlTaskHistories");

        // 4. 普通文件推演回调含非空错误 map -> 仅调用 finishOrdinaryTransform 释放租约，绝不置 transformed=true
        ObjectId errFileTaskId = seedFileSyncTask("tm02611-err", excelConnId, "err.xlsx", "v1");
        trackedTaskIds.add(errFileTaskId.toHexString());
        TaskDto errFileTask = taskService.findById(errFileTaskId, adminId.user());
        String errTransformId = TransformSchemaService.nextFileTransformId(errFileTask, System.currentTimeMillis());
        assertTrue(fileSchemaRefreshStore.beginOrdinaryTransform(errFileTask, errTransformId));

        TransformerWsMessageResult fileErrRes = new TransformerWsMessageResult();
        fileErrRes.setTaskId(errFileTaskId.toHexString());
        fileErrRes.setTransformUuid(errTransformId);
        fileErrRes.setTransformSchema(Map.of("file-src",
                Collections.singletonList(new Message("error", "excel parse error", null, null))));

        transformSchemaService.transformerResult(adminId.user(), fileErrRes, false);

        Document taskAfterFileErr = seed.findTaskDoc(errFileTaskId);
        assertEquals(Boolean.FALSE, taskAfterFileErr.getBoolean("transformed"),
                "文件源普通推演返回错误 map 时绝不得置 transformed=true");
        assertNull(taskAfterFileErr.get("fileModelOrdinaryDeadline"),
                "文件源普通推演返回错误 map 后必须通过 finishOrdinaryTransform 释放普通推演租约");
    }

    private void postGzipV2(String path, TransformerWsMessageResult payload) throws Exception {
        MvcResult result = mockMvc.perform(asUser(post(path)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(gzipBase64JsonString(payload)), adminId.user()))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode root = MAPPER.readTree(result.getResponse().getContentAsString());
        assertEquals("ok", root.path("code").asText(), path + " 返回异常: " + root);
    }

    private static String gzipBase64JsonString(TransformerWsMessageResult payload) {
        String rawJson = JsonUtil.toJsonUseJackson(payload);
        byte[] gz = GZIPUtil.gzip(rawJson.getBytes(StandardCharsets.UTF_8));
        String b64 = Base64.getEncoder().encodeToString(gz);
        return JsonUtil.toJsonUseJackson(b64);
    }

    private static TransformerWsMessageDto decodeTransformerPayload(String gzipBase64) {
        assertNotNull(gzipBase64, "MessageQueue transformer 载荷 data 不得为 null");
        String decodedJson = new String(GZIPUtil.unGzip(Base64.getDecoder().decode(gzipBase64)), StandardCharsets.UTF_8);
        return JsonUtil.parseJsonUseJackson(decodedJson, TransformerWsMessageDto.class);
    }

    private List<String> readOrderedFieldNames(String qualifiedName) {
        Document meta = mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .find(new Document("qualified_name", qualifiedName)).first();
        assertNotNull(meta, "未找到已落库元数据: " + qualifiedName);
        List<Document> fields = meta.getList("fields", Document.class);
        List<String> names = new ArrayList<>();
        if (fields != null) {
            fields.stream()
                    .filter(f -> !Boolean.TRUE.equals(f.getBoolean("is_deleted")))
                    .sorted((a, b) -> Integer.compare(
                            a.getInteger("columnPosition", Integer.MAX_VALUE),
                            b.getInteger("columnPosition", Integer.MAX_VALUE)))
                    .forEach(f -> names.add(f.getString("field_name")));
        }
        return names;
    }

    private MetadataInstancesDto virtualMetaWithOrderedFields(
            ObjectId taskId, String nodeId, String qualifiedName, String tableName, List<String> fieldNames) {
        MetadataInstancesDto dto = new MetadataInstancesDto();
        dto.setTaskId(taskId.toHexString());
        dto.setNodeId(nodeId);
        dto.setName(tableName);
        dto.setOriginalName(tableName);
        dto.setAncestorsName(tableName);
        dto.setMetaType("table");
        dto.setSourceType("VIRTUAL");
        dto.setQualifiedName(qualifiedName);
        dto.setLastUpdate(System.currentTimeMillis());
        List<Field> fields = new ArrayList<>();
        int pos = 1;
        for (String name : fieldNames) {
            Field f = new Field();
            f.setFieldName(name);
            f.setOriginalFieldName(name);
            f.setDataType("varchar(64)");
            f.setColumnPosition(pos++);
            fields.add(f);
        }
        dto.setFields(fields);
        return dto;
    }

    private MetadataInstancesDto fileSourceModel(ObjectId taskId, String nodeId, ObjectId connId, String fieldName) {
        MetadataInstancesDto dto = new MetadataInstancesDto();
        dto.setTaskId(taskId.toHexString());
        dto.setNodeId(nodeId);
        dto.setName("report_e.xlsx");
        dto.setOriginalName("report_e.xlsx");
        dto.setAncestorsName("report_e.xlsx");
        dto.setMetaType("table");
        dto.setSourceType("VIRTUAL");
        dto.setQualifiedName(MetaDataBuilderUtils.generatePdkQualifiedName(
                "table", connId.toHexString(), "report_e.xlsx", "excel", "tapdata", "1.0-SNAPSHOT", taskId.toHexString()));
        dto.setLastUpdate(System.currentTimeMillis());
        SourceDto sourceDto = new SourceDto();
        sourceDto.set_id(connId.toHexString());
        sourceDto.setName("excel-src");
        sourceDto.setDatabase_type("excel");
        dto.setSource(sourceDto);
        Field f = new Field();
        f.setFieldName(fieldName);
        f.setOriginalFieldName(fieldName);
        f.setPreviousFieldName(fieldName);
        f.setDataType("varchar(64)");
        f.setColumnPosition(1);
        dto.setFields(new ArrayList<>(List.of(f)));
        return dto;
    }

    private FileSchemaRefreshStore.Operation createPendingFileOp(ObjectId taskId, String nodeId, String editVersion, Date deadline) {
        FileSchemaRefreshStore.Operation op = new FileSchemaRefreshStore.Operation();
        op.setId("op-" + UUID.randomUUID());
        op.setTaskId(taskId);
        op.setNodeId(nodeId);
        op.setRequestId("req-" + shortId());
        op.setEditVersion(editVersion);
        op.setState("PENDING");
        op.setDeadline(deadline);
        fileSchemaRefreshStore.insert(op);
        trackedOpIds.add(op.getId());
        return op;
    }

    private ObjectId seedFieldModTypeSyncTask(String prefix) {
        Document src = new Document("id", "src-node").append("type", "table").append("name", "orders")
                .append("connectionId", srcConnId.toHexString()).append("databaseType", dbType).append("tableName", "orders");
        Document mod = new Document("id", "mod-node").append("type", "field_mod_type_processor").append("name", "mod-type")
                .append("operations", List.of(new Document("id", "op1").append("field", "order_date")
                        .append("op", "CONVERT").append("operand", "DateOnly")));
        Document tgt = new Document("id", "tgt-node").append("type", "table").append("name", "orders_out")
                .append("connectionId", tgtConnId.toHexString()).append("databaseType", dbType).append("tableName", "orders_out");
        Document dag = new Document("nodes", Arrays.asList(src, mod, tgt))
                .append("edges", Arrays.asList(
                        new Document("source", "src-node").append("target", "mod-node"),
                        new Document("source", "mod-node").append("target", "tgt-node")));
        return seed.seedTask(new Document()
                .append("name", seed.uniqueName(prefix))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("transformed", false)
                .append("dag", dag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
    }

    private ObjectId seedSimpleSyncTask(String prefix, String transformUuid) {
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
                .append("transformed", false)
                .append("transformUuid", transformUuid)
                .append("dag", dag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
    }

    private ObjectId seedJsSyncTaskForRouting(
            String prefix, String accessNodeType, List<String> processIds, boolean fileSource) {
        String sourceDbType = fileSource ? "excel" : dbType;
        ObjectId sConnId = srcConnId;
        if (fileSource) {
            String excelHash = "pdk-ex-rt-" + shortId();
            seedPublicDatabaseType("excel", excelHash, "excel", MYSQL_EXPRESSION);
            sConnId = seedPdkConnection(seed.uniqueName("ex-rt"), "excel", "excel", excelHash);
            seedDatabaseMeta(sConnId, "excel", "excel");
        }
        Document src = new Document("id", "src-node").append("type", "table").append("name", "orders")
                .append("connectionId", sConnId.toHexString()).append("databaseType", sourceDbType).append("tableName", "orders");
        Document js = new Document("id", "js-node").append("type", "js_processor").append("name", "js")
                .append("script", "function process(r){ return r; }");
        Document tgt = new Document("id", "tgt-node").append("type", "table").append("name", "orders_out")
                .append("connectionId", tgtConnId.toHexString()).append("databaseType", dbType).append("tableName", "orders_out");
        Document dag = new Document("nodes", Arrays.asList(src, js, tgt))
                .append("edges", Arrays.asList(
                        new Document("source", "src-node").append("target", "js-node"),
                        new Document("source", "js-node").append("target", "tgt-node")));
        Document taskDoc = new Document()
                .append("name", seed.uniqueName(prefix))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("transformed", false)
                .append("editVersion", "v1")
                .append("accessNodeType", accessNodeType)
                .append("accessNodeProcessIdList", processIds)
                .append("dag", dag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername());
        return seed.seedTask(taskDoc);
    }

    private ObjectId seedFileSyncTask(String prefix, ObjectId fileConnId, String tableName, String editVersion) {
        Document src = new Document("id", "file-src").append("type", "table").append("name", tableName)
                .append("connectionId", fileConnId.toHexString()).append("databaseType", "excel")
                .append("tableName", tableName)
                .append("nodeConfig", new Document("filePath", "/" + tableName).append("headerLine", 1));
        Document tgt = new Document("id", "tgt-node").append("type", "table").append("name", "tgt_" + tableName)
                .append("connectionId", tgtConnId.toHexString()).append("databaseType", dbType)
                .append("tableName", "tgt_" + tableName);
        Document dag = new Document("nodes", Arrays.asList(src, tgt))
                .append("edges", Collections.singletonList(new Document("source", "file-src").append("target", "tgt-node")));
        return seed.seedTask(new Document()
                .append("name", seed.uniqueName(prefix))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("transformed", false)
                .append("editVersion", editVersion)
                .append("dag", dag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
    }

    private ObjectId seedMigrateTaskWithSyncObjects(String prefix, String tgtNodeId, List<String> objectNames) {
        Document src = new Document("id", "src-" + shortId()).append("type", "database").append("name", "src-db")
                .append("connectionId", srcConnId.toHexString()).append("databaseType", dbType)
                .append("tableNames", objectNames);
        Document tgt = new Document("id", tgtNodeId).append("type", "database").append("name", "tgt-db")
                .append("connectionId", tgtConnId.toHexString()).append("databaseType", dbType)
                .append("syncObjects", List.of(new Document("type", "table").append("objectNames", objectNames)));
        Document dag = new Document("nodes", Arrays.asList(src, tgt))
                .append("edges", Collections.singletonList(new Document("source", src.getString("id")).append("target", tgtNodeId)));
        return seed.seedTask(new Document()
                .append("name", seed.uniqueName(prefix))
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("dag", dag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
    }

    private void seedWsTransformer(String dataFlowId, String stageId, int finished, int total, long pingTime) {
        ObjectId id = new ObjectId();
        // 注：MetadataTransformerEntity#beginTimestamp 为 int 字段（与 Dto 的 long 错配），写入毫秒 long 会触发 Spring Data ConversionFailedException 溢出
        int beginTimestampInt = (int) (System.currentTimeMillis() / 1000L - 5L);
        mongoTemplate.getCollection(COLL_METADATA_TRANSFORMER).insertOne(new Document("_id", id)
                .append("dataFlowId", dataFlowId)
                .append("stageId", stageId)
                .append("status", MetadataTransformerDto.StatusEnum.running.name())
                .append("finished", finished)
                .append("total", total)
                .append("beginTimestamp", beginTimestampInt)
                .append("pingTime", pingTime)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        seed.track(COLL_METADATA_TRANSFORMER, id);
    }

    private void registerCapturingWebSocketSession(String sessionId, List<String> capturedPayloads) throws Exception {
        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn(sessionId);
        when(session.isOpen()).thenReturn(true);
        doAnswer(inv -> {
            Object msg = inv.getArgument(0);
            if (msg instanceof TextMessage tm) {
                capturedPayloads.add(tm.getPayload());
            }
            return null;
        }).when(session).sendMessage(any());
        WebSocketManager.addSession(new WebSocketInfo(sessionId, null, null, adminId.user().getUserId(), session, "127.0.0.1"));
        registeredWsSessions.add(sessionId);
    }

    private static void registerTransformPushListener(String dataFlowId, String sessionId) {
        TransformerStatusPushHandler.transformMap
                .computeIfAbsent(dataFlowId, k -> new ArrayList<>())
                .add(new TransformCache(sessionId, sessionId));
    }

    private void seedPublicDatabaseType(String pdkId, String pdkHash, String type, String expression) {
        ObjectId id = seed.seedDatabaseType(pdkId, pdkHash, type, expression);
        mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).updateOne(
                new Document("_id", id), new Document("$set", new Document("scope", "public")));
        seed.evictAllCaches();
    }

    private void seedInitialTaskVirtualMeta(ObjectId taskId, String nodeId, String transformUuid, String tableName) {
        ObjectId id = new ObjectId();
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(new Document("_id", id)
                .append("taskId", taskId.toHexString())
                .append("nodeId", nodeId)
                .append("transformUuid", transformUuid)
                .append("original_name", tableName)
                .append("name", tableName)
                .append("ancestorsName", tableName)
                .append("meta_type", "table")
                .append("sourceType", "VIRTUAL")
                .append("qualified_name", "INIT_" + nodeId + "_" + tableName + "_" + taskId.toHexString())
                .append("lastUpdate", System.currentTimeMillis())
                .append("fields", List.of(new Document("field_name", "id").append("original_field_name", "id")
                        .append("data_type", "bigint").append("columnPosition", 1)))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date()));
        seed.track(TmTestData.COLL_METADATA_INSTANCES, id);
    }

    private void seedDatabaseMeta(ObjectId connId, String type, String pdkIdVal) {
        ObjectId id = new ObjectId();
        Document connDoc = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        String connName = connDoc.getString("name");
        String qn = MetaDataBuilderUtils.generatePdkQualifiedName(
                "database", connId.toHexString(), null, pdkIdVal, "tapdata", "1.0-SNAPSHOT", null);
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(new Document("_id", id)
                .append("original_name", connName)
                .append("name", connName)
                .append("meta_type", "database")
                .append("sourceType", "SOURCE")
                .append("qualified_name", qn)
                .append("lastUpdate", System.currentTimeMillis())
                .append("source", new Document("_id", connId.toHexString()).append("name", connName).append("database_type", type))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date()));
        seed.track(TmTestData.COLL_METADATA_INSTANCES, id);
    }

    private void seedSourceTableMeta(ObjectId connId, String type, String tableName) {
        ObjectId id = new ObjectId();
        Document connDoc = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        String connName = connDoc.getString("name");
        String qn = MetaDataBuilderUtils.generatePdkQualifiedName(
                "table", connId.toHexString(), tableName, dbPdkId, "tapdata", "1.0-SNAPSHOT", null);
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(new Document("_id", id)
                .append("original_name", tableName)
                .append("name", tableName)
                .append("ancestorsName", tableName)
                .append("meta_type", "table")
                .append("sourceType", "SOURCE")
                .append("qualified_name", qn)
                .append("lastUpdate", System.currentTimeMillis())
                .append("source", new Document("_id", connId.toHexString()).append("name", connName).append("database_type", type))
                .append("fields", List.of(
                        new Document("field_name", "id").append("original_field_name", "id")
                                .append("previousFieldName", "id").append("data_type", "bigint")
                                .append("primary_key_position", 1).append("primaryKey", true).append("columnPosition", 1),
                        new Document("field_name", "order_date").append("original_field_name", "order_date")
                                .append("previousFieldName", "order_date").append("data_type", "varchar(32)")
                                .append("primary_key_position", 0).append("primaryKey", false).append("columnPosition", 2)))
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
