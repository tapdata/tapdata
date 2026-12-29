package com.tapdata.tm.servingindex;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.ds.service.impl.DataSourceServiceImpl;
import com.tapdata.tm.group.constant.GroupConstants;
import com.tapdata.tm.group.service.GroupInfoService;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.module.dto.ModulesDto;
import com.tapdata.tm.module.dto.ServingIndex;
import com.tapdata.tm.module.dto.ServingIndexField;
import com.tapdata.tm.module.dto.ServingIndexImportResult;
import com.tapdata.tm.module.dto.ServingIndexLandingSummary;
import com.tapdata.tm.module.dto.ServingIndexLandingWorkList;
import com.tapdata.tm.module.dto.ServingIndexPreviewResult;
import com.tapdata.tm.module.dto.ServingIndexTargetOutcome;
import com.tapdata.tm.task.bean.TaskUpAndLoadDto;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveOutputStream;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.web.multipart.MultipartFile;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * TM-07.5（tapdata/tapdata-baseit#41，PR 按路径触发，L2 跨组件载体，4 条原子用例 TM-07.5-07 ~ TM-07.5-10）：
 * ServingIndex queryIndexes pipe 引擎路由、工程包干跑预览 previewIndexes、导入自动落地 landAfterImport/importIndexes
 * 与三类防静默假绿故障注入（读回超时禁建 / 连接器吞 85/86 谎报复核揭穿 / 多表不首错即停）。
 */
@Tag("tm-l2")
@DisplayName("TM-07.5 服务索引跨组件引擎路由、工程包预览/落地与故障注入防假绿（L2 跨组件）")
class ServingIndexLandingCrossComponentIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Autowired
    private DataSourceServiceImpl dataSourceService;

    @Autowired
    private ServingIndexController servingIndexController;

    @Autowired
    private ServingIndexService servingIndexService;

    @Autowired
    private ServingIndexRendezvous rendezvous;

    @Autowired
    private ServingIndexLandingService servingIndexLandingService;

    @Autowired
    private GroupInfoService groupInfoService;

    private String runTag;
    private MultiTenantAuthFixture.Identity admin;
    private final List<String> trackedReceivers = new ArrayList<>();
    private ScheduledExecutorService stubScheduler;

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        runTag = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        admin = auth.admin("tm075l2-" + runTag);
    }

    @AfterEach
    void tearDownStubAndQueues() {
        if (stubScheduler != null) {
            stubScheduler.shutdownNow();
            stubScheduler = null;
        }
        if (!trackedReceivers.isEmpty()) {
            mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE)
                    .deleteMany(new Document("$or", List.of(
                            new Document("receiver", new Document("$in", trackedReceivers)),
                            new Document("sender", new Document("$in", trackedReceivers)))));
            trackedReceivers.clear();
        }
        mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE)
                .deleteMany(new Document("sender", new Document("$regex", "tm-si-landing:|client-075-" + runTag)));
    }

    // ==================== TM-07.5-07 ====================

    @Test
    @DisplayName("TM-07.5-07 POST /api/serving-indexes/query/{connectionId} 非阻塞发射 queryIndexes pipe、优先引擎路由与无引擎/缺连接")
    void tm07_5_07_queryIndexesPipeRoutingPriorityEngineOfflineAndMissingConnection() throws Exception {
        String agentA = "eng-a-" + runTag;
        String agentPriority = "eng-prio-" + runTag;
        trackedReceivers.addAll(List.of(agentA, agentPriority));

        // 1. 连接不存在 -> Controller 抛 IllegalArgumentException("connection is empty")，经 HTTP 返回非 ok 错误码
        QueryIndexesRequest missingReq = new QueryIndexesRequest();
        missingReq.setTableName("orders");
        missingReq.setReqId("r-missing-" + runTag);
        missingReq.setClientId("client-075-" + runTag);
        String missingConnId = new ObjectId().toHexString();
        IllegalArgumentException missingEx = assertThrows(IllegalArgumentException.class,
                () -> servingIndexController.queryIndexes(missingConnId, missingReq));
        assertTrue(missingEx.getMessage().contains("connection is empty"), missingEx.getMessage());

        String httpErrBody = mockMvc.perform(asUser(
                        post("/api/serving-indexes/query/" + missingConnId)
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(MAPPER.writeValueAsString(missingReq)), admin.user()))
                .andReturn().getResponse().getContentAsString();
        assertFalse("ok".equals(MAPPER.readTree(httpErrBody).path("code").asText()),
                "缺失连接经 HTTP 必须返回错误响应: " + httpErrBody);

        // 2. 手工指定引擎组 + priorityProcessId，先测无在线引擎安全返回不发消息
        String groupId = "grp-" + runTag;
        seed.seedRawBson("AgentGroup", new Document()
                .append("groupId", groupId)
                .append("name", "si-grp-" + runTag)
                .append("agentIds", List.of(agentA, agentPriority))
                .append("is_delete", false)
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId()));

        ObjectId connId = seed.seedConnection("si-conn-" + runTag, "MongoDB", "hash-mongo-" + runTag, Map.of(), admin.user());
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", connId),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name())
                        .append("accessNodeProcessId", groupId)
                        .append("priorityProcessId", agentPriority)));

        QueryIndexesRequest noAgentReq = new QueryIndexesRequest();
        noAgentReq.setTableName("orders");
        noAgentReq.setReqId("r-no-agent-" + runTag);
        noAgentReq.setClientId("client-075-" + runTag);
        mockMvc.perform(asUser(post("/api/serving-indexes/query/" + connId.toHexString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(noAgentReq)), admin.user()))
                .andExpect(status().isOk());
        assertTrue(seed.findMessageQueueDocs(agentPriority).isEmpty(), "无在线引擎时不得发射 pipe 消息");

        // 3. 上线双引擎：验证引擎组 + priorityProcessId 精准命中优先引擎 agentPriority
        seed.seedOnlineWorker(agentA, admin.user());
        seed.seedOnlineWorker(agentPriority, admin.user());

        QueryIndexesRequest okReq = new QueryIndexesRequest();
        okReq.setTableName("orders");
        okReq.setReqId("r-ok-" + runTag);
        okReq.setClientId("client-075-" + runTag);
        mockMvc.perform(asUser(post("/api/serving-indexes/query/" + connId.toHexString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(okReq)), admin.user()))
                .andExpect(status().isOk());

        List<Document> msgs = seed.findMessageQueueDocs(agentPriority);
        assertEquals(1, msgs.size(), "引擎组必须命中 priorityProcessId 发射 queryIndexes pipe");
        Document mq = msgs.get(0);
        Document data = mq.get("data", Document.class);
        assertAll("queryIndexes pipe 信封与载荷字段完整精准",
                () -> assertEquals("pipe", mq.getString("type")),
                () -> assertEquals("client-075-" + runTag, mq.getString("sender")),
                () -> assertEquals(agentPriority, mq.getString("receiver")),
                () -> assertEquals("queryIndexes", data.getString("type")),
                () -> assertEquals("orders", data.getString("tableName")),
                () -> assertEquals("r-ok-" + runTag, data.getString("reqId")),
                () -> assertNotNull(data.get("connections"))
        );

        // 4. 手工指定单引擎 MANUALLY_SPECIFIED_BY_THE_USER -> 精准路由至指定引擎 agentA
        ObjectId singleConnId = seed.seedConnection("si-single-" + runTag, "MongoDB", "hash-mongo-" + runTag, Map.of(), admin.user());
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", singleConnId),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                        .append("accessNodeProcessId", agentA)));
        QueryIndexesRequest singleReq = new QueryIndexesRequest();
        singleReq.setTableName("orders_single");
        singleReq.setReqId("r-single-" + runTag);
        singleReq.setClientId("client-075-" + runTag);
        mockMvc.perform(asUser(post("/api/serving-indexes/query/" + singleConnId.toHexString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(singleReq)), admin.user()))
                .andExpect(status().isOk());
        assertEquals(1, seed.findMessageQueueDocs(agentA).size(), "手工指定单引擎必须精准路由至 agentA");
    }

    // ==================== TM-07.5-08 ====================

    @Test
    @DisplayName("TM-07.5-08 工程包索引干跑预览 previewIndexes/preview：只读回比对、待落地连接乐观计划且零 createIndex 下发")
    void tm07_5_08_previewIndexesDryRunAndPendingConnectionPlanZeroCreate() throws Exception {
        String agentId = "eng-prev-" + runTag;
        trackedReceivers.add(agentId);
        seed.seedOnlineWorker(agentId, admin.user());

        // 已有目标连接（在库中存在）
        ObjectId existingConnId = seed.seedConnection("mongo-existing-" + runTag, "MongoDB", "hash-m", Map.of(), admin.user());
        DataSourceConnectionDto existingConn = dataSourceService.findById(existingConnId);

        // 包内首次部署待落地连接（在库中尚不存在，但打包在 Connection.json 里）
        DataSourceConnectionDto pendingConn = new DataSourceConnectionDto();
        pendingConn.setId(new ObjectId());
        pendingConn.setName("mongo-pending-" + runTag);
        pendingConn.setDatabase_type("MongoDB");

        ModulesDto modExisting = packagedModule("api-exist-" + runTag, existingConnId.toHexString(), "ORDERS",
                List.of(
                        collectedIndex("idx_already", false, new ServingIndexField("order_no", true)),
                        collectedIndex("idx_missing", true, new ServingIndexField("customer_id", true))));
        ModulesDto modPending = packagedModule("api-pending-" + runTag, pendingConn.getId().toHexString(), "INVOICES",
                List.of(collectedIndex("idx_inv", false, new ServingIndexField("invoice_no", true))));

        List<String> observedActionTypes = new CopyOnWriteArrayList<>();
        startEngineStub(agentId, pipeData -> {
            observedActionTypes.add(pipeData.getString("type"));
            if ("queryIndexes".equals(pipeData.getString("type"))) {
                return Map.of("result", Map.of(
                        "reqId", pipeData.getString("reqId"),
                        "indexes", List.of(
                                wireTapIndex("order_no_1", false, "order_no", true),
                                wireTapIndex("extra_target_idx", false, "legacy_col", true))));
            }
            return null;
        });

        MultipartFile tarPkg = buildTarPackage(List.of(modExisting, modPending), List.of(existingConn, pendingConn));
        ServingIndexPreviewResult preview = groupInfoService.previewIndexes(tarPkg, admin.user());

        assertAll("previewIndexes 准确输出 add/skip/extra 与待落地连接乐观计划，且全程零 createIndex 下发",
                () -> assertTrue(observedActionTypes.contains("queryIndexes")),
                () -> assertFalse(observedActionTypes.contains("createIndex"), "dry-run 严禁下发 createIndex pipe"),
                () -> assertEquals(2, preview.getAdd().size(), "1 条目标缺失 + 1 条待落地连接乐观计划"),
                () -> assertNotNull(preview.getReport()),
                () -> assertEquals(1, preview.getReport().getTargets().size()),
                () -> assertEquals(1, preview.getReport().getTargets().get(0).getSkip().size(), "目标已存在的 order_no:asc 应入 skip"),
                () -> assertEquals(1, preview.getReport().getTargets().get(0).getExtra().size(), "目标多出的 legacy_col:asc 应入 extra"),
                () -> assertTrue(preview.getReport().getUnresolved().isEmpty(), "包内待落地连接走乐观计划，不得误报 CONNECTION_UNRESOLVED")
        );
    }

    // ==================== TM-07.5-09 ====================

    @Test
    @DisplayName("TM-07.5-09 工程包导入自动落地 importIndexes/landAfterImport 全链路：前置读回→差集建→建后复核→二次幂等")
    void tm07_5_09_importIndexesFullFlowWirePurityVerifyCreatedAndIdempotentRerun() throws Exception {
        String agentId = "eng-land-" + runTag;
        trackedReceivers.add(agentId);
        seed.seedOnlineWorker(agentId, admin.user());

        ObjectId targetConnId = seed.seedConnection("mongo-land-" + runTag, "MongoDB", "hash-m", Map.of(), admin.user());
        DataSourceConnectionDto targetConn = dataSourceService.findById(targetConnId);

        ServingIndex declaredNew = collectedIndex("src_display_name", true, new ServingIndexField("biz_key", false));
        declaredNew.setAttribution("COLLECTED_BY_THIS_API");
        declaredNew.setAttributionApi("old-api-label");
        ServingIndex declaredExisting = collectedIndex("src_exist", false, new ServingIndexField("tenant_id", true));
        ModulesDto mod = packagedModule("api-land-" + runTag, targetConnId.toHexString(), "CUSTOMERS",
                List.of(declaredNew, declaredExisting));

        // 模拟目标库物理索引存储（初始仅有 tenant_id:asc 与 extra_col:asc）
        List<Map<String, Object>> targetDbIndexes = new CopyOnWriteArrayList<>(List.of(
                wireTapIndex("tenant_id_1", false, "tenant_id", true),
                wireTapIndex("extra_keep_1", false, "extra_col", true)));
        List<Map<String, Object>> capturedCreateWireIndexes = new CopyOnWriteArrayList<>();

        startEngineStub(agentId, pipeData -> {
            String type = pipeData.getString("type");
            String reqId = pipeData.getString("reqId");
            if ("queryIndexes".equals(type)) {
                return Map.of("result", Map.of("reqId", reqId, "indexes", new ArrayList<>(targetDbIndexes)));
            }
            if ("createIndex".equals(type)) {
                List<Document> reqIndexes = pipeData.getList("indexes", Document.class);
                List<String> createdNames = new ArrayList<>();
                for (Document idxDoc : reqIndexes) {
                    capturedCreateWireIndexes.add(new LinkedHashMap<>(idxDoc));
                    String name = idxDoc.getString("name");
                    Boolean unique = idxDoc.getBoolean("unique");
                    List<Document> fs = idxDoc.getList("fields", Document.class);
                    List<Map<String, Object>> tapFields = new ArrayList<>();
                    for (Document f : fs) {
                        tapFields.add(Map.of("name", f.getString("field"), "fieldAsc", f.getBoolean("asc")));
                    }
                    targetDbIndexes.add(Map.of("name", name, "unique", Boolean.TRUE.equals(unique), "indexFields", tapFields));
                    createdNames.add(name);
                }
                return Map.of("result", Map.of("reqId", reqId, "created", createdNames, "failed", List.of()));
            }
            return null;
        });

        MultipartFile tarPkg = buildTarPackage(List.of(mod), List.of(targetConn));

        // 第一次执行：仅建缺口 biz_key:desc、toWireIndexes 不泄展示字段、建后复核 createVerified=true、保留 extra
        ServingIndexImportResult firstRun = groupInfoService.importIndexes(tarPkg, admin.user());
        assertAll("首次落地仅建缺口、wire 载荷纯净且建后复核通过",
                () -> assertEquals(1, capturedCreateWireIndexes.size()),
                () -> assertFalse(capturedCreateWireIndexes.get(0).containsKey("collected"), "toWireIndexes 严禁泄露 collected"),
                () -> assertFalse(capturedCreateWireIndexes.get(0).containsKey("attribution"), "toWireIndexes 严禁泄露 attribution"),
                () -> assertFalse(capturedCreateWireIndexes.get(0).containsKey("attributionApi"), "toWireIndexes 严禁泄露 attributionApi"),
                () -> assertEquals(1, firstRun.getDiff().getAdd().size(), "diff.add 必须为真建成的 1 条索引"),
                () -> assertNotNull(firstRun.getReport()),
                () -> assertEquals(1, firstRun.getReport().getTargets().get(0).getSkip().size()),
                () -> assertEquals(1, firstRun.getReport().getTargets().get(0).getExtra().size()),
                () -> assertTrue(firstRun.getReport().getSummary().isClean())
        );

        // 直接调用 landAfterImport 验证第二次重跑：全部 skip、零 createIndex 下发（幂等）
        capturedCreateWireIndexes.clear();
        ServingIndexLandingWorkList secondWork = servingIndexLandingService.landAfterImport(
                List.of(mod), Map.of(targetConnId.toHexString(), targetConn), admin.user());
        ServingIndexTargetOutcome secondOutcome = secondWork.getOutcomes().get(0);
        assertAll("二次重跑全落 skip、零 createIndex 下发（幂等通过）",
                () -> assertTrue(capturedCreateWireIndexes.isEmpty(), "幂等重跑不得再次下发 createIndex"),
                () -> assertTrue(secondOutcome.getPlan().getCreate().isEmpty()),
                () -> assertEquals(2, secondOutcome.getPlan().getSkip().size()),
                () -> assertEquals(1, secondOutcome.getPlan().getExtra().size())
        );
    }

    // ==================== TM-07.5-10 ====================

    @Test
    @DisplayName("TM-07.5-10 索引落地防静默假绿：读回超时禁建、连接器吞 85/86 谎报被复核揭穿与多表不首错即停")
    void tm07_5_10_antiSilentFalseGreenTimeoutLieDetectionAndContinueOnFailure() {
        String agentId = "eng-fault-" + runTag;
        trackedReceivers.add(agentId);
        seed.seedOnlineWorker(agentId, admin.user());

        ObjectId targetConnId = seed.seedConnection("mongo-fault-" + runTag, "MongoDB", "hash-m", Map.of(), admin.user());
        DataSourceConnectionDto targetConn = dataSourceService.findById(targetConnId);

        // Target A: 前置读回超时 -> 立即中止、零 createIndex 下发
        ModulesDto modA = packagedModule("api-a-" + runTag, targetConnId.toHexString(), "TBL_A_TIMEOUT",
                List.of(collectedIndex("idx_a", false, new ServingIndexField("a", true))));
        // Target B: 引擎在 createIndexResult 谎报 created=[biz_desc_-1]，但复核读回不含该签名 -> verifyCreated 移出 created 并入 failed
        ModulesDto modB = packagedModule("api-b-" + runTag, targetConnId.toHexString(), "TBL_B_LIE",
                List.of(collectedIndex("idx_desc", false, new ServingIndexField("biz_desc", false))));
        // Target C: 正常落地 -> 即使 A/B 失败仍须继续完成
        ModulesDto modC = packagedModule("api-c-" + runTag, targetConnId.toHexString(), "TBL_C_OK",
                List.of(collectedIndex("idx_ok", false, new ServingIndexField("ok_col", true))));

        List<String> createCalledTables = new CopyOnWriteArrayList<>();
        List<Map<String, Object>> tableCIndexes = new CopyOnWriteArrayList<>();

        startEngineStub(agentId, pipeData -> {
            String type = pipeData.getString("type");
            String table = pipeData.getString("tableName");
            String reqId = pipeData.getString("reqId");
            if ("TBL_A_TIMEOUT".equals(table)) {
                if ("createIndex".equals(type)) {
                    createCalledTables.add(table);
                }
                return null; // 不回复 -> 触发前置读回超时
            }
            if ("TBL_B_LIE".equals(table)) {
                if ("queryIndexes".equals(type)) {
                    // 无论建前还是建后复核，库里都只有错误方向 biz_desc:asc（模拟连接器吞 85/86 未建成）
                    return Map.of("result", Map.of("reqId", reqId,
                            "indexes", List.of(wireTapIndex("biz_desc_1", false, "biz_desc", true))));
                }
                if ("createIndex".equals(type)) {
                    createCalledTables.add(table);
                    String expectedName = pipeData.getList("indexes", Document.class).get(0).getString("name");
                    return Map.of("result", Map.of("reqId", reqId, "created", List.of(expectedName), "failed", List.of()));
                }
            }
            if ("TBL_C_OK".equals(table)) {
                if ("queryIndexes".equals(type)) {
                    return Map.of("result", Map.of("reqId", reqId, "indexes", new ArrayList<>(tableCIndexes)));
                }
                if ("createIndex".equals(type)) {
                    createCalledTables.add(table);
                    Document idxDoc = pipeData.getList("indexes", Document.class).get(0);
                    String name = idxDoc.getString("name");
                    tableCIndexes.add(wireTapIndex(name, false, "ok_col", true));
                    return Map.of("result", Map.of("reqId", reqId, "created", List.of(name), "failed", List.of()));
                }
            }
            return null;
        });

        // 使用真实 ServingIndexService + 真 Mongo MessageQueue + 真 ServingIndexRendezvous，仅将读回超时收紧到 500ms 提速
        ServingIndexLandingService fastTimeoutLanding = new ServingIndexLandingService(
                servingIndexService, rendezvous, 500L, 2000L);

        ServingIndexLandingWorkList work = fastTimeoutLanding.landAfterImport(
                List.of(modA, modB, modC), Map.of(targetConnId.toHexString(), targetConn), admin.user());

        assertEquals(3, work.getOutcomes().size());
        ServingIndexTargetOutcome outA = work.getOutcomes().get(0);
        ServingIndexTargetOutcome outB = work.getOutcomes().get(1);
        ServingIndexTargetOutcome outC = work.getOutcomes().get(2);
        ServingIndexLandingSummary summary = ServingIndexLandingSummary.of(work);

        assertAll("三类故障注入全部防假绿且单表失败不阻断后续集合",
                () -> assertNotNull(outA.getError(), "Target A 前置读回超时必须记错"),
                () -> assertFalse(createCalledTables.contains("TBL_A_TIMEOUT"), "读回失败绝不能下发 createIndex"),
                () -> assertTrue(outB.isCreateVerified(), "Target B 必须完成建后复核"),
                () -> assertTrue(outB.getCreated().isEmpty(), "谎报成功的索引必须被 verifyCreated 移出 created"),
                () -> assertEquals(1, outB.getFailed().size(), "谎报成功的索引必须追加进 failed"),
                () -> assertTrue(outB.getFailed().get(0).contains("85/86")),
                () -> assertTrue(outC.isSucceeded(), "Target A/B 失败不得阻断 Target C 正常落地"),
                () -> assertEquals(1, outC.getCreated().size()),
                () -> assertTrue(outC.isCreateVerified()),
                () -> assertFalse(summary.isClean()),
                () -> assertTrue(summary.getProblems().size() >= 2, "summarise 必须汇总 A 与 B 全部问题")
        );
    }

    // ==================== Engine Stub & Tar Builders ====================

    private void startEngineStub(String agentId, Function<Document, Map<String, Object>> handler) {
        stubScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "it-si-engine-stub-" + runTag);
            t.setDaemon(true);
            return t;
        });
        stubScheduler.scheduleAtFixedRate(() -> {
            try {
                List<Document> pending = seed.findMessageQueueDocs(agentId);
                for (Document mq : pending) {
                    Object id = mq.get("_id");
                    Document deleted = mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE)
                            .findOneAndDelete(new Document("_id", id));
                    if (deleted == null) {
                        continue;
                    }
                    Document data = deleted.get("data", Document.class);
                    String replyReceiver = deleted.getString("sender");
                    Map<String, Object> replyData = handler.apply(data);
                    if (replyData != null && replyReceiver != null) {
                        mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE).insertOne(new Document("_id", new ObjectId())
                                .append("type", "pipe")
                                .append("sender", agentId)
                                .append("receiver", replyReceiver)
                                .append("data", new Document(replyData)));
                    }
                }
            } catch (Throwable ignored) {
            }
        }, 0L, 40L, TimeUnit.MILLISECONDS);
    }

    private static ModulesDto packagedModule(String name, String connId, String tableName, List<ServingIndex> indexes) {
        ModulesDto m = new ModulesDto();
        m.setId(new ObjectId());
        m.setName(name);
        m.setApiType("defaultApi");
        m.setConnectionId(connId);
        m.setTableName(tableName);
        m.setServingIndexes(new ArrayList<>(indexes));
        return m;
    }

    private static ServingIndex collectedIndex(String name, boolean unique, ServingIndexField... fields) {
        ServingIndex si = new ServingIndex(name, unique, new ArrayList<>(List.of(fields)));
        si.setCollected(true);
        return si;
    }

    private static Map<String, Object> wireTapIndex(String name, boolean unique, String fieldName, boolean asc) {
        return Map.of(
                "name", name,
                "unique", unique,
                "indexFields", List.of(Map.of("name", fieldName, "fieldAsc", asc)));
    }

    private static MultipartFile buildTarPackage(List<ModulesDto> modules, List<DataSourceConnectionDto> connections)
            throws IOException {
        List<TaskUpAndLoadDto> modItems = new ArrayList<>();
        for (ModulesDto m : modules) {
            modItems.add(new TaskUpAndLoadDto(GroupConstants.COLLECTION_MODULES, JsonUtil.toJsonUseJackson(m)));
        }
        List<TaskUpAndLoadDto> connItems = new ArrayList<>();
        for (DataSourceConnectionDto c : connections) {
            connItems.add(new TaskUpAndLoadDto(GroupConstants.COLLECTION_CONNECTION, JsonUtil.toJsonUseJackson(c)));
        }

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (TarArchiveOutputStream taos = new TarArchiveOutputStream(baos)) {
            taos.setLongFileMode(TarArchiveOutputStream.LONGFILE_POSIX);
            addTarEntry(taos, "Module.json", JsonUtil.toJsonUseJackson(modItems).getBytes(StandardCharsets.UTF_8));
            addTarEntry(taos, "Connection.json", JsonUtil.toJsonUseJackson(connItems).getBytes(StandardCharsets.UTF_8));
            taos.finish();
        }
        return new MockMultipartFile("file", "serving-index-pkg.tar", MediaType.APPLICATION_OCTET_STREAM_VALUE, baos.toByteArray());
    }

    private static void addTarEntry(TarArchiveOutputStream taos, String name, byte[] content) throws IOException {
        TarArchiveEntry entry = new TarArchiveEntry(name);
        entry.setSize(content.length);
        taos.putArchiveEntry(entry);
        taos.write(content);
        taos.closeArchiveEntry();
    }
}
