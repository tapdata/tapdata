package com.tapdata.tm.servingindex;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.foreignKeyConstraint.dto.ForeignKeyConstraintDto;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.module.dto.LoadedIndexAttribution;
import com.tapdata.tm.module.dto.LoadedServingIndex;
import com.tapdata.tm.module.dto.ModulesDto;
import com.tapdata.tm.module.dto.ServingIndex;
import com.tapdata.tm.module.dto.ServingIndexField;
import com.tapdata.tm.module.dto.ServingIndexLandingPlan;
import com.tapdata.tm.module.dto.ServingIndexLandingPlanner;
import com.tapdata.tm.module.dto.ServingIndexLandingTarget;
import com.tapdata.tm.module.dto.ServingIndexLandingTargets;
import com.tapdata.tm.module.dto.ServingIndexLandingWorkList;
import com.tapdata.tm.module.dto.UnresolvedServingIndexTarget;
import com.tapdata.tm.module.dto.Where;
import com.tapdata.tm.module.entity.Path;
import com.tapdata.tm.modules.service.ModulesService;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MvcResult;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * TM-07.5（tapdata/tapdata-baseit#41，PR 按路径触发，L1 真 Mongo 载体，6 条原子用例 TM-07.5-01 ~ TM-07.5-06）：
 * 外键约束 SQL 导出、服务索引加载六级优先级矩阵、归因隔离、工程包目标归并规划与 Rendezvous 跨节点消息消费。
 */
@Tag("tm-l1")
@DisplayName("TM-07.5 外键约束 SQL 导出与服务索引加载规划/会合点（L1 真 Mongo）")
class ForeignKeyAndServingIndexMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String COLL_FK = "ForeignKeyConstraint";
    private static final String COLL_MODULES = "Modules";

    @Autowired
    private ModulesService modulesService;

    @Autowired
    private ServingIndexLoadService servingIndexLoadService;

    @Autowired
    private ServingIndexRendezvous rendezvous;

    private String runTag;
    private MultiTenantAuthFixture.Identity admin;
    private final List<String> trackedTaskIds = new ArrayList<>();
    private final List<ObjectId> trackedModuleIds = new ArrayList<>();
    private final List<String> trackedTokens = new ArrayList<>();

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        runTag = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        admin = auth.admin("tm075-" + runTag);
    }

    @AfterEach
    void cleanup() {
        if (!trackedTaskIds.isEmpty()) {
            mongoTemplate.getCollection(COLL_FK)
                    .deleteMany(new Document("taskId", new Document("$in", trackedTaskIds)));
            trackedTaskIds.clear();
        }
        if (!trackedModuleIds.isEmpty()) {
            mongoTemplate.getCollection(COLL_MODULES)
                    .deleteMany(new Document("_id", new Document("$in", trackedModuleIds)));
            trackedModuleIds.clear();
        }
        if (!trackedTokens.isEmpty()) {
            mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE)
                    .deleteMany(new Document("receiver", new Document("$in", trackedTokens)));
            trackedTokens.clear();
        }
    }

    // ==================== TM-07.5-01 ====================

    @Test
    @DisplayName("TM-07.5-01 外键约束 upsertWithWhere 入库更新与 GET /load SQL 文件流精准导出")
    void tm07_5_01_foreignKeyUpsertAndSqlStreamExport() throws Exception {
        String taskId = "fk-task-" + runTag;
        trackedTaskIds.add(taskId);

        ForeignKeyConstraintDto v1 = new ForeignKeyConstraintDto();
        v1.setTaskId(taskId);
        v1.setSqlList(List.of("ALTER TABLE orders ADD CONSTRAINT fk_v1 FOREIGN KEY (uid) REFERENCES users(id);"));

        mockMvc.perform(asUser(post("/api/foreignKeyConstraint/upsertWithWhere")
                        .param("where", "{\"taskId\":\"" + taskId + "\"}")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(v1)), admin.user()))
                .andExpect(status().isOk());

        // 覆盖更新 sqlList（含中文注释以验证 UTF-8 精确字节长度）
        List<String> v2Sqls = List.of(
                "ALTER TABLE orders ADD CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id); -- 订单用户外键",
                "ALTER TABLE items ADD CONSTRAINT fk_order FOREIGN KEY (order_id) REFERENCES orders(id);"
        );
        ForeignKeyConstraintDto v2 = new ForeignKeyConstraintDto();
        v2.setTaskId(taskId);
        v2.setSqlList(v2Sqls);

        mockMvc.perform(asUser(post("/api/foreignKeyConstraint/upsertWithWhere")
                        .param("where", "{\"taskId\":\"" + taskId + "\"}")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(v2)), admin.user()))
                .andExpect(status().isOk());

        assertEquals(1L, mongoTemplate.getCollection(COLL_FK).countDocuments(new Document("taskId", taskId)),
                "同 taskId 覆盖更新不得产生重复文档");

        MvcResult dl = mockMvc.perform(asUser(get("/api/foreignKeyConstraint/load").param("taskId", taskId), admin.user()))
                .andExpect(status().isOk())
                .andReturn();

        String expectedBody = v2Sqls.get(0) + "\n" + v2Sqls.get(1) + "\n";
        byte[] expectedBytes = expectedBody.getBytes(StandardCharsets.UTF_8);
        assertAll("SQL 导出响应头、UTF-8 字节长与正文逐行精确一致",
                () -> assertEquals(MediaType.APPLICATION_OCTET_STREAM_VALUE, dl.getResponse().getContentType()),
                () -> assertEquals("inline; filename=" + taskId + "_ForeignKeyConstraint.sql",
                        dl.getResponse().getHeader("Content-disposition")),
                () -> assertEquals(expectedBytes.length, dl.getResponse().getContentLength()),
                () -> assertEquals(expectedBody, dl.getResponse().getContentAsString(StandardCharsets.UTF_8))
        );
    }

    // ==================== TM-07.5-02 ====================

    @Test
    @DisplayName("TM-07.5-02 无外键约束或空 sqlList 导出兜底提示与多任务隔离")
    void tm07_5_02_foreignKeyFallbackNoticeAndMultiTaskIsolation() throws Exception {
        String missingTaskId = "fk-missing-" + runTag;
        String emptySqlTaskId = "fk-empty-" + runTag;
        String otherTaskId = "fk-other-" + runTag;
        trackedTaskIds.addAll(List.of(emptySqlTaskId, otherTaskId));

        ForeignKeyConstraintDto emptyDto = new ForeignKeyConstraintDto();
        emptyDto.setTaskId(emptySqlTaskId);
        emptyDto.setSqlList(List.of());
        mockMvc.perform(asUser(post("/api/foreignKeyConstraint/upsertWithWhere")
                        .param("where", "{\"taskId\":\"" + emptySqlTaskId + "\"}")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(emptyDto)), admin.user()))
                .andExpect(status().isOk());

        ForeignKeyConstraintDto otherDto = new ForeignKeyConstraintDto();
        otherDto.setTaskId(otherTaskId);
        otherDto.setSqlList(List.of("ALTER TABLE t2 ADD CONSTRAINT fk_t2 FOREIGN KEY (p) REFERENCES p(id);"));
        mockMvc.perform(asUser(post("/api/foreignKeyConstraint/upsertWithWhere")
                        .param("where", "{\"taskId\":\"" + otherTaskId + "\"}")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(otherDto)), admin.user()))
                .andExpect(status().isOk());

        String expectedFallback = "No foreign key constraints that need to be imported";
        int expectedFallbackBytes = expectedFallback.getBytes(StandardCharsets.UTF_8).length;

        MvcResult missingRes = mockMvc.perform(asUser(get("/api/foreignKeyConstraint/load").param("taskId", missingTaskId), admin.user()))
                .andExpect(status().isOk()).andReturn();
        MvcResult emptyRes = mockMvc.perform(asUser(get("/api/foreignKeyConstraint/load").param("taskId", emptySqlTaskId), admin.user()))
                .andExpect(status().isOk()).andReturn();
        MvcResult otherRes = mockMvc.perform(asUser(get("/api/foreignKeyConstraint/load").param("taskId", otherTaskId), admin.user()))
                .andExpect(status().isOk()).andReturn();

        assertAll("无记录与空 sqlList 均返回精准兜底文案，多任务零串读",
                () -> assertEquals(expectedFallback, missingRes.getResponse().getContentAsString(StandardCharsets.UTF_8)),
                () -> assertEquals(expectedFallbackBytes, missingRes.getResponse().getContentLength()),
                () -> assertEquals(expectedFallback, emptyRes.getResponse().getContentAsString(StandardCharsets.UTF_8)),
                () -> assertEquals(expectedFallbackBytes, emptyRes.getResponse().getContentLength()),
                () -> assertTrue(otherRes.getResponse().getContentAsString(StandardCharsets.UTF_8).contains("fk_t2"))
        );
    }

    // ==================== TM-07.5-03 ====================

    @Test
    @DisplayName("TM-07.5-03 POST /api/serving-indexes/load/{moduleId} 全表保序归因与六级默认勾选优先级矩阵")
    void tm07_5_03_loadIndexesSixLevelPriorityMatrix() throws Exception {
        String connId = new ObjectId().toHexString();
        String table = "orders_" + runTag;

        // 本 Module：查询条件含 policy_id == ?，已收录 idx_this_collected
        Path path = new Path();
        Where eqWhere = new Where();
        eqWhere.setFieldName("policy_id");
        eqWhere.setOperator("==");
        path.setWhere(List.of(eqWhere));

        ServingIndex thisCollected = servingIndex("idx_this", false, true, new ServingIndexField("customer_code", true));
        ModulesDto thisMod = saveModule("api-this-" + runTag, connId, table, List.of(path), List.of(thisCollected));

        // 同表兄弟 Module：已收录 idx_other（且同时收录一个首字段为 policy_id 的索引以验证 MATCHES_API 优先级高于 COLLECTED_BY_OTHER_API）
        ServingIndex siblingCollected = servingIndex("idx_sibling", false, true, new ServingIndexField("region_code", true));
        ServingIndex siblingMatches = servingIndex("idx_overlap", false, true, new ServingIndexField("policy_id", true));
        saveModule("api-sibling-" + runTag, connId, table, List.of(), List.of(siblingCollected, siblingMatches));

        List<TapIndex> readback = List.of(
                tapIndex("_id_", false, new TapIndexField().name("_id").fieldAsc(true)),
                tapIndex("idx_text_unsupported", false, new TapIndexField().name("_fts").fieldAsc(true)),
                tapIndex("idx_wildcard_unsupported", false, new TapIndexField().name("payload.$**").fieldAsc(true)),
                tapIndex("idx_match_api", false, new TapIndexField().name("policy_id").fieldAsc(true)),
                tapIndex("idx_this_api", false, new TapIndexField().name("customer_code").fieldAsc(true)),
                tapIndex("idx_other_api", false, new TapIndexField().name("region_code").fieldAsc(true)),
                tapIndex("idx_unclassified", false, new TapIndexField().name("created_at").fieldAsc(false))
        );

        LoadServingIndexesRequest req = new LoadServingIndexesRequest();
        req.setIndexes(readback);

        MvcResult mvcRes = mockMvc.perform(asUser(post("/api/serving-indexes/load/" + thisMod.getId().toHexString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(req)), admin.user()))
                .andExpect(status().isOk()).andReturn();

        JsonNode items = MAPPER.readTree(mvcRes.getResponse().getContentAsString()).path("data");
        assertEquals(7, items.size(), "全表保序输出，一条不少");
        assertAll("六级优先级矩阵严格按首个命中即定",
                () -> assertLoaded(items.get(0), "_id_", LoadedIndexAttribution.SYSTEM_INDEX, false, false, null),
                () -> assertLoaded(items.get(1), "idx_text_unsupported", LoadedIndexAttribution.UNSUPPORTED, false, false, null),
                () -> assertLoaded(items.get(2), "idx_wildcard_unsupported", LoadedIndexAttribution.UNSUPPORTED, false, false, null),
                () -> assertLoaded(items.get(3), "idx_match_api", LoadedIndexAttribution.MATCHES_API, true, true, null),
                () -> assertLoaded(items.get(4), "idx_this_api", LoadedIndexAttribution.COLLECTED_BY_THIS_API, true, true, null),
                () -> assertLoaded(items.get(5), "idx_other_api", LoadedIndexAttribution.COLLECTED_BY_OTHER_API, true, false, "api-sibling-" + runTag),
                () -> assertLoaded(items.get(6), "idx_unclassified", LoadedIndexAttribution.UNCLASSIFIED, true, false, null)
        );
    }

    // ==================== TM-07.5-04 ====================

    @Test
    @DisplayName("TM-07.5-04 服务索引归因隔离：collected=false 不计入、异表/自身排除、多兄弟首名保留与缺失模块报错")
    void tm07_5_04_attributionIsolationAndMissingModuleError() {
        String connId = new ObjectId().toHexString();
        String tableA = "tbl_a_" + runTag;
        String tableB = "tbl_b_" + runTag;

        // 本 Module：带一条 collected=false 的索引，不应算本 API 已收录
        ServingIndex uncollectedSelf = servingIndex("idx_uncol_self", false, false, new ServingIndexField("col_self_uncol", true));
        ModulesDto thisMod = saveModule("api-self-" + runTag, connId, tableA, List.of(), List.of(uncollectedSelf));

        // 兄弟 1（同表）：带一条 collected=false 和一条 collected=true（共享签名 shared_col）
        ServingIndex sibUncol = servingIndex("idx_sib_uncol", false, false, new ServingIndexField("col_sib_uncol", true));
        ServingIndex sibFirstShared = servingIndex("idx_shared_1", false, true, new ServingIndexField("shared_col", true));
        saveModule("api-sib-first-" + runTag, connId, tableA, List.of(), List.of(sibUncol, sibFirstShared));

        // 兄弟 2（同表）：也收录 shared_col，验证保留首个来源 API 名
        ServingIndex sibSecondShared = servingIndex("idx_shared_2", false, true, new ServingIndexField("shared_col", true));
        saveModule("api-sib-second-" + runTag, connId, tableA, List.of(), List.of(sibSecondShared));

        // 兄弟 3（异表 tableB）：收录 diff_table_col，不得污染 tableA 归因
        ServingIndex diffTblIdx = servingIndex("idx_diff_tbl", false, true, new ServingIndexField("diff_table_col", true));
        saveModule("api-diff-tbl-" + runTag, connId, tableB, List.of(), List.of(diffTblIdx));

        List<LoadedServingIndex> planned = servingIndexLoadService.load(thisMod.getId().toHexString(), List.of(
                tapIndex("idx_self_u", false, new TapIndexField().name("col_self_uncol").fieldAsc(true)),
                tapIndex("idx_sib_u", false, new TapIndexField().name("col_sib_uncol").fieldAsc(true)),
                tapIndex("idx_shared", false, new TapIndexField().name("shared_col").fieldAsc(true)),
                tapIndex("idx_diff_t", false, new TapIndexField().name("diff_table_col").fieldAsc(true))
        ));

        assertAll("未勾选/异表不计入归因，多兄弟同签名保留首个来源 API 名",
                () -> assertEquals(LoadedIndexAttribution.UNCLASSIFIED, planned.get(0).getAttribution()),
                () -> assertEquals(LoadedIndexAttribution.UNCLASSIFIED, planned.get(1).getAttribution()),
                () -> assertEquals(LoadedIndexAttribution.COLLECTED_BY_OTHER_API, planned.get(2).getAttribution()),
                () -> assertEquals("api-sib-first-" + runTag, planned.get(2).getAttributionApi()),
                () -> assertEquals(LoadedIndexAttribution.UNCLASSIFIED, planned.get(3).getAttribution())
        );

        IllegalArgumentException missingEx = assertThrows(IllegalArgumentException.class,
                () -> servingIndexLoadService.load(new ObjectId().toHexString(), List.of()));
        assertTrue(missingEx.getMessage().contains("module is empty"), missingEx.getMessage());
    }

    // ==================== TM-07.5-05 ====================

    @Test
    @DisplayName("TM-07.5-05 工程包索引按 (目标连接,集合) 归并、签名去重 unique 取严、只加不删与 unresolved 拒盲猜")
    void tm07_5_05_landingTargetsAggregationPlannerStricterUniqueAndUnresolved() {
        String exportConnId = new ObjectId().toHexString();
        String missingConnId = new ObjectId().toHexString();
        ObjectId targetConnObjId = new ObjectId();
        DataSourceConnectionDto targetConn = new DataSourceConnectionDto();
        targetConn.setId(targetConnObjId);
        targetConn.setName("prod-mongo");

        // API 1 与 API 2 共表 CUSTOMER，均声明 (code:asc)，API1 unique=false、API2 unique=true，另带 collected=false 应被过滤
        ModulesDto api1 = new ModulesDto();
        api1.setId(new ObjectId());
        api1.setName("api-customer-list");
        api1.setConnectionId(exportConnId);
        api1.setTableName("CUSTOMER");
        api1.setServingIndexes(List.of(
                servingIndex("idx_code_a", false, true, new ServingIndexField("code", true)),
                servingIndex("idx_skip_same", false, true, new ServingIndexField("status", true)),
                servingIndex("idx_uncollected", true, false, new ServingIndexField("ignored_col", true))));

        ModulesDto api2 = new ModulesDto();
        api2.setId(new ObjectId());
        api2.setName("api-customer-detail");
        api2.setConnectionId(targetConnObjId.toHexString()); // 模拟已被改写为目标连接 ID 的兜底命中
        api2.setTableName("CUSTOMER");
        api2.setServingIndexes(List.of(
                servingIndex("idx_code_b", true, true, new ServingIndexField("code", true))));

        // API 3：conMap 缺失 -> CONNECTION_UNRESOLVED（绝不按名盲猜）
        ModulesDto apiUnresolvedConn = new ModulesDto();
        apiUnresolvedConn.setId(new ObjectId());
        apiUnresolvedConn.setName("api-missing-conn");
        apiUnresolvedConn.setConnectionId(missingConnId);
        apiUnresolvedConn.setTableName("ORDERS");
        apiUnresolvedConn.setServingIndexes(List.of(servingIndex("idx_o", false, true, new ServingIndexField("o", true))));

        // API 4：缺表名 -> TABLE_NAME_MISSING
        ModulesDto apiMissingTable = new ModulesDto();
        apiMissingTable.setId(new ObjectId());
        apiMissingTable.setName("api-missing-table");
        apiMissingTable.setConnectionId(exportConnId);
        apiMissingTable.setTableName("   ");
        apiMissingTable.setServingIndexes(List.of(servingIndex("idx_m", false, true, new ServingIndexField("m", true))));

        ServingIndexLandingWorkList work = ServingIndexLandingTargets.from(
                List.of(api1, api2, apiUnresolvedConn, apiMissingTable),
                Map.of(exportConnId, targetConn));

        assertEquals(1, work.getTargets().size(), "同 (目标连接, 集合) 应归并为 1 个 target");
        ServingIndexLandingTarget target = work.getTargets().get(0);
        assertEquals(2, work.getUnresolved().size());
        assertEquals(UnresolvedServingIndexTarget.Reason.CONNECTION_UNRESOLVED, work.getUnresolved().get(0).getReason());
        assertEquals(UnresolvedServingIndexTarget.Reason.TABLE_NAME_MISSING, work.getUnresolved().get(1).getReason());

        // 目标已有：1) status:asc 但 unique=true（应落 skip 且 uniqueMismatch=true）；
        // 2) 同名 idx_code_a 但字段为 code:desc（方向不同绝不按名短路，落 extra，声明 code:asc 落 create）
        List<TapIndex> existing = List.of(
                tapIndex("prod_status_unique", true, new TapIndexField().name("status").fieldAsc(true)),
                tapIndex("idx_code_a", false, new TapIndexField().name("code").fieldAsc(false)));

        ServingIndexLandingPlan plan = ServingIndexLandingPlanner.plan(target.getDeclared(), existing);
        assertAll("create 去重且 unique 取严(true)，skip 记 uniqueMismatch，extra 只加不删且不按名短路",
                () -> assertEquals(1, plan.getCreate().size()),
                () -> assertEquals(Boolean.TRUE, plan.getCreate().get(0).getUnique(), "合并声明 unique 取更严者 true"),
                () -> assertEquals(1, plan.getSkip().size()),
                () -> assertTrue(plan.getSkip().get(0).isUniqueMismatch(), "目标 unique=true vs 声明 false 必记 uniqueMismatch"),
                () -> assertEquals(1, plan.getExtra().size()),
                () -> assertEquals("idx_code_a", plan.getExtra().get(0).getName(), "同名异向索引绝不按名短路，留作 extra")
        );
    }

    // ==================== TM-07.5-06 ====================

    @Test
    @DisplayName("TM-07.5-06 ServingIndexRendezvous 真 Mongo MessageQueue 按 reqId 精准消费、先删后解析与超时返回")
    void tm07_5_06_rendezvousConsumeByReqIdDeleteFirstAndTimeout() {
        String token = rendezvous.newToken();
        trackedTokens.add(token);
        String myReadReq = "req-read-mine-" + runTag;
        String otherReadReq = "req-read-other-" + runTag;
        String myCreateReq = "req-create-mine-" + runTag;

        // 预置同 token 下不同 reqId 的多条回包文档至真 Mongo MessageQueue
        insertMqReply(token, Map.of("result", Map.of(
                "reqId", otherReadReq,
                "indexes", List.of(Map.of("name", "other_idx", "unique", false,
                        "indexFields", List.of(Map.of("name", "other_col", "fieldAsc", true)))))));
        insertMqReply(token, Map.of("result", Map.of(
                "reqId", myReadReq,
                "indexes", List.of(Map.of("name", "my_idx", "unique", true,
                        "indexFields", List.of(Map.of("name", "uid", "fieldAsc", false)))))));
        insertMqReply(token, Map.of("result", Map.of(
                "reqId", myCreateReq,
                "created", List.of("idx_ok"),
                "failed", List.of(Map.of("name", "idx_bad", "error", "11000 duplicate key")))));

        ServingIndexReadback readback = rendezvous.await(token, myReadReq, 2000L);
        assertAll("await 仅消费匹配 reqId 文档、先删防堆积并正确映射 TapIndex",
                () -> assertTrue(readback.isUsable()),
                () -> assertEquals(1, readback.getIndexes().size()),
                () -> assertEquals("my_idx", readback.getIndexes().get(0).getName()),
                () -> assertEquals(Boolean.TRUE, readback.getIndexes().get(0).getUnique()),
                () -> assertEquals("uid", readback.getIndexes().get(0).getIndexFields().get(0).getName()),
                () -> assertEquals(Boolean.FALSE, readback.getIndexes().get(0).getIndexFields().get(0).getFieldAsc())
        );

        ServingIndexCreateAck ack = rendezvous.awaitCreateAck(token, myCreateReq, 2000L);
        assertAll("awaitCreateAck 精确映射 created 与 failed 列表",
                () -> assertFalse(ack.isTimedOut()),
                () -> assertEquals(List.of("idx_ok"), ack.getCreated()),
                () -> assertEquals(List.of("idx_bad: 11000 duplicate key"), ack.getFailed())
        );

        // 验证仅剩他人 reqId 文档原样留存
        long remaining = mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE)
                .countDocuments(new Document("receiver", token));
        assertEquals(1L, remaining, "已消费的两条必须删除，他人 reqId 文档必须原样留存");

        // 超时无匹配返回 timedOut=true
        ServingIndexReadback timedOut = rendezvous.await(token, "non-existent-req-" + runTag, 250L);
        assertTrue(timedOut.isTimedOut());
        assertFalse(timedOut.isUsable());
    }

    // ==================== Helpers ====================

    private ModulesDto saveModule(String name, String connId, String tableName,
                                  List<Path> paths, List<ServingIndex> servingIndexes) {
        ModulesDto dto = new ModulesDto();
        dto.setName(name);
        dto.setApiType("defaultApi");
        dto.setApiVersion("v1");
        dto.setPrefix("it");
        dto.setBasePath("/" + name);
        dto.setConnectionId(connId);
        dto.setDataSource(connId);
        dto.setConnection(new ObjectId(connId));
        dto.setTableName(tableName);
        dto.setPaths(paths);
        dto.setServingIndexes(new ArrayList<>(servingIndexes));
        dto.setIsDeleted(false);
        ModulesDto saved = modulesService.save(dto, admin.user());
        trackedModuleIds.add(saved.getId());
        return saved;
    }

    private void insertMqReply(String token, Map<String, Object> data) {
        mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE).insertOne(new Document("_id", new ObjectId())
                .append("type", "pipe")
                .append("sender", "engine-stub")
                .append("receiver", token)
                .append("data", new Document(data)));
    }

    private static ServingIndex servingIndex(String name, Boolean unique, Boolean collected, ServingIndexField... fields) {
        ServingIndex si = new ServingIndex(name, unique, new ArrayList<>(List.of(fields)));
        si.setCollected(collected);
        return si;
    }

    private static TapIndex tapIndex(String name, Boolean unique, TapIndexField... fields) {
        TapIndex idx = new TapIndex().name(name).unique(unique);
        for (TapIndexField f : fields) {
            idx.indexField(f);
        }
        return idx;
    }

    private static void assertLoaded(JsonNode node, String expectedName, LoadedIndexAttribution attr,
                                     boolean checkable, boolean defaultChecked, String attributionApi) {
        assertEquals(expectedName, node.path("index").path("name").asText());
        assertEquals(attr.name(), node.path("attribution").asText());
        assertEquals(checkable, node.path("checkable").asBoolean());
        assertEquals(defaultChecked, node.path("defaultChecked").asBoolean());
        if (attributionApi == null) {
            assertTrue(node.path("attributionApi").isMissingNode() || node.path("attributionApi").isNull());
        } else {
            assertEquals(attributionApi, node.path("attributionApi").asText());
        }
    }
}
