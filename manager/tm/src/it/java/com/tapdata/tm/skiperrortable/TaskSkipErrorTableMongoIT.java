package com.tapdata.tm.skiperrortable;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.entity.BaseEntity;
import com.tapdata.tm.commons.base.DataPermissionAction;
import com.tapdata.tm.commons.base.dto.BaseDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.IDataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.skiperrortable.controller.TaskSkipErrorTableController;
import com.tapdata.tm.skiperrortable.dto.TaskSkipErrorTableDto;
import com.tapdata.tm.skiperrortable.repository.TaskSkipErrorTableRepository;
import com.tapdata.tm.skiperrortable.vo.SkipErrorTableRecoveredVo;
import com.tapdata.tm.task.service.TaskServiceImpl;
import io.tapdata.testsupport.util.ItAssertions;
import jakarta.servlet.http.HttpServletRequest;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.opentest4j.MultipleFailuresError;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Tag("tm-l1")
class TaskSkipErrorTableMongoIT extends AbstractTmIntegrationTest {

    private static final String COLL_SKIP_ERROR = "TaskSkipErrorTable";
    private static final ObjectMapper JSON = new ObjectMapper();

    @Autowired
    private TaskSkipErrorTableController controller;

    @Autowired
    private TaskSkipErrorTableRepository repository;

    @Autowired
    private TaskServiceImpl taskService;

    private UserDetail admin;
    private final List<String> trackedTaskIds = new ArrayList<>();

    @BeforeEach
    void setUpUser() {
        seed.forceBuildProfile("DAAS");
        admin = seed.seedAdminUser("it-tm037-" + UUID.randomUUID().toString().substring(0, 8));
        trackedTaskIds.clear();
    }

    @AfterEach
    void cleanSkipErrorTableDocs() {
        for (String taskId : trackedTaskIds) {
            mongoTemplate.getCollection(COLL_SKIP_ERROR).deleteMany(new Document("taskId", taskId));
        }
    }

    @Test
    @DisplayName("TM-03.7-01: 首次上报错误表入库、验证 (taskId, sourceTable) 唯一索引且路径 taskId 强制覆盖 body")
    void tm037_01_shouldInsertFirstSkippedTableInitializeUniqueIndexAndOverrideBodyTaskId() throws Exception {
        ObjectId taskId = seedStoppedMigrateTask(admin, "skip-first");
        String taskHex = taskId.toHexString();
        String forgedBodyTaskId = new ObjectId().toHexString();

        boolean hasUniqueCompoundIndex = false;
        for (Document idx : mongoTemplate.getCollection(COLL_SKIP_ERROR).listIndexes()) {
            Document key = idx.get("key", Document.class);
            if (key != null
                    && Objects.equals(1, key.get("taskId"))
                    && Objects.equals(1, key.get("sourceTable"))
                    && Boolean.TRUE.equals(idx.getBoolean("unique"))) {
                hasUniqueCompoundIndex = true;
                break;
            }
        }
        assertThat(hasUniqueCompoundIndex).isTrue();

        Date skipDate = new Date(System.currentTimeMillis() - 5_000L);
        Date cdcDate = new Date(System.currentTimeMillis() - 1_000L);
        TaskSkipErrorTableDto body = new TaskSkipErrorTableDto();
        body.setTaskId(forgedBodyTaskId);
        body.setSourceTable("orders_src");
        body.setTargetTable("orders_tgt");
        body.setSkipStage("CDC");
        body.setSkipDate(skipDate);
        body.setCdcDate(cdcDate);
        body.setErrorCode("ERR_PK_CONFLICT");
        body.setErrorMessage("duplicate primary key");

        mockMvc.perform(asUser(post("/api/Task/" + taskHex + "/skip-error-table")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(body)), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data.taskId").value(taskHex))
                .andExpect(jsonPath("$.data.sourceTable").value("orders_src"))
                .andExpect(jsonPath("$.data.targetTable").value("orders_tgt"))
                .andExpect(jsonPath("$.data.status").value("SKIPPED"))
                .andExpect(jsonPath("$.data.errorCode").value("ERR_PK_CONFLICT"))
                .andExpect(jsonPath("$.data.errorMessage").value("duplicate primary key"));

        Document saved = mongoTemplate.getCollection(COLL_SKIP_ERROR)
                .find(new Document("taskId", taskHex).append("sourceTable", "orders_src"))
                .first();
        assertThat(saved).isNotNull();
        assertThat(saved.getString("status")).isEqualTo("SKIPPED");
        assertThat(saved.getString("targetTable")).isEqualTo("orders_tgt");
        assertThat(saved.getString("skipStage")).isEqualTo("CDC");
        assertThat(saved.getString("errorCode")).isEqualTo("ERR_PK_CONFLICT");
        assertThat(saved.getDate("created")).isNotNull();
        assertThat(saved.getDate("updated")).isNotNull();
        assertThat(mongoTemplate.getCollection(COLL_SKIP_ERROR)
                .countDocuments(new Document("taskId", forgedBodyTaskId))).isZero();
    }

    @Test
    @DisplayName("TM-03.7-02: 同任务同源表重复上报 Upsert 去重、状态重置 SKIPPED 与必填字段校验")
    void tm037_02_shouldUpsertDuplicateTableResetRecoveringToSkippedAndRejectNullRequiredFields() throws Exception {
        ObjectId taskId = seedStoppedMigrateTask(admin, "skip-upsert");
        String taskHex = taskId.toHexString();

        TaskSkipErrorTableDto first = new TaskSkipErrorTableDto();
        first.setTaskId(taskHex);
        first.setSourceTable("t_dup");
        first.setTargetTable("t_dup_v1");
        first.setErrorCode("ERR_1");
        first.setErrorMessage("first error");
        repository.addSkipTable(first);

        Document initialDoc = mongoTemplate.getCollection(COLL_SKIP_ERROR)
                .find(new Document("taskId", taskHex).append("sourceTable", "t_dup"))
                .first();
        assertThat(initialDoc).isNotNull();
        Date originalCreated = new Date(initialDoc.getDate("created").getTime() - 60_000L);
        mongoTemplate.getCollection(COLL_SKIP_ERROR).updateOne(
                new Document("_id", initialDoc.getObjectId("_id")),
                new Document("$set", new Document("created", originalCreated)
                        .append("updated", originalCreated)
                        .append("status", SkipErrorTableStatusEnum.RECOVERING.name())));

        TaskSkipErrorTableDto second = new TaskSkipErrorTableDto();
        second.setTaskId(taskHex);
        second.setSourceTable("t_dup");
        second.setTargetTable("t_dup_v2");
        second.setErrorCode("ERR_2");
        second.setErrorMessage("second error");
        TaskSkipErrorTableDto updatedDto = repository.addSkipTable(second);

        assertThat(updatedDto.getStatus()).isEqualTo(SkipErrorTableStatusEnum.SKIPPED);
        assertThat(updatedDto.getTargetTable()).isEqualTo("t_dup_v2");
        assertThat(updatedDto.getErrorCode()).isEqualTo("ERR_2");
        assertThat(updatedDto.getErrorMessage()).isEqualTo("second error");
        assertThat(updatedDto.getCreated()).isEqualTo(originalCreated);
        assertThat(updatedDto.getUpdated()).isAfter(originalCreated);
        assertThat(mongoTemplate.getCollection(COLL_SKIP_ERROR)
                .countDocuments(new Document("taskId", taskHex))).isEqualTo(1L);

        TaskSkipErrorTableDto missingSource = new TaskSkipErrorTableDto();
        missingSource.setTaskId(taskHex);
        missingSource.setTargetTable("tgt");
        assertThrows(IllegalArgumentException.class, () -> repository.addSkipTable(missingSource));

        TaskSkipErrorTableDto missingTarget = new TaskSkipErrorTableDto();
        missingTarget.setTaskId(taskHex);
        missingTarget.setSourceTable("src");
        assertThrows(IllegalArgumentException.class, () -> repository.addSkipTable(missingTarget));
    }

    @Test
    @DisplayName("TM-03.7-03: 分页查询、源/目标双列大小写不敏感筛选、默认/自定义排序与负值钳位")
    void tm037_03_shouldPageFilterCaseInsensitivelySortAndClampNegativeSkipOrLimit() throws Exception {
        ObjectId emptyTaskId = seedStoppedMigrateTask(admin, "skip-page-empty");
        mockMvc.perform(asUser(get("/api/Task/" + emptyTaskId.toHexString() + "/skip-error-table"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data.total").value(0))
                .andExpect(jsonPath("$.data.items.length()").value(0));

        ObjectId taskId = seedStoppedMigrateTask(admin, "skip-page");
        String taskHex = taskId.toHexString();
        long baseTime = System.currentTimeMillis() - 30_000L;
        seedSkipDoc(taskHex, "Alpha_Orders", "tgt_a", SkipErrorTableStatusEnum.SKIPPED, new Date(baseTime));
        seedSkipDoc(taskHex, "beta_users", "SPECIAL_Target", SkipErrorTableStatusEnum.SKIPPED, new Date(baseTime + 5_000L));
        seedSkipDoc(taskHex, "Gamma_Special", "tgt_g", SkipErrorTableStatusEnum.RECOVERING, new Date(baseTime + 10_000L));

        mockMvc.perform(asUser(get("/api/Task/" + taskHex + "/skip-error-table"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.total").value(3))
                .andExpect(jsonPath("$.data.items[0].sourceTable").value("Alpha_Orders"))
                .andExpect(jsonPath("$.data.items[1].sourceTable").value("beta_users"))
                .andExpect(jsonPath("$.data.items[2].sourceTable").value("Gamma_Special"));

        mockMvc.perform(asUser(get("/api/Task/" + taskHex + "/skip-error-table")
                        .param("order", "sourceTable DESC"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.total").value(3))
                .andExpect(jsonPath("$.data.items[0].sourceTable").value("beta_users"))
                .andExpect(jsonPath("$.data.items[1].sourceTable").value("Gamma_Special"))
                .andExpect(jsonPath("$.data.items[2].sourceTable").value("Alpha_Orders"));

        mockMvc.perform(asUser(get("/api/Task/" + taskHex + "/skip-error-table")
                        .param("skip", "-10")
                        .param("limit", "0"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.total").value(3))
                .andExpect(jsonPath("$.data.items.length()").value(1))
                .andExpect(jsonPath("$.data.items[0].sourceTable").value("Alpha_Orders"));

        String filteredBody = mockMvc.perform(asUser(get("/api/Task/" + taskHex + "/skip-error-table")
                        .param("tableFilter", "special")
                        .param("order", "sourceTable DESC"), admin))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString();
        JsonNode filteredRoot = JSON.readTree(filteredBody);
        String filteredCode = filteredRoot.path("code").asText();
        ItAssertions.expectKnownDefect(
                "tapdata/tapdata-baseit#19/TM-DEF-35",
                "TaskSkipErrorTableRepository#pageOfTaskId(L129-130) 向 MongoDB $regex 传入非法 options \"ig\"（MongoDB 不支持 g 标志）导致 tableFilter 搜索必抛 51108 SystemError",
                AssertionError.class,
                err -> "SystemError".equals(filteredCode)
                        && (filteredBody.contains("51108") || filteredBody.contains("invalid flag in regex options"))
                        && err.getMessage() != null
                        && err.getMessage().contains("tableFilter search must return ok"),
                () -> {
                    assertThat(filteredCode)
                            .as("tableFilter search must return ok")
                            .isEqualTo("ok");
                    assertThat(filteredRoot.path("data").path("total").asLong()).isEqualTo(2L);
                    assertThat(filteredRoot.path("data").path("items").get(0).path("sourceTable").asText())
                            .isEqualTo("beta_users");
                    assertThat(filteredRoot.path("data").path("items").get(1).path("sourceTable").asText())
                            .isEqualTo("Gamma_Special");
                }
        );
    }

    @Test
    @DisplayName("TM-03.7-04: FE 状态摘要列表查询精简投影与跨任务数据隔离")
    void tm037_04_shouldQueryTableStatusProjectionAndIsolateAcrossTasks() throws Exception {
        ObjectId taskA = seedStoppedMigrateTask(admin, "skip-status-a");
        ObjectId taskB = seedStoppedMigrateTask(admin, "skip-status-b");
        Date now = new Date();
        seedSkipDoc(taskA.toHexString(), "a_skipped", "ta1", SkipErrorTableStatusEnum.SKIPPED, now);
        seedSkipDoc(taskA.toHexString(), "a_recovering", "ta2", SkipErrorTableStatusEnum.RECOVERING, now);
        seedSkipDoc(taskB.toHexString(), "b_secret", "tb1", SkipErrorTableStatusEnum.SKIPPED, now);

        String body = mockMvc.perform(asUser(get("/api/Task/" + taskA.toHexString() + "/skip-error-table-status"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andReturn()
                .getResponse()
                .getContentAsString();

        JsonNode items = JSON.readTree(body).path("data");
        assertThat(items).hasSize(2);
        List<String> summaryPairs = new ArrayList<>();
        for (JsonNode item : items) {
            summaryPairs.add(item.path("sourceTable").asText() + ":" + item.path("status").asText());
        }
        assertThat(summaryPairs).containsExactlyInAnyOrder("a_skipped:SKIPPED", "a_recovering:RECOVERING");
        assertThat(body).doesNotContain("b_secret");
    }

    @Test
    @DisplayName("TM-03.7-05: 单表切换 RECOVERING 物理状态落库、不影响同任务余表且重复切换幂等")
    void tm037_05_shouldChangeSingleTableToRecoveringAndBeIdempotent() throws Exception {
        ObjectId taskId = seedStoppedMigrateTask(admin, "skip-single-rec");
        String taskHex = taskId.toHexString();
        Date past = new Date(System.currentTimeMillis() - 60_000L);
        seedSkipDoc(taskHex, "t1", "tgt_1", SkipErrorTableStatusEnum.SKIPPED, past);
        seedSkipDoc(taskHex, "t2", "tgt_2", SkipErrorTableStatusEnum.SKIPPED, past);

        mockMvc.perform(asUser(put("/api/Task/" + taskHex + "/skip-error-table-recovering")
                        .param("sourceTables", "t1"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));

        Document t1AfterFirst = mongoTemplate.getCollection(COLL_SKIP_ERROR)
                .find(new Document("taskId", taskHex).append("sourceTable", "t1"))
                .first();
        Document t2AfterFirst = mongoTemplate.getCollection(COLL_SKIP_ERROR)
                .find(new Document("taskId", taskHex).append("sourceTable", "t2"))
                .first();
        assertThat(t1AfterFirst).isNotNull();
        assertThat(t1AfterFirst.getString("status")).isEqualTo("RECOVERING");
        assertThat(t1AfterFirst.getDate("updated")).isAfter(past);
        assertThat(t1AfterFirst.getString("targetTable")).isEqualTo("tgt_1");
        assertThat(t2AfterFirst).isNotNull();
        assertThat(t2AfterFirst.getString("status")).isEqualTo("SKIPPED");

        mockMvc.perform(asUser(put("/api/Task/" + taskHex + "/skip-error-table-recovering")
                        .param("sourceTables", "t1"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));

        Document t1AfterSecond = mongoTemplate.getCollection(COLL_SKIP_ERROR)
                .find(new Document("taskId", taskHex).append("sourceTable", "t1"))
                .first();
        assertThat(t1AfterSecond).isNotNull();
        assertThat(t1AfterSecond.getString("status")).isEqualTo("RECOVERING");
        assertThat(t1AfterSecond.getString("targetTable")).isEqualTo("tgt_1");
        assertThat(t1AfterSecond.getString("errorCode")).isEqualTo("ERR_SEED");
    }

    @Test
    @DisplayName("TM-03.7-06: 多表与全量切 RECOVERING 批量更新及返回计数缺陷守卫（TM-DEF-32）")
    void tm037_06_shouldGuardMultiAndAllTableRecoveringUpdateAndReturnCountDefect() throws Exception {
        ObjectId multiTaskId = seedStoppedMigrateTask(admin, "skip-multi-rec");
        String multiHex = multiTaskId.toHexString();
        Date now = new Date();
        seedSkipDoc(multiHex, "t1", "tgt_1", SkipErrorTableStatusEnum.SKIPPED, now);
        seedSkipDoc(multiHex, "t2", "tgt_2", SkipErrorTableStatusEnum.SKIPPED, now);
        seedSkipDoc(multiHex, "t3", "tgt_3", SkipErrorTableStatusEnum.SKIPPED, now);

        String multiResp = mockMvc.perform(asUser(put("/api/Task/" + multiHex + "/skip-error-table-recovering")
                        .param("sourceTables", "t1", "t2"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andReturn()
                .getResponse()
                .getContentAsString();
        boolean multiData = JSON.readTree(multiResp).path("data").asBoolean();
        long multiRecoveringCount = mongoTemplate.getCollection(COLL_SKIP_ERROR).countDocuments(
                new Document("taskId", multiHex)
                        .append("sourceTable", new Document("$in", List.of("t1", "t2")))
                        .append("status", SkipErrorTableStatusEnum.RECOVERING.name()));
        Document unselectedT3Doc = mongoTemplate.getCollection(COLL_SKIP_ERROR)
                .find(new Document("taskId", multiHex).append("sourceTable", "t3"))
                .first();
        String unselectedT3Status = unselectedT3Doc == null ? null : unselectedT3Doc.getString("status");

        ObjectId allTaskId = seedStoppedMigrateTask(admin, "skip-all-rec");
        String allHex = allTaskId.toHexString();
        seedSkipDoc(allHex, "a1", "ta_1", SkipErrorTableStatusEnum.SKIPPED, now);
        seedSkipDoc(allHex, "a2", "ta_2", SkipErrorTableStatusEnum.SKIPPED, now);
        seedSkipDoc(allHex, "a3", "ta_3", SkipErrorTableStatusEnum.SKIPPED, now);

        String allResp = mockMvc.perform(asUser(put("/api/Task/" + allHex + "/skip-error-table-recovering"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andReturn()
                .getResponse()
                .getContentAsString();
        boolean allData = JSON.readTree(allResp).path("data").asBoolean();
        long allRecoveringCount = mongoTemplate.getCollection(COLL_SKIP_ERROR).countDocuments(
                new Document("taskId", allHex)
                        .append("status", SkipErrorTableStatusEnum.RECOVERING.name()));

        // 包装外先强断言未选中表保持 SKIPPED 且多表/全量均至少更新首条（防止退化为 0/0 完全不更新时仍被 XFAIL 吞掉）
        assertThat(unselectedT3Status)
                .as("unselected table t3 must remain SKIPPED")
                .isEqualTo(SkipErrorTableStatusEnum.SKIPPED.name());
        assertThat(multiRecoveringCount)
                .as("multi-table recovering must update at least 1 row (must not regress to 0)")
                .isGreaterThanOrEqualTo(1L);
        assertThat(allRecoveringCount)
                .as("all-table recovering must update at least 1 row (must not regress to 0)")
                .isGreaterThanOrEqualTo(1L);

        ItAssertions.expectKnownDefect(
                "tapdata/tapdata-baseit#19/TM-DEF-32",
                "TaskSkipErrorTableRepository#changeTableStatus(L171-172) 误用 updateFirst 仅更新首条且硬编码 return 0 导致多表/全量恢复漏更新且响应 data 恒为 false",
                AssertionError.class,
                err -> err instanceof MultipleFailuresError mfe
                        && multiRecoveringCount == 1L
                        && allRecoveringCount == 1L
                        && !multiData
                        && !allData
                        && mfe.getFailures().size() == 4
                        && mfe.getFailures().stream().anyMatch(f -> f.getMessage() != null && f.getMessage().contains("multi-table recovering count"))
                        && mfe.getFailures().stream().anyMatch(f -> f.getMessage() != null && f.getMessage().contains("multi-table response data"))
                        && mfe.getFailures().stream().anyMatch(f -> f.getMessage() != null && f.getMessage().contains("all-table recovering count"))
                        && mfe.getFailures().stream().anyMatch(f -> f.getMessage() != null && f.getMessage().contains("all-table response data")),
                () -> assertAll(
                        () -> assertThat(multiRecoveringCount)
                                .as("multi-table recovering count")
                                .isEqualTo(2L),
                        () -> assertThat(multiData)
                                .as("multi-table response data")
                                .isTrue(),
                        () -> assertThat(allRecoveringCount)
                                .as("all-table recovering count")
                                .isEqualTo(3L),
                        () -> assertThat(allData)
                                .as("all-table response data")
                                .isTrue()
                )
        );
    }

    @Test
    @DisplayName("TM-03.7-07: 恢复完成按表名批量删除、不存在返回 false 及空参 BizException 拦截")
    void tm037_07_shouldDeleteRecoveredTablesAndRejectNullOrEmptyArgsWithBizException() throws Exception {
        ObjectId taskId = seedStoppedMigrateTask(admin, "skip-recovered");
        String taskHex = taskId.toHexString();
        Date now = new Date();
        seedSkipDoc(taskHex, "r1", "tr1", SkipErrorTableStatusEnum.RECOVERING, now);
        seedSkipDoc(taskHex, "r2", "tr2", SkipErrorTableStatusEnum.RECOVERING, now);
        seedSkipDoc(taskHex, "keep_t", "tk", SkipErrorTableStatusEnum.SKIPPED, now);

        SkipErrorTableRecoveredVo deleteVo = new SkipErrorTableRecoveredVo();
        deleteVo.setSourceTables(List.of("r1", "r2"));
        mockMvc.perform(asUser(post("/api/Task/" + taskHex + "/skip-error-table-recovered")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(deleteVo)), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data").value(true));

        assertThat(mongoTemplate.getCollection(COLL_SKIP_ERROR)
                .countDocuments(new Document("taskId", taskHex))).isEqualTo(1L);
        assertThat(mongoTemplate.getCollection(COLL_SKIP_ERROR)
                .find(new Document("taskId", taskHex)).first().getString("sourceTable")).isEqualTo("keep_t");

        SkipErrorTableRecoveredVo missingVo = new SkipErrorTableRecoveredVo();
        missingVo.setSourceTables(List.of("non_existent_table"));
        mockMvc.perform(asUser(post("/api/Task/" + taskHex + "/skip-error-table-recovered")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(missingVo)), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data").value(false));

        SkipErrorTableRecoveredVo emptyTablesVo = new SkipErrorTableRecoveredVo();
        emptyTablesVo.setSourceTables(List.of());
        String emptyBody = mockMvc.perform(asUser(post("/api/Task/" + taskHex + "/skip-error-table-recovered")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(emptyTablesVo)), admin))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString();
        JsonNode emptyResp = JSON.readTree(emptyBody);
        assertThat(emptyResp.path("code").asText()).isEqualTo("SystemError");
        assertThat(emptyResp.path("stack").asText()).contains("BizException");

        MockHttpServletRequest rawReq = new MockHttpServletRequest();
        rawReq.setAttribute(com.tapdata.tm.base.security.LoginUserResolver.LOGIN_USER_ATTRIBUTE, admin);
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(rawReq));
        try {
            ResponseMessage<Boolean> nullVoResp = controller.deleteByTableNames(rawReq, taskHex, null);
            assertThat(nullVoResp.getCode()).isEqualTo("SystemError");
            assertThat(nullVoResp.getStack()).contains("BizException");
        } finally {
            RequestContextHolder.resetRequestAttributes();
        }
    }

    @Test
    @DisplayName("TM-03.7-08: 任务重置 renew 经 TaskSkipErrorTableAop 级联清空目标任务跳表，隔离其他任务")
    void tm037_08_shouldCascadeDeleteSkipErrorTablesViaAopOnTaskRenew() {
        String agentId = "it-skip-renew-" + UUID.randomUUID().toString().substring(0, 8);
        seed.seedOnlineWorker(agentId, admin);

        ObjectId taskA = seedStoppedMigrateTask(admin, "skip-aop-renew-a");
        ObjectId taskB = seedStoppedMigrateTask(admin, "skip-aop-renew-b");
        Date now = new Date();
        seedSkipDoc(taskA.toHexString(), "a1", "ta1", SkipErrorTableStatusEnum.SKIPPED, now);
        seedSkipDoc(taskA.toHexString(), "a2", "ta2", SkipErrorTableStatusEnum.RECOVERING, now);
        seedSkipDoc(taskB.toHexString(), "b1", "tb1", SkipErrorTableStatusEnum.SKIPPED, now);

        taskService.renew(taskA, admin, false);

        assertThat(seed.findTaskDoc(taskA).getString("status")).isEqualTo(TaskDto.STATUS_RENEWING);
        assertThat(mongoTemplate.getCollection(COLL_SKIP_ERROR)
                .countDocuments(new Document("taskId", taskA.toHexString()))).isZero();
        assertThat(mongoTemplate.getCollection(COLL_SKIP_ERROR)
                .countDocuments(new Document("taskId", taskB.toHexString()))).isEqualTo(1L);
    }

    @Test
    @DisplayName("TM-03.7-09: 任务删除 remove 经 TaskSkipErrorTableAop 级联清空目标任务跳表，无孤儿记录残留")
    void tm037_09_shouldCascadeDeleteSkipErrorTablesViaAopOnTaskRemove() {
        ObjectId taskA = seedStoppedMigrateTask(admin, "skip-aop-remove-a");
        ObjectId taskB = seedStoppedMigrateTask(admin, "skip-aop-remove-b");
        Date now = new Date();
        seedSkipDoc(taskA.toHexString(), "rm1", "trm1", SkipErrorTableStatusEnum.SKIPPED, now);
        seedSkipDoc(taskA.toHexString(), "rm2", "trm2", SkipErrorTableStatusEnum.RECOVERING, now);
        seedSkipDoc(taskB.toHexString(), "keep1", "tkeep1", SkipErrorTableStatusEnum.SKIPPED, now);

        taskService.remove(taskA, admin);

        assertThat(seed.findTaskDoc(taskA).getBoolean("is_deleted")).isTrue();
        assertThat(mongoTemplate.getCollection(COLL_SKIP_ERROR)
                .countDocuments(new Document("taskId", taskA.toHexString()))).isZero();
        assertThat(mongoTemplate.getCollection(COLL_SKIP_ERROR)
                .countDocuments(new Document("taskId", taskB.toHexString()))).isEqualTo(1L);
    }

    @Test
    @DisplayName("TM-03.7-10: 非法 taskId、不存在 taskId、跨租户访问与 View/Edit 分级权限校验（Enterprise 真实 RBAC；OSS 验证 Controller 权限调用与动作分流）")
    void tm037_10_shouldEnforceCrossTenantIsolationViewEditPermissionsAndRejectInvalidTaskId() throws Exception {
        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        UserDetail tenantA = tenants.tenantA().user();
        UserDetail tenantB = tenants.tenantB().user();
        UserDetail viewOnlyUser = auth.userWithPermissions(
                tenants.tenantA().tenantId(), "v2_data_replication_all_data").user();

        ObjectId taskA = seedStoppedMigrateTask(tenantA, "skip-perm-a");
        String taskAHex = taskA.toHexString();
        String missingHex = new ObjectId().toHexString();
        seedSkipDoc(taskAHex, "existing_t", "tgt_e", SkipErrorTableStatusEnum.SKIPPED, new Date());

        IDataPermissionHelper previousHelper = (IDataPermissionHelper) ReflectionTestUtils.getField(
                DataPermissionHelper.class, "iDataPermissionHelper");
        try {
            if (!isEnterpriseRuntime()) {
                // Enterprise 运行时严禁替换，直接使用真实 RBAC 与 DataPermissionHelperImpl；
                // OSS 真实 DataPermissionHelperImpl 无企业角色矩阵实现，仅验证 Controller 权限调用与 View/Edit 动作分流。
                new DataPermissionHelper(new EnforcingTaskDataPermissionHelper(
                        tenantA.getCustomerId(), Set.of(viewOnlyUser.getUserId())));
            }

            assertAllFiveEndpointsDenied("not-an-object-id", tenantA);
            assertAllFiveEndpointsDenied(missingHex, tenantA);
            assertAllFiveEndpointsDenied(taskAHex, tenantB);

            mockMvc.perform(asUser(get("/api/Task/" + taskAHex + "/skip-error-table"), viewOnlyUser))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code").value("ok"))
                    .andExpect(jsonPath("$.data.total").value(1));

            assertEditEndpointsDenied(taskAHex, viewOnlyUser);

            assertThat(mongoTemplate.getCollection(COLL_SKIP_ERROR)
                    .countDocuments(new Document("taskId", taskAHex))).isEqualTo(1L);
            assertThat(mongoTemplate.getCollection(COLL_SKIP_ERROR)
                    .find(new Document("taskId", taskAHex)).first().getString("status"))
                    .isEqualTo("SKIPPED");
        } finally {
            if (!isEnterpriseRuntime()) {
                ReflectionTestUtils.setField(DataPermissionHelper.class, "iDataPermissionHelper", previousHelper);
            }
        }
    }

    private void assertAllFiveEndpointsDenied(String taskId, UserDetail caller) throws Exception {
        assertDenied(mockMvc.perform(asUser(get("/api/Task/" + taskId + "/skip-error-table"), caller))
                .andReturn().getResponse().getContentAsString());
        assertEditEndpointsDenied(taskId, caller);
    }

    private void assertEditEndpointsDenied(String taskId, UserDetail caller) throws Exception {
        TaskSkipErrorTableDto addBody = new TaskSkipErrorTableDto();
        addBody.setSourceTable("evil_t");
        addBody.setTargetTable("evil_tgt");
        assertDenied(mockMvc.perform(asUser(post("/api/Task/" + taskId + "/skip-error-table")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(addBody)), caller))
                .andReturn().getResponse().getContentAsString());

        SkipErrorTableRecoveredVo recBody = new SkipErrorTableRecoveredVo();
        recBody.setSourceTables(List.of("existing_t"));
        assertDenied(mockMvc.perform(asUser(post("/api/Task/" + taskId + "/skip-error-table-recovered")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(recBody)), caller))
                .andReturn().getResponse().getContentAsString());

        assertDenied(mockMvc.perform(asUser(get("/api/Task/" + taskId + "/skip-error-table-status"), caller))
                .andReturn().getResponse().getContentAsString());

        assertDenied(mockMvc.perform(asUser(put("/api/Task/" + taskId + "/skip-error-table-recovering")
                        .param("sourceTables", "existing_t"), caller))
                .andReturn().getResponse().getContentAsString());
    }

    private static void assertDenied(String responseBody) throws Exception {
        JsonNode root = JSON.readTree(responseBody);
        assertThat(root.path("code").asText()).isNotEqualTo("ok");
        assertThat(responseBody).contains("NoPermission");
    }

    private ObjectId seedStoppedMigrateTask(UserDetail owner, String prefix) {
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("src"), "Mysql", "mysql-pdk", null, owner);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "mysql-pdk", null, owner);
        ObjectId taskId = seed.seedMigrateTask(
                seed.uniqueName(prefix), TaskDto.STATUS_STOP, srcConn, tgtConn, List.of("orders"), owner);
        trackedTaskIds.add(taskId.toHexString());
        return taskId;
    }

    private void seedSkipDoc(
            String taskId, String sourceTable, String targetTable, SkipErrorTableStatusEnum status, Date timestamp) {
        mongoTemplate.getCollection(COLL_SKIP_ERROR).insertOne(new Document("_id", new ObjectId())
                .append("taskId", taskId)
                .append("sourceTable", sourceTable)
                .append("targetTable", targetTable)
                .append("status", status.name())
                .append("skipStage", "CDC")
                .append("errorCode", "ERR_SEED")
                .append("errorMessage", "seeded skip table")
                .append("created", timestamp)
                .append("updated", timestamp));
    }

    private static final class EnforcingTaskDataPermissionHelper implements IDataPermissionHelper {
        private final String allowedTenantId;
        private final Set<String> viewOnlyUserIds;

        private EnforcingTaskDataPermissionHelper(String allowedTenantId, Set<String> viewOnlyUserIds) {
            this.allowedTenantId = allowedTenantId;
            this.viewOnlyUserIds = viewOnlyUserIds;
        }

        @Override
        public Set<String> mergeActions(Set<String> actions, Set<String> roleIds, List<DataPermissionAction> permissionItems) {
            return actions;
        }

        @Override
        public boolean setFilterConditions(boolean need2SetFilter, Query query, UserDetail userDetail) {
            return true;
        }

        @Override
        public <E extends BaseEntity, D extends BaseDto> void convert(E entity, D dto) {
        }

        @Override
        public void cleanAuthOfRoleDelete(Set<String> roleIds) {
        }

        @Override
        public <T> T check(UserDetail userDetail, DataPermissionMenuEnums menuEnums, DataPermissionActionEnums actionEnums,
                           DataPermissionDataTypeEnums dataTypeEnums, String id, Supplier<T> supplier, Supplier<T> noAuthSupplier) {
            return supplier.get();
        }

        @Override
        public <T, D extends BaseDto> T checkOfQuery(
                UserDetail userDetail,
                DataPermissionDataTypeEnums dataTypeEnums,
                DataPermissionActionEnums actionEnums,
                Supplier<D> querySupplier,
                Function<D, DataPermissionMenuEnums> menuEnumsFun,
                Supplier<T> supplier,
                Supplier<T> unAuthSupplier) {
            D found = querySupplier.get();
            if (found == null || !Objects.equals(allowedTenantId, userDetail.getCustomerId())) {
                return unAuthSupplier.get();
            }
            if (viewOnlyUserIds.contains(userDetail.getUserId()) && actionEnums != DataPermissionActionEnums.View) {
                return unAuthSupplier.get();
            }
            return supplier.get();
        }

        @Override
        public String signEncode(String currentId, String parentId) {
            return currentId;
        }

        @Override
        public String signDecode(HttpServletRequest request, String id) {
            return null;
        }
    }
}
