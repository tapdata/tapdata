package com.tapdata.tm.dag;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.alarm.Level;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.UnknownNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.vo.TestRunDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.task.entity.TaskDagCheckLog;
import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.service.TaskDagService;
import com.tapdata.tm.task.service.TaskNodeService;
import com.tapdata.tm.task.service.TaskScheduleService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.task.service.impl.dagcheckstrategy.DataInspectStrategyImpl;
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
import org.springframework.http.MediaType;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * TM-02.1（tapdata/tapdata-baseit#7，PR 必跑，L1 真 Mongo 6 条原子用例）：
 * 未知节点真 Mongo 落库回读保真与损坏 DAG 防抹库、启动/复制/试运行三路径阻断、
 * 调度器置 error 防循环重试、自动校验优雅报错、dag vs dagNotHistory 写历史与共享缓存写护栏。
 */
@TmMongoL1
@Tag(ItTags.PR_REQUIRED)
@DisplayName("TM-02.1 未知节点拦截、损坏 DAG 守卫与 DAG 历史更新（L1 真 Mongo）")
class DagUnknownNodeAndUpdateMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String COLL_DDL_TASK_HISTORIES = "DDlTaskHistories";
    private static final String COLL_MONITORING_LOGS_REAL = "monitoringLogs";

    @Autowired
    private TaskServiceImpl taskService;

    @Autowired
    private TaskNodeService taskNodeService;

    @Autowired
    private TaskScheduleService taskScheduleService;

    @Autowired
    private TaskDagService taskDagService;

    @Autowired
    private DataInspectStrategyImpl dataInspectStrategy;

    private MultiTenantAuthFixture.Identity adminId;
    private ObjectId srcConnId;
    private ObjectId tgtConnId;
    private final List<String> extraCleanupTaskIds = new ArrayList<>();

    @BeforeEach
    void setUpFixture() {
        seed.forceBuildProfile("DAAS");
        adminId = auth.admin("tm021-" + shortTag());
        srcConnId = seed.seedConnection(seed.uniqueName("tm021-src"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());
        tgtConnId = seed.seedConnection(seed.uniqueName("tm021-tgt"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());
    }

    @AfterEach
    void cleanupExtraCollections() {
        for (String taskId : extraCleanupTaskIds) {
            mongoTemplate.getCollection(COLL_DDL_TASK_HISTORIES).deleteMany(new Document("taskId", taskId));
            mongoTemplate.getCollection(COLL_MONITORING_LOGS_REAL).deleteMany(new Document("taskId", taskId));
        }
        extraCleanupTaskIds.clear();
    }

    @Test
    @DisplayName("TM-01-09 DAG 未知节点真 Mongo 落库回读保真与损坏文档防抹库守卫")
    void tm01_09_shouldPreserveUnknownNodeInMongoAndRejectCorruptDagWithoutOverwriting() {
        // 1. 未知节点经真实 Mongo 落库 -> TaskEntity/TaskDto 回读 -> 再次写回，全部扩展属性零丢失
        Document rawUnknownNode = new Document("id", "unk-mongo-1")
                .append("name", "Future Dev Node")
                .append("type", "dev_future_ai_node")
                .append("catalog", "processor")
                .append("devScript", "return record;")
                .append("devNested", new Document("batch", 32).append("mode", "strict"))
                .append("devArray", List.of("f1", "f2"));
        Document rawDag = new Document("nodes", List.of(
                new Document("id", "tbl-1").append("type", "table").append("name", "orders")
                        .append("tableName", "orders").append("connectionId", srcConnId.toHexString()),
                rawUnknownNode))
                .append("edges", List.of(new Document("source", "tbl-1").append("target", "unk-mongo-1")));

        ObjectId unknownTaskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("tm0109-unknown"))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("dag", rawDag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        TaskEntity loadedEntity = mongoTemplate.findById(unknownTaskId, TaskEntity.class);
        assertNotNull(loadedEntity);
        assertNotNull(loadedEntity.getDag());
        assertEquals(2, loadedEntity.getDag().getNodes().size());
        assertInstanceOf(TableNode.class, loadedEntity.getDag().getNode("tbl-1"));
        UnknownNode loadedUnknown = assertInstanceOf(UnknownNode.class, loadedEntity.getDag().getNode("unk-mongo-1"));
        assertEquals("dev_future_ai_node", loadedUnknown.getType());

        // 通过生产 TaskEntity 写回 Mongo，旁路直查原始 BSON 核验未知节点全部扩展字段完好无损
        mongoTemplate.save(loadedEntity);
        Document afterWriteBack = seed.findTaskDoc(unknownTaskId);
        List<Document> writtenNodes = afterWriteBack.get("dag", Document.class).getList("nodes", Document.class);
        Document writtenUnknown = writtenNodes.stream()
                .filter(d -> "unk-mongo-1".equals(d.getString("id")))
                .findFirst().orElseThrow();
        assertAll("未知节点写回真 Mongo 后全部扩展属性完整保留",
                () -> assertEquals("dev_future_ai_node", writtenUnknown.getString("type")),
                () -> assertEquals("Future Dev Node", writtenUnknown.getString("name")),
                () -> assertEquals("return record;", writtenUnknown.getString("devScript")),
                () -> assertEquals(new Document("batch", 32).append("mode", "strict"), writtenUnknown.get("devNested")),
                () -> assertEquals(List.of("f1", "f2"), writtenUnknown.getList("devArray", String.class))
        );

        // 2. 损坏 DAG（nodes 字段为非数组非法结构，JsonUtil 解析为 null）触发 DagDeserializeConvert 抛 IllegalStateException，严禁空 DAG 覆写原文档
        Document corruptDag = new Document("nodes", "CORRUPTED_NOT_AN_ARRAY")
                .append("edges", List.of())
                .append("sentinelPayload", "DO_NOT_ERASE");
        ObjectId corruptTaskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("tm0109-corrupt"))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("dag", corruptDag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        Throwable ex = assertThrows(Throwable.class, () -> mongoTemplate.findById(corruptTaskId, TaskEntity.class));
        IllegalStateException rootIllegalState = unwrapCause(ex, IllegalStateException.class);
        assertNotNull(rootIllegalState, "损坏 DAG 反序列化必须抛出 IllegalStateException，实际=" + ex);
        assertTrue(rootIllegalState.getMessage().contains("Unable to deserialize task DAG"), rootIllegalState.getMessage());

        // 旁路直查原始 Mongo 文档，确认原损坏数据完好保留未被空 DAG 抹除
        Document intactDoc = seed.findTaskDoc(corruptTaskId);
        assertEquals("CORRUPTED_NOT_AN_ARRAY", intactDoc.get("dag", Document.class).getString("nodes"));
        assertEquals("DO_NOT_ERASE", intactDoc.get("dag", Document.class).getString("sentinelPayload"));
    }

    @Test
    @DisplayName("TM-01-10 含未知节点任务阻断启动（Task.UnknownNodeType）、复制（Task.CopyUnknownNodeType）与试运行（Task.TestRunUnknownNodeType）")
    void tm01_10_shouldBlockStartCopyAndTestRunForTaskWithUnknownNode() throws Exception {
        String taskName = seed.uniqueName("tm0110-unk");
        Document dagDoc = new Document("nodes", List.of(
                new Document("id", "src-t").append("type", "table").append("name", "orders")
                        .append("tableName", "orders").append("connectionId", srcConnId.toHexString()),
                new Document("id", "unk-1").append("type", "dev_beta_processor").append("name", "Beta Node")
                        .append("catalog", "processor"),
                new Document("id", "js-1").append("type", "js_processor").append("name", "JS Node")
                        .append("script", "function process(r){ return r; }"),
                new Document("id", "tgt-t").append("type", "table").append("name", "orders_out")
                        .append("tableName", "orders_out").append("connectionId", tgtConnId.toHexString())))
                .append("edges", List.of(
                        new Document("source", "src-t").append("target", "unk-1"),
                        new Document("source", "unk-1").append("target", "js-1"),
                        new Document("source", "js-1").append("target", "tgt-t")));

        ObjectId taskId = seed.seedTask(new Document()
                .append("name", taskName)
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("testTaskId", new ObjectId().toHexString())
                .append("dag", dagDoc)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        extraCleanupTaskIds.add(taskId.toHexString());

        // 1. 启动阻断 -> Task.UnknownNodeType
        TaskDto loadedTask = taskService.findById(taskId, adminId.user());
        BizException startEx = assertThrows(BizException.class,
                () -> taskService.start(loadedTask, adminId.user(), "11"));
        assertEquals("Task.UnknownNodeType", startEx.getErrorCode());
        assertArrayEquals(new Object[]{"dev_beta_processor"}, startEx.getArgs());
        assertEquals(TaskDto.STATUS_EDIT, seed.findTaskDoc(taskId).getString("status"));

        // 2. 复制阻断（真实 MockMvc PUT /api/Task/copy/{id}）-> Task.CopyUnknownNodeType 且不生副本
        String copyBody = mockMvc.perform(asUser(put("/api/Task/copy/" + taskId.toHexString()), adminId.user()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        JsonNode copyJson = MAPPER.readTree(copyBody);
        assertEquals("Task.CopyUnknownNodeType", copyJson.path("code").asText(), copyBody);
        assertEquals(0L, seed.countTasksByName(taskName + " - Copy"));

        // 3. 试运行阻断（旧版 POST /api/Task/migrate-js/test-run 与 RPC testRunJsNodeRPC 双入口）-> Task.TestRunUnknownNodeType
        TestRunDto testRunDto = new TestRunDto();
        testRunDto.setTaskId(taskId.toHexString());
        testRunDto.setJsNodeId("js-1");
        testRunDto.setScript("function process(r){ return r; }");
        testRunDto.setRows(1);
        testRunDto.setVersion(1L);

        String legacyTestRunBody = mockMvc.perform(asUser(post("/api/Task/migrate-js/test-run")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(testRunDto)), adminId.user()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertEquals("Task.TestRunUnknownNodeType", MAPPER.readTree(legacyTestRunBody).path("code").asText(), legacyTestRunBody);

        BizException rpcEx = assertThrows(BizException.class,
                () -> taskNodeService.testRunJsNodeRPC(testRunDto, adminId.user(), 1));
        assertEquals("Task.TestRunUnknownNodeType", rpcEx.getErrorCode());
        assertArrayEquals(new Object[]{"dev_beta_processor"}, rpcEx.getArgs());
    }

    @Test
    @DisplayName("TM-01-17 POST /api/Task/dag 写入 DDlTaskHistories vs POST /api/Task/dagNotHistory 不写历史")
    void tm01_17_shouldWriteDdlHistoryOnDagEndpointAndSkipHistoryOnDagNotHistory() throws Exception {
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("tm0117-hist"), TaskDto.STATUS_EDIT,
                srcConnId, tgtConnId, List.of("orders"), adminId.user());
        extraCleanupTaskIds.add(taskId.toHexString());

        assertEquals(0L, countDdlHistories(taskId));

        // 1. POST /api/Task/dag -> 更新 DAG 并新增 1 条 DDlTaskHistories
        Map<String, Object> dagV1 = migrateDagPayload(List.of("orders", "order_items"));
        JsonNode respWithHistory = postDagEndpoint("/api/Task/dag", taskId, dagV1);
        assertEquals("ok", respWithHistory.path("code").asText(), respWithHistory.toString());

        assertEquals(1L, countDdlHistories(taskId), "POST /api/Task/dag 必须写入 1 条 DDlTaskHistories");
        assertEquals(List.of("orders", "order_items"), readSourceTableNames(taskId));

        // 2. POST /api/Task/dagNotHistory -> 仅更新 DAG，DDlTaskHistories 保持 1 条不增长
        Map<String, Object> dagV2 = migrateDagPayload(List.of("orders", "order_items", "payments"));
        JsonNode respNoHistory = postDagEndpoint("/api/Task/dagNotHistory", taskId, dagV2);
        assertEquals("ok", respNoHistory.path("code").asText(), respNoHistory.toString());

        assertEquals(1L, countDdlHistories(taskId), "POST /api/Task/dagNotHistory 严禁产生冗余历史记录");
        assertEquals(List.of("orders", "order_items", "payments"), readSourceTableNames(taskId));
    }

    @Test
    @DisplayName("TM-02.1-07 调度器 rejectUnknownNodes 将含未知节点任务置为 error 并写 ERROR 监控日志防止循环重试")
    void tm02_1_07_shouldMoveTaskWithUnknownNodeToErrorInSchedulerToPreventRetryLoop() {
        Document dagWithUnknown = new Document("nodes", List.of(
                new Document("id", "src-s").append("type", "table").append("name", "orders")
                        .append("tableName", "orders").append("connectionId", srcConnId.toHexString()),
                new Document("id", "unk-s1").append("type", "dev_z_sched").append("name", "Z"),
                new Document("id", "unk-s2").append("type", "dev_a_sched").append("name", "A")))
                .append("edges", List.of(
                        new Document("source", "src-s").append("target", "unk-s1"),
                        new Document("source", "unk-s1").append("target", "unk-s2")));

        ObjectId unknownTaskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("tm02107-sched-unk"))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC)
                .append("status", TaskDto.STATUS_SCHEDULE_FAILED)
                .append("dag", dagWithUnknown)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        extraCleanupTaskIds.add(unknownTaskId.toHexString());

        TaskDto taskDto = taskService.findById(unknownTaskId, adminId.user());
        boolean rejected = taskScheduleService.rejectUnknownNodes(taskDto, adminId.user());
        assertTrue(rejected, "含未知节点任务 rejectUnknownNodes 必须返回 true");

        // 旁路直查真 Mongo Task 与 MonitoringLogs
        Document updatedTask = seed.findTaskDoc(unknownTaskId);
        assertEquals(TaskDto.STATUS_ERROR, updatedTask.getString("status"),
                "含未知节点任务必须经 DataFlowEvent.ERROR 转为 error 态而非维持 schedule_failed");

        List<Document> logs = new ArrayList<>();
        mongoTemplate.getCollection(COLL_MONITORING_LOGS_REAL)
                .find(new Document("taskId", unknownTaskId.toHexString()))
                .into(logs);
        assertFalse(logs.isEmpty(), "应写入 MonitoringLogs 监控日志");
        assertTrue(logs.stream().anyMatch(d -> Level.ERROR.name().equals(d.getString("level"))
                        && d.getString("message").contains("dev_a_sched, dev_z_sched")),
                "应写入 Level.ERROR 且按字典序含全部未知类型的监控日志，实际=" + logs);

        // 对照组：仅含已注册节点的任务返回 false 且状态不变
        ObjectId normalTaskId = seed.seedMigrateTask(seed.uniqueName("tm02107-normal"), TaskDto.STATUS_WAIT_START,
                srcConnId, tgtConnId, List.of("orders"), adminId.user());
        assertFalse(taskScheduleService.rejectUnknownNodes(taskService.findById(normalTaskId, adminId.user()), adminId.user()));
        assertEquals(TaskDto.STATUS_WAIT_START, seed.findTaskDoc(normalTaskId).getString("status"));
    }

    @Test
    @DisplayName("TM-02.1-08 开启自动数据校验的任务含 UnknownNode 时优雅报错 DATA_INSPECT_NOT_SUPORTS 而非 NodeEnum.valueOf 崩溃")
    void tm02_1_08_shouldReportUnsupportedErrorInsteadOfCrashingInAutoInspectStrategy() {
        Document dagWithUnknown = new Document("nodes", List.of(
                new Document("id", "src-di").append("type", "database").append("name", "src-db")
                        .append("connectionId", srcConnId.toHexString()).append("tableNames", List.of("orders")),
                new Document("id", "unk-di").append("type", "dev_inspect_unknown").append("name", "FutureInspectOp"),
                new Document("id", "tgt-di").append("type", "database").append("name", "tgt-db")
                        .append("connectionId", tgtConnId.toHexString())))
                .append("edges", List.of(
                        new Document("source", "src-di").append("target", "unk-di"),
                        new Document("source", "unk-di").append("target", "tgt-di")));

        ObjectId taskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("tm02108-inspect"))
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("status", TaskDto.STATUS_EDIT)
                .append("isAutoInspect", true)
                .append("canOpenInspect", true)
                .append("dag", dagWithUnknown)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        TaskDto loaded = taskService.findById(taskId, adminId.user());
        assertTrue(loaded.isAutoInspect());
        assertEquals(Boolean.TRUE, loaded.getCanOpenInspect());

        List<TaskDagCheckLog> logs = dataInspectStrategy.getLogs(loaded, adminId.user(), Locale.US);
        assertNotNull(logs);
        assertFalse(logs.isEmpty(), "应返回不支持数据校验的 ERROR 级别日志");
        assertTrue(logs.stream().noneMatch(l -> l.getLog().contains("check error")
                        || l.getLog().contains("No enum constant")),
                "严禁命中兜底 catch(Exception) 输出 check error 或 No enum constant，实际=" + logs);
        assertTrue(logs.stream().anyMatch(l -> l.getGrade() == Level.ERROR
                        && l.getLog().contains("FutureInspectOp(dev_inspect_unknown)")
                        && l.getLog().contains("does not support inspection")),
                "日志应为 Level.ERROR 且精准命中 DATA_INSPECT_NOT_SUPORTS 格式化结果（含 FutureInspectOp(dev_inspect_unknown) 与不支持校验提示），实际=" + logs);
    }

    @Test
    @DisplayName("TM-02.1-09 dag/dagNotHistory 共享缓存写护栏、tmCurrentTime 差异与 calculationDagHash 硬编码短路缺陷")
    void tm02_1_09_shouldGuardShareCacheDagWriteDifferentiateTmCurrentTimeAndExposeDagHashShortCircuit() throws Exception {
        // 1. 共享缓存任务（含 mem_cache 节点且 shareCache=true）：通用 /api/Task/dag 与 /api/Task/dagNotHistory 均抛 Task.ShareCacheUseDedicatedUpdate
        Document shareCacheDag = new Document("nodes", List.of(
                new Document("id", "sc-src").append("type", "table").append("name", "users")
                        .append("tableName", "users").append("connectionId", srcConnId.toHexString()),
                new Document("id", "sc-cache").append("type", "mem_cache").append("catalog", "memCache")
                        .append("name", "cache-users").append("cacheName", "cache-users")))
                .append("edges", List.of(new Document("source", "sc-src").append("target", "sc-cache")));

        ObjectId shareCacheTaskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("tm02109-sc"))
                .append("syncType", TaskDto.SYNC_TYPE_MEM_CACHE)
                .append("shareCache", true)
                .append("status", TaskDto.STATUS_EDIT)
                .append("dag", shareCacheDag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        extraCleanupTaskIds.add(shareCacheTaskId.toHexString());

        Map<String, Object> replacementDag = migrateDagPayload(List.of("tampered_table"));
        JsonNode scDagResp = postDagEndpoint("/api/Task/dag", shareCacheTaskId, replacementDag);
        JsonNode scNoHistResp = postDagEndpoint("/api/Task/dagNotHistory", shareCacheTaskId, replacementDag);
        assertAll("共享缓存任务拒绝通用 dag / dagNotHistory 写入口",
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate", scDagResp.path("code").asText(), scDagResp.toString()),
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate", scNoHistResp.path("code").asText(), scNoHistResp.toString()),
                () -> assertEquals(0L, countDdlHistories(shareCacheTaskId)),
                () -> assertEquals("sc-cache", seed.findTaskDoc(shareCacheTaskId)
                        .get("dag", Document.class).getList("nodes", Document.class).get(1).getString("id"))
        );

        // 2. 普通任务：dagNotHistory 不改 tmCurrentTime 不写历史；dag 更新 tmCurrentTime 并写 DDlTaskHistories
        ObjectId normalTaskId = seed.seedMigrateTask(seed.uniqueName("tm02109-normal"), TaskDto.STATUS_EDIT,
                srcConnId, tgtConnId, List.of("t1"), adminId.user());
        extraCleanupTaskIds.add(normalTaskId.toHexString());

        assertNull(seed.findTaskDoc(normalTaskId).get("tmCurrentTime"));
        JsonNode noHistResp = postDagEndpoint("/api/Task/dagNotHistory", normalTaskId, migrateDagPayload(List.of("t1", "t2")));
        assertEquals("ok", noHistResp.path("code").asText(), noHistResp.toString());
        assertNull(seed.findTaskDoc(normalTaskId).get("tmCurrentTime"), "dagNotHistory 不得写入 tmCurrentTime");
        assertEquals(0L, countDdlHistories(normalTaskId), "dagNotHistory 不得写入 DDlTaskHistories");

        long beforeCall = System.currentTimeMillis();
        JsonNode histResp = postDagEndpoint("/api/Task/dag", normalTaskId, migrateDagPayload(List.of("t1", "t2", "t3")));
        assertEquals("ok", histResp.path("code").asText(), histResp.toString());
        Long tmCurrentTime = seed.findTaskDoc(normalTaskId).getLong("tmCurrentTime");
        assertNotNull(tmCurrentTime, "POST /api/Task/dag 必须写入 tmCurrentTime");
        assertTrue(tmCurrentTime >= beforeCall, "tmCurrentTime 应反映本次更新时间");
        assertEquals(1L, countDdlHistories(normalTaskId), "POST /api/Task/dag 必须写入 DDlTaskHistories");

        // 3. Strict XFAIL (TM-DEF-49): TaskDagServiceImpl#calculationDagHash 第 43 行存在 if (true) return random.nextInt() 硬编码短路
        TaskDto sameTask = taskService.findById(normalTaskId, adminId.user());
        Set<Integer> observedHashes = new LinkedHashSet<>();
        for (int i = 0; i < 5; i++) {
            observedHashes.add(taskDagService.calculationDagHash(sameTask));
        }

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#7/TM-DEF-49",
                "TaskDagServiceImpl#calculationDagHash:L42-L45 硬编码 if (true) return random.nextInt() 短路，导致同一 DAG 无法产生确定性哈希",
                "同一 DAG 多次计算哈希必须保持确定性一致",
                () -> assertEquals(1, observedHashes.size(),
                        "同一 DAG 多次计算哈希必须保持确定性一致，实际出现多个随机值=" + observedHashes));
    }

    private JsonNode postDagEndpoint(String path, ObjectId taskId, Map<String, Object> dagPayload) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("id", taskId.toHexString());
        body.put("dag", dagPayload);
        String resp = mockMvc.perform(asUser(post(path)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(body)), adminId.user()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        return MAPPER.readTree(resp);
    }

    private Map<String, Object> migrateDagPayload(List<String> tableNames) {
        Map<String, Object> src = new LinkedHashMap<>();
        src.put("id", "src-node");
        src.put("type", "database");
        src.put("name", "source-db");
        src.put("connectionId", srcConnId.toHexString());
        src.put("databaseType", "Mysql");
        src.put("migrateTableSelectType", "custom");
        src.put("tableNames", tableNames);

        Map<String, Object> tgt = new LinkedHashMap<>();
        tgt.put("id", "tgt-node");
        tgt.put("type", "database");
        tgt.put("name", "target-db");
        tgt.put("connectionId", tgtConnId.toHexString());
        tgt.put("databaseType", "Mysql");

        return Map.of(
                "nodes", List.of(src, tgt),
                "edges", List.of(Map.of("source", "src-node", "target", "tgt-node")));
    }

    private long countDdlHistories(ObjectId taskId) {
        return mongoTemplate.getCollection(COLL_DDL_TASK_HISTORIES)
                .countDocuments(new Document("taskId", taskId.toHexString()));
    }

    private List<String> readSourceTableNames(ObjectId taskId) {
        Document doc = seed.findTaskDoc(taskId);
        List<Document> nodes = doc.get("dag", Document.class).getList("nodes", Document.class);
        Document src = nodes.stream().filter(n -> "src-node".equals(n.getString("id"))).findFirst().orElseThrow();
        return src.getList("tableNames", String.class);
    }

    private static <T extends Throwable> T unwrapCause(Throwable ex, Class<T> target) {
        Throwable cur = ex;
        while (cur != null) {
            if (target.isInstance(cur)) {
                return target.cast(cur);
            }
            cur = cur.getCause();
        }
        return null;
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
