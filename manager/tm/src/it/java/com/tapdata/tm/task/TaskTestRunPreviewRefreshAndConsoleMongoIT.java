package com.tapdata.tm.task;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import com.tapdata.tm.commons.alarm.Level;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.NodeEnum;
import com.tapdata.tm.commons.dag.nodes.PreviewTargetNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.dag.vo.TestRunDto;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.TaskResetEventDto;
import com.tapdata.tm.commons.util.CapabilityEnum;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MinimalEngineClient;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.metadatainstance.entity.MetadataInstancesEntity;
import com.tapdata.tm.monitor.dto.TaskLogDto;
import com.tapdata.tm.task.constant.DagOutputTemplateEnum;
import com.tapdata.tm.task.controller.TaskController;
import com.tapdata.tm.task.entity.TaskDagCheckLog;
import com.tapdata.tm.task.service.FileSchemaRefreshService;
import com.tapdata.tm.task.service.FileSchemaRefreshStore;
import com.tapdata.tm.task.service.TaskDagCheckLogService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.task.utils.CacheUtils;
import com.tapdata.tm.task.vo.JsResultDto;
import com.tapdata.tm.task.vo.RelationTaskRequest;
import com.tapdata.tm.task.vo.TaskDagCheckLogVo;
import io.tapdata.entity.error.CoreException;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.modules.api.net.service.EngineMessageExecutionService;
import io.tapdata.pdk.apis.entity.message.ServiceCaller;
import io.tapdata.pdk.core.utils.CommonUtils;
import io.tapdata.proxy.EngineMessageExecutionServiceImpl;
import io.tapdata.proxy.EngineSessionHandler;
import io.tapdata.proxy.SubscribeMap;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.wsserver.channels.gateway.GatewaySessionManager;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TM-01.5（tapdata/tapdata-baseit#5，PR 改动触发，22 条原子用例：8 L1 真 Mongo + 14 L2 跨组件）：
 * NodeEnum 多语言默认节点名、任务控制台鉴权/关联/日志缓存、JS/Python 试运行与 mock-data、
 * previewData 真 Mongo 预览与 API 联动、文件源异步刷新全生命周期（TAP-13434），以及代理网关 TaskPreviewService / CatchDataService 契约。
 */
@Tag("tm-l2")
@DisplayName("TM-01.5 试运行（JS/Python RPC）、样本预览、文件刷新与画布抓取/控制台（L1/L2 真 Mongo）")
class TaskTestRunPreviewRefreshAndConsoleMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String COLL_MONITORING_LOGS = "monitoringLogs";
    private static final String COLL_TASK_RESET_LOGS = "TaskResetLogs";
    private static final String COLL_TASK_DAG_CHECK_LOG = "TaskDagCheckLog";
    private static final String COLL_FILE_REFRESH_OP = "FileSchemaRefreshOperation";
    private static final String COLL_MODULES = "Modules";

    @Autowired
    private TaskServiceImpl taskService;

    @Autowired
    private TaskController taskController;

    @Autowired
    private TaskDagCheckLogService taskDagCheckLogService;

    @Autowired
    private FileSchemaRefreshService fileSchemaRefreshService;

    @Autowired
    private FileSchemaRefreshStore fileSchemaRefreshStore;

    private MultiTenantAuthFixture.Identity adminId;
    private ObjectId srcConnId;
    private ObjectId tgtConnId;
    private final List<String> registeredSubscribeKeys = new ArrayList<>();
    private Map<String, Object> previousGatewayHandlers;
    private boolean gatewayHandlersCaptured;
    private String previousProxyPortProp;
    private boolean proxyPortCaptured;
    private final List<String> tempCollectionsToDrop = new ArrayList<>();
    private final List<String> taskIdsToCleanExtra = new ArrayList<>();
    private final List<String> refreshOpIdsToClean = new ArrayList<>();
    private final List<ObjectId> moduleIdsToClean = new ArrayList<>();
    private final List<String> mqReceiversToClean = new ArrayList<>();
    private final List<String> cacheKeysToInvalidate = new ArrayList<>();

    @BeforeEach
    void setUpIdentity() {
        seed.forceBuildProfile("DAAS");
        adminId = auth.admin("tm015-" + shortTag());
        srcConnId = seed.seedConnection(seed.uniqueName("tm015-src"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());
        tgtConnId = seed.seedConnection(seed.uniqueName("tm015-tgt"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());
    }

    @AfterEach
    void tearDownResources() {
        if (proxyPortCaptured) {
            if (previousProxyPortProp == null) {
                System.clearProperty("tapdata_proxy_server_port");
            } else {
                CommonUtils.setProperty("tapdata_proxy_server_port", previousProxyPortProp);
            }
            proxyPortCaptured = false;
            previousProxyPortProp = null;
        }
        if (gatewayHandlersCaptured) {
            GatewaySessionManager gsm = resolveGatewaySessionManager();
            if (gsm != null) {
                gsm.getUserIdGatewaySessionHandlerMap().clear();
                if (previousGatewayHandlers != null) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> target = (Map<String, Object>) (Map<?, ?>) gsm.getUserIdGatewaySessionHandlerMap();
                    target.putAll(previousGatewayHandlers);
                }
            }
            gatewayHandlersCaptured = false;
            previousGatewayHandlers = null;
        }
        if (!registeredSubscribeKeys.isEmpty()) {
            SubscribeMap subscribeMap = resolveEngineSubscribeMap();
            if (subscribeMap != null) {
                for (String key : registeredSubscribeKeys) {
                    subscribeMap.getSubscribeIdSessionMap().remove(key);
                }
            }
            registeredSubscribeKeys.clear();
        }
        for (String col : tempCollectionsToDrop) {
            mongoTemplate.dropCollection(col);
        }
        tempCollectionsToDrop.clear();
        for (String tid : taskIdsToCleanExtra) {
            mongoTemplate.getCollection(COLL_MONITORING_LOGS).deleteMany(new Document("taskId", tid));
            mongoTemplate.getCollection(COLL_TASK_RESET_LOGS).deleteMany(new Document("taskId", tid));
            mongoTemplate.getCollection(COLL_TASK_DAG_CHECK_LOG).deleteMany(new Document("taskId", tid));
            mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).deleteMany(new Document("taskId", tid));
            CacheUtils.invalidate("dagCheck-" + tid);
        }
        taskIdsToCleanExtra.clear();
        for (String opId : refreshOpIdsToClean) {
            mongoTemplate.getCollection(COLL_FILE_REFRESH_OP).deleteOne(new Document("_id", opId));
        }
        refreshOpIdsToClean.clear();
        for (ObjectId mid : moduleIdsToClean) {
            mongoTemplate.getCollection(COLL_MODULES).deleteOne(new Document("_id", mid));
        }
        moduleIdsToClean.clear();
        for (String receiver : mqReceiversToClean) {
            mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE).deleteMany(new Document("receiver", receiver));
        }
        mqReceiversToClean.clear();
        for (String cacheKey : cacheKeysToInvalidate) {
            CacheUtils.invalidate(cacheKey);
        }
        cacheKeysToInvalidate.clear();
    }

    // ==================== TM-01-11 ====================

    @Test
    @DisplayName("TM-01-11 NodeEnum 默认节点名多语言本地化（en_US/zh_CN/zh_TW）与自定义名保护")
    void tm01_11_shouldLocalizeDefaultNodeNamesAcrossLocalesWhilePreservingCustomNames() throws Exception {
        String srcId = "n-db-" + shortTag();
        String defaultJsId = "n-js-def-" + shortTag();
        String customJsId = "n-js-cust-" + shortTag();
        String tgtId = "n-tgt-" + shortTag();

        ObjectId taskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("tm0111-i18n"))
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("transformed", true)
                .append("dag", new Document("nodes", List.of(
                        new Document("id", srcId).append("type", "database").append("name", NodeEnum.database.getNodeName())
                                .append("connectionId", srcConnId.toHexString()).append("tableNames", List.of("orders")),
                        new Document("id", defaultJsId).append("type", "migrate_js_processor").append("name", NodeEnum.migrate_js_processor.getNodeName())
                                .append("script", "function process(r){ return r; }"),
                        new Document("id", customJsId).append("type", "migrate_js_processor").append("name", "自定义加工节点")
                                .append("script", "function process(r){ return r; }"),
                        new Document("id", tgtId).append("type", "database").append("name", "TargetCustom")
                                .append("connectionId", tgtConnId.toHexString())
                                .append("syncObjects", List.of(new Document("type", "table").append("objectNames", List.of("orders"))))))
                        .append("edges", List.of(
                                new Document("source", srcId).append("target", defaultJsId),
                                new Document("source", defaultJsId).append("target", customJsId),
                                new Document("source", customJsId).append("target", tgtId))))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
        taskIdsToCleanExtra.add(taskId.toHexString());

        // 1. Cookie lang=en_US → 默认中文节点名转为英文，自定义中文名严格保留
        JsonNode enNodes = getTaskConsoleWithLang(taskId.toHexString(), "checkDag", "en_US").path("data").path("nodes");
        assertAll("en_US 本地化默认节点名并保护自定义名",
                () -> assertEquals("Data source node", enNodes.path(srcId).asText()),
                () -> assertEquals("Enhanced JS node", enNodes.path(defaultJsId).asText()),
                () -> assertEquals("自定义加工节点", enNodes.path(customJsId).asText()),
                () -> assertEquals("TargetCustom", enNodes.path(tgtId).asText())
        );

        // 2. Cookie lang=zh_CN → 保持中文，严禁回退英文
        JsonNode zhCnNodes = getTaskConsoleWithLang(taskId.toHexString(), "checkDag", "zh_CN").path("data").path("nodes");
        assertAll("zh_CN 严禁回退英文",
                () -> assertEquals("数据源节点", zhCnNodes.path(srcId).asText()),
                () -> assertEquals("增强JS节点", zhCnNodes.path(defaultJsId).asText()),
                () -> assertEquals("自定义加工节点", zhCnNodes.path(customJsId).asText())
        );

        // 3. Cookie lang=zh_TW → 保持中文，严禁回退英文
        JsonNode zhTwNodes = getTaskConsoleWithLang(taskId.toHexString(), "checkDag", "zh_TW").path("data").path("nodes");
        assertAll("zh_TW 严禁回退英文",
                () -> assertEquals("数据源节点", zhTwNodes.path(srcId).asText()),
                () -> assertEquals("增强JS节点", zhTwNodes.path(defaultJsId).asText()),
                () -> assertEquals("自定义加工节点", zhTwNodes.path(customJsId).asText())
        );
    }

    // ==================== TM-01-24 ====================

    @Test
    @DisplayName("TM-01-24 数据预览：单 MySQL 源节点代理路由预览 & 授权 Mongo 单文档集合预览防空返")
    void tm01_24_shouldRouteSingleMysqlPreviewAndReturnSingleMongoPreviewDoc() throws Exception {
        // 1. 单 MySQL 源节点任务经真实 POST /api/proxy/call 路由至 TaskPreviewService#preview
        String singleSrcNodeId = "mysql-single-" + shortTag();
        ObjectId singleMysqlTaskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("tm0124-single-mysql"))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("dag", new Document("nodes", List.of(
                        new Document("id", singleSrcNodeId).append("type", "table").append("name", "users")
                                .append("connectionId", srcConnId.toHexString()).append("databaseType", "Mysql").append("tableName", "users")))
                        .append("edges", List.of()))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        List<ServiceCaller> captured = new CopyOnWriteArrayList<>();
        registerGatewayEngineHandler((caller, cb) -> {
            captured.add(caller);
            cb.accept(Map.of(
                    "code", 0,
                    "nodeResult", Map.of(singleSrcNodeId, Map.of("data", List.of(Map.of("id", 1, "name", "alice"))))), null);
        });

        String singleTaskJson = JsonUtil.toJsonUseJackson(taskService.findById(singleMysqlTaskId, adminId.user()));
        Map<String, Object> proxyBody = new LinkedHashMap<>();
        proxyBody.put("className", "TaskPreviewService");
        proxyBody.put("method", "preview");
        proxyBody.put("args", List.of(singleTaskJson, List.of(singleSrcNodeId), 5));
        HttpResponse<String> proxyResp = httpPostJson("/api/proxy/call", MAPPER.writeValueAsString(proxyBody), adminId.bearerHeaders());
        assertEquals(200, proxyResp.statusCode(), proxyResp.body());
        JsonNode proxyJson = MAPPER.readTree(proxyResp.body());
        assertEquals("ok", proxyJson.path("code").asText(), proxyResp.body());
        assertEquals("alice", proxyJson.path("data").path("nodeResult").path(singleSrcNodeId).path("data").get(0).path("name").asText());
        assertEquals(1, captured.size());
        assertEquals("TaskPreviewService", captured.get(0).getClassName());
        assertEquals("preview", captured.get(0).getMethod());

        // 2. 授权 Mongo 集合仅含 1 条哨兵记录，经真实 POST /api/previewData 预览，skip=0 必须完整返回首条记录
        String colName = "it_preview_single_" + shortTag();
        tempCollectionsToDrop.add(colName);
        mongoTemplate.getCollection(colName).insertOne(new Document("_id", new ObjectId()).append("sentinel", "MONGO-SINGLE-ROW"));
        ObjectId metaId = seedMongoCollectionMetadata(colName);

        HttpResponse<String> previewResp = httpPostJson("/api/previewData",
                MAPPER.writeValueAsString(Map.of("id", metaId.toHexString(), "skip", 0, "limit", 10)),
                adminId.bearerHeaders());
        assertEquals(200, previewResp.statusCode(), previewResp.body());
        JsonNode previewJson = MAPPER.readTree(previewResp.body());
        assertEquals("ok", previewJson.path("code").asText(), "前置哨兵：接口应成功返回 ok: " + previewResp.body());
        assertEquals(1L, previewJson.path("data").path("total").asLong(), "前置哨兵：Mongo 集合 total 必须为 1");

        JsonNode items = previewJson.path("data").path("items");
        assertAll("单文档 Mongo 集合预览防空返",
                () -> assertEquals(1, items.size(), "skip=0 必须返回全部 1 条哨兵记录，实际 items=" + items),
                () -> assertEquals("MONGO-SINGLE-ROW", items.get(0).path("sentinel").asText()));
    }

    // ==================== TM-01-25 ====================

    @Test
    @DisplayName("TM-01-25 JS 节点样本数据条件查询（自定义 JSON filter + 显式 $find filter/sort/limit）")
    void tm01_25_shouldQueryMongoJsSampleDataWithCustomFilterAndExplicitDollarFind() throws Exception {
        String agentId = "agent-js-sample-" + shortTag();
        seed.seedOnlineWorker(agentId, adminId.user());

        ObjectId mongoSrcConn = seedConnectionWithCapabilities("mongo-js-src", "MongoDB",
                List.of("run_raw_command_function", CapabilityEnum.QUERY_BY_ADVANCE_FILTER_FUNCTION.getId()));
        String jsNodeId = "js-sample-" + shortTag();
        ObjectId taskId = seedSyncJsTask(seed.uniqueName("tm0125-sample"), mongoSrcConn, "orders_col", jsNodeId, agentId);

        List<ServiceCaller> callers = new CopyOnWriteArrayList<>();
        registerEngineRpcHandler(agentId, (caller, cb) -> {
            callers.add(caller);
            String sqlArg = String.valueOf(caller.getArgs()[2]);
            if (sqlArg.contains("\"$find\"")) {
                cb.accept(List.of(
                        Map.of("orderId", "O-300", "amount", 300),
                        Map.of("orderId", "O-200", "amount", 200)), null);
            } else {
                cb.accept(List.of(Map.of("orderId", "O-100", "status", "ACTIVE")), null);
            }
        });

        // 1. 自定义 JSON filter
        String customFilter = "{\"status\":\"ACTIVE\"}";
        JsonNode resp1 = postMockData(taskId.toHexString(), jsNodeId, "orders_col", 5, customFilter);
        assertEquals("ok", resp1.path("code").asText(), resp1.toString());
        assertEquals("O-100", resp1.path("data").path("sampleData").get(0).path("after").path("orderId").asText());

        // 2. 显式 $find filter/sort/limit 包装
        String dollarFind = "{\"$find\":{\"filter\":{\"amount\":{\"$gt\":100}},\"sort\":{\"amount\":-1},\"limit\":2}}";
        JsonNode resp2 = postMockData(taskId.toHexString(), jsNodeId, "orders_col", 2, dollarFind);
        assertEquals("ok", resp2.path("code").asText(), resp2.toString());
        JsonNode samples2 = resp2.path("data").path("sampleData");
        assertEquals(2, samples2.size());
        assertEquals("O-300", samples2.get(0).path("after").path("orderId").asText());
        assertEquals("O-200", samples2.get(1).path("after").path("orderId").asText());

        assertEquals(2, callers.size());
        assertAll("精准路由 QueryDataBaseDataService#queryV2 并原样透传过滤条件",
                () -> assertEquals("QueryDataBaseDataService", callers.get(0).getClassName()),
                () -> assertEquals("queryV2", callers.get(0).getMethod()),
                () -> assertEquals(customFilter, callers.get(0).getArgs()[2]),
                () -> assertEquals(100, callers.get(0).getArgs()[4]),
                () -> assertEquals(dollarFind, callers.get(1).getArgs()[2])
        );
    }

    // ==================== TM-01-26 ====================

    @Test
    @DisplayName("TM-01-26 JS 节点 test-run-rpc（testRunInputEventJson + DateUtil/DateTime）与控制台节点日志可见")
    void tm01_26_shouldExecuteJsTestRunRpcWithMockInputEventDateUtilAndExposeConsoleLogs() throws Exception {
        pointProxyPortToLocalTm();
        String jsNodeId = "js-rpc-" + shortTag();
        String testTaskId = new ObjectId().toHexString();
        String transformTaskId = new ObjectId().toHexString();
        ObjectId taskId = seedMigrateJsTask(seed.uniqueName("tm0126-jsrpc"), jsNodeId, testTaskId, transformTaskId, false);
        taskIdsToCleanExtra.add(taskId.toHexString());
        taskIdsToCleanExtra.add(testTaskId);
        taskIdsToCleanExtra.add(transformTaskId);

        List<ServiceCaller> capturedCallers = new CopyOnWriteArrayList<>();
        registerGatewayEngineHandler((caller, cb) -> {
            capturedCallers.add(caller);
            JSONArray logs = new JSONArray();
            logs.add(new JSONObject(Map.of("level", "INFO", "nodeId", jsNodeId, "message", "DateUtil formatted 2026-12-25")));
            logs.add(new JSONObject(Map.of("level", "INFO", "nodeId", "other-src-node", "message", "other node info should be filtered")));
            logs.add(new JSONObject(Map.of("level", "WARN", "nodeId", "other-src-node", "message", "upstream warning kept")));
            Map<String, Object> rpcPayload = new LinkedHashMap<>();
            rpcPayload.put("code", "ok");
            rpcPayload.put("message", "ok");
            rpcPayload.put("after", List.of(Map.of("ts", "2026-12-25 10:00:00", "via", "DateTime")));
            rpcPayload.put("logs", logs);
            cb.accept(rpcPayload, null);
        });

        String mockInputJson = "{\"op\":\"i\",\"after\":{\"rawDate\":\"2026-12-25T10:00:00Z\"}}";
        String script = "function process(record){ record.ts = DateUtil.format(new DateTime(), 'yyyy-MM-dd HH:mm:ss'); return record; }";
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("taskId", taskId.toHexString());
        body.put("jsNodeId", jsNodeId);
        body.put("tableName", "orders");
        body.put("rows", 3);
        body.put("version", 1L);
        body.put("script", script);
        body.put("testRunInputEventJson", mockInputJson);
        body.put("logOutputCount", 25);

        HttpResponse<String> resp = httpPostJson("/api/Task/migrate-js/test-run-rpc", MAPPER.writeValueAsString(body), adminId.bearerHeaders());
        assertEquals(200, resp.statusCode(), resp.body());
        JsonNode json = MAPPER.readTree(resp.body());
        assertEquals("ok", json.path("code").asText(), resp.body());
        assertEquals("DateTime", json.path("data").path("after").get(0).path("via").asText());

        // 验证试运行日志过滤结果可见（保留 jsNodeId 的 INFO 与任意节点 WARN，剔除其他节点 INFO）
        JsonNode returnedLogs = json.path("data").path("logs");
        assertEquals(2, returnedLogs.size(), "过滤后试运行日志应保留 2 条: " + returnedLogs);

        // 验证发往引擎的 ServiceCaller：裁剪上游挂 VirtualTargetNode + 携带 testRunInputEventJson 与脚本
        assertEquals(1, capturedCallers.size());
        ServiceCaller caller = capturedCallers.get(0);
        assertEquals("JSProcessNodeTestRunService", caller.getClassName());
        assertEquals("testRun", caller.getMethod());
        @SuppressWarnings("unchecked")
        Map<String, Object> taskCopyMap = (Map<String, Object>) caller.getArgs()[0];
        assertEquals(TaskDto.SYNC_TYPE_TEST_RUN, taskCopyMap.get("syncType"));
        assertEquals(mockInputJson, taskCopyMap.get("testRunInputEventJson"));
        assertEquals(25, ((Number) caller.getArgs()[2]).intValue());
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> dagNodes = (List<Map<String, Object>>) ((Map<String, Object>) taskCopyMap.get("dag")).get("nodes");
        assertTrue(dagNodes.stream().anyMatch(n -> "virtualTarget".equals(n.get("type"))),
                "试运行 DAG 尾部必须挂载 VirtualTargetNode: " + dagNodes);
        assertTrue(dagNodes.stream().anyMatch(n -> jsNodeId.equals(n.get("id")) && script.equals(n.get("script"))),
                "试运行目标 JS 节点必须应用新提交的 DateUtil/DateTime 脚本");

        // 同步验证正式/模型推演 JS 节点日志通过 GET /api/task-console 可见
        mongoTemplate.getCollection(COLL_MONITORING_LOGS).insertOne(new Document("_id", new ObjectId())
                .append("taskId", transformTaskId)
                .append("level", "INFO")
                .append("timestamp", System.currentTimeMillis())
                .append("date", new Date())
                .append("message", "JS_NODE_CONSOLE_SENTINEL_OK"));
        JsonNode consoleJson = getTaskConsoleWithLang(taskId.toHexString(), "checkDag", "en_US");
        assertEquals("ok", consoleJson.path("code").asText());
        assertTrue(consoleJson.path("data").path("list").toString().contains("JS_NODE_CONSOLE_SENTINEL_OK"),
                "monitoringLogs 中 JS 节点日志必须经 /api/task-console 可见: " + consoleJson);
    }

    // ==================== TM-01.5-01 ====================

    @Test
    @DisplayName("TM-01.5-01 GET /api/task-console 鉴权、分类路由与合并模式 nodes 完整合并")
    void tm01_5_01_shouldGuardTaskConsoleAuthRouteByTypeAndMergeNodes() throws Exception {
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("tm01501-console"), TaskDto.STATUS_EDIT, srcConnId, tgtConnId, List.of("orders"), adminId.user());
        taskIdsToCleanExtra.add(taskId.toHexString());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)), Update.update("transformed", false), TmTestData.COLL_TASK);

        // 1. 跨租户普通用户无任务视图权限 → 精确返回 HTTP 401 + NotAuthorized
        MultiTenantAuthFixture.Identity outsider = auth.regularUser("other-tenant-" + shortTag());
        HttpResponse<String> deniedResp = httpGet("/api/task-console?taskId=" + taskId.toHexString() + "&type=checkDag", outsider.bearerHeaders());
        assertEquals(401, deniedResp.statusCode(), deniedResp.body());
        assertEquals("NotAuthorized", MAPPER.readTree(deniedResp.body()).path("code").asText(),
                "跨租户无权限访问 /api/task-console 必须返回 NotAuthorized: " + deniedResp.body());

        // 2. 播种 1 条真实 TaskResetLogs 文档（含 nodeName="reset-sentinel-node"）
        TaskResetEventDto resetEvent = new TaskResetEventDto();
        resetEvent.setId(new ObjectId());
        resetEvent.setTaskId(taskId.toHexString());
        resetEvent.setNodeId("reset-node-1");
        resetEvent.setNodeName("reset-sentinel-node");
        resetEvent.setStatus(TaskResetEventDto.ResetStatusEnum.TASK_START);
        resetEvent.setLevel(com.tapdata.tm.commons.task.constant.Level.INFO);
        resetEvent.setTime(new Date());
        resetEvent.setDescribe("reset started");
        mongoTemplate.insert(resetEvent, COLL_TASK_RESET_LOGS);

        // 3. 分类路由正例哨兵：type=checkDag 与 type=reset 分别准确返回各自 nodes 与 list
        JsonNode checkDagJson = getTaskConsoleWithLang(taskId.toHexString(), "checkDag", "en_US");
        assertEquals("ok", checkDagJson.path("code").asText());
        assertTrue(checkDagJson.path("data").path("nodes").size() >= 2, "前置哨兵：checkDag 必须返回 DAG 节点映射");

        JsonNode resetOnlyJson = getTaskConsoleWithLang(taskId.toHexString(), "reset", "en_US");
        assertEquals("ok", resetOnlyJson.path("code").asText());
        assertEquals(1, resetOnlyJson.path("data").path("list").size(), "前置哨兵：reset 路由必须返回重置日志");
        assertEquals("reset-sentinel-node", resetOnlyJson.path("data").path("nodes").path(taskId.toHexString()).asText(),
                "前置哨兵：reset 路由必须包含重置节点映射");

        // 4. 合并模式（不传 type）：同时合并 DAG 与 reset 的 nodes 与 list
        JsonNode mergedJson = getTaskConsoleWithLang(taskId.toHexString(), null, "en_US");
        assertEquals("ok", mergedJson.path("code").asText(), "前置哨兵：合并模式正常返回 ok");
        assertTrue(mergedJson.path("data").path("list").size() >= 1, "前置哨兵：合并模式 list 必须包含合并后的日志");
        JsonNode mergedNodes = mergedJson.path("data").path("nodes");

        assertAll("合并模式 nodes 完整合并校验",
                () -> assertTrue(mergedNodes.size() >= 3, "合并后节点数应同时覆盖 DAG 与 reset 节点: " + mergedNodes),
                () -> assertEquals("reset-sentinel-node", mergedNodes.path(taskId.toHexString()).asText(),
                        "合并模式 data.nodes 必须包含 taskResetLogVo 的节点条目: " + mergedNodes));
    }

    // ==================== TM-01.5-02 ====================

    @Test
    @DisplayName("TM-01.5-02 POST /api/task-console/relations 多类型关联查询、状态/关键词过滤与权限守卫")
    void tm01_5_02_shouldQueryTaskConsoleRelationsAcrossAllTypesWithAuthAndFilters() throws Exception {
        // 1. 权限守卫：非 Root 既无 taskId 也无 tableNameMap → NotAuthorized
        MultiTenantAuthFixture.Identity normalUser = auth.regularUser(adminId.tenantId());
        HttpResponse<String> unauthResp = httpPostJson("/api/task-console/relations", "{}", normalUser.bearerHeaders());
        assertEquals("NotAuthorized", MAPPER.readTree(unauthResp.body()).path("code").asText(), unauthResp.body());

        // 2. 播种 5 类关联任务：共享缓存任务、主业务任务、活跃挖掘任务、已删/delete_failed 挖掘任务、心跳任务
        String cacheTaskName = seed.uniqueName("rel-cache");
        ObjectId shareCacheId = seed.seedTask(new Document()
                .append("name", cacheTaskName)
                .append("syncType", TaskDto.SYNC_TYPE_MEM_CACHE)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("shareCache", true)
                .append("status", TaskDto.STATUS_RUNNING)
                .append("startTime", new Date())
                .append("dag", new Document("nodes", List.of()).append("edges", List.of()))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        String mainTaskName = seed.uniqueName("rel-main");
        ObjectId mainTaskId = seed.seedSyncTask(mainTaskName, TaskDto.STATUS_RUNNING, srcConnId, "orders", tgtConnId, "orders_tgt", adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(mainTaskId)),
                new Update().set("shareCdcEnable", true)
                        .set("shareCache", false)
                        .set("startTime", new Date())
                        .set("attrs.usedShareCache." + cacheTaskName, List.of("node-lookup")),
                TmTestData.COLL_TASK);

        String activeCollectorName = seed.uniqueName("rel-collector-ok");
        ObjectId activeCollectorId = seedLogCollectorTask(activeCollectorName, TaskDto.STATUS_RUNNING, false, srcConnId.toHexString());
        seedLogCollectorTask(seed.uniqueName("rel-collector-del"), TaskDto.STATUS_RUNNING, true, srcConnId.toHexString());
        seedLogCollectorTask(seed.uniqueName("rel-collector-delfail"), TaskDto.STATUS_DELETE_FAILED, false, srcConnId.toHexString());

        ObjectId hbTaskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("rel-hb"))
                .append("syncType", TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_RUNNING)
                .append("startTime", new Date())
                .append("heartbeatTasks", List.of(mainTaskId.toHexString()))
                .append("dag", new Document("nodes", List.of()).append("edges", List.of()))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        // 2a. logCollector 分支：只命中活跃挖掘任务，排除已删与 delete_failed
        JsonNode lcResp = postRelations(Map.of("taskId", mainTaskId.toHexString(), "type", RelationTaskRequest.type_logCollector));
        List<String> lcIds = extractIds(lcResp.path("data"));
        assertTrue(lcIds.contains(activeCollectorId.toHexString()), "应命中活跃挖掘任务: " + lcResp);
        assertEquals(1, lcIds.size(), "已删与 delete_failed 挖掘任务必须被排除: " + lcResp);

        // 2b. shareCache 分支：无 keyword 与叠加 keyword + status 过滤均正常命中
        JsonNode scNoKwResp = postRelations(Map.of(
                "taskId", mainTaskId.toHexString(),
                "type", RelationTaskRequest.type_shareCache,
                "status", TaskDto.STATUS_RUNNING));
        assertEquals("ok", scNoKwResp.path("code").asText(), "前置哨兵：无 keyword 查 shareCache 关联必须成功: " + scNoKwResp);
        assertEquals(List.of(shareCacheId.toHexString()), extractIds(scNoKwResp.path("data")), scNoKwResp.toString());

        // 2b-2. 同时带 keyword 过滤 logCollector 正例哨兵
        JsonNode lcKwResp = postRelations(Map.of(
                "taskId", mainTaskId.toHexString(),
                "type", RelationTaskRequest.type_logCollector,
                "status", TaskDto.STATUS_RUNNING,
                "keyword", activeCollectorName));
        assertEquals(List.of(activeCollectorId.toHexString()), extractIds(lcKwResp.path("data")),
                "前置哨兵：logCollector 分支带 status+keyword 正常命中: " + lcKwResp);

        // 2b-3. shareCache 分支叠加 status + keyword 通过 andOperator 安全合并，不触发 Criteria 重复键异常
        JsonNode scKwResp = postRelations(Map.of(
                "taskId", mainTaskId.toHexString(),
                "type", RelationTaskRequest.type_shareCache,
                "status", TaskDto.STATUS_RUNNING,
                "keyword", cacheTaskName));
        JsonNode scKwMissResp = postRelations(Map.of(
                "taskId", mainTaskId.toHexString(),
                "type", RelationTaskRequest.type_shareCache,
                "status", TaskDto.STATUS_RUNNING,
                "keyword", "NO_MATCH_SENTINEL_" + shortTag()));
        assertAll("shareCache 关联查询带 keyword 必须正常返回并按关键词过滤",
                () -> assertEquals("ok", scKwResp.path("code").asText(), "匹配关键词不应触发 Criteria 重复 name 键异常: " + scKwResp),
                () -> assertEquals(List.of(shareCacheId.toHexString()), extractIds(scKwResp.path("data"))),
                () -> assertEquals("ok", scKwMissResp.path("code").asText(), "不匹配关键词不应触发 Criteria 重复 name 键异常: " + scKwMissResp),
                () -> assertTrue(extractIds(scKwMissResp.path("data")).isEmpty(), "不匹配关键词必须返回空列表: " + scKwMissResp));

        // 2c. connHeartbeat 分支（正向业务任务查心跳 + 反向心跳查业务任务）
        JsonNode hbForward = postRelations(Map.of("taskId", mainTaskId.toHexString(), "type", RelationTaskRequest.type_ConnHeartbeat));
        List<String> hbForwardOnlyIds = new ArrayList<>();
        hbForward.path("data").forEach(item -> {
            if (TaskDto.SYNC_TYPE_CONN_HEARTBEAT.equals(item.path("type").asText())) {
                hbForwardOnlyIds.add(item.path("id").asText());
            }
        });
        assertEquals(List.of(hbTaskId.toHexString()), hbForwardOnlyIds, hbForward.toString());

        JsonNode hbReverse = postRelations(Map.of("taskId", hbTaskId.toHexString(), "type", RelationTaskRequest.type_ConnHeartbeat));
        assertEquals(List.of(mainTaskId.toHexString()), extractIds(hbReverse.path("data")), hbReverse.toString());

        // 2d. task_by_collector 分支（按挖掘任务查下游 shareCdcEnable=true 任务，叠加 status 过滤不触发重复 status 键异常）
        JsonNode byCollector = postRelations(Map.of(
                "taskId", activeCollectorId.toHexString(),
                "type", RelationTaskRequest.type_task_by_collector,
                "status", TaskDto.STATUS_RUNNING));
        assertEquals("ok", byCollector.path("code").asText(), byCollector.toString());
        assertTrue(extractIds(byCollector.path("data")).contains(mainTaskId.toHexString()), byCollector.toString());

        // 2e. task_by_collector_table 分支（按 connectionId -> tableNames 匹配业务任务）
        JsonNode byTable = postRelations(Map.of(
                "taskId", activeCollectorId.toHexString(),
                "type", RelationTaskRequest.type_task_by_collector_table,
                "tableNameMap", Map.of(srcConnId.toHexString(), List.of("orders"))));
        assertTrue(extractIds(byTable.path("data")).contains(mainTaskId.toHexString()), byTable.toString());
    }

    // ==================== TM-01.5-03 ====================

    @Test
    @DisplayName("TM-01.5-03 TaskDagCheckLogServiceImpl 日志筛选、告警计数与推演完成清缓存")
    void tm01_5_03_shouldFilterDagCheckLogsCountGradesAndInvalidateCacheWhenTransformed() {
        String srcNodeId = "chk-src-" + shortTag();
        String tgtNodeId = "chk-tgt-" + shortTag();
        ObjectId taskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("tm01503-checklog"))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("transformed", false)
                .append("dag", new Document("nodes", List.of(
                        new Document("id", srcNodeId).append("type", "table").append("name", "orders")
                                .append("connectionId", srcConnId.toHexString()).append("tableName", "orders"),
                        new Document("id", tgtNodeId).append("type", "table").append("name", "orders_tgt")
                                .append("connectionId", tgtConnId.toHexString()).append("tableName", "orders_tgt")))
                        .append("edges", List.of(new Document("source", srcNodeId).append("target", tgtNodeId))))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        String tid = taskId.toHexString();
        taskIdsToCleanExtra.add(tid);
        String cacheKey = "dagCheck-" + tid;
        cacheKeysToInvalidate.add(cacheKey);

        // 1. 预置缓存日志（3 条不同 nodeId / grade / keyword），验证多条件精准过滤与 errorNum/warnNum 累计
        List<TaskDagCheckLog> seededLogs = new ArrayList<>();
        seededLogs.add(buildCheckLog(tid, srcNodeId, Level.INFO, "alpha-info-msg"));
        seededLogs.add(buildCheckLog(tid, srcNodeId, Level.WARN, "alpha-warn-msg"));
        seededLogs.add(buildCheckLog(tid, tgtNodeId, Level.ERROR, "alpha-error-msg"));
        CacheUtils.put(cacheKey, seededLogs);

        TaskLogDto filterDto = new TaskLogDto();
        filterDto.setTaskId(tid);
        filterDto.setGrade("WARN, ERROR");
        filterDto.setKeyword("alpha-");
        TaskDagCheckLogVo filtered = taskDagCheckLogService.getLogs(filterDto, adminId.user(), Locale.US);
        assertAll("多值 grade + keyword 过滤与告警计数",
                () -> assertEquals(2, filtered.getList().size()),
                () -> assertEquals(1, filtered.getWarnNum()),
                () -> assertEquals(1, filtered.getErrorNum()),
                () -> assertFalse(filtered.isOver())
        );

        filterDto.setNodeId(srcNodeId);
        TaskDagCheckLogVo nodeFiltered = taskDagCheckLogService.getLogs(filterDto, adminId.user(), Locale.US);
        assertEquals(1, nodeFiltered.getList().size());
        assertEquals(1, nodeFiltered.getWarnNum());
        assertEquals(0, nodeFiltered.getErrorNum());

        // 2. transformed=true 但下游节点缺少模型 → 输出 MODEL_PROCESS_FAIL(ERROR) 且 CacheUtils.invalidate
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)), Update.update("transformed", true), TmTestData.COLL_TASK);
        CacheUtils.put(cacheKey, new ArrayList<>(List.of(buildCheckLog(tid, srcNodeId, Level.INFO, "cached-before-fail"))));
        TaskLogDto allDto = new TaskLogDto();
        allDto.setTaskId(tid);
        TaskDagCheckLogVo failVo = taskDagCheckLogService.getLogs(allDto, adminId.user(), Locale.US);
        assertTrue(failVo.isOver());
        assertEquals(1, failVo.getErrorNum(), "下游缺模型应产出 MODEL_PROCESS_FAIL ERROR");
        assertTrue(failVo.getList().stream().anyMatch(v -> v.getLog().contains("Task configuration model simulation failed")));
        assertFalse(CacheUtils.isExist(cacheKey), "transformed=true 完成后必须调用 CacheUtils.invalidate 清理缓存");

        // 3. 补齐下游节点模型元数据后再次查询 → 输出 MODEL_PROCESS_INFO(INFO) 且再次清理缓存
        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, new Document()
                .append("original_name", "orders_tgt")
                .append("name", "orders_tgt")
                .append("meta_type", "table")
                .append("taskId", tid)
                .append("nodeId", tgtNodeId)
                .append("qualified_name", "T_" + tgtConnId.toHexString() + "_orders_tgt_" + tid)
                .append("source", new Document("_id", tgtConnId.toHexString()))
                .append("fields", List.of(new Document("field_name", "id").append("primaryKey", true)))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        CacheUtils.put(cacheKey, new ArrayList<>(List.of(buildCheckLog(tid, srcNodeId, Level.INFO, "cached-before-pass"))));
        TaskDagCheckLogVo passVo = taskDagCheckLogService.getLogs(allDto, adminId.user(), Locale.US);
        assertTrue(passVo.isOver());
        assertEquals(0, passVo.getErrorNum());
        assertTrue(passVo.getList().stream().anyMatch(v -> v.getLog().contains("Deduction progress 1/1, check normal")),
                "下游模型齐全应输出 MODEL_PROCESS_INFO: " + passVo.getList());
        assertFalse(CacheUtils.isExist(cacheKey), "推演正常完成后必须清除缓存");
    }

    // ==================== TM-01.5-04 ====================

    @Test
    @DisplayName("TM-01.5-04 buildFilteredLogs 试运行日志过滤规则与脏条目/空入参兜底")
    void tm01_5_04_shouldFilterTestRunLogsByWarnErrorAndTargetJsNodeId() {
        TestRunDto dto = new TestRunDto();
        dto.setJsNodeId("target-js-1");

        JSONArray rawLogs = new JSONArray();
        rawLogs.add(new JSONObject(Map.of("level", "INFO", "nodeId", "target-js-1", "msg", "keep-target-info")));
        rawLogs.add(new JSONObject(Map.of("level", "INFO", "nodeId", "other-node", "msg", "drop-other-info")));
        rawLogs.add(new JSONObject(Map.of("level", "WARN", "nodeId", "other-node", "msg", "keep-other-warn")));
        rawLogs.add(new JSONObject(Map.of("level", "ERROR", "nodeId", "other-node", "msg", "keep-other-error")));
        rawLogs.add(new JSONObject(Map.of("nodeId", "target-js-1", "msg", "drop-missing-level")));
        rawLogs.add(new JSONObject(Map.of("level", "ERROR", "msg", "drop-missing-nodeId")));
        rawLogs.add("not-a-json-object");

        JSONArray filtered = taskController.buildFilteredLogs(dto, Map.of("logs", rawLogs));
        List<String> keptMsgs = filtered.stream().map(o -> ((JSONObject) o).getString("msg")).toList();
        assertEquals(List.of("keep-target-info", "keep-other-warn", "keep-other-error"), keptMsgs);

        assertAll("null result 与非 JSONArray logs 兜底返回空数组",
                () -> assertTrue(taskController.buildFilteredLogs(dto, null).isEmpty()),
                () -> assertTrue(taskController.buildFilteredLogs(dto, Map.of("logs", "plain-string")).isEmpty()),
                () -> assertTrue(taskController.buildFilteredLogs(null, Map.of("logs", rawLogs)).size() == 2)
        );
    }

    // ==================== TM-01.5-05 ====================

    @Test
    @DisplayName("TM-01.5-05 file-schema-refresh 启动参数校验、幂等重放与版本冲突码矩阵")
    void tm01_5_05_shouldValidateFileSchemaRefreshStartIdempotencyAndConflictCodes() throws Exception {
        String excelNodeId = "excel-src-" + shortTag();
        String mysqlNodeId = "mysql-src-" + shortTag();
        String unconfiguredNodeId = "csv-empty-" + shortTag();
        String tgtNodeId = "file-tgt-" + shortTag();
        ObjectId taskId = seedFileSourceTask(seed.uniqueName("tm01505-refresh"), "v-edit-1",
                excelNodeId, mysqlNodeId, unconfiguredNodeId, tgtNodeId);
        taskIdsToCleanExtra.add(taskId.toHexString());

        String agentId = "agent-file-ref-" + shortTag();
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                Update.update("agentId", agentId), TmTestData.COLL_TASK);
        // 挂载不立即回调的桩，保持操作处于 PENDING 便于验证重放
        registerEngineRpcHandler(agentId, (caller, cb) -> {
            // 留待后续异步回调
        });

        // 1. 空 requestId / 超 128 字符 / 空 expectedEditVersion → 400 INVALID_REFRESH_REQUEST
        assertRefreshError(taskId, excelNodeId, "", "v-edit-1", 400, "INVALID_REFRESH_REQUEST");
        assertRefreshError(taskId, excelNodeId, "r".repeat(129), "v-edit-1", 400, "INVALID_REFRESH_REQUEST");
        assertRefreshError(taskId, excelNodeId, "req-blank-ver", "", 400, "INVALID_REFRESH_REQUEST");

        // 2. 版本不符 → 409 TASK_VERSION_CHANGED
        assertRefreshError(taskId, excelNodeId, "req-stale-" + shortTag(), "v-edit-old", 409, "TASK_VERSION_CHANGED");

        // 3. 非 excel/csv 源（Mysql 源或目标节点）→ 400 FILE_SOURCE_NODE_REQUIRED
        assertRefreshError(taskId, mysqlNodeId, "req-mysql-" + shortTag(), "v-edit-1", 400, "FILE_SOURCE_NODE_REQUIRED");
        assertRefreshError(taskId, tgtNodeId, "req-tgt-" + shortTag(), "v-edit-1", 400, "FILE_SOURCE_NODE_REQUIRED");

        // 4. 缺 tableName 或 connectionId → 400 FILE_MODEL_NOT_CONFIGURED
        assertRefreshError(taskId, unconfiguredNodeId, "req-empty-" + shortTag(), "v-edit-1", 400, "FILE_MODEL_NOT_CONFIGURED");

        // 5. 合法启动返 202 → 同 requestId+同版本幂等重放返同一 operationId → 同 requestId+异版本返 409 REFRESH_REQUEST_REUSED
        String reqId = "req-idem-" + shortTag();
        HttpResponse<String> firstResp = postFileRefresh(taskId, excelNodeId, reqId, "v-edit-1");
        assertEquals(202, firstResp.statusCode(), firstResp.body());
        JsonNode firstData = MAPPER.readTree(firstResp.body()).path("data");
        String opId = firstData.path("operationId").asText();
        assertFalse(opId.isBlank());
        refreshOpIdsToClean.add(opId);

        HttpResponse<String> replayResp = postFileRefresh(taskId, excelNodeId, reqId, "v-edit-1");
        assertEquals(202, replayResp.statusCode(), replayResp.body());
        assertEquals(opId, MAPPER.readTree(replayResp.body()).path("data").path("operationId").asText(),
                "同 requestId + 同版本必须幂等重放原 operationId");

        assertRefreshError(taskId, excelNodeId, reqId, "v-edit-2", 409, "REFRESH_REQUEST_REUSED");
    }

    // ==================== TM-01.5-06 ====================

    @Test
    @DisplayName("TM-01.5-06 FileSchemaRefreshStore 查无操作、未就绪与 90s 超时收敛清理任务围栏")
    void tm01_5_06_shouldHandleFileRefreshNotFoundUnavailableAndTimeoutExpiry() throws Exception {
        String excelNodeId = "excel-exp-" + shortTag();
        ObjectId taskId = seedFileSourceTask(seed.uniqueName("tm01506-expire"), "v-exp-1", excelNodeId, null, null, "tgt-exp-" + shortTag());
        ObjectId otherTaskId = seedFileSourceTask(seed.uniqueName("tm01506-other"), "v-exp-1", "other-node", null, null, "tgt-other-" + shortTag());
        taskIdsToCleanExtra.add(taskId.toHexString());
        taskIdsToCleanExtra.add(otherTaskId.toHexString());

        String opId = UUID.randomUUID().toString();
        refreshOpIdsToClean.add(opId);
        FileSchemaRefreshStore.Operation op = new FileSchemaRefreshStore.Operation();
        op.setId(opId);
        op.setTaskId(taskId);
        op.setNodeId(excelNodeId);
        op.setRequestId("req-" + shortTag());
        op.setEditVersion("v-exp-1");
        op.setState("RUNNING");
        op.setDeadline(Date.from(Instant.now().plusSeconds(90)));
        fileSchemaRefreshStore.insert(op);

        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("fileModelRefreshOperation", opId).set("fileModelRefreshDeadline", op.getDeadline()),
                TmTestData.COLL_TASK);

        // 1. 跨 taskId 与跨 nodeId 查 operationId → 404 FILE_REFRESH_NOT_FOUND
        HttpResponse<String> wrongTaskResp = httpGet(
                "/api/Task/" + otherTaskId.toHexString() + "/nodes/" + excelNodeId + "/file-schema-refresh/" + opId,
                adminId.bearerHeaders());
        assertEquals(404, wrongTaskResp.statusCode(), wrongTaskResp.body());
        assertEquals("FILE_REFRESH_NOT_FOUND", MAPPER.readTree(wrongTaskResp.body()).path("code").asText());

        HttpResponse<String> wrongNodeResp = httpGet(
                "/api/Task/" + taskId.toHexString() + "/nodes/wrong-node/file-schema-refresh/" + opId,
                adminId.bearerHeaders());
        assertEquals(404, wrongNodeResp.statusCode(), wrongNodeResp.body());
        assertEquals("FILE_REFRESH_NOT_FOUND", MAPPER.readTree(wrongNodeResp.body()).path("code").asText());

        // 2. 未达 SUCCEEDED 查 /model → 409 REFRESH_MODEL_UNAVAILABLE
        HttpResponse<String> unavailResp = httpGet(
                "/api/Task/" + taskId.toHexString() + "/nodes/" + excelNodeId + "/file-schema-refresh/" + opId + "/model",
                adminId.bearerHeaders());
        assertEquals(409, unavailResp.statusCode(), unavailResp.body());
        assertEquals("REFRESH_MODEL_UNAVAILABLE", MAPPER.readTree(unavailResp.body()).path("code").asText());

        // 3. 回拨 deadline 到过期 → 查 status 自动触发 expire 收敛 FAILED + REFRESH_TIMEOUT 并清理任务围栏
        seed.backdateField(COLL_FILE_REFRESH_OP, opId, "deadline", Duration.ofSeconds(120));
        HttpResponse<String> expiredStatusResp = httpGet(
                "/api/Task/" + taskId.toHexString() + "/nodes/" + excelNodeId + "/file-schema-refresh/" + opId,
                adminId.bearerHeaders());
        assertEquals(200, expiredStatusResp.statusCode(), expiredStatusResp.body());
        JsonNode expiredData = MAPPER.readTree(expiredStatusResp.body()).path("data");
        assertEquals("FAILED", expiredData.path("status").asText());
        assertEquals("REFRESH_TIMEOUT", expiredData.path("errorCode").asText());

        Document taskDocAfter = seed.findTaskDoc(taskId);
        assertNull(taskDocAfter.get("fileModelRefreshOperation"), "超时收敛必须清理任务围栏 fileModelRefreshOperation");
        assertNull(taskDocAfter.get("fileModelRefreshDeadline"), "超时收敛必须清理任务围栏 fileModelRefreshDeadline");

        // 4. 过期后查 /model 仍返 409 REFRESH_MODEL_UNAVAILABLE
        HttpResponse<String> expiredModelResp = httpGet(
                "/api/Task/" + taskId.toHexString() + "/nodes/" + excelNodeId + "/file-schema-refresh/" + opId + "/model",
                adminId.bearerHeaders());
        assertEquals(409, expiredModelResp.statusCode());
        assertEquals("REFRESH_MODEL_UNAVAILABLE", MAPPER.readTree(expiredModelResp.body()).path("code").asText());
    }

    // ==================== TM-01.5-07 ====================

    @Test
    @DisplayName("TM-01.5-07 试运行旧结果缓存 saveResult/getRun 读取即失效与异常栈透传")
    void tm01_5_07_shouldSaveAndConsumeLegacyTestRunResultOnceAndPropagateErrors() throws Exception {
        String testTaskId = new ObjectId().toHexString();
        ObjectId taskId = seedMigrateJsTask(seed.uniqueName("tm01507-cache"), "js-c-" + shortTag(), testTaskId, new ObjectId().toHexString(), false);
        long vOk = 1001L;
        long vErr = 1002L;
        cacheKeysToInvalidate.add(testTaskId + ":" + vOk);
        cacheKeysToInvalidate.add(testTaskId + ":" + vErr);

        // 1. 缓存未命中 → over=false
        JsonNode missJson = getLegacyTestRunResult(taskId.toHexString(), "js-c", vOk);
        assertFalse(missJson.path("data").path("over").asBoolean(true));

        // 2. saveResult(code=ok) → 首次 getRun 返 over=true + 数据，二次读回 over=false
        JsResultDto okDto = new JsResultDto("ok", "ok", testTaskId, null,
                List.of(Map.of("a", 1)), List.of(Map.of("a", 2)), vOk);
        HttpResponse<String> saveOk = httpPostJson("/api/Task/migrate-js/save-result", MAPPER.writeValueAsString(okDto), adminId.bearerHeaders());
        assertEquals(200, saveOk.statusCode());

        JsonNode hitOk = getLegacyTestRunResult(taskId.toHexString(), "js-c", vOk);
        assertEquals("ok", hitOk.path("code").asText());
        assertTrue(hitOk.path("data").path("over").asBoolean(false));
        assertEquals(2, hitOk.path("data").path("after").get(0).path("a").asInt());

        JsonNode afterInvalidate = getLegacyTestRunResult(taskId.toHexString(), "js-c", vOk);
        assertFalse(afterInvalidate.path("data").path("over").asBoolean(true), "读取后必须 invalidate，二次读回 over=false");

        // 3. saveResult(code!=ok) → 透传 SystemError、message 与 stack
        JsResultDto errDto = new JsResultDto("error", "ReferenceError: x is not defined", testTaskId, "at process:1", null, null, vErr);
        httpPostJson("/api/Task/migrate-js/save-result", MAPPER.writeValueAsString(errDto), adminId.bearerHeaders());
        JsonNode hitErr = getLegacyTestRunResult(taskId.toHexString(), "js-c", vErr);
        assertAll("异常试运行结果透传 SystemError/message/stack",
                () -> assertEquals("SystemError", hitErr.path("code").asText()),
                () -> assertEquals("ReferenceError: x is not defined", hitErr.path("message").asText()),
                () -> assertEquals("at process:1", hitErr.path("stack").asText())
        );
    }

    // ==================== TM-01.5-08 ====================

    @Test
    @DisplayName("TM-01.5-08 migrate-js/test-run 上游 UnknownNode 阻断零副作用与合法 WS 投递")
    void tm01_5_08_shouldRejectUnknownNodeWithoutClearingLogsAndDispatchWsTestRun() throws Exception {
        // 1. 上游含 UnknownNode → 抛 Task.TestRunUnknownNodeType 且禁止清空上一轮 monitoringLogs
        String unkJsNodeId = "js-after-unk-" + shortTag();
        String unkTestTaskId = new ObjectId().toHexString();
        ObjectId unkTaskId = seedMigrateJsTask(seed.uniqueName("tm01508-unk"), unkJsNodeId, unkTestTaskId, new ObjectId().toHexString(), true);
        taskIdsToCleanExtra.add(unkTestTaskId);

        ObjectId sentinelLogId = new ObjectId();
        mongoTemplate.getCollection(COLL_MONITORING_LOGS).insertOne(new Document("_id", sentinelLogId)
                .append("taskId", unkTestTaskId)
                .append("level", "INFO")
                .append("timestamp", System.currentTimeMillis())
                .append("date", new Date())
                .append("message", "MUST_SURVIVE_UNKNOWN_NODE_REJECTION"));

        Map<String, Object> unkReq = Map.of(
                "taskId", unkTaskId.toHexString(),
                "jsNodeId", unkJsNodeId,
                "tableName", "orders",
                "rows", 5,
                "version", 1L,
                "script", "function process(r){ return r; }");
        HttpResponse<String> unkResp = httpPostJson("/api/Task/migrate-js/test-run", MAPPER.writeValueAsString(unkReq), adminId.bearerHeaders());
        assertEquals("Task.TestRunUnknownNodeType", MAPPER.readTree(unkResp.body()).path("code").asText(), unkResp.body());
        assertNotNull(mongoTemplate.getCollection(COLL_MONITORING_LOGS).find(new Document("_id", sentinelLogId)).first(),
                "上游含 UnknownNode 被拒时严禁清空上一轮 testTaskId 日志");

        // 2. 合法迁移 JS 任务：无可用 Agent → 抛 no agent
        String okJsNodeId = "js-ws-" + shortTag();
        String okTestTaskId = new ObjectId().toHexString();
        String origTaskName = seed.uniqueName("tm01508-ws");
        ObjectId okTaskId = seedMigrateJsTask(origTaskName, okJsNodeId, okTestTaskId, new ObjectId().toHexString(), false);
        taskIdsToCleanExtra.add(okTestTaskId);

        Map<String, Object> okReq = Map.of(
                "taskId", okTaskId.toHexString(),
                "jsNodeId", okJsNodeId,
                "tableName", "orders",
                "rows", 3,
                "version", 7L,
                "script", "function process(r){ r.v=7; return r; }");
        HttpResponse<String> noAgentResp = httpPostJson("/api/Task/migrate-js/test-run", MAPPER.writeValueAsString(okReq), adminId.bearerHeaders());
        JsonNode noAgentJson = MAPPER.readTree(noAgentResp.body());
        assertTrue("no agent".equals(noAgentJson.path("code").asText())
                        || noAgentJson.path("message").asText().contains("no agent"),
                "无可用 Agent 必须抛 BizException(\"no agent\"): " + noAgentResp.body());

        // 3. 播种在线 Agent 并直连 MinimalEngineClient → 清空旧日志并经 WS/MQ 投递 SYNC_TYPE_TEST_RUN + (101) + VirtualTargetNode
        String agentId = "agent-testrun-ws-" + shortTag();
        seed.seedOnlineWorker(agentId, adminId.user());
        mqReceiversToClean.add(agentId);
        ObjectId oldLogId = new ObjectId();
        mongoTemplate.getCollection(COLL_MONITORING_LOGS).insertOne(new Document("_id", oldLogId)
                .append("taskId", okTestTaskId)
                .append("level", "INFO")
                .append("timestamp", System.currentTimeMillis())
                .append("date", new Date())
                .append("message", "OLD_LOG_SHOULD_BE_DELETED"));

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, adminId.user().getExternalUserId())) {
            HttpResponse<String> wsOkResp = httpPostJson("/api/Task/migrate-js/test-run", MAPPER.writeValueAsString(okReq), adminId.bearerHeaders());
            assertEquals(200, wsOkResp.statusCode());
            assertEquals("ok", MAPPER.readTree(wsOkResp.body()).path("code").asText(), wsOkResp.body());

            assertNull(mongoTemplate.getCollection(COLL_MONITORING_LOGS).find(new Document("_id", oldLogId)).first(),
                    "合法试运行启动时必须清空上一轮 testTaskId 日志");

            String wsMsg = engine.awaitMessage(m -> m.contains(origTaskName + "(101)"), Duration.ofSeconds(10));
            assertAll("WS 收到完整试运行指令载荷",
                    () -> assertTrue(wsMsg.contains(TaskDto.SYNC_TYPE_TEST_RUN)),
                    () -> assertTrue(wsMsg.contains("virtualTarget")),
                    () -> assertTrue(wsMsg.contains(origTaskName + "(101)"))
            );
        }
    }

    // ==================== TM-01.5-09 ====================

    @Test
    @DisplayName("TM-01.5-09 migrate-python/test-run-rpc 路由与非脚本节点异常包装")
    void tm01_5_09_shouldRoutePythonTestRunRpcAndWrapNonScriptNodeError() throws Exception {
        pointProxyPortToLocalTm();
        String renameNodeId = "rename-" + shortTag();
        String pyNodeId = "py-" + shortTag();
        String srcId = "src-py-" + shortTag();
        String tgtId = "tgt-py-" + shortTag();
        String testTaskId = new ObjectId().toHexString();

        ObjectId taskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("tm01509-py"))
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("testTaskId", testTaskId)
                .append("dag", new Document("nodes", List.of(
                        new Document("id", srcId).append("type", "database").append("name", "src")
                                .append("connectionId", srcConnId.toHexString()).append("tableNames", List.of("orders")),
                        new Document("id", renameNodeId).append("type", "table_rename_processor").append("name", "rename"),
                        new Document("id", pyNodeId).append("type", "migrate_python_processor").append("name", "py-node")
                                .append("script", "def process(record, context):\n    return record"),
                        new Document("id", tgtId).append("type", "database").append("name", "tgt")
                                .append("connectionId", tgtConnId.toHexString())))
                        .append("edges", List.of(
                                new Document("source", srcId).append("target", renameNodeId),
                                new Document("source", renameNodeId).append("target", pyNodeId),
                                new Document("source", pyNodeId).append("target", tgtId))))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        // 1. 目标节点非 MigrateScriptProcessNode → testRunRPC 包装为 code="error" 返回不 500
        Map<String, Object> badNodeReq = Map.of(
                "taskId", taskId.toHexString(),
                "jsNodeId", renameNodeId,
                "tableName", "orders",
                "rows", 1,
                "version", 1L);
        HttpResponse<String> badResp = httpPostJson("/api/Task/migrate-python/test-run-rpc", MAPPER.writeValueAsString(badNodeReq), adminId.bearerHeaders());
        assertEquals(200, badResp.statusCode(), badResp.body());
        JsonNode badJson = MAPPER.readTree(badResp.body());
        assertEquals("error", badJson.path("code").asText(), "非脚本节点必须被包装为 code=error: " + badResp.body());
        assertTrue(badJson.path("message").asText().contains("TableRenameProcessNode")
                        || badJson.path("message").asText().contains("not of expected type"),
                "异常消息应指示非预期节点类型: " + badResp.body());

        // 2. 合法 Python 节点经 /api/proxy/call 路由 JSProcessNodeTestRunService#testRun 透传 logOutputCount 与鉴权头
        List<ServiceCaller> callers = new CopyOnWriteArrayList<>();
        registerGatewayEngineHandler((caller, cb) -> {
            callers.add(caller);
            cb.accept(Map.of("code", "ok", "message", "ok", "after", List.of(Map.of("py", true)), "logs", new JSONArray()), null);
        });

        Map<String, Object> pyReq = Map.of(
                "taskId", taskId.toHexString(),
                "jsNodeId", pyNodeId,
                "tableName", "orders",
                "rows", 2,
                "version", 2L,
                "logOutputCount", 42,
                "script", "def process(record, context):\n    record['py']=True\n    return record");
        HttpResponse<String> pyResp = httpPostJson("/api/Task/migrate-python/test-run-rpc", MAPPER.writeValueAsString(pyReq), adminId.bearerHeaders());
        assertEquals(200, pyResp.statusCode(), pyResp.body());
        JsonNode pyJson = MAPPER.readTree(pyResp.body());
        assertEquals("ok", pyJson.path("code").asText(), pyResp.body());
        assertTrue(pyJson.path("data").path("after").get(0).path("py").asBoolean(false));

        assertEquals(1, callers.size());
        ServiceCaller caller = callers.get(0);
        assertEquals("JSProcessNodeTestRunService", caller.getClassName());
        assertEquals("testRun", caller.getMethod());
        assertEquals(42, ((Number) caller.getArgs()[2]).intValue());
        // RemoteCaller 自动附加登录态 context DataMap，证明鉴权头穿透成功
        Object ctxArg = caller.getArgs()[caller.getArgs().length - 1];
        assertTrue(ctxArg instanceof DataMap dm && adminId.user().getUserId().equals(dm.get("userId")),
                "代理 RPC 必须透传登录用户上下文: " + ctxArg);
    }

    // ==================== TM-01.5-10 ====================

    @Test
    @DisplayName("TM-01.5-10 testRunJsNodeRPC sync 任务多上游裁剪与代理 RPC 非 2xx/不可达兜底")
    void tm01_5_10_shouldPruneMultiUpstreamSyncDagAndHandleRpcNon2xxAndTimeout() throws Exception {
        String srcA = "s-a-" + shortTag();
        String srcB = "s-b-" + shortTag();
        String joinId = "join-" + shortTag();
        String jsId = "js-" + shortTag();
        String downstreamTgt = "tgt-drop-" + shortTag();
        String testTaskId = new ObjectId().toHexString();

        ObjectId syncTaskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("tm01510-sync"))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("testTaskId", testTaskId)
                .append("dag", new Document("nodes", List.of(
                        new Document("id", srcA).append("type", "table").append("name", "orders")
                                .append("connectionId", srcConnId.toHexString()).append("tableName", "orders"),
                        new Document("id", srcB).append("type", "table").append("name", "customers")
                                .append("connectionId", srcConnId.toHexString()).append("tableName", "customers"),
                        new Document("id", joinId).append("type", "join_processor").append("name", "join"),
                        new Document("id", jsId).append("type", "js_processor").append("name", "js-proc").append("script", "return r;"),
                        new Document("id", downstreamTgt).append("type", "table").append("name", "downstream_tgt")
                                .append("connectionId", tgtConnId.toHexString()).append("tableName", "downstream_tgt")))
                        .append("edges", List.of(
                                new Document("source", srcA).append("target", joinId),
                                new Document("source", srcB).append("target", joinId),
                                new Document("source", joinId).append("target", jsId),
                                new Document("source", jsId).append("target", downstreamTgt))))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        // 1. 经本地代理验证 getPrePre 递归保留 srcA/srcB/join/jsId、移除 downstreamTgt、改写 rows 与脚本并挂 VirtualTargetNode
        pointProxyPortToLocalTm();
        List<ServiceCaller> callers = new CopyOnWriteArrayList<>();
        registerGatewayEngineHandler((caller, cb) -> {
            callers.add(caller);
            cb.accept(Map.of("code", "ok", "message", "ok", "logs", new JSONArray()), null);
        });

        String newScript = "function process(r){ r.joined=true; return r; }";
        Map<String, Object> reqBody = Map.of(
                "taskId", syncTaskId.toHexString(),
                "jsNodeId", jsId,
                "rows", 12,
                "version", 3L,
                "script", newScript);
        HttpResponse<String> okResp = httpPostJson("/api/Task/migrate-js/test-run-rpc", MAPPER.writeValueAsString(reqBody), adminId.bearerHeaders());
        assertEquals(200, okResp.statusCode());
        assertEquals("ok", MAPPER.readTree(okResp.body()).path("code").asText(), okResp.body());

        assertEquals(1, callers.size());
        @SuppressWarnings("unchecked")
        Map<String, Object> sentTask = (Map<String, Object>) callers.get(0).getArgs()[0];
        @SuppressWarnings("unchecked")
        Map<String, Object> sentDag = (Map<String, Object>) sentTask.get("dag");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> sentNodes = (List<Map<String, Object>>) sentDag.get("nodes");
        List<String> sentNodeIds = sentNodes.stream().map(n -> String.valueOf(n.get("id"))).toList();
        assertAll("sync 多上游裁剪精确断言",
                () -> assertTrue(sentNodeIds.containsAll(List.of(srcA, srcB, joinId, jsId)), "必须保留全部上游节点: " + sentNodeIds),
                () -> assertFalse(sentNodeIds.contains(downstreamTgt), "必须移除下游目标节点: " + sentNodeIds),
                () -> assertTrue(sentNodes.stream().anyMatch(n -> "virtualTarget".equals(n.get("type")))),
                () -> assertTrue(sentNodes.stream().filter(n -> srcA.equals(n.get("id")) || srcB.equals(n.get("id")))
                        .allMatch(n -> Integer.valueOf(12).equals(n.get("rows"))), "所有源 TableNode.rows 必须改写为 12"),
                () -> assertTrue(sentNodes.stream().filter(n -> jsId.equals(n.get("id")))
                        .allMatch(n -> newScript.equals(n.get("script"))))
        );

        // 2. 代理 RPC 返回非 2xx (HTTP 502) → 安全返回 code=error 且含 HTTP code，不崩溃
        HttpServer errorProxy = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        errorProxy.createContext("/api/proxy/call", exchange -> {
            byte[] payload = "{\"error\":\"bad gateway\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(502, payload.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(payload);
            }
        });
        errorProxy.start();
        try {
            setProxyPortProperty(String.valueOf(errorProxy.getAddress().getPort()));
            HttpResponse<String> non2xxResp = httpPostJson("/api/Task/migrate-js/test-run-rpc", MAPPER.writeValueAsString(reqBody), adminId.bearerHeaders());
            assertEquals(200, non2xxResp.statusCode(), non2xxResp.body());
            JsonNode non2xxJson = MAPPER.readTree(non2xxResp.body());
            assertEquals("error", non2xxJson.path("code").asText(), non2xxResp.body());
            assertTrue(non2xxJson.path("message").asText().contains("502"), "错误消息必须携带 HTTP 状态码 502: " + non2xxResp.body());
        } finally {
            errorProxy.stop(0);
        }

        // 3. 代理端口不可达（连接拒绝）→ 安全返回 code=error，不崩溃
        int closedPort;
        try (ServerSocket ss = new ServerSocket(0)) {
            closedPort = ss.getLocalPort();
        }
        setProxyPortProperty(String.valueOf(closedPort));
        HttpResponse<String> connErrResp = httpPostJson("/api/Task/migrate-js/test-run-rpc", MAPPER.writeValueAsString(reqBody), adminId.bearerHeaders());
        assertEquals(200, connErrResp.statusCode(), connErrResp.body());
        JsonNode connErrJson = MAPPER.readTree(connErrResp.body());
        assertEquals("error", connErrJson.path("code").asText(), connErrResp.body());
        assertFalse(connErrJson.path("message").asText().isBlank());
    }

    // ==================== TM-01.5-11 ====================

    @Test
    @DisplayName("TM-01.5-11 migrate-js/mock-data 能力门控与 SQL/Filter 双路径")
    void tm01_5_11_shouldEnforceMockDataCapabilitiesAndDispatchSqlOrFilterRpc() throws Exception {
        String agentId = "agent-mock-data-" + shortTag();
        seed.seedOnlineWorker(agentId, adminId.user());

        // 1. 任务不存在 → MockData.TaskNotFound
        JsonNode noTask = postMockData(new ObjectId().toHexString(), "n1", "orders", 5, null);
        assertEquals("MockData.TaskNotFound", noTask.path("code").asText(), noTask.toString());

        // 2. 前置节点非 DataParentNode（如 JoinProcessorNode -> JsProcessorNode）→ MockData.PreNodeNotFound
        String preJoinId = "pre-join-" + shortTag();
        String jsNoDataPreId = "js-nodata-" + shortTag();
        ObjectId preBadTaskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("tm01511-badpre"))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("agentId", agentId)
                .append("dag", new Document("nodes", List.of(
                        new Document("id", preJoinId).append("type", "join_processor").append("name", "join"),
                        new Document("id", jsNoDataPreId).append("type", "js_processor").append("name", "js")))
                        .append("edges", List.of(new Document("source", preJoinId).append("target", jsNoDataPreId))))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        assertEquals("MockData.PreNodeNotFound", postMockData(preBadTaskId.toHexString(), jsNoDataPreId, "orders", 5, null).path("code").asText());

        // 3. 连接不存在 → MockData.ConnectionNotFound
        ObjectId ghostConnId = new ObjectId();
        String jsGhostId = "js-ghost-" + shortTag();
        ObjectId ghostTaskId = seedSyncJsTask(seed.uniqueName("tm01511-ghost"), ghostConnId, "orders", jsGhostId, agentId);
        assertEquals("MockData.ConnectionNotFound", postMockData(ghostTaskId.toHexString(), jsGhostId, "orders", 5, null).path("code").asText());

        // 4. 缺失能力拦截：无 query_by_advance_filter_function / 无 run_raw_command_function
        ObjectId noCapConn = seedConnectionWithCapabilities("nocap-mock", "Mysql", List.of(CapabilityEnum.BATCH_READ_FUNCTION.getId()));
        String jsNoCapId = "js-nocap-" + shortTag();
        ObjectId noCapTaskId = seedSyncJsTask(seed.uniqueName("tm01511-nocap"), noCapConn, "orders", jsNoCapId, agentId);
        assertEquals("MockData.ConnectionNotSupportQuery", postMockData(noCapTaskId.toHexString(), jsNoCapId, "orders", 5, null).path("code").asText());
        assertEquals("MockData.ConnectionNotSupportRawCommand", postMockData(noCapTaskId.toHexString(), jsNoCapId, "orders", 5, "SELECT 1").path("code").asText());

        // 5. 具备双能力：无 SQL 调 getDataV2，有 SQL 调 queryV2(limit=100)
        ObjectId fullCapConn = seedConnectionWithCapabilities("fullcap-mock", "Mysql",
                List.of(CapabilityEnum.QUERY_BY_ADVANCE_FILTER_FUNCTION.getId(), "run_raw_command_function"));
        String jsCapId = "js-cap-" + shortTag();
        ObjectId capTaskId = seedSyncJsTask(seed.uniqueName("tm01511-cap"), fullCapConn, "orders", jsCapId, agentId);

        List<ServiceCaller> callers = new CopyOnWriteArrayList<>();
        registerEngineRpcHandler(agentId, (caller, cb) -> {
            callers.add(caller);
            if ("getDataV2".equals(caller.getMethod())) {
                cb.accept(Map.of("sampleData", List.of(Map.of("via", "getDataV2", "id", 10))), null);
            } else {
                cb.accept(List.of(Map.of("via", "queryV2", "id", 20)), null);
            }
        });

        JsonNode filterResp = postMockData(capTaskId.toHexString(), jsCapId, null, 7, null);
        assertEquals("ok", filterResp.path("code").asText());
        assertEquals("getDataV2", filterResp.path("data").path("sampleData").get(0).path("after").path("via").asText());

        JsonNode sqlResp = postMockData(capTaskId.toHexString(), jsCapId, "orders", 7, "SELECT * FROM orders");
        assertEquals("ok", sqlResp.path("code").asText());
        assertEquals("queryV2", sqlResp.path("data").path("sampleData").get(0).path("after").path("via").asText());

        assertEquals(2, callers.size());
        assertAll("getDataV2 与 queryV2 RPC 参数校验",
                () -> assertEquals("getDataV2", callers.get(0).getMethod()),
                () -> assertEquals("orders", callers.get(0).getArgs()[1]),
                () -> assertEquals(7, callers.get(0).getArgs()[2]),
                () -> assertEquals("queryV2", callers.get(1).getMethod()),
                () -> assertEquals("SELECT * FROM orders", callers.get(1).getArgs()[2]),
                () -> assertEquals(100, callers.get(1).getArgs()[4])
        );
    }

    // ==================== TM-01.5-12 ====================

    @Test
    @DisplayName("TM-01.5-12 POST /api/previewData 类型过滤、精确 skip/limit 分页与 limit=0 空返防除零")
    void tm01_5_12_shouldFilterPreviewDataTypesAndPaginateAccuratelyWithoutDivZero() throws Exception {
        // 1. metaType 非 collection/api → 返回空 Map
        ObjectId tableMetaId = seed.seedMetadataTable(srcConnId, "orders", "id", List.of("name"), adminId.user());
        HttpResponse<String> tableMetaResp = httpPostJson("/api/previewData",
                MAPPER.writeValueAsString(Map.of("id", tableMetaId.toHexString(), "skip", 0, "limit", 10)),
                adminId.bearerHeaders());
        assertEquals(200, tableMetaResp.statusCode());
        assertEquals(0, MAPPER.readTree(tableMetaResp.body()).size(), "metaType=table 必须返回空 Map: " + tableMetaResp.body());

        // 2. database_type 非 mongodb → 返回空 Map
        ObjectId nonMongoColMetaId = (ObjectId) seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, new Document()
                .append("original_name", "mysql_col")
                .append("name", "mysql_col")
                .append("meta_type", "collection")
                .append("qualified_name", "C_mysql_" + shortTag())
                .append("source", new Document("_id", srcConnId.toHexString()).append("database_type", "Mysql"))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        HttpResponse<String> nonMongoResp = httpPostJson("/api/previewData",
                MAPPER.writeValueAsString(Map.of("id", nonMongoColMetaId.toHexString(), "skip", 0, "limit", 10)),
                adminId.bearerHeaders());
        assertEquals(200, nonMongoResp.statusCode());
        assertEquals(0, MAPPER.readTree(nonMongoResp.body()).size(), "非 mongodb 源必须返回空 Map: " + nonMongoResp.body());

        // 3. 真实 Mongo 集合写入 3 条有序哨兵记录 [S1, S2, S3]（按 _id 递增，降序应为 [S3, S2, S1]）
        String colName = "it_preview_offset_" + shortTag();
        tempCollectionsToDrop.add(colName);
        int baseTs = (int) (System.currentTimeMillis() / 1000L) - 10;
        mongoTemplate.getCollection(colName).insertMany(List.of(
                new Document("_id", new ObjectId(baseTs, 1)).append("seq", "S1"),
                new Document("_id", new ObjectId(baseTs + 1, 2)).append("seq", "S2"),
                new Document("_id", new ObjectId(baseTs + 2, 3)).append("seq", "S3")));
        ObjectId mongoMetaId = seedMongoCollectionMetadata(colName);

        HttpResponse<String> page0Resp = httpPostJson("/api/previewData",
                MAPPER.writeValueAsString(Map.of("id", mongoMetaId.toHexString(), "skip", 0, "limit", 10)),
                adminId.bearerHeaders());
        assertEquals(200, page0Resp.statusCode());
        JsonNode page0Json = MAPPER.readTree(page0Resp.body());
        assertEquals("ok", page0Json.path("code").asText(), "前置哨兵：预览返回 ok");
        assertEquals(3L, page0Json.path("data").path("total").asLong(), "前置哨兵：集合总文档数必须为 3");

        JsonNode items = page0Json.path("data").path("items");
        List<String> returnedSeqs = new ArrayList<>();
        items.forEach(n -> returnedSeqs.add(n.path("seq").asText()));

        // 首页 skip=0, limit=2 必须返回 [S3, S2]（不丢首行），并与 skip=2, limit=2 返回 [S1] 翻页不重叠
        HttpResponse<String> firstPageResp = httpPostJson("/api/previewData",
                MAPPER.writeValueAsString(Map.of("id", mongoMetaId.toHexString(), "skip", 0, "limit", 2)),
                adminId.bearerHeaders());
        assertEquals(200, firstPageResp.statusCode());
        JsonNode firstPageJson = MAPPER.readTree(firstPageResp.body());
        assertEquals("ok", firstPageJson.path("code").asText(), "前置哨兵：skip=0,limit=2 预览返回 ok");
        List<String> firstPageSeqs = new ArrayList<>();
        firstPageJson.path("data").path("items").forEach(n -> firstPageSeqs.add(n.path("seq").asText()));

        // 翻页对照：skip=1, limit=2 返回 [S2, S1]；skip=2, limit=2 返回 [S1]；负 skip 归 0 返回 [S3, S2]
        HttpResponse<String> page1Resp = httpPostJson("/api/previewData",
                MAPPER.writeValueAsString(Map.of("id", mongoMetaId.toHexString(), "skip", 1, "limit", 2)),
                adminId.bearerHeaders());
        assertEquals(200, page1Resp.statusCode());
        JsonNode page1Json = MAPPER.readTree(page1Resp.body());
        assertEquals("ok", page1Json.path("code").asText(), "前置哨兵：skip=1 预览返回 ok");
        List<String> page1Seqs = new ArrayList<>();
        page1Json.path("data").path("items").forEach(n -> page1Seqs.add(n.path("seq").asText()));

        HttpResponse<String> page2Resp = httpPostJson("/api/previewData",
                MAPPER.writeValueAsString(Map.of("id", mongoMetaId.toHexString(), "skip", 2, "limit", 2)),
                adminId.bearerHeaders());
        assertEquals(200, page2Resp.statusCode());
        JsonNode page2Json = MAPPER.readTree(page2Resp.body());
        assertEquals("ok", page2Json.path("code").asText(), "前置哨兵：skip=2 预览返回 ok");
        List<String> page2Seqs = new ArrayList<>();
        page2Json.path("data").path("items").forEach(n -> page2Seqs.add(n.path("seq").asText()));

        HttpResponse<String> negSkipResp = httpPostJson("/api/previewData",
                MAPPER.writeValueAsString(Map.of("id", mongoMetaId.toHexString(), "skip", -5, "limit", 2)),
                adminId.bearerHeaders());
        assertEquals(200, negSkipResp.statusCode());
        JsonNode negSkipJson = MAPPER.readTree(negSkipResp.body());
        assertEquals("ok", negSkipJson.path("code").asText(), "前置哨兵：负 skip 预览返回 ok");
        List<String> negSkipSeqs = new ArrayList<>();
        negSkipJson.path("data").path("items").forEach(n -> negSkipSeqs.add(n.path("seq").asText()));

        assertAll("Mongo 预览分页偏移必须精确对齐 skip/limit（首页不丢首行、翻页不重叠、负 skip 归 0）",
                () -> assertEquals(List.of("S3", "S2", "S1"), returnedSeqs, "skip=0, limit=10 期望 [S3, S2, S1]，实际=" + returnedSeqs),
                () -> assertEquals(List.of("S3", "S2"), firstPageSeqs, "skip=0, limit=2 首页不得丢首行，期望 [S3, S2]，实际=" + firstPageSeqs),
                () -> assertEquals(List.of("S2", "S1"), page1Seqs, "skip=1, limit=2 期望 [S2, S1]，实际=" + page1Seqs),
                () -> assertEquals(List.of("S1"), page2Seqs, "skip=2, limit=2 翻页不得重叠，期望 [S1]，实际=" + page2Seqs),
                () -> assertEquals(List.of("S3", "S2"), negSkipSeqs, "skip=-5, limit=2 负 skip 归 0 期望 [S3, S2]，实际=" + negSkipSeqs));

        // limit=0 直接返回空列表（既无 / by zero 崩溃，又避免 Mongo limit(0) 无界全表扫描），且 total 准确保留
        HttpResponse<String> divZeroResp = httpPostJson("/api/previewData",
                MAPPER.writeValueAsString(Map.of("id", mongoMetaId.toHexString(), "skip", 0, "limit", 0)),
                adminId.bearerHeaders());
        JsonNode divZeroJson = MAPPER.readTree(divZeroResp.body());
        assertAll("limit=0 返回空列表无除零崩溃",
                () -> assertEquals(200, divZeroResp.statusCode(), "limit=0 必须返回 HTTP 200: " + divZeroResp.body()),
                () -> assertEquals("ok", divZeroJson.path("code").asText(), "limit=0 必须返回 ok: " + divZeroResp.body()),
                () -> assertEquals(3L, divZeroJson.path("data").path("total").asLong(), "limit=0 total 必须保持为 3: " + divZeroResp.body()),
                () -> assertEquals(0, divZeroJson.path("data").path("items").size(), "limit=0 必须返回空列表防止 Mongo 全表扫描: " + divZeroResp.body()),
                () -> assertFalse(divZeroResp.body().contains("/ by zero"), "响应不应暴露除零异常: " + divZeroResp.body()));

        // skip 超过 Integer.MAX_VALUE（含 2^32 回绕值 4294967296L）必须短路返回空列表，不得因 l2i 截断回绕首页
        for (long overflowSkip : new long[]{(long) Integer.MAX_VALUE + 1L, 4294967296L}) {
            HttpResponse<String> overflowResp = httpPostJson("/api/previewData",
                    MAPPER.writeValueAsString(Map.of("id", mongoMetaId.toHexString(), "skip", overflowSkip, "limit", 2)),
                    adminId.bearerHeaders());
            JsonNode overflowJson = MAPPER.readTree(overflowResp.body());
            assertAll("skip=" + overflowSkip + " 不得回绕首页",
                    () -> assertEquals(200, overflowResp.statusCode(), overflowResp.body()),
                    () -> assertEquals("ok", overflowJson.path("code").asText(), overflowResp.body()),
                    () -> assertEquals(3L, overflowJson.path("data").path("total").asLong(), overflowResp.body()),
                    () -> assertEquals(0, overflowJson.path("data").path("items").size(),
                            "skip=" + overflowSkip + " 必须返回空列表而非回绕首页: " + overflowResp.body()));
        }
    }

    // ==================== TM-01.5-13 ====================

    @Test
    @DisplayName("TM-01.5-13 POST /api/previewData metaType=api 联动解析返回 head/items/total 与字符串 _id")
    void tm01_5_13_shouldResolveApiMetaTypePreviewReturningHeadItemsAndTotal() throws Exception {
        String colName = "it_preview_api_" + shortTag();
        tempCollectionsToDrop.add(colName);
        int baseTs = (int) (System.currentTimeMillis() / 1000L) - 10;
        mongoTemplate.getCollection(colName).insertMany(List.of(
                new Document("_id", new ObjectId(baseTs, 1)).append("title", "api-doc-1").append("score", 10),
                new Document("_id", new ObjectId(baseTs + 1, 2)).append("title", "api-doc-2").append("score", 20),
                new Document("_id", new ObjectId(baseTs + 2, 3)).append("title", "api-doc-3").append("score", 30)));

        // 播种 MongoDB 数据源连接（带真实当前隔离测试库 URI）
        String mongoUri = currentTestDatabaseUri();
        ObjectId mongoConnId = seed.seedConnection(seed.uniqueName("api-mongo"), "mongodb", "mongodb-hash", Map.of(), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(mongoConnId)),
                new Update().set("database_uri", mongoUri).set("database_name", mongoTemplate.getDb().getName()),
                TmTestData.COLL_CONNECTIONS);

        // 播种 Modules 文档（@Field("datasource") -> dataSource, tableName -> colName）
        ObjectId moduleId = new ObjectId();
        moduleIdsToClean.add(moduleId);
        mongoTemplate.getCollection(COLL_MODULES).insertOne(new Document("_id", moduleId)
                .append("name", "it-api-mod-" + shortTag())
                .append("datasource", mongoConnId.toHexString())
                .append("tableName", colName)
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date()));

        // 播种 meta_type=api 元数据，source._id 指向 moduleId
        ObjectId apiMetaId = (ObjectId) seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, new Document()
                .append("original_name", "api_" + colName)
                .append("name", "api_" + colName)
                .append("meta_type", "api")
                .append("qualified_name", "API_" + moduleId.toHexString())
                .append("source", new Document("_id", moduleId.toHexString()).append("database_type", "mongodb"))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        HttpResponse<String> resp = httpPostJson("/api/previewData",
                MAPPER.writeValueAsString(Map.of("id", apiMetaId.toHexString(), "skip", 0, "limit", 10)),
                adminId.bearerHeaders());
        assertEquals(200, resp.statusCode(), resp.body());
        JsonNode json = MAPPER.readTree(resp.body());
        JsonNode data = json.path("data");
        List<String> headValues = new ArrayList<>();
        data.path("head").forEach(h -> headValues.add(h.path("value").asText()));

        assertAll("metaType=api 联动解析返回完整结构",
                () -> assertEquals("ok", json.path("code").asText()),
                () -> assertEquals("ok", json.path("msg").asText()),
                () -> assertEquals(3L, data.path("total").asLong()),
                () -> assertTrue(data.path("items").size() >= 2, "items 应返回解析后的集合文档: " + data),
                () -> assertTrue(ObjectId.isValid(data.path("items").get(0).path("_id").asText()), "_id 必须转为十六进制字符串"),
                () -> assertTrue(headValues.containsAll(List.of("_id", "title", "score")), "head 必须包含字段定义: " + headValues)
        );
    }

    // ==================== TM-01.5-14 ====================

    @Test
    @DisplayName("TM-01.5-14 FileSchemaRefreshService 路由无候选节点与发现回调异常收敛")
    void tm01_5_14_shouldConvergeFileRefreshRoutingAndDiscoveryCallbackErrors() {
        String excelNodeId = "excel-err-" + shortTag();
        ObjectId taskId = seedFileSourceTask(seed.uniqueName("tm01514-err"), "v-err-1", excelNodeId, null, null, "tgt-err-" + shortTag());
        taskIdsToCleanExtra.add(taskId.toHexString());

        // 1. 手动指定引擎模式但无候选节点 → 分发失败收敛 FAILED + DISCOVERY_FAILED
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                        .set("accessNodeProcessIdList", List.of()),
                TmTestData.COLL_TASK);
        TaskDto manualNoAgentTask = taskService.findById(taskId, adminId.user());
        FileSchemaRefreshService.Result routeFail = fileSchemaRefreshService.start(
                manualNoAgentTask, excelNodeId, new FileSchemaRefreshService.Request("req-no-cand-" + shortTag(), "v-err-1"), adminId.user());
        refreshOpIdsToClean.add(routeFail.operationId());
        assertEquals("FAILED", routeFail.status());
        assertEquals("DISCOVERY_FAILED", routeFail.errorCode());

        // 2. 回调载荷非 JSON → FAILED + DISCOVERY_FAILED
        FileSchemaRefreshStore.Operation badJsonOp = insertPendingRefreshOp(taskId, excelNodeId, "v-err-1");
        ReflectionTestUtils.invokeMethod(fileSchemaRefreshService, "discovered", badJsonOp, adminId.user(), "{not-json", null);
        FileSchemaRefreshStore.Operation badJsonAfter = fileSchemaRefreshStore.find(badJsonOp.getId());
        assertEquals("FAILED", badJsonAfter.getState());
        assertEquals("DISCOVERY_FAILED", badJsonAfter.getErrorCode());

        // 3. 回调 operationId/taskId/nodeId 不匹配 → FAILED + DISCOVERY_RESULT_MISMATCH
        FileSchemaRefreshStore.Operation mismatchOp = insertPendingRefreshOp(taskId, excelNodeId, "v-err-1");
        String mismatchPayload = JsonUtil.toJsonUseJackson(
                new FileSchemaRefreshService.Discovery(mismatchOp.getId(), new ObjectId().toHexString(), excelNodeId, new MetadataInstancesDto()));
        ReflectionTestUtils.invokeMethod(fileSchemaRefreshService, "discovered", mismatchOp, adminId.user(), mismatchPayload, null);
        FileSchemaRefreshStore.Operation mismatchAfter = fileSchemaRefreshStore.find(mismatchOp.getId());
        assertEquals("FAILED", mismatchAfter.getState());
        assertEquals("DISCOVERY_RESULT_MISMATCH", mismatchAfter.getErrorCode());

        // 4. 回调模型 fields 为空 → FAILED + EMPTY_MODEL
        FileSchemaRefreshStore.Operation emptyModelOp = insertPendingRefreshOp(taskId, excelNodeId, "v-err-1");
        MetadataInstancesDto emptyDto = new MetadataInstancesDto();
        emptyDto.setFields(List.of());
        String emptyPayload = JsonUtil.toJsonUseJackson(
                new FileSchemaRefreshService.Discovery(emptyModelOp.getId(), taskId.toHexString(), excelNodeId, emptyDto));
        ReflectionTestUtils.invokeMethod(fileSchemaRefreshService, "discovered", emptyModelOp, adminId.user(), emptyPayload, null);
        FileSchemaRefreshStore.Operation emptyAfter = fileSchemaRefreshStore.find(emptyModelOp.getId());
        assertEquals("FAILED", emptyAfter.getState());
        assertEquals("EMPTY_MODEL", emptyAfter.getErrorCode());
    }

    // ==================== TM-01.5-15 ====================

    @Test
    @DisplayName("TM-01.5-15 文件源异步刷新防消失与版本/指纹竞态保护（TAP-13434）")
    void tm01_5_15_shouldProtectFileRefreshAgainstVersionRaceAndIncompleteReload() {
        String excelNodeId = "excel-race-" + shortTag();
        ObjectId taskId = seedFileSourceTask(seed.uniqueName("tm01515-race"), "v-race-1", excelNodeId, null, null, "tgt-race-" + shortTag());
        String tid = taskId.toHexString();
        taskIdsToCleanExtra.add(tid);

        // 1. 回调时任务 editVersion 已变更 → SUPERSEDED + TASK_VERSION_CHANGED
        FileSchemaRefreshStore.Operation staleVerOp = insertPendingRefreshOp(taskId, excelNodeId, "v-race-0");
        String validDiscovery1 = validDiscoveryJson(staleVerOp.getId(), tid, excelNodeId, "col_new");
        ReflectionTestUtils.invokeMethod(fileSchemaRefreshService, "discovered", staleVerOp, adminId.user(), validDiscovery1, null);
        FileSchemaRefreshStore.Operation staleVerAfter = fileSchemaRefreshStore.find(staleVerOp.getId());
        assertEquals("SUPERSEDED", staleVerAfter.getState());
        assertEquals("TASK_VERSION_CHANGED", staleVerAfter.getErrorCode());

        // 2. editVersion 未变但节点 inputFingerprint 已变化 → SUPERSEDED + TASK_VERSION_CHANGED
        FileSchemaRefreshStore.Operation staleFpOp = insertPendingRefreshOp(taskId, excelNodeId, "v-race-1");
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(staleFpOp.getId())),
                Update.update("inputFingerprint", "outdated-sha256-fingerprint"), COLL_FILE_REFRESH_OP);
        staleFpOp.setInputFingerprint("outdated-sha256-fingerprint");
        String validDiscovery2 = validDiscoveryJson(staleFpOp.getId(), tid, excelNodeId, "col_fp");
        ReflectionTestUtils.invokeMethod(fileSchemaRefreshService, "discovered", staleFpOp, adminId.user(), validDiscovery2, null);
        FileSchemaRefreshStore.Operation staleFpAfter = fileSchemaRefreshStore.find(staleFpOp.getId());
        assertEquals("SUPERSEDED", staleFpAfter.getState());
        assertEquals("TASK_VERSION_CHANGED", staleFpAfter.getErrorCode());

        // 3. publishOrdinary 重载校验发现丢失旧模型 qualified_name 时抛 IllegalStateException 并回滚事务防表消失
        String metaCol = mongoTemplate.getCollectionName(MetadataInstancesEntity.class);
        String qnA = "T_FILE_" + tid + "_a";
        String qnB = "T_FILE_" + tid + "_b";
        mongoTemplate.insert(new Document("taskId", tid).append("nodeId", "src-a").append("qualified_name", qnA)
                .append("transformUuid", "1000").append("is_deleted", false)
                .append("fields", List.of(new Document("field_name", "f_a"))), metaCol);
        mongoTemplate.insert(new Document("taskId", tid).append("nodeId", "src-b").append("qualified_name", qnB)
                .append("transformUuid", "1000").append("is_deleted", false)
                .append("fields", List.of(new Document("field_name", "f_b"))), metaCol);

        TaskDto taskDto = taskService.findById(taskId, adminId.user());
        Boolean claimed = ReflectionTestUtils.invokeMethod(
                fileSchemaRefreshStore, "beginOrdinaryTransform", taskDto, "1001", Set.of("src-a", "src-b"));
        assertEquals(Boolean.TRUE, claimed);

        assertThrows(IllegalStateException.class, () -> fileSchemaRefreshStore.publishOrdinary(taskId, "1001", () -> {
            mongoTemplate.updateFirst(Query.query(Criteria.where("qualified_name").is(qnA)),
                    Update.update("transformUuid", "1001"), metaCol);
            mongoTemplate.remove(Query.query(Criteria.where("qualified_name").is(qnB)), metaCol);
        }));

        // 事务必须完整回滚：qnA 与 qnB 均完好保持 transformUuid=1000
        long intactCount = mongoTemplate.count(
                Query.query(Criteria.where("taskId").is(tid).and("transformUuid").is("1000")), metaCol);
        assertEquals(2L, intactCount, "重载丢表触发回滚后原有 2 张文件模型必须 100% 完好存活");
    }

    // ==================== TM-01.5-16 ====================

    @Test
    @DisplayName("TM-01.5-16 文件源异步刷新事务围栏互斥、运行期 DDL 抢占与发布下载排序闭环")
    void tm01_5_16_shouldEnforceFileRefreshFenceRuntimeDdlPreemptionAndModelDownload() throws Exception {
        String excelNodeId = "excel-pub-" + shortTag();
        ObjectId taskId = seedFileSourceTask(seed.uniqueName("tm01516-pub"), "v-pub-1", excelNodeId, null, null, "tgt-pub-" + shortTag());
        taskIdsToCleanExtra.add(taskId.toHexString());
        TaskDto taskDto = taskService.findById(taskId, adminId.user());

        // 1. 普通保存租约 ORDINARY_EDIT_VERSION 与刷新 begin 事务互斥
        assertTrue(fileSchemaRefreshStore.beginOrdinaryTransform(taskDto, "2001"));
        FileSchemaRefreshStore.Operation opDdl = insertPendingRefreshOp(taskId, excelNodeId, "v-pub-1");
        assertFalse(fileSchemaRefreshStore.begin(opDdl, "2002", buildModelWithFields("b_col", "a_col")),
                "普通保存租约有效期间刷新 begin 必须互斥返回 false");
        assertTrue(fileSchemaRefreshStore.publishOrdinary(taskId, "2001", () -> {
            // 普通保存完成释放租约
        }));

        // 2. 刷新 begin 成功持围栏 → 运行期 publishRuntimeDdl 抢占将 RUNNING 置 SUPERSEDED + REFRESH_SUPERSEDED
        assertTrue(fileSchemaRefreshStore.begin(opDdl, "2002", buildModelWithFields("b_col", "a_col")));
        opDdl.setTransformId("2002");
        assertEquals(opDdl.getId(), seed.findTaskDoc(taskId).getString("fileModelRefreshOperation"));

        AtomicBoolean ddlExecuted = new AtomicBoolean(false);
        ReflectionTestUtils.invokeMethod(fileSchemaRefreshStore, "publishRuntimeDdl", taskId, (Runnable) () -> ddlExecuted.set(true));
        assertTrue(ddlExecuted.get());
        FileSchemaRefreshStore.Operation afterDdl = fileSchemaRefreshStore.find(opDdl.getId());
        assertEquals("SUPERSEDED", afterDdl.getState());
        assertEquals("REFRESH_SUPERSEDED", afterDdl.getErrorCode());
        assertEquals(2, seed.findTaskDoc(taskId).getInteger("fileModelPublishFence"),
                "publishOrdinary(1) + publishRuntimeDdl(1) 合计应推进 fence 至 2");
        assertNull(seed.findTaskDoc(taskId).get("fileModelRefreshOperation"));

        // 3. 正常发布 publish 原子递增 fileModelPublishFence、清围栏并经 HTTP /model 接口读回排序字段
        FileSchemaRefreshStore.Operation opOk = insertPendingRefreshOp(taskId, excelNodeId, "v-pub-1");
        MetadataInstancesDto unsortedModel = buildModelWithFields("z_col", "a_col");
        unsortedModel.getFields().get(0).setColumnPosition(2);
        unsortedModel.getFields().get(1).setColumnPosition(1);
        assertTrue(fileSchemaRefreshStore.begin(opOk, "2003", unsortedModel));
        opOk.setTransformId("2003");
        assertTrue(fileSchemaRefreshStore.publish(opOk, () -> unsortedModel));

        Document afterPub = seed.findTaskDoc(taskId);
        assertEquals(3, afterPub.getInteger("fileModelPublishFence"),
                "正常 publish 应再原子递增 fence 至 3");
        assertNull(afterPub.get("fileModelRefreshOperation"));

        HttpResponse<String> modelResp = httpGet(
                "/api/Task/" + taskId.toHexString() + "/nodes/" + excelNodeId + "/file-schema-refresh/" + opOk.getId() + "/model",
                adminId.bearerHeaders());
        assertEquals(200, modelResp.statusCode(), modelResp.body());
        JsonNode modelData = MAPPER.readTree(modelResp.body()).path("data");
        assertEquals("2003", modelData.path("modelVersion").asText());
        JsonNode fields = modelData.path("model").path("fields");
        assertEquals(2, fields.size());
        assertEquals("a_col", fields.get(0).path("field_name").asText(), "下载接口必须返回按 columnPosition 排序的字段: " + fields);
        assertEquals("z_col", fields.get(1).path("field_name").asText());
    }

    // ==================== TM-01.5-17 ====================

    @Test
    @DisplayName("TM-01.5-17 TM 代理网关 TaskPreviewService 路由契约与 tm-common DAG/PreviewTargetNode/MergeTableNode 模型保真")
    void tm01_5_17_shouldVerifyTaskPreviewProxyContractAndPreviewTargetNodeReplacement() throws Exception {
        // 1. ProxyController#call + RemoteCaller#callMethod 生产入参守卫：缺 className / 缺 method 精确拦截
        HttpResponse<String> missingClass = httpPostJson("/api/proxy/call",
                MAPPER.writeValueAsString(Map.of("method", "preview")), adminId.bearerHeaders());
        JsonNode missingClassJson = MAPPER.readTree(missingClass.body());
        assertTrue("Missing className".equals(missingClassJson.path("code").asText())
                        || missingClassJson.path("message").asText().contains("Missing className"),
                "缺 className 必须被 RemoteCaller 拦截: " + missingClass.body());

        HttpResponse<String> missingMethod = httpPostJson("/api/proxy/call",
                MAPPER.writeValueAsString(Map.of("className", "TaskPreviewService")), adminId.bearerHeaders());
        JsonNode missingMethodJson = MAPPER.readTree(missingMethod.body());
        assertTrue("Missing method".equals(missingMethodJson.path("code").asText())
                        || missingMethodJson.path("message").asText().contains("Missing method"),
                "缺 method 必须被 RemoteCaller 拦截: " + missingMethod.body());

        // 2. tm-common 真实 DAG/PreviewTargetNode/MergeTableNode 模型替换与 JSON 往返保真契约
        TableNode s1 = new TableNode();
        s1.setId("s1");
        s1.setConnectionId(srcConnId.toHexString());
        s1.setTableName("orders");
        MergeTableNode merge = new MergeTableNode();
        merge.setId("m1");
        merge.setMergeMode(MergeTableNode.MAIN_TABLE_FIRST_MERGE_MODE);
        merge.setConcurrentNum(1);
        TableNode t1 = new TableNode();
        t1.setId("t1");
        t1.setConnectionId(tgtConnId.toHexString());
        t1.setTableName("orders_merged");

        DAG dag = DAG.build(new Dag(List.of(new Edge("s1", "m1"), new Edge("m1", "t1")), List.of(s1, merge, t1)));
        PreviewTargetNode previewTarget = new PreviewTargetNode();
        previewTarget.setId("preview-tgt-" + shortTag());
        previewTarget.setName(PreviewTargetNode.class.getSimpleName());
        dag.replaceNode(t1, previewTarget);

        TaskDto previewTaskDto = new TaskDto();
        previewTaskDto.setId(new ObjectId());
        previewTaskDto.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        previewTaskDto.setDag(dag);
        String serializedTaskJson = JsonUtil.toJsonUseJackson(previewTaskDto);
        TaskDto roundTripped = JsonUtil.parseJsonUseJackson(serializedTaskJson, TaskDto.class);
        assertAll("tm-common DAG replaceNode 与 PreviewTargetNode/MergeTableNode 往返保真",
                () -> assertNotNull(roundTripped.getDag().getNode(previewTarget.getId())),
                () -> assertTrue(roundTripped.getDag().getNode(previewTarget.getId()) instanceof PreviewTargetNode),
                () -> assertNull(roundTripped.getDag().getNode("t1"), "原目标节点 t1 必须已被替换移除"),
                () -> assertEquals(List.of("m1"), roundTripped.getDag().getNode(previewTarget.getId()).predecessors()
                        .stream().map(n -> n.getId()).toList(), "替换后边拓扑必须完整连通 m1 -> previewTarget"),
                () -> assertEquals(MergeTableNode.MAIN_TABLE_FIRST_MERGE_MODE,
                        ((MergeTableNode) roundTripped.getDag().getNode("m1")).getMergeMode()),
                () -> assertEquals(1, ((MergeTableNode) roundTripped.getDag().getNode("m1")).getConcurrentNum())
        );

        // 3. 真实 POST /api/proxy/call 无 subscribeIds 路由至 GatewaySessionManager，校验参数透传与 DataMap 上下文注入
        // （仅薄记录 ServiceCaller 并返回静态响应，零伪造引擎内部业务执行，引擎侧业务归属 ENG-17.4）
        List<ServiceCaller> capturedCallers = new CopyOnWriteArrayList<>();
        registerGatewayEngineHandler((caller, cb) -> {
            capturedCallers.add(caller);
            cb.accept(Map.of("code", 0, "previewTargetId", previewTarget.getId()), null);
        });

        List<String> includeNodeIds = List.of("s1", "m1");
        JsonNode proxyResp = callProxy("TaskPreviewService", "preview", null, List.of(serializedTaskJson, includeNodeIds, 5));
        assertEquals("ok", proxyResp.path("code").asText(), proxyResp.toString());
        assertEquals(previewTarget.getId(), proxyResp.path("data").path("previewTargetId").asText());

        assertEquals(1, capturedCallers.size());
        ServiceCaller caller = capturedCallers.get(0);
        Object lastArg = caller.getArgs()[caller.getArgs().length - 1];
        assertAll("RemoteCaller 参数透传与自动追加登录上下文 DataMap 校验",
                () -> assertEquals("TaskPreviewService", caller.getClassName()),
                () -> assertEquals("preview", caller.getMethod()),
                () -> assertEquals(4, caller.getArgs().length, "原始 3 参 + 自动追加 1 个上下文 DataMap 应为 4 参"),
                () -> assertEquals(serializedTaskJson, caller.getArgs()[0]),
                () -> assertEquals(includeNodeIds, caller.getArgs()[1]),
                () -> assertEquals(5, ((Number) caller.getArgs()[2]).intValue()),
                () -> assertTrue(lastArg instanceof DataMap, "末参数必须为 RemoteCaller 注入的 DataMap: " + lastArg),
                () -> assertEquals(adminId.user().getUserId(), ((DataMap) lastArg).get("userId")),
                () -> assertEquals(adminId.user().getCustomerId(), ((DataMap) lastArg).get("customerId"))
        );
    }

    // ==================== TM-01.5-18 ====================

    @Test
    @DisplayName("TM-01.5-18 TM 代理网关 CatchDataService SubscribeMap 定向路由、上下文注入与成功/空值/CoreException 映射")
    void tm01_5_18_shouldExecuteCatchDataOpenStatusConsumeAndCloseContractViaProxy() throws Exception {
        String agentA = "agent-catch-a-" + shortTag();
        String agentB = "agent-catch-b-" + shortTag();
        seed.seedOnlineWorker(agentA, adminId.user());
        seed.seedOnlineWorker(agentB, adminId.user());
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("tm01518-catch"), TaskDto.STATUS_RUNNING, srcConnId, tgtConnId, List.of("orders"), adminId.user());
        String tid = taskId.toHexString();

        // 挂两个隔离 Agent 的薄协议回显桩（零引擎内存状态机，引擎侧 CatchDataService 实现归属 ENG-17.6），
        // 实证 ProxyController#call -> RemoteCaller -> EngineMessageExecutionServiceImpl#subscribeMap 定向路由与编码契约
        List<ServiceCaller> agentACallers = new CopyOnWriteArrayList<>();
        List<ServiceCaller> agentBCallers = new CopyOnWriteArrayList<>();
        registerEngineRpcHandler(agentA, (caller, cb) -> {
            agentACallers.add(caller);
            switch (caller.getMethod()) {
                case "openCatchData" -> cb.accept(true, null);
                case "getCatchDataStatus" -> cb.accept(Map.of("open", true, "cached", 2), null);
                case "getCatchData" -> cb.accept(null, null); // 验证 RemoteCaller 对 null 结果编码为 {}
                case "closeCatchData" -> cb.accept(null, new CoreException(90042, "catch-session-closed").data(Map.of("taskId", tid)));
                default -> cb.accept(null, new CoreException(90001, "unexpected method"));
            }
        });
        registerEngineRpcHandler(agentB, (caller, cb) -> {
            agentBCallers.add(caller);
            cb.accept(Map.of("routedTo", agentB), null);
        });

        String subA = "processId_" + agentA;
        String subB = "processId_" + agentB;

        // 1. 正常响应（Boolean / Map）定向路由至 agentA，严禁串流到 agentB
        JsonNode openResp = callProxy("CatchDataService", "openCatchData", List.of(subA), List.of(tid, 100L, 60L, "table=orders"));
        assertEquals("ok", openResp.path("code").asText());
        assertTrue(openResp.path("data").asBoolean(false));

        JsonNode statusResp = callProxy("CatchDataService", "getCatchDataStatus", List.of(subA), List.of(tid));
        assertEquals("ok", statusResp.path("code").asText());
        assertEquals(2, statusResp.path("data").path("cached").asInt());

        // 2. 引擎返回 null → RemoteCaller 编码为 code="ok" 且 data={}
        JsonNode nullResultResp = callProxy("CatchDataService", "getCatchData", List.of(subA), List.of(tid, 10, "table=orders"));
        assertEquals("ok", nullResultResp.path("code").asText());
        assertTrue(nullResultResp.path("data").isObject() && nullResultResp.path("data").isEmpty(),
                "RemoteCaller 对 null 返回值必须序列化为空 JSON 对象 {}: " + nullResultResp);

        // 3. 引擎抛 CoreException → RemoteCaller 精确透传 code、message 与 data
        JsonNode coreErrResp = callProxy("CatchDataService", "closeCatchData", List.of(subA), List.of(tid));
        assertAll("RemoteCaller CoreException 精确映射",
                () -> assertEquals("90042", coreErrResp.path("code").asText(), coreErrResp.toString()),
                () -> assertEquals("catch-session-closed", coreErrResp.path("message").asText()),
                () -> assertEquals(tid, coreErrResp.path("data").path("taskId").asText())
        );

        // 4. 定向隔离验证：agentB 全程 0 误收，发往 subB 时精准路由至 agentB
        assertTrue(agentBCallers.isEmpty(), "定向发往 agentA 的 CatchDataService 请求严禁误投至 agentB");
        JsonNode bResp = callProxy("CatchDataService", "getCatchDataStatus", List.of(subB), List.of(tid));
        assertEquals(agentB, bResp.path("data").path("routedTo").asText());
        assertEquals(1, agentBCallers.size());

        // 5. 校验 agentA 4 次调用的参数透传、subscribeIds 与自动追加的 DataMap(userId, customerId)
        assertEquals(List.of("openCatchData", "getCatchDataStatus", "getCatchData", "closeCatchData"),
                agentACallers.stream().map(ServiceCaller::getMethod).toList());
        ServiceCaller openCaller = agentACallers.get(0);
        Object openCtx = openCaller.getArgs()[openCaller.getArgs().length - 1];
        assertAll("openCatchData 参数数组与上下文透传",
                () -> assertEquals(Set.of(subA), openCaller.getSubscribeIds()),
                () -> assertEquals(tid, openCaller.getArgs()[0]),
                () -> assertEquals(100, ((Number) openCaller.getArgs()[1]).intValue()),
                () -> assertEquals(60, ((Number) openCaller.getArgs()[2]).intValue()),
                () -> assertEquals("table=orders", openCaller.getArgs()[3]),
                () -> assertTrue(openCtx instanceof DataMap dm
                        && adminId.user().getUserId().equals(dm.get("userId"))
                        && adminId.user().getCustomerId().equals(dm.get("customerId")))
        );
    }

    // ==================== 内部辅助方法 ====================

    private JsonNode getTaskConsoleWithLang(String taskId, String type, String langCookie) throws Exception {
        StringBuilder url = new StringBuilder("/api/task-console?taskId=").append(taskId);
        if (type != null) {
            url.append("&type=").append(type);
        }
        Map<String, String> headers = new LinkedHashMap<>(adminId.bearerHeaders());
        headers.put("Cookie", "lang=" + langCookie);
        HttpResponse<String> resp = httpGet(url.toString(), headers);
        assertEquals(200, resp.statusCode(), resp.body());
        return MAPPER.readTree(resp.body());
    }

    private JsonNode postRelations(Map<String, Object> body) throws Exception {
        HttpResponse<String> resp = httpPostJson("/api/task-console/relations", MAPPER.writeValueAsString(body), adminId.bearerHeaders());
        assertEquals(200, resp.statusCode(), resp.body());
        return MAPPER.readTree(resp.body());
    }

    private JsonNode postMockData(String taskId, String jsNodeId, String tableName, int rows, String sql) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("taskId", taskId);
        body.put("jsNodeId", jsNodeId);
        if (tableName != null) {
            body.put("tableName", tableName);
        }
        body.put("rows", rows);
        if (sql != null) {
            body.put("sql", sql);
        }
        HttpResponse<String> resp = httpPostJson("/api/Task/migrate-js/mock-data", MAPPER.writeValueAsString(body), adminId.bearerHeaders());
        assertEquals(200, resp.statusCode(), resp.body());
        return MAPPER.readTree(resp.body());
    }

    private JsonNode getLegacyTestRunResult(String taskId, String jsNodeId, long version) throws Exception {
        HttpResponse<String> resp = httpGet(
                "/api/Task/migrate-js/get-result?taskId=" + taskId + "&jsNodeId=" + jsNodeId + "&version=" + version,
                adminId.bearerHeaders());
        assertEquals(200, resp.statusCode(), resp.body());
        return MAPPER.readTree(resp.body());
    }

    private HttpResponse<String> postFileRefresh(ObjectId taskId, String nodeId, String requestId, String expectedEditVersion) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("requestId", requestId);
        body.put("expectedEditVersion", expectedEditVersion);
        return httpPostJson(
                "/api/Task/" + taskId.toHexString() + "/nodes/" + nodeId + "/file-schema-refresh",
                MAPPER.writeValueAsString(body),
                adminId.bearerHeaders());
    }

    private void assertRefreshError(ObjectId taskId, String nodeId, String reqId, String editVer, int expectedHttp, String expectedCode) throws Exception {
        HttpResponse<String> resp = postFileRefresh(taskId, nodeId, reqId, editVer);
        assertEquals(expectedHttp, resp.statusCode(), "预期 HTTP " + expectedHttp + ", 实际: " + resp.body());
        assertEquals(expectedCode, MAPPER.readTree(resp.body()).path("code").asText(), resp.body());
    }

    private JsonNode callProxy(String className, String method, List<String> subscribeIds, List<Object> args) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("className", className);
        body.put("method", method);
        if (subscribeIds != null && !subscribeIds.isEmpty()) {
            body.put("subscribeIds", subscribeIds);
        }
        body.put("args", args);
        HttpResponse<String> resp = httpPostJson("/api/proxy/call", MAPPER.writeValueAsString(body), adminId.bearerHeaders());
        assertEquals(200, resp.statusCode(), resp.body());
        return MAPPER.readTree(resp.body());
    }

    private ObjectId seedMongoCollectionMetadata(String colName) {
        String uri = currentTestDatabaseUri();
        return (ObjectId) seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, new Document()
                .append("original_name", colName)
                .append("name", colName)
                .append("meta_type", "collection")
                .append("qualified_name", "C_MONGO_" + colName)
                .append("source", new Document("_id", srcConnId.toHexString())
                        .append("database_type", "mongodb")
                        .append("database_uri", uri)
                        .append("database_name", mongoTemplate.getDb().getName()))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
    }

    private String currentTestDatabaseUri() {
        return MongoTestGate.withDatabase(MongoTestGate.requireMongoUri(), mongoTemplate.getDb().getName());
    }

    private ObjectId seedConnectionWithCapabilities(String prefix, String dbType, List<String> capIds) {
        String pdkHash = "hash-" + shortTag();
        List<Document> caps = capIds.stream().map(id -> new Document("_id", id).append("id", id)).toList();
        seed.seedRawBson(TmTestData.COLL_DATABASE_TYPES, new Document()
                .append("pdkId", "pdk-" + shortTag())
                .append("pdkHash", pdkHash)
                .append("pdkType", "pdk")
                .append("pdkAPIBuildNumber", 1)
                .append("type", dbType)
                .append("name", dbType)
                .append("scope", "public")
                .append("is_deleted", false)
                .append("properties", "{\"connection\":{\"properties\":{}}}")
                .append("capabilities", caps)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date()));
        ObjectId connId = seed.seedConnection(seed.uniqueName(prefix), dbType, pdkHash, Map.of(), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(connId)),
                Update.update("capabilities", caps), TmTestData.COLL_CONNECTIONS);
        return connId;
    }

    private ObjectId seedSyncJsTask(String name, ObjectId sourceConn, String tableName, String jsNodeId, String agentId) {
        String srcId = "s-" + shortTag();
        String tgtId = "t-" + shortTag();
        return seed.seedTask(new Document()
                .append("name", name)
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("agentId", agentId)
                .append("dag", new Document("nodes", List.of(
                        new Document("id", srcId).append("type", "table").append("name", tableName)
                                .append("connectionId", sourceConn.toHexString()).append("tableName", tableName),
                        new Document("id", jsNodeId).append("type", "js_processor").append("name", "js-node")
                                .append("script", "function process(r){ return r; }"),
                        new Document("id", tgtId).append("type", "table").append("name", tableName + "_out")
                                .append("connectionId", tgtConnId.toHexString()).append("tableName", tableName + "_out")))
                        .append("edges", List.of(
                                new Document("source", srcId).append("target", jsNodeId),
                                new Document("source", jsNodeId).append("target", tgtId))))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
    }

    private ObjectId seedMigrateJsTask(String name, String jsNodeId, String testTaskId, String transformTaskId, boolean withUpstreamUnknown) {
        String srcId = "m-src-" + shortTag();
        String tgtId = "m-tgt-" + shortTag();
        List<Document> nodes = new ArrayList<>();
        List<Document> edges = new ArrayList<>();
        nodes.add(new Document("id", srcId).append("type", "database").append("name", "src")
                .append("connectionId", srcConnId.toHexString()).append("tableNames", List.of("orders")));
        if (withUpstreamUnknown) {
            String unkId = "m-unk-" + shortTag();
            nodes.add(new Document("id", unkId).append("type", "future_unknown_testrun_node").append("name", "future-node"));
            edges.add(new Document("source", srcId).append("target", unkId));
            edges.add(new Document("source", unkId).append("target", jsNodeId));
        } else {
            edges.add(new Document("source", srcId).append("target", jsNodeId));
        }
        nodes.add(new Document("id", jsNodeId).append("type", "migrate_js_processor").append("name", "js-node")
                .append("script", "function process(r){ return r; }"));
        nodes.add(new Document("id", tgtId).append("type", "database").append("name", "tgt")
                .append("connectionId", tgtConnId.toHexString()));
        edges.add(new Document("source", jsNodeId).append("target", tgtId));

        return seed.seedTask(new Document()
                .append("name", name)
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("transformed", false)
                .append("testTaskId", testTaskId)
                .append("transformTaskId", transformTaskId)
                .append("dag", new Document("nodes", nodes).append("edges", edges))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
    }

    private ObjectId seedLogCollectorTask(String name, String status, boolean deleted, String sourceConnId) {
        String lcId = "lc-" + shortTag();
        String tgtId = "lc-tgt-" + shortTag();
        return seed.seedTask(new Document()
                .append("name", name)
                .append("syncType", TaskDto.SYNC_TYPE_LOG_COLLECTOR)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", status)
                .append("is_deleted", deleted)
                .append("startTime", new Date())
                .append("dag", new Document("nodes", List.of(
                        new Document("id", lcId).append("type", NodeEnum.logCollector.name()).append("name", "collector")
                                .append("connectionIds", List.of(sourceConnId)),
                        new Document("id", tgtId).append("type", NodeEnum.hazelcastIMDG.name()).append("name", "imdg")))
                        .append("edges", List.of(new Document("source", lcId).append("target", tgtId))))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
    }

    private ObjectId seedFileSourceTask(String name, String editVersion, String excelNodeId, String mysqlNodeId, String emptyCsvNodeId, String tgtNodeId) {
        List<Document> nodes = new ArrayList<>();
        List<Document> edges = new ArrayList<>();
        nodes.add(new Document("id", excelNodeId).append("type", "table").append("name", "orders.xlsx")
                .append("databaseType", "excel").append("connectionId", srcConnId.toHexString())
                .append("tableName", "orders_sheet").append("nodeConfig", new Document("includePattern", "*.xlsx")));
        edges.add(new Document("source", excelNodeId).append("target", tgtNodeId));
        if (mysqlNodeId != null) {
            nodes.add(new Document("id", mysqlNodeId).append("type", "table").append("name", "mysql_tbl")
                    .append("databaseType", "Mysql").append("connectionId", srcConnId.toHexString()).append("tableName", "orders"));
            edges.add(new Document("source", mysqlNodeId).append("target", tgtNodeId));
        }
        if (emptyCsvNodeId != null) {
            nodes.add(new Document("id", emptyCsvNodeId).append("type", "table").append("name", "empty.csv")
                    .append("databaseType", "csv").append("connectionId", srcConnId.toHexString()).append("tableName", ""));
            edges.add(new Document("source", emptyCsvNodeId).append("target", tgtNodeId));
        }
        nodes.add(new Document("id", tgtNodeId).append("type", "table").append("name", "out_tbl")
                .append("databaseType", "Mysql").append("connectionId", tgtConnId.toHexString()).append("tableName", "out_tbl"));

        return seed.seedTask(new Document()
                .append("name", name)
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("editVersion", editVersion)
                .append("transformed", true)
                .append("dag", new Document("nodes", nodes).append("edges", edges))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
    }

    private FileSchemaRefreshStore.Operation insertPendingRefreshOp(ObjectId taskId, String nodeId, String editVersion) {
        TaskDto task = taskService.findById(taskId, adminId.user());
        TableNode node = (TableNode) task.getDag().getNode(nodeId);
        FileSchemaRefreshStore.Operation op = new FileSchemaRefreshStore.Operation();
        op.setId(UUID.randomUUID().toString());
        op.setTaskId(taskId);
        op.setNodeId(nodeId);
        op.setRequestId("req-" + shortTag());
        op.setEditVersion(editVersion);
        op.setInputFingerprint(FileSchemaRefreshStore.inputFingerprint(node));
        op.setState("PENDING");
        op.setDeadline(Date.from(Instant.now().plusSeconds(90)));
        refreshOpIdsToClean.add(op.getId());
        return fileSchemaRefreshStore.insert(op);
    }

    private static MetadataInstancesDto buildModelWithFields(String... fieldNames) {
        MetadataInstancesDto dto = new MetadataInstancesDto();
        dto.setName("orders_sheet");
        dto.setOriginalName("orders_sheet");
        List<Field> fields = new ArrayList<>();
        int idx = 1;
        for (String name : fieldNames) {
            Field f = new Field();
            f.setFieldName(name);
            f.setOriginalFieldName(name);
            f.setColumnPosition(idx++);
            fields.add(f);
        }
        dto.setFields(fields);
        return dto;
    }

    private static String validDiscoveryJson(String opId, String taskId, String nodeId, String fieldName) {
        return JsonUtil.toJsonUseJackson(
                new FileSchemaRefreshService.Discovery(opId, taskId, nodeId, buildModelWithFields(fieldName)));
    }

    private static TaskDagCheckLog buildCheckLog(String taskId, String nodeId, Level grade, String content) {
        TaskDagCheckLog log = TaskDagCheckLog.builder()
                .taskId(taskId)
                .nodeId(nodeId)
                .checkType(DagOutputTemplateEnum.SOURCE_SETTING_CHECK.name())
                .grade(grade)
                .log(content)
                .build();
        log.setCreateAt(new Date());
        return log;
    }

    private static List<String> extractIds(JsonNode arrayNode) {
        List<String> ids = new ArrayList<>();
        if (arrayNode != null && arrayNode.isArray()) {
            arrayNode.forEach(item -> ids.add(item.path("id").asText()));
        }
        return ids;
    }

    private void pointProxyPortToLocalTm() {
        setProxyPortProperty(String.valueOf(localPort));
    }

    private void setProxyPortProperty(String port) {
        if (!proxyPortCaptured) {
            previousProxyPortProp = CommonUtils.getProperty("tapdata_proxy_server_port");
            proxyPortCaptured = true;
        }
        CommonUtils.setProperty("tapdata_proxy_server_port", port);
    }

    private SubscribeMap resolveEngineSubscribeMap() {
        EngineMessageExecutionService exec = InstanceFactory.instance(EngineMessageExecutionService.class, true);
        if (exec instanceof EngineMessageExecutionServiceImpl impl) {
            return (SubscribeMap) ReflectionTestUtils.getField(impl, "subscribeMap");
        }
        return null;
    }

    private GatewaySessionManager resolveGatewaySessionManager() {
        EngineMessageExecutionService exec = InstanceFactory.instance(EngineMessageExecutionService.class, true);
        if (exec instanceof EngineMessageExecutionServiceImpl impl) {
            return (GatewaySessionManager) ReflectionTestUtils.getField(impl, "gatewaySessionManager");
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    private void registerEngineRpcHandler(String agentId, BiConsumer<ServiceCaller, BiConsumer<Object, Throwable>> handler) {
        SubscribeMap subscribeMap = resolveEngineSubscribeMap();
        assertNotNull(subscribeMap, "TM 上下文中的 EngineMessageExecutionServiceImpl 必须包含 SubscribeMap");
        EngineSessionHandler session = createMockEngineSession(handler);
        String key = "processId_" + agentId;
        subscribeMap.getSubscribeIdSessionMap().put(key, new ArrayList<>(List.of(session)));
        if (!registeredSubscribeKeys.contains(key)) {
            registeredSubscribeKeys.add(key);
        }
    }

    @SuppressWarnings("unchecked")
    private void registerGatewayEngineHandler(BiConsumer<ServiceCaller, BiConsumer<Object, Throwable>> handler) {
        GatewaySessionManager gsm = resolveGatewaySessionManager();
        assertNotNull(gsm, "TM 上下文中的 EngineMessageExecutionServiceImpl 必须包含 GatewaySessionManager");
        if (!gatewayHandlersCaptured) {
            previousGatewayHandlers = new HashMap<>(gsm.getUserIdGatewaySessionHandlerMap());
            gatewayHandlersCaptured = true;
        }
        gsm.getUserIdGatewaySessionHandlerMap().clear();
        gsm.getUserIdGatewaySessionHandlerMap().put("it-gw-engine-" + shortTag(), createMockEngineSession(handler));
    }

    @SuppressWarnings("unchecked")
    private static EngineSessionHandler createMockEngineSession(BiConsumer<ServiceCaller, BiConsumer<Object, Throwable>> handler) {
        EngineSessionHandler session = mock(EngineSessionHandler.class);
        when(session.handleServiceCaller(any(ServiceCaller.class), any())).thenAnswer(inv -> {
            ServiceCaller caller = inv.getArgument(0);
            BiConsumer<Object, Throwable> cb = inv.getArgument(1);
            handler.accept(caller, cb);
            return true;
        });
        return session;
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
