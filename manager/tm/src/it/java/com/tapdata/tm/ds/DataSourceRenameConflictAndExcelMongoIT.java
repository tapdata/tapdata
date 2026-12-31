package com.tapdata.tm.ds;

import cn.hutool.core.date.DateUtil;
import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.task.dto.ImportModeEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.discovery.service.DefaultDataDirectoryService;
import com.tapdata.tm.ds.dto.BatchUpdateAgentSettingsRequest;
import com.tapdata.tm.ds.dto.ConnectionAgentCheckRequest;
import com.tapdata.tm.ds.dto.ConnectionAgentConflictReport;
import com.tapdata.tm.ds.dto.ConnectionTaskAgentRequest;
import com.tapdata.tm.ds.dto.ConnectionTaskAgentResult;
import com.tapdata.tm.ds.entity.DataSourceEntity;
import com.tapdata.tm.ds.exception.ConnectionAgentConflictException;
import com.tapdata.tm.ds.service.impl.ConnectionAgentConflictService;
import com.tapdata.tm.ds.service.impl.DataSourceServiceImpl;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.task.service.LogCollectorService;
import com.tapdata.tm.task.service.TaskScheduleService;
import com.tapdata.tm.task.service.TaskService;
import io.tapdata.testsupport.util.ItAssertions;
import org.apache.poi.ss.usermodel.WorkbookFactory;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.ByteArrayInputStream;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tapdata.tm.ds.DataSourceItFixture.COLL_METADATA_DEFINITION;
import static com.tapdata.tm.ds.DataSourceItFixture.browserHeaders;
import static com.tapdata.tm.ds.DataSourceItFixture.parseJson;
import static com.tapdata.tm.ds.DataSourceItFixture.seedAgentGroup;
import static com.tapdata.tm.ds.DataSourceItFixture.seedBrowserToken;
import static com.tapdata.tm.ds.DataSourceItFixture.seedDatabaseMeta;
import static com.tapdata.tm.ds.DataSourceItFixture.seedPdkDefinition;
import static com.tapdata.tm.ds.DataSourceItFixture.shortTag;
import static com.tapdata.tm.ds.DataSourceItFixture.toJson;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TM-06.3（tapdata/tapdata-baseit#33，PR 改动触发，14 条原子用例）：
 * 连接改名联动、批量改 Agent 策略冲突检测（含游标分页、五态 blockedReason、hiddenCount 与乐观锁 CAS）
 * 以及混合 JDBC/Mongo Excel 导出与全模式导入回环。
 */
@Tag("tm-l1")
@DisplayName("TM-06.3 改名联动、批量改 Agent 策略冲突检测与 Excel 导入导出（L1 真 Mongo）")
class DataSourceRenameConflictAndExcelMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private DataSourceServiceImpl dataSourceService;

    @Autowired
    private ConnectionAgentConflictService conflictService;

    @Autowired
    private TaskService taskService;

    @Autowired
    private TaskScheduleService taskScheduleService;

    @Autowired
    private com.tapdata.tm.inspect.service.InspectService inspectService;

    private MultiTenantAuthFixture.Identity adminA;
    private MultiTenantAuthFixture.Identity adminB;
    private String browserTokenA;
    private String mysqlType;
    private String mysqlPdkHash;
    private String mongoType;
    private String mongoPdkHash;
    private String agentA;
    private String agentB;
    private String agentC;

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        String tag = shortTag();
        adminA = auth.admin("tm063a-" + tag);
        adminB = auth.admin("tm063b-" + tag);
        browserTokenA = seedBrowserToken(seed, adminA.user());

        mysqlType = "ItMysql63_" + tag;
        mysqlPdkHash = "pdk-mysql63-" + tag;
        seedPdkDefinition(seed, "it-mysql63-" + tag, mysqlPdkHash, mysqlType, "MySQL63 " + tag,
                DataSourceItFixture.defaultMysqlProperties(), null, adminA.user());

        mongoType = "mongodb";
        mongoPdkHash = "pdk-mongo63-" + tag;
        seedPdkDefinition(seed, "it-mongo63-" + tag, mongoPdkHash, mongoType, "Mongo63 " + tag,
                DataSourceItFixture.defaultMongoProperties(), null, adminA.user());

        agentA = "agent-a-" + tag;
        agentB = "agent-b-" + tag;
        agentC = "agent-c-" + tag;
        seed.seedOnlineWorker(agentA, adminA.user());
        seed.seedOnlineWorker(agentB, adminA.user());
        seed.seedOnlineWorker(agentC, adminA.user());
    }

    @AfterEach
    void tearDownSideEffects() {
        DataSourceItFixture.cleanupUserSideEffects(mongoTemplate, adminA, adminB);
    }

    // ==================== TM-04-09 ====================

    @Test
    @DisplayName("TM-04-09 改名联动 MetadataInstances、批量改策略 hiddenCount 置 invalid 与挖掘运行中禁改外存")
    void tm04_09_shouldSyncMetadataOnRenameReportHiddenCountBatchInvalidateAndBlockExternalStorageChange() {
        // 1. 改名同步 MetadataInstances
        String origName = "RenameMeta_" + shortTag();
        String newName = "RenameMetaNew_" + shortTag();
        ObjectId connId = createMysql(origName, agentA);
        ObjectId dbMetaId = seedDatabaseMeta(seed, connId, origName, mysqlType, mysqlPdkHash, "v1", adminA.user());

        JsonNode renameResp = parseJson(httpPatchJson("/api/Connections",
                toJson(Map.of("id", connId.toHexString(), "name", newName)),
                browserHeaders(browserTokenA)).body());
        assertEquals("ok", renameResp.path("code").asText(), renameResp.toString());
        Document metaAfter = seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, dbMetaId);
        assertEquals(newName, metaAfter.getString("original_name"));
        assertEquals(newName, metaAfter.get("source", Document.class).getString("name"));

        // 2. 冲突检测含越权隐匿数 hiddenCount
        ObjectId peerConn = createMysql("Peer0409_" + shortTag(), null);
        ObjectId hiddenTaskId = seedTaskWithManualAgent("hidden-task-" + shortTag(), TaskDto.STATUS_STOP, connId, peerConn, agentA);
        ObjectId visibleTaskId = seedTaskWithManualAgent("visible-task-" + shortTag(), TaskDto.STATUS_STOP, connId, peerConn, agentA);

        ConnectionAgentConflictService scopedConflict = newScopedConflictService(
                Set.of(hiddenTaskId.toHexString()), Set.of(), Set.of());
        Map<String, DataSourceConnectionDto> overrides = Map.of(connId.toHexString(), proposedManual(connId, newName, agentB));
        ConnectionAgentConflictReport report = scopedConflict.findConflicts(overrides, adminA.user(), 0, 20);
        assertAll("冲突检测准确统计 hiddenCount 与可见冲突",
                () -> assertTrue(report.isHasConflicts()),
                () -> assertEquals(1L, report.getHiddenCount(), "无权查看任务必须计入 hiddenCount"),
                () -> assertEquals(1L, report.getTotal()),
                () -> assertEquals(visibleTaskId.toHexString(), report.getItems().get(0).getId())
        );

        // 3. 用乐观锁改掉全部冲突任务策略后，批量改连接策略成功并将连接置 invalid
        Date rev1 = seed.findTaskDoc(hiddenTaskId).getDate("last_updated");
        Date rev2 = seed.findTaskDoc(visibleTaskId).getDate("last_updated");
        ConnectionTaskAgentRequest fixReq = new ConnectionTaskAgentRequest();
        fixReq.setConnectionIds(List.of(connId.toHexString()));
        fixReq.setSettings(manualSettings(agentB));
        fixReq.setTaskSettings(autoSettings());
        fixReq.setTaskEdits(List.of(taskEdit(hiddenTaskId, rev1.getTime()), taskEdit(visibleTaskId, rev2.getTime())));
        JsonNode fixResp = parseJson(httpPostJson("/api/Connections/agent-settings-conflicts/tasks",
                toJson(fixReq), browserHeaders(browserTokenA)).body());
        assertEquals("ok", fixResp.path("code").asText(), fixResp.toString());
        assertEquals(2, fixResp.path("data").path("updatedTaskIds").size());

        BatchUpdateAgentSettingsRequest batchReq = new BatchUpdateAgentSettingsRequest();
        batchReq.setRequestId("req-0409");
        batchReq.setConnectionIds(List.of(connId.toHexString()));
        batchReq.setSettings(manualSettings(agentB));
        JsonNode batchResp = parseJson(httpPatchJson("/api/Connections/batch-agent-settings",
                toJson(batchReq), browserHeaders(browserTokenA)).body());
        assertEquals("ok", batchResp.path("code").asText(), batchResp.toString());
        assertEquals(DataSourceEntity.STATUS_INVALID, seed.findDocById(TmTestData.COLL_CONNECTIONS, connId).getString("status"));

        // 4. 挖掘运行中禁改外存 -> LogCollect.ExternalStorageUpdateError（OSS 额外验证真实拒抛入口并验证 checkUpdateConfig=false 分支）
        ObjectId ext1 = seed.seedExternalStorage("ext1-" + shortTag(), "mongodb", "mongodb://127.0.0.1:27017/e1", true, adminA.user());
        ObjectId ext2 = seed.seedExternalStorage("ext2-" + shortTag(), "mongodb", "mongodb://127.0.0.1:27017/e2", false, adminA.user());
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", connId),
                new Document("$set", new Document("shareCdcEnable", true).append("shareCDCExternalStorageId", ext1.toHexString())));

        Map<String, Object> changeExtPatch = new LinkedHashMap<>();
        changeExtPatch.put("id", connId.toHexString());
        changeExtPatch.put("name", newName);
        changeExtPatch.put("shareCdcEnable", true);
        changeExtPatch.put("shareCDCExternalStorageId", ext2.toHexString());

        if (isEnterpriseRuntime()) {
            seedRunningLogCollector(connId);
            JsonNode extBlocked = parseJson(httpPatchJson("/api/Connections", toJson(changeExtPatch), browserHeaders(browserTokenA)).body());
            assertEquals("LogCollect.ExternalStorageUpdateError", extBlocked.path("code").asText(), extBlocked.toString());
        } else {
            // OSS 原生 LogCollectorServiceImpl 必被触发并抛 TapOssNonSupportFunctionException
            JsonNode ossResp = parseJson(httpPatchJson("/api/Connections", toJson(changeExtPatch), browserHeaders(browserTokenA)).body());
            assertEquals("TapOssNonSupportFunctionException", ossResp.path("code").asText(), ossResp.toString());
            assertEquals(ext1.toHexString(), seed.findDocById(TmTestData.COLL_CONNECTIONS, connId).getString("shareCDCExternalStorageId"));

            // 模拟 checkUpdateConfig=false 验证 DataSourceServiceImpl 精确抛 LogCollect.ExternalStorageUpdateError
            Object origLc = ReflectionTestUtils.getField(dataSourceService, "logCollectorService");
            LogCollectorService blockingLc = mock(LogCollectorService.class);
            when(blockingLc.checkUpdateConfig(anyString(), any())).thenReturn(false);
            ReflectionTestUtils.setField(dataSourceService, "logCollectorService", blockingLc);
            try {
                JsonNode extBlocked = parseJson(httpPatchJson("/api/Connections", toJson(changeExtPatch), browserHeaders(browserTokenA)).body());
                assertEquals("LogCollect.ExternalStorageUpdateError", extBlocked.path("code").asText(), extBlocked.toString());
                assertEquals(ext1.toHexString(), seed.findDocById(TmTestData.COLL_CONNECTIONS, connId).getString("shareCDCExternalStorageId"));
            } finally {
                ReflectionTestUtils.setField(dataSourceService, "logCollectorService", origLc);
            }
        }
    }

    // ==================== TM-04-10 ====================

    @Test
    @DisplayName("TM-04-10 数据源 Excel 导出/导入回环（copy/replace/cancel）与非法文件/损坏流拦截")
    void tm04_10_shouldRoundTripMixedJdbcAndMongoExcelAndRejectInvalidFormatOrCorruptStream() throws Exception {
        String jdbcName = "ExcelJdbc_" + shortTag();
        String mongoName = "ExcelMongo_" + shortTag();
        ObjectId jdbcId = createMysql(jdbcName, null);
        ObjectId mongoId = createMongo(mongoName, "mongodb://exu:ExPwd#10@10.3.0.10:27017/exdb");

        // 1. 混合 JDBC + Mongo 真实 HTTP 导出 .xlsx
        HttpResponse<byte[]> exportResp = httpGetBytes(
                "/api/Connections/batch/load?connectionId=" + jdbcId.toHexString() + "&connectionId=" + mongoId.toHexString(),
                browserHeaders(browserTokenA));
        assertEquals(200, exportResp.statusCode());
        byte[] xlsxBytes = exportResp.body();
        assertTrue(xlsxBytes.length > 0);
        try (var wb = WorkbookFactory.create(new ByteArrayInputStream(xlsxBytes))) {
            assertNotNull(wb.getSheet("JDBC"), "导出工作簿必须含 JDBC 表");
            assertNotNull(wb.getSheet("Mongo"), "导出工作簿必须含 Mongo 表");
        }

        // 2. cancel_import 同名拦截 -> Datasource.RepeatName
        JsonNode cancelResp = parseJson(httpPostMultipart("/api/Connections/batch/import", "file", "mix.xlsx",
                xlsxBytes, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                Map.of("importMode", "cancel_import"), browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.RepeatName", cancelResp.path("code").asText(), cancelResp.toString());

        // 3. import_as_copy 回环导入 -> 自动追加 _import 后缀新建副本
        JsonNode copyResp = parseJson(httpPostMultipart("/api/Connections/batch/import", "file", "mix.xlsx",
                xlsxBytes, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                Map.of("importMode", "import_as_copy"), browserHeaders(browserTokenA)).body());
        assertEquals("ok", copyResp.path("code").asText(), copyResp.toString());
        assertTrue(mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS)
                .countDocuments(new Document("name", jdbcName + "_import").append("customId", adminA.tenantId())) >= 1);
        assertTrue(mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS)
                .countDocuments(new Document("name", mongoName + "_import").append("customId", adminA.tenantId())) >= 1);

        // 4. replace 回环导入 -> 原连接保留 ID 成功覆写
        JsonNode replaceResp = parseJson(httpPostMultipart("/api/Connections/batch/import", "file", "mix.xlsx",
                xlsxBytes, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                Map.of("importMode", "replace"), browserHeaders(browserTokenA)).body());
        assertEquals("ok", replaceResp.path("code").asText(), replaceResp.toString());

        // 5. 非 .xlsx 文件 -> Connection.ImportFormatError
        JsonNode badFormat = parseJson(httpPostMultipart("/api/Connections/batch/import", "file", "bad.csv",
                "a,b,c".getBytes(StandardCharsets.UTF_8), "text/csv",
                Map.of("importMode", "import_as_copy"), browserHeaders(browserTokenA)).body());
        assertEquals("Connection.ImportFormatError", badFormat.path("code").asText(), badFormat.toString());

        // 6. 损坏 .xlsx 二进制流 -> Connection.Import.Error
        JsonNode corruptResp = parseJson(httpPostMultipart("/api/Connections/batch/import", "file", "corrupt.xlsx",
                "not-a-valid-zip-xlsx-stream".getBytes(StandardCharsets.UTF_8), "application/octet-stream",
                Map.of("importMode", "import_as_copy"), browserHeaders(browserTokenA)).body());
        assertEquals("Connection.Import.Error", corruptResp.path("code").asText(), corruptResp.toString());
    }

    // ==================== TM-06.3-01 ====================

    @Test
    @DisplayName("TM-06.3-01 连接改名联动默认数据目录与未改名短路保护")
    void tm06_3_01_shouldUpdateDirectoryOnRenameAndSkipDirectoryUpdateWhenNameUnchanged() {
        String initName = "DirSync_" + shortTag();
        ObjectId connId = createMysql(initName, null);
        ObjectId dbMetaId = seedDatabaseMeta(seed, connId, initName, mysqlType, mysqlPdkHash, "v1", adminA.user());

        Object origDirSvc = ReflectionTestUtils.getField(dataSourceService, "defaultDataDirectoryService");
        DefaultDataDirectoryService realDirSvc = (DefaultDataDirectoryService) origDirSvc;
        AtomicInteger dirUpdateCalls = new AtomicInteger(0);
        DefaultDataDirectoryService spyDirSvc = mock(DefaultDataDirectoryService.class, delegatesTo(realDirSvc));
        doAnswer(inv -> {
            dirUpdateCalls.incrementAndGet();
            realDirSvc.updateConnection(inv.getArgument(0), inv.getArgument(1));
            return null;
        }).when(spyDirSvc).updateConnection(any(DataSourceConnectionDto.class), any(UserDetail.class));

        ReflectionTestUtils.setField(dataSourceService, "defaultDataDirectoryService", spyDirSvc);
        try {
            // 1. 未改名编辑（oldName == null）：同步元数据但不触发 defaultDataDirectoryService.updateConnection
            JsonNode sameNameResp = parseJson(httpPatchJson("/api/Connections",
                    toJson(Map.of("id", connId.toHexString(), "name", initName, "description", "updated-desc")),
                    browserHeaders(browserTokenA)).body());
            assertEquals("ok", sameNameResp.path("code").asText(), sameNameResp.toString());
            assertEquals(0, dirUpdateCalls.get(), "未改名不得触发 defaultDataDirectoryService.updateConnection");

            // 2. 改名编辑：同时更新 database 元数据并触发 defaultDataDirectoryService.updateConnection
            String renamed = "DirSyncRenamed_" + shortTag();
            JsonNode renamedResp = parseJson(httpPatchJson("/api/Connections",
                    toJson(Map.of("id", connId.toHexString(), "name", renamed)),
                    browserHeaders(browserTokenA)).body());
            assertEquals("ok", renamedResp.path("code").asText(), renamedResp.toString());

            Document meta = seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, dbMetaId);
            Document dir = mongoTemplate.getCollection(COLL_METADATA_DEFINITION)
                    .find(new Document("item_type", "default").append("linkId", connId.toHexString())).first();
            assertAll("改名同步元数据与默认目录",
                    () -> assertEquals(1, dirUpdateCalls.get()),
                    () -> assertEquals(renamed, meta.getString("original_name")),
                    () -> assertEquals(renamed, meta.get("source", Document.class).getString("name")),
                    () -> assertNotNull(dir),
                    () -> assertTrue(dir.getString("value").contains(renamed))
            );
        } finally {
            ReflectionTestUtils.setField(dataSourceService, "defaultDataDirectoryService", origDirSvc);
        }
    }

    // ==================== TM-06.3-02 ====================

    @Test
    @DisplayName("TM-06.3-02 POST /api/Connections/agent-settings-conflicts 分页/批量参数校验与无变更短路")
    void tm06_3_02_shouldValidateConflictPaginationBatchArgsAndShortCircuitWhenUnchanged() {
        ObjectId connId = createMysql("ShortCircuit_" + shortTag(), agentA);

        // 1. skip<0、limit<1、limit>100 -> IllegalArgument
        for (int[] badPage : List.of(new int[]{-1, 20}, new int[]{0, 0}, new int[]{0, 101})) {
            ConnectionAgentCheckRequest req = checkRequest(List.of(connId.toHexString()), manualSettings(agentB), badPage[0], badPage[1]);
            JsonNode resp = parseJson(httpPostJson("/api/Connections/agent-settings-conflicts", toJson(req), browserHeaders(browserTokenA)).body());
            assertEquals("IllegalArgument", resp.path("code").asText(), "非法分页必须拦截: " + resp);
        }

        // 2. connectionIds 为空 / 超 100 / 含空白 / 重复 / 非法 ObjectId -> IllegalArgument
        List<String> over100 = new ArrayList<>();
        for (int i = 0; i < 101; i++) {
            over100.add(new ObjectId().toHexString());
        }
        List<List<String>> badIdLists = List.of(
                List.of(),
                over100,
                List.of("   "),
                List.of(connId.toHexString(), connId.toHexString()),
                List.of("not-an-object-id")
        );
        for (List<String> ids : badIdLists) {
            ConnectionAgentCheckRequest req = checkRequest(ids, manualSettings(agentB), 0, 20);
            JsonNode resp = parseJson(httpPostJson("/api/Connections/agent-settings-conflicts", toJson(req), browserHeaders(browserTokenA)).body());
            assertEquals("IllegalArgument", resp.path("code").asText(), "非法 connectionIds 必须拦截: " + resp);
        }

        // 3a. 平台自动分配连接策略一致 -> 无变更短路返回 hasConflicts=false 不扫描任务
        ObjectId autoConnId = createMysql("ShortAuto_" + shortTag(), null);
        ConnectionAgentCheckRequest autoUnchangedReq = checkRequest(List.of(autoConnId.toHexString()), autoSettings(), 0, 20);
        JsonNode autoUnchangedResp = parseJson(httpPostJson("/api/Connections/agent-settings-conflicts",
                toJson(autoUnchangedReq), browserHeaders(browserTokenA)).body());
        assertEquals("ok", autoUnchangedResp.path("code").asText(), autoUnchangedResp.toString());
        assertFalse(autoUnchangedResp.path("data").path("hasConflicts").asBoolean(), "自动分配连接无变更时必须短路返回 hasConflicts=false");
        assertEquals(0L, autoUnchangedResp.path("data").path("total").asLong());

        // 3b. 手动单 Agent 连接策略与目标一致 -> 暴露 DataSourceServiceImpl#prepareAgentChange(L492) 漏投影 accessNodeProcessIdList 缺陷
        ObjectId peer = createMysql("ShortPeer_" + shortTag(), null);
        seedTaskWithManualAgent("t-unchanged-" + shortTag(), TaskDto.STATUS_STOP, connId, peer, agentB);
        ConnectionAgentCheckRequest unchangedReq = checkRequest(List.of(connId.toHexString()), manualSettings(agentA), 0, 20);
        JsonNode unchangedResp = parseJson(httpPostJson("/api/Connections/agent-settings-conflicts",
                toJson(unchangedReq), browserHeaders(browserTokenA)).body());
        assertEquals("ok", unchangedResp.path("code").asText(), unchangedResp.toString());
        assertFalse(unchangedResp.path("data").path("hasConflicts").asBoolean(),
                "手动单 Agent 策略未变化时必须短路返回 hasConflicts=false: " + unchangedResp);
    }

    // ==================== TM-06.3-03 ====================

    @Test
    @DisplayName("TM-06.3-03 冲突检测全引用覆盖：超 200 条游标分页、同步/迁移任务、日志挖掘与数据校验")
    void tm06_3_03_shouldScanOver200TasksLogCollectorsAndInspectTasksWithoutMisses() {
        ObjectId connId = createMysql("CursorScan_" + shortTag(), agentA);
        ObjectId peerId = createMysql("CursorPeer_" + shortTag(), null);

        // 播种 205 条任务（前 202 条自动分配无冲突，第 203-205 条位于第二批游标内且与 agentB 冲突）
        List<Document> bulkTasks = new ArrayList<>();
        Date now = new Date();
        for (int i = 0; i < 205; i++) {
            boolean isConflict = i >= 202;
            Document dag = new Document("nodes", List.of(
                    new Document("id", "s").append("type", "database").append("connectionId", connId.toHexString()).append("tableNames", List.of("t1")),
                    new Document("id", "t").append("type", "database").append("connectionId", peerId.toHexString())
            )).append("edges", List.of(new Document("source", "s").append("target", "t")));
            Document doc = new Document("_id", new ObjectId())
                    .append("name", "scan-task-" + i + "-" + shortTag())
                    .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                    .append("type", "initial_sync+cdc")
                    .append("status", TaskDto.STATUS_STOP)
                    .append("dag", dag)
                    .append("is_deleted", false)
                    .append("user_id", adminA.user().getUserId())
                    .append("customId", adminA.tenantId())
                    .append("createTime", now)
                    .append("last_updated", now);
            if (isConflict) {
                doc.append("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                        .append("accessNodeProcessId", agentA)
                        .append("accessNodeProcessIdList", List.of(agentA));
            }
            bulkTasks.add(doc);
        }
        mongoTemplate.getCollection(TmTestData.COLL_TASK).insertMany(bulkTasks);

        // 播种 1 条日志挖掘任务（标准 2 节点 logCollector -> hazelcastIMDG 含 edge，使 dag.getSources() 返回 LogCollectorNode）
        ObjectId digId = seed.seedTask(new Document()
                .append("name", "scan-dig-" + shortTag())
                .append("syncType", TaskDto.SYNC_TYPE_LOG_COLLECTOR)
                .append("type", "cdc")
                .append("status", TaskDto.STATUS_STOP)
                .append("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                .append("accessNodeProcessId", agentA)
                .append("accessNodeProcessIdList", List.of(agentA))
                .append("dag", new Document("nodes", List.of(
                        new Document("id", "lc").append("type", "logCollector").append("name", "lc")
                                .append("connectionIds", List.of(connId.toHexString())),
                        new Document("id", "imdg").append("type", "hazelcastIMDG").append("name", "imdg")
                )).append("edges", List.of(new Document("source", "lc").append("target", "imdg"))))
                .append("user_id", adminA.user().getUserId())
                .append("customId", adminA.tenantId()));

        // 播种 1 条数据校验任务：源 connId（拟改 agentB）vs 目标 peerWithAgentC（固定 agentC）-> 源目标无交集命中 Inspect 冲突
        ObjectId peerC = createMysql("InspectPeerC_" + shortTag(), agentC);
        ObjectId inspectId = new ObjectId();
        seed.seedRawBson(TmTestData.COLL_INSPECT, new Document("_id", inspectId)
                .append("name", "scan-inspect-" + shortTag())
                .append("status", "done")
                .append("is_deleted", false)
                .append("tasks", List.of(new Document()
                        .append("source", new Document("connectionId", connId.toHexString()).append("table", "t1"))
                        .append("target", new Document("connectionId", peerC.toHexString()).append("table", "t1"))))
                .append("user_id", adminA.user().getUserId())
                .append("customId", adminA.tenantId())
                .append("createTime", now)
                .append("last_updated", now));

        ConnectionAgentCheckRequest req = checkRequest(List.of(connId.toHexString()), manualSettings(agentB), 0, 50);
        JsonNode resp = parseJson(httpPostJson("/api/Connections/agent-settings-conflicts", toJson(req), browserHeaders(browserTokenA)).body());
        assertEquals("ok", resp.path("code").asText(), resp.toString());
        JsonNode data = resp.path("data");
        assertTrue(data.path("hasConflicts").asBoolean());
        assertEquals(5L, data.path("total").asLong(), "应扫描到第 2 批游标的 3 个迁移任务 + 1 个挖掘任务 + 1 个数据校验共 5 条冲突: " + data);

        Map<String, JsonNode> byId = new LinkedHashMap<>();
        for (JsonNode item : data.path("items")) {
            byId.put(item.path("id").asText(), item);
        }
        assertTrue(byId.containsKey(digId.toHexString()), "必须命中 logCollector connectionIds 冲突");
        JsonNode inspectItem = byId.get(inspectId.toHexString());
        assertNotNull(inspectItem, "必须命中 Inspect 冲突");
        assertAll("Inspect 冲突项属性",
                () -> assertEquals("inspect", inspectItem.path("syncType").asText()),
                () -> assertFalse(inspectItem.path("editable").asBoolean()),
                () -> assertEquals("connection_conflict", inspectItem.path("blockedReason").asText())
        );
    }

    // ==================== TM-06.3-04 ====================

    @Test
    @DisplayName("TM-06.3-04 冲突报告 blockedReason 五态与 autoResolvable、allowedAgentProcessIdSets 计算")
    void tm06_3_04_shouldComputeAllBlockedReasonsAutoResolvableAndAllowedAgentSets() {
        String connName = "FiveState_" + shortTag();
        ObjectId connId = createMysql(connName, agentA);
        ObjectId autoPeer = createMysql("AutoPeer_" + shortTag(), null);
        ObjectId fixedCPeer = createMysql("FixedCPeer_" + shortTag(), agentC);

        // 1. autoResolvable=true (blockedReason=null): 任务停机、有权、连接不冲突、切回平台自动可解
        ObjectId tAuto = seedTaskWithManualAgent("t-auto-" + shortTag(), TaskDto.STATUS_STOP, connId, autoPeer, agentA);
        // 2. task_active: 任务处于 running 态
        ObjectId tActive = seedTaskWithManualAgent("t-active-" + shortTag(), TaskDto.STATUS_RUNNING, connId, autoPeer, agentA);
        // 3. connection_conflict: 源拟改 agentB 与目标 fixedCPeer(agentC) 无交集 -> Task.SourceAgentConflict, editable=false
        ObjectId tConnConflict = seedTaskWithManualAgent("t-conn-conf-" + shortTag(), TaskDto.STATUS_STOP, connId, fixedCPeer, agentA);
        // 4. no_edit_permission: 无任务编辑权限
        ObjectId tNoEdit = seedTaskWithManualAgent("t-noedit-" + shortTag(), TaskDto.STATUS_STOP, connId, autoPeer, agentA);
        // 5. policy_conflict: status=error（非 editable 且非 active、有 edit 权且无 connection_conflict）
        ObjectId tPolicyConflict = seedTaskWithManualAgent("t-err-policy-" + shortTag(), TaskDto.STATUS_ERROR, connId, autoPeer, agentA);

        ConnectionAgentConflictService serviceA = newScopedConflictService(
                Set.of(), Set.of(tNoEdit.toHexString()), Set.of());
        Map<String, DataSourceConnectionDto> overrides = Map.of(connId.toHexString(), proposedManual(connId, connName, agentB));
        ConnectionAgentConflictReport report = serviceA.findConflicts(overrides, adminA.user(), 0, 50);

        Map<String, ConnectionAgentConflictReport.Item> items = new LinkedHashMap<>();
        report.getItems().forEach(it -> items.put(it.getId(), it));

        ConnectionAgentConflictReport.Item autoItem = items.get(tAuto.toHexString());
        ConnectionAgentConflictReport.Item activeItem = items.get(tActive.toHexString());
        ConnectionAgentConflictReport.Item connConflictItem = items.get(tConnConflict.toHexString());
        ConnectionAgentConflictReport.Item noEditItem = items.get(tNoEdit.toHexString());
        ConnectionAgentConflictReport.Item policyConflictItem = items.get(tPolicyConflict.toHexString());

        assertAll("blockedReason 五态与 allowedAgentProcessIdSets 校验",
                () -> assertNull(autoItem.getBlockedReason()),
                () -> assertTrue(autoItem.isEditable() && autoItem.isAutoResolvable()),
                () -> assertNotNull(autoItem.getAllowedAgentProcessIdSets()),
                () -> assertEquals(List.of(List.of(agentA), List.of(agentB)), autoItem.getAllowedAgentProcessIdSets()),
                () -> assertEquals("task_active", activeItem.getBlockedReason()),
                () -> assertFalse(activeItem.isEditable()),
                () -> assertEquals("connection_conflict", connConflictItem.getBlockedReason()),
                () -> assertEquals("Task.SourceAgentConflict", connConflictItem.getCode()),
                () -> assertFalse(connConflictItem.isEditable()),
                () -> assertEquals("no_edit_permission", noEditItem.getBlockedReason()),
                () -> assertFalse(noEditItem.isCanEdit()),
                () -> assertEquals("policy_conflict", policyConflictItem.getBlockedReason()),
                () -> assertFalse(policyConflictItem.isEditable())
        );

        // 无连接查看权限时不回传 allowedAgentProcessIdSets
        ConnectionAgentConflictService noConnViewSvc = newScopedConflictService(
                Set.of(), Set.of(), Set.of(connId.toHexString()));
        ConnectionAgentConflictReport hiddenConnReport = noConnViewSvc.findConflicts(overrides, adminA.user(), 0, 50);
        ConnectionAgentConflictReport.Item tAutoHiddenConn = hiddenConnReport.getItems().stream()
                .filter(i -> tAuto.toHexString().equals(i.getId())).findFirst().orElseThrow();
        assertNull(tAutoHiddenConn.getAllowedAgentProcessIdSets(), "无连接查看权时绝不能回传 allowedAgentProcessIdSets");
    }

    // ==================== TM-06.3-05 ====================

    @Test
    @DisplayName("TM-06.3-05 POST /api/Connections/agent-settings-conflicts/tasks 批量修改部分成功与继承标记清除")
    void tm06_3_05_shouldPartiallyUpdateConflictTasksClearInheritedFlagAndReportPerTaskFailures() {
        ObjectId connId = createMysql("PartUpd_" + shortTag(), agentA);
        ObjectId peerId = createMysql("PartPeer_" + shortTag(), null);
        ObjectId otherConn = createMysql("UnrelatedConn_" + shortTag(), null);

        ObjectId okTaskId = seedTaskWithManualAgent("ok-task-" + shortTag(), TaskDto.STATUS_STOP, connId, peerId, agentA);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", okTaskId),
                new Document("$set", new Document("attrs", new Document(TaskDto.ATTRS_SOURCE_AGENT_POLICY_INHERITED, true))));
        ObjectId staleRevTaskId = seedTaskWithManualAgent("stale-task-" + shortTag(), TaskDto.STATUS_STOP, connId, peerId, agentA);
        ObjectId runningTaskId = seedTaskWithManualAgent("running-task-" + shortTag(), TaskDto.STATUS_RUNNING, connId, peerId, agentA);
        ObjectId unrelatedTaskId = seedTaskWithManualAgent("unrel-task-" + shortTag(), TaskDto.STATUS_STOP, otherConn, peerId, agentA);
        ObjectId missingTaskId = new ObjectId();

        long okRev = seed.findTaskDoc(okTaskId).getDate("last_updated").getTime();
        long runningRev = seed.findTaskDoc(runningTaskId).getDate("last_updated").getTime();
        long unrelRev = seed.findTaskDoc(unrelatedTaskId).getDate("last_updated").getTime();

        ConnectionTaskAgentRequest req = new ConnectionTaskAgentRequest();
        req.setConnectionIds(List.of(connId.toHexString()));
        req.setSettings(manualSettings(agentB));
        req.setTaskSettings(autoSettings());
        req.setTaskEdits(List.of(
                taskEdit(okTaskId, okRev),
                taskEdit(staleRevTaskId, 12345L),
                taskEdit(runningTaskId, runningRev),
                taskEdit(unrelatedTaskId, unrelRev),
                taskEdit(missingTaskId, 0L)
        ));

        JsonNode resp = parseJson(httpPostJson("/api/Connections/agent-settings-conflicts/tasks",
                toJson(req), browserHeaders(browserTokenA)).body());
        assertEquals("ok", resp.path("code").asText(), resp.toString());

        JsonNode data = resp.path("data");
        assertEquals(1, data.path("updatedTaskIds").size());
        assertEquals(okTaskId.toHexString(), data.path("updatedTaskIds").get(0).asText());

        Map<String, String> failCodes = new LinkedHashMap<>();
        for (JsonNode f : data.path("failures")) {
            failCodes.put(f.path("id").asText(), f.path("code").asText());
        }
        Document okAfter = seed.findTaskDoc(okTaskId);
        assertAll("批量修改部分成功与失败明细",
                () -> assertEquals(AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name(), okAfter.getString("accessNodeType")),
                () -> assertNull(okAfter.get("accessNodeProcessId")),
                () -> assertEquals(List.of(), okAfter.getList("accessNodeProcessIdList", String.class)),
                () -> assertEquals(Boolean.FALSE, okAfter.get("attrs", Document.class).getBoolean(TaskDto.ATTRS_SOURCE_AGENT_POLICY_INHERITED)),
                () -> assertEquals("IllegalArgument", failCodes.get(staleRevTaskId.toHexString())),
                () -> assertEquals("IllegalArgument", failCodes.get(runningTaskId.toHexString())),
                () -> assertEquals("IllegalArgument", failCodes.get(unrelatedTaskId.toHexString())),
                () -> assertEquals("Datasource.NotFound", failCodes.get(missingTaskId.toHexString()))
        );
    }

    // ==================== TM-06.3-06 ====================

    @Test
    @DisplayName("TM-06.3-06 冲突任务修改并发乐观锁竞争与请求边界校验")
    void tm06_3_06_shouldValidateTaskEditBoundsAndRejectConcurrentCasRace() {
        ObjectId connId = createMysql("CasTask_" + shortTag(), agentA);
        ObjectId peerId = createMysql("CasPeer_" + shortTag(), null);
        ObjectId taskId = seedTaskWithManualAgent("cas-race-task-" + shortTag(), TaskDto.STATUS_STOP, connId, peerId, agentA);
        long rev = seed.findTaskDoc(taskId).getDate("last_updated").getTime();

        // 1. 请求边界校验：空 taskEdits / 重复 ID / 非法 ID / 非法 taskSettings / 手动缺 processId -> IllegalArgument
        ConnectionTaskAgentRequest emptyEdits = new ConnectionTaskAgentRequest();
        emptyEdits.setConnectionIds(List.of(connId.toHexString()));
        emptyEdits.setSettings(manualSettings(agentB));
        emptyEdits.setTaskSettings(autoSettings());
        emptyEdits.setTaskEdits(List.of());
        assertEquals("IllegalArgument", parseJson(httpPostJson("/api/Connections/agent-settings-conflicts/tasks",
                toJson(emptyEdits), browserHeaders(browserTokenA)).body()).path("code").asText());

        ConnectionTaskAgentRequest dupEdits = new ConnectionTaskAgentRequest();
        dupEdits.setConnectionIds(List.of(connId.toHexString()));
        dupEdits.setSettings(manualSettings(agentB));
        dupEdits.setTaskSettings(autoSettings());
        dupEdits.setTaskEdits(List.of(taskEdit(taskId, rev), taskEdit(taskId, rev)));
        assertEquals("IllegalArgument", parseJson(httpPostJson("/api/Connections/agent-settings-conflicts/tasks",
                toJson(dupEdits), browserHeaders(browserTokenA)).body()).path("code").asText());

        ConnectionTaskAgentRequest missingProcess = new ConnectionTaskAgentRequest();
        missingProcess.setConnectionIds(List.of(connId.toHexString()));
        missingProcess.setSettings(manualSettings(agentB));
        missingProcess.setTaskSettings(manualSettings("   "));
        missingProcess.setTaskEdits(List.of(taskEdit(taskId, rev)));
        assertEquals("IllegalArgument", parseJson(httpPostJson("/api/Connections/agent-settings-conflicts/tasks",
                toJson(missingProcess), browserHeaders(browserTokenA)).body()).path("code").asText());

        // 2. 并发乐观锁竞争：validateTaskAgentPolicy 通过后、Mongo updateFirst 之前有并发修改 status -> CAS matchedCount!=1
        AtomicBoolean raced = new AtomicBoolean(false);
        TaskScheduleService raceScheduleSpy = mock(TaskScheduleService.class, delegatesTo(taskScheduleService));
        doAnswer(inv -> {
            taskScheduleService.validateConnectionAgentPolicy(inv.getArgument(0), inv.getArgument(1), inv.getArgument(2));
            if (!raced.getAndSet(true)) {
                mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                        new Document("_id", taskId),
                        new Document("$set", new Document("status", TaskDto.STATUS_RUNNING)));
            }
            return null;
        }).when(raceScheduleSpy).validateConnectionAgentPolicy(any(TaskDto.class), any(UserDetail.class), anyMap());

        ConnectionAgentConflictService raceSvc = new ConnectionAgentConflictService();
        raceSvc.setMongoTemplate(mongoTemplate);
        raceSvc.setDataSourceService(dataSourceService);
        raceSvc.setTaskService(taskService);
        raceSvc.setTaskScheduleService(raceScheduleSpy);
        raceSvc.setInspectService(inspectService);

        ConnectionTaskAgentRequest raceReq = new ConnectionTaskAgentRequest();
        raceReq.setConnectionIds(List.of(connId.toHexString()));
        raceReq.setSettings(manualSettings(agentB));
        raceReq.setTaskSettings(autoSettings());
        raceReq.setTaskEdits(List.of(taskEdit(taskId, rev)));

        ConnectionTaskAgentResult result = raceSvc.updateTaskAgents(
                Map.of(connId.toHexString(), proposedManual(connId, "CasTask", agentB)),
                raceReq, adminA.user());
        assertAll("并发 CAS 竞争不得覆盖并记入失败",
                () -> assertTrue(raced.get(), "哨兵：并发修改必须在校验与 CAS 写之间触发"),
                () -> assertTrue(result.getUpdatedTaskIds().isEmpty()),
                () -> assertEquals(1, result.getFailures().size()),
                () -> assertEquals("IllegalArgument", result.getFailures().get(0).getCode()),
                () -> assertEquals(TaskDto.STATUS_RUNNING, seed.findTaskDoc(taskId).getString("status")),
                () -> assertEquals(agentA, seed.findTaskDoc(taskId).getString("accessNodeProcessId"))
        );
    }

    // ==================== TM-06.3-07 ====================

    @Test
    @DisplayName("TM-06.3-07 PATCH /api/Connections/batch-agent-settings 原子落库副作用与部分无权整批回退")
    void tm06_3_07_shouldApplyBatchAgentSettingsAtomicallyAndRejectWholeBatchOnAnyUneditableId() {
        ObjectId c1 = createMysql("Batch1_" + shortTag(), agentA);
        ObjectId c2 = createMysql("Batch2_" + shortTag(), agentA);
        ObjectId otherTenantConn = seed.seedConnection("OtherB_" + shortTag(), mysqlType, mysqlPdkHash, Map.of("host", "10.0.0.1"), adminB.user());

        for (ObjectId cid : List.of(c1, c2)) {
            mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                    new Document("_id", cid),
                    new Document("$set", new Document("status", DataSourceEntity.STATUS_READY)
                            .append("testTime", System.currentTimeMillis())
                            .append("errorMsg", "stale-error")));
        }

        // 1. 批内混入跨租户无权连接 -> 整批抛 Datasource.NotFound 且 c1 零修改
        BatchUpdateAgentSettingsRequest badBatch = new BatchUpdateAgentSettingsRequest();
        badBatch.setRequestId("req-bad-07");
        badBatch.setConnectionIds(List.of(c1.toHexString(), otherTenantConn.toHexString()));
        badBatch.setSettings(manualSettings(agentB));
        JsonNode badResp = parseJson(httpPatchJson("/api/Connections/batch-agent-settings",
                toJson(badBatch), browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.NotFound", badResp.path("code").asText(), badResp.toString());
        assertEquals(agentA, seed.findDocById(TmTestData.COLL_CONNECTIONS, c1).getString("accessNodeProcessId"), "整批失败时 c1 必须零修改");

        // 2. 合法批量更新：置 invalid、unset testTime/errorMsg、写 accessNodeProcessIdList 并原样回传 requestId
        BatchUpdateAgentSettingsRequest okBatch = new BatchUpdateAgentSettingsRequest();
        okBatch.setRequestId("req-ok-07");
        okBatch.setConnectionIds(List.of(c1.toHexString(), c2.toHexString()));
        okBatch.setSettings(manualSettings(agentB));
        JsonNode okResp = parseJson(httpPatchJson("/api/Connections/batch-agent-settings",
                toJson(okBatch), browserHeaders(browserTokenA)).body());
        assertEquals("ok", okResp.path("code").asText(), okResp.toString());
        assertEquals("req-ok-07", okResp.path("data").path("requestId").asText());
        assertEquals(2L, okResp.path("data").path("updatedCount").asLong());

        for (ObjectId cid : List.of(c1, c2)) {
            Document after = seed.findDocById(TmTestData.COLL_CONNECTIONS, cid);
            assertAll("批量改策略落库副作用 " + cid,
                    () -> assertEquals(DataSourceEntity.STATUS_INVALID, after.getString("status")),
                    () -> assertFalse(after.containsKey("testTime"), "testTime 必须被 unset"),
                    () -> assertFalse(after.containsKey("errorMsg"), "errorMsg 必须被 unset"),
                    () -> assertEquals(agentB, after.getString("accessNodeProcessId")),
                    () -> assertEquals(List.of(agentB), after.getList("accessNodeProcessIdList", String.class)),
                    () -> assertEquals(adminA.user().getUserId(), after.getString("lastUpdBy"))
            );
        }
    }

    // ==================== TM-06.3-08 ====================

    @Test
    @DisplayName("TM-06.3-08 单连接 PATCH /{id} 改 Agent 策略联动冲突检测与切回平台自动分配清理")
    void tm06_3_08_shouldCheckConflictsOnSingleConnectionPatchAndClearFieldsOnAutoFallback() {
        String connName = "SinglePatch_" + shortTag();
        ObjectId connId = createMysql(connName, agentA);
        ObjectId peerId = createMysql("SinglePeer_" + shortTag(), null);
        ObjectId conflictTaskId = seedTaskWithManualAgent("single-conf-" + shortTag(), TaskDto.STATUS_STOP, connId, peerId, agentA);

        // 1. 存在冲突任务时 PATCH /{id} 改策略 -> 抛 Datasource.AgentTaskConflict 且不落库
        Map<String, Object> conflictPatch = new LinkedHashMap<>();
        conflictPatch.put("name", connName);
        conflictPatch.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
        conflictPatch.put("accessNodeProcessId", agentB);
        conflictPatch.put("accessNodeProcessIdList", List.of(agentB));
        JsonNode blocked = parseJson(httpPatchJson("/api/Connections/" + connId.toHexString(),
                toJson(conflictPatch), browserHeaders(browserTokenA)).body());
        assertEquals(ConnectionAgentConflictException.CODE, blocked.path("code").asText(), blocked.toString());
        assertEquals(agentA, seed.findDocById(TmTestData.COLL_CONNECTIONS, connId).getString("accessNodeProcessId"));

        // 解除冲突（删除冲突任务），再改到 Agent 组 -> 4 个策略字段正确落库
        mongoTemplate.getCollection(TmTestData.COLL_TASK).deleteOne(new Document("_id", conflictTaskId));
        String grpId = "grp-6308-" + shortTag();
        seedAgentGroup(seed, grpId, "Grp6308", List.of(agentB, agentC), adminA.user());
        Map<String, Object> grpPatch = new LinkedHashMap<>();
        grpPatch.put("name", connName);
        grpPatch.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name());
        grpPatch.put("accessNodeProcessId", grpId);
        grpPatch.put("priorityProcessId", agentC);
        JsonNode grpOk = parseJson(httpPatchJson("/api/Connections/" + connId.toHexString(),
                toJson(grpPatch), browserHeaders(browserTokenA)).body());
        assertEquals("ok", grpOk.path("code").asText(), grpOk.toString());
        Document afterGrp = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        assertEquals(grpId, afterGrp.getString("accessNodeProcessId"));
        assertEquals(agentC, afterGrp.getString("priorityProcessId"));

        // 3. 切回 AUTOMATIC_PLATFORM_ALLOCATION 强制清空 accessNodeProcessId 与 accessNodeProcessIdList
        Map<String, Object> autoPatch = Map.of("name", connName,
                "accessNodeType", AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name());
        JsonNode autoOk = parseJson(httpPatchJson("/api/Connections/" + connId.toHexString(),
                toJson(autoPatch), browserHeaders(browserTokenA)).body());
        assertEquals("ok", autoOk.path("code").asText(), autoOk.toString());
        Document afterAuto = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        assertAll("切回平台自动分配清空手动字段",
                () -> assertEquals(AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name(), afterAuto.getString("accessNodeType")),
                () -> assertNull(afterAuto.get("accessNodeProcessId")),
                () -> assertEquals(List.of(), afterAuto.getList("accessNodeProcessIdList", String.class))
        );
    }

    // ==================== TM-06.3-09 ====================

    @Test
    @DisplayName("TM-06.3-09 batchImport 的 REUSE_EXISTING 与 GROUP_IMPORT 按 _id 保留原属主语义")
    void tm06_3_09_shouldHandleReuseExistingAndGroupImportPreservingOwnerWithoutPathConflict() {
        // 1. REUSE_EXISTING：命中同名直接返回旧连接不修改；未命中按复制新建
        String existingName = "ReuseExist_" + shortTag();
        ObjectId existingId = createMysql(existingName, null);
        DataSourceConnectionDto sameNameIncoming = buildImportDto(new ObjectId(), existingName, "10.9.9.9", "NewPwd");
        String freshName = "ReuseFresh_" + shortTag();
        DataSourceConnectionDto freshIncoming = buildImportDto(new ObjectId(), freshName, "10.9.9.10", "FreshPwd");

        Map<String, DataSourceConnectionDto> reuseMap = dataSourceService.batchImport(
                List.of(sameNameIncoming, freshIncoming), adminA.user(), ImportModeEnum.REUSE_EXISTING);
        assertEquals(existingId, reuseMap.get(sameNameIncoming.getId().toHexString()).getId());
        assertEquals("10.3.0.1", dataSourceService.findById(existingId, adminA.user()).getConfig().get("host"),
                "REUSE_EXISTING 命中同名不得修改原连接");
        assertNotNull(reuseMap.get(freshIncoming.getId().toHexString()));

        // 2. GROUP_IMPORT：未命中按原 _id 插入并保留原 userId/createUser
        ObjectId groupFixedId = new ObjectId();
        String origOwnerId = adminA.user().getUserId();
        String origCreator = "exported-creator-" + shortTag();
        DataSourceConnectionDto grpInsert = buildImportDto(groupFixedId, "GrpIns_" + shortTag(), "10.8.8.1", "GrpPwd1");
        grpInsert.setUserId(origOwnerId);
        grpInsert.setCreateUser(origCreator);

        dataSourceService.batchImport(List.of(grpInsert), adminA.user(), ImportModeEnum.GROUP_IMPORT);
        Document afterIns = seed.findDocById(TmTestData.COLL_CONNECTIONS, groupFixedId);
        assertAll("GROUP_IMPORT 未命中按原 _id 插入保留属主",
                () -> assertNotNull(afterIns),
                () -> assertEquals(origCreator, afterIns.getString("createUser")),
                () -> assertEquals("10.8.8.1", dataSourceService.findById(groupFixedId, adminA.user()).getConfig().get("host"))
        );

        // 3. GROUP_IMPORT：命中同 _id 覆盖更新，保留导出环境原 userId/createUser 且不发生 $setOnInsert/$set 路径冲突
        DataSourceConnectionDto grpUpdate = buildImportDto(groupFixedId, "GrpInsUpdated_" + shortTag(), "10.8.8.2", "GrpPwd2");
        grpUpdate.setUserId(origOwnerId);
        grpUpdate.setCreateUser(origCreator);
        dataSourceService.batchImport(List.of(grpUpdate), adminA.user(), ImportModeEnum.GROUP_IMPORT);
        Document afterUpd = seed.findDocById(TmTestData.COLL_CONNECTIONS, groupFixedId);
        assertAll("GROUP_IMPORT 命中同 _id 覆盖且无路径冲突",
                () -> assertEquals(origCreator, afterUpd.getString("createUser")),
                () -> assertEquals("10.8.8.2", dataSourceService.findById(groupFixedId, adminA.user()).getConfig().get("host"))
        );

        // 4. GROUP_IMPORT 无 _id 时退化为复制导入
        DataSourceConnectionDto noIdGrp = buildImportDto(null, "GrpNoId_" + shortTag(), "10.8.8.3", "GrpPwd3");
        Map<String, DataSourceConnectionDto> noIdRes = dataSourceService.batchImport(
                List.of(noIdGrp), adminA.user(), ImportModeEnum.GROUP_IMPORT);
        assertEquals(1, noIdRes.size());
    }

    // ==================== TM-06.3-10 ====================

    @Test
    @DisplayName("TM-06.3-10 batchImport 的 REPLACE 缺 ID 拦截、外存失效回退默认外存与 IMPORT_AS_COPY ID 重分配")
    void tm06_3_10_shouldEnforceReplaceMissingIdFallbackDefaultExternalStorageAndReassignCopyId() {
        // 1. REPLACE 传入 id=null -> Import.ConnectionMissingId
        DataSourceConnectionDto missingIdDto = buildImportDto(null, "NoIdReplace_" + shortTag(), "10.7.0.1", "p1");
        BizException ex = assertThrows(BizException.class,
                () -> dataSourceService.batchImport(List.of(missingIdDto), adminA.user(), ImportModeEnum.REPLACE));
        assertEquals("Import.ConnectionMissingId", ex.getErrorCode());

        // 2. shareCDCExternalStorageId 在目标环境不存在 -> 自动回退至 defaultStorage=true 默认外存
        Document existingDefaultExt = mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE)
                .find(new Document("defaultStorage", true)).first();
        ObjectId expectedDefaultExtId = existingDefaultExt != null
                ? existingDefaultExt.getObjectId("_id")
                : seed.seedExternalStorage("def-ext-" + shortTag(), "mongodb",
                        "mongodb://127.0.0.1:27017/def_ext", true, adminA.user());
        String copyBaseName = "CopyExt_" + shortTag();
        ObjectId existingId = createMysql(copyBaseName, null);
        // 再建一条 <copyBaseName>_import 触发循环追加 _import
        createMysql(copyBaseName + "_import", null);

        DataSourceConnectionDto copyIncoming = buildImportDto(existingId, copyBaseName, "10.7.0.2", "p2");
        copyIncoming.setShareCDCExternalStorageId(new ObjectId().toHexString()); // 不存在的外存 ID

        Map<String, DataSourceConnectionDto> result = dataSourceService.batchImport(
                List.of(copyIncoming), adminA.user(), ImportModeEnum.IMPORT_AS_COPY);
        DataSourceConnectionDto created = result.get(existingId.toHexString());
        assertAll("IMPORT_AS_COPY 撞 _id 重分配新 ID、循环追加 _import、外存回退默认外存",
                () -> assertNotNull(created),
                () -> assertNotEquals(existingId, created.getId(), "撞 _id 必须分配全新 ObjectId"),
                () -> assertEquals(copyBaseName + "_import_import", created.getName(), "同名冲突必须循环追加 _import"),
                () -> assertEquals(expectedDefaultExtId.toHexString(), created.getShareCDCExternalStorageId())
        );
    }

    // ==================== TM-06.3-11 ====================

    @Test
    @DisplayName("TM-06.3-11 REPLACE/GROUP_IMPORT 覆盖导入凭据保真（restoreMaskedSecretsForOverwrite）")
    void tm06_3_11_shouldPreserveExistingSecretsOnReplaceAndGroupImportAndOverwritePlaintextSecrets() {
        String connName = "OverwriteCred_" + shortTag();
        String origUri = "mongodb://owu:OrigMongoSecret#11@10.6.0.1:27017/owdb";
        ObjectId connId = createMongo(connName, origUri);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", connId),
                new Document("$set", new Document("sslKey", "ORIG-SSL-KEY-11").append("sslPass", "ORIG-SSL-PASS-11")));

        // 1. REPLACE 覆盖导入：包内凭据脱敏（****** / ********* / 空）-> 自动从目标已有连接回填保真
        DataSourceConnectionDto maskedReplace = new DataSourceConnectionDto();
        maskedReplace.setId(connId);
        maskedReplace.setName(connName);
        maskedReplace.setDatabase_type(mongoType);
        maskedReplace.setPdkType("pdk");
        maskedReplace.setPdkHash(mongoPdkHash);
        maskedReplace.setSslKey("******");
        maskedReplace.setSslPass("");
        maskedReplace.setDatabase_uri("mongodb://owu:*********@10.6.0.1:27017/owdb");
        maskedReplace.setConfig(new LinkedHashMap<>(Map.of("uri", "mongodb://owu:******@10.6.0.1:27017/owdb", "sslKey", "******", "note", "v2")));

        dataSourceService.batchImport(List.of(maskedReplace), adminA.user(), ImportModeEnum.REPLACE);
        DataSourceConnectionDto afterMasked = dataSourceService.findById(connId, adminA.user());
        assertAll("REPLACE 脱敏导入自动回填旧密",
                () -> assertEquals(origUri, afterMasked.getDatabase_uri()),
                () -> assertEquals(origUri, afterMasked.getConfig().get("uri")),
                () -> assertEquals("ORIG-SSL-KEY-11", afterMasked.getSslKey()),
                () -> assertEquals("ORIG-SSL-PASS-11", afterMasked.getSslPass()),
                () -> assertEquals("v2", afterMasked.getConfig().get("note"))
        );

        // 2. GROUP_IMPORT 传入新明文凭据 -> 正常覆写并加密落库
        String newUri = "mongodb://owu:RotatedSecret#11@10.6.0.2:27017/owdb";
        DataSourceConnectionDto plainOverwrite = new DataSourceConnectionDto();
        plainOverwrite.setId(connId);
        plainOverwrite.setName(connName);
        plainOverwrite.setDatabase_type(mongoType);
        plainOverwrite.setPdkType("pdk");
        plainOverwrite.setPdkHash(mongoPdkHash);
        plainOverwrite.setSslKey("NEW-SSL-KEY-11");
        plainOverwrite.setSslPass("NEW-SSL-PASS-11");
        plainOverwrite.setDatabase_uri(newUri);
        plainOverwrite.setConfig(new LinkedHashMap<>(Map.of("uri", newUri, "sslKey", "NEW-SSL-KEY-11", "sslPass", "NEW-SSL-PASS-11")));

        dataSourceService.batchImport(List.of(plainOverwrite), adminA.user(), ImportModeEnum.GROUP_IMPORT);
        DataSourceConnectionDto afterNew = dataSourceService.findById(connId, adminA.user());
        Document raw = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        assertAll("GROUP_IMPORT 明文覆写并加密落库",
                () -> assertEquals(newUri, afterNew.getConfig().get("uri")),
                () -> assertEquals("NEW-SSL-KEY-11", afterNew.getSslKey()),
                () -> assertEquals("NEW-SSL-PASS-11", afterNew.getSslPass()),
                () -> assertNull(raw.get("config")),
                () -> assertNotNull(raw.getString("encryptConfig"))
        );
    }

    // ==================== TM-06.3-12 ====================

    @Test
    @DisplayName("TM-06.3-12 batch/load 导出命名与空 ID 报错及 batch/import 文件名后缀校验边界")
    void tm06_3_12_shouldVerifyExportFilenamesEmptyIdExportErrorAndImportExtensionBoundary() throws Exception {
        String today = DateUtil.today().replace("-", "");
        String singleName = "SingleExp_" + shortTag();
        ObjectId c1 = createMysql(singleName, null);
        ObjectId c2 = createMysql("MultiExp_" + shortTag(), null);

        // 1. 单条导出文件名：<name>-YYYYMMDD.xlsx；多条：connection_batch-YYYYMMDD.xlsx
        HttpResponse<byte[]> singleExport = httpGetBytes("/api/Connections/batch/load?connectionId=" + c1.toHexString(),
                browserHeaders(browserTokenA));
        assertEquals(200, singleExport.statusCode());
        String singleCd = singleExport.headers().firstValue("Content-Disposition").orElse("");
        assertTrue(singleCd.contains(singleName + "-" + today + ".xlsx"), "单条导出文件名应为 <name>-YYYYMMDD.xlsx: " + singleCd);

        HttpResponse<byte[]> multiExport = httpGetBytes(
                "/api/Connections/batch/load?connectionId=" + c1.toHexString() + "&connectionId=" + c2.toHexString(),
                browserHeaders(browserTokenA));
        assertEquals(200, multiExport.statusCode());
        String multiCd = multiExport.headers().firstValue("Content-Disposition").orElse("");
        assertTrue(multiCd.contains("connection_batch-" + today + ".xlsx"), "多条导出文件名应为 connection_batch-YYYYMMDD.xlsx: " + multiCd);

        // 2. 不存在、部分缺失、跨租户与混合权限 ID 列表均返回 Datasource.NotFound
        HttpResponse<byte[]> missingExport = httpGetBytes("/api/Connections/batch/load?connectionId=" + new ObjectId().toHexString(),
                browserHeaders(browserTokenA));
        JsonNode missingJson = parseJson(new String(missingExport.body(), StandardCharsets.UTF_8));
        assertEquals("Datasource.NotFound", missingJson.path("code").asText(),
                "不存在连接 ID 导出应返回 Datasource.NotFound: " + missingJson);

        HttpResponse<byte[]> partialMissingExport = httpGetBytes(
                "/api/Connections/batch/load?connectionId=" + c1.toHexString() + "&connectionId=" + new ObjectId().toHexString(),
                browserHeaders(browserTokenA));
        JsonNode partialMissingJson = parseJson(new String(partialMissingExport.body(), StandardCharsets.UTF_8));
        assertEquals("Datasource.NotFound", partialMissingJson.path("code").asText(),
                "部分连接 ID 不存在时不得静默导出子集: " + partialMissingJson);

        ObjectId otherTenantExpConn = seed.seedConnection("OtherExpB_" + shortTag(), mysqlType, mysqlPdkHash, Map.of("host", "10.0.0.2"), adminB.user());
        HttpResponse<byte[]> crossTenantExport = httpGetBytes(
                "/api/Connections/batch/load?connectionId=" + otherTenantExpConn.toHexString(),
                browserHeaders(browserTokenA));
        JsonNode crossTenantJson = parseJson(new String(crossTenantExport.body(), StandardCharsets.UTF_8));
        assertEquals("Datasource.NotFound", crossTenantJson.path("code").asText(),
                "跨租户连接 ID 导出必须被拒绝: " + crossTenantJson);

        HttpResponse<byte[]> mixedTenantExport = httpGetBytes(
                "/api/Connections/batch/load?connectionId=" + c1.toHexString() + "&connectionId=" + otherTenantExpConn.toHexString(),
                browserHeaders(browserTokenA));
        JsonNode mixedTenantJson = parseJson(new String(mixedTenantExport.body(), StandardCharsets.UTF_8));
        assertEquals("Datasource.NotFound", mixedTenantJson.path("code").asText(),
                "混合租户连接 ID 导出必须被拒绝: " + mixedTenantJson);

        // 3. batch/import 后缀校验实为 endsWith("xlsx")：无前导点 foo_xlsx 绕过格式校验，而大写 .XLSX 被误拒
        JsonNode noDotResp = parseJson(httpPostMultipart("/api/Connections/batch/import", "file", "foo_xlsx",
                "corrupt".getBytes(StandardCharsets.UTF_8), "application/octet-stream",
                Map.of("importMode", "import_as_copy"), browserHeaders(browserTokenA)).body());
        JsonNode upperCaseResp = parseJson(httpPostMultipart("/api/Connections/batch/import", "file", "VALID.XLSX",
                singleExport.body(), "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                Map.of("importMode", "import_as_copy"), browserHeaders(browserTokenA)).body());
        assertAll("导入扩展名应严格按不区分大小写的 .xlsx 校验",
                () -> assertEquals("Connection.ImportFormatError", noDotResp.path("code").asText(), "foo_xlsx 应报格式错: " + noDotResp),
                () -> assertEquals("ok", upperCaseResp.path("code").asText(), "VALID.XLSX 应允许导入: " + upperCaseResp));
    }

    // ==================== 辅助方法 ====================

    private ObjectId createMysql(String name, String manualAgentId) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", name);
        body.put("database_type", mysqlType);
        body.put("pdkType", "pdk");
        body.put("pdkHash", mysqlPdkHash);
        body.put("connection_type", "source_target");
        body.put("config", new LinkedHashMap<>(Map.of("host", "10.3.0.1", "port", 3306, "database", "db", "user", "root", "password", "Pwd#63")));
        if (manualAgentId != null) {
            body.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            body.put("accessNodeProcessId", manualAgentId);
            body.put("accessNodeProcessIdList", List.of(manualAgentId));
        }
        JsonNode resp = parseJson(httpPostJson("/api/Connections", toJson(body), browserHeaders(browserTokenA)).body());
        assertEquals("ok", resp.path("code").asText(), "创建 MySQL 连接失败: " + resp);
        return new ObjectId(resp.path("data").path("id").asText());
    }

    private ObjectId createMongo(String name, String uri) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", name);
        body.put("database_type", mongoType);
        body.put("pdkType", "pdk");
        body.put("pdkHash", mongoPdkHash);
        body.put("connection_type", "source_target");
        body.put("database_uri", uri);
        body.put("config", new LinkedHashMap<>(Map.of("uri", uri)));
        JsonNode resp = parseJson(httpPostJson("/api/Connections", toJson(body), browserHeaders(browserTokenA)).body());
        assertEquals("ok", resp.path("code").asText(), "创建 Mongo 连接失败: " + resp);
        return new ObjectId(resp.path("data").path("id").asText());
    }

    private ObjectId seedTaskWithManualAgent(String name, String status, ObjectId srcConn, ObjectId tgtConn, String agentId) {
        ObjectId taskId = seed.seedMigrateTask(name, status, srcConn, tgtConn, List.of("orders"), adminA.user());
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                        .append("accessNodeProcessId", agentId)
                        .append("accessNodeProcessIdList", List.of(agentId))));
        return taskId;
    }

    private void seedRunningLogCollector(ObjectId connId) {
        seed.seedTask(new Document()
                .append("name", "run-dig-" + shortTag())
                .append("syncType", TaskDto.SYNC_TYPE_LOG_COLLECTOR)
                .append("type", "cdc")
                .append("status", TaskDto.STATUS_RUNNING)
                .append("dag", new Document("nodes", List.of(
                        new Document("id", "lc").append("type", "logCollector").append("connectionIds", List.of(connId.toHexString()))
                )).append("edges", List.of()))
                .append("user_id", adminA.user().getUserId())
                .append("customId", adminA.tenantId()));
    }

    private ConnectionAgentConflictService newScopedConflictService(
            Set<String> denyViewTaskIds, Set<String> denyEditTaskIds, Set<String> denyViewConnIds) {
        ConnectionAgentConflictService svc = new ConnectionAgentConflictService() {
            @Override
            protected boolean canView(TaskDto task, String type, UserDetail user) {
                if (task.getId() != null && denyViewTaskIds.contains(task.getId().toHexString())) {
                    return false;
                }
                return super.canView(task, type, user);
            }

            @Override
            protected boolean canEdit(TaskDto task, UserDetail user) {
                if (task.getId() != null && denyEditTaskIds.contains(task.getId().toHexString())) {
                    return false;
                }
                return super.canEdit(task, user);
            }

            @Override
            protected boolean canViewConnection(String id, UserDetail user) {
                if (denyViewConnIds.contains(id)) {
                    return false;
                }
                return super.canViewConnection(id, user);
            }
        };
        svc.setMongoTemplate(mongoTemplate);
        svc.setDataSourceService(dataSourceService);
        svc.setTaskService(taskService);
        svc.setTaskScheduleService(taskScheduleService);
        svc.setInspectService(inspectService);
        return svc;
    }

    private static DataSourceConnectionDto proposedManual(ObjectId id, String name, String agentId) {
        DataSourceConnectionDto dto = new DataSourceConnectionDto();
        dto.setId(id);
        dto.setName(name);
        dto.setAccessNodeType(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
        dto.setAccessNodeProcessId(agentId);
        dto.setAccessNodeProcessIdList(List.of(agentId));
        return dto;
    }

    private static BatchUpdateAgentSettingsRequest.AgentSettings manualSettings(String agentId) {
        BatchUpdateAgentSettingsRequest.AgentSettings s = new BatchUpdateAgentSettingsRequest.AgentSettings();
        s.setAccessNodeType(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
        s.setAccessNodeProcessId(agentId);
        return s;
    }

    private static BatchUpdateAgentSettingsRequest.AgentSettings autoSettings() {
        BatchUpdateAgentSettingsRequest.AgentSettings s = new BatchUpdateAgentSettingsRequest.AgentSettings();
        s.setAccessNodeType(AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name());
        return s;
    }

    private static ConnectionAgentCheckRequest checkRequest(
            List<String> connIds, BatchUpdateAgentSettingsRequest.AgentSettings settings, int skip, int limit) {
        ConnectionAgentCheckRequest req = new ConnectionAgentCheckRequest();
        req.setConnectionIds(connIds);
        req.setSettings(settings);
        req.setSkip(skip);
        req.setLimit(limit);
        return req;
    }

    private static ConnectionTaskAgentRequest.TaskEdit taskEdit(ObjectId taskId, Long revision) {
        ConnectionTaskAgentRequest.TaskEdit e = new ConnectionTaskAgentRequest.TaskEdit();
        e.setId(taskId.toHexString());
        e.setRevision(revision);
        return e;
    }

    private DataSourceConnectionDto buildImportDto(ObjectId id, String name, String host, String pwd) {
        DataSourceConnectionDto dto = new DataSourceConnectionDto();
        dto.setId(id);
        dto.setName(name);
        dto.setDatabase_type(mysqlType);
        dto.setPdkType("pdk");
        dto.setPdkHash(mysqlPdkHash);
        dto.setConnection_type("source_target");
        dto.setConfig(new LinkedHashMap<>(Map.of("host", host, "port", 3306, "password", pwd)));
        return dto;
    }
}
