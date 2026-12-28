package com.tapdata.tm.task;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.Settings.service.AlarmSettingService;
import com.tapdata.tm.alarmrule.service.AlarmRuleService;
import com.tapdata.tm.base.reporitory.BaseRepository;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.task.constant.AlarmKeyEnum;
import com.tapdata.tm.commons.task.constant.NotifyEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.alarm.AlarmRuleDto;
import com.tapdata.tm.commons.task.dto.alarm.AlarmSettingDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.task.repository.TaskRepository;
import com.tapdata.tm.task.service.TaskSaveService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.task.service.TransformSchemaAsyncService;
import com.tapdata.tm.task.service.TransformSchemaService;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.http.MediaType;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * TM-01.1（tapdata/tapdata-baseit#1，PR 必跑，14 条原子用例）：
 * 任务创建、默认值补全、越界告警接收人裁剪、CacheNode/MergeTableNode 预处理、命名/Cron 校验、多租户隔离与日期加工校验。
 */
@Tag("tm-l1")
@DisplayName("TM-01.1 任务创建、默认值补全与命名/Cron 校验（L1 真 Mongo）")
class TaskCreateValidationMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Autowired
    private TaskServiceImpl taskService;

    @Autowired
    private TaskSaveService taskSaveService;

    @Autowired
    private TaskRepository taskRepository;

    private MultiTenantAuthFixture.Identity adminId;

    @BeforeEach
    void setUpIdentity() {
        seed.forceBuildProfile("DAAS");
        adminId = auth.admin("tm011-" + UUID.randomUUID().toString().substring(0, 8));
    }

    @Test
    @DisplayName("TM-01-01 创建任务默认值自动补全、越界 alarmReceivers 裁剪与 CacheNode 强制置 cdc")
    void tm01_01_shouldSupplementDefaultsClipOutOfScopeAlarmReceiversAndForceCacheNodeCdc() throws Exception {
        // 切云版 DFS 确保 AlarmReceiverAccess#canViewUserDirectory=false（OSS/Enterprise 双版一致走目录范围裁剪）
        seed.forceBuildProfile("DFS");
        MultiTenantAuthFixture.Identity regular = auth.regularUser("tm011-dfs-" + shortTag());

        String defaultTaskName = seed.uniqueName("tm0101-default");
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", defaultTaskName);
        body.put("alarmReceivers", List.of(
                Map.of("type", "USER", "id", new ObjectId().toHexString(), "name", "stranger"),
                Map.of("type", "USER_GROUP", "id", new ObjectId().toHexString(), "name", "other-group"),
                Map.of("type", "EMAIL", "email", "ops-safe@tapdata.it", "name", "Ops")
        ));

        JsonNode created = postCreateTask(body, regular.user());
        assertEquals("ok", created.path("code").asText(), "合法创建应返回 ok: " + created);
        ObjectId taskId = trackTaskId(created);

        Document doc = seed.findTaskDoc(taskId);
        assertNotNull(doc);
        List<Document> persistedReceivers = doc.getList("alarmReceivers", Document.class);
        assertAll("默认值自动补全与越界接收人裁剪",
                () -> assertEquals(TaskDto.STATUS_EDIT, doc.getString("status")),
                () -> assertEquals(500, doc.getInteger("readBatchSize")),
                () -> assertEquals(8, doc.getInteger("writeThreadSize")),
                () -> assertEquals(8, doc.getInteger("processorThreadNum")),
                () -> assertEquals(1, doc.getInteger("increaseReadSize")),
                () -> assertEquals(Boolean.TRUE, doc.getBoolean("isAutoCreateIndex")),
                () -> assertEquals(Boolean.TRUE, doc.getBoolean("isStopOnError")),
                () -> assertNotNull(persistedReceivers, "合法 EMAIL 接收人应保留"),
                () -> assertEquals(1, persistedReceivers.size(), "越界 USER 与 USER_GROUP 必须被裁剪: " + persistedReceivers),
                () -> assertEquals("EMAIL", persistedReceivers.get(0).getString("type")),
                () -> assertEquals("ops-safe@tapdata.it", persistedReceivers.get(0).getString("email"))
        );

        // CacheNode 强制置 type=cdc
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("cache-src"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), regular.user());
        String cacheTaskName = seed.uniqueName("tm0101-cache");
        Map<String, Object> cachePayload = new LinkedHashMap<>();
        cachePayload.put("name", cacheTaskName);
        cachePayload.put("syncType", TaskDto.SYNC_TYPE_MEM_CACHE);
        cachePayload.put("type", TaskDto.TYPE_INITIAL_SYNC);
        cachePayload.put("dag", cacheDagPayload("src-tbl-1", "orders", srcConn.toHexString(), "cache-node-1", null));

        JsonNode cacheResp = postCreateTask(cachePayload, regular.user());
        assertEquals("ok", cacheResp.path("code").asText(), "CacheNode 任务创建应成功: " + cacheResp);
        ObjectId cacheTaskId = trackTaskId(cacheResp);

        Document cacheDoc = seed.findTaskDoc(cacheTaskId);
        assertNotNull(cacheDoc);
        assertEquals(TaskDto.TYPE_CDC, cacheDoc.getString("type"), "非 initial_sync+cdc 的 CacheNode 创建时必须强制置 cdc");
    }

    @Test
    @DisplayName("TM-01-02 创建/重命名参数合法性拦截：空名、重名、软删同名放行、非法 cron")
    void tm01_02_shouldValidateNameAndCronOnCreateAndRename() throws Exception {
        // 1. 空名/纯空白拦截
        JsonNode blankResp = postCreateTask(baseTaskPayload("   ", TaskDto.SYNC_TYPE_SYNC), adminId.user());
        assertEquals("Task.NameIsNull", blankResp.path("code").asText());

        // 2. 重名拦截且库中仅留 1 条
        String dupName = seed.uniqueName("tm0102-dup");
        JsonNode firstResp = postCreateTask(baseTaskPayload(dupName, TaskDto.SYNC_TYPE_SYNC), adminId.user());
        assertEquals("ok", firstResp.path("code").asText());
        ObjectId firstId = trackTaskId(firstResp);

        JsonNode secondResp = postCreateTask(baseTaskPayload(dupName, TaskDto.SYNC_TYPE_SYNC), adminId.user());
        assertEquals("Task.RepeatName", secondResp.path("code").asText());
        assertEquals(1L, seed.countTasksByName(dupName));

        // 3. 软删同名放行
        String softDeletedName = seed.uniqueName("tm0102-softdel");
        seed.seedTask(new Document()
                .append("name", softDeletedName)
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("is_deleted", true)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        JsonNode afterSoftDelResp = postCreateTask(baseTaskPayload(softDeletedName, TaskDto.SYNC_TYPE_SYNC), adminId.user());
        assertEquals("ok", afterSoftDelResp.path("code").asText(), "仅存在软删同名任务时新建必须放行: " + afterSoftDelResp);
        ObjectId secondTaskId = trackTaskId(afterSoftDelResp);

        // 4. 非法 Cron 拦截且不落库
        String badCronName = seed.uniqueName("tm0102-badcron");
        Map<String, Object> badCronBody = baseTaskPayload(badCronName, TaskDto.SYNC_TYPE_SYNC);
        badCronBody.put("crontabExpressionFlag", true);
        badCronBody.put("crontabExpression", "invalid cron expr");
        JsonNode badCronResp = postCreateTask(badCronBody, adminId.user());
        assertEquals("Task.CronError", badCronResp.path("code").asText());
        assertEquals(0L, seed.countTasksByName(badCronName));

        // 5. 重命名空名 / 重名拦截
        mockMvc.perform(asUser(patch("/api/Task/rename/" + secondTaskId.toHexString())
                        .param("newName", "   "), adminId.user()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("Task.NameIsNull"));

        mockMvc.perform(asUser(patch("/api/Task/rename/" + secondTaskId.toHexString())
                        .param("newName", dupName), adminId.user()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("Task.RepeatName"));

        assertEquals(softDeletedName, seed.findTaskDoc(secondTaskId).getString("name"));
        assertNotNull(seed.findTaskDoc(firstId));
    }

    @Test
    @DisplayName("TM-01.1-01 含 DatabaseNode 任务创建强制归类为 migrate 并走异步推演")
    void tm01_1_01_shouldForceMigrateSyncTypeAndDispatchAsyncTransformWhenDagHasDatabaseNode() throws Exception {
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("dbn-src"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("dbn-tgt"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());

        Object originalAsync = ReflectionTestUtils.getField(taskService, "transformSchemaAsyncService");
        Object originalSync = ReflectionTestUtils.getField(taskService, "transformSchemaService");
        AtomicInteger asyncCalls = new AtomicInteger();
        AtomicInteger syncCalls = new AtomicInteger();

        TransformSchemaAsyncService asyncProbe = new TransformSchemaAsyncService() {
            @Override
            public void transformSchema(DAG dag, UserDetail user, ObjectId taskId) {
                asyncCalls.incrementAndGet();
            }
        };
        TransformSchemaService syncProbe = mock(TransformSchemaService.class);
        org.mockito.Mockito.doAnswer(inv -> {
            syncCalls.incrementAndGet();
            return null;
        }).when(syncProbe).transformSchemaAndUpdateTask(any(), any());

        ReflectionTestUtils.setField(taskService, "transformSchemaAsyncService", asyncProbe);
        ReflectionTestUtils.setField(taskService, "transformSchemaService", syncProbe);
        try {
            // 传入 syncType=sync 但 DAG 含 DatabaseNode → 强制覆写为 migrate
            Map<String, Object> fromSync = new LinkedHashMap<>();
            fromSync.put("name", seed.uniqueName("tm01101-from-sync"));
            fromSync.put("syncType", TaskDto.SYNC_TYPE_SYNC);
            fromSync.put("dag", migrateDagPayload(srcConn.toHexString(), tgtConn.toHexString(), List.of("orders")));
            JsonNode resp1 = postCreateTask(fromSync, adminId.user());
            assertEquals("ok", resp1.path("code").asText(), "创建应成功: " + resp1);
            ObjectId id1 = trackTaskId(resp1);

            // 传入 syncType=null 且 DAG 含 DatabaseNode → 同样强制覆写为 migrate
            Map<String, Object> fromNull = new LinkedHashMap<>();
            fromNull.put("name", seed.uniqueName("tm01101-from-null"));
            fromNull.put("dag", migrateDagPayload(srcConn.toHexString(), tgtConn.toHexString(), List.of("orders")));
            JsonNode resp2 = postCreateTask(fromNull, adminId.user());
            assertEquals("ok", resp2.path("code").asText(), "创建应成功: " + resp2);
            ObjectId id2 = trackTaskId(resp2);

            assertAll("含 DatabaseNode 强制 migrate 且走异步推演",
                    () -> assertEquals(TaskDto.SYNC_TYPE_MIGRATE, seed.findTaskDoc(id1).getString("syncType")),
                    () -> assertEquals(TaskDto.SYNC_TYPE_MIGRATE, seed.findTaskDoc(id2).getString("syncType")),
                    () -> assertEquals(2, asyncCalls.get(), "2 次含 DatabaseNode 创建均应触发 transformSchemaAsyncService.transformSchema"),
                    () -> assertEquals(0, syncCalls.get(), "严禁误走 transformSchemaService.transformSchemaAndUpdateTask")
            );
        } finally {
            ReflectionTestUtils.setField(taskService, "transformSchemaAsyncService", originalAsync);
            ReflectionTestUtils.setField(taskService, "transformSchemaService", originalSync);
        }
    }

    @Test
    @DisplayName("TM-01.1-02 4 种 syncType 与空 syncType 默认参数及系统字段初始化")
    void tm01_1_02_shouldInitializeDefaultsAndSystemFieldsAcrossSyncTypes() throws Exception {
        List<String[]> cases = List.of(
                new String[]{TaskDto.SYNC_TYPE_SYNC, TaskDto.SYNC_TYPE_SYNC},
                new String[]{TaskDto.SYNC_TYPE_MIGRATE, TaskDto.SYNC_TYPE_MIGRATE},
                new String[]{TaskDto.SYNC_TYPE_LOG_COLLECTOR, TaskDto.SYNC_TYPE_LOG_COLLECTOR},
                new String[]{TaskDto.SYNC_TYPE_MEM_CACHE, TaskDto.SYNC_TYPE_MEM_CACHE},
                new String[]{null, TaskDto.SYNC_TYPE_SYNC}
        );

        for (String[] pair : cases) {
            String inputSyncType = pair[0];
            String expectedSyncType = pair[1];
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("name", seed.uniqueName("tm01102-" + (inputSyncType == null ? "null" : inputSyncType)));
            if (inputSyncType != null) {
                body.put("syncType", inputSyncType);
            }
            JsonNode resp = postCreateTask(body, adminId.user());
            assertEquals("ok", resp.path("code").asText(), "syncType=" + inputSyncType + " 创建应成功: " + resp);
            ObjectId taskId = trackTaskId(resp);

            Document doc = seed.findTaskDoc(taskId);
            assertNotNull(doc);
            assertAll("syncType=" + inputSyncType + " 默认字段校验",
                    () -> assertEquals(expectedSyncType, doc.getString("syncType")),
                    () -> assertEquals(TaskDto.TYPE_INITIAL_SYNC_CDC, doc.getString("type")),
                    () -> assertEquals("intelligent", doc.getString("deduplicWriteMode")),
                    () -> assertEquals(Boolean.TRUE, doc.getBoolean("isAutoCreateIndex")),
                    () -> assertEquals(Boolean.TRUE, doc.getBoolean("isStopOnError")),
                    () -> assertEquals(Boolean.FALSE, doc.getBoolean("shareCdcEnable")),
                    () -> assertEquals(Boolean.FALSE, doc.getBoolean("oldVersionTimezone")),
                    () -> assertEquals(Boolean.FALSE, doc.getBoolean("is_deleted")),
                    () -> assertEquals(List.of(), doc.getList("statuses", Object.class)),
                    () -> assertThat(doc.getString("editVersion")).isNotBlank(),
                    () -> assertThat(doc.getString("testTaskId")).isNotBlank(),
                    () -> assertThat(doc.getString("transformTaskId")).isNotBlank()
            );
        }
    }

    @Test
    @DisplayName("TM-01.1-03 显式非默认运行参数在 setDefault 中严格保留不被覆盖")
    void tm01_1_03_shouldPreserveExplicitNonDefaultRuntimeSettingsInSetDefault() throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", seed.uniqueName("tm01103-explicit"));
        body.put("syncType", TaskDto.SYNC_TYPE_SYNC);
        body.put("readBatchSize", 200);
        body.put("writeThreadSize", 4);
        body.put("processorThreadNum", 3);
        body.put("increaseReadSize", 10);
        body.put("increHysteresis", true);
        body.put("increOperationMode", true);
        body.put("increSyncConcurrency", true);
        body.put("isAutoCreateIndex", false);
        body.put("isFilter", true);
        body.put("isSchedule", true);
        body.put("isStopOnError", false);
        body.put("shareCdcEnable", true);
        body.put("type", TaskDto.TYPE_INITIAL_SYNC);
        body.put("deduplicWriteMode", "force");

        JsonNode resp = postCreateTask(body, adminId.user());
        assertEquals("ok", resp.path("code").asText(), "显式参数创建应成功: " + resp);
        ObjectId taskId = trackTaskId(resp);

        Document doc = seed.findTaskDoc(taskId);
        assertNotNull(doc);
        assertAll("14 个显式非默认运行参数必须逐字段保留",
                () -> assertEquals(200, doc.getInteger("readBatchSize")),
                () -> assertEquals(4, doc.getInteger("writeThreadSize")),
                () -> assertEquals(3, doc.getInteger("processorThreadNum")),
                () -> assertEquals(10, doc.getInteger("increaseReadSize")),
                () -> assertEquals(Boolean.TRUE, doc.getBoolean("increHysteresis")),
                () -> assertEquals(Boolean.TRUE, doc.getBoolean("increOperationMode")),
                () -> assertEquals(Boolean.TRUE, doc.getBoolean("increSyncConcurrency")),
                () -> assertEquals(Boolean.FALSE, doc.getBoolean("isAutoCreateIndex")),
                () -> assertEquals(Boolean.TRUE, doc.getBoolean("isFilter")),
                () -> assertEquals(Boolean.TRUE, doc.getBoolean("isSchedule")),
                () -> assertEquals(Boolean.FALSE, doc.getBoolean("isStopOnError")),
                () -> assertEquals(Boolean.TRUE, doc.getBoolean("shareCdcEnable")),
                () -> assertEquals(TaskDto.TYPE_INITIAL_SYNC, doc.getString("type")),
                () -> assertEquals("force", doc.getString("deduplicWriteMode"))
        );
    }

    @Test
    @DisplayName("TM-01.1-04 POST /api/Task 剥离客户端预填 id 与 status，不覆写原任务")
    void tm01_1_04_shouldStripClientSuppliedIdAndStatusOnPostCreate() throws Exception {
        String existingName = seed.uniqueName("tm01104-existing");
        ObjectId existingId = seed.seedTask(new Document()
                .append("name", existingName)
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("status", TaskDto.STATUS_RUNNING)
                .append("desc", "untouched-original")
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        String newName = seed.uniqueName("tm01104-new");
        Map<String, Object> body = baseTaskPayload(newName, TaskDto.SYNC_TYPE_SYNC);
        body.put("id", existingId.toHexString());
        body.put("status", TaskDto.STATUS_RUNNING);
        body.put("desc", "client-attempted-overwrite");

        JsonNode resp = postCreateTask(body, adminId.user());
        assertEquals("ok", resp.path("code").asText(), "POST /api/Task 应新建而非报错: " + resp);
        ObjectId createdId = trackTaskId(resp);

        Document createdDoc = seed.findTaskDoc(createdId);
        Document originalDoc = seed.findTaskDoc(existingId);
        assertAll("客户端预填 id 与 status 剥离验证",
                () -> assertNotEquals(existingId, createdId, "必须分配全新 _id"),
                () -> assertEquals(TaskDto.STATUS_EDIT, createdDoc.getString("status"), "新任务必须强制置 edit"),
                () -> assertEquals(newName, createdDoc.getString("name")),
                () -> assertEquals(TaskDto.STATUS_RUNNING, originalDoc.getString("status"), "原任务 status 不得被覆写"),
                () -> assertEquals("untouched-original", originalDoc.getString("desc"), "原任务 desc 不得被覆写")
        );
    }

    @Test
    @DisplayName("TM-01.1-05 Cron 表达式开关门控与合法 Quartz 表达式放行")
    void tm01_1_05_shouldGateCronValidationByFlagAndAllowValidQuartzCron() throws Exception {
        // 1. crontabExpressionFlag=false 传非法表达式 → 放行
        Map<String, Object> flagFalse = baseTaskPayload(seed.uniqueName("tm01105-false"), TaskDto.SYNC_TYPE_SYNC);
        flagFalse.put("crontabExpressionFlag", false);
        flagFalse.put("crontabExpression", "not-a-cron");
        JsonNode respFalse = postCreateTask(flagFalse, adminId.user());
        assertEquals("ok", respFalse.path("code").asText());
        ObjectId idFalse = trackTaskId(respFalse);
        assertEquals("not-a-cron", seed.findTaskDoc(idFalse).getString("crontabExpression"));

        // 2. crontabExpressionFlag=null 传非法表达式 → 放行
        Map<String, Object> flagNull = baseTaskPayload(seed.uniqueName("tm01105-null"), TaskDto.SYNC_TYPE_SYNC);
        flagNull.put("crontabExpression", "still-not-a-cron");
        JsonNode respNull = postCreateTask(flagNull, adminId.user());
        assertEquals("ok", respNull.path("code").asText());
        trackTaskId(respNull);

        // 3. crontabExpressionFlag=true + 合法 Quartz Cron → 放行并原样保留
        String validCron = "0 0/5 * * * ?";
        Map<String, Object> flagTrueValid = baseTaskPayload(seed.uniqueName("tm01105-valid"), TaskDto.SYNC_TYPE_SYNC);
        flagTrueValid.put("crontabExpressionFlag", true);
        flagTrueValid.put("crontabExpression", validCron);
        JsonNode respValid = postCreateTask(flagTrueValid, adminId.user());
        assertEquals("ok", respValid.path("code").asText());
        ObjectId idValid = trackTaskId(respValid);
        assertEquals(validCron, seed.findTaskDoc(idValid).getString("crontabExpression"));
        assertEquals(Boolean.TRUE, seed.findTaskDoc(idValid).getBoolean("crontabExpressionFlag"));

        // 4. crontabExpressionFlag=true + 非法 Cron → 抛 Task.CronError 且 0 新增
        String badName = seed.uniqueName("tm01105-bad");
        Map<String, Object> flagTrueBad = baseTaskPayload(badName, TaskDto.SYNC_TYPE_SYNC);
        flagTrueBad.put("crontabExpressionFlag", true);
        flagTrueBad.put("crontabExpression", "invalid-cron-expr");
        JsonNode respBad = postCreateTask(flagTrueBad, adminId.user());
        assertEquals("Task.CronError", respBad.path("code").asText());
        assertEquals(0L, seed.countTasksByName(badName));
    }

    @Test
    @DisplayName("TM-01.1-06 CacheNode 创建剥离来路 cacheKeyRevision、按 type 归一化并初始化 syncPoints")
    void tm01_1_06_shouldStripIncomingCacheKeyRevisionAndInitSyncPointsForCacheNode() throws Exception {
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("c6-src"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());

        // 1. 原 type=initial_sync+cdc → 保留 initial_sync+cdc，但来路 cacheKeyRevision 必须清空
        Map<String, Object> keepInitCdc = new LinkedHashMap<>();
        keepInitCdc.put("name", seed.uniqueName("tm01106-initcdc"));
        keepInitCdc.put("syncType", TaskDto.SYNC_TYPE_MEM_CACHE);
        keepInitCdc.put("type", TaskDto.TYPE_INITIAL_SYNC_CDC);
        keepInitCdc.put("dag", cacheDagPayload("src-node-a", "users", srcConn.toHexString(), "cache-a", "forged-rev-001"));
        JsonNode r1 = postCreateTask(keepInitCdc, adminId.user());
        assertEquals("ok", r1.path("code").asText(), "initial_sync+cdc 缓存任务创建应成功: " + r1);
        ObjectId id1 = trackTaskId(r1);

        // 2. 原 type=initial_sync → 强制置 cdc，且清空 cacheKeyRevision
        Map<String, Object> fromInitOnly = new LinkedHashMap<>();
        fromInitOnly.put("name", seed.uniqueName("tm01106-initonly"));
        fromInitOnly.put("syncType", TaskDto.SYNC_TYPE_MEM_CACHE);
        fromInitOnly.put("type", TaskDto.TYPE_INITIAL_SYNC);
        fromInitOnly.put("dag", cacheDagPayload("src-node-b", "orders", srcConn.toHexString(), "cache-b", "forged-rev-002"));
        JsonNode r2 = postCreateTask(fromInitOnly, adminId.user());
        assertEquals("ok", r2.path("code").asText());
        ObjectId id2 = trackTaskId(r2);

        Document doc1 = seed.findTaskDoc(id1);
        Document doc2 = seed.findTaskDoc(id2);
        Document cacheNode1 = findNodeDocById(doc1, "cache-a");
        Document cacheNode2 = findNodeDocById(doc2, "cache-b");
        List<Document> syncPoints1 = doc1.getList("syncPoints", Document.class);
        List<Document> syncPoints2 = doc2.getList("syncPoints", Document.class);

        assertAll("CacheNode 剥离 cacheKeyRevision、type 归一化与 syncPoints 初始化",
                () -> assertEquals(TaskDto.TYPE_INITIAL_SYNC_CDC, doc1.getString("type")),
                () -> assertNull(cacheNode1.get("cacheKeyRevision"), "伪造 cacheKeyRevision 必须清空"),
                () -> assertEquals(TaskDto.TYPE_CDC, doc2.getString("type")),
                () -> assertNull(cacheNode2.get("cacheKeyRevision"), "伪造 cacheKeyRevision 必须清空"),
                () -> assertEquals(1, syncPoints1.size()),
                () -> assertEquals("current", syncPoints1.get(0).getString("pointType")),
                () -> assertEquals("src-node-a", syncPoints1.get(0).getString("nodeId")),
                () -> assertEquals("users", syncPoints1.get(0).getString("nodeName")),
                () -> assertEquals(srcConn.toHexString(), syncPoints1.get(0).getString("connectionId")),
                () -> assertEquals(1, syncPoints2.size()),
                () -> assertEquals("current", syncPoints2.get(0).getString("pointType")),
                () -> assertEquals("src-node-b", syncPoints2.get(0).getString("nodeId")),
                () -> assertEquals("orders", syncPoints2.get(0).getString("nodeName")),
                () -> assertEquals(srcConn.toHexString(), syncPoints2.get(0).getString("connectionId"))
        );
    }

    @Test
    @DisplayName("TM-01.1-07 POST /api/Task 补全默认任务级与节点级告警配置且按 key 去重")
    void tm01_1_07_shouldSupplementDefaultTaskAndNodeAlarmsWithoutDuplicates() throws Exception {
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("al-src"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("al-tgt"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());

        Object origSettingSvc = ReflectionTestUtils.getField(taskSaveService, "alarmSettingService");
        Object origRuleSvc = ReflectionTestUtils.getField(taskSaveService, "alarmRuleService");
        boolean patchedOssStub = !isEnterpriseRuntime();
        if (patchedOssStub) {
            AlarmSettingService settingProvider = mock(AlarmSettingService.class);
            when(settingProvider.findAllAlarmSetting(any())).thenReturn(allStandardAlarmSettings());
            AlarmRuleService ruleProvider = mock(AlarmRuleService.class);
            when(ruleProvider.findAllAlarm(any())).thenReturn(allStandardAlarmRules());
            ReflectionTestUtils.setField(taskSaveService, "alarmSettingService", settingProvider);
            ReflectionTestUtils.setField(taskSaveService, "alarmRuleService", ruleProvider);
        }
        try {
            Map<String, Object> dag = new LinkedHashMap<>();
            Map<String, Object> srcNode = Map.of("id", "src-al", "type", "table", "name", "orders",
                    "connectionId", srcConn.toHexString(), "tableName", "orders", "databaseType", "Mysql");
            Map<String, Object> procNode = Map.of("id", "proc-al", "type", "field_rename_processor", "name", "rename-fields");
            Map<String, Object> tgtNode = Map.of("id", "tgt-al", "type", "table", "name", "orders_out",
                    "connectionId", tgtConn.toHexString(), "tableName", "orders_out", "databaseType", "Mysql");
            dag.put("nodes", List.of(srcNode, procNode, tgtNode));
            dag.put("edges", List.of(
                    Map.of("source", "src-al", "target", "proc-al"),
                    Map.of("source", "proc-al", "target", "tgt-al")));

            Map<String, Object> body = new LinkedHashMap<>();
            body.put("name", seed.uniqueName("tm01107-alarms"));
            body.put("syncType", TaskDto.SYNC_TYPE_SYNC);
            body.put("dag", dag);

            JsonNode resp = postCreateTask(body, adminId.user());
            assertEquals("ok", resp.path("code").asText(), "告警补全创建应成功: " + resp);
            ObjectId taskId = trackTaskId(resp);

            Document doc = seed.findTaskDoc(taskId);
            List<Document> taskAlarms = doc.getList("alarmSettings", Document.class);
            List<Document> taskRules = doc.getList("alarmRules", Document.class);
            List<String> keys = taskAlarms == null ? List.of() : taskAlarms.stream().map(d -> d.getString("key")).toList();
            List<String> expectedOrder = List.of(
                    AlarmKeyEnum.TASK_STATUS_ERROR.name(),
                    AlarmKeyEnum.TASK_FULL_COMPLETE.name(),
                    AlarmKeyEnum.TASK_INCREMENT_START.name(),
                    AlarmKeyEnum.TASK_INCREMENT_DELAY.name(),
                    AlarmKeyEnum.TASK_INSPECT_DIFFERENCE.name(),
                    AlarmKeyEnum.TASK_RETRY_WARN.name(),
                    AlarmKeyEnum.TASK_SOURCE_NO_INCREMENTAL_EVENT.name(),
                    AlarmKeyEnum.TASK_DATA_INTEGRITY_RISK.name(),
                    AlarmKeyEnum.TASK_DDL_WARNING.name()
            );

            Document srcPersisted = findNodeDocById(doc, "src-al");
            Document procPersisted = findNodeDocById(doc, "proc-al");
            List<String> srcAlarmKeys = extractKeys(srcPersisted.getList("alarmSettings", Document.class));
            List<String> procAlarmKeys = extractKeys(procPersisted.getList("alarmSettings", Document.class));
            List<String> ruleKeys = extractKeys(taskRules);

            assertAll("任务级与节点级告警补全与顺序去重",
                    () -> assertEquals(expectedOrder, keys, "8 类基础告警 + 末尾 TASK_DDL_WARNING 必须保序且无重复"),
                    () -> assertEquals(keys.size(), keys.stream().distinct().count(), "禁止出现重复告警 key"),
                    () -> assertTrue(ruleKeys.contains(AlarmKeyEnum.TASK_INCREMENT_DELAY.name())),
                    () -> assertTrue(ruleKeys.contains(AlarmKeyEnum.TASK_RETRY_WARN.name())),
                    () -> assertEquals(List.of(AlarmKeyEnum.DATANODE_AVERAGE_HANDLE_CONSUME.name()), srcAlarmKeys),
                    () -> assertEquals(List.of(AlarmKeyEnum.PROCESSNODE_AVERAGE_HANDLE_CONSUME.name()), procAlarmKeys)
            );
        } finally {
            if (patchedOssStub) {
                ReflectionTestUtils.setField(taskSaveService, "alarmSettingService", origSettingSvc);
                ReflectionTestUtils.setField(taskSaveService, "alarmRuleService", origRuleSvc);
            }
        }
    }

    @Test
    @DisplayName("TM-01.1-08 beforeSave 剥离节点内联 schema 并自动填充 MergeTableNode isArray 标记")
    void tm01_1_08_shouldStripNodeInlineSchemaAndAutoFillMergeTableArrayFlags() throws Exception {
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("mg-src"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("mg-tgt"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());

        Map<String, Object> srcNode = new LinkedHashMap<>();
        srcNode.put("id", "mg-src-1");
        srcNode.put("type", "table");
        srcNode.put("name", "orders");
        srcNode.put("connectionId", srcConn.toHexString());
        srcNode.put("tableName", "orders");
        srcNode.put("databaseType", "Mysql");
        srcNode.put("schema", Map.of("name", "inline-schema-should-strip"));
        srcNode.put("outputSchema", Map.of("name", "inline-output-should-strip"));

        Map<String, Object> grandChild = new LinkedHashMap<>();
        grandChild.put("id", "gc-1");
        grandChild.put("tableName", "order_tags");
        grandChild.put("mergeType", "appendWrite");
        grandChild.put("isArray", true);

        Map<String, Object> child = new LinkedHashMap<>();
        child.put("id", "child-1");
        child.put("tableName", "order_items");
        child.put("mergeType", "updateOrInsert");
        child.put("isArray", false);
        child.put("children", List.of(grandChild));

        Map<String, Object> rootMerge = new LinkedHashMap<>();
        rootMerge.put("id", "root-1");
        rootMerge.put("tableName", "orders");
        rootMerge.put("mergeType", "updateIntoArray");
        rootMerge.put("isArray", true);
        rootMerge.put("children", List.of(child));

        Map<String, Object> mergeNode = new LinkedHashMap<>();
        mergeNode.put("id", "mg-proc-1");
        mergeNode.put("type", "merge_table_processor");
        mergeNode.put("name", "merge-orders");
        mergeNode.put("mergeProperties", List.of(rootMerge));

        Map<String, Object> tgtNode = new LinkedHashMap<>();
        tgtNode.put("id", "mg-tgt-1");
        tgtNode.put("type", "table");
        tgtNode.put("name", "orders_merged");
        tgtNode.put("connectionId", tgtConn.toHexString());
        tgtNode.put("tableName", "orders_merged");
        tgtNode.put("databaseType", "Mysql");

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", seed.uniqueName("tm01108-merge"));
        body.put("syncType", TaskDto.SYNC_TYPE_SYNC);
        body.put("dag", Map.of(
                "nodes", List.of(srcNode, mergeNode, tgtNode),
                "edges", List.of(
                        Map.of("source", "mg-src-1", "target", "mg-proc-1"),
                        Map.of("source", "mg-proc-1", "target", "mg-tgt-1"))));

        JsonNode resp = postCreateTask(body, adminId.user());
        assertEquals("ok", resp.path("code").asText(), "含 MergeTableNode 创建应成功: " + resp);
        ObjectId taskId = trackTaskId(resp);

        Document doc = seed.findTaskDoc(taskId);
        Document persistedSrc = findNodeDocById(doc, "mg-src-1");
        Document persistedMerge = findNodeDocById(doc, "mg-proc-1");
        List<Document> mergeProps = persistedMerge.getList("mergeProperties", Document.class);
        Document persistedRoot = mergeProps.get(0);
        Document persistedChild = persistedRoot.getList("children", Document.class).get(0);
        Document persistedGrandChild = persistedChild.getList("children", Document.class).get(0);

        assertAll("内联 schema 剥离与 MergeTableNode isArray 递归回填",
                () -> assertNull(persistedSrc.get("schema"), "beforeSave 必须剥离节点 schema"),
                () -> assertNull(persistedSrc.get("outputSchema"), "beforeSave 必须剥离节点 outputSchema"),
                () -> assertEquals(Boolean.FALSE, persistedRoot.getBoolean("isArray"), "根属性 parentUpdateArray=false -> isArray=false"),
                () -> assertEquals(Boolean.TRUE, persistedChild.getBoolean("isArray"), "父为 updateIntoArray -> 子 isArray=true"),
                () -> assertEquals(Boolean.FALSE, persistedGrandChild.getBoolean("isArray"), "子为 updateOrInsert -> 孙 isArray=false")
        );
    }

    @Test
    @DisplayName("TM-01.1-09 POST /api/Task/checkName 空白拦截、自身排除与软删放行")
    void tm01_1_09_shouldCheckNameForBlankSelfExclusionAndSoftDeletedRelease() throws Exception {
        String existingName = seed.uniqueName("tm01109-live");
        ObjectId liveId = seed.seedTask(new Document()
                .append("name", existingName)
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        String deletedName = seed.uniqueName("tm01109-deleted");
        seed.seedTask(new Document()
                .append("name", deletedName)
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("is_deleted", true)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        // 空串与纯空白 → data=true（视为不可用）
        assertCheckNameResult(Map.of("name", ""), true);
        assertCheckNameResult(Map.of("name", "   "), true);
        // 已有同名且携带自身 id → data=false（可用）
        assertCheckNameResult(Map.of("name", existingName, "id", liveId.toHexString()), false);
        // 已有同名但不带 id → data=true（重复不可用）
        assertCheckNameResult(Map.of("name", existingName), true);
        // 仅存在 is_deleted=true 同名 → data=false（放行可用）
        assertCheckNameResult(Map.of("name", deletedName), false);
    }

    @Test
    @DisplayName("TM-01.1-10 rename 与 updateInfo 同名幂等、仅改描述与撞名原子回滚")
    void tm01_1_10_shouldSupportIdempotentRenameDescOnlyUpdateAndRejectConflictAtomically() throws Exception {
        String nameA = seed.uniqueName("tm01110-a");
        String nameB = seed.uniqueName("tm01110-b");
        ObjectId idA = seed.seedTask(new Document()
                .append("name", nameA)
                .append("desc", "init-desc-a")
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        seed.seedTask(new Document()
                .append("name", nameB)
                .append("desc", "init-desc-b")
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        // 回拨 last_updated，用于验证 rename 同名早返不改库
        seed.backdateField(TmTestData.COLL_TASK, idA, "last_updated", java.time.Duration.ofHours(2));
        Object lastUpdatedBefore = seed.findTaskDoc(idA).get("last_updated");

        // 1. rename 传入原名 → 幂等早返不改库
        mockMvc.perform(asUser(patch("/api/Task/rename/" + idA.toHexString())
                        .param("newName", nameA), adminId.user()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));
        assertEquals(lastUpdatedBefore, seed.findTaskDoc(idA).get("last_updated"), "rename 传原名应幂等早返不写库");

        // 2. rename 改为他任务名 → 抛 Task.RepeatName
        mockMvc.perform(asUser(patch("/api/Task/rename/" + idA.toHexString())
                        .param("newName", nameB), adminId.user()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("Task.RepeatName"));
        assertEquals(nameA, seed.findTaskDoc(idA).getString("name"));

        // 3. updateInfo 仅改 desc（newName 维持原名）→ 成功落库不撞名
        mockMvc.perform(asUser(patch("/api/Task/updateInfo/" + idA.toHexString())
                        .param("newName", nameA)
                        .param("desc", "updated-desc-only"), adminId.user()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));
        assertEquals("updated-desc-only", seed.findTaskDoc(idA).getString("desc"));

        // 4. updateInfo 同时改名与 desc 且新名撞他任务 → 抛 Task.RepeatName 且原 desc 不被部分写入
        mockMvc.perform(asUser(patch("/api/Task/updateInfo/" + idA.toHexString())
                        .param("newName", nameB)
                        .param("desc", "should-not-persist"), adminId.user()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("Task.RepeatName"));

        Document afterConflict = seed.findTaskDoc(idA);
        assertEquals(nameA, afterConflict.getString("name"));
        assertEquals("updated-desc-only", afterConflict.getString("desc"), "撞名拒绝后 desc 严禁被部分写入");
    }

    @Test
    @DisplayName("TM-01.1-11 多租户与非 Root 用户命名及读写隔离")
    void tm01_1_11_shouldIsolateTaskNamingAndQueriesAcrossTenantsAndNonRootUsers() throws Exception {
        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        UserDetail tenantA = tenants.tenantA().user();
        UserDetail tenantB = tenants.tenantB().user();

        String sharedName = seed.uniqueName("tm01111-shared");
        JsonNode createdA = postCreateTask(baseTaskPayload(sharedName, TaskDto.SYNC_TYPE_SYNC), tenantA);
        assertEquals("ok", createdA.path("code").asText());
        ObjectId taskAId = trackTaskId(createdA);

        // 租户 B checkName 放行（返回 false）且可同名新建
        mockMvc.perform(asUser(post("/api/Task/checkName")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(Map.of("name", sharedName))), tenantB))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data").value(false));

        JsonNode createdB = postCreateTask(baseTaskPayload(sharedName, TaskDto.SYNC_TYPE_SYNC), tenantB);
        assertEquals("ok", createdB.path("code").asText(), "租户 B 创建与租户 A 同名的任务必须放行");
        ObjectId taskBId = trackTaskId(createdB);

        // 跨租户互不可查（通过 Service/Repository 真实多租户过滤验证）
        assertNull(taskService.findById(taskAId, tenantB), "租户 B 不得查到租户 A 的任务");
        assertNull(taskService.findById(taskBId, tenantA), "租户 A 不得查到租户 B 的任务");
        mockMvc.perform(asUser(get("/api/Task/" + taskAId.toHexString()), tenantB))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data").doesNotExist());

        // BaseRepository#applyUserDetail(Criteria, UserDetail) 对非 Root 用户注入 customerId + createBy
        UserDetail sameTenantOtherNonRoot = auth.regularUser(tenants.tenantA().tenantId()).user();
        assertFalse(sameTenantOtherNonRoot.isRoot());
        Criteria criteria = ((BaseRepository<?, ?>) taskRepository).applyUserDetail(new Criteria(), sameTenantOtherNonRoot);
        Document criteriaDoc = criteria.getCriteriaObject();
        assertAll("BaseRepository#applyUserDetail(Criteria) 租户与非 Root 隔离条件",
                () -> assertEquals(sameTenantOtherNonRoot.getCustomerId(), criteriaDoc.getString("customerId")),
                () -> assertEquals(sameTenantOtherNonRoot.getUserId(), criteriaDoc.getString("createBy"))
        );

        // BaseRepository#applyUserDetail(Query, UserDetail) 必注 customId；Enterprise 下同租户非 Root 无权查他人任务
        Query query = ((BaseRepository<?, ?>) taskRepository).applyUserDetail(new Query(), sameTenantOtherNonRoot);
        assertEquals(sameTenantOtherNonRoot.getCustomerId(), query.getQueryObject().getString("customId"));
        if (isEnterpriseRuntime()) {
            assertNull(taskService.findById(taskAId, sameTenantOtherNonRoot),
                    "Enterprise 模式下同租户非 Root 未授权用户不得查到他人任务");
        }
    }

    @Test
    @DisplayName("TM-01.1-12 创建含 MigrateDateProcessorNode 且源定义缺所选类型时阻断落库")
    void tm01_1_12_shouldBlockMigrateCreateWithUnsupportedDateProcessorDataType() throws Exception {
        String customDbType = "ItCustomDb_" + shortTag();
        String pdkHash = "pdk-hash-" + shortTag();
        // 播种自定义源定义（expression 仅含 DATETIME，不含 UNSUPPORTED_TIMESTAMP）
        seed.seedRawBson(TmTestData.COLL_DATABASE_TYPES, new Document()
                .append("pdkId", "it-date-pdk-" + shortTag())
                .append("pdkHash", pdkHash)
                .append("pdkType", "pdk")
                .append("type", customDbType)
                .append("name", customDbType)
                .append("scope", "public")
                .append("expression", "{\"DATETIME\":{\"to\":\"TapDateTime\"}}")
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", new java.util.Date())
                .append("last_updated", new java.util.Date()));

        ObjectId srcConn = seed.seedConnection(seed.uniqueName("date-src"), customDbType, pdkHash, Map.of("host", "127.0.0.1"), adminId.user());
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("date-tgt"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());

        long countBefore = mongoTemplate.getCollection(TmTestData.COLL_TASK).countDocuments(
                new Document("customId", adminId.user().getCustomerId()));

        String blockedName = seed.uniqueName("tm01112-invalid-date");
        Map<String, Object> invalidPayload = new LinkedHashMap<>();
        invalidPayload.put("name", blockedName);
        invalidPayload.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        invalidPayload.put("dag", migrateDateDagPayload(srcConn.toHexString(), tgtConn.toHexString(),
                List.of("DATETIME", "UNSUPPORTED_TIMESTAMP")));

        JsonNode blockedResp = postCreateTask(invalidPayload, adminId.user());
        assertEquals("Task.DateProcessConfigInvalid", blockedResp.path("code").asText(),
                "缺失所选日期类型必须返回 Task.DateProcessConfigInvalid: " + blockedResp);

        long countAfter = mongoTemplate.getCollection(TmTestData.COLL_TASK).countDocuments(
                new Document("customId", adminId.user().getCustomerId()));
        assertEquals(countBefore, countAfter, "校验失败发生在 save 之前，严禁脏落库");

        // 正向对照：仅选择受支持的 DATETIME 放行创建
        String validName = seed.uniqueName("tm01112-valid-date");
        Map<String, Object> validPayload = new LinkedHashMap<>();
        validPayload.put("name", validName);
        validPayload.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        validPayload.put("dag", migrateDateDagPayload(srcConn.toHexString(), tgtConn.toHexString(), List.of("DATETIME")));

        JsonNode validResp = postCreateTask(validPayload, adminId.user());
        assertEquals("ok", validResp.path("code").asText(), "受支持日期类型应放行创建: " + validResp);
        trackTaskId(validResp);
    }

    // ==================== Helpers ====================

    private JsonNode postCreateTask(Map<String, Object> payload, UserDetail user) throws Exception {
        String content = mockMvc.perform(asUser(post("/api/Task")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(payload)), user))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        return MAPPER.readTree(content);
    }

    private void assertCheckNameResult(Map<String, Object> req, boolean expected) throws Exception {
        mockMvc.perform(asUser(post("/api/Task/checkName")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(req)), adminId.user()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data").value(expected));
    }

    private ObjectId trackTaskId(JsonNode resp) {
        String idHex = resp.path("data").path("id").asText();
        assertThat(idHex).isNotBlank();
        ObjectId id = new ObjectId(idHex);
        seed.track(TmTestData.COLL_TASK, id);
        return id;
    }

    private static Map<String, Object> baseTaskPayload(String name, String syncType) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("name", name);
        map.put("syncType", syncType);
        map.put("type", TaskDto.TYPE_INITIAL_SYNC_CDC);
        return map;
    }

    private static Map<String, Object> migrateDagPayload(String srcConnId, String tgtConnId, List<String> tables) {
        Map<String, Object> src = new LinkedHashMap<>();
        src.put("id", "db-src-1");
        src.put("type", "database");
        src.put("name", "src-db");
        src.put("connectionId", srcConnId);
        src.put("databaseType", "Mysql");
        src.put("migrateTableSelectType", "custom");
        src.put("tableNames", tables);

        Map<String, Object> tgt = new LinkedHashMap<>();
        tgt.put("id", "db-tgt-1");
        tgt.put("type", "database");
        tgt.put("name", "tgt-db");
        tgt.put("connectionId", tgtConnId);
        tgt.put("databaseType", "Mysql");

        return Map.of(
                "nodes", List.of(src, tgt),
                "edges", List.of(Map.of("source", "db-src-1", "target", "db-tgt-1")));
    }

    private static Map<String, Object> migrateDateDagPayload(String srcConnId, String tgtConnId, List<String> dataTypes) {
        Map<String, Object> src = new LinkedHashMap<>();
        src.put("id", "date-src-1");
        src.put("type", "database");
        src.put("name", "src-db");
        src.put("connectionId", srcConnId);
        src.put("migrateTableSelectType", "custom");
        src.put("tableNames", List.of("events"));

        Map<String, Object> dateProc = new LinkedHashMap<>();
        dateProc.put("id", "date-proc-1");
        dateProc.put("type", "migrate_date_processor");
        dateProc.put("name", "date-proc");
        dateProc.put("dataTypes", dataTypes);
        dateProc.put("add", true);
        dateProc.put("hours", 8);

        Map<String, Object> tgt = new LinkedHashMap<>();
        tgt.put("id", "date-tgt-1");
        tgt.put("type", "database");
        tgt.put("name", "tgt-db");
        tgt.put("connectionId", tgtConnId);
        tgt.put("databaseType", "Mysql");

        return Map.of(
                "nodes", List.of(src, dateProc, tgt),
                "edges", List.of(
                        Map.of("source", "date-src-1", "target", "date-proc-1"),
                        Map.of("source", "date-proc-1", "target", "date-tgt-1")));
    }

    private static Map<String, Object> cacheDagPayload(
            String srcNodeId, String tableName, String srcConnId, String cacheNodeId, String forgedRevision) {
        Map<String, Object> src = new LinkedHashMap<>();
        src.put("id", srcNodeId);
        src.put("type", "table");
        src.put("name", tableName);
        src.put("connectionId", srcConnId);
        src.put("tableName", tableName);
        src.put("databaseType", "Mysql");

        Map<String, Object> cache = new LinkedHashMap<>();
        cache.put("id", cacheNodeId);
        cache.put("type", "mem_cache");
        cache.put("catalog", "memCache");
        cache.put("name", "cache-" + tableName);
        cache.put("cacheName", "cache-" + tableName);
        cache.put("cacheKeys", "id");
        if (forgedRevision != null) {
            cache.put("cacheKeyRevision", forgedRevision);
        }

        return Map.of(
                "nodes", List.of(src, cache),
                "edges", List.of(Map.of("source", srcNodeId, "target", cacheNodeId)));
    }

    private static Document findNodeDocById(Document taskDoc, String nodeId) {
        Document dag = taskDoc.get("dag", Document.class);
        assertNotNull(dag, "dag 不能为空");
        List<Document> nodes = dag.getList("nodes", Document.class);
        assertNotNull(nodes, "dag.nodes 不能为空");
        return nodes.stream()
                .filter(n -> Objects.equals(nodeId, n.getString("id")))
                .findFirst()
                .orElseThrow(() -> new AssertionError("未找到节点: " + nodeId));
    }

    private static List<String> extractKeys(List<Document> docs) {
        if (docs == null) {
            return List.of();
        }
        List<String> out = new ArrayList<>();
        for (Document doc : docs) {
            out.add(doc.getString("key"));
        }
        return out;
    }

    private static List<AlarmSettingDto> allStandardAlarmSettings() {
        List<AlarmKeyEnum> keys = List.of(
                AlarmKeyEnum.TASK_STATUS_ERROR,
                AlarmKeyEnum.TASK_FULL_COMPLETE,
                AlarmKeyEnum.TASK_INCREMENT_START,
                AlarmKeyEnum.TASK_INCREMENT_DELAY,
                AlarmKeyEnum.TASK_INSPECT_DIFFERENCE,
                AlarmKeyEnum.TASK_RETRY_WARN,
                AlarmKeyEnum.TASK_SOURCE_NO_INCREMENTAL_EVENT,
                AlarmKeyEnum.TASK_DATA_INTEGRITY_RISK,
                AlarmKeyEnum.TASK_DDL_WARNING,
                AlarmKeyEnum.DATANODE_AVERAGE_HANDLE_CONSUME,
                AlarmKeyEnum.PROCESSNODE_AVERAGE_HANDLE_CONSUME
        );
        List<AlarmSettingDto> list = new ArrayList<>();
        for (AlarmKeyEnum key : keys) {
            AlarmSettingDto dto = new AlarmSettingDto();
            dto.setKey(key);
            dto.setOpen(true);
            dto.setNotify(List.of(NotifyEnum.SYSTEM));
            list.add(dto);
        }
        return list;
    }

    private static List<AlarmRuleDto> allStandardAlarmRules() {
        List<AlarmKeyEnum> keys = List.of(
                AlarmKeyEnum.TASK_INCREMENT_DELAY,
                AlarmKeyEnum.TASK_RETRY_WARN,
                AlarmKeyEnum.DATANODE_AVERAGE_HANDLE_CONSUME,
                AlarmKeyEnum.PROCESSNODE_AVERAGE_HANDLE_CONSUME
        );
        List<AlarmRuleDto> list = new ArrayList<>();
        for (AlarmKeyEnum key : keys) {
            AlarmRuleDto dto = new AlarmRuleDto();
            dto.setKey(key);
            dto.setMs(60000);
            dto.setTimes(3);
            dto.setPoint(1);
            dto.setEqualsFlag(1);
            list.add(dto);
        }
        return list;
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}
