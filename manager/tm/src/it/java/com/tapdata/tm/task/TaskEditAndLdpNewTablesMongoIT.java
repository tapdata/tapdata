package com.tapdata.tm.task;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.process.MigrateFieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.TableRenameProcessNode;
import com.tapdata.tm.commons.dag.vo.TableFieldInfo;
import com.tapdata.tm.commons.dag.vo.TableRenameTableInfo;
import com.tapdata.tm.commons.metrics.MetricCons;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TableIndexColumn;
import com.tapdata.tm.commons.schema.TransformerWsMessageResult;
import com.tapdata.tm.commons.schema.bean.SourceTypeEnum;
import com.tapdata.tm.commons.task.constant.AlarmKeyEnum;
import com.tapdata.tm.commons.task.constant.NotifyEnum;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.alarm.AlarmSettingVO;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.commons.util.MetaDataBuilderUtils;
import com.tapdata.tm.commons.util.MetaType;
import com.tapdata.tm.commons.util.NoPrimaryKeyTableSelectType;
import com.tapdata.tm.commons.util.NoPrimaryKeyVirtualField;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.monitor.constant.Granularity;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import com.tapdata.tm.monitor.service.MeasurementServiceV2;
import com.tapdata.tm.statemachine.enums.DataFlowEvent;
import com.tapdata.tm.statemachine.model.StateMachineResult;
import com.tapdata.tm.statemachine.service.StateMachineService;
import com.tapdata.tm.task.service.TaskSaveService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.task.service.TransformSchemaAsyncService;
import com.tapdata.tm.task.service.TransformSchemaService;
import com.tapdata.tm.task.service.impl.TaskSaveServiceImpl;
import com.tapdata.tm.utils.MetadataInstancesFilterUtil;
import io.tapdata.entity.schema.partition.TapPartition;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.entity.utils.ObjectSerializable;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.MediaType;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.PatternSyntaxException;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * TM-01.2（tapdata/tapdata-baseit#2，PR 改动触发，27 条原子用例）：
 * 任务编辑、乐观锁 editVersion、并发 CAS、confirm 保存、停机/运行态加减表 ldpNewTables 双路径计算、
 * v3.3 P1 多节点 batchOffset 稳定性、删表指标与 offset 清理、共享缓存写守卫与键空间版本推进。
 */
@Tag("tm-l1")
@DisplayName("TM-01.2 任务编辑、乐观锁 editVersion、确认保存与停机/运行态加减表（L1 真 Mongo）")
class TaskEditAndLdpNewTablesMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Autowired
    private TaskServiceImpl taskService;

    @Autowired
    private TransformSchemaService transformSchemaService;

    @Autowired
    private TaskSaveService taskSaveService;

    @Autowired
    private StateMachineService stateMachineService;

    @Autowired
    private MeasurementServiceV2 measurementServiceV2;

    private MultiTenantAuthFixture.Identity adminId;
    private ObjectId srcConnId;
    private ObjectId tgtConnId;

    @BeforeEach
    void setUpFixtures() {
        seed.forceBuildProfile("DAAS");
        adminId = auth.admin("tm012-" + shortTag());
        srcConnId = seed.seedConnection(seed.uniqueName("tm012-src"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());
        tgtConnId = seed.seedConnection(seed.uniqueName("tm012-tgt"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());
    }

    // ==================== TM-01-03 ====================

    @Test
    @DisplayName("TM-01-03 任务编辑乐观锁 editVersion 防并发覆盖、保留受保护字段与无 Edit 权限校验")
    void tm01_03_shouldAdvanceEditVersionPreserveProtectedFieldsRejectStaleAndCheckPermission() throws Exception {
        String taskName = seed.uniqueName("tm0103-lock");
        ObjectId taskId = seed.seedMigrateTask(taskName, TaskDto.STATUS_EDIT, srcConnId, tgtConnId, List.of("orders"), adminId.user());

        String initEditVer = "ver-init-100";
        String tabAPage = "page-A";
        String tabBPage = "page-B";
        Document protectedReceiver = new Document("type", "EMAIL").append("email", "ops@tapdata.it").append("name", "Ops");
        List<String> protectedEmails = List.of("alert@tapdata.it");

        mongoTemplate.updateFirst(
                Query.query(Criteria.where("_id").is(taskId)),
                new Update()
                        .set("editVersion", initEditVer)
                        .set("pageVersion", tabAPage)
                        .set("oldVersionTimezone", true)
                        .set("desc", "v0")
                        .set("alarmReceivers", List.of(protectedReceiver))
                        .set("emailReceivers", protectedEmails),
                TmTestData.COLL_TASK);

        // 1. 合法编辑推进 editVersion，保留 alarmReceivers / emailReceivers / oldVersionTimezone
        Map<String, Object> patchA = new LinkedHashMap<>();
        patchA.put("id", taskId.toHexString());
        patchA.put("name", taskName);
        patchA.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        patchA.put("editVersion", initEditVer);
        patchA.put("pageVersion", tabAPage);
        patchA.put("oldVersionTimezone", false);
        patchA.put("desc", "v1-tabA");
        patchA.put("alarmReceivers", List.of(Map.of("type", "EMAIL", "email", "evil@test.io")));
        patchA.put("emailReceivers", List.of("evil@test.io"));

        HttpResponse<String> respA = httpPatchJson("/api/Task", MAPPER.writeValueAsString(patchA), adminId.bearerHeaders());
        assertEquals(200, respA.statusCode());
        assertEquals("ok", MAPPER.readTree(respA.body()).path("code").asText(), respA.body());

        Document afterA = seed.findTaskDoc(taskId);
        String nextEditVer = afterA.getString("editVersion");
        assertAll("合法编辑推进版本并保留受保护字段",
                () -> assertNotNull(nextEditVer),
                () -> assertNotEquals(initEditVer, nextEditVer),
                () -> assertEquals("v1-tabA", afterA.getString("desc")),
                () -> assertEquals(Boolean.TRUE, afterA.getBoolean("oldVersionTimezone"), "beforeSave 必须保留原 oldVersionTimezone"),
                () -> assertEquals("ops@tapdata.it", afterA.getList("alarmReceivers", Document.class).get(0).getString("email")),
                () -> assertEquals(protectedEmails, afterA.getList("emailReceivers", String.class))
        );

        // 2. 过时 editVersion + 异 pageVersion 拒收 Task.OldVersion
        Map<String, Object> patchB = new LinkedHashMap<>();
        patchB.put("id", taskId.toHexString());
        patchB.put("name", taskName);
        patchB.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        patchB.put("editVersion", initEditVer);
        patchB.put("pageVersion", tabBPage);
        patchB.put("desc", "stale-v2");

        HttpResponse<String> respB = httpPatchJson("/api/Task", MAPPER.writeValueAsString(patchB), adminId.bearerHeaders());
        assertEquals("Task.OldVersion", MAPPER.readTree(respB.body()).path("code").asText(), respB.body());
        assertEquals("v1-tabA", seed.findTaskDoc(taskId).getString("desc"));

        // 3. Enterprise 模式下无 Edit 权限的同租户普通用户被真实 RBAC 拦截
        if (isEnterpriseRuntime()) {
            MultiTenantAuthFixture.Identity viewer = auth.userWithPermissions(adminId.tenantId(), "v2_data_replication_view");
            Map<String, Object> unauthPatch = new LinkedHashMap<>();
            unauthPatch.put("id", taskId.toHexString());
            unauthPatch.put("name", taskName);
            unauthPatch.put("editVersion", nextEditVer);
            unauthPatch.put("pageVersion", tabAPage);
            unauthPatch.put("desc", "unauthorized-edit");
            HttpResponse<String> unauthResp = httpPatchJson("/api/Task", MAPPER.writeValueAsString(unauthPatch), viewer.bearerHeaders());
            assertEquals(200, unauthResp.statusCode(), "Enterprise 无 Edit 权限响应状态应为 200: " + unauthResp.body());
            assertEquals("insufficient.permissions", MAPPER.readTree(unauthResp.body()).path("code").asText(),
                    "Enterprise 无 Edit 权限必须精确返回 insufficient.permissions: " + unauthResp.body());
            assertEquals("v1-tabA", seed.findTaskDoc(taskId).getString("desc"));
        }
    }

    // ==================== TM-01-04 ====================

    @Test
    @DisplayName("TM-01-04 无主键表任务 confirm 保存、二次编辑持久化与日期加工非法类型拦截")
    void tm01_04_shouldConfirmNoPrimaryKeyTaskPersistSecondEditAndRejectInvalidDateType() throws Exception {
        String customDbType = "ItConfirmDb_" + shortTag();
        String pdkHash = "pdk-confirm-" + shortTag();
        seed.seedRawBson(TmTestData.COLL_DATABASE_TYPES, new Document()
                .append("pdkId", "it-confirm-pdk-" + shortTag())
                .append("pdkHash", pdkHash)
                .append("pdkType", "pdk")
                .append("type", customDbType)
                .append("name", customDbType)
                .append("scope", "public")
                .append("expression", "{\"DATETIME\":{\"to\":\"TapDateTime\"}}")
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date()));
        ObjectId customSrc = seed.seedConnection(seed.uniqueName("nopk-src"), customDbType, pdkHash, Map.of("host", "127.0.0.1"), adminId.user());

        // 播种无主键表元数据
        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, new Document()
                .append("original_name", "no_pk_orders")
                .append("name", "no_pk_orders")
                .append("meta_type", "table")
                .append("qualified_name", "T_" + customSrc.toHexString() + "_no_pk_orders")
                .append("source", new Document("_id", customSrc.toHexString()))
                .append("fields", List.of(new Document("field_name", "payload").append("primaryKey", false)))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        String taskName = seed.uniqueName("tm0104-nopk");
        ObjectId taskId = seed.seedMigrateTask(taskName, TaskDto.STATUS_EDIT, customSrc, tgtConnId, List.of("no_pk_orders"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("editVersion", "1").set("pageVersion", "p1"), TmTestData.COLL_TASK);

        // 1. 首次 confirm：edit -> wait_start
        Map<String, Object> firstConfirm = new LinkedHashMap<>();
        firstConfirm.put("name", taskName);
        firstConfirm.put("status", TaskDto.STATUS_EDIT);
        firstConfirm.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        firstConfirm.put("type", TaskDto.TYPE_INITIAL_SYNC_CDC);
        firstConfirm.put("editVersion", "1");
        firstConfirm.put("pageVersion", "p1");
        firstConfirm.put("readBatchSize", 300);
        firstConfirm.put("desc", "confirmed-v1");
        firstConfirm.put("dag", migrateDagMap("src-np", customSrc.toHexString(), "tgt-np", tgtConnId.toHexString(),
                "custom", null, List.of("no_pk_orders")));

        JsonNode r1 = patchConfirm(taskId, firstConfirm);
        assertEquals("ok", r1.path("code").asText(), "首次 confirm 应成功: " + r1);
        Document afterFirst = seed.findTaskDoc(taskId);
        assertEquals(TaskDto.STATUS_WAIT_START, afterFirst.getString("status"));
        assertEquals(300, afterFirst.getInteger("readBatchSize"));
        assertEquals("confirmed-v1", afterFirst.getString("desc"));

        // 2. 二次编辑再 confirm：准确持久化且维持 wait_start 可启动态
        Map<String, Object> secondConfirm = new LinkedHashMap<>(firstConfirm);
        secondConfirm.put("status", TaskDto.STATUS_WAIT_START);
        secondConfirm.put("editVersion", afterFirst.getString("editVersion"));
        secondConfirm.put("readBatchSize", 450);
        secondConfirm.put("desc", "confirmed-v2");
        JsonNode r2 = patchConfirm(taskId, secondConfirm);
        assertEquals("ok", r2.path("code").asText(), "二次 confirm 应成功: " + r2);
        Document afterSecond = seed.findTaskDoc(taskId);
        assertEquals(TaskDto.STATUS_WAIT_START, afterSecond.getString("status"));
        assertEquals(450, afterSecond.getInteger("readBatchSize"));
        assertEquals("confirmed-v2", afterSecond.getString("desc"));

        // 3. confirm 携带不支持类型的 MigrateDateProcessorNode → 抛 Task.DateProcessConfigInvalid
        Map<String, Object> badDateConfirm = new LinkedHashMap<>(secondConfirm);
        badDateConfirm.put("editVersion", afterSecond.getString("editVersion"));
        badDateConfirm.put("dag", Map.of(
                "nodes", List.of(
                        databaseNodeMap("src-np", customSrc.toHexString(), "custom", null, List.of("no_pk_orders")),
                        Map.of("id", "dp-1", "type", "migrate_date_processor", "name", "dp", "dataTypes", List.of("INVALID_TS_TYPE")),
                        databaseNodeMap("tgt-np", tgtConnId.toHexString(), null, null, null)),
                "edges", List.of(
                        Map.of("source", "src-np", "target", "dp-1"),
                        Map.of("source", "dp-1", "target", "tgt-np"))));
        JsonNode r3 = patchConfirm(taskId, badDateConfirm);
        assertEquals("Task.DateProcessConfigInvalid", r3.path("code").asText(), "不支持日期类型必须阻断 confirm: " + r3);
    }

    // ==================== TM-01-05 ====================

    @Test
    @DisplayName("TM-01-05 正则选表回写 tableNames/ldpNewTables 与非法正则拦截")
    void tm01_05_shouldSyncExpressionSelectionToTableNamesAndLdpNewTablesAndRejectInvalidRegex() throws Exception {
        seed.seedMetadataTable(srcConnId, "T1", "id", List.of("name"), adminId.user());
        seed.seedMetadataTable(srcConnId, "T2", "id", List.of("name"), adminId.user());
        seed.seedMetadataTable(srcConnId, "OTHER", "id", List.of("name"), adminId.user());

        String taskName = seed.uniqueName("tm0105-regex");
        String taskRecordId = new ObjectId().toHexString();
        ObjectId taskId = seed.seedMigrateTask(taskName, TaskDto.STATUS_STOP, srcConnId, tgtConnId, List.of("T1"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("taskRecordId", taskRecordId).set("editVersion", "1").set("pageVersion", "p1"),
                TmTestData.COLL_TASK);
        seedRunTableMeasurement(taskId.toHexString(), taskRecordId, "T1");

        // 1. 合法正则 ^T(1|2)$ 保存后回写 tableNames=[T1, T2] 且 ldpNewTables=[T2]
        Map<String, Object> validExprPatch = new LinkedHashMap<>();
        validExprPatch.put("id", taskId.toHexString());
        validExprPatch.put("name", taskName);
        validExprPatch.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        validExprPatch.put("type", TaskDto.TYPE_INITIAL_SYNC_CDC);
        validExprPatch.put("editVersion", "1");
        validExprPatch.put("pageVersion", "p1");
        validExprPatch.put("dag", migrateDagMap("src-e", srcConnId.toHexString(), "tgt-e", tgtConnId.toHexString(),
                "expression", "^T(1|2)$", List.of("T1")));

        JsonNode resp = patchTaskMvc(validExprPatch);
        assertEquals("ok", resp.path("code").asText(), "合法正则保存应成功: " + resp);

        Document persisted = seed.findTaskDoc(taskId);
        List<Document> nodes = persisted.get("dag", Document.class).getList("nodes", Document.class);
        assertEquals(List.of("T1", "T2"), nodes.get(0).getList("tableNames", String.class));
        assertEquals(List.of("T2"), persisted.getList("ldpNewTables", String.class));

        // 2. 非法正则：validateViewCdc（启动校验）抛 Task.TableExpressionInvalid；保存阶段 MetadataInstancesFilterUtil 抛 PatternSyntaxException
        TaskDto invalidExprTask = new TaskDto();
        invalidExprTask.setId(taskId);
        invalidExprTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        invalidExprTask.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
        invalidExprTask.setDag(buildDagFromMap(migrateDagMap("src-e", srcConnId.toHexString(), "tgt-e", tgtConnId.toHexString(),
                "expression", "[unclosed", List.of("T1"))));

        BizException startCheckEx = assertThrows(BizException.class,
                () -> ReflectionTestUtils.invokeMethod(taskService, "validateViewCdc", invalidExprTask, adminId.user()));
        assertEquals("Task.TableExpressionInvalid", startCheckEx.getErrorCode());

        assertThrows(PatternSyntaxException.class,
                () -> taskSaveService.syncTaskSetting(invalidExprTask, adminId.user()));
    }

    // ==================== TM-01-06 ====================

    @Test
    @DisplayName("TM-01-06 动态加表与动态减表持久化不破坏既有表的表改名与字段映射")
    void tm01_06_shouldPreserveExistingTableMappingsWhenAddingAndRemovingTablesInRunningOrStoppedConfig() throws Exception {
        String taskName = seed.uniqueName("tm0106-dyn");
        ObjectId taskId = seed.seedMigrateTask(taskName, TaskDto.STATUS_RUNNING, srcConnId, tgtConnId, List.of("t1"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("editVersion", "1").set("pageVersion", "p1"), TmTestData.COLL_TASK);

        // 1. 动态加表 t2（同时保留 t1 的表改名与字段改名映射）
        Map<String, Object> addPayload = new LinkedHashMap<>();
        addPayload.put("id", taskId.toHexString());
        addPayload.put("name", taskName);
        addPayload.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        addPayload.put("type", TaskDto.TYPE_INITIAL_SYNC_CDC);
        addPayload.put("editVersion", "1");
        addPayload.put("pageVersion", "p1");
        addPayload.put("dag", migrateDagWithRenameProcessors(List.of("t1", "t2"), List.of("t1", "t2")));

        JsonNode addResp = patchTaskMvc(addPayload);
        assertEquals("ok", addResp.path("code").asText(), "动态加表应成功: " + addResp);
        Document afterAdd = seed.findTaskDoc(taskId);
        assertEquals(List.of("t1", "t2"), findNodeDoc(afterAdd, "src-r").getList("tableNames", String.class));

        // 2. 动态减表 t2，仅保留 t1，验证 t1 的字段改名与表改名映射完好保留，t2 字段映射被清理
        Map<String, Object> removePayload = new LinkedHashMap<>(addPayload);
        removePayload.put("editVersion", afterAdd.getString("editVersion"));
        removePayload.put("dag", migrateDagWithRenameProcessors(List.of("t1"), List.of("t1", "t2")));

        JsonNode removeResp = patchTaskMvc(removePayload);
        assertEquals("ok", removeResp.path("code").asText(), "动态减表应成功: " + removeResp);

        Document afterRemove = seed.findTaskDoc(taskId);
        Document fieldRenameNode = findNodeDoc(afterRemove, "fr-1");
        List<Document> fieldsMapping = fieldRenameNode.getList("fieldsMapping", Document.class);
        assertAll("动态增删表后既有表 t1 映射完好保留",
                () -> assertEquals(List.of("t1"), findNodeDoc(afterRemove, "src-r").getList("tableNames", String.class)),
                () -> assertEquals(1, fieldsMapping.size(), "仅保留未删除的 t1 映射: " + fieldsMapping),
                () -> assertEquals("t1", fieldsMapping.get(0).getString("originTableName")),
                () -> assertEquals("t1_renamed", fieldsMapping.get(0).getString("previousTableName")),
                () -> assertEquals("col_a_new", fieldsMapping.get(0).getList("fields", Document.class).get(0).getString("targetFieldName"))
        );
    }

    // ==================== TM-01.2-01 ====================

    @Test
    @DisplayName("TM-01.2-01 uniqueAlarmSettingsByKey 保序去重、同 key 取后者与空元素过滤")
    void tm01_2_01_shouldDeduplicateAlarmSettingsByKeyPreservingOrderAndFilteringNulls() {
        AlarmSettingVO errFirst = alarmSetting(AlarmKeyEnum.TASK_STATUS_ERROR, List.of(NotifyEnum.SYSTEM, NotifyEnum.EMAIL));
        AlarmSettingVO fullComp = alarmSetting(AlarmKeyEnum.TASK_FULL_COMPLETE, List.of(NotifyEnum.SYSTEM));
        AlarmSettingVO errSecond = alarmSetting(AlarmKeyEnum.TASK_STATUS_ERROR, List.of(NotifyEnum.SYSTEM));
        AlarmSettingVO nullKey = new AlarmSettingVO();

        List<AlarmSettingVO> input = new ArrayList<>(Arrays.asList(null, errFirst, nullKey, fullComp, errSecond, null));
        List<AlarmSettingVO> deduped = ReflectionTestUtils.invokeMethod(
                TaskSaveServiceImpl.class, "uniqueAlarmSettingsByKey", input);
        List<AlarmSettingVO> emptyOut = ReflectionTestUtils.invokeMethod(
                TaskSaveServiceImpl.class, "uniqueAlarmSettingsByKey", List.of());

        assertAll("uniqueAlarmSettingsByKey 保序去重与空项过滤",
                () -> assertNotNull(deduped),
                () -> assertEquals(2, deduped.size()),
                () -> assertEquals(AlarmKeyEnum.TASK_STATUS_ERROR, deduped.get(0).getKey(), "必须保留首次出现顺序"),
                () -> assertEquals(List.of(NotifyEnum.SYSTEM), deduped.get(0).getNotify(), "同 key 必须保留后者值"),
                () -> assertEquals(AlarmKeyEnum.TASK_FULL_COMPLETE, deduped.get(1).getKey()),
                () -> assertEquals(List.of(), emptyOut, "空列表原样返回")
        );
    }

    // ==================== TM-01.2-02 ====================

    @Test
    @DisplayName("TM-01.2-02 MetadataInstancesFilterUtil 分区开关与 5 类无主键枚举及非法正则校验")
    void tm01_2_02_shouldFilterMetadataByPartitionToggleAndAllFiveNoPrimaryKeyModes() {
        MetadataInstancesDto masterPart = metaTable("part_master", "table", true, false);
        masterPart.setPartitionInfo(new TapPartition());
        masterPart.setPartitionMasterTableId("part_master");

        MetadataInstancesDto subPart = metaTable("part_sub_01", "table", true, false);
        subPart.setPartitionInfo(new TapPartition());
        subPart.setPartitionMasterTableId("part_master");

        MetadataInstancesDto normalPk = metaTable("t_pk_only", "table", true, false);
        MetadataInstancesDto pkAndUnique = metaTable("t_pk_and_uniq", "table", true, true);
        MetadataInstancesDto uniqOnly = metaTable("t_uniq_only", "table", false, true);
        MetadataInstancesDto noKeys = metaTable("t_no_keys", "table", false, false);
        MetadataInstancesDto viewMeta = metaTable("v_orders", MetaType.view.name(), false, false);

        List<MetadataInstancesDto> partList = List.of(masterPart, subPart, normalPk);

        DatabaseNode onlyMaster = exprNode(".*", true, null);
        DatabaseNode excludeMaster = exprNode(".*", false, null);
        DatabaseNode noPartFlag = exprNode(".*", null, null);

        List<MetadataInstancesDto> keyMix = List.of(normalPk, pkAndUnique, uniqOnly, noKeys, viewMeta);

        assertAll("分区开关与 5 类无主键枚举及边界过滤",
                () -> assertEquals(List.of("part_master", "t_pk_only"),
                        MetadataInstancesFilterUtil.getFilteredOriginalNames(partList, onlyMaster)),
                () -> assertEquals(List.of("part_sub_01", "t_pk_only"),
                        MetadataInstancesFilterUtil.getFilteredOriginalNames(partList, excludeMaster)),
                () -> assertEquals(List.of("part_master", "part_sub_01", "t_pk_only"),
                        MetadataInstancesFilterUtil.getFilteredOriginalNames(partList, noPartFlag)),
                // HasKeys：排除无主键无唯一索引表（注意：实现中 view 无 pk/unique 也被排除）
                () -> assertEquals(List.of("t_pk_only", "t_pk_and_uniq", "t_uniq_only"),
                        MetadataInstancesFilterUtil.getFilteredOriginalNames(keyMix, exprNode(".*", null, NoPrimaryKeyTableSelectType.HasKeys.name()))),
                // NoKeys：仅留无主键且无唯一索引
                () -> assertEquals(List.of("t_no_keys", "v_orders"),
                        MetadataInstancesFilterUtil.getFilteredOriginalNames(keyMix, exprNode(".*", null, NoPrimaryKeyTableSelectType.NoKeys.name()))),
                // OnlyPrimaryKey：仅有主键且无唯一索引（实现中 fields 有 pk 且无 unique 索引）
                () -> assertEquals(List.of("t_pk_only"),
                        MetadataInstancesFilterUtil.getFilteredOriginalNames(keyMix, exprNode(".*", null, NoPrimaryKeyTableSelectType.OnlyPrimaryKey.name()))),
                // OnlyUniqueIndex：无主键但有唯一索引
                () -> assertEquals(List.of("t_uniq_only"),
                        MetadataInstancesFilterUtil.getFilteredOriginalNames(keyMix, exprNode(".*", null, NoPrimaryKeyTableSelectType.OnlyUniqueIndex.name()))),
                // View：过滤掉视图（返回非视图）
                () -> assertEquals(List.of("t_pk_only", "t_pk_and_uniq", "t_uniq_only", "t_no_keys"),
                        MetadataInstancesFilterUtil.getFilteredOriginalNames(keyMix, exprNode(".*", null, NoPrimaryKeyTableSelectType.View.name()))),
                // 空 tableExpression → 返回空列表
                () -> assertEquals(List.of(),
                        MetadataInstancesFilterUtil.getFilteredOriginalNames(keyMix, exprNode("", null, null))),
                // 非法正则 → PatternSyntaxException
                () -> assertThrows(PatternSyntaxException.class,
                        () -> MetadataInstancesFilterUtil.getFilteredOriginalNames(keyMix, exprNode("[invalid", null, null)))
        );
    }

    // ==================== TM-01.2-03 (v3.3 P1) ====================

    @Test
    @DisplayName("TM-01.2-03 [v3.3 P1] 多节点 syncProgress 下 batchOffset 差集必须顺序无关且不被后节点覆盖")
    void tm01_2_03_shouldComputeOrderIndependentLdpNewTablesAcrossMultiNodeSyncProgress() throws Exception {
        // 1. 正常单节点对照组：syncProgress 仅含节点 A {t1, t2}，首源 [t1, t2, t3] -> 稳定得出 [t3]
        ObjectId ctrlId = seedStoppedMigrateTask("tm01203-ctrl", List.of("t1", "t2"));
        Map<String, Object> ctrlAttrs = new LinkedHashMap<>();
        LinkedHashMap<String, String> ctrlSp = new LinkedHashMap<>();
        ctrlSp.put("[\"src\",\"tgtA\"]", syncProgressJson(encodeBatchOffset(true, false, "t1", "t2")));
        ctrlAttrs.put("syncProgress", ctrlSp);
        JsonNode ctrlResp = patchTaskWithAttrs(ctrlId, List.of("t1", "t2", "t3"), ctrlAttrs);
        assertEquals("ok", ctrlResp.path("code").asText());
        assertEquals(List.of("t3"), seed.findTaskDoc(ctrlId).getList("ldpNewTables", String.class), "单节点对照组必须精确算出 [t3]");

        // 2. 双节点正序 [A{t1,t2}, B{t1}] vs 反序 [B{t1}, A{t1,t2}] 走真实 PATCH /api/Task
        ObjectId forwardId = seedStoppedMigrateTask("tm01203-fwd", List.of("t1", "t2"));
        LinkedHashMap<String, String> forwardSp = new LinkedHashMap<>();
        forwardSp.put("[\"src\",\"tgtA\"]", syncProgressJson(encodeBatchOffset(true, false, "t1", "t2")));
        forwardSp.put("[\"src\",\"tgtB\"]", syncProgressJson(encodeBatchOffset(true, false, "t1")));
        assertEquals("ok", patchTaskWithAttrs(forwardId, List.of("t1", "t2", "t3"), Map.of("syncProgress", forwardSp)).path("code").asText());

        ObjectId reverseId = seedStoppedMigrateTask("tm01203-rev", List.of("t1", "t2"));
        LinkedHashMap<String, String> reverseSp = new LinkedHashMap<>();
        reverseSp.put("[\"src\",\"tgtB\"]", syncProgressJson(encodeBatchOffset(true, false, "t1")));
        reverseSp.put("[\"src\",\"tgtA\"]", syncProgressJson(encodeBatchOffset(true, false, "t1", "t2")));
        assertEquals("ok", patchTaskWithAttrs(reverseId, List.of("t1", "t2", "t3"), Map.of("syncProgress", reverseSp)).path("code").asText());

        List<String> forwardNewTables = seed.findTaskDoc(forwardId).getList("ldpNewTables", String.class);
        List<String> reverseNewTables = seed.findTaskDoc(reverseId).getList("ldpNewTables", String.class);
        assertNotNull(forwardNewTables, "前置哨兵：正序必须落库非空 ldpNewTables");
        assertNotNull(reverseNewTables, "前置哨兵：反序必须落库非空 ldpNewTables");
        assertTrue(forwardNewTables.contains("t3") && reverseNewTables.contains("t3"),
                "前置哨兵：正反序均须包含必新增表 t3: forward=" + forwardNewTables + ", reverse=" + reverseNewTables);

        assertEquals(List.of("t3"), forwardNewTables, "正序并集差集应为 [t3]: forward=" + forwardNewTables);
        assertEquals(forwardNewTables, reverseNewTables,
                "多节点 syncProgress 反转顺序后 ldpNewTables 必须保持一致: forward=" + forwardNewTables + ", reverse=" + reverseNewTables);
    }

    // ==================== TM-01.2-04 (v3.3 P1) ====================

    @Test
    @DisplayName("TM-01.2-04 [v3.3 P1] syncProgress 缺 batchOffset 安全跳过与非法 JSON 异常边界")
    void tm01_2_04_shouldHandleMissingBatchOffsetGracefullyAndRejectCorruptSyncProgressJson() throws Exception {
        // 1. 非法 JSON 字符串 → 精确抛 BizException("Task.nodeRefresh")
        ObjectId badJsonId = seedStoppedMigrateTask("tm01204-badjson", List.of("t1"));
        LinkedHashMap<String, String> badSp = new LinkedHashMap<>();
        badSp.put("[\"src\",\"tgt\"]", "{corrupt-json");
        JsonNode badJsonResp = patchTaskWithAttrs(badJsonId, List.of("t1", "t2"), Map.of("syncProgress", badSp));
        assertEquals("Task.nodeRefresh", badJsonResp.path("code").asText(), "非法 syncProgress JSON 应返回 Task.nodeRefresh: " + badJsonResp);

        // 2. syncProgress JSON 合法但缺 batchOffset 键（或值为 null）→ 安全跳过不抛 NPE 并正确计算 ldpNewTables
        ObjectId missingOffsetId = seedStoppedMigrateTask("tm01204-missing", List.of("t1"));
        TaskDto missingOffsetDto = buildPatchTaskDto(missingOffsetId, List.of("t1", "t2"),
                Map.of("syncProgress", new LinkedHashMap<>(Map.of("[\"src\",\"tgt\"]", "{\"syncStage\":\"CDC\"}"))));

        assertDoesNotThrow(() -> taskService.updateById(missingOffsetDto, adminId.user()),
                "缺失 batchOffset 的合法 syncProgress JSON 必须安全跳过而非抛出 NPE");
        assertEquals(List.of("t1", "t2"), seed.findTaskDoc(missingOffsetId).getList("ldpNewTables", String.class));
    }

    // ==================== TM-01.2-05 (v3.3 P1) ====================

    @Test
    @DisplayName("TM-01.2-05 [v3.3 P1] runTables 与多节点 syncProgress 并存时优先走 runTables 且顺序稳定")
    void tm01_2_05_shouldPreferRunTablesOverBatchOffsetAndStayOrderStable() throws Exception {
        String recordA = new ObjectId().toHexString();
        ObjectId idA = seedStoppedMigrateTaskWithRecord("tm01205-fwd", List.of("t1"), recordA);
        seedRunTableMeasurement(idA.toHexString(), recordA, "t1");

        String recordB = new ObjectId().toHexString();
        ObjectId idB = seedStoppedMigrateTaskWithRecord("tm01205-rev", List.of("t1"), recordB);
        seedRunTableMeasurement(idB.toHexString(), recordB, "t1");

        LinkedHashMap<String, String> spFwd = new LinkedHashMap<>();
        spFwd.put("[\"src\",\"tgtA\"]", syncProgressJson(encodeBatchOffset(true, false, "t1", "t2")));
        spFwd.put("[\"src\",\"tgtB\"]", "{\"syncStage\":\"CDC\"}"); // 若误入 batchOffset 分支必 NPE

        LinkedHashMap<String, String> spRev = new LinkedHashMap<>();
        spRev.put("[\"src\",\"tgtB\"]", "{\"syncStage\":\"CDC\"}");
        spRev.put("[\"src\",\"tgtA\"]", syncProgressJson(encodeBatchOffset(true, false, "t1", "t2")));

        assertEquals("ok", patchTaskWithAttrs(idA, List.of("t1", "t2", "t3"), Map.of("syncProgress", spFwd)).path("code").asText());
        assertEquals("ok", patchTaskWithAttrs(idB, List.of("t1", "t2", "t3"), Map.of("syncProgress", spRev)).path("code").asText());

        assertAll("存在 runTables 时完全忽略 batchOffset 且顺序无关",
                () -> assertEquals(List.of("t2", "t3"), seed.findTaskDoc(idA).getList("ldpNewTables", String.class)),
                () -> assertEquals(List.of("t2", "t3"), seed.findTaskDoc(idB).getList("ldpNewTables", String.class))
        );
    }

    // ==================== TM-01.2-06 ====================

    @Test
    @DisplayName("TM-01.2-06 双会话同 editVersion 并发写通过 DB 级 CAS 保障仅一胜一败防覆盖")
    void tm01_2_06_shouldRejectConcurrentSameEditVersionWriteWithDbCas() throws Exception {
        String taskName = seed.uniqueName("tm01206-cas");
        ObjectId taskId = seed.seedMigrateTask(taskName, TaskDto.STATUS_EDIT, srcConnId, tgtConnId, List.of("t1"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("editVersion", "v-cas-0").set("pageVersion", "page-init").set("desc", "init"),
                TmTestData.COLL_TASK);

        // 串行对照组：单线程连续相同旧版本、不同 pageVersion 必拦截第二个
        Map<String, Object> ctrl1 = basePatchMap(taskId, taskName, "v-cas-0", "page-serial-1", "serial-1");
        assertEquals("ok", MAPPER.readTree(httpPatchJson("/api/Task", MAPPER.writeValueAsString(ctrl1), adminId.bearerHeaders()).body()).path("code").asText());
        Map<String, Object> ctrl2 = basePatchMap(taskId, taskName, "v-cas-0", "page-serial-2", "serial-2");
        assertEquals("Task.OldVersion", MAPPER.readTree(httpPatchJson("/api/Task", MAPPER.writeValueAsString(ctrl2), adminId.bearerHeaders()).body()).path("code").asText());

        // 重置版本，用同步屏障让两个并发 HTTP PATCH 在通过 checkTask 乐观锁之后、真正 save 落库之前汇合
        String sharedVer = seed.findTaskDoc(taskId).getString("editVersion");
        Object originalSaveService = ReflectionTestUtils.getField(taskService, "taskSaveService");
        CyclicBarrier barrier = new CyclicBarrier(2);
        AtomicBoolean barrierReached = new AtomicBoolean(false);
        TaskSaveService realSaveService = (TaskSaveService) originalSaveService;
        TaskSaveService barrierProxy = new TaskSaveService() {
            @Override
            public void syncTaskSetting(TaskDto dto, UserDetail userDetail) {
                realSaveService.syncTaskSetting(dto, userDetail);
                if (Objects.equals(taskId, dto.getId())) {
                    try {
                        barrier.await(5, TimeUnit.SECONDS);
                        barrierReached.set(true);
                    } catch (Exception e) {
                        throw new IllegalStateException("并发屏障等待失败", e);
                    }
                }
            }

            @Override
            public void supplementAlarm(TaskDto dto, UserDetail userDetail) {
                realSaveService.supplementAlarm(dto, userDetail);
            }
        };

        ExecutorService pool = Executors.newFixedThreadPool(2);
        List<String> responseCodes = new ArrayList<>();
        ReflectionTestUtils.setField(taskService, "taskSaveService", barrierProxy);
        try {
            Map<String, Object> reqA = basePatchMap(taskId, taskName, sharedVer, "page-concurrent-A", "desc-from-A");
            Map<String, Object> reqB = basePatchMap(taskId, taskName, sharedVer, "page-concurrent-B", "desc-from-B");
            List<Future<String>> futures = List.of(
                    pool.submit(() -> MAPPER.readTree(httpPatchJson("/api/Task", MAPPER.writeValueAsString(reqA), adminId.bearerHeaders()).body()).path("code").asText()),
                    pool.submit(() -> MAPPER.readTree(httpPatchJson("/api/Task", MAPPER.writeValueAsString(reqB), adminId.bearerHeaders()).body()).path("code").asText())
            );
            for (Future<String> future : futures) {
                responseCodes.add(future.get(15, TimeUnit.SECONDS));
            }
        } finally {
            ReflectionTestUtils.setField(taskService, "taskSaveService", originalSaveService);
            pool.shutdownNow();
        }

        assertTrue(barrierReached.get(), "哨兵断言：两个并发请求必须在 checkTask 后 save 前汇合");
        assertTrue(responseCodes.stream().allMatch(c -> "ok".equals(c) || "Task.OldVersion".equals(c)),
                "前置哨兵：并发响应码只允许为 ok 或 Task.OldVersion（防吞 500 等无关异常）: codes=" + responseCodes);
        long okCount = responseCodes.stream().filter("ok"::equals).count();
        long oldVersionCount = responseCodes.stream().filter("Task.OldVersion"::equals).count();

        assertAll("并发同版本双写必须仅一胜一败",
                () -> assertEquals(1L, okCount, "并发同版本双写必须仅一胜一败: codes=" + responseCodes),
                () -> assertEquals(1L, oldVersionCount, "并发同版本双写必须仅一胜一败: codes=" + responseCodes));
    }

    @Test
    @DisplayName("TM-01.2-06b 同页并发、缺 pageVersion、oldEditVersion=null 均严格 CAS 且被拒请求绝不触发数据库推演")
    void tm01_2_06b_shouldEnforceStrictEditVersionCasForSamePageNullPageNullOldVersionAndDeferDbTransform() throws Exception {
        // 场景 1: 同页（相同 pageVersion）双并发写 + 不同 DAG -> 仅一胜一败，且仅胜者触发一次数据库推演
        String samePageName = seed.uniqueName("tm01206b-samepage");
        ObjectId samePageId = seed.seedMigrateTask(samePageName, TaskDto.STATUS_EDIT, srcConnId, tgtConnId, List.of("t0"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(samePageId)),
                new Update().set("editVersion", "v-same-0").set("pageVersion", "same-page-1").set("desc", "init"),
                TmTestData.COLL_TASK);

        Map<String, Object> sameReqA = basePatchMap(samePageId, samePageName, "v-same-0", "same-page-1", "winner-A");
        sameReqA.put("dag", migrateDagMap("src-a", srcConnId.toHexString(), "tgt-a", tgtConnId.toHexString(), "custom", null, List.of("tbl_a")));
        Map<String, Object> sameReqB = basePatchMap(samePageId, samePageName, "v-same-0", "same-page-1", "winner-B");
        sameReqB.put("dag", migrateDagMap("src-b", srcConnId.toHexString(), "tgt-b", tgtConnId.toHexString(), "custom", null, List.of("tbl_b")));

        List<List<String>> transformedTables = java.util.Collections.synchronizedList(new ArrayList<>());
        List<String> transformedEditVersions = java.util.Collections.synchronizedList(new ArrayList<>());
        Object origAsync = ReflectionTestUtils.getField(taskService, "transformSchemaAsyncService");
        TransformSchemaAsyncService realAsync = (TransformSchemaAsyncService) origAsync;
        TransformSchemaAsyncService observingAsync = mock(TransformSchemaAsyncService.class, delegatesTo(realAsync));
        doAnswer(inv -> {
            DAG argDag = inv.getArgument(0);
            ObjectId argTaskId = inv.getArgument(2);
            String argEditVersion = inv.getArgument(3);
            if (Objects.equals(samePageId, argTaskId) && argDag != null && !argDag.getSourceNode().isEmpty()) {
                transformedTables.add(new ArrayList<>(argDag.getSourceNode().getFirst().getTableNames()));
                transformedEditVersions.add(argEditVersion);
            }
            return null;
        }).when(observingAsync).transformSchema(any(DAG.class), any(UserDetail.class), any(ObjectId.class), anyString());

        ReflectionTestUtils.setField(taskService, "transformSchemaAsyncService", observingAsync);
        List<String> samePageCodes;
        try {
            samePageCodes = runConcurrentPatchPair(samePageId, sameReqA, sameReqB);
        } finally {
            ReflectionTestUtils.setField(taskService, "transformSchemaAsyncService", origAsync);
        }

        Document afterSamePage = seed.findTaskDoc(samePageId);
        List<String> persistedTables = afterSamePage.get("dag", Document.class)
                .getList("nodes", Document.class).get(0).getList("tableNames", String.class);
        assertAll("同页并发写严格一胜一败且仅胜者触发一次数据库推演",
                () -> assertEquals(1L, samePageCodes.stream().filter("ok"::equals).count(), "codes=" + samePageCodes),
                () -> assertEquals(1L, samePageCodes.stream().filter("Task.OldVersion"::equals).count(), "codes=" + samePageCodes),
                () -> assertEquals(Boolean.FALSE, afterSamePage.getBoolean("transformed"), "保存新 DAG 后推演完成前必须原子写入 transformed=false"),
                () -> assertEquals(1, transformedTables.size(), "被 CAS 拒绝的请求绝不能触发推演: " + transformedTables),
                () -> assertEquals(persistedTables, transformedTables.get(0), "仅胜者落库的 DAG 才应被推演"),
                () -> assertEquals(afterSamePage.getString("editVersion"), transformedEditVersions.get(0), "推演必须绑定胜者提交的 editVersion")
        );

        // 场景 2: 请求缺 pageVersion（null）并发双写 -> 同样严格 CAS 一胜一败
        String nullPageName = seed.uniqueName("tm01206b-nullpage");
        ObjectId nullPageId = seed.seedMigrateTask(nullPageName, TaskDto.STATUS_EDIT, srcConnId, tgtConnId, List.of("t1"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(nullPageId)),
                new Update().set("editVersion", "v-np-0").set("pageVersion", "p-orig"), TmTestData.COLL_TASK);
        List<String> nullPageCodes = runConcurrentPatchPair(nullPageId,
                basePatchMap(nullPageId, nullPageName, "v-np-0", null, "np-A"),
                basePatchMap(nullPageId, nullPageName, "v-np-0", null, "np-B"));
        assertAll("缺 pageVersion 并发写必须一胜一败",
                () -> assertEquals(1L, nullPageCodes.stream().filter("ok"::equals).count(), "codes=" + nullPageCodes),
                () -> assertEquals(1L, nullPageCodes.stream().filter("Task.OldVersion"::equals).count(), "codes=" + nullPageCodes)
        );

        // 场景 3: 存量任务 oldEditVersion == null 并发双写 -> 同样严格 CAS 一胜一败
        String nullOldVerName = seed.uniqueName("tm01206b-nulloldver");
        ObjectId nullOldVerId = seed.seedMigrateTask(nullOldVerName, TaskDto.STATUS_EDIT, srcConnId, tgtConnId, List.of("t1"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(nullOldVerId)),
                new Update().unset("editVersion").set("pageVersion", "p-legacy"), TmTestData.COLL_TASK);
        List<String> nullOldVerCodes = runConcurrentPatchPair(nullOldVerId,
                basePatchMap(nullOldVerId, nullOldVerName, "req-v1", "p-legacy", "legacy-A"),
                basePatchMap(nullOldVerId, nullOldVerName, "req-v1", "p-legacy", "legacy-B"));
        assertAll("存量 oldEditVersion==null 并发写必须一胜一败",
                () -> assertEquals(1L, nullOldVerCodes.stream().filter("ok"::equals).count(), "codes=" + nullOldVerCodes),
                () -> assertEquals(1L, nullOldVerCodes.stream().filter("Task.OldVersion"::equals).count(), "codes=" + nullOldVerCodes)
        );
    }

    @Test
    @DisplayName("TM-01.2-06c 普通数据库保存原子置 transformed=false 且晚到达的旧 editVersion 推演不得覆写新版 DAG 与模型")
    void tm01_2_06c_shouldPersistTransformedFalseAndRejectLateStaleEditVersionTransform() throws Exception {
        String customDbType = "MysqlStaleGuard_" + shortTag();
        String pdkId = "mysql-stale-" + shortTag();
        String pdkHash = "pdk-stale-" + shortTag();
        String expr = "{\"bigint\":{\"to\":\"TapNumber\"},\"varchar($byte)\":{\"byte\":65535,\"to\":\"TapString\"}}";
        ObjectId dbTypeId = seed.seedDatabaseType(pdkId, pdkHash, customDbType, expr);
        mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).updateOne(
                new Document("_id", dbTypeId), new Document("$set", new Document("scope", "public")));
        seed.evictAllCaches();

        ObjectId guardSrcConn = seed.seedConnection(seed.uniqueName("stale-src"), customDbType, pdkHash, Map.of("host", "127.0.0.1"), adminId.user());
        ObjectId guardTgtConn = seed.seedConnection(seed.uniqueName("stale-tgt"), customDbType, pdkHash, Map.of("host", "127.0.0.1"), adminId.user());
        seedDatabaseMeta(guardSrcConn, pdkId, customDbType);
        seedDatabaseMeta(guardTgtConn, pdkId, customDbType);
        seedTypedSourceTableMeta(guardSrcConn, pdkId, customDbType, "tbl_a");
        seedTypedSourceTableMeta(guardSrcConn, pdkId, customDbType, "tbl_b");

        String taskName = seed.uniqueName("tm01206c-stale-transform");
        ObjectId taskId = seed.seedMigrateTask(taskName, TaskDto.STATUS_EDIT, guardSrcConn, guardTgtConn, List.of("tbl_init"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("editVersion", "v1").set("pageVersion", "p1").set("transformed", true),
                TmTestData.COLL_TASK);

        List<Object[]> capturedTransforms = java.util.Collections.synchronizedList(new ArrayList<>());
        Object origAsync = ReflectionTestUtils.getField(taskService, "transformSchemaAsyncService");
        TransformSchemaAsyncService realAsync = (TransformSchemaAsyncService) origAsync;
        TransformSchemaAsyncService captureOnlyAsync = mock(TransformSchemaAsyncService.class, delegatesTo(realAsync));
        doAnswer(inv -> {
            capturedTransforms.add(new Object[]{inv.getArgument(0), inv.getArgument(1), inv.getArgument(2), inv.getArgument(3)});
            return null;
        }).when(captureOnlyAsync).transformSchema(any(DAG.class), any(UserDetail.class), any(ObjectId.class), anyString());

        ReflectionTestUtils.setField(taskService, "transformSchemaAsyncService", captureOnlyAsync);
        String v2;
        String v3;
        try {
            // A 基于 v1 保存新 DAG (tbl_a) 得 v2，在推演尚未运行前库中必须立即为 transformed=false
            Map<String, Object> reqA = basePatchMap(taskId, taskName, "v1", "p1", "save-A");
            reqA.put("dag", typedMigrateDagMap("src-a", guardSrcConn.toHexString(), "tgt-a", guardTgtConn.toHexString(), customDbType, List.of("tbl_a")));
            JsonNode respA = patchTaskMvc(reqA);
            assertEquals("ok", respA.path("code").asText(), "A 保存应成功: " + respA);

            Document docAfterA = seed.findTaskDoc(taskId);
            v2 = docAfterA.getString("editVersion");
            assertAll("A 保存后推演运行前 transformed 必须已原子落库为 false",
                    () -> assertNotEquals("v1", v2),
                    () -> assertEquals(Boolean.FALSE, docAfterA.getBoolean("transformed")),
                    () -> assertEquals(1, capturedTransforms.size()),
                    () -> assertEquals(v2, capturedTransforms.get(0)[3])
            );

            // B 基于 v2 保存新 DAG (tbl_b) 得 v3
            Map<String, Object> reqB = basePatchMap(taskId, taskName, v2, "p1", "save-B");
            reqB.put("dag", typedMigrateDagMap("src-b", guardSrcConn.toHexString(), "tgt-b", guardTgtConn.toHexString(), customDbType, List.of("tbl_b")));
            JsonNode respB = patchTaskMvc(reqB);
            assertEquals("ok", respB.path("code").asText(), "B 保存应成功: " + respB);

            Document docAfterB = seed.findTaskDoc(taskId);
            v3 = docAfterB.getString("editVersion");
            assertNotEquals(v2, v3);
            assertEquals(Boolean.FALSE, docAfterB.getBoolean("transformed"));
            assertEquals(2, capturedTransforms.size());
            assertEquals(v3, capturedTransforms.get(1)[3]);
        } finally {
            ReflectionTestUtils.setField(taskService, "transformSchemaAsyncService", origAsync);
        }

        // B 的 v3 推演先执行并完成
        DAG dagA = (DAG) capturedTransforms.get(0)[0];
        DAG dagB = (DAG) capturedTransforms.get(1)[0];
        transformSchemaService.transformSchema(dagB, adminId.user(), taskId, v3);

        Document afterBTransform = seed.findTaskDoc(taskId);
        String transformUuidB = afterBTransform.getString("transformUuid");
        assertAll("B 的 v3 推演应完成落库",
                () -> assertEquals(v3, afterBTransform.getString("editVersion")),
                () -> assertEquals(Boolean.TRUE, afterBTransform.getBoolean("transformed")),
                () -> assertEquals(List.of("tbl_b"), afterBTransform.get("dag", Document.class)
                        .getList("nodes", Document.class).get(0).getList("tableNames", String.class)),
                () -> assertTrue(mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                        .countDocuments(new Document("taskId", taskId.toHexString())
                                .append("original_name", "tbl_b")
                                .append("is_deleted", new Document("$ne", true))) > 0)
        );

        // A 携带 v2 的旧推演晚到达（入口校验 + 模拟更高 transformUuid 的晚到达结果落库校验）
        transformSchemaService.transformSchema(dagA, adminId.user(), taskId, v2);

        TransformerWsMessageResult lateResultA = new TransformerWsMessageResult();
        lateResultA.setTaskId(taskId.toHexString());
        lateResultA.setTransformUuid(String.valueOf(Long.parseLong(transformUuidB) + 1000L));
        lateResultA.setEditVersion(v2);
        lateResultA.setDag(dagA);
        MetadataInstancesDto staleMetaA = new MetadataInstancesDto();
        staleMetaA.setQualifiedName("VT_STALE_A_" + taskId.toHexString() + "_tbl_a");
        staleMetaA.setOriginalName("tbl_a");
        staleMetaA.setName("tbl_a");
        staleMetaA.setTaskId(taskId.toHexString());
        staleMetaA.setNodeId("tgt-a");
        staleMetaA.setMetaType("table");
        staleMetaA.setLastUpdate(System.currentTimeMillis());
        lateResultA.setBatchInsertMetaDataList(new ArrayList<>(List.of(staleMetaA)));
        transformSchemaService.transformerResult(adminId.user(), lateResultA, false);

        Document finalDoc = seed.findTaskDoc(taskId);
        List<String> finalTables = finalDoc.get("dag", Document.class)
                .getList("nodes", Document.class).get(0).getList("tableNames", String.class);
        long staleMetaACount = mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .countDocuments(new Document("taskId", taskId.toHexString())
                        .append("original_name", "tbl_a")
                        .append("is_deleted", new Document("$ne", true)));
        long freshMetaBCount = mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .countDocuments(new Document("taskId", taskId.toHexString())
                        .append("original_name", "tbl_b")
                        .append("is_deleted", new Document("$ne", true)));

        assertAll("A 的旧版 v2 推演不得覆写 B 的 v3 DAG、transformUuid 与虚拟模型",
                () -> assertEquals(v3, finalDoc.getString("editVersion")),
                () -> assertEquals(Boolean.TRUE, finalDoc.getBoolean("transformed")),
                () -> assertEquals(transformUuidB, finalDoc.getString("transformUuid")),
                () -> assertEquals(List.of("tbl_b"), finalTables),
                () -> assertEquals(0L, staleMetaACount, "旧版推演不得发布旧表模型"),
                () -> assertTrue(freshMetaBCount > 0, "新版推演模型必须完好保留")
        );
    }

    private void seedDatabaseMeta(ObjectId connId, String pdkId, String dbType) {
        String qualifiedName = MetaDataBuilderUtils.generatePdkQualifiedName(
                "database", connId.toHexString(), "", pdkId, "tapdata", "1.0-SNAPSHOT", null);
        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, new Document()
                .append("qualified_name", qualifiedName)
                .append("original_name", "db_" + connId.toHexString())
                .append("name", "db_" + connId.toHexString())
                .append("meta_type", "database")
                .append("sourceType", "SOURCE")
                .append("source", new Document("_id", connId.toHexString()).append("database_type", dbType))
                .append("lastUpdate", System.currentTimeMillis())
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
    }

    private void seedTypedSourceTableMeta(ObjectId connId, String pdkId, String dbType, String tableName) {
        String qualifiedName = MetaDataBuilderUtils.generatePdkQualifiedName(
                "table", connId.toHexString(), tableName, pdkId, "tapdata", "1.0-SNAPSHOT", null);
        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, new Document()
                .append("qualified_name", qualifiedName)
                .append("original_name", tableName)
                .append("name", tableName)
                .append("meta_type", "table")
                .append("sourceType", "SOURCE")
                .append("source", new Document("_id", connId.toHexString()).append("database_type", dbType))
                .append("lastUpdate", System.currentTimeMillis())
                .append("fields", List.of(
                        new Document("field_name", "id").append("original_field_name", "id")
                                .append("data_type", "bigint").append("primary_key_position", 1)
                                .append("primaryKey", true).append("columnPosition", 1),
                        new Document("field_name", "val").append("original_field_name", "val")
                                .append("data_type", "varchar(64)").append("primaryKey", false)
                                .append("columnPosition", 2)))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
    }

    private static Map<String, Object> typedMigrateDagMap(
            String srcId, String srcConn, String tgtId, String tgtConn, String dbType, List<String> tables) {
        Map<String, Object> src = new LinkedHashMap<>();
        src.put("id", srcId);
        src.put("type", "database");
        src.put("name", srcId);
        src.put("connectionId", srcConn);
        src.put("databaseType", dbType);
        src.put("migrateTableSelectType", "custom");
        src.put("tableNames", tables);
        Map<String, Object> tgt = new LinkedHashMap<>();
        tgt.put("id", tgtId);
        tgt.put("type", "database");
        tgt.put("name", tgtId);
        tgt.put("connectionId", tgtConn);
        tgt.put("databaseType", dbType);
        return Map.of(
                "nodes", List.of(src, tgt),
                "edges", List.of(Map.of("source", srcId, "target", tgtId)));
    }

    private List<String> runConcurrentPatchPair(ObjectId taskId, Map<String, Object> reqA, Map<String, Object> reqB) throws Exception {
        Object originalSaveService = ReflectionTestUtils.getField(taskService, "taskSaveService");
        CyclicBarrier barrier = new CyclicBarrier(2);
        AtomicBoolean barrierReached = new AtomicBoolean(false);
        TaskSaveService realSaveService = (TaskSaveService) originalSaveService;
        TaskSaveService barrierProxy = new TaskSaveService() {
            @Override
            public void syncTaskSetting(TaskDto dto, UserDetail userDetail) {
                realSaveService.syncTaskSetting(dto, userDetail);
                if (Objects.equals(taskId, dto.getId())) {
                    try {
                        barrier.await(5, TimeUnit.SECONDS);
                        barrierReached.set(true);
                    } catch (Exception e) {
                        throw new IllegalStateException("并发屏障等待失败", e);
                    }
                }
            }

            @Override
            public void supplementAlarm(TaskDto dto, UserDetail userDetail) {
                realSaveService.supplementAlarm(dto, userDetail);
            }
        };

        ExecutorService pool = Executors.newFixedThreadPool(2);
        List<String> responseCodes = new ArrayList<>();
        ReflectionTestUtils.setField(taskService, "taskSaveService", barrierProxy);
        try {
            List<Future<String>> futures = List.of(
                    pool.submit(() -> MAPPER.readTree(httpPatchJson("/api/Task", MAPPER.writeValueAsString(reqA), adminId.bearerHeaders()).body()).path("code").asText()),
                    pool.submit(() -> MAPPER.readTree(httpPatchJson("/api/Task", MAPPER.writeValueAsString(reqB), adminId.bearerHeaders()).body()).path("code").asText())
            );
            for (Future<String> future : futures) {
                responseCodes.add(future.get(15, TimeUnit.SECONDS));
            }
        } finally {
            ReflectionTestUtils.setField(taskService, "taskSaveService", originalSaveService);
            pool.shutdownNow();
        }
        assertTrue(barrierReached.get(), "两个并发请求必须在 checkTask 后 save 前汇合");
        return responseCodes;
    }

    // ==================== TM-01.2-07 ====================

    @Test
    @DisplayName("TM-01.2-07 checkTask 乐观锁双条件边界与 agent/import 豁免")
    void tm01_2_07_shouldEnforceCheckTaskOptimisticLockBoundariesAndExemptions() throws Exception {
        String taskName = seed.uniqueName("tm01207-opt");
        ObjectId taskId = seed.seedMigrateTask(taskName, TaskDto.STATUS_EDIT, srcConnId, tgtConnId, List.of("t1"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("editVersion", "v-100").set("pageVersion", "page-1"), TmTestData.COLL_TASK);

        // 1. editVersion 不匹配且双方 pageVersion 非空且不等 → Task.OldVersion
        HttpResponse<String> reject = httpPatchJson("/api/Task",
                MAPPER.writeValueAsString(basePatchMap(taskId, taskName, "v-stale", "page-2", "blocked")),
                adminId.bearerHeaders());
        assertEquals("Task.OldVersion", MAPPER.readTree(reject.body()).path("code").asText());

        // 2. editVersion 不匹配但请求 pageVersion=null → 放行
        HttpResponse<String> allowNullReqPage = httpPatchJson("/api/Task",
                MAPPER.writeValueAsString(basePatchMap(taskId, taskName, "v-stale", null, "allow-null-req-page")),
                adminId.bearerHeaders());
        assertEquals("ok", MAPPER.readTree(allowNullReqPage.body()).path("code").asText());

        // 3. editVersion 不匹配但双方 pageVersion 相等 → 放行
        HttpResponse<String> allowSamePage = httpPatchJson("/api/Task",
                MAPPER.writeValueAsString(basePatchMap(taskId, taskName, "v-stale", "page-1", "allow-same-page")),
                adminId.bearerHeaders());
        assertEquals("ok", MAPPER.readTree(allowSamePage.body()).path("code").asText());

        // 4. 库内 pageVersion=null 且 editVersion 不匹配 → 放行
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().unset("pageVersion").set("editVersion", "v-200"), TmTestData.COLL_TASK);
        HttpResponse<String> allowNullDbPage = httpPatchJson("/api/Task",
                MAPPER.writeValueAsString(basePatchMap(taskId, taskName, "v-stale", "page-x", "allow-null-db-page")),
                adminId.bearerHeaders());
        assertEquals("ok", MAPPER.readTree(allowNullDbPage.body()).path("code").asText());

        // 5. Agent 请求（User-Agent: FlowEngine/1.0）→ 跳过乐观锁且不刷新 editVersion
        String verBeforeAgent = "v-agent-fixed";
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("editVersion", verBeforeAgent).set("pageVersion", "page-1"), TmTestData.COLL_TASK);
        HttpResponse<String> agentResp = httpPatchJson("/api/Task",
                MAPPER.writeValueAsString(basePatchMap(taskId, taskName, "v-stale", "page-other", "by-agent")),
                agentBearerHeaders(adminId.accessToken()));
        assertEquals("ok", MAPPER.readTree(agentResp.body()).path("code").asText());
        assertEquals("by-agent", seed.findTaskDoc(taskId).getString("desc"));

        // 6. importTask=true → 跳过乐观锁
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("editVersion", "v-import-fixed").set("pageVersion", "page-1"), TmTestData.COLL_TASK);
        TaskDto importDto = new TaskDto();
        importDto.setId(taskId);
        importDto.setName(taskName);
        importDto.setEditVersion("v-stale");
        importDto.setPageVersion("page-other");
        importDto.setDesc("by-import");
        UpdateResult importRes = taskService.updateById(importDto, adminId.user(), true);
        assertNotNull(importRes);
        assertEquals(1L, importRes.getMatchedCount());
        assertEquals("by-import", seed.findTaskDoc(taskId).getString("desc"));
    }

    // ==================== TM-01.2-08 ====================

    @Test
    @DisplayName("TM-01.2-08 进增量停机后手动加表走 runTables 精确计算 ldpNewTables")
    void tm01_2_08_shouldComputeLdpNewTablesFromRunTablesOnStoppedMigrateAddTable() throws Exception {
        String recordId = new ObjectId().toHexString();
        ObjectId taskId = seedStoppedMigrateTaskWithRecord("tm01208-run", List.of("t1", "t2"), recordId);
        seedRunTableMeasurement(taskId.toHexString(), recordId, "t1");
        seedRunTableMeasurement(taskId.toHexString(), recordId, "t2");

        JsonNode resp = patchTaskWithAttrs(taskId, List.of("t1", "t2", "t3"), null);
        assertEquals("ok", resp.path("code").asText(), resp.toString());

        Document persisted = seed.findTaskDoc(taskId);
        assertEquals(List.of("t3"), persisted.getList("ldpNewTables", String.class));
        assertEquals(List.of("t1", "t2", "t3"),
                persisted.get("dag", Document.class).getList("nodes", Document.class).get(0).getList("tableNames", String.class));
    }

    // ==================== TM-01.2-09 ====================

    @Test
    @DisplayName("TM-01.2-09 正则选表 syncTaskSetting 先于 buildLdpNewTables 执行顺序保证")
    void tm01_2_09_shouldRunSyncTaskSettingBeforeBuildLdpNewTablesForExpressionSource() throws Exception {
        seed.seedMetadataTable(srcConnId, "t1", "id", List.of("v"), adminId.user());
        seed.seedMetadataTable(srcConnId, "t_new", "id", List.of("v"), adminId.user());

        String recordId = new ObjectId().toHexString();
        String taskName = seed.uniqueName("tm01209-order");
        ObjectId taskId = seed.seedMigrateTask(taskName, TaskDto.STATUS_STOP, srcConnId, tgtConnId, List.of("t1"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("taskRecordId", recordId).set("editVersion", "1").set("pageVersion", "p1"), TmTestData.COLL_TASK);
        seedRunTableMeasurement(taskId.toHexString(), recordId, "t1");

        // 请求体故意传旧 tableNames=[t1]，验证 syncTaskSetting 先把 t_new 刷入 tableNames 后 buildLdpNewTables 才算差集
        Map<String, Object> patch = new LinkedHashMap<>();
        patch.put("id", taskId.toHexString());
        patch.put("name", taskName);
        patch.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        patch.put("type", TaskDto.TYPE_INITIAL_SYNC_CDC);
        patch.put("editVersion", "1");
        patch.put("pageVersion", "p1");
        patch.put("dag", migrateDagMap("src-9", srcConnId.toHexString(), "tgt-9", tgtConnId.toHexString(),
                "expression", "^t.*", List.of("t1")));

        assertEquals("ok", patchTaskMvc(patch).path("code").asText());

        Document persisted = seed.findTaskDoc(taskId);
        assertEquals(List.of("t1", "t_new"),
                persisted.get("dag", Document.class).getList("nodes", Document.class).get(0).getList("tableNames", String.class));
        assertEquals(List.of("t_new"), persisted.getList("ldpNewTables", String.class));
    }

    // ==================== TM-01.2-10 ====================

    @Test
    @DisplayName("TM-01.2-10 纯 CDC 迁移任务与 sync 任务停机加表严禁写 ldpNewTables")
    void tm01_2_10_shouldNotWriteLdpNewTablesForPureCdcMigrateOrSyncTasks() throws Exception {
        // 1. syncType=migrate, type=cdc
        String recCdc = new ObjectId().toHexString();
        ObjectId cdcTaskId = seedStoppedMigrateTaskWithRecord("tm01210-cdc", List.of("t1"), recCdc);
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(cdcTaskId)),
                new Update().set("type", TaskDto.TYPE_CDC), TmTestData.COLL_TASK);
        seedRunTableMeasurement(cdcTaskId.toHexString(), recCdc, "t1");

        Map<String, Object> cdcPatch = new LinkedHashMap<>();
        cdcPatch.put("id", cdcTaskId.toHexString());
        cdcPatch.put("name", seed.findTaskDoc(cdcTaskId).getString("name"));
        cdcPatch.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        cdcPatch.put("type", TaskDto.TYPE_CDC);
        cdcPatch.put("editVersion", "1");
        cdcPatch.put("pageVersion", "p1");
        cdcPatch.put("dag", migrateDagMap("src-c", srcConnId.toHexString(), "tgt-c", tgtConnId.toHexString(),
                "custom", null, List.of("t1", "t2")));
        assertEquals("ok", patchTaskMvc(cdcPatch).path("code").asText());
        assertNull(seed.findTaskDoc(cdcTaskId).get("ldpNewTables"), "纯 CDC 迁移任务严禁写入 ldpNewTables");

        // 2. syncType=sync, type=initial_sync+cdc
        String syncName = seed.uniqueName("tm01210-sync");
        String recSync = new ObjectId().toHexString();
        ObjectId syncTaskId = seed.seedSyncTask(syncName, TaskDto.STATUS_STOP, srcConnId, "t1", tgtConnId, "t1_out", adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(syncTaskId)),
                new Update().set("taskRecordId", recSync).set("editVersion", "1").set("pageVersion", "p1"), TmTestData.COLL_TASK);
        seedRunTableMeasurement(syncTaskId.toHexString(), recSync, "t1");

        Map<String, Object> syncPatch = new LinkedHashMap<>();
        syncPatch.put("id", syncTaskId.toHexString());
        syncPatch.put("name", syncName);
        syncPatch.put("syncType", TaskDto.SYNC_TYPE_SYNC);
        syncPatch.put("type", TaskDto.TYPE_INITIAL_SYNC_CDC);
        syncPatch.put("editVersion", "1");
        syncPatch.put("pageVersion", "p1");
        syncPatch.put("desc", "sync-edit");
        assertEquals("ok", patchTaskMvc(syncPatch).path("code").asText());
        assertNull(seed.findTaskDoc(syncTaskId).get("ldpNewTables"), "sync 任务严禁写入 ldpNewTables");
    }

    // ==================== TM-01.2-11 ====================

    @Test
    @DisplayName("TM-01.2-11 无 runTables 且无 syncProgress 时清空传入残留 ldpNewTables 防误落库")
    void tm01_2_11_shouldClearResidualLdpNewTablesWhenNoRunTablesAndNoSyncProgress() throws Exception {
        ObjectId taskId = seedStoppedMigrateTask("tm01211-clear", List.of("t1", "t2"));

        // 1. 请求体携带残留 ldpNewTables 且 attrs.syncProgress 非 Map → checkTask/buildLdpNewTables 清为 null 且库内不落脏值
        TaskDto editDto = buildPatchTaskDto(taskId, List.of("t1", "t2"), Map.of("syncProgress", "not-a-map"));
        editDto.setLdpNewTables(new ArrayList<>(List.of("t_stale")));

        taskService.updateById(editDto, adminId.user());
        assertNull(editDto.getLdpNewTables(), "无 runTables 且无合法 syncProgress 时必须清空传入 ldpNewTables");
        assertNull(seed.findTaskDoc(taskId).get("ldpNewTables"), "Mongo 文档不得落库残留 ldpNewTables");

        // 2. attrs=null 时同样通过 PATCH /api/Task 清空请求传入的残留 ldpNewTables
        Document current = seed.findTaskDoc(taskId);
        Map<String, Object> patch = new LinkedHashMap<>();
        patch.put("id", taskId.toHexString());
        patch.put("name", current.getString("name"));
        patch.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        patch.put("type", TaskDto.TYPE_INITIAL_SYNC_CDC);
        patch.put("editVersion", current.getString("editVersion"));
        patch.put("pageVersion", "p1");
        patch.put("ldpNewTables", List.of("t_stale_http"));
        patch.put("dag", migrateDagMap("src", srcConnId.toHexString(), "tgt", tgtConnId.toHexString(),
                "custom", null, List.of("t1", "t2")));
        assertEquals("ok", patchTaskMvc(patch).path("code").asText());
        assertNull(seed.findTaskDoc(taskId).get("ldpNewTables"), "attrs=null 且无 runTables 时不得写入 ldpNewTables");
    }

    // ==================== TM-01.2-12 ====================

    @Test
    @DisplayName("TM-01.2-12 batchOffset 带 _tap_encode_ 前缀与 CRLF 换行解析兼容")
    void tm01_2_12_shouldDecodeBatchOffsetWithTapEncodePrefixAndCrlf() throws Exception {
        ObjectId taskId = seedStoppedMigrateTask("tm01212-crlf", List.of("t1", "t2"));
        String encodedWithPrefixAndCrlf = encodeBatchOffset(true, true, "t1", "t2");
        assertTrue(encodedWithPrefixAndCrlf.startsWith(TaskServiceImpl.ENCODE_PREFIX));
        assertTrue(encodedWithPrefixAndCrlf.contains("\r\n"));

        LinkedHashMap<String, String> sp = new LinkedHashMap<>();
        sp.put("[\"src\",\"tgt\"]", syncProgressJson(encodedWithPrefixAndCrlf));
        JsonNode resp = patchTaskWithAttrs(taskId, List.of("t1", "t2", "t3"), Map.of("syncProgress", sp));
        assertEquals("ok", resp.path("code").asText(), resp.toString());

        assertEquals(List.of("t3"), seed.findTaskDoc(taskId).getList("ldpNewTables", String.class));
    }

    // ==================== TM-01.2-13 ====================

    @Test
    @DisplayName("TM-01.2-13 删表清指标与 batchOffset 后再加回表必须重入 ldpNewTables")
    void tm01_2_13_shouldCleanRemovedTableMetricsAndBatchOffsetThenReAddIntoLdpNewTables() throws Exception {
        String recordId = new ObjectId().toHexString();
        ObjectId taskId = seedStoppedMigrateTaskWithRecord("tm01213-readd", List.of("t1", "t2"), recordId);
        seedRunTableMeasurement(taskId.toHexString(), recordId, "t1");
        seedRunTableMeasurement(taskId.toHexString(), recordId, "t2");

        LinkedHashMap<String, String> sp = new LinkedHashMap<>();
        sp.put("[\"src\",\"tgt\"]", syncProgressJson(encodeBatchOffset(true, false, "t1", "t2")));
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("attrs.syncProgress", sp), TmTestData.COLL_TASK);

        // 1. 删除表 t2（仅留 t1）并执行生产 cleanRemovedTableMeasurementAndIfNeed
        TaskDto afterRemoveTable = taskService.findById(taskId, adminId.user());
        afterRemoveTable.getDag().getSourceNode().getFirst().setTableNames(new ArrayList<>(List.of("t1")));
        ReflectionTestUtils.invokeMethod(taskService, "cleanRemovedTableMeasurementAndIfNeed", afterRemoveTable);

        // 前置执行哨兵：确认 attrs.syncProgress 的 batchOffset 确实已移除 t2，仅剩 t1
        Document afterCleanDoc = seed.findTaskDoc(taskId);
        Document cleanedSp = afterCleanDoc.get("attrs", Document.class).get("syncProgress", Document.class);
        Map<?, ?> decodedOffset = decodeBatchOffsetFromProgressJson(cleanedSp.getString("[\"src\",\"tgt\"]"));
        assertTrue(decodedOffset.containsKey("t1"), "哨兵：未删表 t1 应保留在 batchOffset");
        assertFalse(decodedOffset.containsKey("t2"), "哨兵：已删表 t2 必须从 batchOffset 移除");

        // 2. 重新加回表 t2（tableNames=[t1, t2]），走真实 PATCH /api/Task 计算 ldpNewTables
        JsonNode reAddResp = patchTaskWithAttrs(taskId, List.of("t1", "t2"),
                Map.of("syncProgress", new LinkedHashMap<>(Map.of("[\"src\",\"tgt\"]", cleanedSp.getString("[\"src\",\"tgt\"]")))));
        assertEquals("ok", reAddResp.path("code").asText());

        List<String> remainingRunTables = measurementServiceV2.findRunTable(taskId.toHexString(), recordId);
        List<String> reAddedLdpNewTables = seed.findTaskDoc(taskId).getList("ldpNewTables", String.class);

        assertAll("已删表 t2 必须从 AgentMeasurementV2 清理且加回后重入 ldpNewTables",
                () -> assertEquals(List.of("t1"), remainingRunTables,
                        "已删表 t2 必须从 AgentMeasurementV2 清理且加回后重入 ldpNewTables: runTables=" + remainingRunTables),
                () -> assertEquals(List.of("t2"), reAddedLdpNewTables,
                        "已删表 t2 必须从 AgentMeasurementV2 清理且加回后重入 ldpNewTables: ldpNewTables=" + reAddedLdpNewTables));
    }

    // ==================== TM-01.2-14 ====================

    @Test
    @DisplayName("TM-01.2-14 cleanRemoveTableBatchOffset 空 offset 跳过与无删表零写入")
    void tm01_2_14_shouldSkipBlankBatchOffsetAndAvoidMongoWriteWhenNoTablesRemoved() {
        ObjectId taskId = seedStoppedMigrateTask("tm01214-noop", List.of("t1", "t2"));
        String originalOffset = encodeBatchOffset(true, false, "t1", "t2");
        String originalProgressJson = syncProgressJson(originalOffset);

        LinkedHashMap<String, String> spWithBlank = new LinkedHashMap<>();
        spWithBlank.put("[\"src\",\"tgtBlank\"]", "{\"syncStage\":\"CDC\",\"batchOffset\":\"   \"}");
        spWithBlank.put("[\"src\",\"tgtKeep\"]", originalProgressJson);

        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("attrs.syncProgress", spWithBlank), TmTestData.COLL_TASK);
        seed.backdateField(TmTestData.COLL_TASK, taskId, "last_updated", java.time.Duration.ofHours(3));
        Date lastUpdatedBefore = seed.findTaskDoc(taskId).getDate("last_updated");

        TaskDto dto = taskService.findById(taskId, adminId.user());
        assertDoesNotThrow(() -> ReflectionTestUtils.invokeMethod(
                taskService, "cleanRemoveTableBatchOffset", dto, List.of("t1", "t2")));

        Document after = seed.findTaskDoc(taskId);
        Document spAfter = after.get("attrs", Document.class).get("syncProgress", Document.class);
        assertAll("空 batchOffset 跳过且无删表不写 Mongo",
                () -> assertEquals(lastUpdatedBefore, after.getDate("last_updated"), "无删表时 needUpdate=false 不应写库"),
                () -> assertEquals(originalProgressJson, spAfter.getString("[\"src\",\"tgtKeep\"]"), "原 batchOffset 字符串应保持原样未重编码写入")
        );
    }

    // ==================== TM-01.2-15 ====================

    @Test
    @DisplayName("TM-01.2-15 状态转 wait_run 写 scheduledTime/pingTime，转 running 自动 unset ldpNewTables")
    void tm01_2_15_shouldUnsetLdpNewTablesOnRunningAndSeedPingTimeOnWaitRunAndRunning() {
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("tm01215-sm"), TaskDto.STATUS_SCHEDULING,
                srcConnId, tgtConnId, List.of("t1", "t2", "t3"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("ldpNewTables", List.of("t3")), TmTestData.COLL_TASK);

        // 1. scheduling -> wait_run (SCHEDULE_SUCCESS)
        TaskDto schedulingTask = taskService.findById(taskId, adminId.user());
        StateMachineResult toWaitRun = stateMachineService.executeAboutTask(schedulingTask, DataFlowEvent.SCHEDULE_SUCCESS, adminId.user());
        assertTrue(toWaitRun.isOk(), "scheduling -> wait_run 必须成功: " + toWaitRun);

        Document waitRunDoc = seed.findTaskDoc(taskId);
        assertAll("wait_run 预置 scheduledTime 与 long 型 pingTime 且保留 ldpNewTables",
                () -> assertEquals(TaskDto.STATUS_WAIT_RUN, waitRunDoc.getString("status")),
                () -> assertNotNull(waitRunDoc.getDate("scheduledTime")),
                () -> assertTrue(waitRunDoc.get("pingTime") instanceof Long, "pingTime 必须为 epoch-millis Long"),
                () -> assertEquals(List.of("t3"), waitRunDoc.getList("ldpNewTables", String.class))
        );

        // 2. wait_run -> running (RUNNING) → 自动 unset ldpNewTables
        TaskDto waitRunTask = taskService.findById(taskId, adminId.user());
        StateMachineResult toRunning = stateMachineService.executeAboutTask(waitRunTask, DataFlowEvent.RUNNING, adminId.user());
        assertTrue(toRunning.isOk(), "wait_run -> running 必须成功: " + toRunning);

        Document runningDoc = seed.findTaskDoc(taskId);
        assertAll("running 自动 unset ldpNewTables 并写入 runningTime 与 pingTime",
                () -> assertEquals(TaskDto.STATUS_RUNNING, runningDoc.getString("status")),
                () -> assertFalse(runningDoc.containsKey("ldpNewTables"), "转 running 后 Mongo 文档必须 unset ldpNewTables"),
                () -> assertNotNull(runningDoc.getDate("runningTime")),
                () -> assertTrue(runningDoc.get("pingTime") instanceof Long)
        );
    }

    // ==================== TM-01.2-16 ====================

    @Test
    @DisplayName("TM-01.2-16 连续未启动多次编辑迁移任务 ldpNewTables 差集幂等保真")
    void tm01_2_16_shouldPreserveLdpNewTablesAcrossConsecutiveEditsBeforeStart() throws Exception {
        String recordId = new ObjectId().toHexString();
        ObjectId taskId = seedStoppedMigrateTaskWithRecord("tm01216-idem", List.of("t1"), recordId);
        seedRunTableMeasurement(taskId.toHexString(), recordId, "t1");

        // 第一次编辑加表 t2
        assertEquals("ok", patchTaskWithAttrs(taskId, List.of("t1", "t2"), null).path("code").asText());
        Document afterFirst = seed.findTaskDoc(taskId);
        assertEquals(List.of("t2"), afterFirst.getList("ldpNewTables", String.class));

        // 未启动前第二次编辑仅修改 desc 与 readBatchSize（不改表名单）
        Map<String, Object> secondPatch = new LinkedHashMap<>();
        secondPatch.put("id", taskId.toHexString());
        secondPatch.put("name", afterFirst.getString("name"));
        secondPatch.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        secondPatch.put("type", TaskDto.TYPE_INITIAL_SYNC_CDC);
        secondPatch.put("editVersion", afterFirst.getString("editVersion"));
        secondPatch.put("pageVersion", "p1");
        secondPatch.put("desc", "second-edit-before-start");
        secondPatch.put("readBatchSize", 256);
        secondPatch.put("dag", migrateDagMap("src-16", srcConnId.toHexString(), "tgt-16", tgtConnId.toHexString(),
                "custom", null, List.of("t1", "t2")));

        assertEquals("ok", patchTaskMvc(secondPatch).path("code").asText());

        Document afterSecond = seed.findTaskDoc(taskId);
        assertEquals(List.of("t2"), afterSecond.getList("ldpNewTables", String.class),
                "连续未启编辑后 ldpNewTables 差集必须保真不被误清空");
        assertEquals("second-edit-before-start", afterSecond.getString("desc"));
        assertEquals(256, afterSecond.getInteger("readBatchSize"));
    }

    // ==================== TM-01.2-17 ====================

    @Test
    @DisplayName("TM-01.2-17 PATCH /api/Task 与 PATCH /api/Task/{id} 强清 status 与推演/批写临时字段")
    void tm01_2_17_shouldForceClearStatusAndTransientFieldsOnPatchEndpoints() throws Exception {
        // 1. 非文件源任务走 PATCH /api/Task
        String dbTaskName = seed.uniqueName("tm01217-db");
        ObjectId dbTaskId = seed.seedMigrateTask(dbTaskName, TaskDto.STATUS_EDIT, srcConnId, tgtConnId, List.of("t1"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(dbTaskId)),
                new Update().set("editVersion", "1").set("pageVersion", "p1").unset("transformed"), TmTestData.COLL_TASK);

        Map<String, Object> dbPatch = new LinkedHashMap<>();
        dbPatch.put("id", dbTaskId.toHexString());
        dbPatch.put("name", dbTaskName);
        dbPatch.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        dbPatch.put("editVersion", "1");
        dbPatch.put("pageVersion", "p1");
        dbPatch.put("status", TaskDto.STATUS_RUNNING);
        dbPatch.put("transformed", true);
        dbPatch.put("transformUuid", "spoof-uuid");
        dbPatch.put("writeBatchSize", 99);
        dbPatch.put("writeBatchWaitMs", 99L);

        assertEquals("ok", patchTaskMvc(dbPatch).path("code").asText());
        Document dbAfter = seed.findTaskDoc(dbTaskId);
        // 注：checkTask 将 writeBatchSize/writeBatchWaitMs 置 null，ParentTaskDto getter 在 copyProperties 时归一化为 0 / 0L
        assertAll("PATCH /api/Task 非文件源强清状态与临时字段",
                () -> assertEquals(TaskDto.STATUS_EDIT, dbAfter.getString("status"), "Controller 强制 status=null 不得篡改原 status"),
                () -> assertNull(dbAfter.get("transformed"), "非文件源 checkTask 将 transformed 置 null 不写入 true"),
                () -> assertNull(dbAfter.get("transformUuid")),
                () -> assertEquals(0, dbAfter.getInteger("writeBatchSize"), "请求体 writeBatchSize=99 必须被清空（getter 归 0）"),
                () -> assertEquals(0L, dbAfter.getLong("writeBatchWaitMs"), "请求体 writeBatchWaitMs=99 必须被清空（getter 归 0L）")
        );

        // 2. 文件源（CSV）任务走 PATCH /api/Task/{id}：transformed 置 false，其余临时字段与 status 强清
        ObjectId csvConnId = seed.seedConnection(seed.uniqueName("csv-src"), "CSV", "csv-hash", Map.of(), adminId.user());
        String fileTaskName = seed.uniqueName("tm01217-file");
        ObjectId fileTaskId = seed.seedSyncTask(fileTaskName, TaskDto.STATUS_EDIT, csvConnId, "data.csv", tgtConnId, "csv_out", adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(fileTaskId)),
                new Update().set("editVersion", "1").set("pageVersion", "p1"), TmTestData.COLL_TASK);

        Map<String, Object> csvSrc = Map.of("id", "csv-1", "type", "table", "name", "data.csv",
                "connectionId", csvConnId.toHexString(), "tableName", "data.csv", "databaseType", "CSV");
        Map<String, Object> csvTgt = Map.of("id", "csv-2", "type", "table", "name", "csv_out",
                "connectionId", tgtConnId.toHexString(), "tableName", "csv_out", "databaseType", "Mysql");
        Map<String, Object> filePatch = new LinkedHashMap<>();
        filePatch.put("name", fileTaskName);
        filePatch.put("syncType", TaskDto.SYNC_TYPE_SYNC);
        filePatch.put("editVersion", "1");
        filePatch.put("pageVersion", "p1");
        filePatch.put("status", TaskDto.STATUS_RUNNING);
        filePatch.put("transformed", true);
        filePatch.put("transformUuid", "spoof-file-uuid");
        filePatch.put("writeBatchSize", 88);
        filePatch.put("writeBatchWaitMs", 88L);
        filePatch.put("dag", Map.of("nodes", List.of(csvSrc, csvTgt), "edges", List.of(Map.of("source", "csv-1", "target", "csv-2"))));

        String respStr = mockMvc.perform(asUser(patch("/api/Task/" + fileTaskId.toHexString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(filePatch)), adminId.user()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        JsonNode fileResp = MAPPER.readTree(respStr);
        assertEquals("ok", fileResp.path("code").asText(), respStr);

        Document fileAfter = seed.findTaskDoc(fileTaskId);
        assertAll("PATCH /api/Task/{id} 文件源强清状态与临时字段并置 transformed=false",
                () -> assertEquals(TaskDto.STATUS_EDIT, fileAfter.getString("status")),
                () -> assertEquals(Boolean.FALSE, fileAfter.getBoolean("transformed")),
                () -> assertTrue(fileResp.path("data").path("transformUuid").isNull() || fileResp.path("data").path("transformUuid").isMissingNode(),
                        "checkTask 同步落库返回时 transformUuid 必须已清空: " + respStr),
                () -> assertNotEquals("spoof-file-uuid", fileAfter.get("transformUuid"),
                        "客户端伪造的 transformUuid 严禁落库"),
                () -> assertEquals(0, fileAfter.getInteger("writeBatchSize")),
                () -> assertEquals(0L, fileAfter.getLong("writeBatchWaitMs"))
        );
    }

    // ==================== TM-01.2-18 ====================

    @Test
    @DisplayName("TM-01.2-18 updateById 缺失任务回退 create（空 id 与非空不存在 id 均正常落库）与告警接收人防篡改")
    void tm01_2_18_shouldFallbackToCreateWhenMissingAndProtectAlarmReceiversOnUpdate() {
        // 1. 对照组：id=null 调用 updateById → 回退 create 正常 insert 落库 edit 态
        String nullIdName = seed.uniqueName("tm01218-nullid");
        TaskDto nullIdTask = new TaskDto();
        nullIdTask.setName(nullIdName);
        nullIdTask.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        nullIdTask.setStatus(TaskDto.STATUS_RUNNING);
        TaskDto created = taskService.updateById(nullIdTask, adminId.user());
        assertNotNull(created);
        assertNotNull(created.getId());
        seed.track(TmTestData.COLL_TASK, created.getId());

        Document createdDoc = seed.findTaskDoc(created.getId());
        assertNotNull(createdDoc, "id=null 回退 create 应真实落库");
        assertEquals(TaskDto.STATUS_EDIT, createdDoc.getString("status"));
        assertEquals(nullIdName, createdDoc.getString("name"));

        // 2. 传入不存在的非空 ObjectId 调 updateById，checkTask 回退 create 前清 id=null，必须正常 insert 落库
        ObjectId absentId = new ObjectId();
        String absentName = seed.uniqueName("tm01218-absent");
        TaskDto missing = new TaskDto();
        missing.setId(absentId);
        missing.setName(absentName);
        missing.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        missing.setStatus(TaskDto.STATUS_RUNNING);
        TaskDto fallbackResult = taskService.updateById(missing, adminId.user());
        assertNotNull(fallbackResult, "前置哨兵：updateById 返回非空 DTO");
        assertEquals(TaskDto.STATUS_EDIT, fallbackResult.getStatus(), "前置哨兵：回退 create 已将 DTO 置 edit");
        seed.track(TmTestData.COLL_TASK, absentId);
        if (fallbackResult.getId() != null) {
            seed.track(TmTestData.COLL_TASK, fallbackResult.getId());
        }

        Document persistedDoc = fallbackResult.getId() == null ? null : seed.findTaskDoc(fallbackResult.getId());
        long persistedCount = seed.countTasksByName(absentName);
        assertAll("updateById 传入不存在 id 回退 create 后必须在 MongoDB 真实落库",
                () -> assertNotNull(persistedDoc, "updateById 传入不存在 id 回退 create 后必须在 MongoDB 真实落库"),
                () -> assertEquals(1L, persistedCount, "updateById 传入不存在 id 回退 create 后必须在 MongoDB 真实落库"));

        // 3. 编辑已有任务（importTask=false）篡改 alarmReceivers/emailReceivers → 强保原值
        Document origReceiver = new Document("type", "EMAIL").append("email", "guard@tapdata.it").append("name", "Guard");
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(created.getId())),
                new Update()
                        .set("alarmReceivers", List.of(origReceiver))
                        .set("emailReceivers", List.of("guard@tapdata.it")),
                TmTestData.COLL_TASK);

        TaskDto tamper = taskService.findById(created.getId(), adminId.user());
        tamper.setAlarmReceivers(List.of());
        tamper.setEmailReceivers(List.of("hacker@evil.test"));
        tamper.setDesc("updated-safely");
        taskService.updateById(tamper, adminId.user());

        Document afterTamper = seed.findTaskDoc(created.getId());
        assertEquals("updated-safely", afterTamper.getString("desc"));
        assertEquals("guard@tapdata.it", afterTamper.getList("alarmReceivers", Document.class).get(0).getString("email"));
        assertEquals(List.of("guard@tapdata.it"), afterTamper.getList("emailReceivers", String.class));
    }

    // ==================== TM-01.2-19 ====================

    @Test
    @DisplayName("TM-01.2-19 confirmById DAG 校验失败阻断 Task.ListWarnMessage 与成功流转 wait_start")
    void tm01_2_19_shouldBlockInvalidDagOnConfirmAndTransitionValidDagToWaitStart() throws Exception {
        String taskName = seed.uniqueName("tm01219-confirm");
        ObjectId taskId = seed.seedMigrateTask(taskName, TaskDto.STATUS_EDIT, srcConnId, tgtConnId, List.of("orders"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("editVersion", "1").set("pageVersion", "p1"), TmTestData.COLL_TASK);

        // 1. 非法 DAG（无目标节点的孤立源节点导致 dag.validate() 非空）→ 抛 Task.ListWarnMessage 且维持 edit
        Map<String, Object> invalidPayload = new LinkedHashMap<>();
        invalidPayload.put("name", taskName);
        invalidPayload.put("status", TaskDto.STATUS_EDIT);
        invalidPayload.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        invalidPayload.put("editVersion", "1");
        invalidPayload.put("pageVersion", "p1");
        invalidPayload.put("dag", Map.of(
                "nodes", List.of(databaseNodeMap("only-src", srcConnId.toHexString(), "custom", null, List.of("orders"))),
                "edges", List.of()));

        JsonNode invalidResp = patchConfirm(taskId, invalidPayload);
        assertEquals("Task.ListWarnMessage", invalidResp.path("code").asText(), "非法 DAG 必须抛 Task.ListWarnMessage: " + invalidResp);
        assertEquals(TaskDto.STATUS_EDIT, seed.findTaskDoc(taskId).getString("status"));

        // 2. 合法 DAG → CONFIRM 状态机推进 edit -> wait_start
        Map<String, Object> validPayload = new LinkedHashMap<>(invalidPayload);
        validPayload.put("dag", migrateDagMap("s-19", srcConnId.toHexString(), "t-19", tgtConnId.toHexString(),
                "custom", null, List.of("orders")));
        JsonNode validResp = patchConfirm(taskId, validPayload);
        assertEquals("ok", validResp.path("code").asText(), "合法 DAG confirm 应成功: " + validResp);
        assertEquals(TaskDto.STATUS_WAIT_START, seed.findTaskDoc(taskId).getString("status"));
    }

    // ==================== TM-01.2-20 ====================

    @Test
    @DisplayName("TM-01.2-20 confirmById 现行 DDL 契约：ddlConfiguration=SYNCHRONIZATION 与 MigrateJsProcessorNode 共存可正常确认无 NPE")
    void tm01_2_20_shouldRejectDdlConflictWithMigrateJsProcessorOnConfirm() throws Exception {
        // 说明：废弃字段 enableDDL 已被 3.5-12.json 迁移为 ddlConfiguration，且 TAP-13333 已正式支持 JS 脚本节点 + DDL 同步。
        // 本用例验证现行合法契约：含 ddlConfiguration=SYNCHRONIZATION（未传废弃 enableDDL）及 MigrateJsProcessorNode 的 migrate 任务
        // 调用 confirmById 均能正常通过无 NPE 并推进至 wait_start。

        // 1. 对照组：无 JS 节点开启 ddlConfiguration=SYNCHRONIZATION 时 confirm 正常流转 wait_start
        String ctrlName = seed.uniqueName("tm01220-ctrl");
        ObjectId ctrlId = seed.seedMigrateTask(ctrlName, TaskDto.STATUS_EDIT, srcConnId, tgtConnId, List.of("orders"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(ctrlId)),
                new Update().set("editVersion", "1").set("pageVersion", "p1"), TmTestData.COLL_TASK);
        Map<String, Object> ctrlSrc = databaseNodeMap("s-ctrl", srcConnId.toHexString(), "custom", null, List.of("orders"));
        ctrlSrc.put("ddlConfiguration", "SYNCHRONIZATION");
        Map<String, Object> ctrlPayload = new LinkedHashMap<>();
        ctrlPayload.put("name", ctrlName);
        ctrlPayload.put("status", TaskDto.STATUS_EDIT);
        ctrlPayload.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        ctrlPayload.put("editVersion", "1");
        ctrlPayload.put("pageVersion", "p1");
        ctrlPayload.put("dag", Map.of(
                "nodes", List.of(ctrlSrc, databaseNodeMap("t-ctrl", tgtConnId.toHexString(), null, null, null)),
                "edges", List.of(Map.of("source", "s-ctrl", "target", "t-ctrl"))));
        assertEquals("ok", patchConfirm(ctrlId, ctrlPayload).path("code").asText());
        assertEquals(TaskDto.STATUS_WAIT_START, seed.findTaskDoc(ctrlId).getString("status"));

        // 2. 现行合法契约：ddlConfiguration=SYNCHRONIZATION（未传废弃 enableDDL）且挂 MigrateJsProcessorNode 调 confirmById 正常通过无 NPE
        String jsDdlName = seed.uniqueName("tm01220-js-ddl");
        ObjectId jsDdlId = seed.seedMigrateTask(jsDdlName, TaskDto.STATUS_EDIT, srcConnId, tgtConnId, List.of("orders"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(jsDdlId)),
                new Update().set("editVersion", "1").set("pageVersion", "p1"), TmTestData.COLL_TASK);

        Map<String, Object> jsDdlSrc = databaseNodeMap("s-ddl", srcConnId.toHexString(), "custom", null, List.of("orders"));
        jsDdlSrc.put("ddlConfiguration", "SYNCHRONIZATION");
        Map<String, Object> jsProc = new LinkedHashMap<>();
        jsProc.put("id", "js-ddl");
        jsProc.put("type", "migrate_js_processor");
        jsProc.put("name", "js-node");
        jsProc.put("script", "function process(record){ return record; }");
        Map<String, Object> jsDdlPayload = new LinkedHashMap<>();
        jsDdlPayload.put("name", jsDdlName);
        jsDdlPayload.put("status", TaskDto.STATUS_EDIT);
        jsDdlPayload.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        jsDdlPayload.put("editVersion", "1");
        jsDdlPayload.put("pageVersion", "p1");
        jsDdlPayload.put("dag", Map.of(
                "nodes", List.of(jsDdlSrc, jsProc, databaseNodeMap("t-ddl", tgtConnId.toHexString(), null, null, null)),
                "edges", List.of(
                        Map.of("source", "s-ddl", "target", "js-ddl"),
                        Map.of("source", "js-ddl", "target", "t-ddl"))));

        JsonNode jsDdlResp = patchConfirm(jsDdlId, jsDdlPayload);
        Document jsDdlDoc = seed.findTaskDoc(jsDdlId);
        assertAll("现行 DDL 契约下 MigrateJsProcessorNode + ddlConfiguration=SYNCHRONIZATION 必须正常 confirm 且推进至 wait_start",
                () -> assertEquals("ok", jsDdlResp.path("code").asText(),
                        "confirmById 应正常返回 ok 无 NPE: " + jsDdlResp),
                () -> assertEquals(TaskDto.STATUS_WAIT_START, jsDdlDoc.getString("status"),
                        "合法 migrate + JS + DDL 任务 confirm 后必须流转至 wait_start"));
    }

    // ==================== TM-01.2-21 ====================

    @Test
    @DisplayName("TM-01.2-21 共享缓存任务通用写入口守卫拦截与 needCreateIndex 白名单放行")
    void tm01_2_21_shouldGuardGenericWriteEntriesAgainstShareCacheDagMutation() {
        ObjectId storageId = seed.seedExternalStorage(seed.uniqueName("sc-store"), "mongodb", "mongodb://127.0.0.1:27017/cache", false, adminId.user());
        ObjectId cacheTaskId = seedShareCacheTask(seed.uniqueName("tm01221-cache"), TaskDto.STATUS_WAIT_START, storageId.toHexString(), "rev-001");
        TaskDto existing = taskService.findById(cacheTaskId, adminId.user());
        Where byId = Where.where("_id", cacheTaskId);

        assertAll("通用写入口全面拦截共享缓存 DAG/cacheKeyRevision 修改",
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate",
                        assertThrows(BizException.class, () -> taskService.replaceById(cacheTaskId, existing, adminId.user())).getErrorCode()),
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate",
                        assertThrows(BizException.class, () -> taskService.replaceOrInsert(existing, adminId.user())).getErrorCode()),
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate",
                        assertThrows(BizException.class, () -> taskService.upsertByWhere(byId, existing, adminId.user())).getErrorCode()),
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate",
                        assertThrows(BizException.class, () -> taskService.updateByWhere(byId, existing, adminId.user())).getErrorCode()),
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate",
                        assertThrows(BizException.class, () -> taskService.updateByWhere(byId,
                                new Document("$set", new Document("dag.nodes.1.cacheKeyRevision", "spoofed")), adminId.user())).getErrorCode()),
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate",
                        assertThrows(BizException.class, () -> taskService.updateByWhere(byId,
                                new Document("$set", new Document("dag.nodes.1.cacheName", "hacked")), adminId.user())).getErrorCode())
        );

        // 白名单：updateByWhere 仅更新 dag.nodes.$.needCreateIndex 字符串数组 → 放行
        Where elemWhere = Where.where("_id", cacheTaskId).and("dag.nodes.id", "cache-node");
        long modified = taskService.updateByWhere(elemWhere,
                new Document("$set", new Document("dag.nodes.$.needCreateIndex", List.of("idx_order_id"))),
                adminId.user());
        assertEquals(1L, modified);
        Document updatedNode = findNodeDoc(seed.findTaskDoc(cacheTaskId), "cache-node");
        assertEquals(List.of("idx_order_id"), updatedNode.getList("needCreateIndex", String.class));
    }

    // ==================== TM-01.2-22 ====================

    @Test
    @DisplayName("TM-01.2-22 共享缓存键空间变更版本推进与外存类型/缺失/运行状态拦截")
    void tm01_2_22_shouldAdvanceShareCacheKeyRevisionAndValidateStorageAndStatus() {
        ObjectId mongoStorageId = seed.seedExternalStorage(seed.uniqueName("sc-mongo"), "mongodb", "mongodb://127.0.0.1:27017/sc", false, adminId.user());
        ObjectId rocksStorageId = seed.seedExternalStorage(seed.uniqueName("sc-rocks"), "rocksdb", "/tmp/rocks", false, adminId.user());

        String oldRev = new ObjectId().toHexString();
        ObjectId taskId = seedShareCacheTask(seed.uniqueName("tm01222-rev"), TaskDto.STATUS_WAIT_START, mongoStorageId.toHexString(), oldRev);
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("snapshotDoneAt", 123456L).set("currentEventTimestamp", 789L)
                        .set("nodeCurrentEventTimestamp", Map.of("src", 789L)),
                TmTestData.COLL_TASK);

        // 1. 非 Mongo 存储（rocksdb）改键空间 → 抛 Task.ShareCacheStorageUnsupported
        TaskDto prevStopped = taskService.findById(taskId, adminId.user());
        TaskDto nonMongoChange = taskService.findById(taskId, adminId.user());
        CacheNode cnRocks = (CacheNode) taskService.getCacheNode(nonMongoChange);
        cnRocks.setCacheKeys("id,sku");
        cnRocks.setExternalStorageId(rocksStorageId.toHexString());
        BizException unsupportedEx = assertThrows(BizException.class,
                () -> ReflectionTestUtils.invokeMethod(taskService, "updateShareCacheKeyRevision", nonMongoChange, prevStopped));
        assertEquals("Task.ShareCacheStorageUnsupported", unsupportedEx.getErrorCode());

        // 2. 存储缺失（临时备份并移除库中默认外存后复原）→ 抛 Task.ShareCacheStorageUnavailable
        List<Document> defaultStoragesBackup = new ArrayList<>();
        Query defaultStorageQuery = Query.query(new Criteria().orOperator(
                Criteria.where("defaultStorage").is(true),
                Criteria.where("name").is("Tapdata MongoDB External Storage")));
        mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE).find(defaultStorageQuery.getQueryObject()).into(defaultStoragesBackup);
        mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE).deleteMany(defaultStorageQuery.getQueryObject());
        try {
            TaskDto missingStorageChange = taskService.findById(taskId, adminId.user());
            CacheNode cnMissing = (CacheNode) taskService.getCacheNode(missingStorageChange);
            cnMissing.setCacheKeys("id,missing");
            cnMissing.setExternalStorageId(new ObjectId().toHexString());
            BizException unavailableEx = assertThrows(BizException.class,
                    () -> ReflectionTestUtils.invokeMethod(taskService, "updateShareCacheKeyRevision", missingStorageChange, prevStopped));
            assertEquals("Task.ShareCacheStorageUnavailable", unavailableEx.getErrorCode());
        } finally {
            for (Document doc : defaultStoragesBackup) {
                mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE).insertOne(doc);
            }
        }

        // 3. 运行态（running / wait_run，不在 to_start_status 中）改键空间 → 抛 Task.StartStatusInvalid
        TaskDto prevRunning = taskService.findById(taskId, adminId.user());
        prevRunning.setStatus(TaskDto.STATUS_RUNNING);
        TaskDto runningChange = taskService.findById(taskId, adminId.user());
        ((CacheNode) taskService.getCacheNode(runningChange)).setCacheKeys("id,running_edit");
        BizException statusEx = assertThrows(BizException.class,
                () -> ReflectionTestUtils.invokeMethod(taskService, "updateShareCacheKeyRevision", runningChange, prevRunning));
        assertEquals("Task.StartStatusInvalid", statusEx.getErrorCode());

        // 4. 停机可启态（wait_start）+ Mongo 存储改键空间 → 推进 cacheKeyRevision、置 resetShareCacheTimestamps=true、清时间戳
        TaskDto validChange = taskService.findById(taskId, adminId.user());
        ((CacheNode) taskService.getCacheNode(validChange)).setCacheKeys("id,price");
        ReflectionTestUtils.invokeMethod(taskService, "updateShareCacheKeyRevision", validChange, prevStopped);
        CacheNode updatedCache = (CacheNode) taskService.getCacheNode(validChange);
        assertAll("Mongo 外存变更键空间版本推进与时间戳重置",
                () -> assertNotNull(updatedCache.getCacheKeyRevision()),
                () -> assertTrue(updatedCache.getCacheKeyRevision().compareTo(oldRev) > 0, "新版本必须单调递增"),
                () -> assertTrue(validChange.isResetShareCacheTimestamps()),
                () -> assertNull(validChange.getSnapshotDoneAt()),
                () -> assertNull(validChange.getCurrentEventTimestamp()),
                () -> assertNull(validChange.getNodeCurrentEventTimestamp())
        );
    }

    // ==================== TM-01.2-23 ====================

    @Test
    @DisplayName("TM-01.2-23 syncTaskSetting 级联清理改名映射、清已修复 notSupportFieldMap 并按优先级回填 updateConditionFieldMap")
    void tm01_2_23_shouldCascadeCleanRenameMappingsAndBackfillUpdateConditionFieldMap() {
        ObjectId taskId = new ObjectId();
        String targetNodeId = "tgt-23";

        // 播种 3 张目标虚拟模型：t_pk（主键优先）、t_uniq（唯一索引次之）、t_vhash（无主无唯一回退 _no_pk_hash），
        // 且 t_vhash 设 hasPrimaryKey=false, hasUnionIndex=false, hasUpdateField=false 触发 countUpdateExNum > 0
        seedVirtualTargetMeta(taskId.toHexString(), targetNodeId, "t_pk", true, false, false);
        seedVirtualTargetMeta(taskId.toHexString(), targetNodeId, "t_uniq", false, true, false);
        seedVirtualTargetMeta(taskId.toHexString(), targetNodeId, "t_vhash", false, false, true);

        DatabaseNode src = new DatabaseNode();
        src.setId("src-23");
        src.setName("src-23");
        src.setConnectionId(srcConnId.toHexString());
        src.setMigrateTableSelectType("custom");
        src.setTableNames(new ArrayList<>(List.of("t_pk", "t_uniq", "t_vhash"))); // 已移除 t_removed

        TableRenameProcessNode tableRename = new TableRenameProcessNode();
        tableRename.setId("tr-23");
        tableRename.setName("tr-23");
        TableRenameTableInfo renameInfo = new TableRenameTableInfo();
        renameInfo.setOriginTableName("t_pk");
        renameInfo.setCurrentTableName("t_pk_v2");
        tableRename.setTableNames(new LinkedHashSet<>(List.of(renameInfo)));

        MigrateFieldRenameProcessorNode fieldRename = new MigrateFieldRenameProcessorNode();
        fieldRename.setId("fr-23");
        fieldRename.setName("fr-23");
        TableFieldInfo keepInfo = new TableFieldInfo();
        keepInfo.setOriginTableName("t_pk");
        keepInfo.setPreviousTableName("t_pk_old");
        TableFieldInfo staleInfo = new TableFieldInfo();
        staleInfo.setOriginTableName("t_removed");
        staleInfo.setPreviousTableName("t_removed");
        fieldRename.setFieldsMapping(new LinkedList<>(List.of(keepInfo, staleInfo)));

        DatabaseNode tgt = new DatabaseNode();
        tgt.setId(targetNodeId);
        tgt.setName(targetNodeId);
        tgt.setConnectionId(tgtConnId.toHexString());
        // 预置历史未支持字段，因虚拟模型中无缺失类型将被清空为 EMPTY_MAP
        tgt.setNotSupportFieldMap(new HashMap<>(Map.of("t_pk", List.of("legacy_unsupported_col"))));

        Dag rawDag = new Dag();
        rawDag.setNodes(List.of(src, tableRename, fieldRename, tgt));
        rawDag.setEdges(List.of(
                new Edge("src-23", "tr-23"),
                new Edge("tr-23", "fr-23"),
                new Edge("fr-23", targetNodeId)));

        TaskDto taskDto = new TaskDto();
        taskDto.setId(taskId);
        taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        taskDto.setDag(DAG.build(rawDag));

        taskSaveService.syncTaskSetting(taskDto, adminId.user());

        Map<String, List<String>> condMap = tgt.getUpdateConditionFieldMap();
        assertAll("syncTaskSetting 级联清理、清空已修复 notSupportFieldMap 及优先级回填 updateConditionFieldMap",
                () -> assertEquals(1, fieldRename.getFieldsMapping().size(), "失效表 t_removed 映射必须清除"),
                () -> assertEquals("t_pk", fieldRename.getFieldsMapping().get(0).getOriginTableName()),
                () -> assertEquals("t_pk_v2", fieldRename.getFieldsMapping().get(0).getPreviousTableName(),
                        "必须同步上游 TableRenameProcessNode 新表名至 previousTableName"),
                () -> assertNotNull(tgt.getNotSupportFieldMap()),
                () -> assertTrue(tgt.getNotSupportFieldMap().isEmpty(), "notSupportFieldMap 已修复后必须清空"),
                () -> assertEquals(List.of("id"), condMap.get("t_pk"), "优先级 1：主键"),
                () -> assertEquals(List.of("uk_code"), condMap.get("t_uniq"), "优先级 2：唯一索引"),
                () -> assertEquals(List.of(NoPrimaryKeyVirtualField.FIELD_NAME), condMap.get("t_vhash"), "优先级 3：无主键虚拟列")
        );
    }

    // ==================== Helpers ====================

    private ObjectId seedStoppedMigrateTask(String prefix, List<String> tables) {
        return seedStoppedMigrateTaskWithRecord(prefix, tables, null);
    }

    private ObjectId seedStoppedMigrateTaskWithRecord(String prefix, List<String> tables, String taskRecordId) {
        String name = seed.uniqueName(prefix);
        ObjectId id = seed.seedMigrateTask(name, TaskDto.STATUS_STOP, srcConnId, tgtConnId, tables, adminId.user());
        Update u = new Update().set("editVersion", "1").set("pageVersion", "p1");
        if (taskRecordId != null) {
            u.set("taskRecordId", taskRecordId);
        }
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(id)), u, TmTestData.COLL_TASK);
        return id;
    }

    private ObjectId seedShareCacheTask(String name, String status, String storageId, String revision) {
        Document src = new Document("id", "src-node")
                .append("type", "table")
                .append("name", "products")
                .append("connectionId", srcConnId.toHexString())
                .append("tableName", "products")
                .append("databaseType", "Mysql");
        Document cache = new Document("id", "cache-node")
                .append("type", "mem_cache")
                .append("catalog", "memCache")
                .append("name", name)
                .append("cacheName", name)
                .append("cacheKeys", "id")
                .append("fields", List.of("id", "title"))
                .append("externalStorageId", storageId)
                .append("cacheKeyRevision", revision);
        Document dag = new Document("nodes", List.of(src, cache))
                .append("edges", List.of(new Document("source", "src-node").append("target", "cache-node")));
        return seed.seedTask(new Document()
                .append("name", name)
                .append("syncType", TaskDto.SYNC_TYPE_MEM_CACHE)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", status)
                .append("shareCache", true)
                .append("dag", dag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
    }

    private void seedRunTableMeasurement(String taskId, String taskRecordId, String tableName) {
        Document doc = new Document("_id", new ObjectId().toHexString())
                .append(MetricCons.F_GRANULARITY, Granularity.GRANULARITY_MINUTE)
                .append(MetricCons.F_DATE, new Date())
                .append(MetricCons.F_TAGS, new Document()
                        .append(MetricCons.Tags.F_TYPE, MetricCons.SampleType.TABLE.code())
                        .append(MetricCons.Tags.F_TASK_ID, taskId)
                        .append(MetricCons.Tags.F_TASK_RECORD_ID, taskRecordId)
                        .append(MetricCons.Tags.F_TABLE, tableName));
        seed.seedRawBson(MeasurementEntity.COLLECTION_NAME, doc);
    }

    private void seedVirtualTargetMeta(
            String taskId, String nodeId, String tableName, boolean hasPk, boolean hasUnique, boolean hasVirtualHash) {
        List<Document> fields = new ArrayList<>();
        if (hasPk) {
            fields.add(new Document("field_name", "id").append("primaryKey", true));
        } else {
            fields.add(new Document("field_name", "payload").append("primaryKey", false));
        }
        if (hasVirtualHash) {
            fields.add(new Document("field_name", NoPrimaryKeyVirtualField.FIELD_NAME)
                    .append("primaryKey", false)
                    .append("createSource", Field.SOURCE_VIRTUAL_HASH));
        }
        List<Document> indices = new ArrayList<>();
        if (hasUnique) {
            indices.add(new Document("indexName", "uk_1")
                    .append("unique", true)
                    .append("columns", List.of(new Document("columnName", "uk_code"))));
        }
        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, new Document()
                .append("qualified_name", "VT_" + taskId + "_" + nodeId + "_" + tableName)
                .append("original_name", tableName)
                .append("name", tableName)
                .append("meta_type", "table")
                .append("taskId", taskId)
                .append("nodeId", nodeId)
                .append("sourceType", SourceTypeEnum.VIRTUAL.name())
                .append("hasPrimaryKey", hasPk)
                .append("hasUnionIndex", hasUnique)
                .append("hasUpdateField", hasPk || hasUnique)
                .append("fields", fields)
                .append("indices", indices)
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
    }

    private JsonNode patchTaskMvc(Map<String, Object> payload) throws Exception {
        String content = mockMvc.perform(asUser(patch("/api/Task")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(payload)), adminId.user()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        return MAPPER.readTree(content);
    }

    private JsonNode patchConfirm(ObjectId taskId, Map<String, Object> payload) throws Exception {
        String content = mockMvc.perform(asUser(patch("/api/Task/confirm/" + taskId.toHexString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(payload)), adminId.user()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        return MAPPER.readTree(content);
    }

    private JsonNode patchTaskWithAttrs(ObjectId taskId, List<String> tables, Map<String, Object> attrs) throws Exception {
        Document existing = seed.findTaskDoc(taskId);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("id", taskId.toHexString());
        body.put("name", existing.getString("name"));
        body.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        body.put("type", TaskDto.TYPE_INITIAL_SYNC_CDC);
        body.put("editVersion", existing.getString("editVersion"));
        body.put("pageVersion", "p1");
        body.put("dag", migrateDagMap("src", srcConnId.toHexString(), "tgt", tgtConnId.toHexString(), "custom", null, tables));
        if (attrs != null) {
            body.put("attrs", attrs);
        }
        return patchTaskMvc(body);
    }

    private TaskDto buildPatchTaskDto(ObjectId taskId, List<String> tables, Map<String, Object> attrs) {
        Document existing = seed.findTaskDoc(taskId);
        TaskDto dto = new TaskDto();
        dto.setId(taskId);
        dto.setName(existing.getString("name"));
        dto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        dto.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
        dto.setEditVersion(existing.getString("editVersion"));
        dto.setPageVersion("p1");
        dto.setDag(buildDagFromMap(migrateDagMap("src", srcConnId.toHexString(), "tgt", tgtConnId.toHexString(), "custom", null, tables)));
        if (attrs != null) {
            dto.setAttrs(new HashMap<>(attrs));
        }
        return dto;
    }

    private static Map<String, Object> basePatchMap(
            ObjectId taskId, String name, String editVersion, String pageVersion, String desc) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("id", taskId.toHexString());
        map.put("name", name);
        map.put("syncType", TaskDto.SYNC_TYPE_MIGRATE);
        map.put("editVersion", editVersion);
        if (pageVersion != null) {
            map.put("pageVersion", pageVersion);
        }
        map.put("desc", desc);
        return map;
    }

    private static Map<String, Object> databaseNodeMap(
            String id, String connId, String selectType, String expression, List<String> tableNames) {
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("id", id);
        node.put("type", "database");
        node.put("name", id);
        node.put("connectionId", connId);
        node.put("databaseType", "Mysql");
        if (selectType != null) {
            node.put("migrateTableSelectType", selectType);
        }
        if (expression != null) {
            node.put("tableExpression", expression);
        }
        if (tableNames != null) {
            node.put("tableNames", tableNames);
        }
        return node;
    }

    private static Map<String, Object> migrateDagMap(
            String srcId, String srcConn, String tgtId, String tgtConn,
            String selectType, String expression, List<String> tables) {
        return Map.of(
                "nodes", List.of(
                        databaseNodeMap(srcId, srcConn, selectType, expression, tables),
                        databaseNodeMap(tgtId, tgtConn, null, null, null)),
                "edges", List.of(Map.of("source", srcId, "target", tgtId)));
    }

    private Map<String, Object> migrateDagWithRenameProcessors(List<String> selectedTables, List<String> mappedTables) {
        Map<String, Object> src = databaseNodeMap("src-r", srcConnId.toHexString(), "custom", null, selectedTables);
        List<Map<String, Object>> tableRenames = new ArrayList<>();
        List<Map<String, Object>> fieldMappings = new ArrayList<>();
        for (String tbl : mappedTables) {
            tableRenames.add(Map.of("originTableName", tbl, "currentTableName", tbl + "_renamed"));
            fieldMappings.add(Map.of(
                    "originTableName", tbl,
                    "previousTableName", tbl,
                    "fields", List.of(Map.of("sourceFieldName", "col_a", "targetFieldName", "col_a_new"))));
        }
        Map<String, Object> tableRename = new LinkedHashMap<>();
        tableRename.put("id", "tr-1");
        tableRename.put("type", "table_rename_processor");
        tableRename.put("name", "table-rename");
        tableRename.put("tableNames", tableRenames);

        Map<String, Object> fieldRename = new LinkedHashMap<>();
        fieldRename.put("id", "fr-1");
        fieldRename.put("type", "migrate_field_rename_processor");
        fieldRename.put("name", "field-rename");
        fieldRename.put("fieldsMapping", fieldMappings);

        Map<String, Object> tgt = databaseNodeMap("tgt-r", tgtConnId.toHexString(), null, null, null);
        return Map.of(
                "nodes", List.of(src, tableRename, fieldRename, tgt),
                "edges", List.of(
                        Map.of("source", "src-r", "target", "tr-1"),
                        Map.of("source", "tr-1", "target", "fr-1"),
                        Map.of("source", "fr-1", "target", "tgt-r")));
    }

    private static DAG buildDagFromMap(Map<String, Object> dagMap) {
        return DAG.build(JsonUtil.parseJsonUseJackson(JsonUtil.toJsonUseJackson(dagMap), Dag.class));
    }

    private static Document findNodeDoc(Document taskDoc, String nodeId) {
        List<Document> nodes = taskDoc.get("dag", Document.class).getList("nodes", Document.class);
        return nodes.stream()
                .filter(n -> Objects.equals(nodeId, n.getString("id")))
                .findFirst()
                .orElseThrow(() -> new AssertionError("未找到节点: " + nodeId));
    }

    private static String encodeBatchOffset(boolean withPrefix, boolean withCrlf, String... tables) {
        Map<String, Object> batchOffset = new HashMap<>();
        for (String table : tables) {
            Map<String, Object> status = new HashMap<>();
            status.put("batch_read_connector_status", "OVER");
            batchOffset.put(table, status);
        }
        byte[] bytes = InstanceFactory.instance(ObjectSerializable.class).fromObject(batchOffset);
        String encoded = Base64.getEncoder().encodeToString(bytes);
        if (withCrlf && encoded.length() > 16) {
            encoded = encoded.substring(0, 16) + "\r\n" + encoded.substring(16) + "\r\n";
        }
        return withPrefix ? TaskServiceImpl.ENCODE_PREFIX + encoded : encoded;
    }

    private static String syncProgressJson(String encodedBatchOffset) {
        return JsonUtil.toJsonUseJackson(Map.of(
                "syncStage", "CDC",
                "batchOffset", encodedBatchOffset));
    }

    private static Map<?, ?> decodeBatchOffsetFromProgressJson(String progressJson) throws Exception {
        JsonNode node = MAPPER.readTree(progressJson);
        String offset = node.path("batchOffset").asText();
        if (offset.startsWith(TaskServiceImpl.ENCODE_PREFIX)) {
            offset = offset.substring(TaskServiceImpl.ENCODE_PREFIX.length());
        }
        byte[] raw = Base64.getDecoder().decode(offset.replace("\r\n", ""));
        return (Map<?, ?>) InstanceFactory.instance(ObjectSerializable.class).toObject(raw);
    }

    private static AlarmSettingVO alarmSetting(AlarmKeyEnum key, List<NotifyEnum> notify) {
        AlarmSettingVO vo = new AlarmSettingVO();
        vo.setKey(key);
        vo.setOpen(true);
        vo.setNotify(new ArrayList<>(notify));
        return vo;
    }

    private static MetadataInstancesDto metaTable(String name, String metaType, boolean hasPk, boolean hasUnique) {
        MetadataInstancesDto dto = new MetadataInstancesDto();
        dto.setName(name);
        dto.setOriginalName(name);
        dto.setMetaType(metaType);
        Field f = new Field();
        f.setFieldName("id");
        f.setPrimaryKey(hasPk);
        dto.setFields(List.of(f));
        if (hasUnique) {
            TableIndex idx = new TableIndex();
            idx.setUnique(true);
            TableIndexColumn col = new TableIndexColumn();
            col.setColumnName("uk");
            idx.setColumns(List.of(col));
            dto.setIndices(List.of(idx));
        } else {
            dto.setIndices(List.of());
        }
        return dto;
    }

    private static DatabaseNode exprNode(String expr, Boolean partitionEnable, String noPkSelectType) {
        DatabaseNode node = new DatabaseNode();
        node.setMigrateTableSelectType("expression");
        node.setTableExpression(expr);
        node.setSyncSourcePartitionTableEnable(partitionEnable);
        node.setNoPrimaryKeyTableSelectType(noPkSelectType);
        return node;
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}
