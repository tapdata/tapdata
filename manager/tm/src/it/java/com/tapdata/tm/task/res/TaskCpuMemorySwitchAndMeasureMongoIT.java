package com.tapdata.tm.task.res;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.Settings.dto.SettingsDto;
import com.tapdata.tm.Settings.entity.Settings;
import com.tapdata.tm.Settings.service.SettingsServiceImpl;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.DefaultMongoConfig;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import com.tapdata.tm.monitor.param.MeasurementQueryParam;
import com.tapdata.tm.monitor.service.MeasurementServiceV2Impl;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.IDataPermissionHelper;
import com.tapdata.tm.task.constant.SyncType;
import com.tapdata.tm.task.controller.TaskController;
import com.tapdata.tm.task.repository.TaskRepository;
import com.tapdata.tm.task.service.TaskCheckInspectService;
import com.tapdata.tm.task.service.TaskNodeService;
import com.tapdata.tm.task.service.TaskRecordService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.worker.service.WorkerService;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.data.mongodb.core.convert.DefaultDbRefResolver;
import org.springframework.data.mongodb.core.convert.MappingMongoConverter;
import org.springframework.data.mongodb.core.convert.MongoCustomConversions;
import org.springframework.data.mongodb.core.mapping.MongoMappingContext;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TM-12.1（tapdata/tapdata-baseit#65）L1 真 MongoDB 集成测试：
 * 覆盖 cpu_mem_collector 开关关闭隐藏与不回填、运行中热切双向生效、continuous/INSTANT 查询过滤契约、
 * Settings 初始化脚本（4.24-9.json）父子依赖与 SettingServiceUtil 查询持久化，
 * 以及缺陷 D2（TAP-14138）、D3（TAP-14139）、D4（TAP-14140）、D5（TAP-14141）Strict XFAIL 锁定。
 */
@Timeout(60)
@Tag("tm-l1")
@RequiresMongo
class TaskCpuMemorySwitchAndMeasureMongoIT {

    @FunctionalInterface
    private interface MongoEnvAction {
        void run(TestEnv env) throws Exception;
    }

    private static final class TestEnv {
        final MongoTemplate mongo;
        final SettingsServiceImpl settingsService;
        final CpuMemoryService cpuMemoryService;
        final TaskRepository taskRepository;
        final TaskServiceImpl taskService;
        final MeasurementServiceV2Impl measurementService;

        TestEnv(MongoTemplate mongo) throws Exception {
            this.mongo = mongo;
            this.settingsService = new SettingsServiceImpl();
            this.settingsService.setMongoTemplate(mongo);

            this.cpuMemoryService = new CpuMemoryService();
            this.cpuMemoryService.setMongoOperations(mongo);
            this.cpuMemoryService.setSettingsService(this.settingsService);

            this.taskRepository = new TaskRepository(mongo);
            this.taskService = new TaskServiceImpl(this.taskRepository);
            ReflectionTestUtils.setField(this.taskService, "cpuMemoryService", this.cpuMemoryService);

            this.measurementService = new MeasurementServiceV2Impl(
                    CompletableFuture.completedFuture(mongo),
                    null,
                    this.taskService
            );
            ReflectionTestUtils.setField(this.measurementService, "cpuMemoryService", this.cpuMemoryService);
        }
    }

    private static MongoTemplate createProductionMongoTemplate(MongoClient client, String databaseName) {
        MongoDatabaseFactory factory = new SimpleMongoClientDatabaseFactory(client, databaseName);
        MongoCustomConversions conversions = new DefaultMongoConfig().mongoCustomConversions();
        MongoMappingContext mappingContext = new MongoMappingContext();
        mappingContext.setSimpleTypeHolder(conversions.getSimpleTypeHolder());
        mappingContext.afterPropertiesSet();
        MappingMongoConverter converter = new MappingMongoConverter(new DefaultDbRefResolver(factory), mappingContext);
        converter.setCustomConversions(conversions);
        converter.afterPropertiesSet();
        return new MongoTemplate(factory, converter);
    }

    private static void withMongo(String dbSuffix, MongoEnvAction action) throws Exception {
        String mongoUri = MongoTestGate.requireMongoUri();
        MongoClient client = MongoClients.create(mongoUri);
        String databaseName = MongoTestGate.resolveDatabaseName(mongoUri, dbSuffix);
        MongoTemplate mongoTemplate = createProductionMongoTemplate(client, databaseName);
        Object previousHelper = ReflectionTestUtils.getField(DataPermissionHelper.class, "iDataPermissionHelper");
        IDataPermissionHelper permissionHelper = mock(IDataPermissionHelper.class);
        when(permissionHelper.checkOfQuery(any(), any(), any(), any(), any(), any(), any()))
                .thenAnswer(inv -> ((java.util.function.Supplier<?>) inv.getArgument(5)).get());
        ReflectionTestUtils.setField(DataPermissionHelper.class, "iDataPermissionHelper", permissionHelper);
        Throwable failure = null;
        try {
            action.run(new TestEnv(mongoTemplate));
        } catch (Exception | Error e) {
            failure = e;
            throw e;
        } finally {
            ReflectionTestUtils.setField(DataPermissionHelper.class, "iDataPermissionHelper", previousHelper);
            try {
                MongoTestGate.cleanupDatabase(client, mongoUri, databaseName);
            } catch (RuntimeException | Error cleanupError) {
                if (failure == null) {
                    failure = cleanupError;
                } else {
                    failure.addSuppressed(cleanupError);
                }
            }
            try {
                client.close();
            } catch (RuntimeException | Error cleanupError) {
                if (failure == null) {
                    failure = cleanupError;
                } else {
                    failure.addSuppressed(cleanupError);
                }
            }
            if (failure instanceof Exception ex) {
                throw ex;
            }
            if (failure instanceof Error err) {
                throw err;
            }
        }
    }

    private static UserDetail createUser(String userId) {
        UserDetail user = mock(UserDetail.class);
        when(user.getUserId()).thenReturn(userId);
        when(user.getCustomerId()).thenReturn("cust-" + userId);
        when(user.getUsername()).thenReturn("tester-" + userId);
        when(user.isRoot()).thenReturn(true);
        return user;
    }

    private static void upsertSetting(MongoTemplate mongo, String id, String key, Object value, Object defaultValue) {
        Document doc = new Document("_id", id)
                .append("category", "Job")
                .append("key", key)
                .append("value", value)
                .append("default_value", defaultValue)
                .append("scope", "global")
                .append("user_visible", true);
        mongo.getCollection("Settings").insertOne(doc);
    }

    private static ObjectId insertTask(MongoTemplate mongo, String name, String userId, Map<String, Object> metricInfo) {
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("name", name)
                .append("user_id", userId)
                .append("customId", "cust-" + userId)
                .append("status", TaskDto.STATUS_RUNNING)
                .append("syncType", SyncType.MIGRATE.getValue())
                .append("is_deleted", false)
                .append("startTime", new Date());
        if (metricInfo != null) {
            doc.append("metricInfo", new Document(metricInfo));
        }
        mongo.getCollection("Task").insertOne(doc);
        return id;
    }

    private static Map<String, Number> usage(double cpu, long mem, long ts) {
        Map<String, Number> map = new LinkedHashMap<>();
        map.put("cpuUsage", cpu);
        map.put("memoryUsage", mem);
        map.put("lastUpdateTime", ts);
        return map;
    }

    private static void insertMeasurementSample(MongoTemplate mongo, String taskId, long minuteBucketMs,
                                                double cpu, long mem, double inputQps, double outputQps) {
        Document sample = new Document("date", new Date(minuteBucketMs))
                .append("vs", new Document("cpuUsage", cpu)
                        .append("memoryUsage", mem)
                        .append("inputQps", inputQps)
                        .append("outputQps", outputQps));
        Document doc = new Document("_id", new ObjectId())
                .append("grnty", "minute")
                .append("date", new Date(minuteBucketMs))
                .append("tags", new Document("type", "task").append("taskId", taskId))
                .append("ss", List.of(sample));
        mongo.getCollection(MeasurementEntity.COLLECTION_NAME).insertOne(doc);
    }

    private static MeasurementQueryParam.MeasurementQuerySample buildSampleQuery(String type, String taskId, List<String> fields) {
        MeasurementQueryParam.MeasurementQuerySample sample = new MeasurementQueryParam.MeasurementQuerySample();
        sample.setType(type);
        sample.setTags(Map.of("type", "task", "taskId", taskId));
        sample.setFields(new ArrayList<>(fields));
        return sample;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> firstSampleValues(Map<String, Object> getSamplesResult, String seriesKey) {
        Map<String, List<Map<String, Object>>> samples =
                (Map<String, List<Map<String, Object>>>) getSamplesResult.get("samples");
        assertNotNull(samples);
        List<Map<String, Object>> series = samples.get(seriesKey);
        assertNotNull(series, "seriesKey=" + seriesKey + " 不应为空");
        assertFalse(series.isEmpty(), "seriesKey=" + seriesKey + " 应包含样本");
        return series.get(0);
    }

    @Test
    @DisplayName("TM-09-02 cpu_mem_collector=false 隐藏 metricInfo、usageOpen=false 且不从 AgentMeasurementV2 回填")
    void tm0902_switchOffHidesMetricInfoSetsUsageOpenFalseAndNeverBackfillsHistory() throws Exception {
        withMongo("tm121_0902_switch_off", env -> {
            upsertSetting(env.mongo, "set-cpu-mem", "cpu_mem_collector", "false", "false");
            String userId = new ObjectId().toHexString();
            UserDetail user = createUser(userId);

            long ts = 1_760_700_000_000L;
            ObjectId reportedTask = insertTask(env.mongo, "has-metric-task", userId,
                    Map.of("cpuUsage", 42.0, "memoryUsage", 512_000L, "lastUpdateTime", ts));
            ObjectId unreportedTask = insertTask(env.mongo, "no-metric-task", userId, null);

            // 两任务在 AgentMeasurementV2 中均存在历史 cpuUsage / memoryUsage
            long minuteBucket = (ts / 60_000L) * 60_000L;
            insertMeasurementSample(env.mongo, reportedTask.toHexString(), minuteBucket, 71.5, 1_024_000L, 120.0, 118.0);
            insertMeasurementSample(env.mongo, unreportedTask.toHexString(), minuteBucket, 66.0, 2_048_000L, 95.0, 90.0);

            // 1) 任务列表：两个任务的 metricInfo 均被隐藏为 null，绝不从历史表回填
            Page<TaskDto> page = env.taskService.find(new Filter(), user);
            assertEquals(2L, page.getTotal());
            for (TaskDto dto : page.getItems()) {
                assertNull(dto.getMetricInfo(), "cpu_mem_collector=false 时列表必须隐藏 metricInfo 且不回填历史");
            }

            // 2) continuous 查询：usageOpen=false 且 cpuUsage/memoryUsage 字段被移除，inputQps 保留
            MeasurementQueryParam param = new MeasurementQueryParam();
            param.setStartAt(minuteBucket - 60_000L);
            param.setEndAt(minuteBucket + 60_000L);
            param.setSamples(Map.of("data", buildSampleQuery(
                    MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_CONTINUOUS,
                    reportedTask.toHexString(),
                    List.of("cpuUsage", "memoryUsage", "inputQps")
            )));
            @SuppressWarnings("unchecked")
            Map<String, Object> result = (Map<String, Object>) env.measurementService.getSamples(param);
            assertEquals(Boolean.FALSE, result.get("usageOpen"));
            Map<String, Object> row = firstSampleValues(result, "data");
            assertFalse(row.containsKey("cpuUsage"), "关闭开关后 continuous 返回不应包含 cpuUsage");
            assertFalse(row.containsKey("memoryUsage"), "关闭开关后 continuous 返回不应包含 memoryUsage");
            assertTrue(row.containsKey("inputQps"), "业务指标 inputQps 应正常返回");
        });
    }

    @Test
    @DisplayName("TM-09-03 运行中动态切 cpu_mem_collector（开→关即时隐藏 / 关→开仅展新指标不复旧历史）")
    void tm0903_runtimeDynamicToggleHidesImmediatelyAndReopenShowsOnlyFreshMetrics() throws Exception {
        withMongo("tm121_0903_dynamic_toggle", env -> {
            upsertSetting(env.mongo, "set-cpu-mem", "cpu_mem_collector", "true", "false");
            String userId = new ObjectId().toHexString();
            UserDetail user = createUser(userId);

            long ts1 = 1_760_800_000_000L;
            long minuteBucket = (ts1 / 60_000L) * 60_000L;
            ObjectId task1 = insertTask(env.mongo, "toggle-task-1", userId, null);
            ObjectId task2 = insertTask(env.mongo, "toggle-task-2-history-only", userId, null);
            insertMeasurementSample(env.mongo, task1.toHexString(), minuteBucket, 88.0, 8_888_000L, 50.0, 50.0);
            insertMeasurementSample(env.mongo, task2.toHexString(), minuteBucket, 77.0, 7_777_000L, 60.0, 60.0);

            env.cpuMemoryService.updateTaskCpuMemory(Map.of(task1.toHexString(), usage(22.0, 256_000L, ts1)));

            // 阶段 1：开 -> task1 展示 v1，task2 无上报仍为 null（不复旧历史）
            Map<ObjectId, TaskDto> phase1 = new HashMap<>();
            env.taskService.find(new Filter(), user).getItems().forEach(it -> phase1.put(it.getId(), it));
            assertEquals(22.0, ((Number) phase1.get(task1).getMetricInfo().get("cpuUsage")).doubleValue(), 0.0001);
            assertNull(phase1.get(task2).getMetricInfo());

            // 阶段 2：运行中热切 开 -> 关，立即隐藏
            env.settingsService.updateByWhere(
                    Where.where("key", "cpu_mem_collector"),
                    new Document("$set", new Document("value", "false"))
            );
            assertFalse(env.cpuMemoryService.hasOpenCpuMemory());
            Page<TaskDto> phase2 = env.taskService.find(new Filter(), user);
            phase2.getItems().forEach(it -> assertNull(it.getMetricInfo(), "开→关热切后应即时隐藏 metricInfo"));

            MeasurementQueryParam paramOff = new MeasurementQueryParam();
            paramOff.setStartAt(minuteBucket - 60_000L);
            paramOff.setEndAt(minuteBucket + 60_000L);
            paramOff.setSamples(Map.of("data", buildSampleQuery(
                    MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_CONTINUOUS,
                    task1.toHexString(),
                    List.of("cpuUsage", "memoryUsage", "inputQps")
            )));
            @SuppressWarnings("unchecked")
            Map<String, Object> resOff = (Map<String, Object>) env.measurementService.getSamples(paramOff);
            assertEquals(Boolean.FALSE, resOff.get("usageOpen"));

            // 阶段 3：运行中热切 关 -> 开，仅展示新上报值，未上报的 task2 绝不复用旧 AgentMeasurementV2 历史
            env.settingsService.updateByWhere(
                    Where.where("key", "cpu_mem_collector"),
                    new Document("$set", new Document("value", "true"))
            );
            assertTrue(env.cpuMemoryService.hasOpenCpuMemory());
            long ts2 = ts1 + 30_000L;
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(task1.toHexString(), usage(33.5, 512_000L, ts2)));

            Map<ObjectId, TaskDto> phase3 = new HashMap<>();
            env.taskService.find(new Filter(), user).getItems().forEach(it -> phase3.put(it.getId(), it));
            assertEquals(33.5, ((Number) phase3.get(task1).getMetricInfo().get("cpuUsage")).doubleValue(), 0.0001);
            assertEquals(ts2, ((Number) phase3.get(task1).getMetricInfo().get("lastUpdateTime")).longValue());
            assertNull(phase3.get(task2).getMetricInfo(), "重开开关后未上报任务绝不复用 AgentMeasurementV2 历史值");
        });
    }

    @Test
    @DisplayName("TM-09-10 cpu_mem_collector=false 时非 data 键或多键 continuous 查询不得绕过开关泄漏历史 cpuUsage/memoryUsage（Strict XFAIL 锁定 TAP-14138）")
    void tm0910_nonDataKeyOrMultiKeyContinuousQueryMustNotBypassSwitch() throws Exception {
        withMongo("tm121_0910_nondata_d2", env -> {
            upsertSetting(env.mongo, "set-cpu-mem", "cpu_mem_collector", "false", "false");
            String taskId = new ObjectId().toHexString();
            long minuteBucket = (System.currentTimeMillis() / 60_000L) * 60_000L - 120_000L;
            insertMeasurementSample(env.mongo, taskId, minuteBucket, 77.5, 4_096_000L, 120.0, 110.0);

            // 场景 A：单非 "data" 键 continuous 查询
            MeasurementQueryParam customOnlyParam = new MeasurementQueryParam();
            customOnlyParam.setStartAt(minuteBucket - 60_000L);
            customOnlyParam.setEndAt(minuteBucket + 60_000L);
            customOnlyParam.setSamples(Map.of("customSeries", buildSampleQuery(
                    MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_CONTINUOUS,
                    taskId,
                    List.of("cpuUsage", "memoryUsage", "inputQps")
            )));
            @SuppressWarnings("unchecked")
            Map<String, Object> customOnlyRes = (Map<String, Object>) env.measurementService.getSamples(customOnlyParam);
            Map<String, Object> customRow = firstSampleValues(customOnlyRes, "customSeries");

            // 场景 B：多键 {"data", "extraSeries"} continuous 查询
            MeasurementQueryParam multiKeyParam = new MeasurementQueryParam();
            multiKeyParam.setStartAt(minuteBucket - 60_000L);
            multiKeyParam.setEndAt(minuteBucket + 60_000L);
            Map<String, MeasurementQueryParam.MeasurementQuerySample> multiSamples = new LinkedHashMap<>();
            multiSamples.put("data", buildSampleQuery(
                    MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_CONTINUOUS,
                    taskId,
                    List.of("cpuUsage", "memoryUsage", "inputQps")
            ));
            multiSamples.put("extraSeries", buildSampleQuery(
                    MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_CONTINUOUS,
                    taskId,
                    List.of("cpuUsage", "memoryUsage", "inputQps")
            ));
            multiKeyParam.setSamples(multiSamples);
            @SuppressWarnings("unchecked")
            Map<String, Object> multiRes = (Map<String, Object>) env.measurementService.getSamples(multiKeyParam);
            Map<String, Object> extraRow = firstSampleValues(multiRes, "extraSeries");

            // 前置实证：当前硬编码 samples.get("data") 导致 customSeries 与 extraSeries 均泄漏 cpuUsage/memoryUsage
            assertTrue(customRow.containsKey("cpuUsage"), "前置实证：非 data 键绕过开关泄漏 cpuUsage");
            assertTrue(extraRow.containsKey("memoryUsage"), "前置实证：多键中非 data 键绕过开关泄漏 memoryUsage");

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#65/TAP-14138",
                    "CpuMemoryService#ignoreMeasureInfoIfNeed 硬编码 samples.get(\"data\") 导致非 data 键 continuous 查询绕过开关泄漏 cpuUsage/memoryUsage",
                    "expected: <false>",
                    () -> {
                        assertEquals(Boolean.FALSE, customOnlyRes.get("usageOpen"));
                        assertFalse(customRow.containsKey("cpuUsage"), "非 data 键 continuous 查询不得泄漏 cpuUsage");
                        assertFalse(customRow.containsKey("memoryUsage"), "非 data 键 continuous 查询不得泄漏 memoryUsage");
                        assertFalse(extraRow.containsKey("cpuUsage"), "多键 extraSeries 不得泄漏 cpuUsage");
                        assertFalse(extraRow.containsKey("memoryUsage"), "多键 extraSeries 不得泄漏 memoryUsage");
                    }
            );
        });
    }

    @Test
    @DisplayName("TM-09-11 continuous 开关关闭清空 cpuUsage/memoryUsage 保留业务指标，且 INSTANT 查询跳过开关过滤契约保真")
    void tm0911_continuousStripsCpuMemKeepsBusinessMetricsAndInstantSkipsFilterContract() throws Exception {
        withMongo("tm121_0911_instant_contract", env -> {
            upsertSetting(env.mongo, "set-cpu-mem", "cpu_mem_collector", "false", "false");
            String taskId = new ObjectId().toHexString();
            long minuteBucket = (System.currentTimeMillis() / 60_000L) * 60_000L - 120_000L;
            insertMeasurementSample(env.mongo, taskId, minuteBucket, 55.5, 2_048_000L, 320.0, 315.0);

            // 1) continuous 查询：cpuUsage/memoryUsage 被清空，inputQps/outputQps 保留真库数据
            MeasurementQueryParam contParam = new MeasurementQueryParam();
            contParam.setStartAt(minuteBucket - 60_000L);
            contParam.setEndAt(minuteBucket + 60_000L);
            contParam.setSamples(Map.of("data", buildSampleQuery(
                    MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_CONTINUOUS,
                    taskId,
                    List.of("cpuUsage", "memoryUsage", "inputQps", "outputQps")
            )));
            @SuppressWarnings("unchecked")
            Map<String, Object> contRes = (Map<String, Object>) env.measurementService.getSamples(contParam);
            assertEquals(Boolean.FALSE, contRes.get("usageOpen"));
            Map<String, Object> contRow = firstSampleValues(contRes, "data");
            assertFalse(contRow.containsKey("cpuUsage"));
            assertFalse(contRow.containsKey("memoryUsage"));
            assertTrue(contRow.containsKey("inputQps"));
            assertTrue(contRow.containsKey("outputQps"));

            // 2) INSTANT 查询：遵循既有契约跳过开关过滤，不写 usageOpen 且不篡改 fields
            MeasurementQueryParam instantParam = new MeasurementQueryParam();
            instantParam.setStartAt(minuteBucket - 60_000L);
            instantParam.setEndAt(minuteBucket + 60_000L);
            MeasurementQueryParam.MeasurementQuerySample instantSample = buildSampleQuery(
                    MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_INSTANT,
                    taskId,
                    List.of("cpuUsage", "memoryUsage", "inputQps")
            );
            instantParam.setSamples(Map.of("data", instantSample));
            @SuppressWarnings("unchecked")
            Map<String, Object> instantRes = (Map<String, Object>) env.measurementService.getSamples(instantParam);
            assertFalse(instantRes.containsKey("usageOpen"), "INSTANT 查询不应写入 usageOpen 字段");
            assertEquals(List.of("cpuUsage", "memoryUsage", "inputQps"), instantSample.getFields(),
                    "INSTANT 查询不得裁剪请求 fields");
        });
    }

    @Test
    @DisplayName("TM-09-12 cpu_mem_collector=false 时 TaskController#findById 与 findEditDataById 应隐藏 metricInfo（Strict XFAIL 锁定 TAP-14139）")
    void tm0912_findByIdAndFindEditDataByIdMustHideMetricInfoWhenSwitchOff() throws Exception {
        withMongo("tm121_0912_ctrl_d3", env -> {
            upsertSetting(env.mongo, "set-cpu-mem", "cpu_mem_collector", "false", "false");
            String userId = new ObjectId().toHexString();
            UserDetail user = createUser(userId);

            long ts = 1_760_900_000_000L;
            ObjectId taskId = insertTask(env.mongo, "detail-edit-task", userId,
                    Map.of("cpuUsage", 45.0, "memoryUsage", 1_024_000L, "lastUpdateTime", ts));

            // 列表接口已隐藏 metricInfo
            Filter filter = new Filter();
            filter.setWhere(Where.where("_id", taskId.toHexString()));
            assertNull(env.taskService.find(filter, user).getItems().get(0).getMetricInfo());

            // 组装真实 TaskController + 真实 TaskServiceImpl（仅 mock 非本用例目标的辅助服务）
            TaskController controller = new TaskController() {
                @Override
                public UserDetail getLoginUser() {
                    return user;
                }
            };
            controller.setTaskService(env.taskService);
            controller.setCpuMemoryService(env.cpuMemoryService);
            controller.setTaskCheckInspectService(mock(TaskCheckInspectService.class));
            controller.setTaskNodeService(mock(TaskNodeService.class));
            WorkerService workerService = mock(WorkerService.class);
            when(workerService.setHostName(any(TaskDto.class))).thenAnswer(inv -> inv.getArgument(0));
            controller.setWorkerService(workerService);
            controller.setTaskRecordService(mock(TaskRecordService.class));

            ResponseMessage<TaskDto> detailResp = controller.findById(null, taskId.toHexString(), null, null);
            ResponseMessage<TaskDto> editResp = controller.findEditDataById(taskId.toHexString(), null);

            TaskDto detailDto = detailResp.getData();
            TaskDto editDto = editResp.getData();
            assertNotNull(detailDto);
            assertNotNull(editDto);

            // 前置实证：findById 与 findEditDataById 均暴露了历史 metricInfo
            assertNotNull(detailDto.getMetricInfo(), "前置实证：TaskController#findById 暴露了 metricInfo");
            assertNotNull(editDto.getMetricInfo(), "前置实证：TaskController#findEditDataById 暴露了 metricInfo");

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#65/TAP-14139",
                    "TaskController#findById 与 findEditDataById 未调用 ignoreMetricInfoIfNeed，关闭开关后仍暴露历史 metricInfo",
                    "expected: <null>",
                    () -> {
                        assertNull(detailDto.getMetricInfo(), "关闭开关后 GET /api/Task/{id} 不应返回 metricInfo");
                        assertNull(editDto.getMetricInfo(), "关闭开关后 GET /api/Task/edit/{id} 不应返回 metricInfo");
                    }
            );
        });
    }

    @Test
    @DisplayName("TM-09-13 SettingsServiceImpl 更新 task.statistics.restriction 应校验 1~500 整数范围（Strict XFAIL 锁定 TAP-14140）")
    void tm0913_settingsServiceMustValidateTaskStatisticsRestrictionRangeAndFormat() throws Exception {
        withMongo("tm121_0913_settings_val_d4", env -> {
            Document settingDoc = new Document("_id", "set-restriction")
                    .append("category", "Job")
                    .append("key", "task.statistics.restriction")
                    .append("value", "200")
                    .append("default_value", "200")
                    .append("parent_key", "cpu_mem_collector")
                    .append("parent_value", "true")
                    .append("min", 1)
                    .append("max", 500);
            env.mongo.getCollection("Settings").insertOne(settingDoc);

            // 合法边界值 1 与 500 应正常持久化
            env.settingsService.updateByWhere(
                    Where.where("key", "task.statistics.restriction"),
                    new Document("$set", new Document("value", "1"))
            );
            assertEquals("1", String.valueOf(env.settingsService.getByKey("task.statistics.restriction").getValue()));

            env.settingsService.updateByWhere(
                    Where.where("key", "task.statistics.restriction"),
                    new Document("$set", new Document("value", "500"))
            );
            assertEquals("500", String.valueOf(env.settingsService.getByKey("task.statistics.restriction").getValue()));

            // 非法值测试：0、-5、501、非数字串 -> 生产代码未校验直接落库
            List<String> invalidValues = List.of("0", "-5", "501", "not-a-number");
            List<String> acceptedInvalidValues = new ArrayList<>();
            for (String invalid : invalidValues) {
                try {
                    env.settingsService.updateByWhere(
                            Where.where("key", "task.statistics.restriction"),
                            new Document("$set", new Document("value", invalid))
                    );
                    Settings after = env.settingsService.getByKey("task.statistics.restriction");
                    if (invalid.equals(String.valueOf(after.getValue()))) {
                        acceptedInvalidValues.add(invalid);
                    }
                } catch (RuntimeException ignored) {
                    // 预期行为：被服务端校验拒绝
                }
            }

            // 同样验证 save() 路径写入非法值
            SettingsDto badSaveDto = new SettingsDto();
            badSaveDto.setId("set-restriction");
            badSaveDto.setCategory("Job");
            badSaveDto.setKey("task.statistics.restriction");
            badSaveDto.setValue("999");
            try {
                env.settingsService.save(List.of(badSaveDto));
                if ("999".equals(String.valueOf(env.settingsService.getByKey("task.statistics.restriction").getValue()))) {
                    acceptedInvalidValues.add("save:999");
                }
            } catch (RuntimeException ignored) {
                // 预期行为
            }

            assertFalse(acceptedInvalidValues.isEmpty(), "前置实证：SettingsServiceImpl 当前未拦截非法 restriction 取值");

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#65/TAP-14140",
                    "SettingsServiceImpl 更新与保存路径缺失 task.statistics.restriction 的 1~500 范围与整数格式服务端校验",
                    "expected: <true>",
                    () -> assertTrue(acceptedInvalidValues.isEmpty(),
                            "非法取值不应被持久化到 MongoDB Settings，实际被放行：" + acceptedInvalidValues)
            );
        });
    }

    @Test
    @DisplayName("TM-09-14 CpuMemoryService#hasOpenCpuMemory 在 value 为 null/空串时应回退 default_value（Strict XFAIL 锁定 TAP-14141）")
    void tm0914_hasOpenCpuMemoryShouldFallbackToDefaultValueWhenValueNullOrBlank() throws Exception {
        withMongo("tm121_0914_default_val_d5", env -> {
            // 1) 保留既有契约：Settings 缺失（settings == null）-> false
            assertFalse(env.cpuMemoryService.hasOpenCpuMemory(), "settings == null 既有契约必须返回 false");

            // 2) 显式值 true / false 生效
            upsertSetting(env.mongo, "set-cpu-mem", "cpu_mem_collector", "true", "false");
            assertTrue(env.cpuMemoryService.hasOpenCpuMemory());
            env.mongo.getCollection("Settings").updateOne(
                    new Document("key", "cpu_mem_collector"),
                    new Document("$set", new Document("value", "false"))
            );
            assertFalse(env.cpuMemoryService.hasOpenCpuMemory());

            // 3) 缺陷 D5（TAP-14141）：settings != null 且 default_value="true"，但 value 为 null 或 "" 时忽略 default_value
            env.mongo.getCollection("Settings").updateOne(
                    new Document("key", "cpu_mem_collector"),
                    new Document("$set", new Document("value", null).append("default_value", "true"))
            );
            boolean resultWhenValueNull = env.cpuMemoryService.hasOpenCpuMemory();

            env.mongo.getCollection("Settings").updateOne(
                    new Document("key", "cpu_mem_collector"),
                    new Document("$set", new Document("value", "").append("default_value", "true"))
            );
            boolean resultWhenValueBlank = env.cpuMemoryService.hasOpenCpuMemory();

            assertFalse(resultWhenValueNull, "前置实证：value=null 且 default_value=true 时当前返回 false");
            assertFalse(resultWhenValueBlank, "前置实证：value=\"\" 且 default_value=true 时当前返回 false");

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#65/TAP-14141",
                    "CpuMemoryService#hasOpenCpuMemory 在 settings != null && value 为 null/空串时忽略 default_value，与 Engine CpuMemoryScheduler#hasOpenSwitch 语义分叉",
                    "expected: <true>",
                    () -> {
                        assertTrue(resultWhenValueNull, "value 为 null 时应回退 default_value=\"true\" 返回 true");
                        assertTrue(resultWhenValueBlank, "value 为空串时应回退 default_value=\"true\" 返回 true");
                    }
            );
        });
    }

    @Test
    @DisplayName("TM-09-15 Settings 初始化脚本 4.24-9.json 父子依赖落库与 SettingServiceUtil 查询持久化校验")
    void tm0915_settingsInitScript4249ParentChildMetadataAndSettingServiceUtilQueryPersistence() throws Exception {
        withMongo("tm121_0915_init_script", env -> {
            ObjectMapper mapper = new ObjectMapper();
            // 1) 在真 MongoDB 上执行真实的 init/idaas/4.24-9.json 与 4.13-51.json 脚本命令
            executeInitJsonCommands(env.mongo, mapper, "init/idaas/4.24-9.json");

            // 校验首次落库元数据与 $setOnInsert value=""
            Settings firstLoaded = env.settingsService.getByKey("task.statistics.restriction");
            assertNotNull(firstLoaded, "4.24-9.json 执行后应 upsert 出 task.statistics.restriction 配置");
            assertEquals("Job", firstLoaded.getCategory());
            assertEquals("cpu_mem_collector", firstLoaded.getParent_key());
            assertEquals("true", firstLoaded.getParent_value());
            assertEquals("200", firstLoaded.getDefault_value());
            assertEquals(1, firstLoaded.getMin());
            assertEquals(500, firstLoaded.getMax());
            assertEquals("", firstLoaded.getValue());
            assertEquals(Boolean.TRUE, firstLoaded.getUser_visible());

            // 2) 用户修改为 "150" 后再次重放 4.24-9.json：$setOnInsert 必须保留用户已配置的 "150"
            env.settingsService.updateByWhere(
                    Where.where("key", "task.statistics.restriction"),
                    new Document("$set", new Document("value", "150"))
            );
            executeInitJsonCommands(env.mongo, mapper, "init/idaas/4.24-9.json");
            Settings afterReplay = env.settingsService.getByKey("task.statistics.restriction");
            assertEquals("150", String.valueOf(afterReplay.getValue()), "重放初始化脚本不得覆盖已有用户 value");

            // 3) 通过 SettingsServiceImpl#findALl(decode, Query) -> SettingServiceUtil.copyProperties 验证查询 DTO 持久化与脱敏隔离
            upsertSetting(env.mongo, "set-smtp-pass", "smtp.server.password", "secret-pass-123", "");
            List<SettingsDto> dtos = env.settingsService.findALl("0",
                    Query.query(Criteria.where("key").in("task.statistics.restriction", "smtp.server.password")));
            Map<String, SettingsDto> byKey = new HashMap<>();
            dtos.forEach(d -> byKey.put(d.getKey(), d));

            SettingsDto restrictionDto = byKey.get("task.statistics.restriction");
            assertNotNull(restrictionDto);
            assertEquals("150", String.valueOf(restrictionDto.getValue()));
            assertEquals("200", String.valueOf(restrictionDto.getDefault_value()));
            assertEquals("cpu_mem_collector", restrictionDto.getParent_key());
            assertEquals("true", restrictionDto.getParent_value());
            assertEquals(1, restrictionDto.getMin());
            assertEquals(500, restrictionDto.getMax());
            assertEquals("*****", String.valueOf(byKey.get("smtp.server.password").getValue()),
                    "SettingServiceUtil 应仅对 smtp.server.password 掩码而不影响 restriction 配置");
        });
    }

    private static void executeInitJsonCommands(MongoTemplate mongo, ObjectMapper mapper, String resourcePath) throws Exception {
        try (InputStream is = TaskCpuMemorySwitchAndMeasureMongoIT.class.getClassLoader().getResourceAsStream(resourcePath)) {
            assertNotNull(is, "classpath 应包含初始化脚本 " + resourcePath);
            List<Map<String, Object>> commands = mapper.readValue(is, new TypeReference<>() {});
            for (Map<String, Object> cmd : commands) {
                Document commandDoc = Document.parse(mapper.writeValueAsString(cmd));
                Document res = mongo.getDb().runCommand(commandDoc);
                assertEquals(1.0, ((Number) res.get("ok")).doubleValue(), 0.0001, "执行初始化命令应成功：" + resourcePath);
            }
        }
    }
}
