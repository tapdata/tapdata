package com.tapdata.tm.task.res;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.Settings.dto.SettingsDto;
import com.tapdata.tm.Settings.entity.Settings;
import com.tapdata.tm.Settings.service.SettingsServiceImpl;
import com.tapdata.tm.Settings.service.util.SettingServiceUtil;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.DefaultMongoConfig;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import com.tapdata.tm.monitor.param.MeasurementQueryParam;
import com.tapdata.tm.monitor.service.MeasurementServiceV2Impl;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.IDataPermissionHelper;
import com.tapdata.tm.task.controller.TaskController;
import com.tapdata.tm.task.repository.TaskRepository;
import com.tapdata.tm.task.service.TaskCheckInspectService;
import com.tapdata.tm.task.service.TaskNodeService;
import com.tapdata.tm.task.service.TaskRecordService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.task.service.FileSchemaRefreshStore;
import com.tapdata.tm.transform.service.MetadataTransformerService;
import com.tapdata.tm.worker.service.WorkerService;
import io.tapdata.testsupport.util.ItAssertions;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TM-12.1 采集开关热切、测量查询过滤与 Settings 元数据校验真实隔离 MongoDB 集成测试（L1）。
 * <p>
 * 覆盖用例：TM-09-02、TM-09-03、TM-09-10、TM-09-11、TM-09-12、TM-09-13、TM-09-14、TM-09-15。
 * 已知生产缺陷 TAP-14138（D2）、TAP-14139（D3）、TAP-14140（D4）、TAP-14141（D5）
 * 使用 Strict XFAIL（{@link ItAssertions#expectKnownDefectAssertion}）锁定。
 */
@Timeout(60)
@Tag("tm-l1")
@RequiresMongo
class TaskCpuMemorySwitchAndMeasureMongoIT {

    private static final String SETTING_CPU_MEM_COLLECTOR = "cpu_mem_collector";
    private static final String SETTING_RESTRICTION = "task.statistics.restriction";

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

    @FunctionalInterface
    private interface MongoScenario {
        void run(IsolatedEnv env) throws Exception;
    }

    private static final class IsolatedEnv {
        final MongoTemplate mongo;
        final SettingsServiceImpl settingsService;
        final CpuMemoryService cpuMemoryService;
        final TaskRepository taskRepository;
        final TaskServiceImpl taskService;
        final MeasurementServiceV2Impl measurementService;

        IsolatedEnv(MongoTemplate mongo) throws Exception {
            this.mongo = mongo;
            this.settingsService = new SettingsServiceImpl();
            this.settingsService.setMongoTemplate(mongo);

            this.cpuMemoryService = new CpuMemoryService();
            this.cpuMemoryService.setMongoOperations(mongo);
            this.cpuMemoryService.setSettingsService(settingsService);

            this.taskRepository = new TaskRepository(mongo);
            this.taskService = new TaskServiceImpl(taskRepository);
            ReflectionTestUtils.setField(this.taskService, "cpuMemoryService", cpuMemoryService);
            MetadataTransformerService transformerService = mock(MetadataTransformerService.class);
            when(transformerService.findAll(any(Query.class))).thenReturn(Collections.emptyList());
            ReflectionTestUtils.setField(this.taskService, "transformerService", transformerService);
            FileSchemaRefreshStore refreshStore = mock(FileSchemaRefreshStore.class);
            ReflectionTestUtils.setField(this.taskService, "fileSchemaRefreshStore", refreshStore);

            this.measurementService = new MeasurementServiceV2Impl(
                    CompletableFuture.completedFuture(mongo),
                    mock(MetadataInstancesService.class),
                    taskService
            );
            ReflectionTestUtils.setField(this.measurementService, "cpuMemoryService", cpuMemoryService);
        }
    }

    private void withIsolatedMongo(String suffix, MongoScenario scenario) throws Exception {
        String mongoUri = MongoTestGate.requireMongoUri();
        MongoClient client = MongoClients.create(mongoUri);
        String databaseName = MongoTestGate.resolveDatabaseName(mongoUri, "tm12_1_sw_" + suffix);
        MongoTemplate mongoTemplate = createProductionMongoTemplate(client, databaseName);
        Object previousHelper = ReflectionTestUtils.getField(DataPermissionHelper.class, "iDataPermissionHelper");
        IDataPermissionHelper permissionHelper = mock(IDataPermissionHelper.class);
        when(permissionHelper.checkOfQuery(any(), any(), any(), any(), any(), any(), any()))
                .thenAnswer(inv -> ((java.util.function.Supplier<?>) inv.getArgument(5)).get());
        ReflectionTestUtils.setField(DataPermissionHelper.class, "iDataPermissionHelper", permissionHelper);
        Throwable failure = null;
        try {
            IsolatedEnv env = new IsolatedEnv(mongoTemplate);
            scenario.run(env);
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

    private static UserDetail mockUser(String userId, boolean root) {
        UserDetail user = mock(UserDetail.class);
        when(user.getUserId()).thenReturn(userId);
        when(user.isRoot()).thenReturn(root);
        when(user.getUsername()).thenReturn("it-user-" + userId);
        return user;
    }

    private static String seedSetting(MongoTemplate mongo, String key, Object value, Object defaultValue) {
        String id = new ObjectId().toHexString();
        Document doc = new Document("_id", id)
                .append("category", "Job")
                .append("key", key)
                .append("value", value)
                .append("default_value", defaultValue)
                .append("scope", "global");
        mongo.getCollection("Settings").insertOne(doc);
        return id;
    }

    private static ObjectId seedTask(MongoTemplate mongo, String userId, String name, String status) {
        ObjectId id = new ObjectId();
        Document task = new Document("_id", id)
                .append("name", name)
                .append("user_id", userId)
                .append("status", status)
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("is_deleted", false)
                .append("taskRecordId", "rec-" + id.toHexString())
                .append("startTime", new Date());
        mongo.getCollection("Task").insertOne(task);
        return id;
    }

    private static Map<String, Number> usage(double cpu, long memory, long lastUpdateTime) {
        Map<String, Number> m = new LinkedHashMap<>();
        m.put("cpuUsage", cpu);
        m.put("memoryUsage", memory);
        m.put("lastUpdateTime", lastUpdateTime);
        return m;
    }

    private static void seedMeasurement(MongoTemplate mongo, String taskId, String taskRecordId, long minuteTs, double cpu, long mem, double qps) {
        Document sample = new Document("date", new Date(minuteTs))
                .append("vs", new Document("cpuUsage", cpu).append("memoryUsage", mem).append("qps", qps));
        Document doc = new Document("_id", new ObjectId())
                .append("date", new Date(minuteTs))
                .append("grnty", "minute")
                .append("tags", new Document("type", "task").append("taskId", taskId).append("taskRecordId", taskRecordId))
                .append("ss", List.of(sample));
        mongo.getCollection(MeasurementEntity.COLLECTION_NAME).insertOne(doc);
    }

    private static MeasurementQueryParam buildQuery(long minuteTs, String taskId, String taskRecordId, Map<String, MeasurementQueryParam.MeasurementQuerySample> samples) {
        MeasurementQueryParam param = new MeasurementQueryParam();
        param.setStartAt(minuteTs - 60_000L);
        param.setEndAt(minuteTs + 60_000L);
        param.setSamples(samples);
        return param;
    }

    private static MeasurementQueryParam.MeasurementQuerySample sampleOf(String type, String taskId, String taskRecordId, List<String> fields) {
        MeasurementQueryParam.MeasurementQuerySample s = new MeasurementQueryParam.MeasurementQuerySample();
        s.setType(type);
        s.setTags(Map.of("type", "task", "taskId", taskId, "taskRecordId", taskRecordId));
        s.setFields(new ArrayList<>(fields));
        return s;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> extractSeries(Map<String, Object> result, String sampleKey) {
        Map<String, Object> samples = (Map<String, Object>) result.get("samples");
        assertNotNull(samples, "measurement result must contain samples map");
        return (List<Map<String, Object>>) samples.get(sampleKey);
    }

    private static boolean seriesContainsNonNullField(List<Map<String, Object>> series, String field) {
        if (series == null) {
            return false;
        }
        for (Map<String, Object> entry : series) {
            Object val = entry.get(field);
            if (val instanceof List<?> list) {
                if (list.stream().anyMatch(Objects::nonNull)) {
                    return true;
                }
            } else if (val != null) {
                return true;
            }
        }
        return false;
    }

    @Test
    @DisplayName("TM-09-02：cpu_mem_collector=false 隐藏 metricInfo、usageOpen=false 且不从 AgentMeasurementV2 回填")
    void tm0902_switchOffHidesMetricInfoSetsUsageOpenFalseAndNeverBackfills() throws Exception {
        withIsolatedMongo("tm0902", env -> {
            seedSetting(env.mongo, SETTING_CPU_MEM_COLLECTOR, "false", "false");
            String userId = new ObjectId().toHexString();
            UserDetail user = mockUser(userId, true);

            ObjectId taskWithMetric = seedTask(env.mongo, userId, "task-with-metric", TaskDto.STATUS_RUNNING);
            ObjectId taskOnlyHistory = seedTask(env.mongo, userId, "task-only-history", TaskDto.STATUS_RUNNING);

            long nowMinute = (System.currentTimeMillis() / 60_000L) * 60_000L;
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(taskWithMetric.toHexString(), usage(31.5, 2048L, nowMinute)));
            seedMeasurement(env.mongo, taskWithMetric.toHexString(), "rec-" + taskWithMetric.toHexString(), nowMinute, 31.5, 2048L, 88.0);
            seedMeasurement(env.mongo, taskOnlyHistory.toHexString(), "rec-" + taskOnlyHistory.toHexString(), nowMinute, 77.7, 7777L, 55.0);

            // 1. 列表查询隐藏两个任务的 metricInfo 且不从历史表回填
            Page<TaskDto> page = env.taskService.find(new Filter(new Where()), user);
            assertEquals(2L, page.getTotal());
            for (TaskDto dto : page.getItems()) {
                assertNull(dto.getMetricInfo(), "cpu_mem_collector=false 时任务 " + dto.getName() + " 必须隐藏 metricInfo 且不回填");
            }

            // 2. 连续查询（data 键）返回 usageOpen=false 并剥离 cpuUsage/memoryUsage，但保留其他指标 qps
            MeasurementQueryParam param = buildQuery(
                    nowMinute,
                    taskWithMetric.toHexString(),
                    "rec-" + taskWithMetric.toHexString(),
                    Map.of("data", sampleOf(
                            MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_CONTINUOUS,
                            taskWithMetric.toHexString(),
                            "rec-" + taskWithMetric.toHexString(),
                            List.of("cpuUsage", "memoryUsage", "qps")))
            );
            @SuppressWarnings("unchecked")
            Map<String, Object> res = (Map<String, Object>) env.measurementService.getSamples(param);
            assertEquals(Boolean.FALSE, res.get("usageOpen"));
            List<Map<String, Object>> dataSeries = extractSeries(res, "data");
            assertFalse(seriesContainsNonNullField(dataSeries, "cpuUsage"), "关闭开关后 continuous 查询不应返回 cpuUsage");
            assertFalse(seriesContainsNonNullField(dataSeries, "memoryUsage"), "关闭开关后 continuous 查询不应返回 memoryUsage");
            assertTrue(seriesContainsNonNullField(dataSeries, "qps"), "关闭开关后普通业务指标 qps 仍应正常返回");
        });
    }

    @Test
    @DisplayName("TM-09-03：运行中动态热切 cpu_mem_collector（开→关即时隐藏 / 关→开仅展新指标不复旧历史）")
    void tm0903_runtimeHotSwitchBidirectionalWithoutHistoryBackfill() throws Exception {
        withIsolatedMongo("tm0903", env -> {
            String settingId = seedSetting(env.mongo, SETTING_CPU_MEM_COLLECTOR, "true", "false");
            String userId = new ObjectId().toHexString();
            UserDetail user = mockUser(userId, true);

            ObjectId taskReported = seedTask(env.mongo, userId, "hot-switch-reported", TaskDto.STATUS_RUNNING);
            ObjectId taskHistoricalOnly = seedTask(env.mongo, userId, "hot-switch-history-only", TaskDto.STATUS_RUNNING);
            long minuteTs = (System.currentTimeMillis() / 60_000L) * 60_000L;

            seedMeasurement(env.mongo, taskHistoricalOnly.toHexString(), "rec-" + taskHistoricalOnly.toHexString(), minuteTs, 88.8, 8888L, 10.0);
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(taskReported.toHexString(), usage(20.0, 1024L, minuteTs)));

            // 1. 初始开启：taskReported 展示指标，taskHistoricalOnly 无上报则不回填
            Map<String, TaskDto> openMap = indexById(env.taskService.find(new Filter(new Where()), user).getItems());
            assertNotNull(openMap.get(taskReported.toHexString()).getMetricInfo());
            assertNull(openMap.get(taskHistoricalOnly.toHexString()).getMetricInfo());

            // 2. 运行中热切：true -> false
            SettingsDto offDto = new SettingsDto();
            offDto.setId(settingId);
            offDto.setCategory("Job");
            offDto.setKey(SETTING_CPU_MEM_COLLECTOR);
            offDto.setValue("false");
            env.settingsService.save(List.of(offDto));

            Map<String, TaskDto> closedMap = indexById(env.taskService.find(new Filter(new Where()), user).getItems());
            assertNull(closedMap.get(taskReported.toHexString()).getMetricInfo(), "热切关闭后应即时隐藏 metricInfo");

            // 3. 运行中热切：false -> true，仅展示新上报值，绝不回填 taskHistoricalOnly 的旧 AgentMeasurementV2
            SettingsDto onDto = new SettingsDto();
            onDto.setId(settingId);
            onDto.setCategory("Job");
            onDto.setKey(SETTING_CPU_MEM_COLLECTOR);
            onDto.setValue("true");
            env.settingsService.save(List.of(onDto));

            long newTs = minuteTs + 5_000L;
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(taskReported.toHexString(), usage(45.5, 4096L, newTs)));

            Map<String, TaskDto> reopenedMap = indexById(env.taskService.find(new Filter(new Where()), user).getItems());
            assertEquals(45.5, ((Number) reopenedMap.get(taskReported.toHexString()).getMetricInfo().get("cpuUsage")).doubleValue(), 0.001);
            assertEquals(newTs, ((Number) reopenedMap.get(taskReported.toHexString()).getMetricInfo().get("lastUpdateTime")).longValue());
            assertNull(reopenedMap.get(taskHistoricalOnly.toHexString()).getMetricInfo(), "重开后未新上报的任务不得复用旧 AgentMeasurementV2 历史回填");
        });
    }

    @Test
    @DisplayName("TM-09-10：cpu_mem_collector=false 时非 data 键或多键 continuous 查询不得绕过开关泄漏历史 CPU/内存指标（Strict XFAIL TAP-14138）")
    void tm0910_nonDataKeyOrMultiKeyContinuousQueryMustNotBypassSwitch() throws Exception {
        withIsolatedMongo("tm0910", env -> {
            seedSetting(env.mongo, SETTING_CPU_MEM_COLLECTOR, "false", "false");
            String userId = new ObjectId().toHexString();
            ObjectId taskId = seedTask(env.mongo, userId, "bypass-measure-task", TaskDto.STATUS_RUNNING);
            String recordId = "rec-" + taskId.toHexString();
            long minuteTs = (System.currentTimeMillis() / 60_000L) * 60_000L;
            seedMeasurement(env.mongo, taskId.toHexString(), recordId, minuteTs, 64.5, 65536L, 200.0);

            // (a) 非 "data" 键 continuous 查询
            MeasurementQueryParam nonDataParam = buildQuery(
                    minuteTs,
                    taskId.toHexString(),
                    recordId,
                    Map.of("taskSample", sampleOf(
                            MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_CONTINUOUS,
                            taskId.toHexString(),
                            recordId,
                            List.of("cpuUsage", "memoryUsage", "qps")))
            );
            @SuppressWarnings("unchecked")
            Map<String, Object> nonDataRes = (Map<String, Object>) env.measurementService.getSamples(nonDataParam);

            // (b) 多键 {"data": ..., "extra": ...} continuous 查询
            Map<String, MeasurementQueryParam.MeasurementQuerySample> multiSamples = new LinkedHashMap<>();
            multiSamples.put("data", sampleOf(
                    MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_CONTINUOUS,
                    taskId.toHexString(), recordId, List.of("cpuUsage", "memoryUsage", "qps")));
            multiSamples.put("extra", sampleOf(
                    MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_CONTINUOUS,
                    taskId.toHexString(), recordId, List.of("cpuUsage", "memoryUsage", "qps")));
            MeasurementQueryParam multiParam = buildQuery(minuteTs, taskId.toHexString(), recordId, multiSamples);
            @SuppressWarnings("unchecked")
            Map<String, Object> multiRes = (Map<String, Object>) env.measurementService.getSamples(multiParam);

            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14138",
                    "CpuMemoryService#ignoreMeasureInfoIfNeed 硬编码 samples.get(\"data\")，非 data 键与多键 extra 键绕过开关泄漏 cpuUsage/memoryUsage",
                    "expected: <false>",
                    () -> {
                        assertEquals(Boolean.FALSE, nonDataRes.get("usageOpen"), "非 data 键 continuous 查询也应返回 usageOpen=false");
                        assertFalse(seriesContainsNonNullField(extractSeries(nonDataRes, "taskSample"), "cpuUsage"),
                                "非 data 键不得泄漏历史 cpuUsage");
                        assertFalse(seriesContainsNonNullField(extractSeries(multiRes, "extra"), "cpuUsage"),
                                "多键 extra 键不得绕过过滤泄漏历史 cpuUsage");
                    }
            );
        });
    }

    @Test
    @DisplayName("TM-09-11：continuous 仅查 cpuUsage/memoryUsage 字段清空契约与 INSTANT 查询跳过开关过滤保真")
    void tm0911_continuousEmptyFieldsContractAndInstantQueryUntouched() throws Exception {
        withIsolatedMongo("tm0911", env -> {
            seedSetting(env.mongo, SETTING_CPU_MEM_COLLECTOR, "false", "false");
            String userId = new ObjectId().toHexString();
            ObjectId taskId = seedTask(env.mongo, userId, "instant-vs-continuous", TaskDto.STATUS_RUNNING);
            String recordId = "rec-" + taskId.toHexString();
            long minuteTs = (System.currentTimeMillis() / 60_000L) * 60_000L;
            seedMeasurement(env.mongo, taskId.toHexString(), recordId, minuteTs, 27.5, 4096L, 300.0);

            // 1. continuous 仅请求 cpuUsage/memoryUsage -> 开关关闭后 ignoreMeasureInfoIfNeed 写入 usageOpen=false 并清空字段列表
            MeasurementQueryParam.MeasurementQuerySample onlyCpuMem = sampleOf(
                    MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_CONTINUOUS,
                    taskId.toHexString(), recordId, List.of("cpuUsage", "memoryUsage"));
            MeasurementQueryParam contParam = buildQuery(minuteTs - 10 * 60_000L, taskId.toHexString(), recordId, Map.of("data", onlyCpuMem));
            @SuppressWarnings("unchecked")
            Map<String, Object> contRes = (Map<String, Object>) env.measurementService.getSamples(contParam);
            assertEquals(Boolean.FALSE, contRes.get("usageOpen"));
            assertTrue(onlyCpuMem.getFields().isEmpty(), "continuous 仅请求 cpuUsage/memoryUsage 时关闭开关后字段列表应被清空");
            assertFalse(seriesContainsNonNullField(extractSeries(contRes, "data"), "cpuUsage"));
            assertFalse(seriesContainsNonNullField(extractSeries(contRes, "data"), "memoryUsage"));

            // 2. INSTANT 查询不触发开关过滤（保留既有契约：不写入 usageOpen、不剔除字段且从真实 MongoDB 返回原值）
            MeasurementQueryParam.MeasurementQuerySample instantSample = sampleOf(
                    MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_INSTANT,
                    taskId.toHexString(), recordId, List.of("cpuUsage", "memoryUsage", "qps"));
            MeasurementQueryParam instantParam = buildQuery(minuteTs, taskId.toHexString(), recordId, Map.of("data", instantSample));
            @SuppressWarnings("unchecked")
            Map<String, Object> instantRes = (Map<String, Object>) env.measurementService.getSamples(instantParam);
            assertFalse(instantRes.containsKey("usageOpen"), "INSTANT 查询不应写入 usageOpen");
            assertEquals(List.of("cpuUsage", "memoryUsage", "qps"), instantSample.getFields(), "INSTANT 查询不得剔除请求字段");
            List<Map<String, Object>> instantSeries = extractSeries(instantRes, "data");
            assertTrue(seriesContainsNonNullField(instantSeries, "cpuUsage"), "INSTANT 查询在开关关闭时应保真返回 cpuUsage");
            assertTrue(seriesContainsNonNullField(instantSeries, "qps"), "INSTANT 查询应正常返回 qps");
        });
    }

    @Test
    @DisplayName("TM-09-12：cpu_mem_collector=false 时单任务详情 TaskController#findById 与 findEditDataById 应隐藏 metricInfo（Strict XFAIL TAP-14139）")
    void tm0912_singleTaskFindByIdAndEditShouldHideMetricInfoWhenSwitchOff() throws Exception {
        withIsolatedMongo("tm0912", env -> {
            seedSetting(env.mongo, SETTING_CPU_MEM_COLLECTOR, "false", "false");
            String userId = new ObjectId().toHexString();
            UserDetail user = mockUser(userId, true);
            ObjectId taskId = seedTask(env.mongo, userId, "single-detail-task", TaskDto.STATUS_RUNNING);
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(taskId.toHexString(), usage(38.5, 4096L, System.currentTimeMillis())));

            TaskController controller = new TaskController() {
                @Override
                public UserDetail getLoginUser() {
                    return user;
                }
            };
            controller.setTaskService(env.taskService);
            ReflectionTestUtils.setField(controller, "cpuMemoryService", env.cpuMemoryService);
            ReflectionTestUtils.setField(controller, "taskCheckInspectService", mock(TaskCheckInspectService.class));
            ReflectionTestUtils.setField(controller, "taskNodeService", mock(TaskNodeService.class));
            ReflectionTestUtils.setField(controller, "taskRecordService", mock(TaskRecordService.class));
            WorkerService workerService = mock(WorkerService.class);
            when(workerService.setHostName(any(TaskDto.class))).thenAnswer(inv -> inv.getArgument(0));
            ReflectionTestUtils.setField(controller, "workerService", workerService);

            ResponseMessage<TaskDto> byIdResp = controller.findById(null, taskId.toHexString(), null, null);
            ResponseMessage<TaskDto> editResp = controller.findEditDataById(taskId.toHexString(), null);
            assertNotNull(byIdResp.getData());
            assertNotNull(editResp.getData());

            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14139",
                    "TaskController#findById 与 findEditDataById 未调用 ignoreMetricInfoIfNeed，关闭开关后仍暴露持久化历史 metricInfo",
                    "expected: <null>",
                    () -> {
                        assertNull(byIdResp.getData().getMetricInfo(), "findById 在开关关闭时应隐藏 metricInfo");
                        assertNull(editResp.getData().getMetricInfo(), "findEditDataById 在开关关闭时应隐藏 metricInfo");
                    }
            );
        });
    }

    @Test
    @DisplayName("TM-09-13：SettingsServiceImpl 更新 task.statistics.restriction 应校验 1~500 整数范围并拒绝非法值（Strict XFAIL TAP-14140）")
    void tm0913_settingsUpdateShouldValidateRestrictionRangeAndIntegerFormat() throws Exception {
        withIsolatedMongo("tm0913", env -> {
            applyInit4249Json(env.mongo);
            Settings initial = env.settingsService.getByKey(SETTING_RESTRICTION);
            assertNotNull(initial);

            // 尝试通过 save 写入越界值 0 / 501 / 非数字 "abc"，以及 updateByWhere 写入 -1
            SettingsDto invalidZero = new SettingsDto();
            invalidZero.setId(initial.getId());
            invalidZero.setCategory(initial.getCategory());
            invalidZero.setKey(SETTING_RESTRICTION);
            invalidZero.setValue("0");
            env.settingsService.save(List.of(invalidZero));
            Object persistedZero = env.settingsService.getByKey(SETTING_RESTRICTION).getValue();

            SettingsDto invalidOverflow = new SettingsDto();
            invalidOverflow.setId(initial.getId());
            invalidOverflow.setCategory(initial.getCategory());
            invalidOverflow.setKey(SETTING_RESTRICTION);
            invalidOverflow.setValue("501");
            env.settingsService.save(List.of(invalidOverflow));
            Object persistedOverflow = env.settingsService.getByKey(SETTING_RESTRICTION).getValue();

            SettingsDto invalidText = new SettingsDto();
            invalidText.setId(initial.getId());
            invalidText.setCategory(initial.getCategory());
            invalidText.setKey(SETTING_RESTRICTION);
            invalidText.setValue("abc");
            env.settingsService.save(List.of(invalidText));
            Object persistedText = env.settingsService.getByKey(SETTING_RESTRICTION).getValue();

            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14140",
                    "SettingsServiceImpl#save/updateByWhere/enterpriseUpdate 缺失对 task.statistics.restriction 的 1~500 范围与整数格式服务端校验",
                    "expected: not equal but was: <0>",
                    () -> {
                        assertNotEquals("0", persistedZero, "0 低于 min=1，服务端必须拒绝落库");
                        assertNotEquals("501", persistedOverflow, "501 高于 max=500，服务端必须拒绝落库");
                        assertNotEquals("abc", persistedText, "非整数串 abc 服务端必须拒绝落库");
                    }
            );
        });
    }

    @Test
    @DisplayName("TM-09-14：hasOpenCpuMemory 保留 settings==null->false 契约，但忽略 default_value=true 语义分叉（Strict XFAIL TAP-14141）")
    void tm0914_hasOpenCpuMemoryNullContractAndDefaultValueDivergence() throws Exception {
        withIsolatedMongo("tm0914", env -> {
            // 1. 保留既有单测契约：Settings 记录不存在时返回 false（硬断言）
            assertFalse(env.cpuMemoryService.hasOpenCpuMemory(), "Settings 记录不存在时必须保留 false 契约");

            // 2. 插入存在记录但 value 为空串、default_value="true" 的配置
            seedSetting(env.mongo, SETTING_CPU_MEM_COLLECTOR, "", "true");
            boolean openWithEmptyValue = env.cpuMemoryService.hasOpenCpuMemory();

            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14141",
                    "CpuMemoryService#hasOpenCpuMemory 仅读取 Settings::getValue 忽略 default_value，与 Engine CpuMemoryScheduler#hasOpenSwitch 语义分叉",
                    "expected: <true>",
                    () -> assertTrue(openWithEmptyValue, "Settings 记录存在且 value 为空、default_value=true 时应与 Engine 一致回退 default_value")
            );
        });
    }

    @Test
    @DisplayName("TM-09-15：Settings 初始化脚本 4.24-9.json 幂等执行与 SettingServiceUtil 查询持久化保真")
    void tm0915_init4249JsonIdempotencyAndSettingServiceUtilQueryFidelity() throws Exception {
        withIsolatedMongo("tm0915", env -> {
            seedSetting(env.mongo, SETTING_CPU_MEM_COLLECTOR, "true", "false");
            seedSetting(env.mongo, "smtp.server.password", "super-secret-pwd", "");

            // 首次执行 4.24-9.json
            applyInit4249Json(env.mongo);
            Settings first = env.settingsService.getByKey(SETTING_RESTRICTION);
            assertNotNull(first);
            assertEquals("", first.getValue(), "首次 $setOnInsert 应初始化空 value");
            assertEquals("200", first.getDefault_value());
            assertEquals(SETTING_CPU_MEM_COLLECTOR, first.getParent_key());
            assertEquals("true", first.getParent_value());
            assertEquals(1, first.getMin());
            assertEquals(500, first.getMax());

            // 人工修改 value 为 150 后再次执行 4.24-9.json，验证幂等性不覆盖已有 value
            SettingsDto custom = new SettingsDto();
            custom.setId(first.getId());
            custom.setCategory(first.getCategory());
            custom.setKey(SETTING_RESTRICTION);
            custom.setValue("150");
            env.settingsService.save(List.of(custom));

            applyInit4249Json(env.mongo);
            long count = env.mongo.getCollection("Settings").countDocuments(new Document("key", SETTING_RESTRICTION));
            assertEquals(1L, count, "重复执行 4.24-9.json 不应产生重复 Settings 文档");
            Settings afterSecondInit = env.settingsService.getByKey(SETTING_RESTRICTION);
            assertEquals("150", afterSecondInit.getValue(), "重复执行 4.24-9.json 不得覆盖已配置的 value");

            // 通过 SettingsServiceImpl#findALl -> SettingServiceUtil.copyProperties 验证 DTO 映射与密码脱敏隔离
            List<SettingsDto> dtos = env.settingsService.findALl("0", Query.query(Criteria.where("key")
                    .in(SETTING_RESTRICTION, SETTING_CPU_MEM_COLLECTOR, "smtp.server.password")));
            assertEquals(3, dtos.size());
            Map<String, SettingsDto> byKey = new HashMap<>();
            dtos.forEach(d -> byKey.put(d.getKey(), d));

            SettingsDto restrictionDto = byKey.get(SETTING_RESTRICTION);
            assertNotNull(restrictionDto);
            assertEquals("150", restrictionDto.getValue());
            assertEquals("200", restrictionDto.getDefault_value());
            assertEquals(SETTING_CPU_MEM_COLLECTOR, restrictionDto.getParent_key());
            assertEquals("true", restrictionDto.getParent_value());
            assertEquals(1, restrictionDto.getMin());
            assertEquals(500, restrictionDto.getMax());

            assertEquals("true", byKey.get(SETTING_CPU_MEM_COLLECTOR).getValue());
            assertEquals("*****", byKey.get("smtp.server.password").getValue(), "非 decode=1 时仅脱敏 smtp.server.password");
            assertEquals(3, SettingServiceUtil.copyProperties("1", List.of(afterSecondInit,
                    env.settingsService.getByKey(SETTING_CPU_MEM_COLLECTOR),
                    env.settingsService.getByKey("smtp.server.password"))).size());
        });
    }

    private static Map<String, TaskDto> indexById(List<TaskDto> items) {
        Map<String, TaskDto> map = new HashMap<>();
        for (TaskDto item : items) {
            map.put(item.getId().toHexString(), item);
        }
        return map;
    }

    private static void applyInit4249Json(MongoTemplate mongo) throws Exception {
        try (var in = Objects.requireNonNull(
                TaskCpuMemorySwitchAndMeasureMongoIT.class.getClassLoader().getResourceAsStream("init/idaas/4.24-9.json"),
                "init/idaas/4.24-9.json must exist on classpath")) {
            String raw = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            Document wrapper = Document.parse("{\"cmds\":" + raw + "}");
            for (Document cmd : wrapper.getList("cmds", Document.class)) {
                mongo.getDb().runCommand(cmd);
            }
        }
    }
}
