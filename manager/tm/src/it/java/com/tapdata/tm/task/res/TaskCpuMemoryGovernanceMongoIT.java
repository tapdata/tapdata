package com.tapdata.tm.task.res;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.Settings.dto.SettingsDto;
import com.tapdata.tm.Settings.entity.Settings;
import com.tapdata.tm.Settings.service.SettingsServiceImpl;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.DefaultMongoConfig;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.group.constant.GroupConstants;
import com.tapdata.tm.group.repostitory.GroupInfoRepository;
import com.tapdata.tm.group.service.GroupInfoService;
import com.tapdata.tm.metadatadefinition.service.MetadataDefinitionService;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import com.tapdata.tm.monitor.param.MeasurementQueryParam;
import com.tapdata.tm.monitor.service.MeasurementServiceV2Impl;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.IDataPermissionHelper;
import com.tapdata.tm.task.bean.LogCollectorVo;
import com.tapdata.tm.task.controller.TaskController;
import com.tapdata.tm.task.repository.TaskRepository;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.task.service.FileSchemaRefreshStore;
import com.tapdata.tm.transform.service.MetadataTransformerService;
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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TM-12.1 任务 CPU/内存指标防慢查直读、生命周期与配额治理真实隔离 MongoDB 集成测试（L1）。
 * <p>
 * 覆盖用例：TM-09-01、TM-09-04、TM-09-05、TM-09-06、TM-09-07、TM-09-08、TM-09-09、TM-09-16。
 * 已知生产缺陷 TAP-14137（D1）使用 Strict XFAIL（{@link ItAssertions#expectKnownDefectAssertion}）锁定。
 */
@Timeout(60)
@Tag("tm-l1")
@RequiresMongo
class TaskCpuMemoryGovernanceMongoIT {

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
        final TaskController taskController;
        final MeasurementServiceV2Impl measurementService;
        final GroupInfoService groupInfoService;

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

            this.taskController = new TaskController();
            this.taskController.setTaskService(taskService);
            ReflectionTestUtils.setField(this.taskController, "cpuMemoryService", cpuMemoryService);

            this.measurementService = new MeasurementServiceV2Impl(
                    CompletableFuture.completedFuture(mongo),
                    mock(MetadataInstancesService.class),
                    taskService
            );
            ReflectionTestUtils.setField(this.measurementService, "cpuMemoryService", cpuMemoryService);

            this.groupInfoService = new GroupInfoService(new GroupInfoRepository(mongo));
            ReflectionTestUtils.setField(this.groupInfoService, "metadataDefinitionService", mock(MetadataDefinitionService.class));
        }
    }

    private void withIsolatedMongo(String suffix, MongoScenario scenario) throws Exception {
        String mongoUri = MongoTestGate.requireMongoUri();
        MongoClient client = MongoClients.create(mongoUri);
        String databaseName = MongoTestGate.resolveDatabaseName(mongoUri, "tm12_1_gov_" + suffix);
        MongoTemplate mongoTemplate = createProductionMongoTemplate(client, databaseName);
        Object previousHelper = ReflectionTestUtils.getField(DataPermissionHelper.class, "iDataPermissionHelper");
        ReflectionTestUtils.setField(DataPermissionHelper.class, "iDataPermissionHelper", mock(IDataPermissionHelper.class));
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

    private static void seedSetting(MongoTemplate mongo, String key, Object value, Object defaultValue) {
        Document doc = new Document("_id", new ObjectId().toHexString())
                .append("category", "Job")
                .append("key", key)
                .append("value", value)
                .append("default_value", defaultValue)
                .append("scope", "global");
        mongo.getCollection("Settings").insertOne(doc);
    }

    private static ObjectId seedTask(MongoTemplate mongo, String userId, String name, String status, String syncType, Document dag) {
        ObjectId id = new ObjectId();
        Document task = new Document("_id", id)
                .append("name", name)
                .append("user_id", userId)
                .append("status", status)
                .append("syncType", syncType)
                .append("is_deleted", false)
                .append("taskRecordId", "rec-" + id.toHexString());
        if (dag != null) {
            task.append("dag", dag);
        }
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

    private static void seedHistoricalMeasurement(MongoTemplate mongo, String taskId, String taskRecordId, long minuteTs, double cpu, long mem, double qps) {
        Document sample = new Document("date", new Date(minuteTs))
                .append("vs", new Document("cpuUsage", cpu).append("memoryUsage", mem).append("qps", qps));
        Document doc = new Document("_id", new ObjectId())
                .append("date", new Date(minuteTs))
                .append("grnty", "minute")
                .append("tags", new Document("type", "task").append("taskId", taskId).append("taskRecordId", taskRecordId))
                .append("ss", List.of(sample));
        mongo.getCollection(MeasurementEntity.COLLECTION_NAME).insertOne(doc);
    }

    @Test
    @DisplayName("TM-09-01：cpu_mem_collector=true 列表直读 Task.metricInfo 且海量 AgentMeasurementV2 下不慢查")
    void tm0901_directReadTaskMetricInfoUnderHeavyAgentMeasurementV2() throws Exception {
        withIsolatedMongo("tm0901", env -> {
            seedSetting(env.mongo, SETTING_CPU_MEM_COLLECTOR, "true", "false");
            String userId = new ObjectId().toHexString();
            UserDetail user = mockUser(userId, true);
            ObjectId taskId = seedTask(env.mongo, userId, "heavy-measure-task", TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_MIGRATE, null);

            // 预置海量（2000 条）历史 AgentMeasurementV2 文档，其值刻意与 Task.metricInfo 不同以验证直读而非聚合回填
            long baseMinute = (System.currentTimeMillis() / 60_000L) * 60_000L - 3000L * 60_000L;
            List<Document> bulkHistory = new ArrayList<>(2000);
            for (int i = 0; i < 2000; i++) {
                long ts = baseMinute + i * 60_000L;
                bulkHistory.add(new Document("_id", new ObjectId())
                        .append("date", new Date(ts))
                        .append("grnty", "minute")
                        .append("tags", new Document("type", "task").append("taskId", taskId.toHexString()))
                        .append("ss", List.of(new Document("date", new Date(ts))
                                .append("vs", new Document("cpuUsage", 99.9).append("memoryUsage", 999_999L)))));
            }
            env.mongo.getCollection(MeasurementEntity.COLLECTION_NAME).insertMany(bulkHistory);
            assertEquals(2000L, env.mongo.getCollection(MeasurementEntity.COLLECTION_NAME).countDocuments());

            long reportTs = System.currentTimeMillis();
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(taskId.toHexString(), usage(23.5, 4096L, reportTs)));

            Filter filter = new Filter(whereEq("_id", taskId.toHexString()));
            long startNs = System.nanoTime();
            Page<TaskDto> page = env.taskService.find(filter, user);
            long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;

            assertEquals(1L, page.getTotal());
            TaskDto dto = page.getItems().get(0);
            assertNotNull(dto.getMetricInfo(), "cpu_mem_collector=true 时列表必须直读返回 Task.metricInfo");
            assertEquals(23.5, ((Number) dto.getMetricInfo().get("cpuUsage")).doubleValue(), 0.001);
            assertEquals(4096L, ((Number) dto.getMetricInfo().get("memoryUsage")).longValue());
            assertEquals(reportTs, ((Number) dto.getMetricInfo().get("lastUpdateTime")).longValue());
            assertTrue(elapsedMs < 3_000L, "列表直读 Task.metricInfo 不应扫描海量 AgentMeasurementV2，实测耗时 " + elapsedMs + "ms");
        });
    }

    @Test
    @DisplayName("TM-09-04：任务停止冻结最后 metricInfo、重启开新周期、全量切 CDC 持续刷新与多任务及测量查询隔离")
    void tm0904_stopFreezeRestartNewCycleAndMultiTaskIsolation() throws Exception {
        withIsolatedMongo("tm0904", env -> {
            seedSetting(env.mongo, SETTING_CPU_MEM_COLLECTOR, "true", "false");
            String userId = new ObjectId().toHexString();
            UserDetail user = mockUser(userId, true);

            ObjectId taskA = seedTask(env.mongo, userId, "task-lifecycle-A", TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_MIGRATE, null);
            ObjectId taskB = seedTask(env.mongo, userId, "task-lifecycle-B", TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_MIGRATE, null);

            long t1 = 1_760_000_000_000L;
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(
                    taskA.toHexString(), usage(12.5, 1024L, t1),
                    taskB.toHexString(), usage(35.0, 2048L, t1)
            ));

            // 1. 多任务严格按 taskId 隔离
            Page<TaskDto> initialPage = env.taskService.find(new Filter(new Where()), user);
            Map<String, TaskDto> byId = new HashMap<>();
            initialPage.getItems().forEach(t -> byId.put(t.getId().toHexString(), t));
            assertEquals(12.5, ((Number) byId.get(taskA.toHexString()).getMetricInfo().get("cpuUsage")).doubleValue(), 0.001);
            assertEquals(35.0, ((Number) byId.get(taskB.toHexString()).getMetricInfo().get("cpuUsage")).doubleValue(), 0.001);

            // 2. 停止 taskA（冻结 lastUpdateTime），taskB 从全量切入 CDC 持续刷新
            env.mongo.getCollection("Task").updateOne(
                    new Document("_id", taskA),
                    new Document("$set", new Document("status", TaskDto.STATUS_STOP))
            );
            long t2 = t1 + 10_000L;
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(taskB.toHexString(), usage(48.2, 3072L, t2)));

            Page<TaskDto> afterStopPage = env.taskService.find(new Filter(new Where()), user);
            Map<String, TaskDto> afterStop = new HashMap<>();
            afterStopPage.getItems().forEach(t -> afterStop.put(t.getId().toHexString(), t));
            assertEquals(t1, ((Number) afterStop.get(taskA.toHexString()).getMetricInfo().get("lastUpdateTime")).longValue(),
                    "停止后 taskA 的 lastUpdateTime 必须冻结不被重算或污染");
            assertEquals(12.5, ((Number) afterStop.get(taskA.toHexString()).getMetricInfo().get("cpuUsage")).doubleValue(), 0.001);
            assertEquals(t2, ((Number) afterStop.get(taskB.toHexString()).getMetricInfo().get("lastUpdateTime")).longValue(),
                    "taskB 全量进 CDC 后 metricInfo 应持续刷新");
            assertEquals(48.2, ((Number) afterStop.get(taskB.toHexString()).getMetricInfo().get("cpuUsage")).doubleValue(), 0.001);

            // 3. 重启 taskA 进入新运行周期并上报新指标，同时执行 measurement/query/v2 验证互不干扰
            long t3 = t2 + 15_000L;
            String newRecordId = "rec-restart-" + t3;
            env.mongo.getCollection("Task").updateOne(
                    new Document("_id", taskA),
                    new Document("$set", new Document("status", TaskDto.STATUS_RUNNING).append("taskRecordId", newRecordId))
            );
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(taskA.toHexString(), usage(18.8, 1536L, t3)));

            long minuteTs = (t3 / 60_000L) * 60_000L;
            seedHistoricalMeasurement(env.mongo, taskA.toHexString(), newRecordId, minuteTs, 18.8, 1536L, 120.0);

            MeasurementQueryParam queryParam = new MeasurementQueryParam();
            queryParam.setStartAt(minuteTs - 60_000L);
            queryParam.setEndAt(minuteTs + 60_000L);
            MeasurementQueryParam.MeasurementQuerySample sample = new MeasurementQueryParam.MeasurementQuerySample();
            sample.setType(MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_CONTINUOUS);
            sample.setTags(Map.of("type", "task", "taskId", taskA.toHexString(), "taskRecordId", newRecordId));
            sample.setFields(new ArrayList<>(List.of("cpuUsage", "memoryUsage", "qps")));
            queryParam.setSamples(Map.of("data", sample));

            @SuppressWarnings("unchecked")
            Map<String, Object> measureRes = (Map<String, Object>) env.measurementService.getSamples(queryParam);
            assertEquals(Boolean.TRUE, measureRes.get("usageOpen"));

            Page<TaskDto> afterRestart = env.taskService.find(new Filter(whereEq("_id", taskA.toHexString())), user);
            TaskDto restartedA = afterRestart.getItems().get(0);
            assertEquals(t3, ((Number) restartedA.getMetricInfo().get("lastUpdateTime")).longValue(), "重启新周期应推进 lastUpdateTime");
            assertEquals(18.8, ((Number) restartedA.getMetricInfo().get("cpuUsage")).doubleValue(), 0.001);
        });
    }

    @Test
    @DisplayName("TM-09-05：含加工节点、大宽表与共享挖掘任务返回同结构 metricInfo，停机后不再作为 running 行刷新")
    void tm0905_processorWideTableAndShareMiningReturnUniformMetricInfo() throws Exception {
        withIsolatedMongo("tm0905", env -> {
            seedSetting(env.mongo, SETTING_CPU_MEM_COLLECTOR, "true", "false");
            String userId = new ObjectId().toHexString();
            UserDetail user = mockUser(userId, true);

            // 1. 含加工节点的数据开发任务（sync）
            Document processorDag = new Document("nodes", List.of(
                    new Document("id", "src-1").append("type", "table").append("name", "src").append("tableName", "orders"),
                    new Document("id", "js-1").append("type", "migrate_js_processor").append("name", "js-proc").append("script", "function process(r){return r;}"),
                    new Document("id", "tgt-1").append("type", "table").append("name", "tgt").append("tableName", "orders_out")
            )).append("edges", List.of(
                    new Document("source", "src-1").append("target", "js-1"),
                    new Document("source", "js-1").append("target", "tgt-1")
            ));
            ObjectId procTaskId = seedTask(env.mongo, userId, "js-processor-task", TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_SYNC, processorDag);

            // 2. 多表大宽表任务（migrate）
            List<Document> wideNodes = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                wideNodes.add(new Document("id", "tbl-" + i).append("type", "table").append("name", "wide_" + i).append("tableName", "wide_" + i));
            }
            Document wideDag = new Document("nodes", wideNodes).append("edges", List.of());
            ObjectId wideTaskId = seedTask(env.mongo, userId, "wide-table-task", TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_MIGRATE, wideDag);

            // 3. 共享挖掘任务（logCollector）
            ObjectId logCollectorTaskId = seedTask(env.mongo, userId, "share-cdc-mining-task", TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_LOG_COLLECTOR, null);

            long ts = System.currentTimeMillis();
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(
                    procTaskId.toHexString(), usage(14.2, 2048L, ts),
                    wideTaskId.toHexString(), usage(56.7, 8192L, ts),
                    logCollectorTaskId.toHexString(), usage(9.4, 1024L, ts)
            ));

            // TaskFilter 默认列表排除 logCollector，先校验加工节点与大宽表任务
            Page<TaskDto> page = env.taskService.find(new Filter(whereEq("status", TaskDto.STATUS_RUNNING)), user);
            assertEquals(2L, page.getTotal());
            for (TaskDto dto : page.getItems()) {
                assertNotNull(dto.getMetricInfo(), "任务 " + dto.getName() + " 应返回 metricInfo");
                assertTrue(dto.getMetricInfo().containsKey("cpuUsage"));
                assertTrue(dto.getMetricInfo().containsKey("memoryUsage"));
                assertTrue(dto.getMetricInfo().containsKey("lastUpdateTime"));
            }

            // 显式按 syncType=logCollector 查询共享挖掘任务，验证同结构 metricInfo 与 LogCollectorVo 承载一致性
            Where logCollectorWhere = whereEq("status", TaskDto.STATUS_RUNNING);
            logCollectorWhere.put("syncType", TaskDto.SYNC_TYPE_LOG_COLLECTOR);
            Page<TaskDto> logCollectorPage = env.taskService.find(new Filter(logCollectorWhere), user);
            assertEquals(1L, logCollectorPage.getTotal());
            TaskDto logCollectorTask = logCollectorPage.getItems().get(0);
            assertEquals(logCollectorTaskId, logCollectorTask.getId());
            assertNotNull(logCollectorTask.getMetricInfo());

            LogCollectorVo vo = new LogCollectorVo();
            vo.setId(logCollectorTask.getId().toHexString());
            vo.setName(logCollectorTask.getName());
            vo.setMetricInfo(logCollectorTask.getMetricInfo());
            assertEquals(9.4, ((Number) vo.getMetricInfo().get("cpuUsage")).doubleValue(), 0.001);
            assertEquals(1024L, ((Number) vo.getMetricInfo().get("memoryUsage")).longValue());
            assertEquals(ts, ((Number) vo.getMetricInfo().get("lastUpdateTime")).longValue());

            // 停机后不再出现在 running 列表行中
            env.mongo.getCollection("Task").updateOne(
                    new Document("_id", logCollectorTaskId),
                    new Document("$set", new Document("status", TaskDto.STATUS_STOP))
            );
            Page<TaskDto> runningLogCollectorsAfterStop = env.taskService.find(new Filter(logCollectorWhere), user);
            assertEquals(0L, runningLogCollectorsAfterStop.getTotal());
        });
    }

    @Test
    @DisplayName("TM-09-06：TASK_STATISTICS_RESTRICTION 父子依赖（默认 200，范围 1~500）、持久化、动态调限与名额释放")
    void tm0906_taskStatisticsRestrictionDependencyPersistenceAndSlotRelease() throws Exception {
        withIsolatedMongo("tm0906", env -> {
            seedSetting(env.mongo, SETTING_CPU_MEM_COLLECTOR, "true", "false");
            // 执行真实 4.24-9.json 初始化脚本
            applyInit4249Json(env.mongo);

            Settings restriction = env.settingsService.getByKey(SETTING_RESTRICTION);
            assertNotNull(restriction, "4.24-9.json 初始化后必须存在 task.statistics.restriction");
            assertEquals(SETTING_CPU_MEM_COLLECTOR, restriction.getParent_key());
            assertEquals("true", restriction.getParent_value());
            assertEquals("200", restriction.getDefault_value());
            assertEquals(1, restriction.getMin());
            assertEquals(500, restriction.getMax());

            // 动态调限为 2 并持久化
            SettingsDto updateDto = new SettingsDto();
            updateDto.setId(restriction.getId());
            updateDto.setCategory(restriction.getCategory());
            updateDto.setKey(SETTING_RESTRICTION);
            updateDto.setValue("2");
            env.settingsService.save(List.of(updateDto));

            Settings persisted = env.settingsService.getByKey(SETTING_RESTRICTION);
            assertEquals("2", persisted.getValue());
            int quota = Integer.parseInt(String.valueOf(persisted.getValue()));

            // 模拟 3 个运行中任务，在 quota=2 治理下仅前 2 个获得指标上报，第 3 个超限任务不展指标
            String userId = new ObjectId().toHexString();
            UserDetail user = mockUser(userId, true);
            ObjectId t1 = seedTask(env.mongo, userId, "quota-task-1", TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_MIGRATE, null);
            ObjectId t2 = seedTask(env.mongo, userId, "quota-task-2", TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_MIGRATE, null);
            ObjectId t3 = seedTask(env.mongo, userId, "quota-task-3", TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_MIGRATE, null);

            List<ObjectId> runningOrder = List.of(t1, t2, t3);
            Map<String, Map<String, Number>> firstBatch = new LinkedHashMap<>();
            long ts1 = System.currentTimeMillis();
            for (ObjectId tid : runningOrder.subList(0, quota)) {
                firstBatch.put(tid.toHexString(), usage(20.0, 2048L, ts1));
            }
            env.cpuMemoryService.updateTaskCpuMemory(firstBatch);

            Map<String, TaskDto> beforeRelease = indexById(env.taskService.find(new Filter(new Where()), user).getItems());
            assertNotNull(beforeRelease.get(t1.toHexString()).getMetricInfo());
            assertNotNull(beforeRelease.get(t2.toHexString()).getMetricInfo());
            assertNull(beforeRelease.get(t3.toHexString()).getMetricInfo(), "超限任务 t3 在名额释放前不应有 metricInfo");

            // 停止已监控任务 t1 释放槽位，t3 立即接管获得指标上报
            env.mongo.getCollection("Task").updateOne(
                    new Document("_id", t1),
                    new Document("$set", new Document("status", TaskDto.STATUS_STOP))
            );
            Page<TaskDto> activeAfterStop = env.taskService.find(new Filter(whereEq("status", TaskDto.STATUS_RUNNING)), user);
            assertEquals(2L, activeAfterStop.getTotal());

            long ts2 = ts1 + 5_000L;
            Map<String, Map<String, Number>> secondBatch = new LinkedHashMap<>();
            for (TaskDto active : activeAfterStop.getItems()) {
                secondBatch.put(active.getId().toHexString(), usage(25.0, 3072L, ts2));
            }
            env.cpuMemoryService.updateTaskCpuMemory(secondBatch);

            Map<String, TaskDto> afterRelease = indexById(env.taskService.find(new Filter(new Where()), user).getItems());
            assertNotNull(afterRelease.get(t3.toHexString()).getMetricInfo(), "t1 停止释放名额后 t3 应立即接管展示 metricInfo");
            assertEquals(25.0, ((Number) afterRelease.get(t3.toHexString()).getMetricInfo().get("cpuUsage")).doubleValue(), 0.001);
        });
    }

    @Test
    @DisplayName("TM-09-07：POST /api/Task/update-cpu-memory 批量多任务上报与覆盖幂等性")
    void tm0907_batchMultiTaskReportAndOverwriteIdempotency() throws Exception {
        withIsolatedMongo("tm0907", env -> {
            String userId = new ObjectId().toHexString();
            ObjectId t1 = seedTask(env.mongo, userId, "batch-1", TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_MIGRATE, null);
            ObjectId t2 = seedTask(env.mongo, userId, "batch-2", TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_MIGRATE, null);
            ObjectId t3 = seedTask(env.mongo, userId, "batch-3-untouched", TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_MIGRATE, null);

            long ts1 = 1_760_100_000_000L;
            var resp1 = env.taskController.refreshSchemas(Map.of(
                    t1.toHexString(), usage(10.0, 1000L, ts1),
                    t2.toHexString(), usage(20.0, 2000L, ts1)
            ));
            assertEquals("ok", resp1.getCode());

            // 重复上报相同数据（幂等）+ 覆盖更新 t1
            long ts2 = ts1 + 3_000L;
            var resp2 = env.taskController.refreshSchemas(Map.of(
                    t1.toHexString(), usage(33.3, 3333L, ts2),
                    t2.toHexString(), usage(20.0, 2000L, ts1)
            ));
            assertEquals("ok", resp2.getCode());

            assertEquals(3L, env.mongo.getCollection("Task").countDocuments(), "批量覆盖更新不应产生多余文档");
            Document doc1 = env.mongo.getCollection("Task").find(new Document("_id", t1)).first();
            Document doc2 = env.mongo.getCollection("Task").find(new Document("_id", t2)).first();
            Document doc3 = env.mongo.getCollection("Task").find(new Document("_id", t3)).first();

            assertNotNull(doc1);
            assertEquals(33.3, doc1.get("metricInfo", Document.class).getDouble("cpuUsage"), 0.001);
            assertEquals(ts2, doc1.get("metricInfo", Document.class).getLong("lastUpdateTime"));
            assertNotNull(doc2);
            assertEquals(20.0, doc2.get("metricInfo", Document.class).getDouble("cpuUsage"), 0.001);
            assertNotNull(doc3);
            assertNull(doc3.get("metricInfo"), "未上报任务 t3 不应被写入 metricInfo");
        });
    }

    @Test
    @DisplayName("TM-09-08：上报不存在的 24 位 hex taskId 不应在 Task 集合写入孤儿空壳文档（Strict XFAIL TAP-14137）")
    void tm0908_nonExistentTaskIdShouldNotCreateOrphanShellDocument() throws Exception {
        withIsolatedMongo("tm0908", env -> {
            ObjectId ghostTaskId = new ObjectId();
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(
                    ghostTaskId.toHexString(), usage(42.0, 4096L, System.currentTimeMillis())
            ));

            Document orphan = env.mongo.getCollection("Task").find(new Document("_id", ghostTaskId)).first();
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14137",
                    "CpuMemoryService#updateTaskCpuMemory 使用 bulkOps.upsert 而非 updateOne，导致不存在的 taskId 写入仅含 _id 与 metricInfo 的孤儿空壳文档",
                    "expected: <null>",
                    () -> assertNull(orphan, "不存在的 taskId 不应在 Task 集合创建孤儿空壳文档")
            );
        });
    }

    @Test
    @DisplayName("TM-09-09：上报非法非 24 位 hex taskId 不应写入 _id:null 脏文档且全空 usage 批次应安全跳过（Strict XFAIL TAP-14137）")
    void tm0909_invalidTaskIdShouldNotWriteNullIdDirtyDocAndEmptyUsageBatchSafe() throws Exception {
        withIsolatedMongo("tm0909", env -> {
            // 1. 全空 usage 批次：当前会执行空 bulkOps.execute() 抛异常并被 catch 静默吞没，不应污染 Task 集合
            ObjectId validId = new ObjectId();
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(validId.toHexString(), Collections.emptyMap()));
            assertEquals(0L, env.mongo.getCollection("Task").countDocuments());

            // 2. 非法非 24 位 hex taskId：MongoUtils.toObjectId 返回 null，bulkOps.upsert 写入 _id: null 脏文档
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(
                    "not-a-valid-24hex-object-id", usage(55.5, 5120L, System.currentTimeMillis())
            ));

            Document nullIdDirtyDoc = env.mongo.getCollection("Task").find(new Document("_id", null)).first();
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14137",
                    "CpuMemoryService#updateTaskCpuMemory 未对 MongoUtils.toObjectId 判空且使用 upsert，导致非法 taskId 写入 _id: null 脏文档",
                    "expected: <null>",
                    () -> assertNull(nullIdDirtyDoc, "非法 taskId 不应在 Task 集合写入 _id: null 脏文档")
            );
        });
    }

    @Test
    @DisplayName("TM-09-16：GroupInfoService 导出剥离 metricInfo 与多租户任务列表隔离")
    void tm0916_groupExportStripsMetricInfoAndMultiTenantListIsolation() throws Exception {
        withIsolatedMongo("tm0916", env -> {
            seedSetting(env.mongo, SETTING_CPU_MEM_COLLECTOR, "true", "false");
            String tenantA = new ObjectId().toHexString();
            String tenantB = new ObjectId().toHexString();
            UserDetail userA = mockUser(tenantA, false);
            UserDetail userB = mockUser(tenantB, false);

            ObjectId taskA = seedTask(env.mongo, tenantA, "tenant-A-task", TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_MIGRATE, null);
            ObjectId taskB = seedTask(env.mongo, tenantB, "tenant-B-task", TaskDto.STATUS_RUNNING, TaskDto.SYNC_TYPE_MIGRATE, null);
            long ts = System.currentTimeMillis();
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(
                    taskA.toHexString(), usage(11.1, 1111L, ts),
                    taskB.toHexString(), usage(22.2, 2222L, ts)
            ));

            // 1. 多租户列表隔离：非 root 用户只能看到各自租户的任务与 metricInfo
            Page<TaskDto> pageA = env.taskService.find(new Filter(new Where()), userA);
            Page<TaskDto> pageB = env.taskService.find(new Filter(new Where()), userB);
            assertEquals(1L, pageA.getTotal());
            assertEquals(taskA, pageA.getItems().get(0).getId());
            assertEquals(11.1, ((Number) pageA.getItems().get(0).getMetricInfo().get("cpuUsage")).doubleValue(), 0.001);

            assertEquals(1L, pageB.getTotal());
            assertEquals(taskB, pageB.getItems().get(0).getId());
            assertEquals(22.2, ((Number) pageB.getItems().get(0).getMetricInfo().get("cpuUsage")).doubleValue(), 0.001);

            // 2. GroupInfoService 导出剥离 metricInfo 运行时字段
            Document rawTaskA = env.mongo.getCollection("Task").find(new Document("_id", taskA)).first();
            assertNotNull(rawTaskA);
            assertNotNull(rawTaskA.get("metricInfo"), "导出前数据库 Task 文档包含 metricInfo");
            Object stripped = ReflectionTestUtils.invokeMethod(
                    env.groupInfoService,
                    "parseAndStripExportJson",
                    GroupConstants.COLLECTION_TASK,
                    rawTaskA.toJson()
            );
            assertNotNull(stripped);
            @SuppressWarnings("unchecked")
            Map<String, Object> exportedDoc = (Map<String, Object>) stripped;
            assertFalse(exportedDoc.containsKey("metricInfo"), "GroupInfoService 导出 Task 必须剥离运行时 metricInfo 字段");
            assertEquals("tenant-A-task", exportedDoc.get("name"));
        });
    }

    private static Where whereEq(String key, Object value) {
        Where where = new Where();
        where.put(key, value);
        return where;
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
                TaskCpuMemoryGovernanceMongoIT.class.getClassLoader().getResourceAsStream("init/idaas/4.24-9.json"),
                "init/idaas/4.24-9.json must exist on classpath")) {
            String raw = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            Document wrapper = Document.parse("{\"cmds\":" + raw + "}");
            for (Document cmd : wrapper.getList("cmds", Document.class)) {
                mongo.getDb().runCommand(cmd);
            }
        }
    }
}
