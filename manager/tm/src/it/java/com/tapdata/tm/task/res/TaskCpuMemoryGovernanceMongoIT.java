package com.tapdata.tm.task.res;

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
import com.tapdata.tm.group.constant.GroupConstants;
import com.tapdata.tm.group.service.GroupInfoService;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import com.tapdata.tm.monitor.param.MeasurementQueryParam;
import com.tapdata.tm.monitor.service.MeasurementServiceV2Impl;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.IDataPermissionHelper;
import com.tapdata.tm.task.bean.LogCollectorVo;
import com.tapdata.tm.task.constant.SyncType;
import com.tapdata.tm.task.controller.TaskController;
import com.tapdata.tm.task.repository.TaskRepository;
import com.tapdata.tm.task.service.TaskServiceImpl;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.BeanUtils;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.data.mongodb.core.convert.DefaultDbRefResolver;
import org.springframework.data.mongodb.core.convert.MappingMongoConverter;
import org.springframework.data.mongodb.core.convert.MongoCustomConversions;
import org.springframework.data.mongodb.core.mapping.MongoMappingContext;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.Collections;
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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TM-12.1（tapdata/tapdata-baseit#65）L1 真 MongoDB 集成测试：
 * 覆盖防慢查直读 Task.metricInfo、任务停止冻结与重启新周期、多任务类型同结构 metricInfo、
 * TASK_STATISTICS_RESTRICTION 配额治理与槽位释放、批量上报幂等性、GroupInfoService 导出剥离与多租户隔离，
 * 以及缺陷 D1（TAP-14137）Strict XFAIL 锁定。
 */
@Timeout(60)
@Tag("tm-l1")
@RequiresMongo
class TaskCpuMemoryGovernanceMongoIT {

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
        final TaskController taskController;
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
            ReflectionTestUtils.setField(this.taskService, "transformerService", mock(com.tapdata.tm.transform.service.MetadataTransformerService.class));
            ReflectionTestUtils.setField(this.taskService, "fileSchemaRefreshStore", mock(com.tapdata.tm.task.service.FileSchemaRefreshStore.class));

            this.taskController = new TaskController();
            this.taskController.setTaskService(this.taskService);
            this.taskController.setCpuMemoryService(this.cpuMemoryService);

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
        ReflectionTestUtils.setField(DataPermissionHelper.class, "iDataPermissionHelper", mock(IDataPermissionHelper.class));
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

    private static UserDetail createUser(String userId, boolean root) {
        UserDetail user = mock(UserDetail.class);
        when(user.getUserId()).thenReturn(userId);
        when(user.getCustomerId()).thenReturn("cust-" + userId);
        when(user.getUsername()).thenReturn("tester-" + userId);
        when(user.isRoot()).thenReturn(root);
        return user;
    }

    private static void upsertSetting(MongoTemplate mongo, String id, String key, Object value, Object defaultValue,
                                      String parentKey, String parentValue, Integer min, Integer max) {
        Document doc = new Document("_id", id)
                .append("category", "Job")
                .append("key", key)
                .append("value", value)
                .append("default_value", defaultValue)
                .append("scope", "global")
                .append("user_visible", true);
        if (parentKey != null) {
            doc.append("parent_key", parentKey);
        }
        if (parentValue != null) {
            doc.append("parent_value", parentValue);
        }
        if (min != null) {
            doc.append("min", min);
        }
        if (max != null) {
            doc.append("max", max);
        }
        mongo.getCollection("Settings").insertOne(doc);
    }

    private static ObjectId insertTask(MongoTemplate mongo, String name, String userId, String status,
                                       String syncType, boolean deleted, Document dag, Map<String, Object> metricInfo) {
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("name", name)
                .append("user_id", userId)
                .append("customId", "cust-" + userId)
                .append("status", status)
                .append("syncType", syncType)
                .append("is_deleted", deleted);
        if (dag != null) {
            doc.append("dag", dag);
        }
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

    private static void insertMeasurementHistory(MongoTemplate mongo, String taskId, long minuteStartMs,
                                                 double cpu, long mem, double inputQps) {
        Document sample = new Document("date", new Date(minuteStartMs))
                .append("vs", new Document("cpuUsage", cpu)
                        .append("memoryUsage", mem)
                        .append("inputQps", inputQps));
        Document doc = new Document("_id", new ObjectId())
                .append("grnty", "minute")
                .append("date", new Date(minuteStartMs))
                .append("tags", new Document("type", "task").append("taskId", taskId))
                .append("ss", List.of(sample));
        mongo.getCollection(MeasurementEntity.COLLECTION_NAME).insertOne(doc);
    }

    @Test
    @DisplayName("TM-09-01 cpu_mem_collector=true 列表直读 Task.metricInfo 且海量 AgentMeasurementV2 下不慢查")
    void tm0901_listDirectlyReadsTaskMetricInfoWithoutScanningMassiveMeasurements() throws Exception {
        withMongo("tm121_0901_direct_read", env -> {
            upsertSetting(env.mongo, "set-cpu-mem", "cpu_mem_collector", "true", "false", null, null, null, null);
            String userId = new ObjectId().toHexString();
            UserDetail user = createUser(userId, true);

            ObjectId taskId = insertTask(env.mongo, "fast-read-task", userId,
                    TaskDto.STATUS_RUNNING, SyncType.MIGRATE.getValue(), false, null, null);

            // 预置 500 条历史 AgentMeasurementV2 干扰数据（含陈旧值 99.9 / 9999999）
            long baseMinute = (System.currentTimeMillis() / 60_000L) * 60_000L - 600L * 60_000L;
            List<Document> bulkMeasurements = new ArrayList<>(500);
            for (int i = 0; i < 500; i++) {
                long ts = baseMinute + i * 60_000L;
                Document sample = new Document("date", new Date(ts))
                        .append("vs", new Document("cpuUsage", 99.9).append("memoryUsage", 9_999_999L));
                bulkMeasurements.add(new Document("_id", new ObjectId())
                        .append("grnty", "minute")
                        .append("date", new Date(ts))
                        .append("tags", new Document("type", "task").append("taskId", taskId.toHexString()))
                        .append("ss", List.of(sample)));
            }
            env.mongo.getCollection(MeasurementEntity.COLLECTION_NAME).insertMany(bulkMeasurements);

            // 通过 CpuMemoryService 将最新指标直写 Task.metricInfo
            long latestTs = System.currentTimeMillis();
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(taskId.toHexString(), usage(18.5, 536_870_912L, latestTs)));

            Filter filter = new Filter();
            filter.setWhere(Where.where("_id", taskId.toHexString()));
            long startNs = System.nanoTime();
            Page<TaskDto> page = env.taskService.find(filter, user);
            long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;

            assertEquals(1L, page.getTotal());
            TaskDto dto = page.getItems().get(0);
            assertNotNull(dto.getMetricInfo(), "cpu_mem_collector=true 时列表应直接返回 Task.metricInfo");
            assertEquals(18.5, ((Number) dto.getMetricInfo().get("cpuUsage")).doubleValue(), 0.0001);
            assertEquals(536_870_912L, ((Number) dto.getMetricInfo().get("memoryUsage")).longValue());
            assertEquals(latestTs, ((Number) dto.getMetricInfo().get("lastUpdateTime")).longValue());
            assertTrue(elapsedMs < 5_000L, "直读 Task.metricInfo 不应扫描海量指标表产生慢查，实际耗时=" + elapsedMs + "ms");
        });
    }

    @Test
    @DisplayName("TM-09-04 任务停止冻结最后 metricInfo、重启开新周期、全量进 CDC 持续刷新与多任务隔离")
    void tm0904_stopFreezesMetricInfoRestartStartsNewCycleCdcRefreshesAndMultiTaskIsolated() throws Exception {
        withMongo("tm121_0904_lifecycle_iso", env -> {
            upsertSetting(env.mongo, "set-cpu-mem", "cpu_mem_collector", "true", "false", null, null, null, null);
            String userId = new ObjectId().toHexString();
            UserDetail user = createUser(userId, true);

            ObjectId taskA = insertTask(env.mongo, "task-a-snapshot-cdc", userId,
                    TaskDto.STATUS_RUNNING, SyncType.MIGRATE.getValue(), false, null, null);
            ObjectId taskB = insertTask(env.mongo, "task-b-isolated", userId,
                    TaskDto.STATUS_RUNNING, SyncType.SYNC.getValue(), false, null, null);

            // 1) 全量阶段多任务批量上报，按 taskId 严格隔离
            long t1 = 1_760_000_000_000L;
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(
                    taskA.toHexString(), usage(12.5, 100_000L, t1),
                    taskB.toHexString(), usage(40.0, 400_000L, t1)
            ));

            // 2) taskA 由全量切入 CDC 持续刷新，taskB 不受干扰
            long t2 = t1 + 10_000L;
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(
                    taskA.toHexString(), usage(24.5, 220_000L, t2)
            ));
            Page<TaskDto> afterCdc = env.taskService.find(new Filter(), user);
            Map<ObjectId, TaskDto> byIdAfterCdc = new HashMap<>();
            afterCdc.getItems().forEach(it -> byIdAfterCdc.put(it.getId(), it));
            assertEquals(24.5, ((Number) byIdAfterCdc.get(taskA).getMetricInfo().get("cpuUsage")).doubleValue(), 0.0001);
            assertEquals(t2, ((Number) byIdAfterCdc.get(taskA).getMetricInfo().get("lastUpdateTime")).longValue());
            assertEquals(40.0, ((Number) byIdAfterCdc.get(taskB).getMetricInfo().get("cpuUsage")).doubleValue(), 0.0001);
            assertEquals(t1, ((Number) byIdAfterCdc.get(taskB).getMetricInfo().get("lastUpdateTime")).longValue());

            // 3) taskA 停止，仅 taskB 继续上报 -> taskA 最后 metricInfo 与 lastUpdateTime 冻结不变
            env.mongo.getCollection("Task").updateOne(
                    new Document("_id", taskA),
                    new Document("$set", new Document("status", TaskDto.STATUS_STOP))
            );
            long t3 = t2 + 15_000L;
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(
                    taskB.toHexString(), usage(52.0, 512_000L, t3)
            ));

            // 同时执行 measurement/query/v2 连续查询，验证与 Task 列表互不干扰
            long minuteBucket = (t3 / 60_000L) * 60_000L;
            insertMeasurementHistory(env.mongo, taskA.toHexString(), minuteBucket, 91.0, 999_000L, 88.0);
            MeasurementQueryParam queryParam = new MeasurementQueryParam();
            queryParam.setStartAt(minuteBucket - 60_000L);
            queryParam.setEndAt(minuteBucket + 60_000L);
            MeasurementQueryParam.MeasurementQuerySample sample = new MeasurementQueryParam.MeasurementQuerySample();
            sample.setType(MeasurementQueryParam.MeasurementQuerySample.MEASUREMENT_QUERY_SAMPLE_TYPE_CONTINUOUS);
            sample.setTags(Map.of("type", "task", "taskId", taskA.toHexString()));
            sample.setFields(new ArrayList<>(List.of("cpuUsage", "memoryUsage", "inputQps")));
            queryParam.setSamples(Map.of("data", sample));
            @SuppressWarnings("unchecked")
            Map<String, Object> measureRes = (Map<String, Object>) env.measurementService.getSamples(queryParam);
            assertEquals(Boolean.TRUE, measureRes.get("usageOpen"));

            // 回查 taskA：仍冻结在 t2（不会被 measurement 历史值 91.0 污染）
            Filter fA = new Filter();
            fA.setWhere(Where.where("_id", taskA.toHexString()));
            TaskDto stoppedA = env.taskService.find(fA, user).getItems().get(0);
            assertEquals(TaskDto.STATUS_STOP, stoppedA.getStatus());
            assertEquals(24.5, ((Number) stoppedA.getMetricInfo().get("cpuUsage")).doubleValue(), 0.0001);
            assertEquals(t2, ((Number) stoppedA.getMetricInfo().get("lastUpdateTime")).longValue());

            // 4) taskA 重启进入新周期并上报新指标 -> lastUpdateTime 与值刷新为新周期
            long t4 = t3 + 20_000L;
            env.mongo.getCollection("Task").updateOne(
                    new Document("_id", taskA),
                    new Document("$set", new Document("status", TaskDto.STATUS_RUNNING).append("taskRecordId", "rec-new-cycle"))
            );
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(
                    taskA.toHexString(), usage(7.5, 180_000L, t4)
            ));
            Filter fARestart = new Filter();
            fARestart.setWhere(Where.where("_id", taskA.toHexString()));
            TaskDto restartedA = env.taskService.find(fARestart, user).getItems().get(0);
            assertEquals(TaskDto.STATUS_RUNNING, restartedA.getStatus());
            assertEquals(7.5, ((Number) restartedA.getMetricInfo().get("cpuUsage")).doubleValue(), 0.0001);
            assertEquals(180_000L, ((Number) restartedA.getMetricInfo().get("memoryUsage")).longValue());
            assertEquals(t4, ((Number) restartedA.getMetricInfo().get("lastUpdateTime")).longValue());
        });
    }

    @Test
    @DisplayName("TM-09-05 含加工节点、大宽表与共享挖掘任务返回同结构 metricInfo")
    void tm0905_processorWideTableAndLogCollectorTasksReturnUniformMetricInfoStructure() throws Exception {
        withMongo("tm121_0905_task_types", env -> {
            upsertSetting(env.mongo, "set-cpu-mem", "cpu_mem_collector", "true", "false", null, null, null, null);
            String userId = new ObjectId().toHexString();
            UserDetail user = createUser(userId, true);

            Document processorDag = new Document("nodes", List.of(
                    new Document("id", "src").append("type", "table").append("tableName", "orders"),
                    new Document("id", "js").append("type", "migrate_js_processor").append("script", "return record;"),
                    new Document("id", "tgt").append("type", "table").append("tableName", "orders_out")
            )).append("edges", List.of(
                    new Document("source", "src").append("target", "js"),
                    new Document("source", "js").append("target", "tgt")
            ));

            Document wideTableDag = new Document("nodes", List.of(
                    new Document("id", "src-db").append("type", "database").append("tableNames", List.of("t1", "t2", "t3", "t4")),
                    new Document("id", "merge").append("type", "merge_table_processor"),
                    new Document("id", "tgt-db").append("type", "table").append("tableName", "wide_orders")
            )).append("edges", List.of(
                    new Document("source", "src-db").append("target", "merge"),
                    new Document("source", "merge").append("target", "tgt-db")
            ));

            Document logCollectorDag = new Document("nodes", List.of(
                    new Document("id", "lc-src").append("type", "logCollector").append("name", "shared-mining-src")
            )).append("edges", List.of());

            ObjectId procTaskId = insertTask(env.mongo, "js-processor-task", userId,
                    TaskDto.STATUS_RUNNING, SyncType.SYNC.getValue(), false, processorDag, null);
            ObjectId wideTaskId = insertTask(env.mongo, "wide-table-task", userId,
                    TaskDto.STATUS_RUNNING, SyncType.MIGRATE.getValue(), false, wideTableDag, null);
            ObjectId miningTaskId = insertTask(env.mongo, "shared-mining-task", userId,
                    TaskDto.STATUS_RUNNING, SyncType.LOG_COLLECTOR.getValue(), false, logCollectorDag, null);

            long ts = 1_760_100_000_000L;
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(
                    procTaskId.toHexString(), usage(15.2, 256_000_000L, ts),
                    wideTaskId.toHexString(), usage(63.8, 1_024_000_000L, ts),
                    miningTaskId.toHexString(), usage(9.4, 128_000_000L, ts)
            ));

            Page<TaskDto> normalPage = env.taskService.find(new Filter(), user);
            Filter lcFilter = new Filter();
            lcFilter.setWhere(Where.where("syncType", SyncType.LOG_COLLECTOR.getValue()));
            Page<TaskDto> lcPage = env.taskService.find(lcFilter, user);
            assertEquals(2L, normalPage.getTotal(), "默认列表应返回加工任务与大宽表任务");
            assertEquals(1L, lcPage.getTotal(), "logCollector 列表应返回共享挖掘任务");
            Map<ObjectId, TaskDto> byId = new HashMap<>();
            normalPage.getItems().forEach(it -> byId.put(it.getId(), it));
            lcPage.getItems().forEach(it -> byId.put(it.getId(), it));

            for (ObjectId id : List.of(procTaskId, wideTaskId, miningTaskId)) {
                Map<String, Object> mi = byId.get(id).getMetricInfo();
                assertNotNull(mi, "taskId=" + id + " 应返回 metricInfo");
                assertEquals(java.util.Set.of("cpuUsage", "memoryUsage", "lastUpdateTime"), mi.keySet(),
                        "三类任务必须返回同结构 metricInfo 键集合");
            }

            // 共享挖掘 LogCollectorVo 字段映射保真验证
            TaskDto miningDto = byId.get(miningTaskId);
            LogCollectorVo vo = new LogCollectorVo();
            BeanUtils.copyProperties(miningDto, vo, "delayTime");
            assertNotNull(vo.getMetricInfo());
            assertEquals(9.4, ((Number) vo.getMetricInfo().get("cpuUsage")).doubleValue(), 0.0001);
            assertEquals(128_000_000L, ((Number) vo.getMetricInfo().get("memoryUsage")).longValue());
            assertEquals(ts, ((Number) vo.getMetricInfo().get("lastUpdateTime")).longValue());

            // 停机后不再作为 running 行刷新
            env.mongo.getCollection("Task").updateOne(
                    new Document("_id", miningTaskId),
                    new Document("$set", new Document("status", TaskDto.STATUS_STOP))
            );
            long tsNext = ts + 10_000L;
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(
                    procTaskId.toHexString(), usage(19.0, 260_000_000L, tsNext),
                    wideTaskId.toHexString(), usage(66.0, 1_050_000_000L, tsNext)
            ));
            TaskDto stoppedMining = env.taskService.findByTaskId(miningTaskId, "_id", "status", "metricInfo");
            assertEquals(TaskDto.STATUS_STOP, stoppedMining.getStatus());
            assertEquals(ts, ((Number) stoppedMining.getMetricInfo().get("lastUpdateTime")).longValue());
        });
    }

    @Test
    @DisplayName("TM-09-06 TASK_STATISTICS_RESTRICTION 父子依赖（默认 200，范围 1~500）、持久化、动态调限与名额释放")
    void tm0906_taskStatisticsRestrictionDependencyPersistenceDynamicLimitAndSlotRelease() throws Exception {
        withMongo("tm121_0906_restriction", env -> {
            upsertSetting(env.mongo, "set-cpu-mem", "cpu_mem_collector", "true", "false", null, null, null, null);
            upsertSetting(env.mongo, "set-restriction", "task.statistics.restriction", "", "200",
                    "cpu_mem_collector", "true", 1, 500);

            // 1) 验证父子依赖与默认元数据落库
            Settings initial = env.settingsService.getByKey("task.statistics.restriction");
            assertNotNull(initial);
            assertEquals("cpu_mem_collector", initial.getParent_key());
            assertEquals("true", initial.getParent_value());
            assertEquals("200", initial.getDefault_value());
            assertEquals(1, initial.getMin());
            assertEquals(500, initial.getMax());

            // 2) 动态调限持久化为 2
            SettingsDto updateDto = new SettingsDto();
            updateDto.setId("set-restriction");
            updateDto.setCategory("Job");
            updateDto.setKey("task.statistics.restriction");
            updateDto.setValue("2");
            env.settingsService.save(List.of(updateDto));

            Settings updated = env.settingsService.getByKey("task.statistics.restriction");
            assertEquals("2", String.valueOf(updated.getValue()));
            int limit = Integer.parseInt(String.valueOf(updated.getValue()));
            assertEquals(2, limit);

            // 3) 3 个运行中任务，配额=2：仅前 2 个获得槽位，第 3 个超限不展指标
            String userId = new ObjectId().toHexString();
            UserDetail user = createUser(userId, true);
            ObjectId t1 = insertTask(env.mongo, "quota-task-1", userId, TaskDto.STATUS_RUNNING, SyncType.MIGRATE.getValue(), false, null, null);
            ObjectId t2 = insertTask(env.mongo, "quota-task-2", userId, TaskDto.STATUS_RUNNING, SyncType.MIGRATE.getValue(), false, null, null);
            ObjectId t3 = insertTask(env.mongo, "quota-task-3", userId, TaskDto.STATUS_RUNNING, SyncType.MIGRATE.getValue(), false, null, null);

            long ts1 = 1_760_200_000_000L;
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(
                    t1.toHexString(), usage(11.0, 100_000L, ts1),
                    t2.toHexString(), usage(22.0, 200_000L, ts1)
            ));
            Map<ObjectId, TaskDto> beforeRelease = new HashMap<>();
            env.taskService.find(new Filter(), user).getItems().forEach(it -> beforeRelease.put(it.getId(), it));
            assertNotNull(beforeRelease.get(t1).getMetricInfo());
            assertNotNull(beforeRelease.get(t2).getMetricInfo());
            assertNull(beforeRelease.get(t3).getMetricInfo(), "超限任务在未获得配额槽位前不应展示 metricInfo");

            // 4) 停止 t1 释放槽位，t3 立即接管并展示指标
            env.mongo.getCollection("Task").updateOne(
                    new Document("_id", t1),
                    new Document("$set", new Document("status", TaskDto.STATUS_STOP))
            );
            long ts2 = ts1 + 10_000L;
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(
                    t2.toHexString(), usage(25.0, 210_000L, ts2),
                    t3.toHexString(), usage(33.0, 300_000L, ts2)
            ));
            Map<ObjectId, TaskDto> afterRelease = new HashMap<>();
            env.taskService.find(new Filter(), user).getItems().forEach(it -> afterRelease.put(it.getId(), it));
            assertEquals(ts1, ((Number) afterRelease.get(t1).getMetricInfo().get("lastUpdateTime")).longValue(), "已停机任务 t1 保持冻结");
            assertEquals(ts2, ((Number) afterRelease.get(t2).getMetricInfo().get("lastUpdateTime")).longValue());
            assertNotNull(afterRelease.get(t3).getMetricInfo(), "释放槽位后 t3 应立即接管并展示 metricInfo");
            assertEquals(33.0, ((Number) afterRelease.get(t3).getMetricInfo().get("cpuUsage")).doubleValue(), 0.0001);
        });
    }

    @Test
    @DisplayName("TM-09-07 POST /api/Task/update-cpu-memory 批量多任务上报与重复覆盖幂等性")
    void tm0907_batchMultiTaskReportAndOverwriteIdempotency() throws Exception {
        withMongo("tm121_0907_batch_idempotent", env -> {
            String userId = new ObjectId().toHexString();
            ObjectId t1 = insertTask(env.mongo, "batch-1", userId, TaskDto.STATUS_RUNNING, SyncType.MIGRATE.getValue(), false, null, null);
            ObjectId t2 = insertTask(env.mongo, "batch-2", userId, TaskDto.STATUS_RUNNING, SyncType.SYNC.getValue(), false, null, null);
            ObjectId t3 = insertTask(env.mongo, "batch-3", userId, TaskDto.STATUS_RUNNING, SyncType.MIGRATE.getValue(), false, null, null);

            long ts1 = 1_760_300_000_000L;
            Map<String, Map<String, Number>> firstBatch = new LinkedHashMap<>();
            firstBatch.put(t1.toHexString(), usage(10.0, 100L, ts1));
            firstBatch.put(t2.toHexString(), usage(20.0, 200L, ts1));
            firstBatch.put(t3.toHexString(), usage(30.0, 300L, ts1));

            ResponseMessage<Object> resp1 = env.taskController.refreshSchemas(firstBatch);
            assertEquals("ok", resp1.getCode());

            // 相同载荷重复上报：幂等
            ResponseMessage<Object> respDup = env.taskController.refreshSchemas(firstBatch);
            assertEquals("ok", respDup.getCode());

            // 更新 t1/t2、保持 t3 不变：全量覆盖 metricInfo 且不破坏其他业务字段
            long ts2 = ts1 + 5_000L;
            Map<String, Map<String, Number>> secondBatch = new LinkedHashMap<>();
            secondBatch.put(t1.toHexString(), usage(15.5, 150L, ts2));
            secondBatch.put(t2.toHexString(), usage(25.5, 250L, ts2));
            env.taskController.refreshSchemas(secondBatch);

            Document d1 = env.mongo.getCollection("Task").find(new Document("_id", t1)).first();
            Document d2 = env.mongo.getCollection("Task").find(new Document("_id", t2)).first();
            Document d3 = env.mongo.getCollection("Task").find(new Document("_id", t3)).first();
            assertNotNull(d1);
            assertNotNull(d2);
            assertNotNull(d3);
            assertEquals("batch-1", d1.getString("name"));
            assertEquals(15.5, d1.get("metricInfo", Document.class).getDouble("cpuUsage"), 0.0001);
            assertEquals(ts2, d1.get("metricInfo", Document.class).getLong("lastUpdateTime"));
            assertEquals(25.5, d2.get("metricInfo", Document.class).getDouble("cpuUsage"), 0.0001);
            assertEquals(30.0, d3.get("metricInfo", Document.class).getDouble("cpuUsage"), 0.0001);
            assertEquals(3L, env.mongo.getCollection("Task").countDocuments());
        });
    }

    @Test
    @DisplayName("TM-09-08 上报不存在或已删除 taskId 不得写入孤儿空壳文档（Strict XFAIL 锁定 TAP-14137）")
    void tm0908_nonExistentOrDeletedTaskIdMustNotUpsertOrphanShellDocument() throws Exception {
        withMongo("tm121_0908_orphan_d1", env -> {
            String userId = new ObjectId().toHexString();
            ObjectId validId = insertTask(env.mongo, "valid-task", userId, TaskDto.STATUS_RUNNING, SyncType.MIGRATE.getValue(), false, null, null);
            ObjectId ghostId = new ObjectId(); // 不存在于 Task 集合的 24 位 hex ObjectId

            long ts = 1_760_400_000_000L;
            Map<String, Map<String, Number>> payload = new LinkedHashMap<>();
            payload.put(validId.toHexString(), usage(12.0, 2048L, ts));
            payload.put(ghostId.toHexString(), usage(88.0, 4096L, ts));

            // 生产调用放在 XFAIL 包装之外
            env.cpuMemoryService.updateTaskCpuMemory(payload);

            // 合法任务应正常更新
            Document validDoc = env.mongo.getCollection("Task").find(new Document("_id", validId)).first();
            assertNotNull(validDoc);
            assertEquals(12.0, validDoc.get("metricInfo", Document.class).getDouble("cpuUsage"), 0.0001);

            // 缺陷 D1（TAP-14137）：bulkOps.upsert 导致不存在的 ghostId 被插入仅含 _id 和 metricInfo 的孤儿空壳文档
            Document orphanDoc = env.mongo.getCollection("Task").find(new Document("_id", ghostId)).first();
            assertNotNull(orphanDoc, "前置实证：当前生产代码确实错误插入了孤儿文档");
            assertNull(orphanDoc.getString("name"), "孤儿文档缺少 name 等业务字段");

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#65/TAP-14137",
                    "CpuMemoryService#updateTaskCpuMemory 使用 bulkOps.upsert 导致不存在的 taskId 写入孤儿空壳文档",
                    "expected: <null>",
                    () -> assertNull(orphanDoc, "不存在的 taskId 不应被 upsert 写入 Task 集合")
            );
        });
    }

    @Test
    @DisplayName("TM-09-09 上报非法非 24 位 hex taskId 不得写入 _id: null 脏文档且全空 usage 批次应安全跳过（Strict XFAIL 锁定 TAP-14137）")
    void tm0909_invalidTaskIdMustNotUpsertNullIdDirtyDocAndEmptyUsageBatchHandledSafely() throws Exception {
        withMongo("tm121_0909_null_id_d1", env -> {
            String userId = new ObjectId().toHexString();
            ObjectId validId = insertTask(env.mongo, "clean-task", userId, TaskDto.STATUS_RUNNING, SyncType.MIGRATE.getValue(), false, null, null);
            long ts = 1_760_500_000_000L;

            // 1) 上报非法非 24 位 hex taskId
            env.cpuMemoryService.updateTaskCpuMemory(Map.of("not-a-valid-object-id", usage(33.3, 1024L, ts)));

            // 2) 上报非空 usageMap 但所有条目 usage 为空（当前实现触发空 bulkOps.execute 异常并被静默吞没）
            env.cpuMemoryService.updateTaskCpuMemory(Map.of(validId.toHexString(), Collections.emptyMap()));
            Document validAfterEmpty = env.mongo.getCollection("Task").find(new Document("_id", validId)).first();
            assertNotNull(validAfterEmpty);
            assertNull(validAfterEmpty.get("metricInfo"), "全空 usage 批次不得污染已有任务文档");

            // 缺陷 D1（TAP-14137）：MongoUtils.toObjectId("not-a-valid-object-id") 返回 null，upsert 写入 _id: null 脏文档
            Document nullIdDirtyDoc = env.mongo.getCollection("Task").find(new Document("_id", null)).first();
            assertNotNull(nullIdDirtyDoc, "前置实证：当前生产代码确实向 Task 集合写入了 _id: null 脏文档");

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#65/TAP-14137",
                    "CpuMemoryService#updateTaskCpuMemory 未判空 MongoUtils.toObjectId(taskId) 导致写入 _id: null 脏文档",
                    "expected: <null>",
                    () -> assertNull(nullIdDirtyDoc, "非法 taskId 不应向 Task 集合写入 _id: null 脏文档")
            );
        });
    }

    @Test
    @DisplayName("TM-09-16 GroupInfoService 导出剥离 metricInfo 与多租户任务列表隔离")
    void tm0916_groupInfoExportStripsMetricInfoAndMultiTenantListIsolation() throws Exception {
        withMongo("tm121_0916_export_tenant", env -> {
            upsertSetting(env.mongo, "set-cpu-mem", "cpu_mem_collector", "true", "false", null, null, null, null);
            String tenantAId = new ObjectId().toHexString();
            String tenantBId = new ObjectId().toHexString();
            UserDetail userA = createUser(tenantAId, false);
            UserDetail userB = createUser(tenantBId, false);

            long ts = 1_760_600_000_000L;
            ObjectId taskA = insertTask(env.mongo, "tenant-a-task", tenantAId, TaskDto.STATUS_RUNNING, SyncType.MIGRATE.getValue(), false, null, null);
            ObjectId taskB = insertTask(env.mongo, "tenant-b-task", tenantBId, TaskDto.STATUS_RUNNING, SyncType.MIGRATE.getValue(), false, null, null);

            env.cpuMemoryService.updateTaskCpuMemory(Map.of(
                    taskA.toHexString(), usage(14.0, 111_000L, ts),
                    taskB.toHexString(), usage(82.0, 888_000L, ts)
            ));

            // 1) 多租户任务列表严格隔离
            Page<TaskDto> pageA = env.taskService.find(new Filter(), userA);
            Page<TaskDto> pageB = env.taskService.find(new Filter(), userB);
            assertEquals(1L, pageA.getTotal());
            assertEquals(taskA, pageA.getItems().get(0).getId());
            assertEquals(14.0, ((Number) pageA.getItems().get(0).getMetricInfo().get("cpuUsage")).doubleValue(), 0.0001);

            assertEquals(1L, pageB.getTotal());
            assertEquals(taskB, pageB.getItems().get(0).getId());
            assertEquals(82.0, ((Number) pageB.getItems().get(0).getMetricInfo().get("cpuUsage")).doubleValue(), 0.0001);

            // 2) GroupInfoService 导出 JSON 剔除 metricInfo 等运行时易变字段，保留核心业务字段
            Document rawTaskA = env.mongo.getCollection("Task").find(new Document("_id", taskA)).first();
            assertNotNull(rawTaskA);
            assertTrue(rawTaskA.containsKey("metricInfo"));

            GroupInfoService groupInfoService = new GroupInfoService(mock(com.tapdata.tm.group.repostitory.GroupInfoRepository.class));
            Object stripped = ReflectionTestUtils.invokeMethod(
                    groupInfoService,
                    "parseAndStripExportJson",
                    GroupConstants.COLLECTION_TASK,
                    rawTaskA.toJson()
            );
            assertNotNull(stripped);
            assertTrue(stripped instanceof Map<?, ?>);
            Map<?, ?> exportedMap = (Map<?, ?>) stripped;
            assertFalse(exportedMap.containsKey("metricInfo"), "任务导出必须剥离运行时 metricInfo 字段");
            assertEquals("tenant-a-task", exportedMap.get("name"));
            assertEquals(SyncType.MIGRATE.getValue(), exportedMap.get("syncType"));
        });
    }
}
