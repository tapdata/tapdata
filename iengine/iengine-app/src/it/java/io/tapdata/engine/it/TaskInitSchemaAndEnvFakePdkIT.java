package io.tapdata.engine.it;

import com.hazelcast.core.HazelcastInstance;
import com.tapdata.cache.ICacheService;
import com.tapdata.entity.JetDag;
import com.tapdata.entity.task.config.TaskGlobalVariable;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.logCollector.HazelCastImdgNode;
import com.tapdata.tm.commons.dag.logCollector.VirtualTargetNode;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.PreviewTargetNode;
import com.tapdata.tm.commons.dag.process.MigrateDateProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateFieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.RowFilterProcessorNode;
import com.tapdata.tm.commons.dag.process.TableRenameProcessNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.TaskStopAspect;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.exception.NodeException;
import io.tapdata.flow.engine.V2.entity.PdkStateMap;
import io.tapdata.flow.engine.V2.entity.TaskEnvMap;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderService;
import io.tapdata.flow.engine.V2.task.TaskService;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskService;
import io.tapdata.inspect.AutoRecovery;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-01.1 任务初始化阶段：空 Schema 强拦与白名单豁免、{@link TaskEnvMap} 隔离及历史版本任务加载（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#111} 4 条零外库用例：
 * {@code ENG-01.1-03} ~ {@code ENG-01.1-06}。
 */
@Tag(ItTags.ENGINE_FAKE_PDK)
@Tag(ItTags.CARRIER_FAKE_PDK)
@Tag("engine-l1-lite")
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-01.1 空 Schema 强拦与白名单豁免、TaskEnvMap 隔离及历史任务加载（Fake-PDK）")
class TaskInitSchemaAndEnvFakePdkIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithoutDbForge();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-01.1-03 正常任务非白名单节点空 Schema 强拦快速失败与启动异常清理")
    void eng01_1_03_emptySchemaOnNonWhitelistNodeFailsFastAndCleansUp() {
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("empty_schema_reject");
        String table = pair.table();
        String taskIdHex = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                taskIdHex, "it-eng011-03-empty-schema",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        assertTrue(task.isNormalTask(), "迁移任务必须为 normalTask");

        // 源表模型刻意留空列表 -> engineTransformSchema 产出空 tapTableMap
        TaskFixture.prepareCustom(
                harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, Collections.emptyList()));

        AtomicReference<TaskStopAspect> capturedStop = new AtomicReference<>();
        AspectObserver<io.tapdata.entity.aspect.Aspect> observer = aspect -> {
            if (aspect instanceof TaskStopAspect stop
                    && stop.getTask() != null
                    && taskIdHex.equals(stop.getTask().getId().toHexString())) {
                capturedStop.set(stop);
            }
        };
        AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
        aspectManager.registerObserver(TaskStopAspect.class, 1, observer);

        HazelcastTaskService taskService = (HazelcastTaskService) harness.runtime().getBean(TaskService.class);
        try {
            NodeException ex = assertThrows(NodeException.class, () -> taskService.startTask(task));
            assertTrue(ex.getMessage().contains("Node [id " + TaskDtoBuilder.SOURCE_NODE_ID + ", name source-db] schema cannot be empty"),
                    "必须精确抛出空 Schema 强拦 NodeException，实际=" + ex.getMessage());

            // 验证 TaskStopAspect 已触发并携带异常
            assertNotNull(capturedStop.get(), "startTask 启动失败必须触发 TaskStopAspect");
            assertInstanceOf(NodeException.class, capturedStop.get().getError());

            // 验证 AutoRecovery.remove 已执行，不残留该 taskId
            @SuppressWarnings("unchecked")
            Map<String, AutoRecovery> autoRecoveryInstances =
                    (Map<String, AutoRecovery>) ReflectionTestUtils.getField(AutoRecovery.class, "instances");
            assertNotNull(autoRecoveryInstances);
            assertFalse(autoRecoveryInstances.containsKey(taskIdHex),
                    "启动失败后 AutoRecovery.instances 不得残留该 taskId");

            // 验证 Jet 未提交该任务的任何作业
            HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
            String expectedJobName = task.getName() + "-" + taskIdHex;
            boolean hasActiveJob = hz.getJet().getJobs().stream()
                    .anyMatch(j -> expectedJobName.equals(j.getName()) && !j.getStatus().isTerminal());
            assertFalse(hasActiveJob, "空 Schema 强拦后严禁提交活跃 Jet 作业");
        } finally {
            aspectManager.unregisterObserver(TaskStopAspect.class, observer);
        }
    }

    @Test
    @DisplayName("ENG-01.1-04 空 Schema 豁免全量 7 类白名单节点（含 HazelCastImdgNode 与 CacheNode）放行建图")
    void eng01_1_04_emptySchemaWhitelistNodesAllowedToBuildDag() throws Exception {
        HazelcastTaskService taskService = (HazelcastTaskService) harness.runtime().getBean(TaskService.class);
        Method buildDagMethod = HazelcastTaskService.class.getDeclaredMethod(
                "task2HazelcastDAG", TaskDto.class, Boolean.class, boolean.class);
        buildDagMethod.setAccessible(true);

        // 1. 负向对照：非白名单加工节点（RowFilterProcessorNode）在 tapTableMap 为空时被 L452 强拦
        TaskDto nonWhitelistTask = normalTaskWithSingleNodes("it-eng011-04-non-whitelist",
                List.of(rowFilterNode("rf-empty")), Collections.emptyList());
        InvocationTargetException nonWlEx = assertThrows(
                InvocationTargetException.class,
                () -> buildDagMethod.invoke(taskService, nonWhitelistTask, Boolean.FALSE, false));
        NodeException nodeEx = assertInstanceOf(NodeException.class, nonWlEx.getCause());
        assertTrue(nodeEx.getMessage().contains("schema cannot be empty"),
                "非白名单节点空 Schema 必须被强拦，实际=" + nodeEx.getMessage());

        // 2. 正向验证（6/7）：6 类独立白名单节点在 deduce=false（tapTableMap 均为空）时全部豁免 L452 强拦并成功建图
        TableRenameProcessNode tableRename = new TableRenameProcessNode();
        tableRename.setId("wl-table-rename");
        tableRename.setName("wl-table-rename");
        tableRename.setPrefix("pre_");

        MigrateFieldRenameProcessorNode fieldRename = new MigrateFieldRenameProcessorNode();
        fieldRename.setId("wl-field-rename");
        fieldRename.setName("wl-field-rename");

        MigrateDateProcessorNode migrateDate = new MigrateDateProcessorNode();
        migrateDate.setId("wl-migrate-date");
        migrateDate.setName("wl-migrate-date");
        migrateDate.setDataTypes(List.of("DATETIME"));
        migrateDate.setAdd(true);
        migrateDate.setHours(1);

        VirtualTargetNode virtualTarget = new VirtualTargetNode();
        virtualTarget.setId("wl-virtual-target");
        virtualTarget.setName("wl-virtual-target");

        PreviewTargetNode previewTarget = new PreviewTargetNode();
        previewTarget.setId("wl-preview-target");
        previewTarget.setName("wl-preview-target");

        HazelCastImdgNode imdgNode = new HazelCastImdgNode();
        imdgNode.setId("wl-hazelcast-imdg");
        imdgNode.setName("wl-hazelcast-imdg");

        TaskDto whitelistDagTask = normalTaskWithSingleNodes("it-eng011-04-whitelist-6",
                List.of(tableRename, fieldRename, migrateDate, virtualTarget, previewTarget, imdgNode),
                List.of(
                        new Edge(tableRename.getId(), fieldRename.getId()),
                        new Edge(fieldRename.getId(), migrateDate.getId()),
                        new Edge(migrateDate.getId(), virtualTarget.getId())
                ));
        try {
            JetDag built = (JetDag) buildDagMethod.invoke(taskService, whitelistDagTask, Boolean.FALSE, false);
            assertNotNull(built);
            assertNotNull(built.getDag());
            int vertexCount = 0;
            for (com.hazelcast.jet.core.Vertex ignored : built.getDag()) {
                vertexCount++;
            }
            assertEquals(6, vertexCount,
                    "6 类空 Schema 白名单节点（含 HazelCastImdgNode）必须全部放行建图并生成对应 Jet Vertex");
        } finally {
            String wlId = whitelistDagTask.getId().toHexString();
            TaskGlobalVariable.INSTANCE.removeTask(wlId);
            SnapshotOrderService.getInstance().removeController(wlId);
        }

        // 3. 正向验证（7/7）：CacheNode 在真实 mem_cache 任务推演下自身 tapTableMap 为空，仍豁免 L452 强拦并成功建图
        EngineFeatureHarness.FakePdkPair cachePair = harness.fakePdkToFakePdk("wl_cache_node");
        String cacheTable = cachePair.table();
        String cacheName = "wl_cache_" + cacheTable;
        String cacheTaskId = harness.newObjectIdHex();
        TaskDto cacheTask = TaskDtoBuilder.buildMemCacheTask(
                cacheTaskId, "it-eng011-04-whitelist-cache",
                cachePair.sourceSpec().id, cacheTable, cacheName, "id", List.of("id", "name"));
        assertTrue(cacheTask.isNormalTask(), "mem_cache 任务必须走 normalTask 校验分支");
        TaskFixture.prepareCustom(harness.runtime(), cacheTask,
                List.of(cachePair.sourceSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(cacheTable, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));
        Method transformMethod = HazelcastTaskService.class.getDeclaredMethod("engineTransformSchema", TaskDto.class);
        transformMethod.setAccessible(true);
        try {
            @SuppressWarnings("unchecked")
            Map<String, TapTableMap<String, TapTable>> deduced =
                    (Map<String, TapTableMap<String, TapTable>>) transformMethod.invoke(taskService, cacheTask);
            TapTableMap<String, TapTable> cacheNodeSchema = deduced.get(TaskDtoBuilder.TARGET_NODE_ID);
            assertTrue(cacheNodeSchema == null || cacheNodeSchema.keySet().isEmpty(),
                    "前置确认 CacheNode 在真实推演下 tapTableMap 为空，方能实证命中 L453 白名单豁免");

            JetDag cacheDag = (JetDag) buildDagMethod.invoke(taskService, cacheTask, Boolean.TRUE, false);
            assertNotNull(cacheDag);
            assertNotNull(cacheDag.getDag());
            int cacheVertices = 0;
            for (com.hazelcast.jet.core.Vertex ignored : cacheDag.getDag()) {
                cacheVertices++;
            }
            assertEquals(2, cacheVertices, "第 7 类白名单节点 CacheNode 空 Schema 必须放行建图（源表 + CacheNode = 2 Vertex）");
        } finally {
            ICacheService cacheService = (ICacheService) ReflectionTestUtils.getField(taskService, "cacheService");
            if (cacheService != null) {
                cacheService.destroy(cacheName);
            }
            TaskGlobalVariable.INSTANCE.removeTask(cacheTaskId);
            SnapshotOrderService.getInstance().removeController(cacheTaskId);
        }

        // 4. 端到端 Fake-PDK 管线验证：含白名单加工节点正常完成全量同步并收口
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("wl_e2e");
        String table = pair.table();
        pair.source().seedBatchRow(table, Map.of("id", 1, "name", "alice"));
        TaskDto e2eTask = TaskDtoBuilder.migratePipeline(
                        harness.newObjectIdHex(), "it-eng011-04-wl-e2e",
                        pair.sourceSpec().id, pair.targetSpec().id, List.of(table))
                .taskType(ParentTaskDto.TYPE_INITIAL_SYNC)
                .addTableRename("tr-1", "wl_", "", "", null)
                .build();
        TaskFixture.prepareCustom(harness.runtime(), e2eTask,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));
        String e2eTaskId = harness.runtime().submitTask(e2eTask);
        harness.trackTask(e2eTaskId);
        harness.runtime().awaitTaskStatus(e2eTaskId, 90, TaskDto.STATUS_COMPLETE);
        pair.target().awaitTargetRowCount("wl_" + table, 1L, Duration.ofSeconds(30));
        assertEquals("alice", pair.target().targetRow("wl_" + table, 1).get("name"));
    }

    @Test
    @DisplayName("ENG-01.1-05 TaskEnvMap 任务级环境变量写入全局 PdkStateMap 键隔离与空 env 防御")
    void eng01_1_05_taskEnvMapGlobalStateIsolationAndNullEnvGuard() {
        EngineFeatureHarness.FakePdkPair pair1 = harness.fakePdkToFakePdk("env_t1");
        EngineFeatureHarness.FakePdkPair pair2 = harness.fakePdkToFakePdk("env_t2");
        EngineFeatureHarness.FakePdkPair pairNull = harness.fakePdkToFakePdk("env_null");

        pair1.source().seedBatchRow(pair1.table(), Map.of("id", 1, "name", "e1"));
        pair2.source().seedBatchRow(pair2.table(), Map.of("id", 2, "name", "e2"));
        pairNull.source().seedBatchRow(pairNull.table(), Map.of("id", 3, "name", "e3"));

        TaskDto task1 = buildIsolatedFullTask(pair1, "it-eng011-05-env1", "src-env-1", "tgt-env-1");
        task1.setEnv(Map.of("REGION", "cn-sz", "SHARED", "VAL_A", "ONLY_1", "111"));

        TaskDto task2 = buildIsolatedFullTask(pair2, "it-eng011-05-env2", "src-env-2", "tgt-env-2");
        task2.setEnv(Map.of("REGION", "us-west", "SHARED", "VAL_B", "ONLY_2", "222"));

        TaskDto taskNull = buildIsolatedFullTask(pairNull, "it-eng011-05-env-null", "src-env-null", "tgt-env-null");
        taskNull.setEnv(null);

        String id1 = harness.runtime().submitTask(task1);
        String id2 = harness.runtime().submitTask(task2);
        String idNull = harness.runtime().submitTask(taskNull);
        harness.trackTask(id1);
        harness.trackTask(id2);
        harness.trackTask(idNull);

        harness.runtime().awaitTaskStatus(id1, 90, TaskDto.STATUS_COMPLETE);
        harness.runtime().awaitTaskStatus(id2, 90, TaskDto.STATUS_COMPLETE);
        harness.runtime().awaitTaskStatus(idNull, 90, TaskDto.STATUS_COMPLETE);

        assertEquals("TaskEnvMap_" + id1, TaskEnvMap.name(id1));
        PdkStateMap globalStateMap = PdkStateMap.globalStateMap(HazelcastTaskService.getHazelcastInstance());
        Object raw1 = globalStateMap.get(TaskEnvMap.name(id1));
        Object raw2 = globalStateMap.get(TaskEnvMap.name(id2));
        Object rawNull = globalStateMap.get(TaskEnvMap.name(idNull));

        TaskEnvMap envMap1 = assertInstanceOf(TaskEnvMap.class, raw1, "任务 1 环境变量必须以 TaskEnvMap 写入 globalStateMap");
        TaskEnvMap envMap2 = assertInstanceOf(TaskEnvMap.class, raw2, "任务 2 环境变量必须以 TaskEnvMap 写入 globalStateMap");
        TaskEnvMap envMapNull = assertInstanceOf(TaskEnvMap.class, rawNull, "env=null 任务必须写入空 TaskEnvMap 且无 NPE");

        assertEquals("cn-sz", envMap1.get("REGION"));
        assertEquals("VAL_A", envMap1.get("SHARED"));
        assertEquals("111", envMap1.get("ONLY_1"));
        assertFalse(envMap1.containsKey("ONLY_2"), "任务 1 与任务 2 的 TaskEnvMap 必须严格键隔离互不串扰");

        assertEquals("us-west", envMap2.get("REGION"));
        assertEquals("VAL_B", envMap2.get("SHARED"));
        assertEquals("222", envMap2.get("ONLY_2"));
        assertFalse(envMap2.containsKey("ONLY_1"));

        assertTrue(envMapNull.isEmpty(), "env=null 写入的 TaskEnvMap 必须为空");
    }

    @Test
    @DisplayName("ENG-01.1-06 历史版本任务加载（tmCurrentTime>0）路径验证与 /history 返回 null 前置 NPE 缺陷回归")
    void eng01_1_06_historyTaskLoadingAndNullHistoryPreCheckNpeDefect() throws Exception {
        HazelcastTaskService taskService = (HazelcastTaskService) harness.runtime().getBean(TaskService.class);
        Method buildDagMethod = HazelcastTaskService.class.getDeclaredMethod(
                "task2HazelcastDAG", TaskDto.class, Boolean.class, boolean.class);
        buildDagMethod.setAccessible(true);

        // (1) 正向路径：tmCurrentTime > 0 且 isNormalTask() == true -> 先 DELETE Task/history 再 GET Task/history -> 成功建图
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("hist_ok");
        String table = pair.table();
        long tmCurrentTime = 1766000000000L;
        String okTaskId = harness.newObjectIdHex();
        TaskDto okTask = TaskDtoBuilder.buildFullSyncTask(
                okTaskId, "it-eng011-06-history-ok",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        okTask.setTmCurrentTime(tmCurrentTime);
        TaskFixture.prepareCustom(harness.runtime(), okTask,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));

        List<String> callOrder = new CopyOnWriteArrayList<>();
        String historyTaskJson = new com.fasterxml.jackson.databind.ObjectMapper()
                .writeValueAsString(Map.of("code", "ok", "data", harness.runtime().toMap(okTask)));
        try {
            harness.tm().registerCustomEndpoint("DELETE", "Task/history", (m, r, q, body) -> {
                String qStr = String.valueOf(q);
                if (!qStr.contains(okTaskId) || !qStr.contains(String.valueOf(tmCurrentTime))) {
                    throw new IllegalArgumentException("DELETE Task/history 缺少必要 id/time 参数: " + q);
                }
                callOrder.add("DELETE");
                return "{\"code\":\"ok\",\"data\":[]}".getBytes(StandardCharsets.UTF_8);
            });
            harness.tm().registerCustomEndpoint("GET", "Task/history", (m, r, q, body) -> {
                String qStr = String.valueOf(q);
                if (!qStr.contains(okTaskId) || !qStr.contains(String.valueOf(tmCurrentTime))) {
                    throw new IllegalArgumentException("GET Task/history 缺少必要 id/time 参数: " + q);
                }
                callOrder.add("GET");
                return historyTaskJson.getBytes(StandardCharsets.UTF_8);
            });

            JetDag jetDag = (JetDag) buildDagMethod.invoke(taskService, okTask, Boolean.TRUE, false);
            assertNotNull(jetDag);
            assertNotNull(jetDag.getDag());
            assertEquals(List.of("DELETE", "GET"), callOrder,
                    "tmCurrentTime>0 必须严格先调 deleteByMap 再调 findOne 加载 Task/history");
        } finally {
            harness.tm().clearCustomEndpoints();
        }

        // (2) 负向路径：Task/history 返回 null -> 锁定 HazelcastTaskService:407 在 L409 空检查前直接抛 NPE 的真实生产缺陷 (ENG-DEF-74)
        EngineFeatureHarness.FakePdkPair nullPair = harness.fakePdkToFakePdk("hist_null");
        String nullTaskId = harness.newObjectIdHex();
        TaskDto nullHistoryTask = TaskDtoBuilder.buildFullSyncTask(
                nullTaskId, "it-eng011-06-history-null",
                nullPair.sourceSpec().id, nullPair.targetSpec().id, List.of(nullPair.table()));
        nullHistoryTask.setTmCurrentTime(tmCurrentTime);
        TaskFixture.prepareCustom(harness.runtime(), nullHistoryTask,
                List.of(nullPair.sourceSpec(), nullPair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(nullPair.table(), TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));

        try {
            harness.tm().registerCustomEndpoint("DELETE", "Task/history",
                    (m, r, q, body) -> "{\"code\":\"ok\",\"data\":[]}".getBytes(StandardCharsets.UTF_8));
            harness.tm().registerCustomEndpoint("GET", "Task/history",
                    (m, r, q, body) -> "{\"code\":\"ok\",\"data\":null}".getBytes(StandardCharsets.UTF_8));

            InvocationTargetException invEx = assertThrows(
                    InvocationTargetException.class,
                    () -> buildDagMethod.invoke(taskService, nullHistoryTask, Boolean.TRUE, false));
            Throwable actualCause = invEx.getCause();
            assertNotNull(actualCause);

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#111/ENG-DEF-74",
                    "HazelcastTaskService#task2HazelcastDAG:407 在 L409 空检查前直接调用 taskDtoByMongoFind.setDag(...)，当 Task/history 返回 null 时抛 NullPointerException 而非预期的 RuntimeException(\"Get task history failed...\")",
                    "ENG-DEF-74 历史任务返回 null 前置 NPE",
                    () -> {
                        assertFalse(actualCause instanceof NullPointerException,
                                "ENG-DEF-74 历史任务返回 null 前置 NPE: 不应抛 NullPointerException，实际=" + actualCause);
                        assertTrue(actualCause.getMessage() != null && actualCause.getMessage().contains("Get task history failed"),
                                "ENG-DEF-74 历史任务返回 null 前置 NPE: 应抛含 'Get task history failed' 的业务异常，实际=" + actualCause);
                    });

            // 经由真引擎调度器提交同样快败落 error/runError 不挂死
            harness.runtime().submitTask(nullHistoryTask);
            harness.trackTask(nullTaskId);
            harness.awaitTaskError(nullTaskId, 60);
        } finally {
            harness.tm().clearCustomEndpoints();
            harness.stopIfRunning(nullTaskId);
        }
    }

    private TaskDto buildIsolatedFullTask(
            EngineFeatureHarness.FakePdkPair pair, String name, String srcNodeId, String tgtNodeId) {
        TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                harness.newObjectIdHex(), name, pair.sourceSpec().id, pair.targetSpec().id, List.of(pair.table()));
        TaskDtoBuilder.findNode(task, TaskDtoBuilder.SOURCE_NODE_ID).setId(srcNodeId);
        TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID).setId(tgtNodeId);
        task.getDag().getEdges().forEach(e -> {
            if (TaskDtoBuilder.SOURCE_NODE_ID.equals(e.getSource())) e.setSource(srcNodeId);
            if (TaskDtoBuilder.TARGET_NODE_ID.equals(e.getTarget())) e.setTarget(tgtNodeId);
        });
        task.setDag(DAG.build(task.getDag().toDag()));
        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(srcNodeId, List.of(
                        TaskFixture.TableModelSpec.table(pair.table(), TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));
        return task;
    }

    private static TaskDto normalTaskWithSingleNodes(String name, List<Node> nodes, List<Edge> edges) {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setTransformTaskId(new ObjectId().toHexString());
        task.setName(name);
        task.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        task.setType(ParentTaskDto.TYPE_INITIAL_SYNC);
        task.setUserId(EngineRuntime.DEFAULT_USER_ID);
        task.setDag(DAG.build(new Dag(new ArrayList<>(edges), new ArrayList<>(nodes))));
        return task;
    }

    private static RowFilterProcessorNode rowFilterNode(String id) {
        RowFilterProcessorNode node = new RowFilterProcessorNode();
        node.setId(id);
        node.setName(id);
        node.setAction("retain");
        node.setExpression("true");
        return node;
    }
}
