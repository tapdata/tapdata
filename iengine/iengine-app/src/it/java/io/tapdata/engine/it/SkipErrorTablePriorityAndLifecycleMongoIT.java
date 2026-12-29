package io.tapdata.engine.it;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.Job;
import com.tapdata.constant.ConfigurationCenter;
import com.tapdata.entity.SyncStage;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.mongo.HttpClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.vo.TableRenameTableInfo;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.skiperrortable.SkipErrorTableStatusEnum;
import io.tapdata.PDKExCode_10;
import io.tapdata.error.TaskTargetProcessorExCode_15;
import io.tapdata.exception.TapCodeException;
import io.tapdata.exception.TapPdkWriteTypeEx;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskClient;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.observable.logging.ObsLoggerFactory;
import io.tapdata.task.skiperrortable.ISkipErrorTable;
import io.tapdata.task.skiperrortable.SkipErrorTable;
import io.tapdata.task.skiperrortable.SkipErrorTableStorage;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Constructor;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * ENG-08.4 行级跳错优先互斥、TableRename 下按 {@code ancestorsName} 精准归因跳表、
 * 与 {@link HazelcastTaskClient} 关闭释放 {@link ISkipErrorTable#INSTANCES} 生命周期（MongoDB 真库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#171} 2 条 MongoDB 用例：
 * {@code ENG-08.4-13}、{@code ENG-08.4-14}。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-08.4 SkipErrorTable 行级互斥、TableRename 归因与 INSTANCES 生命周期释放（MongoDB）")
class SkipErrorTablePriorityAndLifecycleMongoIT {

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
    @DisplayName("ENG-08.4-13 行级跳错（SkipData）优先互斥与 TableRename 下按 ancestorsName 精准归因跳表")
    void eng08_4_13_skipDataPriorityAndTableRenameAncestorsAttribution() throws Exception {
        // (a) 当 SkipData 启用（pdkMethodInvoker.isEnableSkipErrorEvent()==true）时，writeRecord 优先走单行跳错绝不触发整表跳过
        EngineFeatureHarness.MongoToFakePdkPair pairA = harness.mongoToFakePdkWithGate("skip_prio");
        String collA = pairA.table();
        pairA.sourceMongo().collection(collA).insertMany(List.of(
                new Document("_id", 1).append("name", "good_1"),
                new Document("_id", 2).append("name", "BAD_ROW_ONLY"),
                new Document("_id", 3).append("name", "good_3")));
        pairA.target().injectWriteErrorForRow("name", "BAD_ROW_ONLY",
                new TapPdkWriteTypeEx("mongodb", "name", "INT", "BAD_ROW_ONLY", new RuntimeException("bad row")));

        String taskIdA = harness.newObjectIdHex();
        TaskDto taskA = TaskDtoBuilder.buildMigrateTask(
                taskIdA, "it-eng084-13a-skipdata-prio",
                pairA.sourceSpec().id, pairA.targetSpec().id, List.of(collA));
        TaskDtoBuilder.configureSkipErrorEvent(
                taskA, TaskDto.SkipErrorEvent.ErrorMode.SkipData, TaskDto.SkipErrorEvent.LimitMode.SkipByLimit, 5L, null);

        // 同时向 INSTANCES 挂入真实 SkipErrorTable 探针，验证即使存在 SkipErrorTable，writeRecord 仍因 isEnableSkipErrorEvent==true 优先行级跳错而不整表跳过
        ISkipErrorTable probeSkipTableA = registerRealSkipErrorTable(taskA);
        try {
            harness.prepareAndStartCdc(
                    pairA.sourceSpec(), pairA.targetSpec(), taskA,
                    List.of(TaskFixture.TableModelSpec.table(collA, mongoIntPkFields())));
            try {
                pairA.target().awaitTargetRowCount(collA, 2L, Duration.ofSeconds(45));
                assertEquals(0, probeSkipTableA.getSkipCounts(),
                        "启用 SkipData 行级跳错时 writeRecord:1265 必须优先走单行跳错，不得触发整表跳过");
                assertTrue(harness.tm().getSkippedErrorTables(taskIdA).isEmpty(),
                        "启用 SkipData 时不得向 TM 上报跳表记录");
                assertEquals("good_1", pairA.target().targetRow(collA, 1).get("name"));
                assertEquals("good_3", pairA.target().targetRow(collA, 3).get("name"));
            } finally {
                harness.stopCleanly(taskIdA);
            }
        } finally {
            probeSkipTableA.close();
        }

        // (b) TableRename（src_bad -> tgt_bad + src_ok -> tgt_ok）：统一按 tapTable.getAncestorsName() 索引 skippedSet
        //     并向 TM 上报 sourceTableName='src_bad'、targetTableName='tgt_bad'，正常表落库、全量完抛 15025
        EngineFeatureHarness.MongoToFakePdkPair pairB = harness.mongoToFakePdkWithGate("skip_rename");
        String srcBad = pairB.table() + "_src_bad";
        String tgtBad = pairB.table() + "_tgt_bad";
        String srcOk = pairB.table() + "_src_ok";
        String tgtOk = pairB.table() + "_tgt_ok";
        harness.onClose(() -> {
            pairB.sourceMongo().dropCollection(srcBad);
            pairB.sourceMongo().dropCollection(srcOk);
        });
        pairB.target().withDefaultTable(tgtBad).withDefaultTable(tgtOk);

        pairB.sourceMongo().collection(srcBad).insertMany(List.of(
                new Document("_id", 1).append("name", "RENAME_BAD_1"),
                new Document("_id", 2).append("name", "RENAME_BAD_2")));
        pairB.sourceMongo().collection(srcOk).insertMany(List.of(
                new Document("_id", 10).append("name", "ok_10"),
                new Document("_id", 20).append("name", "ok_20")));
        pairB.target().injectWriteErrorForRow("name", "RENAME_BAD_1",
                new TapCodeException(PDKExCode_10.WRITE_TYPE, "renamed target type mismatch"));

        String taskIdB = harness.newObjectIdHex();
        TaskDto taskB = TaskDtoBuilder.migratePipeline(
                        taskIdB, "it-eng084-13b-rename-skip",
                        pairB.sourceSpec().id, pairB.targetSpec().id, List.of(srcBad, srcOk))
                .addTableRename("rename-node", "", "", "", List.of(
                        new TableRenameTableInfo(srcBad, srcBad, tgtBad),
                        new TableRenameTableInfo(srcOk, srcOk, tgtOk)))
                .build();
        TaskDtoBuilder.configureSkipErrorEvent(
                taskB, TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot,
                TaskDto.SkipErrorEvent.LimitMode.Disable, 0L, 0);

        TaskFixture.prepareCustom(harness.runtime(), taskB,
                List.of(pairB.sourceSpec(), pairB.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(srcBad, mongoIntPkFields()),
                        TaskFixture.TableModelSpec.table(srcOk, mongoIntPkFields()))));

        try {
            harness.runtime().submitTask(taskB);
            harness.trackTask(taskIdB);
            harness.awaitTaskError(taskIdB, 60);

            Map<String, Map<String, Object>> reported = harness.tm().getSkippedErrorTables(taskIdB);
            assertEquals(1, reported.size(), "TM 必须收到且仅收到 1 张改名表的跳表上报，实际=" + reported);
            Map<String, Object> badReport = reported.get(srcBad);
            assertEquals(srcBad, badReport.get("sourceTable"), "上报 sourceTable 必须为源表 ancestorsName");
            assertEquals(tgtBad, badReport.get("targetTable"), "上报 targetTable 必须为改名后目标表名");

            // 正常表 tgtOk 全量完整落库，任务因 HAS_SKIP_ERROR_TABLE(15025) 停机
            assertEquals(2L, pairB.target().targetRowCount(tgtOk), "改名后的正常表 tgtOk 必须 100% 落库");
            assertEquals(0L, pairB.target().targetRowCount(tgtBad));
            List<Map<String, Object>> errors = harness.awaitErrorEvents(taskIdB, Duration.ofSeconds(10));
            assertTrue(errors.stream().anyMatch(e -> TaskTargetProcessorExCode_15.HAS_SKIP_ERROR_TABLE.equals(String.valueOf(e.get("code")))),
                    "全量收尾必须抛出 HAS_SKIP_ERROR_TABLE(15025)，实际=" + errors);
            assertFalse(ISkipErrorTable.INSTANCES.containsKey(taskIdB),
                    "任务停机结束后 HazelcastTaskClient#close 必须自动清理 ISkipErrorTable.INSTANCES");
        } finally {
            harness.stopIfRunning(taskIdB);
        }
    }

    @Test
    @DisplayName("ENG-08.4-14 HazelcastTaskClient 关闭释放 ISkipErrorTable.INSTANCES 防泄漏与重启状态不串用")
    void eng08_4_14_hazelcastTaskClientCloseReleasesInstancesAndRestartReloadsFreshState() throws Exception {
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        assertTrue(operator instanceof HttpClientMongoOperator, "EngineRuntime 必须使用 HttpClientMongoOperator");

        String taskId = harness.newObjectIdHex();
        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId(taskId));
        taskDto.setName("it-eng084-14-lifecycle");
        taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        taskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        taskDto.setDag(DAG.build(new Dag(Collections.emptyList(), Collections.emptyList())));
        TaskDtoBuilder.configureSkipErrorEvent(
                taskDto, TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot,
                TaskDto.SkipErrorEvent.LimitMode.Disable, 0L, 0);

        // 1. 合法复制任务调用 ISkipErrorTable.create() 返回有效 SkipErrorTable 实例并登记到静态 INSTANCES
        //    （ISkipErrorTable.java:57-60 虽含冗余 Disable==mode 映射，但尾部 .orElse(dto) 使其仍放行合法配置）
        ISkipErrorTable firstInstance = ISkipErrorTable.create(taskDto, operator);
        try {
            assertNotSame(ISkipErrorTable.EMPTY, firstInstance,
                    "合法复制任务 ISkipErrorTable.create 必须返回有效 SkipErrorTable 实例");
            assertSame(firstInstance, ISkipErrorTable.get(taskId));

            // 同 taskId 运行中重复 create() 复用原实例并打 warn
            ISkipErrorTable duplicateInstance = ISkipErrorTable.create(taskDto, operator);
            assertSame(firstInstance, duplicateInstance, "同 taskId 运行中重复 create() 必须复用原实例");

            firstInstance.setSyncStage(SyncStage.INITIAL_SYNC);
            assertTrue(firstInstance.skipTable("t_stale", new TapCodeException(PDKExCode_10.WRITE_TYPE, "err"),
                    () -> com.tapdata.tm.skiperrortable.vo.SkipErrorTableReportVo.create()
                            .sourceTableName("t_stale").targetTableName("t_stale")));
            assertTrue(firstInstance.isSkipped("t_stale"));

            // 2. 构造真实 HazelcastTaskClient（内部调用 ISkipErrorTable.create 复用 firstInstance），调用 close() 彻底从 INSTANCES 移除
            HazelcastTaskClient client = new HazelcastTaskClient(
                    mock(Job.class), taskDto, operator,
                    harness.runtime().getBean(ConfigurationCenter.class),
                    mock(HazelcastInstance.class));
            client.close();

            assertFalse(ISkipErrorTable.INSTANCES.containsKey(taskId),
                    "HazelcastTaskClient#close() 必须调用 skipErrorTable.close() 将 taskId 从静态 ISkipErrorTable.INSTANCES 移除");
            assertSame(ISkipErrorTable.EMPTY, ISkipErrorTable.get(taskId));

            // 3. 模拟 TM 侧把 t_stale 置为 RECOVERING 后重启调用 create()：创建全新实例并从 TM 重新拉取最新状态，不串用旧内存集
            harness.tm().setSkipErrorTableStatus(taskId, "t_stale", SkipErrorTableStatusEnum.RECOVERING.name());
            ISkipErrorTable restartedInstance = ISkipErrorTable.create(taskDto, operator);
            try {
                assertNotSame(ISkipErrorTable.EMPTY, restartedInstance);
                assertNotSame(firstInstance, restartedInstance, "停机关闭后重启 create() 必须创建全新实例");
                restartedInstance.initTables(vo -> { });
                assertFalse(restartedInstance.isSkipped("t_stale"),
                        "重启后新实例按 TM RECOVERING 状态初始化，不得串用旧实例的 skippedSet");
                assertEquals(0, restartedInstance.getSkipCounts());
            } finally {
                restartedInstance.close();
            }
        } finally {
            ISkipErrorTable.INSTANCES.remove(taskId);
        }
    }

    private static ISkipErrorTable registerRealSkipErrorTable(TaskDto taskDto) throws Exception {
        String taskId = taskDto.getId().toHexString();
        HttpClientMongoOperator httpOp = (HttpClientMongoOperator) harness.runtime().getBean(ClientMongoOperator.class);
        ObsLogger obsLogger = ObsLoggerFactory.getInstance().getObsLogger(taskDto);
        SkipErrorTableStorage storage = new SkipErrorTableStorage(httpOp);
        Constructor<SkipErrorTable> ctor = SkipErrorTable.class.getDeclaredConstructor(
                String.class, ObsLogger.class, SkipErrorTableStorage.class);
        ctor.setAccessible(true);
        SkipErrorTable instance = ctor.newInstance(taskId, obsLogger, storage);
        synchronized (ISkipErrorTable.INSTANCES) {
            ISkipErrorTable.INSTANCES.put(taskId, instance);
        }
        return instance;
    }

    private static List<Field> mongoIntPkFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8,\"minValue\":-2147483648,\"maxValue\":2147483647}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 2);
        return Arrays.asList(id, name);
    }
}
