package io.tapdata.engine.it;

import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.Stage7BPartTableSupport.CleanupScope;
import io.tapdata.engine.it.Stage7BPartTableSupport.PartEndpoint;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.flow.engine.V2.util.TapEventUtil;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.ReleaseOnly;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ReleaseOnly
@Tag(ItTags.ENGINE_FAKE_PDK)
@Tag(ItTags.CARRIER_FAKE_PDK)
@Tag("engine-l1-lite")
@DisplayName("Stage 7B [ENG-05.1] 主子分区识别、路由交换与非法类型降级（Fake-PDK 零外库，release-only）")
class PartitionTableRoutingFakePdkIT {

    private static EngineFeatureHarness h;

    @BeforeAll
    static void setUpHarness() throws Exception {
        h = EngineFeatureHarness.openWithoutDbForge();
        Stage7BPartTableSupport.registerStage7BSyntheticPdk(h.tm());
    }

    @AfterAll
    static void tearDownHarness() {
        if (h != null) {
            h.close();
        }
    }

    @Test
    @DisplayName("ENG-05.1-01 Fake-PDK 校验 initPartitionMap 与全/增量 tableId↔partitionMasterTableId 双向交换")
    void shouldInitPartitionMapAndSwapTableAndMasterIdsInBatchAndCdc() throws Exception {
        try (CleanupScope cleanup = new CleanupScope();
             PartEndpoint srcEp = PartEndpoint.create("s7b_051_01_src");
             PartEndpoint tgtEp = PartEndpoint.create("s7b_051_01_tgt")) {
            String master = h.uniqueTable("m01");
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            TapTable masterTable = Stage7BPartTableSupport.tapRangeTable(
                    master, Stage7BPartTableSupport.masterRangePartition(master, List.of(sub1, sub2)), master);
            TapTable sub1Table = Stage7BPartTableSupport.tapRangeTable(
                    sub1, Stage7BPartTableSupport.subRangePartition(sub1), master);
            TapTable sub2Table = Stage7BPartTableSupport.tapRangeTable(
                    sub2, Stage7BPartTableSupport.subRangePartition(sub2), master);
            srcEp.withTable(masterTable).withTable(sub1Table).withTable(sub2Table)
                    .withPartitionChildren(master, List.of(sub1, sub2))
                    .withBatchRows(master, List.of(Stage7BPartTableSupport.row("id", 1, "pkey", 10, "name", "snap_1")));

            TaskFixture.ConnSpec srcSpec = Stage7BPartTableSupport.partConnSpec(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage7BPartTableSupport.partConnSpec(h.newObjectIdHex(), tgtEp.hubKey());
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> h.stopIfRunning(taskId));

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-1-01",
                    srcSpec.id, tgtSpec.id, List.of(master, sub1, sub2));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();

            h.prepareAndStartCdc(srcSpec, tgtSpec, task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1, sub2)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master),
                    Stage7BPartTableSupport.subModelSpec(sub2, fields, master)));

            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                    () -> tgtEp.writeCalls().size() == 1,
                    "全量快照应仅经主表读取 1 行");

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.SOURCE_NODE_ID, Duration.ofSeconds(20));

            @SuppressWarnings("unchecked")
            Map<String, TapTable> subMasterMap = (Map<String, TapTable>) ReflectionTestUtils.getField(srcNode, "partitionTableSubMasterMap");
            assertNotNull(subMasterMap);
            assertEquals(master, subMasterMap.get(sub1).getId());
            assertEquals(master, subMasterMap.get(sub2).getId());
            assertTrue(tgtEp.createMasterCalls().contains(master));
            assertTrue(tgtEp.createNormalCalls().isEmpty());
            assertFalse(tgtEp.createdTables().contains(sub1));
            assertFalse(tgtEp.createdTables().contains(sub2));

            // 校验全量 setPartitionMasterTableId(TapTable, List) + TapEventUtil#swapTableIdAndMasterTableId
            TapInsertRecordEvent batchEv = TapInsertRecordEvent.create()
                    .init()
                    .table(sub1)
                    .after(Stage7BPartTableSupport.row("id", 2, "pkey", 20, "name", "b_sub1"))
                    .referenceTime(System.currentTimeMillis());
            Method batchSwap = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("setPartitionMasterTableId", TapTable.class, List.class);
            batchSwap.setAccessible(true);
            batchSwap.invoke(srcNode, sub1Table, Collections.singletonList(batchEv));
            assertEquals(master, batchEv.getTableId());
            assertEquals(sub1, batchEv.getPartitionMasterTableId());

            TapEventUtil.swapTableIdAndMasterTableId(batchEv);
            assertEquals(sub1, batchEv.getTableId());
            assertEquals(master, batchEv.getPartitionMasterTableId());

            // 真实 CDC 链路：写入带 namespaces 的子分区记录，验证 tableId/partitionMasterTableId/namespaces 末位同步替换
            TapInsertRecordEvent cdcEv = TapInsertRecordEvent.create()
                    .init()
                    .table(sub2)
                    .after(Stage7BPartTableSupport.row("id", 3, "pkey", 200, "name", "cdc_sub2"))
                    .referenceTime(System.currentTimeMillis());
            cdcEv.setNamespaces(new ArrayList<>(Arrays.asList("public", sub2)));
            srcEp.enqueueStreamBatch(List.of(cdcEv));

            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                    () -> tgtEp.writeCalls().size() == 2,
                    "CDC 子分区记录应抵达目标端");
            Map<String, Object> writtenCdc = tgtEp.writeCalls().get(1);
            assertEquals(master, writtenCdc.get("tableId"));
            assertEquals(sub2, writtenCdc.get("partitionMasterTableId"));
            assertEquals(List.of("public", master), writtenCdc.get("namespaces"));
            assertEquals(master, writtenCdc.get("targetTable"));

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.1-02 Fake-PDK 校验 isInvalidType=true 主/子分区建表降级与跳过契约")
    void shouldSkipInvalidSubPartitionAndDowngradeInvalidMasterToNormalTable() throws Exception {
        try (CleanupScope cleanup = new CleanupScope();
             PartEndpoint srcEp = PartEndpoint.create("s7b_051_02_src");
             PartEndpoint tgtEp = PartEndpoint.create("s7b_051_02_tgt")) {
            String master = h.uniqueTable("m02_inv");
            String sub = master + "_sub_inv";
            TapTable invalidMaster = Stage7BPartTableSupport.tapRangeTable(
                    master, Stage7BPartTableSupport.invalidPartition("unsupported-hash-expr"), master);
            TapTable invalidSub = Stage7BPartTableSupport.tapRangeTable(
                    sub, Stage7BPartTableSupport.invalidPartition("unsupported-sub-expr"), master);
            srcEp.withTable(invalidMaster).withTable(invalidSub);

            TaskFixture.ConnSpec srcSpec = Stage7BPartTableSupport.partConnSpec(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage7BPartTableSupport.partConnSpec(h.newObjectIdHex(), tgtEp.hubKey());
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> h.stopIfRunning(taskId));

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-1-02",
                    srcSpec.id, tgtSpec.id, List.of(master, sub));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();

            h.prepareAndStartCdc(srcSpec, tgtSpec, task, List.of(
                    TaskFixture.TableModelSpec.partitionTable(master, fields, invalidMaster.getPartitionInfo(), master),
                    TaskFixture.TableModelSpec.partitionTable(sub, fields, invalidSub.getPartitionInfo(), master)));

            // initTargetDB 已真实走过 invalidMaster 建表路径：不得调 createPartitionTable，必须降级普通 createTableV2
            assertFalse(tgtEp.createMasterCalls().contains(master));
            assertTrue(tgtEp.createNormalCalls().contains(master));

            HazelcastTargetPdkDataNode tgtNode = Stage7BPartTableSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(20));
            Method createTableMethod = HazelcastTargetPdkBaseNode.class.getDeclaredMethod(
                    "createTable", TapTable.class, AtomicBoolean.class, boolean.class);
            createTableMethod.setAccessible(true);

            AtomicBoolean subSucceed = new AtomicBoolean(true);
            boolean subResult = (boolean) createTableMethod.invoke(tgtNode, invalidSub, subSucceed, false);
            assertFalse(subResult);
            assertTrue(tgtEp.createSubCalls().isEmpty());
            assertFalse(tgtEp.createNormalCalls().contains(sub));

            tgtEp.clearCreateNormalCalls();
            AtomicBoolean masterSucceed = new AtomicBoolean(false);
            boolean masterResult = (boolean) createTableMethod.invoke(tgtNode, invalidMaster, masterSucceed, false);
            assertTrue(masterResult);
            assertTrue(tgtEp.createMasterCalls().isEmpty());
            assertTrue(tgtEp.createNormalCalls().contains(master));
            assertTrue(masterSucceed.get());

            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200), () -> {
                List<String> warnLogs = h.tm().getMonitoringLogs(taskId).stream()
                        .map(String::valueOf)
                        .toList();
                return warnLogs.stream().anyMatch(m -> m.contains("not support invalid partition sub table") && m.contains(sub))
                        && warnLogs.stream().anyMatch(m -> m.contains("can not support to create invalid partition master table") && m.contains(master));
            }, "MonitoringLogs 应含非法子分区跳过与非法主分区降级 warn 日志");

            h.stopCleanly(taskId);
        }
    }
}
