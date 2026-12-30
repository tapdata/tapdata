package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.Stage7BPartTableSupport.CleanupScope;
import io.tapdata.engine.it.Stage7BPartTableSupport.PartEndpoint;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropTableEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.error.TapEventException;
import io.tapdata.error.TaskTargetProcessorExCode_15;
import com.tapdata.entity.task.ExistsDataProcessEnum;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.ReleaseOnly;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ReleaseOnly
@Tag(ItTags.ENGINE_FAKE_PDK)
@Tag(ItTags.CARRIER_FAKE_PDK)
@Tag("engine-l1-lite")
@DisplayName("Stage 7B [ENG-05.3] 删分区回退 15004 与关闭分区同步忽略子分区（Fake-PDK 零外库，release-only）")
class PartitionTableDdlAndProcessFakePdkIT {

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
    @DisplayName("ENG-05.3-06 DropPartitionTableFunction 缺失/关闭分区时回退 DropTableFunction 及异常包装 15004")
    void shouldFallbackToNormalDropAndWrapDropPartitionFailureAs15004() throws Exception {
        try (CleanupScope cleanup = new CleanupScope();
             PartEndpoint srcA = PartEndpoint.create("s7b_053_06a_src");
             PartEndpoint tgtNoPart = PartEndpoint.create("s7b_053_06a_tgt");
             PartEndpoint srcB = PartEndpoint.create("s7b_053_06b_src");
             PartEndpoint tgtDisabled = PartEndpoint.create("s7b_053_06b_tgt");
             PartEndpoint srcC = PartEndpoint.create("s7b_053_06c_src");
             PartEndpoint tgtErr = PartEndpoint.create("s7b_053_06c_tgt")) {
            String master = h.uniqueTable("m06_drop");
            String sub = master + "_p1";
            TapTable masterTable = Stage7BPartTableSupport.tapRangeTable(
                    master, Stage7BPartTableSupport.masterRangePartition(master, List.of(sub)), master);
            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();

            // (a1) 未注册 DropPartitionTableFunction -> 回退 TARGET_DROP_TABLE
            srcA.withTable(masterTable);
            tgtNoPart.withTable(masterTable);
            TaskFixture.ConnSpec srcASpec = Stage7BPartTableSupport.partConnSpec(h.newObjectIdHex(), srcA.hubKey());
            TaskFixture.ConnSpec tgtNoPartSpec = Stage7BPartTableSupport.noPartDdlConnSpec(h.newObjectIdHex(), tgtNoPart.hubKey());
            String taskA = h.newObjectIdHex();
            cleanup.register(() -> h.stopIfRunning(taskA));
            TaskDto dtoA = TaskDtoBuilder.buildMigrateTask(taskA, "eng-05-3-06a1", srcASpec.id, tgtNoPartSpec.id, List.of(master));
            Stage7BPartTableSupport.initTaskMetrics(dtoA, h);
            Stage7BPartTableSupport.setPartitionSync(dtoA, true, true);
            ((DatabaseNode) TaskDtoBuilder.findNode(dtoA, TaskDtoBuilder.TARGET_NODE_ID)).setExistDataProcessMode("dropTable");
            h.prepareAndStartCdc(srcASpec, tgtNoPartSpec, dtoA,
                    List.of(Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub))));
            h.stopCleanly(taskA);

            // (a2) 注册了 DropPartitionTableFunction 但 syncTargetPartitionTableEnable=false -> 回退 TARGET_DROP_TABLE
            srcB.withTable(masterTable);
            tgtDisabled.withTable(masterTable);
            TaskFixture.ConnSpec srcBSpec = Stage7BPartTableSupport.partConnSpec(h.newObjectIdHex(), srcB.hubKey());
            TaskFixture.ConnSpec tgtDisabledSpec = Stage7BPartTableSupport.partConnSpec(h.newObjectIdHex(), tgtDisabled.hubKey());
            String taskB = h.newObjectIdHex();
            cleanup.register(() -> h.stopIfRunning(taskB));
            TaskDto dtoB = TaskDtoBuilder.buildMigrateTask(taskB, "eng-05-3-06a2", srcBSpec.id, tgtDisabledSpec.id, List.of(master));
            Stage7BPartTableSupport.initTaskMetrics(dtoB, h);
            Stage7BPartTableSupport.setPartitionSync(dtoB, true, false);
            ((DatabaseNode) TaskDtoBuilder.findNode(dtoB, TaskDtoBuilder.TARGET_NODE_ID)).setExistDataProcessMode("dropTable");
            h.prepareAndStartCdc(srcBSpec, tgtDisabledSpec, dtoB,
                    List.of(Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub))));
            h.stopCleanly(taskB);

            // (b) DropPartitionTableFunction 抛非 TapCodeException -> 包装为 TaskTargetProcessorExCode_15.DROP_TABLE_FAILED ('15004') 并携带 TapDropTableEvent
            srcC.withTable(masterTable);
            tgtErr.withTable(masterTable);
            TaskFixture.ConnSpec srcCSpec = Stage7BPartTableSupport.partConnSpec(h.newObjectIdHex(), srcC.hubKey());
            TaskFixture.ConnSpec tgtErrSpec = Stage7BPartTableSupport.partConnSpec(h.newObjectIdHex(), tgtErr.hubKey());
            String taskC = h.newObjectIdHex();
            cleanup.register(() -> h.stopIfRunning(taskC));
            TaskDto dtoC = TaskDtoBuilder.buildMigrateTask(taskC, "eng-05-3-06b", srcCSpec.id, tgtErrSpec.id, List.of(master));
            Stage7BPartTableSupport.initTaskMetrics(dtoC, h);
            Stage7BPartTableSupport.setPartitionSync(dtoC, true, true);
            ((DatabaseNode) TaskDtoBuilder.findNode(dtoC, TaskDtoBuilder.TARGET_NODE_ID)).setExistDataProcessMode("keepData");
            h.prepareAndStartCdc(srcCSpec, tgtErrSpec, dtoC,
                    List.of(Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub))));

            HazelcastTargetPdkDataNode tgtNode = Stage7BPartTableSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskC, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(20));
            tgtErr.dropPartitionError(new IllegalStateException("drop-part-boom"));
            Method dropMethod = HazelcastTargetPdkDataNode.class.getDeclaredMethod(
                    "dropTable", ExistsDataProcessEnum.class, TapTable.class, boolean.class);
            dropMethod.setAccessible(true);
            java.lang.reflect.InvocationTargetException ite = assertThrows(
                    java.lang.reflect.InvocationTargetException.class,
                    () -> dropMethod.invoke(tgtNode, ExistsDataProcessEnum.DROP_TABLE, masterTable, false));
            TapEventException ex = assertInstanceOf(TapEventException.class, ite.getCause());

            assertAll(
                    () -> assertTrue(tgtNoPart.dropNormalCalls().contains(master)),
                    () -> assertTrue(tgtNoPart.dropPartitionCalls().isEmpty()),
                    () -> assertTrue(tgtDisabled.dropNormalCalls().contains(master)),
                    () -> assertTrue(tgtDisabled.dropPartitionCalls().isEmpty()),
                    () -> assertEquals(TaskTargetProcessorExCode_15.DROP_TABLE_FAILED, ex.getCode()),
                    () -> assertFalse(ex.getEvents().isEmpty()),
                    () -> assertInstanceOf(TapDropTableEvent.class, ex.getEvents().get(0)),
                    () -> assertEquals(master, ((TapDropTableEvent) ex.getEvents().get(0)).getTableId()),
                    () -> assertNotNull(ex.getCause())
            );
            h.stopCleanly(taskC);
        }
    }

    @Test
    @DisplayName("ENG-05.3-10 关闭目标分区同步忽略子分区建表事件及非法分区元信息降级普通表建表")
    void shouldIgnoreSubCreateWhenTargetDisabledAndDowngradeInvalidMaster() throws Exception {
        try (CleanupScope cleanup = new CleanupScope();
             PartEndpoint srcA = PartEndpoint.create("s7b_053_10a_src");
             PartEndpoint tgtA = PartEndpoint.create("s7b_053_10a_tgt");
             PartEndpoint srcB = PartEndpoint.create("s7b_053_10b_src");
             PartEndpoint tgtB = PartEndpoint.create("s7b_053_10b_tgt")) {
            String master = h.uniqueTable("m10_ign");
            String sub = master + "_p1";
            TapTable masterTable = Stage7BPartTableSupport.tapRangeTable(
                    master, Stage7BPartTableSupport.masterRangePartition(master, List.of(sub)), master);
            TapTable subTable = Stage7BPartTableSupport.tapRangeTable(
                    sub, Stage7BPartTableSupport.subRangePartition(sub), master);
            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();

            // (a) syncTargetPartitionTableEnable=false -> writeDDL 和 createTable 忽略子分区建表
            srcA.withTable(masterTable).withTable(subTable);
            TaskFixture.ConnSpec srcASpec = Stage7BPartTableSupport.partConnSpec(h.newObjectIdHex(), srcA.hubKey());
            TaskFixture.ConnSpec tgtASpec = Stage7BPartTableSupport.partConnSpec(h.newObjectIdHex(), tgtA.hubKey());
            String taskA = h.newObjectIdHex();
            cleanup.register(() -> h.stopIfRunning(taskA));
            TaskDto dtoA = TaskDtoBuilder.buildMigrateTask(taskA, "eng-05-3-10a", srcASpec.id, tgtASpec.id, List.of(master, sub));
            Stage7BPartTableSupport.initTaskMetrics(dtoA, h);
            Stage7BPartTableSupport.setPartitionSync(dtoA, true, false);
            h.prepareAndStartCdc(srcASpec, tgtASpec, dtoA, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub)),
                    Stage7BPartTableSupport.subModelSpec(sub, fields, master)));

            HazelcastTargetPdkDataNode tgtNodeA = Stage7BPartTableSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskA, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(20));
            tgtA.clearCreateNormalCalls();
            tgtA.clearCreateSubCalls();

            TapCreateTableEvent subCreateEv = new TapCreateTableEvent().table(subTable);
            subCreateEv.setTableId(sub);
            subCreateEv.setPartitionMasterTableId(master);
            Method writeDdl = HazelcastTargetPdkDataNode.class.getDeclaredMethod("writeDDL", List.class);
            writeDdl.setAccessible(true);
            writeDdl.invoke(tgtNodeA, List.of(subCreateEv));

            Method createTable = HazelcastTargetPdkBaseNode.class.getDeclaredMethod(
                    "createTable", TapTable.class, AtomicBoolean.class, boolean.class);
            createTable.setAccessible(true);
            boolean createSubDisabledRes = (boolean) createTable.invoke(tgtNodeA, subTable, new AtomicBoolean(true), false);

            assertFalse(createSubDisabledRes);
            assertTrue(tgtA.createSubCalls().isEmpty());
            assertFalse(tgtA.createNormalCalls().contains(sub));
            h.stopCleanly(taskA);

            // (b) syncTargetPartitionTableEnable=true + isInvalidType()=true -> 子分区忽略，主表降级普通建表
            TapTable invalidMaster = Stage7BPartTableSupport.tapRangeTable(
                    master, Stage7BPartTableSupport.invalidPartition("bad-master-type"), master);
            TapTable invalidSub = Stage7BPartTableSupport.tapRangeTable(
                    sub, Stage7BPartTableSupport.invalidPartition("bad-sub-type"), master);
            srcB.withTable(invalidMaster).withTable(invalidSub);
            TaskFixture.ConnSpec srcBSpec = Stage7BPartTableSupport.partConnSpec(h.newObjectIdHex(), srcB.hubKey());
            TaskFixture.ConnSpec tgtBSpec = Stage7BPartTableSupport.partConnSpec(h.newObjectIdHex(), tgtB.hubKey());
            String taskB = h.newObjectIdHex();
            cleanup.register(() -> h.stopIfRunning(taskB));
            TaskDto dtoB = TaskDtoBuilder.buildMigrateTask(taskB, "eng-05-3-10b", srcBSpec.id, tgtBSpec.id, List.of(master));
            Stage7BPartTableSupport.initTaskMetrics(dtoB, h);
            Stage7BPartTableSupport.setPartitionSync(dtoB, true, true);
            h.prepareAndStartCdc(srcBSpec, tgtBSpec, dtoB, List.of(
                    TaskFixture.TableModelSpec.partitionTable(master, fields, invalidMaster.getPartitionInfo(), master)));

            HazelcastTargetPdkDataNode tgtNodeB = Stage7BPartTableSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskB, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(20));
            boolean invSubRes = (boolean) createTable.invoke(tgtNodeB, invalidSub, new AtomicBoolean(true), false);
            assertFalse(invSubRes);
            assertTrue(tgtB.createSubCalls().isEmpty());
            assertTrue(tgtB.createMasterCalls().isEmpty());
            assertTrue(tgtB.createNormalCalls().contains(master));
            h.stopCleanly(taskB);
        }
    }
}
