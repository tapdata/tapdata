package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.dag.process.StandardJsProcessorNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.taskmilestones.SnapshotReadTableBeginAspect;
import io.tapdata.aspect.taskmilestones.SnapshotReadTableEndAspect;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.NodeControlLayer;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderController;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderControllerExCode_21;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderService;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-03.6 一对多扇出深拷贝零互扰、CDC 并发多目标位点前移与 {@link SnapshotOrderController} 主从合并全量顺序控制（PostgreSQL 真库端到端）。
 *
 * <p>覆盖 {@code ENG-03-13}、{@code ENG-03.6-03}、{@code ENG-03.6-04}、{@code ENG-03.6-05} 共 4 条 PostgreSQL 用例。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-03.6 1→N 扇出独立加工零互扰与主从合并三级顺序控制/SUB_TABLE_FIRST 重启回归（PostgreSQL 真库端到端）")
class FanoutAndSnapshotOrderPostgresIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.open();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-03-13 一对多扇出同步（1 源并行流向 3 目标分支各带独立 JS 与字段改名验证深拷贝零互扰）")
    void eng03_13_pgOneToManyFanoutIndependentJsAndFieldRenameZeroCrossContamination() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("fan13_multi");
        String srcTable = pair.table();
        String tgt1 = srcTable + "_b1";
        String tgt2 = srcTable + "_b2";
        String tgt3 = srcTable + "_b3";

        pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, name VARCHAR(64), amount INT)");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" (id, name, amount) VALUES (?, ?, ?)", 1, "alice", 10);

        String srcNodeId = "pg-src-" + srcTable;
        TaskDto task = buildPgOneToThreeFanoutTask(
                harness.newObjectIdHex(), "it-eng036-13-pg-fanout",
                TaskDtoBuilder.SOURCE_NODE_ID, pair.sourceSpec().id, srcTable,
                pair.targetSpec().id, tgt1, tgt2, tgt3);
        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(srcTable, threeColPgFields())),
                srcNodeId);
        try {
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgt1, "id", 1,
                    Map.of("name", "JS_alice", "amount", 100), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgt2, "id", 1,
                    Map.of("display_name", "alice", "amount", 10), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgt3, "id", 1,
                    Map.of("name", "alice", "amount", 10), Duration.ofSeconds(60));

            // 增量写入确认深拷贝零互扰
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" (id, name, amount) VALUES (?, ?, ?)", 2, "bob", 25);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgt1, "id", 2,
                    Map.of("name", "JS_bob", "amount", 250), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgt2, "id", 2,
                    Map.of("display_name", "bob", "amount", 25), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgt3, "id", 2,
                    Map.of("name", "bob", "amount", 25), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopAndCleanupPg(taskId, pair, srcTable, tgt1, tgt2, tgt3);
        }
    }

    @Test
    @DisplayName("ENG-03.6-03 PG 1→3 扇出 CDC 阶段多轮 I/U/D 并发流向多目标与位点推进零污染")
    void eng03_6_03_pgOneToThreeFanoutCdcIudZeroPollutionAndOffsetAdvance() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("fan03_iud");
        String srcTable = pair.table();
        String tgt1 = srcTable + "_b1";
        String tgt2 = srcTable + "_b2";
        String tgt3 = srcTable + "_b3";

        pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, name VARCHAR(64), amount INT)");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" (id, name, amount) VALUES (?, ?, ?)", 1, "seed", 5);

        String srcNodeId = "pg-src-" + srcTable;
        TaskDto task = buildPgOneToThreeFanoutTask(
                harness.newObjectIdHex(), "it-eng036-03-pg-cdc-iud",
                TaskDtoBuilder.SOURCE_NODE_ID, pair.sourceSpec().id, srcTable,
                pair.targetSpec().id, tgt1, tgt2, tgt3);
        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(srcTable, threeColPgFields())),
                srcNodeId);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tgt1, 1L, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tgt2, 1L, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tgt3, 1L, Duration.ofSeconds(60));
            String beforeOffset = EngineFeatureHarness.extractLatestStreamOffset(harness.tm(), taskId);

            // 多轮 I/U/D 并发流向 3 个加工分支
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" (id, name, amount) VALUES (?, ?, ?)", 2, "c2", 20);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" (id, name, amount) VALUES (?, ?, ?)", 3, "c3", 30);
            pair.sourceJdbc().executeUpdate("UPDATE \"" + srcTable + "\" SET name = ?, amount = ? WHERE id = ?", "c2_upd", 22, 2);
            pair.sourceJdbc().executeUpdate("DELETE FROM \"" + srcTable + "\" WHERE id = ?", 3);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" (id, name, amount) VALUES (?, ?, ?)", 4, "sentinel", 40);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgt1, "id", 4,
                    Map.of("name", "JS_sentinel", "amount", 400), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgt2, "id", 4,
                    Map.of("display_name", "sentinel", "amount", 40), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgt3, "id", 4,
                    Map.of("name", "sentinel", "amount", 40), Duration.ofSeconds(60));

            // 逐目标逐行对账：id=2 更新精准且互不污染，id=3 在全部 3 个目标均被删除
            assertEquals("JS_c2_upd", pair.targetJdbc().queryRowByPk(tgt1, "id", 2).get("name"));
            assertEquals("c2_upd", pair.targetJdbc().queryRowByPk(tgt2, "id", 2).get("display_name"));
            assertEquals("c2_upd", pair.targetJdbc().queryRowByPk(tgt3, "id", 2).get("name"));
            assertNull(pair.targetJdbc().queryRowByPk(tgt1, "id", 3));
            assertNull(pair.targetJdbc().queryRowByPk(tgt2, "id", 3));
            assertNull(pair.targetJdbc().queryRowByPk(tgt3, "id", 3));
            assertEquals(3L, pair.targetJdbc().count(tgt1));
            assertEquals(3L, pair.targetJdbc().count(tgt2));
            assertEquals(3L, pair.targetJdbc().count(tgt3));

            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(250), () -> {
                String afterOffset = EngineFeatureHarness.extractLatestStreamOffset(harness.tm(), taskId);
                return afterOffset != null && !Objects.equals(beforeOffset, afterOffset);
            }, "红线 #9：PG 扇出多轮 CDC 消费后 streamOffset 必须持续前移");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopAndCleanupPg(taskId, pair, srcTable, tgt1, tgt2, tgt3);
        }
    }

    @Test
    @DisplayName("ENG-03.6-04 主从合并 MAIN_TABLE_FIRST_MERGE_MODE 三级依赖全量顺序控制（L1 双源→L2→L3）")
    void eng03_6_04_pgThreeLevelMergeMainTableFirstOrderControl() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("fan04_3lvl");
        String prefix = pair.table();
        String mainATable = prefix + "_l1a";
        String mainBTable = prefix + "_l1b";
        String subTable = prefix + "_l2";
        String grandTable = prefix + "_l3";
        String tgtTable = prefix + "_merged";

        pair.sourceJdbc().execute("CREATE TABLE \"" + mainATable + "\" (id INT PRIMARY KEY, main_name VARCHAR(64))");
        pair.sourceJdbc().execute("CREATE TABLE \"" + mainBTable + "\" (id INT PRIMARY KEY, main_name VARCHAR(64))");
        pair.sourceJdbc().execute("CREATE TABLE \"" + subTable + "\" (id INT PRIMARY KEY, sub_val VARCHAR(64))");
        pair.sourceJdbc().execute("CREATE TABLE \"" + grandTable + "\" (id INT PRIMARY KEY, grand_val VARCHAR(64))");
        // 预建目标宽表：共享主表 id 为主键，各层业务列均允许为 NULL（兼顾 MAIN_TABLE_FIRST / SUB_TABLE_FIRST 任意落盘顺序）
        pair.targetJdbc().execute("CREATE TABLE \"" + tgtTable + "\" ("
                + "id INT PRIMARY KEY, main_name VARCHAR(64) NULL, sub_val VARCHAR(64) NULL, grand_val VARCHAR(64) NULL)");

        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + mainATable + "\" (id, main_name) VALUES (?, ?)", 1, "order_a1");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + mainATable + "\" (id, main_name) VALUES (?, ?)", 3, "order_a3");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + mainBTable + "\" (id, main_name) VALUES (?, ?)", 2, "order_b2");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + subTable + "\" (id, sub_val) VALUES (?, ?)", 1, "item_1_l2");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + subTable + "\" (id, sub_val) VALUES (?, ?)", 10, "item_10");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + grandTable + "\" (id, grand_val) VALUES (?, ?)", 1, "tag_100");

        String nL1A = "pg-l1a-" + prefix;
        String nL1B = "pg-l1b-" + prefix;
        String nL2 = "pg-l2-" + prefix;
        String nL3 = "pg-l3-" + prefix;

        TableNode mainANode = tableNode(nL1A, mainATable, pair.sourceSpec().id, mainATable);
        TableNode mainBNode = tableNode(nL1B, mainBTable, pair.sourceSpec().id, mainBTable);
        TableNode subNode = tableNode(nL2, subTable, pair.sourceSpec().id, subTable);
        TableNode grandNode = tableNode(nL3, grandTable, pair.sourceSpec().id, grandTable);
        TableNode tgtNode = tableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTable, pair.targetSpec().id, tgtTable);

        MergeTableProperties grandProp = new MergeTableProperties();
        grandProp.setId(nL3);
        grandProp.setTableName(grandTable);
        grandProp.setConnectionId(pair.sourceSpec().id);
        grandProp.setParentId(nL2);
        grandProp.setMergeType(MergeTableProperties.MergeType.updateWrite);
        grandProp.setJoinKeys(List.of(Map.of("source", "id", "target", "id")));

        MergeTableProperties subProp = new MergeTableProperties();
        subProp.setId(nL2);
        subProp.setTableName(subTable);
        subProp.setConnectionId(pair.sourceSpec().id);
        subProp.setParentId(nL1A);
        subProp.setMergeType(MergeTableProperties.MergeType.updateWrite);
        subProp.setJoinKeys(List.of(Map.of("source", "id", "target", "id")));
        subProp.setChildren(List.of(grandProp));

        MergeTableProperties mainAProp = new MergeTableProperties();
        mainAProp.setId(nL1A);
        mainAProp.setTableName(mainATable);
        mainAProp.setConnectionId(pair.sourceSpec().id);
        mainAProp.setMergeType(MergeTableProperties.MergeType.updateOrInsert);
        mainAProp.setJoinKeys(List.of(Map.of("source", "id", "target", "id")));
        mainAProp.setChildren(List.of(subProp));

        MergeTableProperties mainBProp = new MergeTableProperties();
        mainBProp.setId(nL1B);
        mainBProp.setTableName(mainBTable);
        mainBProp.setConnectionId(pair.sourceSpec().id);
        mainBProp.setMergeType(MergeTableProperties.MergeType.updateOrInsert);
        mainBProp.setJoinKeys(List.of(Map.of("source", "id", "target", "id")));

        TaskDto mergeTask = TaskDtoBuilder.buildMergeTreeTask(
                harness.newObjectIdHex(), "it-eng036-04-3level-merge",
                List.of(mainANode, mainBNode, subNode, grandNode),
                List.of(mainAProp, mainBProp),
                tgtNode);
        MergeTableNode mergeNode = (MergeTableNode) TaskDtoBuilder.findNode(mergeTask, "merge-processor-node");
        mergeNode.setMergeMode(MergeTableNode.MAIN_TABLE_FIRST_MERGE_MODE);

        List<String> snapshotBeginOrder = new CopyOnWriteArrayList<>();
        List<String> snapshotEndOrder = new CopyOnWriteArrayList<>();
        AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
        AspectObserver<SnapshotReadTableBeginAspect> beginObs = aspect -> {
            if (aspect.getTableName() != null && aspect.getTableName().startsWith(prefix)) {
                snapshotBeginOrder.add(aspect.getTableName());
            }
        };
        AspectObserver<SnapshotReadTableEndAspect> endObs = aspect -> {
            if (aspect.getTableName() != null && aspect.getTableName().startsWith(prefix)) {
                snapshotEndOrder.add(aspect.getTableName());
            }
        };
        aspectManager.registerAspectObserver(SnapshotReadTableBeginAspect.class, 10, beginObs);
        aspectManager.registerAspectObserver(SnapshotReadTableEndAspect.class, 10, endObs);

        String taskId = null;
        try {
            TaskFixture.prepareCustom(
                    harness.runtime(), mergeTask,
                    List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(
                            nL1A, List.of(TaskFixture.TableModelSpec.table(mainATable, mainMergeFields())),
                            nL1B, List.of(TaskFixture.TableModelSpec.table(mainBTable, mainMergeFields())),
                            nL2, List.of(TaskFixture.TableModelSpec.table(subTable, subMergeFields())),
                            nL3, List.of(TaskFixture.TableModelSpec.table(grandTable, grandMergeFields()))
                    ));
            taskId = harness.runtime().submitTask(mergeTask);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);

            // 1. 核验 SnapshotOrderController 精确构建 3 层 NodeControlLayer：L1(2 节点) -> L2(1 节点) -> L3(1 节点)
            SnapshotOrderController controller = SnapshotOrderService.getInstance().getController(taskId);
            assertNotNull(controller);
            List<NodeControlLayer> layers = controller.getSnapshotOrderList();
            assertEquals(3, layers.size(), "三级主从合并必须构建出 3 层 NodeControlLayer");
            assertEquals(2, layers.get(0).getNodeControllers().size(), "第 1 层应包含 L1 主表双源节点并发执行");
            assertEquals(1, layers.get(1).getNodeControllers().size(), "第 2 层应为 L2 子表节点");
            assertEquals(1, layers.get(2).getNodeControllers().size(), "第 3 层应为 L3 孙表节点");

            // 2. 核验真实全量开始顺序严格遵循 L1(a,b) 先于 L2，L2 先于 L3
            assertTrue(snapshotBeginOrder.containsAll(List.of(mainATable, mainBTable, subTable, grandTable)),
                    "4 张源表均应完成全量读取，实际开始序列=" + snapshotBeginOrder);
            int idxL1A = snapshotBeginOrder.indexOf(mainATable);
            int idxL1B = snapshotBeginOrder.indexOf(mainBTable);
            int idxL2 = snapshotBeginOrder.indexOf(subTable);
            int idxL3 = snapshotBeginOrder.indexOf(grandTable);
            assertTrue(idxL1A < idxL2 && idxL1B < idxL2,
                    "L2 必须等待 L1 双源节点全部完成后才被唤醒，实际开始序列=" + snapshotBeginOrder);
            assertTrue(idxL2 < idxL3,
                    "L3 必须等待 L2 完成后才被唤醒，实际开始序列=" + snapshotBeginOrder + " 结束序列=" + snapshotEndOrder);

            // 3. 核验目标 PG 四源均完整落库且同键 id=1 严格按 L1A -> L2 -> L3 顺序最终收敛为 L3 写入（不被上层反覆盖）
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tgtTable, 4L, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgtTable, "id", 1,
                    Map.of("grand_val", "tag_100"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgtTable, "id", 2,
                    Map.of("main_name", "order_b2"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgtTable, "id", 3,
                    Map.of("main_name", "order_a3"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgtTable, "id", 10,
                    Map.of("sub_val", "item_10"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            aspectManager.unregisterAspectObserver(SnapshotReadTableBeginAspect.class, beginObs);
            aspectManager.unregisterAspectObserver(SnapshotReadTableEndAspect.class, endObs);
            if (taskId != null) {
                stopAndCleanupPg(taskId, pair, mainATable, mainBTable, subTable, grandTable, tgtTable);
            } else {
                cleanupPgOnly(pair, mainATable, mainBTable, subTable, grandTable, tgtTable);
            }
        }
    }

    @Test
    @DisplayName("ENG-03.6-05 SUB_TABLE_FIRST_MERGE_MODE 首次 flush 丢 mergeTableNode 重启报 21009/21001 回归（锁 ENG-DEF-64）")
    void eng03_6_05_pgSubTableFirstMergeModeFirstFlushDropsMergeNodeDefect() throws Exception {
        // 1. 正常对照组：MAIN_TABLE_FIRST_MERGE_MODE 首次运行 + 停机无重置重启成功进入 CDC
        EngineFeatureHarness.DbPair ctrlPair = newPgPair("fan05_ctrl");
        String ctrlPrefix = ctrlPair.table();
        String ctrlMain = ctrlPrefix + "_main";
        String ctrlSub = ctrlPrefix + "_sub";
        String ctrlTgt = ctrlPrefix + "_merged";
        seedTwoLevelMergeTables(ctrlPair, ctrlMain, ctrlSub, ctrlTgt);

        String ctrlMainNodeId = "pg-ctrl-main-" + ctrlPrefix;
        String ctrlSubNodeId = "pg-ctrl-sub-" + ctrlPrefix;
        TaskDto ctrlTask = buildTwoLevelPgMergeTask(
                harness.newObjectIdHex(), "it-eng036-05-ctrl-main-first",
                ctrlPair, ctrlMainNodeId, ctrlMain, ctrlSubNodeId, ctrlSub, ctrlTgt,
                MergeTableNode.MAIN_TABLE_FIRST_MERGE_MODE);
        String ctrlTaskId = null;
        try {
            TaskFixture.prepareCustom(
                    harness.runtime(), ctrlTask,
                    List.of(ctrlPair.sourceSpec(), ctrlPair.targetSpec()),
                    Map.of(
                            ctrlMainNodeId, List.of(TaskFixture.TableModelSpec.table(ctrlMain, mainMergeFields())),
                            ctrlSubNodeId, List.of(TaskFixture.TableModelSpec.table(ctrlSub, subMergeFields()))
                    ));
            ctrlTaskId = harness.runtime().submitTask(ctrlTask);
            harness.runtime().awaitTaskStatus(ctrlTaskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(ctrlTaskId, "CDC", 120);
            // MAIN_TABLE_FIRST：主表先落盘、子表后落盘，同键 id=1 终态收敛为后写的 sub_val=sub_item_1，且主表专属行 id=2 完整存在
            EngineFeatureHarness.awaitRowCount(ctrlPair.targetJdbc(), ctrlTgt, 2L, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(ctrlPair.targetJdbc(), ctrlTgt, "id", 1,
                    Map.of("sub_val", "sub_item_1"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(ctrlPair.targetJdbc(), ctrlTgt, "id", 2,
                    Map.of("main_name", "order_2"), Duration.ofSeconds(60));

            harness.stopCleanly(ctrlTaskId);
            harness.runtime().resubmitExistingTask(ctrlTaskId);
            harness.runtime().awaitTaskStatus(ctrlTaskId, 90, TaskDto.STATUS_RUNNING);
            assertTrue(harness.tm().getErrorEvents(ctrlTaskId).isEmpty(), "对照组 MAIN_TABLE_FIRST 无重置重启应完全正常");
        } finally {
            if (ctrlTaskId != null) {
                stopAndCleanupPg(ctrlTaskId, ctrlPair, ctrlMain, ctrlSub, ctrlTgt);
            } else {
                cleanupPgOnly(ctrlPair, ctrlMain, ctrlSub, ctrlTgt);
            }
        }

        // 2. SUB_TABLE_FIRST_MERGE_MODE：首次启动验证子表先跑、主表后跑，并实证 SnapshotOrderController#create:61-63 丢 mergeTableNode 导致重启报 21009/21001
        EngineFeatureHarness.DbPair subFirstPair = newPgPair("fan05_sub");
        String subPrefix = subFirstPair.table();
        String mainTable = subPrefix + "_main";
        String subTable = subPrefix + "_sub";
        String tgtTable = subPrefix + "_merged";
        seedTwoLevelMergeTables(subFirstPair, mainTable, subTable, tgtTable);

        String mainNodeId = "pg-subf-main-" + subPrefix;
        String subNodeId = "pg-subf-sub-" + subPrefix;
        TaskDto subFirstTask = buildTwoLevelPgMergeTask(
                harness.newObjectIdHex(), "it-eng036-05-sub-first",
                subFirstPair, mainNodeId, mainTable, subNodeId, subTable, tgtTable,
                MergeTableNode.SUB_TABLE_FIRST_MERGE_MODE);

        List<String> beginOrder = new CopyOnWriteArrayList<>();
        AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
        AspectObserver<SnapshotReadTableBeginAspect> beginObs = aspect -> {
            if (aspect.getTableName() != null && aspect.getTableName().startsWith(subPrefix)) {
                beginOrder.add(aspect.getTableName());
            }
        };
        aspectManager.registerAspectObserver(SnapshotReadTableBeginAspect.class, 10, beginObs);

        String subTaskId = null;
        try {
            TaskFixture.prepareCustom(
                    harness.runtime(), subFirstTask,
                    List.of(subFirstPair.sourceSpec(), subFirstPair.targetSpec()),
                    Map.of(
                            mainNodeId, List.of(TaskFixture.TableModelSpec.table(mainTable, mainMergeFields())),
                            subNodeId, List.of(TaskFixture.TableModelSpec.table(subTable, subMergeFields()))
                    ));
            subTaskId = harness.runtime().submitTask(subFirstTask);
            harness.runtime().awaitTaskStatus(subTaskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(subTaskId, "CDC", 120);

            // 首次启动：子表层先跑，主表层后跑（并通过同键 id=1 终态为后写主表的 main_name=order_1 形成数据库物理级双重印证）
            assertTrue(beginOrder.containsAll(List.of(subTable, mainTable)), "两张源表均应执行全量，实际=" + beginOrder);
            assertTrue(beginOrder.indexOf(subTable) < beginOrder.indexOf(mainTable),
                    "SUB_TABLE_FIRST_MERGE_MODE 首次启动必须子表先跑、主表后跑，实际=" + beginOrder);
            EngineFeatureHarness.awaitRowEquals(subFirstPair.targetJdbc(), tgtTable, "id", 1,
                    Map.of("main_name", "order_1"), Duration.ofSeconds(60));

            // 采集首次启动后的控制器 mergeTableNode 引用（修复 ENG-DEF-64 后应非空，避免在外层写反断言阻断 XPASS）
            SnapshotOrderController firstCtrl = SnapshotOrderService.getInstance().getController(subTaskId);
            assertNotNull(firstCtrl);
            MergeTableNode firstMergeNode = firstCtrl.getMergeTableNode();

            // 停止任务不重置直接重启：未修复时因首次 flush() 误存 MAIN_TABLE_FIRST_MERGE_MODE 触发 21009/21001，修复后应真正重启进入 CDC
            long cdcStartLogsBeforeRestart = harness.tm().getMonitoringLogs(subTaskId).stream()
                    .filter(m -> String.valueOf(m).contains("Starting incremental sync using database log parser"))
                    .count();
            harness.stopCleanly(subTaskId);
            harness.runtime().resubmitExistingTask(subTaskId);

            String finalSubTaskId = subTaskId;
            ItAwait.awaitUntil(Duration.ofSeconds(90), Duration.ofMillis(300), () -> {
                String st = harness.runtime().getTaskStatus(finalSubTaskId);
                if (TaskDto.STATUS_ERROR.equals(st) || "runError".equals(st)) {
                    return true;
                }
                if (TaskDto.STATUS_RUNNING.equals(st)) {
                    long cdcStartLogsNow = harness.tm().getMonitoringLogs(finalSubTaskId).stream()
                            .filter(m -> String.valueOf(m).contains("Starting incremental sync using database log parser"))
                            .count();
                    return cdcStartLogsNow > cdcStartLogsBeforeRestart;
                }
                return false;
            }, "等待 SUB_TABLE_FIRST_MERGE_MODE 重启进入 error/runError 或真正重启进入 CDC");

            String restartStatus = harness.runtime().getTaskStatus(subTaskId);
            if (!TaskDto.STATUS_RUNNING.equals(restartStatus)) {
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                        () -> harness.tm().getMonitoringLogs(finalSubTaskId).stream().anyMatch(log -> {
                            String s = String.valueOf(log);
                            return s.contains(SnapshotOrderControllerExCode_21.CANNOT_CHANGE_MERGE_MODE_WITH_OUT_RESET)
                                    || s.contains(SnapshotOrderControllerExCode_21.UNKNOWN_ERROR)
                                    || s.contains("initSnapshotOrder");
                        }),
                        "无重置重启失败时 MonitoringLogs 应记录 21009/21001/initSnapshotOrder 异常，status=" + restartStatus);
            }

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#127/ENG-DEF-64",
                    "SnapshotOrderController#create:61-63 丢弃 setMergeTableNode 导致 SUB_TABLE_FIRST_MERGE_MODE 首次 flush() 误存 MAIN_TABLE_FIRST_MERGE_MODE，无重置重启必报 21009/21001",
                    "ENG-DEF-64 SUB_TABLE_FIRST",
                    () -> {
                        assertNotNull(firstMergeNode, "ENG-DEF-64 SUB_TABLE_FIRST: SnapshotOrderController#create 必须保留 mergeTableNode 引用");
                        assertEquals(TaskDto.STATUS_RUNNING, restartStatus,
                                "ENG-DEF-64 SUB_TABLE_FIRST: SUB_TABLE_FIRST_MERGE_MODE 无重置重启应保持 running，实际=" + restartStatus);
                    });
        } finally {
            aspectManager.unregisterAspectObserver(SnapshotReadTableBeginAspect.class, beginObs);
            try {
                harness.stopIfRunning(subTaskId);
            } finally {
                cleanupPgOnly(subFirstPair, mainTable, subTable, tgtTable);
            }
        }
    }

    private static void seedTwoLevelMergeTables(
            EngineFeatureHarness.DbPair pair, String mainTable, String subTable, String tgtTable) throws Exception {
        pair.sourceJdbc().execute("CREATE TABLE \"" + mainTable + "\" (id INT PRIMARY KEY, main_name VARCHAR(64))");
        pair.sourceJdbc().execute("CREATE TABLE \"" + subTable + "\" (id INT PRIMARY KEY, sub_val VARCHAR(64))");
        pair.targetJdbc().execute("CREATE TABLE \"" + tgtTable + "\" ("
                + "id INT PRIMARY KEY, main_name VARCHAR(64) NULL, sub_val VARCHAR(64) NULL)");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + mainTable + "\" (id, main_name) VALUES (?, ?)", 1, "order_1");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + mainTable + "\" (id, main_name) VALUES (?, ?)", 2, "order_2");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + subTable + "\" (id, sub_val) VALUES (?, ?)", 1, "sub_item_1");
    }

    private static TaskDto buildTwoLevelPgMergeTask(
            String taskIdHex, String name, EngineFeatureHarness.DbPair pair,
            String mainNodeId, String mainTable,
            String subNodeId, String subTable,
            String tgtTable, String mergeMode) {
        TableNode mainNode = tableNode(mainNodeId, mainTable, pair.sourceSpec().id, mainTable);
        TableNode subNode = tableNode(subNodeId, subTable, pair.sourceSpec().id, subTable);
        TableNode tgtNode = tableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtTable, pair.targetSpec().id, tgtTable);

        MergeTableProperties subProp = new MergeTableProperties();
        subProp.setId(subNodeId);
        subProp.setTableName(subTable);
        subProp.setConnectionId(pair.sourceSpec().id);
        subProp.setParentId(mainNodeId);
        subProp.setMergeType(MergeTableProperties.MergeType.updateOrInsert);
        subProp.setJoinKeys(List.of(Map.of("source", "id", "target", "id")));

        MergeTableProperties mainProp = new MergeTableProperties();
        mainProp.setId(mainNodeId);
        mainProp.setTableName(mainTable);
        mainProp.setConnectionId(pair.sourceSpec().id);
        mainProp.setMergeType(MergeTableProperties.MergeType.updateOrInsert);
        mainProp.setJoinKeys(List.of(Map.of("source", "id", "target", "id")));
        mainProp.setChildren(List.of(subProp));

        TaskDto task = TaskDtoBuilder.buildMergeTreeTask(
                taskIdHex, name,
                List.of(mainNode, subNode),
                List.of(mainProp),
                tgtNode);
        MergeTableNode mergeNode = (MergeTableNode) TaskDtoBuilder.findNode(task, "merge-processor-node");
        mergeNode.setMergeMode(mergeMode);
        return task;
    }

    private static TaskDto buildPgOneToThreeFanoutTask(
            String taskIdHex, String name,
            String srcNodeId, String srcConnId, String srcTable,
            String tgtConnId, String tgt1Table, String tgt2Table, String tgt3Table) {
        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId(taskIdHex));
        taskDto.setName(name);
        taskDto.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        taskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        taskDto.setStatus(TaskDto.STATUS_WAIT_RUN);
        taskDto.setSourceId(srcConnId);
        taskDto.setTargetId(tgtConnId);
        taskDto.setShareCdcEnable(false);
        taskDto.setEnforceShareCdc(false);
        taskDto.setIsAutoInspect(false);
        taskDto.setIsSchedule(false);
        taskDto.setIsStopOnError(true);
        taskDto.setDoubleActive(false);
        taskDto.setFileLog(false);

        TableNode src = tableNode(srcNodeId, srcTable, srcConnId, srcTable);

        StandardJsProcessorNode js1 = new StandardJsProcessorNode();
        js1.setId("js-b1");
        js1.setName("js-b1");
        js1.setScript("function process(record) { if (record.name !== null && record.name !== undefined) { record.name = 'JS_' + record.name; } "
                + "if (record.amount !== null && record.amount !== undefined) { record.amount = record.amount * 10; } return record; }");

        FieldRenameProcessorNode rename2 = new FieldRenameProcessorNode();
        rename2.setId("rename-b2");
        rename2.setName("rename-b2");
        rename2.setFieldsNameTransform("");
        FieldProcessorNode.Operation renameOp = TaskDtoBuilder.fieldOp("RENAME", "name", "display_name", null);
        rename2.setOperations(Collections.singletonList(renameOp));

        TableNode tgt1 = tableNode("tgt-b1", tgt1Table, tgtConnId, tgt1Table);
        TableNode tgt2 = tableNode("tgt-b2", tgt2Table, tgtConnId, tgt2Table);
        TableNode tgt3 = tableNode("tgt-b3", tgt3Table, tgtConnId, tgt3Table);

        List<Node> nodes = Arrays.asList(src, js1, rename2, tgt1, tgt2, tgt3);
        List<Edge> edges = Arrays.asList(
                new Edge(srcNodeId, js1.getId()),
                new Edge(js1.getId(), tgt1.getId()),
                new Edge(srcNodeId, rename2.getId()),
                new Edge(rename2.getId(), tgt2.getId()),
                new Edge(srcNodeId, tgt3.getId())
        );
        com.tapdata.tm.commons.task.dto.Dag rawDag = new com.tapdata.tm.commons.task.dto.Dag();
        rawDag.setNodes(nodes);
        rawDag.setEdges(edges);
        taskDto.setDag(DAG.build(rawDag));
        return taskDto;
    }

    private static TableNode tableNode(String id, String name, String connId, String tableName) {
        TableNode n = new TableNode();
        n.setId(id);
        n.setName(name);
        n.setConnectionId(connId);
        n.setTableName(tableName);
        return n;
    }

    private static EngineFeatureHarness.DbPair newPgPair(String prefix) {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres(prefix);
        pair.sourceSpec().config.put("logPluginName", "pgoutput");
        pair.sourceSpec().config.put("fileLog", false);
        pair.targetSpec().config.put("fileLog", false);
        return pair;
    }

    private static void stopAndCleanupPg(String taskId, EngineFeatureHarness.DbPair pair, String... tables) {
        try {
            harness.stopCleanly(taskId);
        } finally {
            cleanupPgOnly(pair, tables);
        }
    }

    private static void cleanupPgOnly(EngineFeatureHarness.DbPair pair, String... tables) {
        for (String t : tables) {
            pair.sourceJdbc().dropTableIfExists(t);
            pair.targetJdbc().dropTableIfExists(t);
        }
        pair.sourceJdbc().executeQuietly(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                        + "WHERE active = false AND slot_name LIKE 'tapdata_cdc_%'");
    }

    private static List<Field> threeColPgFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(64)", "{\"type\":10}", false, 2);
        Field amount = TaskFixture.field("amount", "integer", "{\"type\":8}", false, 3);
        return Arrays.asList(id, name, amount);
    }

    private static List<Field> mainMergeFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field mainName = TaskFixture.field("main_name", "character varying(64)", "{\"type\":10}", false, 2);
        return List.of(id, mainName);
    }

    private static List<Field> subMergeFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field subVal = TaskFixture.field("sub_val", "character varying(64)", "{\"type\":10}", false, 2);
        return Arrays.asList(id, subVal);
    }

    private static List<Field> grandMergeFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field grandVal = TaskFixture.field("grand_val", "character varying(64)", "{\"type\":10}", false, 2);
        return Arrays.asList(id, grandVal);
    }
}
