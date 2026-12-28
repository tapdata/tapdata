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
import org.bson.Document;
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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertAll;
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
@RequiresConnector({"postgres", "mongodb"})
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

            // 写入基线增量行并分别采集全部 3 条目标边的真实 PG WAL LSN
            List<String> targetNodeIds = List.of("tgt-b1", "tgt-b2", "tgt-b3");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" (id, name, amount) VALUES (?, ?, ?)", 10, "base_lsn", 10);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgt1, "id", 10, Map.of("name", "JS_base_lsn", "amount", 100), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgt2, "id", 10, Map.of("display_name", "base_lsn", "amount", 10), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgt3, "id", 10, Map.of("name", "base_lsn", "amount", 10), Duration.ofSeconds(60));
            Map<String, Long> lsnBeforeByTarget = new ConcurrentHashMap<>();
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(250), () -> {
                for (String tgtNodeId : targetNodeIds) {
                    Long lsn = EngineFeatureHarness.extractPgStreamLsn(harness.tm(), taskId, srcNodeId, tgtNodeId);
                    if (lsn == null || lsn <= 0L) {
                        return false;
                    }
                    lsnBeforeByTarget.put(tgtNodeId, lsn);
                }
                return lsnBeforeByTarget.size() == 3;
            }, "1→3 扇出全部 3 条目标边应上报可解码的基线 PG WAL LSN");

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
            assertEquals(4L, pair.targetJdbc().count(tgt1));
            assertEquals(4L, pair.targetJdbc().count(tgt2));
            assertEquals(4L, pair.targetJdbc().count(tgt3));

            // 红线 #9：逐条校验 1→3 全部 3 条目标边解码后的 PG WAL LSN 均严格单调递增，任一分支停滞即失败
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(250), () -> {
                for (String tgtNodeId : targetNodeIds) {
                    Long afterLsn = EngineFeatureHarness.extractPgStreamLsn(harness.tm(), taskId, srcNodeId, tgtNodeId);
                    Long beforeLsn = lsnBeforeByTarget.get(tgtNodeId);
                    if (afterLsn == null || beforeLsn == null || Long.compareUnsigned(afterLsn, beforeLsn) <= 0) {
                        return false;
                    }
                }
                return true;
            }, "红线 #9：PG 1→3 扇出全部 3 条目标边的 WAL LSN 必须均严格单调前移，lsnBefore=" + lsnBeforeByTarget);
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopAndCleanupPg(taskId, pair, srcTable, tgt1, tgt2, tgt3);
        }
    }

    @Test
    @DisplayName("ENG-03.6-04 主从合并 MAIN_TABLE_FIRST_MERGE_MODE 三级依赖全量顺序控制与共享主键三层字段完整保留（PG 4 源→MongoDB 宽表）")
    void eng03_6_04_pgThreeLevelMergeMainTableFirstOrderControl() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgToMongoPair("fan04_3lvl");
        String prefix = pair.table();
        String mainATable = prefix + "_l1a";
        String mainBTable = prefix + "_l1b";
        String subTable = prefix + "_l2";
        String grandTable = prefix + "_l3";
        String tgtColl = prefix + "_merged";

        pair.sourceJdbc().execute("CREATE TABLE \"" + mainATable + "\" (id INT PRIMARY KEY, main_name VARCHAR(64))");
        pair.sourceJdbc().execute("CREATE TABLE \"" + mainBTable + "\" (id INT PRIMARY KEY, main_name VARCHAR(64))");
        pair.sourceJdbc().execute("CREATE TABLE \"" + subTable + "\" (id INT PRIMARY KEY, sub_val VARCHAR(64))");
        pair.sourceJdbc().execute("CREATE TABLE \"" + grandTable + "\" (id INT PRIMARY KEY, grand_val VARCHAR(64))");

        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + mainATable + "\" (id, main_name) VALUES (?, ?)", 1, "order_a1");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + mainATable + "\" (id, main_name) VALUES (?, ?)", 3, "order_a3");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + mainBTable + "\" (id, main_name) VALUES (?, ?)", 2, "order_b2");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + subTable + "\" (id, sub_val) VALUES (?, ?)", 1, "item_1_l2");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + subTable + "\" (id, sub_val) VALUES (?, ?)", 3, "item_3_l2");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + grandTable + "\" (id, grand_val) VALUES (?, ?)", 1, "tag_100");

        String nL1A = "pg-l1a-" + prefix;
        String nL1B = "pg-l1b-" + prefix;
        String nL2 = "pg-l2-" + prefix;
        String nL3 = "pg-l3-" + prefix;

        TableNode mainANode = tableNode(nL1A, mainATable, pair.sourceSpec().id, mainATable);
        TableNode mainBNode = tableNode(nL1B, mainBTable, pair.sourceSpec().id, mainBTable);
        TableNode subNode = tableNode(nL2, subTable, pair.sourceSpec().id, subTable);
        TableNode grandNode = tableNode(nL3, grandTable, pair.sourceSpec().id, grandTable);
        TableNode tgtNode = tableNode(TaskDtoBuilder.TARGET_NODE_ID, tgtColl, pair.targetSpec().id, tgtColl);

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
        List<String> snapshotTimeline = new CopyOnWriteArrayList<>();
        Map<String, Long> beginNanos = new ConcurrentHashMap<>();
        Map<String, Long> endNanos = new ConcurrentHashMap<>();
        AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
        AspectObserver<SnapshotReadTableBeginAspect> beginObs = aspect -> {
            if (aspect.getTableName() != null && aspect.getTableName().startsWith(prefix)) {
                beginNanos.putIfAbsent(aspect.getTableName(), System.nanoTime());
                snapshotBeginOrder.add(aspect.getTableName());
                snapshotTimeline.add("BEGIN:" + aspect.getTableName());
            }
        };
        AspectObserver<SnapshotReadTableEndAspect> endObs = aspect -> {
            if (aspect.getTableName() != null && aspect.getTableName().startsWith(prefix)) {
                endNanos.putIfAbsent(aspect.getTableName(), System.nanoTime());
                snapshotEndOrder.add(aspect.getTableName());
                snapshotTimeline.add("END:" + aspect.getTableName());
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

            // 2. 核验真实全量完成->启动因果序：L1 两表全部完成后才允许 L2 开始，L2 完成后才允许 L3 开始
            List<String> allFourTables = List.of(mainATable, mainBTable, subTable, grandTable);
            assertTrue(snapshotBeginOrder.containsAll(allFourTables),
                    "4 张源表均应触发全量开始切面，实际开始序列=" + snapshotBeginOrder);
            assertTrue(snapshotEndOrder.containsAll(allFourTables),
                    "4 张源表均应触发全量结束切面，实际结束序列=" + snapshotEndOrder);
            long maxL1End = Math.max(endNanos.get(mainATable), endNanos.get(mainBTable));
            long l2Begin = beginNanos.get(subTable);
            long l2End = endNanos.get(subTable);
            long l3Begin = beginNanos.get(grandTable);
            assertTrue(maxL1End <= l2Begin,
                    "L1 两表全部完成时间必须早于 L2 开始时间，timeline=" + snapshotTimeline);
            assertTrue(l2End <= l3Begin,
                    "L2 完成时间必须早于 L3 开始时间，timeline=" + snapshotTimeline);
            assertTrue(snapshotTimeline.indexOf("END:" + mainATable) < snapshotTimeline.indexOf("BEGIN:" + subTable)
                            && snapshotTimeline.indexOf("END:" + mainBTable) < snapshotTimeline.indexOf("BEGIN:" + subTable),
                    "时间线中 END:L1A 与 END:L1B 必须严格位于 BEGIN:L2 之前，timeline=" + snapshotTimeline);
            assertTrue(snapshotTimeline.indexOf("END:" + subTable) < snapshotTimeline.indexOf("BEGIN:" + grandTable),
                    "时间线中 END:L2 必须严格位于 BEGIN:L3 之前，timeline=" + snapshotTimeline);

            // 3. 核验目标 MongoDB 宽表三层完整合并：共享主键 id=1 同时完整保留 main_name / sub_val / grand_val 不被覆盖丢失
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), tgtColl, 3L, Duration.ofSeconds(60));
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250), () -> {
                Document doc1 = pair.targetMongo().findFirstByField(tgtColl, "id", 1);
                Document doc2 = pair.targetMongo().findFirstByField(tgtColl, "id", 2);
                Document doc3 = pair.targetMongo().findFirstByField(tgtColl, "id", 3);
                return doc1 != null
                        && "order_a1".equals(doc1.getString("main_name"))
                        && "item_1_l2".equals(doc1.getString("sub_val"))
                        && "tag_100".equals(doc1.getString("grand_val"))
                        && doc2 != null && "order_b2".equals(doc2.getString("main_name"))
                        && doc3 != null
                        && "order_a3".equals(doc3.getString("main_name"))
                        && "item_3_l2".equals(doc3.getString("sub_val"));
            }, "共享主键 id=1 必须完整保留 main_name=order_a1、sub_val=item_1_l2 与 grand_val=tag_100 三层合并字段");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            aspectManager.unregisterAspectObserver(SnapshotReadTableBeginAspect.class, beginObs);
            aspectManager.unregisterAspectObserver(SnapshotReadTableEndAspect.class, endObs);
            if (taskId != null) {
                stopAndCleanupPgToMongo(taskId, pair, tgtColl, mainATable, mainBTable, subTable, grandTable);
            } else {
                cleanupPgToMongoOnly(null, pair, tgtColl, mainATable, mainBTable, subTable, grandTable);
            }
        }
    }

    @Test
    @DisplayName("ENG-03.6-05 SUB_TABLE_FIRST_MERGE_MODE 首次 flush 丢 mergeTableNode 重启报 21009/21001 回归（锁 ENG-DEF-64）")
    void eng03_6_05_pgSubTableFirstMergeModeFirstFlushDropsMergeNodeDefect() throws Exception {
        // 1. 正常对照组：MAIN_TABLE_FIRST_MERGE_MODE 首次运行 + 停机无重置重启成功进入 CDC
        EngineFeatureHarness.DbPair ctrlPair = newPgToMongoPair("fan05_ctrl");
        String ctrlPrefix = ctrlPair.table();
        String ctrlMain = ctrlPrefix + "_main";
        String ctrlSub = ctrlPrefix + "_sub";
        String ctrlTgt = ctrlPrefix + "_merged";
        seedTwoLevelMergeSourceTables(ctrlPair, ctrlMain, ctrlSub);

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
            // MAIN_TABLE_FIRST：主表先落盘、子表后合并，同键 id=1 完整保留 main_name=order_1 + sub_val=sub_item_1，且 id=2 完整存在
            EngineFeatureHarness.awaitMongoCount(ctrlPair.targetMongo(), ctrlTgt, 2L, Duration.ofSeconds(60));
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250), () -> {
                Document d1 = ctrlPair.targetMongo().findFirstByField(ctrlTgt, "id", 1);
                Document d2 = ctrlPair.targetMongo().findFirstByField(ctrlTgt, "id", 2);
                return d1 != null
                        && "order_1".equals(d1.getString("main_name"))
                        && "sub_item_1".equals(d1.getString("sub_val"))
                        && d2 != null && "order_2".equals(d2.getString("main_name"));
            }, "对照组 MAIN_TABLE_FIRST 同键 id=1 应完整合并 main_name 与 sub_val");

            harness.stopCleanly(ctrlTaskId);
            harness.runtime().resubmitExistingTask(ctrlTaskId);
            harness.runtime().awaitTaskStatus(ctrlTaskId, 90, TaskDto.STATUS_RUNNING);
            assertTrue(harness.tm().getErrorEvents(ctrlTaskId).isEmpty(), "对照组 MAIN_TABLE_FIRST 无重置重启应完全正常");
        } finally {
            if (ctrlTaskId != null) {
                stopAndCleanupPgToMongo(ctrlTaskId, ctrlPair, ctrlTgt, ctrlMain, ctrlSub);
            } else {
                cleanupPgToMongoOnly(null, ctrlPair, ctrlTgt, ctrlMain, ctrlSub);
            }
        }

        // 2. SUB_TABLE_FIRST_MERGE_MODE：首次启动验证子表先跑、主表后跑，并实证 SnapshotOrderController#create:61-63 丢 mergeTableNode 导致重启报 21009/21001
        EngineFeatureHarness.DbPair subFirstPair = newPgToMongoPair("fan05_sub");
        String subPrefix = subFirstPair.table();
        String mainTable = subPrefix + "_main";
        String subTable = subPrefix + "_sub";
        String tgtColl = subPrefix + "_merged";
        seedTwoLevelMergeSourceTables(subFirstPair, mainTable, subTable);

        String mainNodeId = "pg-subf-main-" + subPrefix;
        String subNodeId = "pg-subf-sub-" + subPrefix;
        TaskDto subFirstTask = buildTwoLevelPgMergeTask(
                harness.newObjectIdHex(), "it-eng036-05-sub-first",
                subFirstPair, mainNodeId, mainTable, subNodeId, subTable, tgtColl,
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

            // 首次启动：子表层先跑，主表层后跑，且同键 id=1 在目标完整保留 main_name=order_1 + sub_val=sub_item_1
            assertTrue(beginOrder.containsAll(List.of(subTable, mainTable)), "两张源表均应执行全量，实际=" + beginOrder);
            assertTrue(beginOrder.indexOf(subTable) < beginOrder.indexOf(mainTable),
                    "SUB_TABLE_FIRST_MERGE_MODE 首次启动必须子表先跑、主表后跑，实际=" + beginOrder);
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250), () -> {
                Document d1 = subFirstPair.targetMongo().findFirstByField(tgtColl, "id", 1);
                return d1 != null
                        && "order_1".equals(d1.getString("main_name"))
                        && "sub_item_1".equals(d1.getString("sub_val"));
            }, "SUB_TABLE_FIRST 首次启动同键 id=1 必须完整保留 main_name=order_1 与 sub_val=sub_item_1");

            // 停止任务不重置直接执行首次重启：以纯业务端到端契约锁 ENG-DEF-64（不绑定内部 mergeTableNode 字段实现）
            String finalSubTaskId = subTaskId;
            String firstRestartStatus = restartSubFirstAndAwaitOutcome(finalSubTaskId);
            if (!TaskDto.STATUS_RUNNING.equals(firstRestartStatus)) {
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                        () -> harness.tm().getMonitoringLogs(finalSubTaskId).stream().anyMatch(log -> {
                            String s = String.valueOf(log);
                            return s.contains(SnapshotOrderControllerExCode_21.CANNOT_CHANGE_MERGE_MODE_WITH_OUT_RESET)
                                    || s.contains(SnapshotOrderControllerExCode_21.UNKNOWN_ERROR)
                                    || s.contains("initSnapshotOrder");
                        }),
                        "无重置重启失败时 MonitoringLogs 应记录 21009/21001/initSnapshotOrder 异常，status=" + firstRestartStatus);
            }

            // 若首次无重置重启成功进入 running（修复 DEF-64 后），立即校验首次重启首层仍为子表，
            // 再继续验证二次无重置重启仍成功且首层仍为子表（奇偶双锁，堵死两次 Collections.reverse 负负得正漏洞）
            boolean firstRestartKeepsSubTableFirst = false;
            String secondRestartStatus = firstRestartStatus;
            boolean secondRestartKeepsSubTableFirst = false;
            if (TaskDto.STATUS_RUNNING.equals(firstRestartStatus)) {
                SnapshotOrderController firstRestartCtrl = SnapshotOrderService.getInstance().getController(finalSubTaskId);
                if (firstRestartCtrl != null && !firstRestartCtrl.getSnapshotOrderList().isEmpty()) {
                    firstRestartKeepsSubTableFirst = firstRestartCtrl.getSnapshotOrderList().get(0).getNodeControllers()
                            .stream()
                            .anyMatch(nc -> nc.getNode() != null && subNodeId.equals(nc.getNode().getId()));
                }
                secondRestartStatus = restartSubFirstAndAwaitOutcome(finalSubTaskId);
                if (TaskDto.STATUS_RUNNING.equals(secondRestartStatus)) {
                    SnapshotOrderController secondCtrl = SnapshotOrderService.getInstance().getController(finalSubTaskId);
                    if (secondCtrl != null && !secondCtrl.getSnapshotOrderList().isEmpty()) {
                        secondRestartKeepsSubTableFirst = secondCtrl.getSnapshotOrderList().get(0).getNodeControllers()
                                .stream()
                                .anyMatch(nc -> nc.getNode() != null && subNodeId.equals(nc.getNode().getId()));
                    }
                }
            }

            boolean observedFirstSubOrder = firstRestartKeepsSubTableFirst;
            String observedSecondStatus = secondRestartStatus;
            boolean observedSecondSubOrder = secondRestartKeepsSubTableFirst;
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#127/ENG-DEF-64",
                    "SnapshotOrderController#create:61-63 丢弃 mergeTableNode 致 SUB_TABLE_FIRST_MERGE_MODE 首次 flush() 误存 MAIN_TABLE_FIRST_MERGE_MODE，无重置重启报 21009/21001 且恢复后存在二次反转风险",
                    "ENG-DEF-64 SUB_TABLE_FIRST",
                    () -> assertAll(
                            () -> assertEquals(TaskDto.STATUS_RUNNING, firstRestartStatus,
                                    "ENG-DEF-64 SUB_TABLE_FIRST: 首次无重置重启必须成功进入 running，实际=" + firstRestartStatus),
                            () -> assertTrue(observedFirstSubOrder,
                                    "ENG-DEF-64 SUB_TABLE_FIRST: 首次无重置重启后首层必须仍为子表 " + subNodeId + "，不得发生奇数次顺序反转"),
                            () -> assertEquals(TaskDto.STATUS_RUNNING, observedSecondStatus,
                                    "ENG-DEF-64 SUB_TABLE_FIRST: 二次无重置重启必须仍成功进入 running，实际=" + observedSecondStatus),
                            () -> assertTrue(observedSecondSubOrder,
                                    "ENG-DEF-64 SUB_TABLE_FIRST: 二次无重置重启后首层必须仍为子表 " + subNodeId + "，不得发生偶数次顺序反转")
                    ));
        } finally {
            aspectManager.unregisterAspectObserver(SnapshotReadTableBeginAspect.class, beginObs);
            try {
                harness.stopIfRunning(subTaskId);
            } finally {
                cleanupPgToMongoOnly(subTaskId, subFirstPair, tgtColl, mainTable, subTable);
            }
        }
    }

    private String restartSubFirstAndAwaitOutcome(String taskId) {
        long cdcStartLogsBeforeRestart = harness.tm().getMonitoringLogs(taskId).stream()
                .filter(m -> String.valueOf(m).contains("Starting incremental sync using database log parser"))
                .count();
        harness.stopCleanly(taskId);
        harness.runtime().resubmitExistingTask(taskId);
        ItAwait.awaitUntil(Duration.ofSeconds(90), Duration.ofMillis(300), () -> {
            String st = harness.runtime().getTaskStatus(taskId);
            if (TaskDto.STATUS_ERROR.equals(st) || "runError".equals(st)) {
                return true;
            }
            if (TaskDto.STATUS_RUNNING.equals(st)) {
                long cdcStartLogsNow = harness.tm().getMonitoringLogs(taskId).stream()
                        .filter(m -> String.valueOf(m).contains("Starting incremental sync using database log parser"))
                        .count();
                return cdcStartLogsNow > cdcStartLogsBeforeRestart;
            }
            return false;
        }, "等待 SUB_TABLE_FIRST_MERGE_MODE 无重置重启进入 error/runError 或真正进入 CDC");
        return harness.runtime().getTaskStatus(taskId);
    }

    private static void seedTwoLevelMergeSourceTables(
            EngineFeatureHarness.DbPair pair, String mainTable, String subTable) throws Exception {
        pair.sourceJdbc().execute("CREATE TABLE \"" + mainTable + "\" (id INT PRIMARY KEY, main_name VARCHAR(64))");
        pair.sourceJdbc().execute("CREATE TABLE \"" + subTable + "\" (id INT PRIMARY KEY, sub_val VARCHAR(64))");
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
        subProp.setMergeType(MergeTableProperties.MergeType.updateWrite);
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

    private static EngineFeatureHarness.DbPair newPgToMongoPair(String prefix) {
        EngineFeatureHarness.DbPair pair = harness.postgresToMongo(prefix);
        pair.sourceSpec().config.put("logPluginName", "pgoutput");
        pair.sourceSpec().config.put("fileLog", false);
        return pair;
    }

    private static void stopAndCleanupPgToMongo(
            String taskId, EngineFeatureHarness.DbPair pair, String targetCollection, String... sourceTables) {
        try {
            harness.stopCleanly(taskId);
        } finally {
            cleanupPgToMongoOnly(taskId, pair, targetCollection, sourceTables);
        }
    }

    private static void cleanupPgToMongoOnly(
            String taskId, EngineFeatureHarness.DbPair pair, String targetCollection, String... sourceTables) {
        for (String t : sourceTables) {
            pair.sourceJdbc().dropTableIfExists(t);
        }
        if (pair.targetMongo() != null && targetCollection != null) {
            pair.targetMongo().dropCollection(targetCollection);
        }
        EngineFeatureHarness.cleanupPgReplicationSlotsForTask(pair.sourceJdbc(), harness.tm(), taskId);
    }

    private static void stopAndCleanupPg(String taskId, EngineFeatureHarness.DbPair pair, String... tables) {
        try {
            harness.stopCleanly(taskId);
        } finally {
            cleanupPgOnly(taskId, pair, tables);
        }
    }

    private static void cleanupPgOnly(String taskId, EngineFeatureHarness.DbPair pair, String... tables) {
        for (String t : tables) {
            pair.sourceJdbc().dropTableIfExists(t);
            pair.targetJdbc().dropTableIfExists(t);
        }
        EngineFeatureHarness.cleanupPgReplicationSlotsForTask(pair.sourceJdbc(), harness.tm(), taskId);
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
