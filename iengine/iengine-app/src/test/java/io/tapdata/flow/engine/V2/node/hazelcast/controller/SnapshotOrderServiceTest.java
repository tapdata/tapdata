package io.tapdata.flow.engine.V2.node.hazelcast.controller;

import com.tapdata.constant.BeanUtil;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.entity.utils.ObjectSerializable;
import io.tapdata.exception.TapCodeException;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.observable.logging.ObsLoggerFactory;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.tapdata.tm.commons.dag.process.MergeTableNode.MAIN_TABLE_FIRST_MERGE_MODE;
import static com.tapdata.tm.commons.dag.process.MergeTableNode.SUB_TABLE_FIRST_MERGE_MODE;
import static io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderService.MERGE_MODE_KEY;
import static io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderService.MERGE_MODE_TRUSTED_KEY;
import static io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderService.SNAPSHOT_ORDER_LIST_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

public class SnapshotOrderServiceTest {
    SnapshotOrderService snapshotOrderService;
    @BeforeEach
    void setup() {
        snapshotOrderService = new SnapshotOrderService();
    }
    @Test
    void addControllerTest_SNAPSHOT_ORDER_LIST_FORMAT_ERROR() {
        TaskDto taskDto = new TaskDto();
        taskDto.setId(mock(ObjectId.class));
        Map<String, Object> attrs = new HashMap<>();
        attrs.put(SNAPSHOT_ORDER_LIST_KEY, new HashMap<>());
        taskDto.setAttrs(attrs);
        TapCodeException exception = assertThrows(TapCodeException.class, () -> snapshotOrderService.addController(taskDto));
        assertEquals(SnapshotOrderControllerExCode_21.SNAPSHOT_ORDER_LIST_FORMAT_ERROR, exception.getCode());

    }
    @Test
    void handleSnapshotOrderMode_CANNOT_CHANGE_MERGE_MODE_WITH_OUT_RESET() {
        TaskDto taskDto = mock(TaskDto.class);
        DAG dag = mock(DAG.class);
        when(taskDto.getDag()).thenReturn(dag);
        java.util.List<Node> nodes = new ArrayList<>();
        MergeTableNode mergeTableNode = mock(MergeTableNode.class);
        when(mergeTableNode.getMergeMode()).thenReturn(MAIN_TABLE_FIRST_MERGE_MODE);
        nodes.add(mergeTableNode);
        when(dag.getNodes()).thenReturn(nodes);
        String oldMergeMode = SUB_TABLE_FIRST_MERGE_MODE;
        List<NodeControlLayer> snapshotOrderList = new ArrayList();
        TapCodeException exception = assertThrows(TapCodeException.class, () -> snapshotOrderService.handleSnapshotOrderMode(taskDto, oldMergeMode, snapshotOrderList));
        assertEquals(SnapshotOrderControllerExCode_21.CANNOT_CHANGE_MERGE_MODE_WITH_OUT_RESET, exception.getCode());
    }

    @Test
    void addController_legacyUntrustedSubTableFirstSnapshotRecoversWithoutResetAndPreservesOrderAndProgress() {
        TaskDto taskDto = buildTwoLevelMergeTask(SUB_TABLE_FIRST_MERGE_MODE);
        NodeController subCtrl = new NodeController(stubNode("sub-node"));
        subCtrl.finish();
        NodeController mainCtrl = new NodeController(stubNode("main-node"));
        mainCtrl.waitRun();
        List<NodeControlLayer> legacyLayers = new ArrayList<>(Arrays.asList(
                new NodeControlLayer(Collections.singletonList(subCtrl)),
                new NodeControlLayer(Collections.singletonList(mainCtrl))
        ));

        Map<String, Object> legacyPersisted = new HashMap<>();
        legacyPersisted.put(MERGE_MODE_KEY, MAIN_TABLE_FIRST_MERGE_MODE);
        legacyPersisted.put(SNAPSHOT_ORDER_LIST_KEY, legacyLayers);

        SnapshotOrderController controller = restoreWithPersistedMap(taskDto, legacyPersisted);
        List<NodeControlLayer> restored = controller.getSnapshotOrderList();
        assertEquals(2, restored.size());
        assertEquals("sub-node", restored.get(0).getNodeControllers().get(0).getNode().getId());
        assertEquals(NodeController.FINISH, restored.get(0).getNodeControllers().get(0).getStatus().get());
        assertTrue(restored.get(0).getFinish().get());
        assertEquals("main-node", restored.get(1).getNodeControllers().get(0).getNode().getId());
        assertEquals(NodeController.RUNNING, restored.get(1).getNodeControllers().get(0).getStatus().get());
        assertFalse(restored.get(1).getFinish().get());
    }

    @Test
    void addController_legacyUntrustedInvertedSnapshotReordersToSubTableFirstAndPreservesProgress() {
        TaskDto taskDto = buildTwoLevelMergeTask(SUB_TABLE_FIRST_MERGE_MODE);
        NodeController mainCtrl = new NodeController(stubNode("main-node"));
        mainCtrl.finish();
        NodeController subCtrl = new NodeController(stubNode("sub-node"));
        subCtrl.waitRun();
        List<NodeControlLayer> invertedLayers = new ArrayList<>(Arrays.asList(
                new NodeControlLayer(Collections.singletonList(mainCtrl)),
                new NodeControlLayer(Collections.singletonList(subCtrl))
        ));

        Map<String, Object> legacyPersisted = new HashMap<>();
        legacyPersisted.put(MERGE_MODE_KEY, MAIN_TABLE_FIRST_MERGE_MODE);
        legacyPersisted.put(SNAPSHOT_ORDER_LIST_KEY, invertedLayers);

        SnapshotOrderController controller = restoreWithPersistedMap(taskDto, legacyPersisted);
        List<NodeControlLayer> restored = controller.getSnapshotOrderList();
        assertEquals(2, restored.size());
        assertEquals("sub-node", restored.get(0).getNodeControllers().get(0).getNode().getId());
        assertEquals("main-node", restored.get(1).getNodeControllers().get(0).getNode().getId());
        assertEquals(NodeController.FINISH, restored.get(1).getNodeControllers().get(0).getStatus().get());
    }

    @Test
    void addController_trustedMainToSubChangeStillThrowsWithoutReset() {
        TaskDto taskDto = buildTwoLevelMergeTask(SUB_TABLE_FIRST_MERGE_MODE);
        List<NodeControlLayer> persistedLayers = new ArrayList<>(Arrays.asList(
                new NodeControlLayer(Collections.singletonList(new NodeController(stubNode("main-node")))),
                new NodeControlLayer(Collections.singletonList(new NodeController(stubNode("sub-node"))))
        ));
        Map<String, Object> trustedPersisted = new HashMap<>();
        trustedPersisted.put(MERGE_MODE_KEY, MAIN_TABLE_FIRST_MERGE_MODE);
        trustedPersisted.put(MERGE_MODE_TRUSTED_KEY, Boolean.TRUE);
        trustedPersisted.put(SNAPSHOT_ORDER_LIST_KEY, persistedLayers);

        TapCodeException ex = assertThrows(TapCodeException.class,
                () -> restoreWithPersistedMap(taskDto, trustedPersisted));
        assertEquals(SnapshotOrderControllerExCode_21.CANNOT_CHANGE_MERGE_MODE_WITH_OUT_RESET, ex.getCode());
    }

    @Test
    void addController_legacySubToMainChangeStillThrowsWithoutReset() {
        TaskDto taskDto = buildTwoLevelMergeTask(MAIN_TABLE_FIRST_MERGE_MODE);
        List<NodeControlLayer> persistedLayers = new ArrayList<>(Arrays.asList(
                new NodeControlLayer(Collections.singletonList(new NodeController(stubNode("sub-node")))),
                new NodeControlLayer(Collections.singletonList(new NodeController(stubNode("main-node"))))
        ));
        Map<String, Object> legacySubPersisted = new HashMap<>();
        legacySubPersisted.put(MERGE_MODE_KEY, SUB_TABLE_FIRST_MERGE_MODE);
        legacySubPersisted.put(SNAPSHOT_ORDER_LIST_KEY, persistedLayers);

        TapCodeException ex = assertThrows(TapCodeException.class,
                () -> restoreWithPersistedMap(taskDto, legacySubPersisted));
        assertEquals(SnapshotOrderControllerExCode_21.CANNOT_CHANGE_MERGE_MODE_WITH_OUT_RESET, ex.getCode());
    }

    @Test
    void addController_blankMergeModeFlushedAndRestartedWithoutResetSucceeds() {
        for (String blankMode : Arrays.asList("", "   ")) {
            TaskDto taskDto = buildTwoLevelMergeTask(blankMode);
            List<NodeControlLayer> persistedLayers = new ArrayList<>(Arrays.asList(
                    new NodeControlLayer(Collections.singletonList(new NodeController(stubNode("main-node")))),
                    new NodeControlLayer(Collections.singletonList(new NodeController(stubNode("sub-node"))))
            ));
            Map<String, Object> trustedPersisted = new HashMap<>();
            trustedPersisted.put(MERGE_MODE_KEY, SnapshotOrderService.normalizeMergeMode(blankMode));
            trustedPersisted.put(MERGE_MODE_TRUSTED_KEY, Boolean.TRUE);
            trustedPersisted.put(SNAPSHOT_ORDER_LIST_KEY, persistedLayers);

            SnapshotOrderController controller = restoreWithPersistedMap(taskDto, trustedPersisted);
            assertEquals("main-node", controller.getSnapshotOrderList().get(0).getNodeControllers().get(0).getNode().getId());
            assertEquals(NodeController.RUNNING, controller.getSnapshotOrderList().get(0).getNodeControllers().get(0).getStatus().get());

            Map<String, Object> rawBlankTrusted = new HashMap<>();
            rawBlankTrusted.put(MERGE_MODE_KEY, blankMode);
            rawBlankTrusted.put(MERGE_MODE_TRUSTED_KEY, Boolean.TRUE);
            rawBlankTrusted.put(SNAPSHOT_ORDER_LIST_KEY, new ArrayList<>(Arrays.asList(
                    new NodeControlLayer(Collections.singletonList(new NodeController(stubNode("main-node")))),
                    new NodeControlLayer(Collections.singletonList(new NodeController(stubNode("sub-node"))))
            )));
            SnapshotOrderController compatController = restoreWithPersistedMap(buildTwoLevelMergeTask(blankMode), rawBlankTrusted);
            assertEquals("main-node", compatController.getSnapshotOrderList().get(0).getNodeControllers().get(0).getNode().getId());
        }
    }

    @Test
    void addController_threeLayerLegacyInvertedProgressResetsMiddleLayerToWaitRunAndKeepsMainFinished() {
        TaskDto taskDto = buildThreeLevelMergeTask(SUB_TABLE_FIRST_MERGE_MODE);
        NodeController mainCtrl = new NodeController(stubNode("main-node"));
        mainCtrl.finish();
        NodeController midCtrl = new NodeController(stubNode("mid-node"));
        midCtrl.running();
        NodeController leafCtrl = new NodeController(stubNode("leaf-node"));
        leafCtrl.waitRun();
        List<NodeControlLayer> invertedLayers = new ArrayList<>(Arrays.asList(
                new NodeControlLayer(Collections.singletonList(mainCtrl)),
                new NodeControlLayer(Collections.singletonList(midCtrl)),
                new NodeControlLayer(Collections.singletonList(leafCtrl))
        ));

        Map<String, Object> legacyPersisted = new HashMap<>();
        legacyPersisted.put(MERGE_MODE_KEY, MAIN_TABLE_FIRST_MERGE_MODE);
        legacyPersisted.put(SNAPSHOT_ORDER_LIST_KEY, invertedLayers);

        SnapshotOrderController controller = restoreWithPersistedMap(taskDto, legacyPersisted);
        List<NodeControlLayer> restored = controller.getSnapshotOrderList();
        assertEquals(3, restored.size());
        assertEquals("leaf-node", restored.get(0).getNodeControllers().get(0).getNode().getId());
        assertEquals(NodeController.RUNNING, restored.get(0).getNodeControllers().get(0).getStatus().get());
        assertFalse(restored.get(0).getFinish().get());

        assertEquals("mid-node", restored.get(1).getNodeControllers().get(0).getNode().getId());
        assertEquals(NodeController.WAIT_RUN, restored.get(1).getNodeControllers().get(0).getStatus().get());
        assertFalse(restored.get(1).getFinish().get());

        assertEquals("main-node", restored.get(2).getNodeControllers().get(0).getNode().getId());
        assertEquals(NodeController.FINISH, restored.get(2).getNodeControllers().get(0).getStatus().get());
        assertTrue(restored.get(2).getFinish().get());
    }

    @Test
    void addController_firstLayerAlreadyFinishedKeepsFinishedAndActivatesSecondLayer() {
        TaskDto taskDto = buildThreeLevelMergeTask(MAIN_TABLE_FIRST_MERGE_MODE);
        NodeController mainCtrl = new NodeController(stubNode("main-node"));
        mainCtrl.finish();
        NodeController midCtrl = new NodeController(stubNode("mid-node"));
        midCtrl.waitRun();
        NodeController leafCtrl = new NodeController(stubNode("leaf-node"));
        leafCtrl.running();

        List<NodeControlLayer> persistedLayers = new ArrayList<>(Arrays.asList(
                new NodeControlLayer(Collections.singletonList(mainCtrl)),
                new NodeControlLayer(Collections.singletonList(midCtrl)),
                new NodeControlLayer(Collections.singletonList(leafCtrl))
        ));

        Map<String, Object> persisted = new HashMap<>();
        persisted.put(MERGE_MODE_KEY, MAIN_TABLE_FIRST_MERGE_MODE);
        persisted.put(MERGE_MODE_TRUSTED_KEY, Boolean.TRUE);
        persisted.put(SNAPSHOT_ORDER_LIST_KEY, persistedLayers);

        SnapshotOrderController controller = restoreWithPersistedMap(taskDto, persisted);
        List<NodeControlLayer> restored = controller.getSnapshotOrderList();
        assertEquals(NodeController.FINISH, restored.get(0).getNodeControllers().get(0).getStatus().get());
        assertTrue(restored.get(0).getFinish().get());
        assertEquals(NodeController.RUNNING, restored.get(1).getNodeControllers().get(0).getStatus().get());
        assertFalse(restored.get(1).getFinish().get());
        assertEquals(NodeController.WAIT_RUN, restored.get(2).getNodeControllers().get(0).getStatus().get());
        assertFalse(restored.get(2).getFinish().get());
    }

    @Test
    void untrustedLegacyBlankMergeModeStillRejectsSwitchToSubFirst() {
        TaskDto taskDto = buildTwoLevelMergeTask(SUB_TABLE_FIRST_MERGE_MODE);
        List<NodeControlLayer> persistedLayers = new ArrayList<>(Arrays.asList(
                new NodeControlLayer(Collections.singletonList(new NodeController(stubNode("main-node")))),
                new NodeControlLayer(Collections.singletonList(new NodeController(stubNode("sub-node"))))
        ));
        Map<String, Object> persisted = new HashMap<>();
        persisted.put(MERGE_MODE_KEY, "");
        persisted.put(SNAPSHOT_ORDER_LIST_KEY, persistedLayers);

        TapCodeException ex = assertThrows(TapCodeException.class, () -> restoreWithPersistedMap(taskDto, persisted));
        assertEquals(SnapshotOrderControllerExCode_21.CANNOT_CHANGE_MERGE_MODE_WITH_OUT_RESET, ex.getCode());
    }

    private SnapshotOrderController restoreWithPersistedMap(TaskDto taskDto, Map<String, Object> persistedMap) {
        byte[] dummyBytes = new byte[]{1};
        Map<String, Object> attrs = new HashMap<>();
        attrs.put(SNAPSHOT_ORDER_LIST_KEY, dummyBytes);
        taskDto.setAttrs(attrs);

        ObjectSerializable serializer = mock(ObjectSerializable.class);
        when(serializer.toObject(dummyBytes)).thenReturn(persistedMap);
        ObsLoggerFactory loggerFactory = mock(ObsLoggerFactory.class);
        when(loggerFactory.getObsLogger(any(TaskDto.class))).thenReturn(mock(ObsLogger.class));

        try (MockedStatic<InstanceFactory> instanceFactory = mockStatic(InstanceFactory.class);
             MockedStatic<BeanUtil> beanUtil = mockStatic(BeanUtil.class);
             MockedStatic<ObsLoggerFactory> obsFactory = mockStatic(ObsLoggerFactory.class)) {
            instanceFactory.when(() -> InstanceFactory.instance(ObjectSerializable.class)).thenReturn(serializer);
            beanUtil.when(() -> BeanUtil.getBean(any(Class.class))).thenReturn(null);
            obsFactory.when(ObsLoggerFactory::getInstance).thenReturn(loggerFactory);
            return snapshotOrderService.addController(taskDto);
        }
    }

    private static TableNode stubNode(String id) {
        TableNode node = new TableNode();
        node.setId(id);
        return node;
    }

    private static TaskDto buildTwoLevelMergeTask(String mergeMode) {
        TableNode mainNode = new TableNode();
        mainNode.setId("main-node");
        mainNode.setName("main_tbl");
        mainNode.setTableName("main_tbl");

        TableNode subNode = new TableNode();
        subNode.setId("sub-node");
        subNode.setName("sub_tbl");
        subNode.setTableName("sub_tbl");

        MergeTableProperties subProp = new MergeTableProperties();
        subProp.setId("sub-node");
        subProp.setTableName("sub_tbl");
        MergeTableProperties mainProp = new MergeTableProperties();
        mainProp.setId("main-node");
        mainProp.setTableName("main_tbl");
        mainProp.setChildren(Collections.singletonList(subProp));

        MergeTableNode mergeNode = new MergeTableNode();
        mergeNode.setId("merge-node");
        mergeNode.setMergeMode(mergeMode);
        mergeNode.setMergeProperties(Collections.singletonList(mainProp));

        TableNode targetNode = new TableNode();
        targetNode.setId("target-node");
        targetNode.setTableName("target_tbl");

        Dag rawDag = new Dag();
        rawDag.setNodes(Arrays.asList(mainNode, subNode, mergeNode, targetNode));
        rawDag.setEdges(Arrays.asList(
                new Edge("main-node", "merge-node"),
                new Edge("sub-node", "merge-node"),
                new Edge("merge-node", "target-node")
        ));

        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId());
        taskDto.setDag(DAG.build(rawDag));
        return taskDto;
    }

    private static TaskDto buildThreeLevelMergeTask(String mergeMode) {
        TableNode mainNode = new TableNode();
        mainNode.setId("main-node");
        mainNode.setName("main_tbl");
        mainNode.setTableName("main_tbl");

        TableNode midNode = new TableNode();
        midNode.setId("mid-node");
        midNode.setName("mid_tbl");
        midNode.setTableName("mid_tbl");

        TableNode leafNode = new TableNode();
        leafNode.setId("leaf-node");
        leafNode.setName("leaf_tbl");
        leafNode.setTableName("leaf_tbl");

        MergeTableProperties leafProp = new MergeTableProperties();
        leafProp.setId("leaf-node");
        leafProp.setTableName("leaf_tbl");

        MergeTableProperties midProp = new MergeTableProperties();
        midProp.setId("mid-node");
        midProp.setTableName("mid_tbl");
        midProp.setChildren(Collections.singletonList(leafProp));

        MergeTableProperties mainProp = new MergeTableProperties();
        mainProp.setId("main-node");
        mainProp.setTableName("main_tbl");
        mainProp.setChildren(Collections.singletonList(midProp));

        MergeTableNode mergeNode = new MergeTableNode();
        mergeNode.setId("merge-node");
        mergeNode.setMergeMode(mergeMode);
        mergeNode.setMergeProperties(Collections.singletonList(mainProp));

        TableNode targetNode = new TableNode();
        targetNode.setId("target-node");
        targetNode.setTableName("target_tbl");

        Dag rawDag = new Dag();
        rawDag.setNodes(Arrays.asList(mainNode, midNode, leafNode, mergeNode, targetNode));
        rawDag.setEdges(Arrays.asList(
                new Edge("main-node", "merge-node"),
                new Edge("mid-node", "merge-node"),
                new Edge("leaf-node", "merge-node"),
                new Edge("merge-node", "target-node")
        ));

        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId());
        taskDto.setDag(DAG.build(rawDag));
        return taskDto;
    }

}
