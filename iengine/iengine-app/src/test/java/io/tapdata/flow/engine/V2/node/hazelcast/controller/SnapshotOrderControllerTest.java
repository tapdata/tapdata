package io.tapdata.flow.engine.V2.node.hazelcast.controller;

import com.tapdata.constant.BeanUtil;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.entity.utils.ObjectSerializable;
import io.tapdata.flow.engine.V2.util.GraphUtil;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.observable.logging.ObsLoggerFactory;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;

import java.util.*;

import static org.mockito.Mockito.*;

public class SnapshotOrderControllerTest {

    @Test
    void test_recursiveBuildSnapshotOrderListByMergeNode(){
        MergeTableProperties mergeTableProperties = new MergeTableProperties();
        mergeTableProperties.setId("test");
        List<MergeTableProperties> mergeTablePropertiesList = Arrays.asList(mergeTableProperties);
        MergeTableNode mergeNode = mock(MergeTableNode.class);
        when(mergeNode.predecessors()).thenReturn(new ArrayList<>());
        try(MockedStatic<GraphUtil> graphUtilMockedStatic = mockStatic(GraphUtil.class)){
            List<Node<?>> sourceTableNodes = new ArrayList<>();
            TableNode tableNode = new TableNode();
            tableNode.setDisabled(false);
            sourceTableNodes.add(tableNode);

            graphUtilMockedStatic.when(() -> GraphUtil.predecessors(any(), any(),any())).thenReturn(sourceTableNodes);
            List<NodeControlLayer> nodeControlLayers = new ArrayList<>();
            SnapshotOrderController.recursiveBuildSnapshotOrderListByMergeNode(mergeTablePropertiesList,nodeControlLayers, mergeNode,0);
            Assertions.assertEquals(1,nodeControlLayers.size());
        }
    }
    @Test
    void test_recursiveBuildSnapshotOrderListByMergeNode_when_disabled(){
        MergeTableProperties mergeTableProperties = new MergeTableProperties();
        mergeTableProperties.setId("test");
        List<MergeTableProperties> mergeTablePropertiesList = Arrays.asList(mergeTableProperties);
        MergeTableNode mergeNode = mock(MergeTableNode.class);
        when(mergeNode.predecessors()).thenReturn(new ArrayList<>());
        try(MockedStatic<GraphUtil> graphUtilMockedStatic = mockStatic(GraphUtil.class)){
            List<Node<?>> sourceTableNodes = new ArrayList<>();
            TableNode tableNode = new TableNode();
            Map<String,Object> attr = new HashMap<>();
            attr.put("disabled",true);
            tableNode.setAttrs(attr);
            sourceTableNodes.add(tableNode);
            graphUtilMockedStatic.when(() -> GraphUtil.predecessors(any(), any(),any())).thenReturn(sourceTableNodes);
            List<NodeControlLayer> nodeControlLayers = new ArrayList<>();
            SnapshotOrderController.recursiveBuildSnapshotOrderListByMergeNode(mergeTablePropertiesList,nodeControlLayers, mergeNode,0);
            Assertions.assertEquals(0,nodeControlLayers.size());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void test_flush_writesMergeModeAndTrustedFlag() {
        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId());
        DAG dag = mock(DAG.class);
        MergeTableNode mergeNode = new MergeTableNode();
        mergeNode.setId("merge-1");
        mergeNode.setMergeMode(MergeTableNode.SUB_TABLE_FIRST_MERGE_MODE);
        when(dag.getNodes()).thenReturn(Collections.singletonList(mergeNode));
        taskDto.setDag(dag);

        TableNode subNode = new TableNode();
        subNode.setId("sub-1");
        List<NodeControlLayer> layers = Collections.singletonList(
                new NodeControlLayer(Collections.singletonList(new NodeController(subNode))));

        ClientMongoOperator mongoOperator = mock(ClientMongoOperator.class);
        ObsLoggerFactory loggerFactory = mock(ObsLoggerFactory.class);
        when(loggerFactory.getObsLogger(any(TaskDto.class))).thenReturn(mock(ObsLogger.class));
        ObjectSerializable serializer = mock(ObjectSerializable.class);
        ArgumentCaptor<Object> payloadCaptor = ArgumentCaptor.forClass(Object.class);
        when(serializer.fromObject(payloadCaptor.capture())).thenReturn(new byte[]{1, 2, 3});

        try (MockedStatic<BeanUtil> beanUtil = mockStatic(BeanUtil.class);
             MockedStatic<ObsLoggerFactory> obsFactory = mockStatic(ObsLoggerFactory.class);
             MockedStatic<InstanceFactory> instanceFactory = mockStatic(InstanceFactory.class)) {
            beanUtil.when(() -> BeanUtil.getBean(ClientMongoOperator.class)).thenReturn(mongoOperator);
            obsFactory.when(ObsLoggerFactory::getInstance).thenReturn(loggerFactory);
            instanceFactory.when(() -> InstanceFactory.instance(ObjectSerializable.class)).thenReturn(serializer);

            SnapshotOrderController controller = SnapshotOrderController.create(taskDto, layers);
            controller.flush();

            verify(mongoOperator).update(any(Query.class), any(Update.class), eq(ConnectorConstant.TASK_COLLECTION));
            Map<String, Object> serializedMap = (Map<String, Object>) payloadCaptor.getValue();
            Assertions.assertEquals(MergeTableNode.SUB_TABLE_FIRST_MERGE_MODE, serializedMap.get(SnapshotOrderService.MERGE_MODE_KEY));
            Assertions.assertEquals(Boolean.TRUE, serializedMap.get(SnapshotOrderService.MERGE_MODE_TRUSTED_KEY));
            Assertions.assertSame(layers, serializedMap.get(SnapshotOrderService.SNAPSHOT_ORDER_LIST_KEY));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void test_flush_normalizesBlankMergeModeAndSetsTrustedFlag() {
        for (String blankMode : Arrays.asList("", "   ", null)) {
            TaskDto taskDto = new TaskDto();
            taskDto.setId(new ObjectId());
            DAG dag = mock(DAG.class);
            MergeTableNode mergeNode = new MergeTableNode();
            mergeNode.setId("merge-1");
            mergeNode.setMergeMode(blankMode);
            when(dag.getNodes()).thenReturn(Collections.singletonList(mergeNode));
            taskDto.setDag(dag);

            TableNode mainNode = new TableNode();
            mainNode.setId("main-1");
            List<NodeControlLayer> layers = Collections.singletonList(
                    new NodeControlLayer(Collections.singletonList(new NodeController(mainNode))));

            ClientMongoOperator mongoOperator = mock(ClientMongoOperator.class);
            ObsLoggerFactory loggerFactory = mock(ObsLoggerFactory.class);
            when(loggerFactory.getObsLogger(any(TaskDto.class))).thenReturn(mock(ObsLogger.class));
            ObjectSerializable serializer = mock(ObjectSerializable.class);
            ArgumentCaptor<Object> payloadCaptor = ArgumentCaptor.forClass(Object.class);
            when(serializer.fromObject(payloadCaptor.capture())).thenReturn(new byte[]{1, 2, 3});

            try (MockedStatic<BeanUtil> beanUtil = mockStatic(BeanUtil.class);
                 MockedStatic<ObsLoggerFactory> obsFactory = mockStatic(ObsLoggerFactory.class);
                 MockedStatic<InstanceFactory> instanceFactory = mockStatic(InstanceFactory.class)) {
                beanUtil.when(() -> BeanUtil.getBean(ClientMongoOperator.class)).thenReturn(mongoOperator);
                obsFactory.when(ObsLoggerFactory::getInstance).thenReturn(loggerFactory);
                instanceFactory.when(() -> InstanceFactory.instance(ObjectSerializable.class)).thenReturn(serializer);

                SnapshotOrderController controller = SnapshotOrderController.create(taskDto, layers);
                controller.flush();

                Map<String, Object> serializedMap = (Map<String, Object>) payloadCaptor.getValue();
                Assertions.assertEquals(MergeTableNode.MAIN_TABLE_FIRST_MERGE_MODE, serializedMap.get(SnapshotOrderService.MERGE_MODE_KEY));
                Assertions.assertEquals(Boolean.TRUE, serializedMap.get(SnapshotOrderService.MERGE_MODE_TRUSTED_KEY));
            }
        }
    }

    @Test
    void test_finish_skipsAlreadyFinishedMiddleLayerAndWakesThirdLayer() {
        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId());
        DAG dag = mock(DAG.class);
        when(dag.getNodes()).thenReturn(Collections.emptyList());
        taskDto.setDag(dag);

        TableNode n1 = new TableNode();
        n1.setId("n1");
        n1.setName("n1");
        TableNode n2 = new TableNode();
        n2.setId("n2");
        n2.setName("n2");
        TableNode n3a = new TableNode();
        n3a.setId("n3a");
        n3a.setName("n3a");
        TableNode n3b = new TableNode();
        n3b.setId("n3b");
        n3b.setName("n3b");

        NodeController c1 = new NodeController(n1);
        c1.running();
        NodeController c2 = new NodeController(n2);
        c2.finish();
        NodeController c3a = new NodeController(n3a);
        c3a.waitRun();
        NodeController c3b = new NodeController(n3b);
        c3b.finish();

        NodeControlLayer layer1 = new NodeControlLayer(Collections.singletonList(c1));
        NodeControlLayer layer2 = new NodeControlLayer(Collections.singletonList(c2));
        NodeControlLayer layer3 = new NodeControlLayer(Arrays.asList(c3a, c3b));
        List<NodeControlLayer> layers = Arrays.asList(layer1, layer2, layer3);

        ObsLoggerFactory loggerFactory = mock(ObsLoggerFactory.class);
        when(loggerFactory.getObsLogger(any(TaskDto.class))).thenReturn(mock(ObsLogger.class));

        try (MockedStatic<BeanUtil> beanUtil = mockStatic(BeanUtil.class);
             MockedStatic<ObsLoggerFactory> obsFactory = mockStatic(ObsLoggerFactory.class)) {
            beanUtil.when(() -> BeanUtil.getBean(ClientMongoOperator.class)).thenReturn(null);
            obsFactory.when(ObsLoggerFactory::getInstance).thenReturn(loggerFactory);

            SnapshotOrderController controller = SnapshotOrderController.create(taskDto, layers);
            controller.finish(n1);

            Assertions.assertEquals(NodeController.FINISH, c1.getStatus().get());
            Assertions.assertTrue(layer1.getFinish().get());
            Assertions.assertEquals(NodeController.FINISH, c2.getStatus().get());
            Assertions.assertTrue(layer2.getFinish().get());
            Assertions.assertEquals(NodeController.RUNNING, c3a.getStatus().get());
            Assertions.assertEquals(NodeController.FINISH, c3b.getStatus().get());
            Assertions.assertFalse(layer3.getFinish().get());
        }
    }
}
