package com.tapdata.tm.base.convert;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.MismatchedInputException;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.util.JsonUtil;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class NodeDeserializeTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void deserializesKnownNodesDirectlyWithoutGsonRoundTrip() throws Exception {
        String json = "{\"edges\":[],\"nodes\":["
                + "{\"id\":\"n1\",\"type\":\"table\",\"name\":\"orders\",\"connectionId\":\"conn-1\"},"
                + "{\"id\":\"n2\",\"type\":\"database\",\"name\":\"mysql-src\",\"connectionId\":\"conn-2\"}"
                + "]}";

        Dag dag = mapper.readValue(json, Dag.class);
        assertNotNull(dag);
        List<Node> nodes = dag.getNodes();
        assertNotNull(nodes);
        assertEquals(2, nodes.size());
        assertTrue(nodes.get(0) instanceof TableNode);
        assertEquals("n1", nodes.get(0).getId());
        assertEquals("orders", nodes.get(0).getName());
        assertTrue(nodes.get(1) instanceof DatabaseNode);
        assertEquals("n2", nodes.get(1).getId());
        assertEquals("mysql-src", nodes.get(1).getName());
    }

    @Test
    void skipsNullBlankAndUnknownTypes() throws Exception {
        String json = "{\"edges\":[],\"nodes\":["
                + "null,"
                + "{\"id\":\"n0\"},"
                + "{\"id\":\"n1\",\"type\":\"   \"},"
                + "{\"id\":\"n2\",\"type\":\"unknown_non_existent_node_type\"},"
                + "{\"id\":\"n3\",\"type\":\"table\",\"name\":\"valid\"}"
                + "]}";

        Dag dag = mapper.readValue(json, Dag.class);
        assertNotNull(dag.getNodes());
        assertEquals(1, dag.getNodes().size());
        assertEquals("n3", dag.getNodes().get(0).getId());
        assertEquals("valid", dag.getNodes().get(0).getName());
    }

    @Test
    void returnsNullWhenNodesFieldIsNull() throws Exception {
        Dag dag = mapper.readValue("{\"edges\":[],\"nodes\":null}", Dag.class);
        assertNotNull(dag);
        assertNull(dag.getNodes());
    }

    @Test
    void rejectsNonArrayNodes() {
        assertThrows(MismatchedInputException.class,
                () -> mapper.readValue("{\"edges\":[],\"nodes\":{\"id\":\"n1\"}}", Dag.class));
    }

    @Test
    void rejectsNonObjectNodeElement() {
        assertThrows(MismatchedInputException.class,
                () -> mapper.readValue("{\"edges\":[],\"nodes\":[\"not-an-object\"]}", Dag.class));
    }

    @Test
    void rejectsNonTextualNodeType() {
        assertThrows(MismatchedInputException.class,
                () -> mapper.readValue("{\"edges\":[],\"nodes\":[{\"id\":\"n1\",\"type\":123}]}", Dag.class));
    }

    @Test
    void treeToValueHandlesNullAndTypeMismatchSafely() throws Exception {
        assertNull(JsonUtil.treeToValue(null, TableNode.class));
        assertNull(JsonUtil.treeToValue(mapper.readTree("{\"id\":\"n1\"}"), null));
        assertNull(JsonUtil.treeToValue(mapper.readTree("\"not-an-object\""), TableNode.class));

        TableNode node = JsonUtil.treeToValue(mapper.readTree("{\"id\":\"n9\",\"type\":\"table\",\"name\":\"t9\"}"), TableNode.class);
        assertNotNull(node);
        assertEquals("n9", node.getId());
        assertEquals("t9", node.getName());
    }
}
