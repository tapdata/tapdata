package io.tapdata.flow.engine.V2.node.hazelcast.data.pdk;

import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SourceDdlConfigurationTest {
    @Test
    void sourceUsesTaskPolicyWithoutPersistingItInConnectorSettings() {
        HazelcastSourcePdkBaseNode source = mock(HazelcastSourcePdkBaseNode.class, CALLS_REAL_METHODS);
        TableNode table = new TableNode();
        DatabaseNode database = new DatabaseNode();
        TaskDto task = new TaskDto();
        Map<String, Object> settings = Collections.singletonMap("cdcSolution", "CT");
        table.setNodeConfig(settings);
        for (DDLConfiguration policy : DDLConfiguration.values()) {
            table.setDdlConfiguration(policy);
            database.setDdlConfiguration(policy);
            Map<String, Object> actual = source.generateNodeConfig(table, task);
            assertEquals(policy.name(), actual.get("ddlConfiguration"));
            assertEquals("CT", actual.get("cdcSolution"));
            assertEquals(policy.name(), source.generateNodeConfig(database, task).get("ddlConfiguration"));
        }
        assertFalse(settings.containsKey("ddlConfiguration"));
        table.setDdlConfiguration(null);
        table.setNodeConfig(Collections.singletonMap("ddlConfiguration", "FILTER"));
        assertFalse(source.generateNodeConfig(table, task).containsKey("ddlConfiguration"));
    }
}
