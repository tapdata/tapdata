package io.tapdata.flow.engine.V2.node.hazelcast.data.pdk;

import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.exception.TapCodeException;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Collections;
import java.util.HashMap;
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
        Map<String, Object> expected = Collections.singletonMap("cdcSolution", "CT");
        Map<String, Object> settings = new HashMap<>(expected);
        table.setNodeConfig(settings);
        for (DDLConfiguration policy : DDLConfiguration.values()) {
            table.setDdlConfiguration(policy);
            database.setDdlConfiguration(policy);
            Map<String, Object> actual = source.generateNodeConfig(table, task);
            assertNotSame(settings, actual);
            assertEquals(expected, settings);
            assertEquals(policy.name(), actual.get("ddlConfiguration"));
            assertEquals("CT", actual.get("cdcSolution"));
            assertEquals(policy.name(), source.generateNodeConfig(database, task).get("ddlConfiguration"));
        }
    }

    @Test
    void missingSourcePolicyUsesFilterEvenWithStaleConnectorSettings() {
        HazelcastSourcePdkBaseNode source = mock(HazelcastSourcePdkBaseNode.class, CALLS_REAL_METHODS);
        TableNode table = new TableNode();
        table.setDdlConfiguration(null);
        table.setNodeConfig(Collections.singletonMap("ddlConfiguration", "ERROR"));
        assertEquals("FILTER", source.generateNodeConfig(table, new TaskDto()).get("ddlConfiguration"));
        assertEquals("ERROR", table.getNodeConfig().get("ddlConfiguration"));
        DatabaseNode database = new DatabaseNode();
        database.setDdlConfiguration(null);
        assertEquals("FILTER", source.generateNodeConfig(database, new TaskDto()).get("ddlConfiguration"));
    }

    @Test
    void sourceAndTargetCanShareImmutableSettingsWithoutSharingRuntimeKeys() {
        HazelcastSourcePdkBaseNode source = mock(HazelcastSourcePdkBaseNode.class, CALLS_REAL_METHODS);
        HazelcastTargetPdkBaseNode target = mock(HazelcastTargetPdkBaseNode.class, CALLS_REAL_METHODS);
        TableNode table = new TableNode();
        table.setDdlConfiguration(DDLConfiguration.FILTER);
        Map<String, Object> settings = Collections.singletonMap("cdcSolution", "CT");
        table.setNodeConfig(settings);
        TaskDto task = new TaskDto();
        Map<String, Object> targetConfig = target.generateNodeConfig(table, task);
        Map<String, Object> sourceConfig = source.generateNodeConfig(table, task);
        assertNotSame(settings, targetConfig);
        assertNotSame(targetConfig, sourceConfig);
        assertEquals("CT", targetConfig.get("cdcSolution"));
        assertEquals("FILTER", sourceConfig.get("ddlConfiguration"));
        assertFalse(targetConfig.containsKey("ddlConfiguration"));
        assertEquals(Collections.singletonMap("cdcSolution", "CT"), table.getNodeConfig());
    }

    @Test
    void connectorAndEngineApplyTheSamePolicyToAddedColumns() {
        HazelcastSourcePdkDataNode source = mock(HazelcastSourcePdkDataNode.class, CALLS_REAL_METHODS);
        DataProcessorContext context = mock(DataProcessorContext.class);
        ReflectionTestUtils.setField(source, "dataProcessorContext", context);
        TableNode table = new TableNode();
        doReturn(table).when(context).getNode();
        table.setDisabledEvents(Collections.emptyList());
        for (DDLConfiguration policy : new DDLConfiguration[]{null, DDLConfiguration.FILTER,
                DDLConfiguration.SYNCHRONIZATION, DDLConfiguration.ERROR}) {
            table.setDdlConfiguration(policy);
            source.initDDLFilter();
            Object actual = source.generateNodeConfig(table, new TaskDto()).get("ddlConfiguration");
            assertEquals(policy == null ? "FILTER" : policy.name(), actual);
            TapNewFieldEvent event = new TapNewFieldEvent();
            if (policy == DDLConfiguration.ERROR) {
                assertThrows(TapCodeException.class, () -> source.ddlFilter.test(event));
            } else {
                assertEquals(policy == DDLConfiguration.SYNCHRONIZATION, source.ddlFilter.test(event));
            }
        }

        // The engine still applies per-event rules after resolving the task policy.
        table.setDdlConfiguration(DDLConfiguration.SYNCHRONIZATION);
        TapNewFieldEvent addedColumn = new TapNewFieldEvent();
        table.setDisabledEvents(Collections.singletonList(addedColumn.key()));
        source.initDDLFilter();
        assertFalse(source.ddlFilter.test(addedColumn));
        table.setDisabledEvents(null);
        source.initDDLFilter();
        assertFalse(source.ddlFilter.test(addedColumn));
    }
}
