package com.tapdata.tm.task.service.impl.dagcheckstrategy;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.NoPrimaryKeyTableSelectType;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.task.entity.TaskDagCheckLog;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import java.util.LinkedList;
import java.util.List;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ModelProcessStrategyImplTest {
    @Test
    void expressionSelectionCountsTablesUsingTheKeyProjection() {
        MetadataInstancesService metadata = mock(MetadataInstancesService.class);
        ModelProcessStrategyImpl strategy = new ModelProcessStrategyImpl();
        strategy.setMetadataInstancesService(metadata);

        DatabaseNode source = new DatabaseNode();
        source.setConnectionId("source-1");
        source.setMigrateTableSelectType("expression");
        source.setTableExpression("orders_.*");
        source.setNoPrimaryKeyTableSelectType(NoPrimaryKeyTableSelectType.HasKeys.name());
        DAG dag = mock(DAG.class);
        when(dag.getSourceNode()).thenReturn(new LinkedList<>(List.of(source)));
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setDag(dag);
        task.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        UserDetail user = mock(UserDetail.class);
        when(metadata.findSourceSchemaBySourceId("source-1", null, user,
                "original_name", "meta_type", "name", "fields.primaryKey", "indices.unique",
                "partitionInfo", "partitionMasterTableId"))
                .thenReturn(List.of(table("orders_daily", true), table("orders_archive", false), table("users", true)));

        TaskDagCheckLog log = strategy.getLogs(task, user, Locale.US).get(0);

        assertTrue(log.getLog().contains("number of tables to be generated: 1,"), log.getLog());
    }

    private MetadataInstancesDto table(String name, boolean primaryKey) {
        Field field = new Field();
        field.setPrimaryKey(primaryKey);
        MetadataInstancesDto table = new MetadataInstancesDto();
        table.setOriginalName(name);
        table.setFields(List.of(field));
        return table;
    }
}
