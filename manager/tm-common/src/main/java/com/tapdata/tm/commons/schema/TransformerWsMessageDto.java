package com.tapdata.tm.commons.schema;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.task.dto.TaskDto;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.Map;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class TransformerWsMessageDto {

    private TaskDto taskDto;
    private DAG.Options options;
    private List<MetadataInstancesDto> metadataInstancesDtoList;
    private Map<String, DataSourceConnectionDto> dataSourceMap;
    private Map<String, DataSourceDefinitionDto> definitionDtoMap;
    private String userId;
    private String userName;
    private Map<String, MetadataTransformerDto> transformerDtoMap;
    private String type;
    private Map<String, List<String>> tableNodeSameMetadataInstances;

    // Scoped inputs are serialized with the transform, including transforms dispatched to an engine.
    private Map<String, MetadataInstancesDto> fileModelsByNode;
    private String fileRefreshOperationId;

    public TransformerWsMessageDto(TaskDto taskDto, DAG.Options options, List<MetadataInstancesDto> metadataInstancesDtoList,
                                   Map<String, DataSourceConnectionDto> dataSourceMap,
                                   Map<String, DataSourceDefinitionDto> definitionDtoMap, String userId, String userName,
                                   Map<String, MetadataTransformerDto> transformerDtoMap, String type,
                                   Map<String, List<String>> tableNodeSameMetadataInstances) {
        this(taskDto, options, metadataInstancesDtoList, dataSourceMap, definitionDtoMap, userId, userName,
                transformerDtoMap, type, tableNodeSameMetadataInstances, null, null);
    }
}
