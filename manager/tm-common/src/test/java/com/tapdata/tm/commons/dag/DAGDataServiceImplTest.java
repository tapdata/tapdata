package com.tapdata.tm.commons.dag;

import com.alibaba.fastjson.JSON;
import com.tapdata.tm.commons.dag.deduction.rule.ChangeRuleStage;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.MigrateProcessorNode;
import com.tapdata.tm.commons.dag.process.ProcessorNode;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.schema.TransformerWsMessageDto;
import com.tapdata.tm.commons.schema.bean.SourceDto;
import com.tapdata.tm.commons.schema.bean.SourceTypeEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.MetaDataBuilderUtils;
import com.tapdata.tm.commons.util.MetaType;
import com.tapdata.tm.commons.util.PdkSchemaConvert;
import io.tapdata.entity.conversion.TableFieldTypesGenerator;
import io.tapdata.entity.conversion.TargetTypesGenerator;
import io.tapdata.entity.mapping.DefaultExpressionMatchingMap;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapRaw;
import io.tapdata.entity.schema.type.TapType;
import io.tapdata.entity.utils.JsonParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.bson.types.ObjectId;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;


class DAGDataServiceImplTest {
    @Test
    void emptyScopedFileModelCanFallBackToPhysicalSchemaWithoutConsumingIt() {
        TransformerWsMessageDto message = new TransformerWsMessageDto();
        message.setMetadataInstancesDtoList(List.of());
        message.setFileModelsByNode(Map.of("empty-file", new MetadataInstancesDto()));
        DAGDataServiceImpl data = new DAGDataServiceImpl(message);
        TableNode node = new TableNode();
        node.setId("empty-file");
        node.setDatabaseType("csv");

        Assertions.assertNull(data.loadScopedFileSchema(node));
        Assertions.assertTrue(data.hasPreparedFileInputs(node));
        Assertions.assertTrue(data.transformedFileNodes().isEmpty());
    }

    DAGDataServiceImpl service;
    Map<String, DataSourceConnectionDto> dataSourceMap;
    Map<String, DataSourceDefinitionDto> definitionDtoMap;
    @BeforeEach
    void init() {
        service = mock(DAGDataServiceImpl.class);
        dataSourceMap = mock(Map.class);
        definitionDtoMap = mock(Map.class);

        ReflectionTestUtils.setField(service, "dataSourceMap", dataSourceMap);
        ReflectionTestUtils.setField(service, "definitionDtoMap", definitionDtoMap);
    }

    @Nested
    class ModelDeductionTest {
        MetadataInstancesDto metadataInstancesDto;
        Schema schema;
        DataSourceConnectionDto dataSource;
        boolean needPossibleDataTypes;
        DAG.Options options;
        @BeforeEach
        void init() {
            metadataInstancesDto = mock(MetadataInstancesDto.class);
            schema = mock(Schema.class);
            dataSource = mock(DataSourceConnectionDto.class);
            needPossibleDataTypes = true;
            options = mock(DAG.Options.class);
            when(options.isIsomorphismTask()).thenReturn(true);

            when(service.modelDeduction(null, schema, dataSource, needPossibleDataTypes, options)).thenCallRealMethod();
            when(service.modelDeduction(any(MetadataInstancesDto.class), any(Schema.class), any(DataSourceConnectionDto.class), anyBoolean(), any(DAG.Options.class))).thenCallRealMethod();
            when(service.processFieldToDB(any(Schema.class), any(MetadataInstancesDto.class), any(DataSourceConnectionDto.class), anyBoolean())).thenReturn(metadataInstancesDto);
            when(service.processFieldToDB(schema, null, dataSource, needPossibleDataTypes)).thenReturn(metadataInstancesDto);
        }

        @Test
        void testModelDeductionNormal() {
            try (MockedStatic<ChangeRuleStage> mockedStatic = mockStatic(ChangeRuleStage.class)) {
                mockedStatic.when(() -> ChangeRuleStage.changeStart(metadataInstancesDto, options)).thenAnswer(w->null);
                MetadataInstancesDto dto = service.modelDeduction(this.metadataInstancesDto, schema, dataSource, needPossibleDataTypes, options);
                Assertions.assertEquals(metadataInstancesDto, dto);
                verify(options, times(0)).isIsomorphismTask();
                verify(service, times(1)).processFieldToDB(any(Schema.class), any(MetadataInstancesDto.class), any(DataSourceConnectionDto.class), anyBoolean());
                mockedStatic.verify(() -> ChangeRuleStage.changeStart(metadataInstancesDto, options), times(0));
            }
        }
        @Test
        void testModelDeductionNullMetadataInstances() {
            try (MockedStatic<ChangeRuleStage> mockedStatic = mockStatic(ChangeRuleStage.class)) {
                mockedStatic.when(() -> ChangeRuleStage.changeStart(any(MetadataInstancesDto.class), any(DAG.Options.class))).thenAnswer(w->null);
                MetadataInstancesDto dto = service.modelDeduction(null, schema, dataSource, needPossibleDataTypes, options);
                Assertions.assertEquals(metadataInstancesDto, dto);
                verify(options, times(0)).isIsomorphismTask();
                verify(service, times(1)).processFieldToDB(schema, null, dataSource, needPossibleDataTypes);
                mockedStatic.verify(() -> ChangeRuleStage.changeStart(any(MetadataInstancesDto.class), any(DAG.Options.class)), times(0));
            }
        }
        @Test
        void testModelDeductionNotIsomorphismTask() {
            try (MockedStatic<ChangeRuleStage> mockedStatic = mockStatic(ChangeRuleStage.class)) {
                mockedStatic.when(() -> ChangeRuleStage.changeStart(any(MetadataInstancesDto.class), any(DAG.Options.class))).thenAnswer(w->null);
                when(options.isIsomorphismTask()).thenReturn(false);
                MetadataInstancesDto dto = service.modelDeduction(metadataInstancesDto, schema, dataSource, needPossibleDataTypes, options);
                Assertions.assertEquals(metadataInstancesDto, dto);
                verify(options, times(0)).isIsomorphismTask();
                verify(service, times(1)).processFieldToDB(any(Schema.class), any(MetadataInstancesDto.class), any(DataSourceConnectionDto.class), anyBoolean());
                mockedStatic.verify(() -> ChangeRuleStage.changeStart(any(MetadataInstancesDto.class), any(DAG.Options.class)), times(0));
            }
        }
    }

    @Nested
    class CreateOrUpdateSchemaMetaTypeTest {
        @Test
        void createOrUpdateSchemaShouldInheritViewMetaTypeForOneToOneCopy() {
            ObjectId connectionId = new ObjectId();
            DataSourceConnectionDto dataSource = new DataSourceConnectionDto();
            dataSource.setId(connectionId);
            dataSource.setDatabase_type("mysql");
            dataSource.setDatabase_name("test_db");
            dataSource.setLoadSchemaField(true);

            MetadataInstancesDto databaseMeta = new MetadataInstancesDto();
            databaseMeta.setId(new ObjectId());
            databaseMeta.setMetaType(MetaType.database.name());
            databaseMeta.setQualifiedName(MetaDataBuilderUtils.generateQualifiedName(MetaType.database.name(), dataSource, null));

            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            definitionDto.setExpression("{}");

            Map<String, DataSourceConnectionDto> dataSourceMap = new HashMap<>();
            dataSourceMap.put(connectionId.toHexString(), dataSource);
            Map<String, DataSourceDefinitionDto> definitionDtoMap = new HashMap<>();
            definitionDtoMap.put(dataSource.getDatabase_type(), definitionDto);

            TaskDto taskDto = new TaskDto();
            taskDto.setId(new ObjectId());
            DAGDataServiceImpl dagDataService = new DAGDataServiceImpl(
                    Arrays.asList(databaseMeta), dataSourceMap, definitionDtoMap, "userId", "userName", taskDto, new HashMap<>()) {
                @Override
                protected MetadataInstancesDto modelDeduction(MetadataInstancesDto metadataInstancesDto, Schema schema,
                                                              DataSourceConnectionDto dataSource, boolean needPossibleDataTypes,
                                                              DAG.Options options) {
                    return metadataInstancesDto;
                }
            };

            DatabaseNode targetNode = new DatabaseNode() {
                @Override
                public SourceType sourceType() {
                    return SourceType.target;
                }
            };
            targetNode.setConnectionId(connectionId.toHexString());

            Schema viewSchema = new Schema();
            viewSchema.setOriginalName("view_orders");
            viewSchema.setName("view_orders");
            viewSchema.setMetaType(MetaType.view.name());
            viewSchema.setFields(Arrays.asList(field("id")));

            List<Schema> result = dagDataService.createOrUpdateSchema(
                    "ownerId", connectionId, Arrays.asList(viewSchema), new DAG.Options(), targetNode);

            Assertions.assertEquals(MetaType.view.name(), result.get(0).getMetaType());
            Assertions.assertEquals(MetaType.view.name(), dagDataService.getBatchInsertMetaDataList().get(0).getMetaType());
        }

        private Field field(String fieldName) {
            Field field = new Field();
            field.setFieldName(fieldName);
            field.setOriginalFieldName(fieldName);
            field.setDataType("varchar");
            field.setJavaType("String");
            return field;
        }
    }

    @Nested
    class clearTransformerTest{
        DAGDataServiceImpl dagDataService = new DAGDataServiceImpl(mock(TransformerWsMessageDto.class));
        @Test
        void test(){
            dagDataService.clearTransformer();
            Assertions.assertTrue(dagDataService.getBatchMetadataUpdateMap().isEmpty());
            Assertions.assertTrue(dagDataService.getBatchInsertMetaDataList().isEmpty());
            Assertions.assertTrue(dagDataService.getUpsertItems().isEmpty());
        }
    }
    @Nested
    class logCollectorMetadataInstancesDtoTest{
        DAGDataServiceImpl dagDataService = new DAGDataServiceImpl(mock(TransformerWsMessageDto.class));
        Map<String, MetadataInstancesDto> metadataMap = new HashMap<>();
        @Test
        void test(){
            MetadataInstancesDto metadataInstancesDto1 = new MetadataInstancesDto();
            metadataInstancesDto1.setSourceType(SourceTypeEnum.VIRTUAL.name());
            metadataInstancesDto1.setNodeId("LogCollectorNode");
            metadataInstancesDto1.setOriginalName("name1");
            metadataInstancesDto1.setQualifiedName("test1");
            metadataInstancesDto1.setMetaType("table");
            MetadataInstancesDto metadataInstancesDto2 = new MetadataInstancesDto();
            metadataInstancesDto2.setSourceType(SourceTypeEnum.VIRTUAL.name());
            metadataInstancesDto2.setNodeId("test");
            metadataInstancesDto2.setOriginalName("name2");
            metadataInstancesDto2.setQualifiedName("test2");
            metadataInstancesDto2.setMetaType("table");
            metadataMap.put("node1",metadataInstancesDto1);
            metadataMap.put("node2",metadataInstancesDto2);
            ReflectionTestUtils.setField(dagDataService,"metadataMap",metadataMap);
            Assertions.assertEquals(2,dagDataService.getLogCollectorMetadataInstancesDto().size());
        }

        @Test
        void testMetaDataMapIsNull(){
            ReflectionTestUtils.setField(dagDataService,"metadataMap",metadataMap);
            Assertions.assertEquals(0,dagDataService.getLogCollectorMetadataInstancesDto().size());
        }

        @Test
        void testQualifiedNameIsNullOne(){
            MetadataInstancesDto metadataInstancesDto1 = new MetadataInstancesDto();
            metadataInstancesDto1.setSourceType(SourceTypeEnum.VIRTUAL.name());
            metadataInstancesDto1.setNodeId("LogCollectorNode");
            metadataInstancesDto1.setOriginalName("name1");
            metadataInstancesDto1.setQualifiedName("test1");
            metadataInstancesDto1.setMetaType("table");
            MetadataInstancesDto metadataInstancesDto2 = new MetadataInstancesDto();
            metadataInstancesDto2.setSourceType(SourceTypeEnum.VIRTUAL.name());
            metadataInstancesDto2.setNodeId("test");
            metadataInstancesDto2.setOriginalName("name2");
            metadataInstancesDto2.setQualifiedName("test2");
            metadataInstancesDto2.setMetaType("table");
            MetadataInstancesDto metadataInstancesDto3 = new MetadataInstancesDto();
            metadataInstancesDto3.setSourceType(SourceTypeEnum.VIRTUAL.name());
            metadataInstancesDto3.setNodeId("test");
            metadataInstancesDto3.setOriginalName("name2");
            metadataInstancesDto3.setQualifiedName("test2");
            metadataInstancesDto3.setMetaType("table");
            metadataMap.put("node1",metadataInstancesDto1);
            metadataMap.put("node2",metadataInstancesDto2);
            metadataMap.put("node3",metadataInstancesDto3);
            ReflectionTestUtils.setField(dagDataService,"metadataMap",metadataMap);
            Assertions.assertEquals(2,dagDataService.getLogCollectorMetadataInstancesDto().size());
        }
    }
    @Nested
    class GetSchemaByNodeAndTableNameTest {
        TaskDto taskDto;
        DAG dag;
        com.tapdata.tm.commons.dag.Node node;
        List<MetadataInstancesDto> batchInsertMetaDataList;
        MetadataInstancesDto d1;
        Map<String, DataSourceConnectionDto> dataSourceMap;
        DataSourceConnectionDto t1;
        @BeforeEach
        void init() {
            dataSourceMap = new HashMap<>();
            t1 = mock(DataSourceConnectionDto.class);
            dataSourceMap.put("id", t1);

            batchInsertMetaDataList = new ArrayList<>();
            d1 = mock(MetadataInstancesDto.class);
            when(d1.getQualifiedName()).thenReturn("");
            batchInsertMetaDataList.add(d1);

            dag = mock(DAG.class);

            taskDto = mock(TaskDto.class);
            when(taskDto.getDag()).thenReturn(dag);


            ReflectionTestUtils.setField(service, "dataSourceMap", dataSourceMap);
            ReflectionTestUtils.setField(service, "batchInsertMetaDataList", batchInsertMetaDataList);
            ReflectionTestUtils.setField(service, "taskId", "id");
            when(service.getTaskById(anyString())).thenReturn(taskDto);
            when(service.getMetadata(anyString())).thenReturn(mock(MetadataInstancesDto.class));
            when(service.getSchemaByNodeAndTableName(anyString(), anyString())).thenCallRealMethod();
        }

        @Test
        void testTableRenameNode() {
            node = mock(com.tapdata.tm.commons.dag.process.ProcessorNode.class);
            when(dag.getNode(anyString())).thenReturn(node);
            try (MockedStatic<MetaDataBuilderUtils> m = mockStatic(MetaDataBuilderUtils.class)) {
                m.when(() -> MetaDataBuilderUtils.generateQualifiedName(anyString(), anyString(), anyString())).thenReturn("qualifiedName");
                m.when(() -> MetaDataBuilderUtils.generateQualifiedName(anyString(), any(DataSourceConnectionDto.class), anyString(), anyString())).thenReturn("qualifiedName");
                Assertions.assertNotNull(service.getSchemaByNodeAndTableName("", ""));
                verify(service).getMetadata(anyString());
                verify(service).getTaskById(anyString());
                verify(taskDto).getDag();
            }
        }

        @Test
        void testTaskDtoIsNull() {
            when(service.getTaskById(anyString())).thenReturn(null);
            node = mock(com.tapdata.tm.commons.dag.process.ProcessorNode.class);
            when(dag.getNode(anyString())).thenReturn(node);
            try (MockedStatic<MetaDataBuilderUtils> m = mockStatic(MetaDataBuilderUtils.class)) {
                m.when(() -> MetaDataBuilderUtils.generateQualifiedName(anyString(), anyString(), anyString())).thenReturn("qualifiedName");
                m.when(() -> MetaDataBuilderUtils.generateQualifiedName(anyString(), any(DataSourceConnectionDto.class), anyString(), anyString())).thenReturn("qualifiedName");
                Assertions.assertNull(service.getSchemaByNodeAndTableName("", ""));
                verify(service, times(0)).getMetadata(anyString());
                verify(service).getTaskById(anyString());
                verify(taskDto, times(0)).getDag();
            }
        }

        @Test
        void testDagIsNull() {
            node = mock(com.tapdata.tm.commons.dag.process.ProcessorNode.class);
            when(dag.getNode(anyString())).thenReturn(node);
            when(taskDto.getDag()).thenReturn(null);
            try (MockedStatic<MetaDataBuilderUtils> m = mockStatic(MetaDataBuilderUtils.class)) {
                m.when(() -> MetaDataBuilderUtils.generateQualifiedName(anyString(), anyString(), anyString())).thenReturn("qualifiedName");
                m.when(() -> MetaDataBuilderUtils.generateQualifiedName(anyString(), any(DataSourceConnectionDto.class), anyString(), anyString())).thenReturn("qualifiedName");
                Assertions.assertNull(service.getSchemaByNodeAndTableName("", ""));
                verify(service, times(0)).getMetadata(anyString());
                verify(service).getTaskById(anyString());
                verify(taskDto).getDag();
            }
        }
        @Test
        void testDatabaseNode() {
            node = mock(DatabaseNode.class);
            when(((DatabaseNode)node).getConnectionId()).thenReturn("id");
            when(dag.getNode(anyString())).thenReturn(node);
            try (MockedStatic<MetaDataBuilderUtils> m = mockStatic(MetaDataBuilderUtils.class)) {
                m.when(() -> MetaDataBuilderUtils.generateQualifiedName(anyString(), anyString(), anyString())).thenReturn("qualifiedName");
                m.when(() -> MetaDataBuilderUtils.generateQualifiedName(anyString(), any(DataSourceConnectionDto.class), anyString(), anyString())).thenReturn("qualifiedName");
                Assertions.assertNotNull(service.getSchemaByNodeAndTableName("", ""));
                verify(service).getMetadata(anyString());
                verify(service).getTaskById(anyString());
                verify(taskDto).getDag();
            }
        }
        @Test
        void testMigrateProcessorNode() {
            node = mock(MigrateProcessorNode.class);
            when(dag.getNode(anyString())).thenReturn(node);
            try (MockedStatic<MetaDataBuilderUtils> m = mockStatic(MetaDataBuilderUtils.class)) {
                m.when(() -> MetaDataBuilderUtils.generateQualifiedName(anyString(), anyString(), anyString())).thenReturn("qualifiedName");
                m.when(() -> MetaDataBuilderUtils.generateQualifiedName(anyString(), any(DataSourceConnectionDto.class), anyString(), anyString())).thenReturn("qualifiedName");
                Assertions.assertNotNull(service.getSchemaByNodeAndTableName("", ""));
                verify(service).getMetadata(anyString());
                verify(service).getTaskById(anyString());
                verify(taskDto).getDag();
            }
        }
        @Test
        void testMigrateProcessorNode1() {
            when(d1.getQualifiedName()).thenReturn("qualifiedName");
            node = mock(MigrateProcessorNode.class);
            when(dag.getNode(anyString())).thenReturn(node);
            try (MockedStatic<MetaDataBuilderUtils> m = mockStatic(MetaDataBuilderUtils.class)) {
                m.when(() -> MetaDataBuilderUtils.generateQualifiedName(anyString(), anyString(), anyString())).thenReturn("qualifiedName");
                m.when(() -> MetaDataBuilderUtils.generateQualifiedName(anyString(), any(DataSourceConnectionDto.class), anyString(), anyString())).thenReturn("qualifiedName");
                Assertions.assertNotNull(service.getSchemaByNodeAndTableName("", ""));
                verify(service, times(0)).getMetadata(anyString());
                verify(service).getTaskById(anyString());
                verify(taskDto).getDag();
            }
        }
        @Test
        void testOtherNode() {
            node = mock(CacheNode.class);
            when(dag.getNode(anyString())).thenReturn(node);
            try (MockedStatic<MetaDataBuilderUtils> m = mockStatic(MetaDataBuilderUtils.class)) {
                m.when(() -> MetaDataBuilderUtils.generateQualifiedName(anyString(), anyString(), anyString())).thenReturn("qualifiedName");
                m.when(() -> MetaDataBuilderUtils.generateQualifiedName(anyString(), any(DataSourceConnectionDto.class), anyString(), anyString())).thenReturn("qualifiedName");
                Assertions.assertNull(service.getSchemaByNodeAndTableName("", ""));
                verify(service, times(0)).getMetadata(anyString());
                verify(service).getTaskById(anyString());
                verify(taskDto).getDag();
            }
        }
    }

    @Nested
    class ProcessFieldFromDBTest {
        MetadataInstancesDto metadataInstances;
        Schema schema;
        SourceDto sourceDto;
        DataSourceConnectionDto dataSourceConnectionDto;
        DataSourceDefinitionDto definitionDto;
        TapTable tapTable;
        Schema schema1;

        @BeforeEach
        void init() {
            metadataInstances = mock(MetadataInstancesDto.class);
            schema = mock(Schema.class);
            sourceDto = mock(SourceDto.class);
            dataSourceConnectionDto = mock(DataSourceConnectionDto.class);
            definitionDto = mock(DataSourceDefinitionDto.class);
            tapTable = mock(TapTable.class);
            schema1 = mock(Schema.class);

            when(metadataInstances.getSource()).thenReturn(sourceDto);
            when(sourceDto.get_id()).thenReturn("_id");
            when(dataSourceMap.get("_id")).thenReturn(dataSourceConnectionDto);
            when(dataSourceConnectionDto.getDb_version()).thenReturn("1.0");
            when(dataSourceConnectionDto.getDatabase_type()).thenReturn("mysql");
            when(schema.getFields()).thenReturn(new ArrayList<>());
            when(definitionDtoMap.get("mysql")).thenReturn(definitionDto);
            when(definitionDto.getExpression()).thenReturn(".*");
            when(tapTable.getNameFieldMap()).thenReturn(null);
            when(schema1.getFields()).thenReturn(new ArrayList<>());
            doNothing().when(schema).setFields(anyList());
            doNothing().when(schema).setInvalidFields(anyList());
            when(metadataInstances.getPartitionInfo()).thenReturn(null);
            when(metadataInstances.getPartitionMasterTableId()).thenReturn(null);
            doNothing().when(schema).setPartitionInfo(null);
            doNothing().when(schema).setPartitionMasterTableId(null);
            when(service.processFieldFromDB(metadataInstances, schema)).thenCallRealMethod();
        }

        @Test
        void testNormal() {
            try(MockedStatic<PdkSchemaConvert> psc = mockStatic(PdkSchemaConvert.class)) {
                psc.when(() -> PdkSchemaConvert.toPdk(schema)).thenReturn(tapTable);
                psc.when(() -> PdkSchemaConvert.fromPdkSchema(tapTable)).thenReturn(schema1);
                Assertions.assertDoesNotThrow(() -> service.processFieldFromDB(metadataInstances, schema));
            }
        }
    }

    @Nested
    class ProcessFieldToDBRollbackTest {
        Schema schema;
        MetadataInstancesDto inputMetadata;
        MetadataInstancesDto convertedMetadata;
        DataSourceConnectionDto dataSource;
        DataSourceDefinitionDto definitionDto;
        TapTable tapTable;
        TableFieldTypesGenerator tableFieldTypesGenerator;
        TargetTypesGenerator targetTypesGenerator;
        JsonParser jsonParser;

        Field schemaField;
        Field convertedField;

        @BeforeEach
        void init() {
            schemaField = new Field();
            schemaField.setFieldName("COL2");
            schemaField.setDataTypeTemp("NUMBER(14,2)");

            convertedField = new Field();
            convertedField.setFieldName("COL2");
            convertedField.setSourceDbType("oracle");
            convertedField.setDataType("NUMBER(*,2)");
            convertedField.setTapType("{\"type\":8}");

            schema = mock(Schema.class);
            when(schema.getSourceNodeDatabaseType()).thenReturn("oracle");
            when(schema.getFields()).thenReturn(new ArrayList<>(Arrays.asList(schemaField)));
            doNothing().when(schema).setInvalidFields(anyList());

            inputMetadata = mock(MetadataInstancesDto.class);
            when(inputMetadata.getFields()).thenReturn(new ArrayList<>(Arrays.asList(schemaField)));

            convertedMetadata = new MetadataInstancesDto();
            convertedMetadata.setFields(new ArrayList<>(Arrays.asList(convertedField)));

            dataSource = mock(DataSourceConnectionDto.class);
            when(dataSource.getDatabase_type()).thenReturn("oracle");
            when(dataSource.getDb_version()).thenReturn("19.0");

            definitionDto = mock(DataSourceDefinitionDto.class);
            when(definitionDto.getExpression()).thenReturn("{}");
            when(definitionDto.getTapMap()).thenReturn(new HashMap<>());
            when(definitionDtoMap.get("oracle")).thenReturn(definitionDto);

            tapTable = mock(TapTable.class);
            when(tapTable.getNameFieldMap()).thenReturn(null);

            tableFieldTypesGenerator = mock(TableFieldTypesGenerator.class);
            targetTypesGenerator = mock(TargetTypesGenerator.class);
            jsonParser = mock(JsonParser.class);

            when(service.processFieldToDB(any(Schema.class), any(MetadataInstancesDto.class),
                    any(DataSourceConnectionDto.class), anyBoolean())).thenCallRealMethod();
        }

        @Test
        void testRollbackSyncsDataTypeAndTapType() {
            TapNumber autoFilled = new TapNumber();
            autoFilled.setPrecision(14);
            autoFilled.setScale(2);
            doAnswer(inv -> {
                LinkedHashMap<String, TapField> map = inv.getArgument(0);
                map.values().forEach(f -> f.setTapType(autoFilled));
                return null;
            }).when(tableFieldTypesGenerator).autoFill(any(LinkedHashMap.class), any(DefaultExpressionMatchingMap.class));

            when(jsonParser.toJson(autoFilled)).thenReturn("{\"type\":8,\"precision\":14,\"scale\":2}");

            try (MockedStatic<PdkSchemaConvert> psc = mockStatic(PdkSchemaConvert.class);
                 MockedStatic<JSON> jsonMock = mockStatic(JSON.class)) {
                psc.when(() -> PdkSchemaConvert.toPdk(schema)).thenReturn(tapTable);
                psc.when(() -> PdkSchemaConvert.fromPdk(tapTable)).thenReturn(convertedMetadata);
                psc.when(PdkSchemaConvert::getTableFieldTypesGenerator).thenReturn(tableFieldTypesGenerator);
                psc.when(PdkSchemaConvert::getTargetTypesGenerator).thenReturn(targetTypesGenerator);
                psc.when(PdkSchemaConvert::getJsonParser).thenReturn(jsonParser);

                TapNumber parsedTapType = new TapNumber();
                parsedTapType.setPrecision(14);
                jsonMock.when(() -> JSON.parseObject("{\"type\":8,\"precision\":14,\"scale\":2}", TapType.class))
                        .thenReturn(parsedTapType);

                MetadataInstancesDto result = service.processFieldToDB(schema, inputMetadata, dataSource, true);

                Field after = result.getFields().get(0);
                Assertions.assertEquals("NUMBER(14,2)", after.getDataType());
                Assertions.assertEquals("{\"type\":8,\"precision\":14,\"scale\":2}", after.getTapType());
            }
        }

        @Test
        void testNoRollbackWhenDatabaseTypeMismatch() {
            convertedField.setSourceDbType("mysql");

            try (MockedStatic<PdkSchemaConvert> psc = mockStatic(PdkSchemaConvert.class);
                 MockedStatic<JSON> jsonMock = mockStatic(JSON.class)) {
                psc.when(() -> PdkSchemaConvert.toPdk(schema)).thenReturn(tapTable);
                psc.when(() -> PdkSchemaConvert.fromPdk(tapTable)).thenReturn(convertedMetadata);
                psc.when(PdkSchemaConvert::getTableFieldTypesGenerator).thenReturn(tableFieldTypesGenerator);
                psc.when(PdkSchemaConvert::getTargetTypesGenerator).thenReturn(targetTypesGenerator);
                psc.when(PdkSchemaConvert::getJsonParser).thenReturn(jsonParser);

                MetadataInstancesDto result = service.processFieldToDB(schema, inputMetadata, dataSource, true);

                Field after = result.getFields().get(0);
                Assertions.assertEquals("NUMBER(*,2)", after.getDataType());
                Assertions.assertEquals("{\"type\":8}", after.getTapType());
                verify(tableFieldTypesGenerator, times(0))
                        .autoFill(any(LinkedHashMap.class), any(DefaultExpressionMatchingMap.class));
            }
        }

        @Test
        void testProcessFieldToDbPreservesIndexMetadataThroughRealPdkConvert() {
            Schema realSchema = new Schema();
            realSchema.setName("orders");
            realSchema.setOriginalName("orders");
            realSchema.setAncestorsName("orders");
            realSchema.setNodeId("js-node");
            Field idField = new Field();
            idField.setFieldName("id");
            idField.setOriginalFieldName("id");
            idField.setDataType("INT");
            idField.setTapType("{\"type\":5}");
            idField.setColumnPosition(1);
            idField.setPrimaryKey(true);
            idField.setPrimaryKeyPosition(1);
            realSchema.setFields(new ArrayList<>(Arrays.asList(idField)));

            com.tapdata.tm.commons.schema.TableIndex index = new com.tapdata.tm.commons.schema.TableIndex();
            index.setIndexName("uk_id");
            index.setUnique(true);
            index.setClustered("YES");
            index.setIndexType("BTREE");
            index.setIndexSourceType("MYSQL");
            index.setDbIndexDescriptionJson("{\"desc\":\"uk_id\"}");
            com.tapdata.tm.commons.schema.TableIndexColumn col = new com.tapdata.tm.commons.schema.TableIndexColumn();
            col.setColumnName("id");
            col.setColumnIsAsc(true);
            index.setColumns(new ArrayList<>(Arrays.asList(col)));
            realSchema.setIndices(new ArrayList<>(Arrays.asList(index)));

            DataSourceConnectionDto mysqlSource = new DataSourceConnectionDto();
            mysqlSource.setDatabase_type("MySQL");
            mysqlSource.setDb_version("8.0");
            DataSourceDefinitionDto mysqlDef = new DataSourceDefinitionDto();
            mysqlDef.setExpression("{\"INT\":{\"to\":\"TapNumber\"},\"VARCHAR($byte)\":{\"byte\":65535,\"to\":\"TapString\"}}");
            when(definitionDtoMap.get("MySQL")).thenReturn(mysqlDef);

            MetadataInstancesDto dto = new MetadataInstancesDto();
            dto.setFields(new ArrayList<>(realSchema.getFields()));

            MetadataInstancesDto converted = service.processFieldToDB(realSchema, dto, mysqlSource, false);

            Assertions.assertNotNull(converted.getIndices());
            Assertions.assertEquals(1, converted.getIndices().size());
            com.tapdata.tm.commons.schema.TableIndex outIdx = converted.getIndices().get(0);
            Assertions.assertEquals("uk_id", outIdx.getIndexName());
            Assertions.assertEquals("YES", outIdx.getClustered());
            Assertions.assertEquals("BTREE", outIdx.getIndexType());
            Assertions.assertEquals("MYSQL", outIdx.getIndexSourceType());
            Assertions.assertEquals("{\"desc\":\"uk_id\"}", outIdx.getDbIndexDescriptionJson());
        }

        @Test
        void testProcessFieldToDbPreservesDistinctMetadataForDuplicateIndexNames() {
            Schema realSchema = new Schema();
            realSchema.setName("orders");
            realSchema.setOriginalName("orders");
            realSchema.setAncestorsName("orders");
            realSchema.setNodeId("js-node");
            Field idField = new Field();
            idField.setFieldName("id");
            idField.setOriginalFieldName("id");
            idField.setDataType("INT");
            idField.setTapType("{\"type\":5}");
            idField.setColumnPosition(1);
            Field nameField = new Field();
            nameField.setFieldName("name");
            nameField.setOriginalFieldName("name");
            nameField.setDataType("VARCHAR(64)");
            nameField.setTapType("{\"type\":7,\"bytes\":64}");
            nameField.setColumnPosition(2);
            realSchema.setFields(new ArrayList<>(Arrays.asList(idField, nameField)));

            com.tapdata.tm.commons.schema.TableIndex idx1 = new com.tapdata.tm.commons.schema.TableIndex();
            idx1.setIndexName("dup_idx");
            idx1.setClustered("YES");
            idx1.setIndexType("BTREE");
            idx1.setIndexSourceType("MYSQL");
            idx1.setDbIndexDescriptionJson("{\"slot\":1}");
            com.tapdata.tm.commons.schema.TableIndexColumn col1 = new com.tapdata.tm.commons.schema.TableIndexColumn();
            col1.setColumnName("id");
            col1.setColumnIsAsc(true);
            idx1.setColumns(new ArrayList<>(Arrays.asList(col1)));

            com.tapdata.tm.commons.schema.TableIndex idx2 = new com.tapdata.tm.commons.schema.TableIndex();
            idx2.setIndexName("dup_idx");
            idx2.setClustered("NO");
            idx2.setIndexType("HASH");
            idx2.setIndexSourceType("PG");
            idx2.setDbIndexDescriptionJson("{\"slot\":2}");
            com.tapdata.tm.commons.schema.TableIndexColumn col2 = new com.tapdata.tm.commons.schema.TableIndexColumn();
            col2.setColumnName("name");
            col2.setColumnIsAsc(true);
            idx2.setColumns(new ArrayList<>(Arrays.asList(col2)));

            realSchema.setIndices(new ArrayList<>(Arrays.asList(idx1, idx2)));

            DataSourceConnectionDto mysqlSource = new DataSourceConnectionDto();
            mysqlSource.setDatabase_type("MySQL");
            mysqlSource.setDb_version("8.0");
            DataSourceDefinitionDto mysqlDef = new DataSourceDefinitionDto();
            mysqlDef.setExpression("{\"INT\":{\"to\":\"TapNumber\"},\"VARCHAR($byte)\":{\"byte\":65535,\"to\":\"TapString\"}}");
            when(definitionDtoMap.get("MySQL")).thenReturn(mysqlDef);

            MetadataInstancesDto dto = new MetadataInstancesDto();
            dto.setFields(new ArrayList<>(realSchema.getFields()));

            MetadataInstancesDto converted = service.processFieldToDB(realSchema, dto, mysqlSource, false);

            Assertions.assertNotNull(converted.getIndices());
            Assertions.assertEquals(2, converted.getIndices().size());
            Assertions.assertEquals("YES", converted.getIndices().get(0).getClustered());
            Assertions.assertEquals("BTREE", converted.getIndices().get(0).getIndexType());
            Assertions.assertEquals("{\"slot\":1}", converted.getIndices().get(0).getDbIndexDescriptionJson());
            Assertions.assertEquals("NO", converted.getIndices().get(1).getClustered());
            Assertions.assertEquals("HASH", converted.getIndices().get(1).getIndexType());
            Assertions.assertEquals("PG", converted.getIndices().get(1).getIndexSourceType());
            Assertions.assertEquals("{\"slot\":2}", converted.getIndices().get(1).getDbIndexDescriptionJson());
        }
    }
}
