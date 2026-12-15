package com.tapdata.tm.ds.service.impl;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.repository.DataSourceRepository;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.utils.MetadataUtil;
import io.tapdata.entity.conversion.TableFieldTypesGenerator;
import io.tapdata.entity.conversion.TargetTypesGenerator;
import io.tapdata.entity.conversion.impl.TableFieldTypesGeneratorImpl;
import io.tapdata.entity.conversion.impl.TargetTypesGeneratorImpl;
import io.tapdata.entity.logger.TapLogger;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.entity.utils.JsonParser;
import io.tapdata.pdk.core.api.impl.JsonParserImpl;
import org.apache.commons.lang3.tuple.Pair;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.MockedStatic;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Timeout(10)
class OracleNumberModelLoadIT {
    // Deliberately put the broad rules before the NUMBER(*,scale) rule.
    private static final String ORACLE_EXPRESSIONS = """
            {
              "NUMBER($precision)": {"to": "TapNumber", "precision": [1, 38], "preferPrecision": 20},
              "NUMBER[($precision,$scale)]": {"to": "TapNumber", "precision": [1, 38], "preferPrecision": 20,
                                               "scale": [-84, 127], "preferScale": 8},
              "NUMBER(*,$scale)": {"to": "TapNumber", "precision": [1, 38], "preferPrecision": 20,
                                    "scale": [-84, 127], "preferScale": 8}
            }
            """;

    @Test
    @DisplayName("加载 Oracle NUMBER 模型时保存字段精度和小数位，合法输入不产生精度解析告警")
    void savesOracleNumbersWithoutPrecisionWarnings() throws Exception {
        DataSourceServiceImpl service = new DataSourceServiceImpl(mock(DataSourceRepository.class));
        MetadataInstancesService metadata = mock(MetadataInstancesService.class);
        MetadataUtil metadataUtil = mock(MetadataUtil.class);
        ReflectionTestUtils.setField(service, "metadataInstancesService", metadata);
        ReflectionTestUtils.setField(service, "metadataUtil", metadataUtil);

        UserDetail user = mock(UserDetail.class);
        DataSourceConnectionDto connection = new DataSourceConnectionDto();
        connection.setId(new ObjectId());
        connection.setName("oracle-number-it");
        connection.setDatabase_type("Oracle");
        when(metadataUtil.modelNext(anyList(), eq(connection), eq("oracle-db"), eq(user), eq(false)))
                .thenAnswer(call -> {
                    List<MetadataInstancesDto> models = call.getArgument(0);
                    models.forEach(model -> model.setQualifiedName("oracle-db." + model.getOriginalName()));
                    return models;
                });
        when(metadata.findAllDto(any(Query.class), eq(user))).thenReturn(List.of());
        AtomicReference<List<MetadataInstancesDto>> saved = new AtomicReference<>();
        when(metadata.bulkUpsetByWhere(anyList(), eq(user))).thenAnswer(call -> {
            saved.set(call.getArgument(0));
            return Pair.of(0, 1);
        });

        List<String> types = List.of("NUMBER", "NUMBER(20)", "NUMBER(20,0)", "NUMBER(20,-2)", "NUMBER(*,2)");
        TapTable table = new TapTable("numbers");
        for (int index = 0; index < types.size(); index++) {
            table.add(new TapField("n" + index, types.get(index)));
        }

        TapLogger.LogListener original = TapLogger.getLogListener();
        TapLogger.LogListener logs = mock(TapLogger.LogListener.class);
        // Use the real PDK components without starting the global service discovery and listeners.
        try (MockedStatic<InstanceFactory> instances = mockStatic(InstanceFactory.class)) {
            instances.when(() -> InstanceFactory.instance(TableFieldTypesGenerator.class))
                    .thenReturn(new TableFieldTypesGeneratorImpl());
            instances.when(() -> InstanceFactory.instance(TargetTypesGenerator.class))
                    .thenReturn(new TargetTypesGeneratorImpl());
            instances.when(() -> InstanceFactory.instance(JsonParser.class)).thenReturn(new JsonParserImpl());
            TapLogger.setLogListener(logs);
            service.loadSchema(user, List.of(table), connection, ORACLE_EXPRESSIONS, "oracle-db", true, false);
        } finally {
            TapLogger.setLogListener(original);
        }

        List<MetadataInstancesDto> models = saved.get();
        assertNotNull(models);
        assertEquals(1, models.size());
        List<Field> fields = models.get(0).getFields();
        assertEquals(types, fields.stream().map(Field::getDataType).toList());
        Integer[] scales = {8, null, 0, -2, 2};
        ObjectMapper json = new ObjectMapper();
        for (int index = 0; index < types.size(); index++) {
            JsonNode number = json.readTree(fields.get(index).getTapType());
            assertEquals(20, number.path("precision").asInt(), types.get(index));
            if (scales[index] == null) {
                assertTrue(number.path("scale").isMissingNode() || number.path("scale").isNull(), types.get(index));
            } else {
                assertTrue(number.path("scale").isIntegralNumber(), types.get(index));
                assertEquals(scales[index], number.path("scale").asInt(), types.get(index));
            }
        }
        verify(logs, never()).warn(contains("Parse precision failed"));
    }
}
