package com.tapdata.tm.typemappings;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.vo.FieldChangeRule;
import com.tapdata.tm.commons.dag.vo.FieldChangeRuleGroup;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceDefinitionService;
import com.tapdata.tm.ds.service.impl.DataSourceDefinitionServiceImpl;
import com.tapdata.tm.metadatainstance.bean.MultiPleTransformReq;
import com.tapdata.tm.metadatainstance.controller.MetadataInstancesController;
import com.tapdata.tm.metadatainstance.dto.DataType2TapTypeDto;
import com.tapdata.tm.metadatainstance.repository.MetadataInstancesRepository;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesServiceImpl;
import com.tapdata.tm.metadatainstance.dto.DataTypeCheckMultipleVo;
import com.tapdata.tm.typemappings.constant.DataTypeOperator;
import com.tapdata.tm.typemappings.constant.TypeMappingDirection;
import com.tapdata.tm.typemappings.dto.DatabaseTypeResDto;
import com.tapdata.tm.typemappings.dto.TypeMappingsDto;
import com.tapdata.tm.typemappings.entity.DataTypeSupportEntity;
import com.tapdata.tm.typemappings.entity.TypeMappingsEntity;
import com.tapdata.tm.typemappings.repository.DataTypeRepository;
import com.tapdata.tm.typemappings.repository.TypeMappingsRepository;
import com.tapdata.tm.typemappings.service.DataTypeSupportService;
import com.tapdata.tm.typemappings.service.TypeMappingsService;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.conversion.TableFieldTypesGenerator;
import io.tapdata.entity.conversion.TargetTypesGenerator;
import io.tapdata.entity.conversion.impl.TableFieldTypesGeneratorImpl;
import io.tapdata.entity.conversion.impl.TargetTypesGeneratorImpl;
import io.tapdata.entity.mapping.DefaultExpressionMatchingMap;
import io.tapdata.entity.mapping.TypeExprResult;
import io.tapdata.entity.result.TapResult;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.type.TapBinary;
import io.tapdata.entity.schema.type.TapCoefficientFloat;
import io.tapdata.entity.schema.type.TapDouble;
import io.tapdata.entity.schema.type.TapFloat;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.schema.type.TapType;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.entity.utils.JsonParser;
import io.tapdata.pdk.core.api.impl.JsonParserImpl;
import io.tapdata.testsupport.annotation.TmL1Lite;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * TM-07.4（tapdata/tapdata-baseit#40，PR 必跑，L1-lite 载体）：
 * 类型映射核心算法、DataTypeSupport 5 算子矩阵、FieldChangeRuleGroup、多字节中文长度换算与 19 GA 源浮点参数化全矩阵。
 */
@TmL1Lite
@Timeout(30)
@DisplayName("TM-07.4 类型映射、多字节换算与 19 GA 源浮点参数化矩阵（L1-lite，PR 必跑）")
class TypeMappingsAndFloatMatrixLiteIT {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static Map<String, Map<String, Object>> GA19_SPECS;
    private static Map<String, String> GA19_EXPRESSIONS;

    @BeforeAll
    static void loadGa19Specs() throws Exception {
        try (InputStream is = TypeMappingsAndFloatMatrixLiteIT.class.getResourceAsStream("/typemappings/ga19-pdk-specs.json")) {
            assertNotNull(is, "必须存在离线 19 GA 连接器 pdkSpec 资源");
            GA19_SPECS = MAPPER.readValue(is, new TypeReference<>() {});
        }
        assertEquals(19, GA19_SPECS.size(), "离线快照必须完整包含 19 个 GA 连接器");
        GA19_EXPRESSIONS = new LinkedHashMap<>();
        for (Map.Entry<String, Map<String, Object>> entry : GA19_SPECS.entrySet()) {
            GA19_EXPRESSIONS.put(entry.getKey(), MAPPER.writeValueAsString(entry.getValue()));
        }
    }

    static Stream<String> ga19Sources() {
        return GA19_EXPRESSIONS.keySet().stream();
    }

    // ==================== TM-05-12 ====================

    @Test
    @DisplayName("TM-05-12 多字节中文字符长度换算：字节语义库(Oracle/MSSQL) ↔ 字符语义库(MySQL/MariaDB) 留足 UTF-8 空间不截断")
    void tm05_12_multibyteChineseLengthConversionAcrossByteAndCharSemantics() {
        TableFieldTypesGenerator sourceGen = new TableFieldTypesGeneratorImpl();
        TargetTypesGenerator targetGen = new TargetTypesGeneratorImpl();
        TapCodecsFilterManager codecs = TapCodecsFilterManager.create(TapCodecsRegistry.create());

        DefaultExpressionMatchingMap mysqlMap = DefaultExpressionMatchingMap.map(GA19_EXPRESSIONS.get("MySQL"));
        DefaultExpressionMatchingMap oracleMap = DefaultExpressionMatchingMap.map(GA19_EXPRESSIONS.get("Oracle"));
        DefaultExpressionMatchingMap mssqlMap = DefaultExpressionMatchingMap.map(GA19_EXPRESSIONS.get("SQLServer"));

        // 1. 字符语义 MySQL varchar(10)（byteRatio=3，TapString 保存 bytes=10 & byteRatio=3）→ 字节语义 Oracle VARCHAR2，换算后必须 >= 30 字节容下 10 个 UTF-8 中文
        LinkedHashMap<String, TapField> mysqlToOracle = new LinkedHashMap<>();
        mysqlToOracle.put("cn_name", new TapField("cn_name", "varchar(10)"));
        sourceGen.autoFill(mysqlToOracle, mysqlMap);
        TapString mysqlTapStr = assertInstanceOf(TapString.class, mysqlToOracle.get("cn_name").getTapType());
        assertEquals(10L, mysqlTapStr.getBytes(), "MySQL varchar(10) 在 TapString 中记录原始字符长度 10");
        assertEquals(3, mysqlTapStr.getByteRatio(), "MySQL varchar(10) 必须携带 byteRatio=3 供目标端按多字节换算");

        TapResult<LinkedHashMap<String, TapField>> oracleConverted = targetGen.convert(mysqlToOracle, oracleMap, codecs);
        String oracleType = oracleConverted.getData().get("cn_name").getDataType();
        assertNotNull(oracleType);
        assertTrue(extractFirstIntParam(oracleType) >= 30,
                "MySQL varchar(10) 映射至字节语义 Oracle VARCHAR2 必须 >= 30 字节防截断，实际=" + oracleType);

        // 2. 字节语义 Oracle VARCHAR2(30)（bytes=30）→ 字符语义 MySQL varchar，按 byteRatio=3 需足够容纳 >= 10 字符
        LinkedHashMap<String, TapField> oracleToMysql = new LinkedHashMap<>();
        oracleToMysql.put("cn_note", new TapField("cn_note", "VARCHAR2(30)"));
        sourceGen.autoFill(oracleToMysql, oracleMap);
        TapString oracleTapStr = assertInstanceOf(TapString.class, oracleToMysql.get("cn_note").getTapType());
        assertEquals(30L, oracleTapStr.getBytes());

        TapResult<LinkedHashMap<String, TapField>> mysqlConverted = targetGen.convert(oracleToMysql, mysqlMap, codecs);
        String mysqlType = mysqlConverted.getData().get("cn_note").getDataType();
        assertNotNull(mysqlType);
        assertTrue(extractFirstIntParam(mysqlType) >= 10,
                "Oracle VARCHAR2(30) 映射至 MySQL varchar 必须 >= 10 字符，实际=" + mysqlType);

        // 3. SQLServer 双字节字符语义 nvarchar(10) -> Oracle 保持双字节字符语义 NVARCHAR2(10)；字节语义 varchar(30) -> Oracle VARCHAR2(30)
        LinkedHashMap<String, TapField> mssqlToOracle = new LinkedHashMap<>();
        mssqlToOracle.put("cn_title", new TapField("cn_title", "nvarchar(10)"));
        mssqlToOracle.put("cn_bytes", new TapField("cn_bytes", "varchar(30)"));
        sourceGen.autoFill(mssqlToOracle, mssqlMap);
        TapResult<LinkedHashMap<String, TapField>> mssqlConverted = targetGen.convert(mssqlToOracle, oracleMap, codecs);
        String oracleFromNvar = mssqlConverted.getData().get("cn_title").getDataType();
        String oracleFromVar = mssqlConverted.getData().get("cn_bytes").getDataType();
        assertAll("SQLServer nvarchar/varchar 映射至 Oracle 均不截断 10 个中文字符",
                () -> assertEquals("NVARCHAR2(10)", oracleFromNvar, "双字节字符语义应映射为等价双字节类型 NVARCHAR2(10)"),
                () -> assertTrue(extractFirstIntParam(oracleFromVar) >= 30,
                        "字节语义 varchar(30) 映射至 Oracle VARCHAR2 必须 >= 30 字节，实际=" + oracleFromVar)
        );
    }

    // ==================== TM-05-13 ====================

    @ParameterizedTest(name = "TM-05-13 浮点推演矩阵：源={0} × 全 19 GA 目标")
    @MethodSource("ga19Sources")
    @DisplayName("TM-05-13 浮点数模型推演跨 19 GA 源 × 19 GA 目标参数化全矩阵（零 NPE、零退化与合法目标类型）")
    void tm05_13_floatingPointMatrixAcross19GaSourcesToAll19GaTargets(String sourceName) {
        TableFieldTypesGenerator sourceGen = new TableFieldTypesGeneratorImpl();
        TargetTypesGenerator targetGen = new TargetTypesGeneratorImpl();
        TapCodecsFilterManager codecs = TapCodecsFilterManager.create(TapCodecsRegistry.create());

        Map<String, Object> srcSpec = GA19_SPECS.get(sourceName);
        DefaultExpressionMatchingMap srcMap = DefaultExpressionMatchingMap.map(GA19_EXPRESSIONS.get(sourceName));
        List<String> floatSamples = pickFloatSamples(sourceName, srcSpec);
        assertFalse(floatSamples.isEmpty(), sourceName + " 必须至少抽取 1 个浮点源类型样本");

        LinkedHashMap<String, TapField> srcFields = new LinkedHashMap<>();
        int idx = 1;
        for (String dt : floatSamples) {
            srcFields.put("f_" + (idx++), new TapField("f_" + (idx - 1), dt));
        }
        sourceGen.autoFill(srcFields, srcMap);

        for (TapField sf : srcFields.values()) {
            assertNotNull(sf.getTapType(), sourceName + " 源类型 " + sf.getDataType() + " autoFill 后 TapType 不得为 null");
            assertTrue(sf.getTapType() instanceof TapDouble
                            || sf.getTapType() instanceof TapFloat
                            || sf.getTapType() instanceof TapCoefficientFloat
                            || sf.getTapType() instanceof TapNumber,
                    sourceName + " 浮点类型 " + sf.getDataType() + " 应映射为 TapFloat/TapCoefficientFloat/TapDouble/TapNumber，实际=" + sf.getTapType());
        }

        for (Map.Entry<String, String> targetEntry : GA19_EXPRESSIONS.entrySet()) {
            String targetName = targetEntry.getKey();
            DefaultExpressionMatchingMap targetMap = DefaultExpressionMatchingMap.map(targetEntry.getValue());

            LinkedHashMap<String, TapField> cloned = cloneFields(srcFields);
            TapResult<LinkedHashMap<String, TapField>> converted = assertDoesNotThrow(
                    () -> targetGen.convert(cloned, targetMap, codecs),
                    "源 " + sourceName + " -> 目标 " + targetName + " 浮点推演不得抛异常");
            assertNotNull(converted);
            assertNotNull(converted.getData(), "源 " + sourceName + " -> 目标 " + targetName + " 推演结果不得为 null");

            for (Map.Entry<String, TapField> outEntry : converted.getData().entrySet()) {
                TapField outField = outEntry.getValue();
                String outDataType = outField.getDataType();
                assertNotNull(outDataType,
                        sourceName + "(" + srcFields.get(outEntry.getKey()).getDataType() + ") -> " + targetName + " dataType 为 null");
                assertFalse(outDataType.isBlank(),
                        sourceName + " -> " + targetName + " 产出空白 dataType");
                assertFalse(outDataType.contains("null") || outDataType.contains("NaN") || outDataType.contains("(-"),
                        sourceName + " -> " + targetName + " 产出非法长度/占位符: " + outDataType);
            }
        }
    }

    // ==================== TM-07.4-01 ====================

    @Test
    @DisplayName("TM-07.4-01 TypeMappingsService#findByDataType 空参报错与去重键无分隔符碰撞缺陷核验")
    void tm07_4_01_findByDataTypeBlankErrorAndKeyCollisionDefect() {
        TypeMappingsRepository repo = mock(TypeMappingsRepository.class);
        TypeMappingsService service = spy(new TypeMappingsService(repo));

        BizException blankEx = assertThrows(BizException.class, () -> service.findByDataType("   "));
        assertTrue(String.valueOf(blankEx.getMessage()).contains("DatabaseType is blank")
                || "DatabaseType is blank".equals(blankEx.getErrorCode()));
        assertThrows(BizException.class, () -> service.findByDataType(null));

        // 构造两条不同精度区间规则：(1, 23, 0, 0) 与 (12, 3, 0, 0)，无分隔符拼接均得 "DECIMAL12300"
        TypeMappingsDto rule1 = typeMappingDto("MySQL", "DECIMAL", 1L, 23L, 0L, 0L);
        TypeMappingsDto rule2 = typeMappingDto("MySQL", "DECIMAL", 12L, 3L, 0L, 0L);
        doReturn(List.of(rule1, rule2)).when(service).findAll(any(Query.class));

        List<DatabaseTypeResDto> res = service.findByDataType("MySQL");
        assertEquals(1, res.size());
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#40/TM-DEF-TBD-5C-12",
                "TypeMappingsService#findByDataType L80-91 去重键无分隔符拼接导致 (1,23,0,0) 与 (12,3,0,0) 碰撞丢弃第二条规则",
                "expected: <2> but was: <1>",
                () -> assertEquals(2, res.get(0).getRules().size(),
                        "(1,23,0,0) 与 (12,3,0,0) 为不同精度区间，不得因去重键缺少分隔符碰撞丢弃第二条规则"));
    }

    // ==================== TM-07.4-02 ====================

    @Test
    @DisplayName("TM-07.4-02 TypeMappingsService#getTypeMapping 空参早退、version 归一 '*' 与方向键展开")
    void tm07_4_02_getTypeMappingEmptyGuardVersionDefaultAndDirectionKeys() {
        TypeMappingsRepository repo = mock(TypeMappingsRepository.class);
        TypeMappingsService service = new TypeMappingsService(repo);

        assertTrue(service.getTypeMapping("", TypeMappingDirection.TO_DATATYPE).isEmpty());
        assertTrue(service.getTypeMapping("MySQL", null).isEmpty());
        verify(repo, never()).findAll(any(Query.class));

        TypeMappingsEntity e1 = new TypeMappingsEntity();
        e1.setDatabaseType("MySQL");
        e1.setDbType("VARCHAR");
        e1.setTapType("STRING");
        e1.setVersion("");
        e1.setDirection(TypeMappingDirection.ALL.name());

        TypeMappingsEntity e2 = new TypeMappingsEntity();
        e2.setDatabaseType("MySQL");
        e2.setDbType("INT");
        e2.setTapType("NUMBER");
        e2.setVersion("8.0");
        e2.setDirection(TypeMappingDirection.TO_DATATYPE.name());

        when(repo.findAll(any(Query.class))).thenReturn(List.of(e1, e2));

        Map<String, List<TypeMappingsEntity>> toDataType = service.getTypeMapping("MySQL", TypeMappingDirection.TO_DATATYPE);
        Map<String, List<TypeMappingsEntity>> toTapType = service.getTypeMapping("MySQL", TypeMappingDirection.TO_TAPTYPE);

        ArgumentCaptor<Query> qCaptor = ArgumentCaptor.forClass(Query.class);
        verify(repo, org.mockito.Mockito.times(2)).findAll(qCaptor.capture());

        assertAll("version 空值归一为 '*'，TO_DATATYPE 以 tapType-version 为键，TO_TAPTYPE 以 dbType-version 为键",
                () -> assertTrue(toDataType.containsKey("STRING-*")),
                () -> assertTrue(toDataType.containsKey("NUMBER-8.0")),
                () -> assertTrue(toTapType.containsKey("VARCHAR-*")),
                () -> assertTrue(toTapType.containsKey("INT-8.0")),
                () -> assertTrue(qCaptor.getAllValues().get(0).getQueryObject().toJson().contains("TO_DATATYPE")),
                () -> assertTrue(qCaptor.getAllValues().get(0).getQueryObject().toJson().contains("ALL"))
        );
    }

    // ==================== TM-07.4-03 ====================

    @Test
    @DisplayName("TM-07.4-03 TypeMappingsService#findByDataType(dbType, user) 读取表达式与缺失定义返 null")
    void tm07_4_03_findPdkByDataTypeExpressionAndNullWhenMissing() {
        TypeMappingsRepository repo = mock(TypeMappingsRepository.class);
        DataSourceDefinitionService defService = mock(DataSourceDefinitionService.class);
        TypeMappingsService service = new TypeMappingsService(repo);
        ReflectionTestUtils.setField(service, "definitionService", defService);
        UserDetail user = mock(UserDetail.class);

        DataSourceDefinitionDto def = new DataSourceDefinitionDto();
        def.setExpression("{\"VARCHAR\":{\"to\":\"TapString\"}}");
        when(defService.getByDataSourceType("MySQL", user)).thenReturn(def);
        when(defService.getByDataSourceType("UnknownDB", user)).thenReturn(null);

        assertEquals("{\"VARCHAR\":{\"to\":\"TapString\"}}", service.findByDataType("MySQL", user));
        assertNull(service.findByDataType("UnknownDB", user), "缺失定义必须返回 null 不抛异常");
    }

    // ==================== TM-07.4-04 ====================

    @Test
    @DisplayName("TM-07.4-04 DataTypeSupportService#supportDataType 5 种 DataTypeOperator 精确矩阵与首条短路")
    void tm07_4_04_dataTypeSupportFiveOperatorsAndFirstMatchShortCircuit() {
        DataTypeRepository repo = mock(DataTypeRepository.class);
        DataTypeSupportService service = new DataTypeSupportService(repo);

        // 1. 无规则默认返回 true
        when(repo.findAll(any(Query.class))).thenReturn(List.of());
        assertTrue(service.supportDataType("MySQL", "Oracle", "GEOMETRY"));

        // 2. 逐一覆盖全部 5 枚举 + 首条短路
        List<DataTypeSupportEntity> rules = List.of(
                supportRule(DataTypeOperator.regex.name(), "var.*\\(\\d+\\)", false),
                supportRule(DataTypeOperator.equal.name(), "BLOB", false),
                supportRule(DataTypeOperator.ignoreCaseEqual.name(), "JsonB", false),
                supportRule(DataTypeOperator.in.name(), List.of("XML", "POINT"), false),
                supportRule(DataTypeOperator.ignoreCaseIn.name(), List.of("Geometry", "Polygon"), false),
                supportRule(DataTypeOperator.equal.name(), "BLOB", true) // 同匹配但排在后面，应被首条短路
        );
        when(repo.findAll(any(Query.class))).thenReturn(rules);

        assertAll("5 种操作符精确匹配与首条短路",
                () -> assertFalse(service.supportDataType("MySQL", "Oracle", "VARCHAR(64)"), "regex 大小写不敏感全串匹配"),
                () -> assertTrue(service.supportDataType("MySQL", "Oracle", "prefix_varchar(64)"), "regex 须全串 matches"),
                () -> assertFalse(service.supportDataType("MySQL", "Oracle", "BLOB"), "equal 精确命中且首条短路"),
                () -> assertTrue(service.supportDataType("MySQL", "Oracle", "blob"), "equal 区分大小写"),
                () -> assertFalse(service.supportDataType("MySQL", "Oracle", "jsonb"), "ignoreCaseEqual 忽略大小写"),
                () -> assertFalse(service.supportDataType("MySQL", "Oracle", "XML"), "in 精确匹配"),
                () -> assertTrue(service.supportDataType("MySQL", "Oracle", "xml"), "in 区分大小写"),
                () -> assertFalse(service.supportDataType("MySQL", "Oracle", "POLYGON"), "ignoreCaseIn 忽略大小写"),
                () -> assertTrue(service.supportDataType("MySQL", "Oracle", "INT"), "未命中任何规则默认返回 true")
        );
    }

    // ==================== TM-07.4-05 ====================

    @Test
    @DisplayName("TM-07.4-05 DataTypeSupportService 默认/非法操作符、非集合退化与 regex 下 dataType==null 边界")
    void tm07_4_05_dataTypeSupportOperatorEdgeCasesAndNullDataType() {
        DataTypeRepository repo = mock(DataTypeRepository.class);
        DataTypeSupportService service = new DataTypeSupportService(repo);

        // 1. operator == null 默认按 equal 处理
        when(repo.findAll(any(Query.class))).thenReturn(List.of(supportRule(null, "TINYBLOB", false)));
        assertFalse(service.supportDataType("MySQL", "PG", "TINYBLOB"));
        assertTrue(service.supportDataType("MySQL", "PG", "tinyblob"));

        // 2. 未知 operator 抛 IllegalArgumentException
        when(repo.findAll(any(Query.class))).thenReturn(List.of(supportRule("not_an_op", "INT", false)));
        assertThrows(IllegalArgumentException.class, () -> service.supportDataType("MySQL", "PG", "INT"));

        // 3. expression 为非集合字符串时 in / ignoreCaseIn 退化为单元素列表
        when(repo.findAll(any(Query.class))).thenReturn(List.of(
                supportRule(DataTypeOperator.in.name(), "SINGLE_VAL", false),
                supportRule(DataTypeOperator.ignoreCaseIn.name(), "IgnoreSingle", false)));
        assertFalse(service.supportDataType("MySQL", "PG", "SINGLE_VAL"));
        assertFalse(service.supportDataType("MySQL", "PG", "ignoresingle"));

        // 4. regex 下 dataType == null 触发 DataTypeSupportService#getRegexMatcher L128 空指针
        when(repo.findAll(any(Query.class))).thenReturn(List.of(supportRule(DataTypeOperator.regex.name(), "int.*", false)));
        ItAssertions.expectKnownDefectException(
                "tapdata/tapdata-baseit#40/TM-DEF-TBD-5C-13",
                "DataTypeSupportService#getRegexMatcher L128 未判空 dataType 直接 pattern.matcher(null) 抛 NPE",
                NullPointerException.class,
                "CharSequence.length()",
                () -> service.supportDataType("MySQL", "PG", null));
    }

    // ==================== TM-07.4-07 ====================

    @Test
    @DisplayName("TM-07.4-07 dataType2TapType 参数断言与 convertTapTypeBytesToString 大 Long bytes 转 String 防失精")
    void tm07_4_07_dataType2TapTypeAssertionsAndBytesToString() {
        MetadataInstancesRepository repo = mock(MetadataInstancesRepository.class);
        DataSourceDefinitionServiceImpl defService = mock(DataSourceDefinitionServiceImpl.class);
        MetadataInstancesServiceImpl service = new MetadataInstancesServiceImpl(repo);
        ReflectionTestUtils.setField(service, "dataSourceDefinitionService", defService);
        UserDetail user = mock(UserDetail.class);

        assertThrows(IllegalArgumentException.class,
                () -> service.dataType2TapType(new DataType2TapTypeDto(null, Set.of("int")), user));
        assertThrows(IllegalArgumentException.class,
                () -> service.dataType2TapType(new DataType2TapTypeDto("MySQL", Set.of()), user));
        when(defService.getByDataSourceType("NoSuchDb", user)).thenReturn(null);
        assertThrows(IllegalArgumentException.class,
                () -> service.dataType2TapType(new DataType2TapTypeDto("NoSuchDb", Set.of("int")), user));

        // convertTapTypeBytesToString：超大 Long bytes（超过 JS Number.MAX_SAFE_INTEGER=2^53-1）转为 String，null 安全透传
        MetadataInstancesController controller = new MetadataInstancesController();
        long hugeBytes = 9223372036854775807L;
        Map<String, TapType> raw = new LinkedHashMap<>();
        raw.put("STRING", new TapString(hugeBytes, false));
        raw.put("BINARY", new TapBinary().bytes(hugeBytes));
        raw.put("NULL_TYPE", null);

        Map<String, Object> converted = controller.convertTapTypeBytesToString(raw);
        assertAll("Long bytes 转 String 防 JS 失精且 null 安全透传",
                () -> assertNull(controller.convertTapTypeBytesToString(null)),
                () -> assertNull(converted.get("NULL_TYPE")),
                () -> assertEquals("9223372036854775807", ((Map<?, ?>) converted.get("STRING")).get("bytes")),
                () -> assertInstanceOf(String.class, ((Map<?, ?>) converted.get("STRING")).get("bytes")),
                () -> assertEquals("9223372036854775807", ((Map<?, ?>) converted.get("BINARY")).get("bytes"))
        );
    }

    // ==================== TM-07.4-08 ====================

    @Test
    @DisplayName("TM-07.4-08 dataTypeCheckMultiple 仅识别 TapStringMapping、剥离括号 originType 与负例边界")
    void tm07_4_08_dataTypeCheckMultipleStringOnlyAndNegativeBoundaries() {
        MetadataInstancesRepository repo = mock(MetadataInstancesRepository.class);
        DataSourceDefinitionServiceImpl defService = mock(DataSourceDefinitionServiceImpl.class);
        MetadataInstancesServiceImpl service = new MetadataInstancesServiceImpl(repo);
        ReflectionTestUtils.setField(service, "dataSourceDefinitionService", defService);
        UserDetail user = mock(UserDetail.class);

        DataSourceDefinitionDto mysqlDef = new DataSourceDefinitionDto();
        mysqlDef.setExpression(GA19_EXPRESSIONS.get("MySQL"));
        when(defService.getByDataSourceType("MySQL", user)).thenReturn(mysqlDef);
        when(defService.getByDataSourceType("MissingDB", user)).thenReturn(null);

        try (MockedStatic<InstanceFactory> instances = mockStatic(InstanceFactory.class)) {
            instances.when(() -> InstanceFactory.instance(JsonParser.class)).thenReturn(new JsonParserImpl());
            DataTypeCheckMultipleVo strHit = service.dataTypeCheckMultiple("MySQL", "varchar(64)", user);
            DataTypeCheckMultipleVo numMiss = service.dataTypeCheckMultiple("MySQL", "decimal(10,2)", user);
            DataTypeCheckMultipleVo noParamMiss = service.dataTypeCheckMultiple("MySQL", "text", user);
            DataTypeCheckMultipleVo unknownType = service.dataTypeCheckMultiple("MySQL", "totally_unknown_type", user);
            DataTypeCheckMultipleVo missingDef = service.dataTypeCheckMultiple("MissingDB", "varchar(64)", user);

            assertAll("仅带参数的 TapStringMapping 返回 true 且 originType 剥离括号",
                    () -> assertTrue(strHit.isResult()),
                    () -> assertEquals("varchar", strHit.getOriginType()),
                    () -> assertFalse(numMiss.isResult(), "数值型 decimal 必须返回 false"),
                    () -> assertEquals("decimal", numMiss.getOriginType()),
                    () -> assertFalse(noParamMiss.isResult(), "无括号 params==null 的 text 返回 false"),
                    () -> assertFalse(unknownType.isResult()),
                    () -> assertFalse(missingDef.isResult())
            );
        }
    }

    // ==================== TM-07.4-09 ====================

    @Test
    @DisplayName("TM-07.4-09 FieldChangeRuleGroup#getRule 字段优先、后加覆盖、ancestorsName 匹配与 accept==null 边界")
    void tm07_4_09_fieldChangeRuleGroupPrecedenceAncestorsAndNullAccept() {
        DefaultExpressionMatchingMap mysqlMap = DefaultExpressionMatchingMap.map(GA19_EXPRESSIONS.get("MySQL"));
        TypeExprResult<DataMap> varcharExpr = mysqlMap.get("varchar(32)");
        TypeExprResult<DataMap> intExpr = mysqlMap.get("int");

        FieldChangeRuleGroup group = new FieldChangeRuleGroup();

        FieldChangeRule nodeRuleOld = new FieldChangeRule();
        nodeRuleOld.setId("node-old");
        nodeRuleOld.setScope(FieldChangeRule.Scope.Node);
        nodeRuleOld.setType(FieldChangeRule.Type.DataType);
        nodeRuleOld.setAccept("int");

        FieldChangeRule nodeRuleNullAccept = new FieldChangeRule();
        nodeRuleNullAccept.setId("node-null-accept");
        nodeRuleNullAccept.setScope(FieldChangeRule.Scope.Node);
        nodeRuleNullAccept.setType(FieldChangeRule.Type.DataType);
        nodeRuleNullAccept.setAccept(null);

        FieldChangeRule nodeRuleNew = new FieldChangeRule();
        nodeRuleNew.setId("node-new");
        nodeRuleNew.setScope(FieldChangeRule.Scope.Node);
        nodeRuleNew.setType(FieldChangeRule.Type.DataType);
        nodeRuleNew.setAccept("int");

        FieldChangeRule nodeMulti = new FieldChangeRule();
        nodeMulti.setId("node-multi");
        nodeMulti.setScope(FieldChangeRule.Scope.Node);
        nodeMulti.setType(FieldChangeRule.Type.MutiDataType);
        nodeMulti.setMultiple(2.0);

        FieldChangeRule fieldWildcard = new FieldChangeRule();
        fieldWildcard.setId("field-wildcard");
        fieldWildcard.setScope(FieldChangeRule.Scope.Field);
        fieldWildcard.setType(FieldChangeRule.Type.DataType);
        fieldWildcard.setNamespace(new String[]{"n1", null, "title"});

        FieldChangeRule fieldSpecific = new FieldChangeRule();
        fieldSpecific.setId("field-specific");
        fieldSpecific.setScope(FieldChangeRule.Scope.Field);
        fieldSpecific.setType(FieldChangeRule.Type.DataType);
        fieldSpecific.setNamespace(new String[]{"n1", "orders", "title"});

        group.addAll("n1", List.of(nodeRuleOld, nodeRuleNullAccept, nodeRuleNew, nodeMulti, fieldWildcard, fieldSpecific));

        assertAll("字段级优先于节点级、同级后加覆盖先加、ancestorsName 精确/通配与 accept==null 安全跳过",
                () -> assertEquals("field-specific",
                        group.getRule("n1", "orders", "title", "varchar(32)", varcharExpr).getId()),
                () -> assertEquals("field-wildcard",
                        group.getRule("n1", "users", "title", "varchar(32)", varcharExpr).getId()),
                () -> assertEquals("node-new",
                        group.getRule("n1", "orders", "age", "int", intExpr).getId()),
                () -> assertEquals("node-multi",
                        group.getRule("n1", "orders", "remark", "varchar(32)", varcharExpr).getId()),
                () -> assertNull(group.getRule("unknown-node", "orders", "age", "int", intExpr))
        );
    }

    // ==================== TM-07.4-10 ====================

    @Test
    @DisplayName("TM-07.4-10 FieldChangeRuleGroup#process 倍率重算边界与 multiTransform 空 dataTypeTemp 覆写缺陷")
    void tm07_4_10_fieldChangeRuleProcessMultipleAndMultiTransformNullDataTypeTempDefect() {
        DefaultExpressionMatchingMap mysqlMap = DefaultExpressionMatchingMap.map(GA19_EXPRESSIONS.get("MySQL"));

        try (MockedStatic<InstanceFactory> instances = mockStatic(InstanceFactory.class)) {
            JsonParserImpl jsonParser = new JsonParserImpl();
            instances.when(() -> InstanceFactory.instance(JsonParser.class)).thenReturn(jsonParser);

            // 1. multiple > 0 正常倍增（varchar(32) × 2 -> varchar(64)）
            FieldChangeRuleGroup posGroup = new FieldChangeRuleGroup();
            FieldChangeRule mult2 = new FieldChangeRule();
            mult2.setId("r-mult-2");
            mult2.setScope(FieldChangeRule.Scope.Node);
            mult2.setType(FieldChangeRule.Type.MutiDataType);
            mult2.setMultiple(2.0);
            posGroup.add("n1", mult2);

            Field fPos = new Field();
            fPos.setFieldName("col_str");
            fPos.setDataType("varchar(32)");
            fPos.setTapType(jsonParser.toJson(new TapString(96L, false)));
            posGroup.process("n1", "orders", fPos, mysqlMap);
            assertEquals("varchar(64)", fPos.getDataType(), "multiple=2 应将 varchar(32) 重算为 varchar(64)");
            assertEquals("r-mult-2", fPos.getChangeRuleId());

            // 2. multiple <= 0 与 multiple == null 均不变更类型也不抛 NPE
            FieldChangeRuleGroup zeroGroup = new FieldChangeRuleGroup();
            FieldChangeRule multZero = new FieldChangeRule();
            multZero.setId("r-mult-0");
            multZero.setScope(FieldChangeRule.Scope.Node);
            multZero.setType(FieldChangeRule.Type.MutiDataType);
            multZero.setMultiple(0.0);
            zeroGroup.add("n1", multZero);
            Field fZero = new Field();
            fZero.setFieldName("col_str");
            fZero.setDataType("varchar(32)");
            fZero.setTapType(jsonParser.toJson(new TapString(96L, false)));
            zeroGroup.process("n1", "orders", fZero, mysqlMap);
            assertEquals("varchar(32)", fZero.getDataType());

            FieldChangeRuleGroup nullMultGroup = new FieldChangeRuleGroup();
            FieldChangeRule multNull = new FieldChangeRule();
            multNull.setId("r-mult-null");
            multNull.setScope(FieldChangeRule.Scope.Node);
            multNull.setType(FieldChangeRule.Type.MutiDataType);
            multNull.setMultiple(null);
            nullMultGroup.add("n1", multNull);
            assertDoesNotThrow(() -> nullMultGroup.process("n1", "orders", fZero, mysqlMap));
            assertEquals("varchar(32)", fZero.getDataType());

            // 3. multiTransform 在 field.dataTypeTemp == null 时无条件覆盖 dataType 导致清空
            MetadataInstancesRepository repo = mock(MetadataInstancesRepository.class);
            DataSourceDefinitionServiceImpl defService = mock(DataSourceDefinitionServiceImpl.class);
            MetadataInstancesServiceImpl service = new MetadataInstancesServiceImpl(repo);
            ReflectionTestUtils.setField(service, "dataSourceDefinitionService", defService);
            UserDetail user = mock(UserDetail.class);
            DataSourceDefinitionDto mysqlDef = new DataSourceDefinitionDto();
            mysqlDef.setExpression(GA19_EXPRESSIONS.get("MySQL"));
            when(defService.getByDataSourceType("MySQL", user)).thenReturn(mysqlDef);

            Field noTempField = new Field();
            noTempField.setFieldName("title");
            noTempField.setDataType("varchar(32)");
            noTempField.setDataTypeTemp(null);
            noTempField.setTapType(jsonParser.toJson(new TapString(96L, false)));

            MultiPleTransformReq req = new MultiPleTransformReq();
            req.setDatabaseType("MySQL");
            req.setNodeId("n1");
            req.setQualifiedName("orders");
            req.setRules(List.of(mult2));
            req.setFields(new ArrayList<>(List.of(noTempField)));

            MetadataInstancesDto out = service.multiTransform(req, user);
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#40/TM-DEF-TBD-5C-15",
                    "MetadataInstancesServiceImpl#multiTransform L2768 无条件执行 field.setDataType(field.getDataTypeTemp()) 致空 dataTypeTemp 清空类型",
                    "dataTypeTemp 为 null 时 multiTransform 不应把已有 dataType 清空为 null",
                    () -> assertNotNull(out.getFields().get(0).getDataType(),
                            "dataTypeTemp 为 null 时 multiTransform 不应把已有 dataType 清空为 null"));
        }
    }

    // ==================== Helpers ====================

    private static List<String> pickFloatSamples(String dbName, Map<String, Object> spec) {
        Set<String> samples = new LinkedHashSet<>();
        for (Map.Entry<String, Object> e : spec.entrySet()) {
            if (!(e.getValue() instanceof Map<?, ?> m)) {
                continue;
            }
            Object to = m.get("to");
            String expr = e.getKey();
            String upper = expr.toUpperCase();
            if ("TapDouble".equals(to)
                    || "TapFloat".equals(to)
                    || "TapCoefficientFloat".equals(to)
                    || ("TapNumber".equals(to) && (upper.contains("FLOAT") || upper.contains("DOUBLE") || upper.contains("REAL")))) {
                samples.add(instantiateSample(expr));
            }
        }
        if (samples.isEmpty()) {
            for (Map.Entry<String, Object> e : spec.entrySet()) {
                if (e.getValue() instanceof Map<?, ?> m && "TapNumber".equals(m.get("to"))) {
                    samples.add(instantiateSample(e.getKey()));
                    break;
                }
            }
        }
        return new ArrayList<>(samples);
    }

    private static String instantiateSample(String expr) {
        String s = expr.replace("[($precision,$scale)]", "")
                .replace("[($precision, $scale)]", "")
                .replace("[($precision)]", "")
                .replace("[unsigned]", "")
                .replace("[UNSIGNED]", "")
                .replace("($precision,$scale)", "(12,4)")
                .replace("($precision, $scale)", "(12,4)")
                .replace("($precision)", "(24)")
                .replace("($byte)", "(8)")
                .replace("[($byte)]", "")
                .replace("[($bit)]", "")
                .replace("($bit)", "(64)")
                .replace("(*,$scale)", "(*,4)");
        return s.replaceAll("\\[[^\\]]*\\]", "").replaceAll("\\s+", " ").trim();
    }

    private static LinkedHashMap<String, TapField> cloneFields(LinkedHashMap<String, TapField> src) {
        LinkedHashMap<String, TapField> copy = new LinkedHashMap<>();
        for (Map.Entry<String, TapField> entry : src.entrySet()) {
            TapField f = new TapField(entry.getValue().getName(), entry.getValue().getDataType());
            f.setTapType(entry.getValue().getTapType());
            copy.put(entry.getKey(), f);
        }
        return copy;
    }

    private static int extractFirstIntParam(String dataType) {
        int l = dataType.indexOf('(');
        int r = dataType.indexOf(')');
        if (l < 0 || r <= l) {
            return Integer.MAX_VALUE;
        }
        String inner = dataType.substring(l + 1, r).split(",")[0].replaceAll("[^0-9]", "");
        return inner.isEmpty() ? Integer.MAX_VALUE : Integer.parseInt(inner);
    }

    private static TypeMappingsDto typeMappingDto(String databaseType, String dbType,
                                                  Long minP, Long maxP, Long minS, Long maxS) {
        TypeMappingsDto dto = new TypeMappingsDto();
        dto.setDatabaseType(databaseType);
        dto.setDbType(dbType);
        dto.setMinPrecision(minP);
        dto.setMaxPrecision(maxP);
        dto.setMinScale(minS);
        dto.setMaxScale(maxS);
        dto.setDirection(TypeMappingDirection.ALL.name());
        return dto;
    }

    private static DataTypeSupportEntity supportRule(String operator, Object expression, boolean support) {
        DataTypeSupportEntity entity = new DataTypeSupportEntity();
        entity.setOperator(operator);
        entity.setExpression(expression);
        entity.setSupport(support);
        return entity;
    }
}
