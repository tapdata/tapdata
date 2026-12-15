package com.tapdata.tm.utils;

import cn.hutool.extra.spring.SpringUtil;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceDefinitionService;
import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.io.ByteArrayInputStream;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

class ExcelUtilTest {
    @Test
    void connectionTemplateOmitsSslSecretsInConnectorColumns() throws Exception {
        UserDetail user = mock(UserDetail.class);
        DataSourceConnectionDto connection = new DataSourceConnectionDto();
        connection.setName("template-source");
        connection.setDatabase_type("mysql");
        connection.setPdkHash("mysql-fixture");
        connection.setConfig(Map.of(
                "tls", Map.of("sslKey", "synthetic-private-key", "sslKeyPassword", "synthetic-passphrase",
                        "sslCert", "public-certificate"),
                "sslPass", "synthetic-legacy-passphrase", "sslCert", "public-certificate"));

        DataSourceDefinitionDto definition = new DataSourceDefinitionDto();
        definition.setPdkHash(connection.getPdkHash());
        definition.setProperties(new LinkedHashMap<>(Map.of("connection", Map.of("properties", Map.of(
                "tls", Map.of("properties", Map.of(
                        "sslKey", Map.of("apiServerKey", "tls_private_key"),
                        "sslKeyPassword", Map.of("apiServerKey", "tls_passphrase"))),
                "sslPass", Map.of("apiServerKey", "legacy_passphrase"),
                "sslCert", Map.of("apiServerKey", "tls_certificate"))))));
        DataSourceDefinitionService definitions = mock(DataSourceDefinitionService.class);
        when(definitions.getByDataSourceType(List.of("mysql"), user)).thenReturn(List.of(definition));

        try (MockedStatic<SpringUtil> spring = mockStatic(SpringUtil.class)) {
            spring.when(() -> SpringUtil.getBean(DataSourceDefinitionService.class)).thenReturn(definitions);
            byte[] exported = ExcelUtil.exportConnectionsToExcel(List.of(connection), user);
            try (XSSFWorkbook workbook = new XSSFWorkbook(new ByteArrayInputStream(exported))) {
                Sheet sheet = workbook.getSheetAt(0);
                Map<String, String> cells = new HashMap<>();
                for (Cell header : sheet.getRow(0)) {
                    cells.put(header.getStringCellValue(),
                            sheet.getRow(1).getCell(header.getColumnIndex()).getStringCellValue());
                }

                assertAll(
                        () -> assertEquals("", cells.get("tls_private_key")),
                        () -> assertEquals("", cells.get("tls_passphrase")),
                        () -> assertEquals("", cells.get("legacy_passphrase")),
                        () -> assertEquals("public-certificate", cells.get("tls_certificate")),
                        () -> assertEquals("{\"sslCert\":\"public-certificate\"}", cells.get("tls")));
            }
        }
    }
}
