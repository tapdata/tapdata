package com.tapdata.tm.metadatainstance;

import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.bean.SourceDto;
import com.tapdata.tm.commons.schema.bean.UrlInfo;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.metadatainstance.controller.MetadataInstancesController;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.metadatainstance.vo.MetadataInstancesVo;
import com.tapdata.tm.metadatainstance.vo.SourceVo;
import com.tapdata.tm.metadatainstance.vo.TableListVo;
import org.bson.types.ObjectId;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import io.tapdata.entity.schema.type.TapBinary;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.schema.type.TapType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("Class MetadataInstancesController Test")
public class MetadataInstancesControllerTest {

    @ParameterizedTest
    @CsvSource({"list,false", "byId,false", "findOne,false", "list,true", "byId,true", "findOne,true"})
    void onlyBrowserMetadataResponsesRemoveConnectionCredentials(String route, boolean accessCode) {
        MetadataInstancesController controller = spy(new MetadataInstancesController());
        MetadataInstancesService service = mock(MetadataInstancesService.class);
        UserDetail user = mock(UserDetail.class);
        ReflectionTestUtils.setField(controller, "metadataInstancesService", service);
        doReturn(user).when(controller).getLoginUser();
        when(user.getAuthType()).thenReturn((accessCode ? AuthType.ACCESS_CODE : AuthType.USERNAME_LOGIN).getValue());
        MetadataInstancesDto metadata = new MetadataInstancesDto();
        SourceDto source = new SourceDto();
        source.setId(new ObjectId());
        source.setDatabase_host("db.example.invalid");
        source.setSslCert("public-cert");
        source.setDatabase_uri("mongodb://fixture:synthetic-uri-secret@db.example.invalid");
        source.setDatabase_password("synthetic-db-value");
        source.setPlain_password("synthetic-plain-value");
        source.setDatabase_password_1("synthetic-legacy-db-value");
        source.setSslKey("synthetic-key");
        source.setSslPass("synthetic-pass");
        source.setMqPassword("synthetic-mq");
        source.setJiraPassword("synthetic-jira");
        source.setConnectionUrl("synthetic-url");
        source.setEditorData(Map.of("token", "synthetic-value"));
        source.setUrl_info(List.of(mock(UrlInfo.class)));
        metadata.setSource(source);

        MetadataInstancesDto result = switch (route) {
            case "list" -> {
                Page<MetadataInstancesDto> page = new Page<>();
                page.setItems(List.of(metadata));
                when(service.list(any(), eq(user))).thenReturn(page);
                yield controller.find(null).getData().getItems().get(0);
            }
            case "byId" -> {
                ObjectId id = new ObjectId();
                when(service.queryById(eq(id), any(), eq(user))).thenReturn(metadata);
                yield controller.findById(id.toHexString(), null).getData();
            }
            default -> {
                when(service.queryByOne(any(), eq(user))).thenReturn(metadata);
                yield controller.findOne(null).getData();
            }
        };

        SourceDto response = result.getSource();
        assertEquals(accessCode ? "synthetic-mq" : null, response.getMqPassword());
        assertEquals(accessCode ? "synthetic-jira" : null, response.getJiraPassword());
        assertEquals(accessCode ? "synthetic-url" : null, response.getConnectionUrl());
        assertEquals(accessCode ? source.getUrl_info() : null, response.getUrl_info());
        assertEquals(accessCode ? source.getEditorData() : null, response.getEditorData());
        assertEquals("db.example.invalid", response.getDatabase_host());
        assertEquals("public-cert", response.getSslCert());
        assertEquals(accessCode ? "synthetic-key" : null, response.getSslKey());
        assertEquals(accessCode ? "synthetic-pass" : null, response.getSslPass());
        assertEquals(accessCode ? "synthetic-db-value" : null, response.getDatabase_password());
        assertEquals(accessCode ? "synthetic-plain-value" : null, response.getPlain_password());
        assertEquals(accessCode ? "synthetic-legacy-db-value" : null, response.getDatabase_password_1());
        assertEquals(accessCode ? "mongodb://fixture:synthetic-uri-secret@db.example.invalid" : null, response.getDatabase_uri());
        assertEquals("synthetic-key", source.getSslKey());
        assertEquals("synthetic-db-value", source.getDatabase_password());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void inspectionMetadataDoesNotExposeSourceCredentialsToBrowser(boolean accessCode) {
        MetadataInstancesController controller = spy(new MetadataInstancesController());
        MetadataInstancesService service = mock(MetadataInstancesService.class);
        UserDetail user = mock(UserDetail.class);
        ReflectionTestUtils.setField(controller, "metadataInstancesService", service);
        doReturn(user).when(controller).getLoginUser();
        when(user.getAuthType()).thenReturn((accessCode ? AuthType.ACCESS_CODE : AuthType.USERNAME_LOGIN).getValue());
        MetadataInstancesVo metadata = new MetadataInstancesVo();
        SourceVo source = new SourceVo();
        source.setDatabase_host("db.example.invalid");
        source.setConfig(Map.of("sslKey", "synthetic-config-key"));
        source.setSslKey("synthetic-key");
        source.setSslPass("synthetic-pass");
        source.setDatabase_password("synthetic-db");
        source.setMqPassword("synthetic-mq");
        source.setJiraPassword("synthetic-jira");
        source.setConnectionUrl("synthetic-url");
        source.setEditorData(Map.of("token", "synthetic-value"));
        source.setUrl_info(List.of(mock(UrlInfo.class)));
        metadata.setSource(source);
        when(service.findInspect(any(), eq(user))).thenReturn(List.of(metadata));

        SourceVo response = controller.findInspect(null).getData().get(0).getSource();

        assertEquals(accessCode ? "synthetic-mq" : null, response.getMqPassword());
        assertEquals(accessCode ? "synthetic-jira" : null, response.getJiraPassword());
        assertEquals(accessCode ? "synthetic-url" : null, response.getConnectionUrl());
        assertEquals(accessCode ? source.getUrl_info() : null, response.getUrl_info());
        assertEquals(accessCode ? source.getEditorData() : null, response.getEditorData());
        assertEquals("db.example.invalid", response.getDatabase_host());
        assertEquals(accessCode ? "synthetic-key" : null, response.getSslKey());
        assertEquals(accessCode ? "synthetic-pass" : null, response.getSslPass());
        assertEquals(accessCode ? "synthetic-db" : null, response.getDatabase_password());
        assertEquals(accessCode ? source.getConfig() : null, response.getConfig());
        assertEquals("synthetic-key", source.getSslKey());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void sanitizesHistoryAndCollectionsEvenWhenParentHasNoSource(boolean accessCode) {
        MetadataInstancesController controller = spy(new MetadataInstancesController());
        MetadataInstancesService service = mock(MetadataInstancesService.class);
        UserDetail user = mock(UserDetail.class);
        ReflectionTestUtils.setField(controller, "metadataInstancesService", service);
        doReturn(user).when(controller).getLoginUser();
        when(user.getAuthType()).thenReturn((accessCode ? AuthType.ACCESS_CODE : AuthType.USERNAME_LOGIN).getValue());
        MetadataInstancesDto root = new MetadataInstancesDto();
        MetadataInstancesDto history = new MetadataInstancesDto();
        MetadataInstancesDto child = new MetadataInstancesDto();
        SourceDto source = new SourceDto();
        source.setSslKey("synthetic-key");
        source.setDatabase_password("synthetic-db");
        child.setSource(source);
        history.setCollections(List.of(child));
        root.setHistories(List.of(history));
        when(service.queryByOne(any(), eq(user))).thenReturn(root);

        SourceDto response = controller.findOne(null).getData().getHistories().get(0).getCollections().get(0).getSource();
        assertEquals(accessCode ? "synthetic-key" : null, response.getSslKey());
        assertEquals(accessCode ? "synthetic-db" : null, response.getDatabase_password());
        assertEquals("synthetic-key", source.getSslKey());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void tableLookupProtectsBothTheSourceAndHistoryForBrowsers(boolean accessCode) {
        MetadataInstancesController controller = spy(new MetadataInstancesController());
        MetadataInstancesService service = mock(MetadataInstancesService.class);
        UserDetail user = mock(UserDetail.class);
        ReflectionTestUtils.setField(controller, "metadataInstancesService", service);
        doReturn(user).when(controller).getLoginUser();
        when(user.getAuthType()).thenReturn((accessCode ? AuthType.ACCESS_CODE : AuthType.USERNAME_LOGIN).getValue());
        TableListVo tables = new TableListVo();
        SourceDto source = new SourceDto();
        source.setSslKey("synthetic-key");
        source.setDatabase_uri("synthetic-uri");
        source.setMqPassword("synthetic-mq");
        source.setSslCert("public");
        tables.setSource(source);
        MetadataInstancesDto history = new MetadataInstancesDto();
        history.setSource(source);
        tables.setHistories(List.of(history));
        when(service.findTablesById("db-id")).thenReturn(tables);

        TableListVo result = controller.findTablesById("db-id", null).getData();

        for (SourceDto response : List.of(result.getSource(), result.getHistories().get(0).getSource())) {
            assertEquals(accessCode ? "synthetic-key" : null, response.getSslKey());
            assertEquals(accessCode ? "synthetic-uri" : null, response.getDatabase_uri());
            assertEquals(accessCode ? "synthetic-mq" : null, response.getMqPassword());
            assertEquals("public", response.getSslCert());
        }
        assertEquals("synthetic-key", tables.getSource().getSslKey());
        assertEquals("synthetic-key", history.getSource().getSslKey());
    }

    @Test
    void testConvertTapTypeToMap() {
        MetadataInstancesController metadataInstancesController = new MetadataInstancesController();
        assertNull(metadataInstancesController.convertTapTypeBytesToString(null));

        Map<String, TapType> tapTypeMap = new HashMap<>();
        tapTypeMap.put("varchar", new TapString(10L, true));
        tapTypeMap.put("null", null);
        tapTypeMap.put("int", new TapNumber().bit(10).maxValue(new BigDecimal("1000000")).precision(6).scale(0));
        tapTypeMap.put("binary", new TapBinary().bytes(10000L).byteRatio(3));
        tapTypeMap.put("jsonb", new TapString().bytes(9223372036854775807L));
        Map<String, Object> result = metadataInstancesController.convertTapTypeBytesToString(tapTypeMap);
        assertNull(result.get("null"));
        assertEquals(10, ((Map)result.get("int")).size());
        assertEquals("10000", ((Map)result.get("binary")).get("bytes"));
        assertEquals("9223372036854775807", ((Map)result.get("jsonb")).get("bytes"));
    }
}
