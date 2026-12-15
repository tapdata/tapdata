package com.tapdata.tm.ws.handler;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceDefinitionService;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.messagequeue.dto.MessageQueueDto;
import com.tapdata.tm.messagequeue.service.MessageQueueService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.service.WorkerService;
import com.tapdata.tm.worker.vo.CalculationEngineVo;
import com.tapdata.tm.ws.dto.MessageInfo;
import com.tapdata.tm.ws.dto.WebSocketContext;
import com.tapdata.tm.ws.dto.WebSocketResult;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
import lombok.SneakyThrows;
import org.apache.commons.collections4.map.HashedMap;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.*;
import java.util.function.Supplier;

import static com.tapdata.tm.utils.MongoUtils.toObjectId;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

public class TestConnectionHandlerTest {
    private static final String SAVED_CONNECTION_ID = "64a000000000000000000001";
    private TestConnectionHandler testConnectionHandler;
    private WebSocketContext context;
    private MessageInfo messageInfo;
    private UserService userService;
    private DataSourceService dataSourceService;
    private MessageQueueService messageQueueService;
    private DataSourceDefinitionService dataSourceDefinitionService;
    private AgentGroupService agentGroupService;
    private WorkerService workerService;
    @BeforeEach
    void buildTestConnectionHandler(){
        testConnectionHandler = mock(TestConnectionHandler.class);
        context = mock(WebSocketContext.class);
        messageInfo = new MessageInfo();
        messageInfo.setType("testConnection");
        when(context.getMessageInfo()).thenReturn(messageInfo);
        userService = mock(UserService.class);
        ReflectionTestUtils.setField(testConnectionHandler,"userService",userService);
        dataSourceService = mock(DataSourceService.class);
        ReflectionTestUtils.setField(testConnectionHandler,"dataSourceService",dataSourceService);
        messageQueueService = mock(MessageQueueService.class);
        ReflectionTestUtils.setField(testConnectionHandler,"messageQueueService",messageQueueService);
        dataSourceDefinitionService = mock(DataSourceDefinitionService.class);
        ReflectionTestUtils.setField(testConnectionHandler,"dataSourceDefinitionService",dataSourceDefinitionService);
        agentGroupService = mock(AgentGroupService.class);
        ReflectionTestUtils.setField(testConnectionHandler,"agentGroupService",agentGroupService);
        workerService = mock(WorkerService.class);
        ReflectionTestUtils.setField(testConnectionHandler,"workerService",workerService);
    }
    @Nested
    class HandleMessageTest{
        @Test
        @SneakyThrows
        @DisplayName("test handle message without user id")
        void test1(){
            try (MockedStatic<WebSocketManager> webSocketManagerMockedStatic = Mockito
                    .mockStatic(WebSocketManager.class)) {
                webSocketManagerMockedStatic.when(()->WebSocketManager.sendMessage(any(),anyString())).thenAnswer(invocation -> null);
                try (MockedStatic<WebSocketResult> webSocketResultMockedStatic = Mockito
                        .mockStatic(WebSocketResult.class)) {
                    webSocketResultMockedStatic.when(() -> WebSocketResult.fail(any())).thenReturn(mock(WebSocketResult.class));
                    Map<String, Object> data = new HashedMap();
                    data.put("type","testConnection");
                    messageInfo.setData(data);
                    when(context.getSender()).thenReturn("sender");
                    doCallRealMethod().when(testConnectionHandler).handleMessage(context);
                    testConnectionHandler.handleMessage(context);
                    assertEquals("testConnection",messageInfo.getData().get("type"));
                    assertEquals("pipe",messageInfo.getType());
                    webSocketResultMockedStatic.verify(()->WebSocketResult.fail(any()),times(1));
//                    webSocketManagerMockedStatic.verify(()-> WebSocketManager.sendMessage("sender",WebSocketResult.fail("UserId is blank")),times(1));
                }
            }
        }
        @Test
        @SneakyThrows
        @DisplayName("test handle message without user detail")
        void test2(){
            try (MockedStatic<WebSocketManager> webSocketManagerMockedStatic = Mockito
                .mockStatic(WebSocketManager.class)) {
            webSocketManagerMockedStatic.when(()->WebSocketManager.sendMessage(any(),anyString())).thenAnswer(invocation -> null);
            Map<String, Object> data = new HashedMap();
            data.put("type","testConnection");
            messageInfo.setData(data);
            when(context.getUserId()).thenReturn("111");
            when(context.getSender()).thenReturn("sender");
            doCallRealMethod().when(testConnectionHandler).handleMessage(context);
            testConnectionHandler.handleMessage(context);
            assertEquals("testConnection",messageInfo.getData().get("type"));
            assertEquals("pipe",messageInfo.getType());
            webSocketManagerMockedStatic.verify(()-> WebSocketManager.sendMessage("sender","UserDetail is null"),times(1));
            }
        }
        @Test
        @SneakyThrows
        @DisplayName("test handle message for mongo")
        void test3(){
            when(context.getUserId()).thenReturn("111");
            when(userService.loadUserById(toObjectId("111"))).thenReturn(mock(UserDetail.class));
            Map<String, Object> data = new HashedMap();
            Map config = new LinkedHashMap();
            config.put("uri","mongodb://root:******@localhost/test");
            config.put("id","111111");
            data.put("id", SAVED_CONNECTION_ID);
            data.put("name","mongo");
            data.put("config",config);
            data.put("database_type","MongoDB");
            messageInfo.setData(data);
            DataSourceConnectionDto dataSourceConnectionDto = new DataSourceConnectionDto();
            Map dataSourceConfig = new HashMap();
            dataSourceConfig.put("uri","mongodb://root:123456@localhost/test");
            dataSourceConnectionDto.setConfig(dataSourceConfig);
            when(dataSourceService.findById(eq(toObjectId(SAVED_CONNECTION_ID)), any(UserDetail.class))).thenReturn(dataSourceConnectionDto);
            doCallRealMethod().when(testConnectionHandler).handleMessage(context);
            try (MockedStatic<DataPermissionHelper> permission = mockStatic(DataPermissionHelper.class)) {
                permission.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()))
                        .thenAnswer(invocation -> ((Supplier<?>) invocation.getArgument(5)).get());
                testConnectionHandler.handleMessage(context);
            }
            Map config1 = (Map)data.get("config");
            assertEquals(dataSourceConfig.get("uri"),config1.get("uri"));
        }
        @ParameterizedTest
        @CsvSource({
                "true,  ,            saved-value",
                "true,  '',          saved-value",
                "true,  replacement, replacement",
                "false, '',          ''"
        })
        @SneakyThrows
        void resolvesPasswordForSavedConnection(boolean editTest, String submitted, String expected) {
            when(context.getUserId()).thenReturn("111");
            when(userService.loadUserById(toObjectId("111"))).thenReturn(mock(UserDetail.class));
            Map<String, Object> config = new LinkedHashMap<>();
            config.put("rawRedoClientKeyPassword", submitted);
            Map<String, Object> data = new HashMap<>();
            data.put("id", SAVED_CONNECTION_ID);
            data.put("database_type", "Oracle");
            data.put("editTest", editTest);
            data.put("config", config);
            messageInfo.setData(data);
            DataSourceConnectionDto stored = new DataSourceConnectionDto();
            stored.setPasswordTag(Set.of("rawRedoClientKeyPassword"));
            stored.setConfig(Map.of("rawRedoClientKeyPassword", "saved-value"));
            when(dataSourceService.findById(eq(toObjectId(SAVED_CONNECTION_ID)), any(UserDetail.class))).thenReturn(stored);
            doCallRealMethod().when(testConnectionHandler).handleMessage(context);

            try (MockedStatic<DataPermissionHelper> permission = mockStatic(DataPermissionHelper.class)) {
                permission.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()))
                        .thenAnswer(invocation -> ((Supplier<?>) invocation.getArgument(5)).get());
                testConnectionHandler.handleMessage(context);
            }

            assertEquals(expected, ((Map<?, ?>) data.get("config")).get("rawRedoClientKeyPassword"));
        }
        @ParameterizedTest
        @CsvSource({
                "mysql, ******, true, stored-key",
                "mongodb, ******, true, stored-key",
                "mysql, replacement-key, true, replacement-key",
                "mysql, ******, false,"
        })
        void resolvesSslCredentialsOnlyForTheAuthorizedAgentPayload(String type, String submitted,
                                                                  boolean visible, String expected) throws Exception {
            ObjectId id = new ObjectId();
            UserDetail user = mock(UserDetail.class);
            when(context.getUserId()).thenReturn(id.toHexString());
            when(context.getSender()).thenReturn("browser");
            when(userService.loadUserById(id)).thenReturn(user);
            CalculationEngineVo agent = new CalculationEngineVo();
            agent.setProcessId("agent");
            when(workerService.scheduleTaskToEngine(any(), eq(user), eq("testConnection"), eq("testConnection")))
                    .thenReturn(agent);

            Map<String, Object> config = new HashMap<>(Map.of("sslKey", submitted, "sslCert", "public-cert",
                    "sslPass", "******", "sslKeyPassword", "******"));
            Map<String, Object> data = new HashMap<>(Map.of("id", id.toHexString(), "database_type", type,
                    "config", config, "accessNodeType", AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name()));
            if ("mongodb".equals(type)) {
                data.put("database_uri", "mongodb://localhost/test");
                config.put("uri", "mongodb://localhost/test");
            }
            messageInfo.setData(data);

            DataSourceConnectionDto stored = new DataSourceConnectionDto();
            stored.setConfig(Map.of("sslKey", "stored-key", "sslPass", "stored-passphrase",
                    "sslKeyPassword", "stored-key-password"));
            when(dataSourceService.findById(id, user)).thenReturn(visible ? stored : null);
            when(dataSourceService.findById(eq(id), any(Field.class), eq(user))).thenReturn(visible ? stored : null);
            when(dataSourceService.findById(eq(id),
                    argThat((Field fields) -> fields.containsKey("encryptConfig")), eq(user)))
                    .thenReturn(visible ? stored : null);

            TestConnectionHandler handler = new TestConnectionHandler(agentGroupService, messageQueueService,
                    dataSourceService, userService, workerService, dataSourceDefinitionService);
            try (MockedStatic<DataPermissionHelper> permissions = mockStatic(DataPermissionHelper.class)) {
                permissions.when(() -> DataPermissionHelper.check(eq(user), eq(DataPermissionMenuEnums.Connections),
                        eq(DataPermissionActionEnums.View), any(), eq(id.toHexString()), any(), any()))
                        .thenAnswer(call -> ((Supplier<?>) call.getArgument(5)).get());
                handler.handleMessage(context);
            }

            ArgumentCaptor<MessageQueueDto> message = ArgumentCaptor.forClass(MessageQueueDto.class);
            verify(messageQueueService).sendMessage(message.capture());
            Map<?, ?> outgoing = (Map<?, ?>) message.getValue().getData();
            if (expected == null) {
                assertEquals("browser", message.getValue().getReceiver());
                Assertions.assertFalse(outgoing.containsKey("config"));
            } else {
                assertEquals("agent", message.getValue().getReceiver());
                Map<?, ?> agentConfig = (Map<?, ?>) outgoing.get("config");
                assertEquals(expected, agentConfig.get("sslKey"));
                assertEquals("stored-passphrase", agentConfig.get("sslPass"));
                assertEquals("stored-key-password", agentConfig.get("sslKeyPassword"));
                assertEquals("public-cert", agentConfig.get("sslCert"));
            }
            assertEquals(submitted, ((Map<?, ?>) data.get("config")).get("sslKey"));
            assertEquals("******", ((Map<?, ?>) data.get("config")).get("sslPass"));
        }

        @ParameterizedTest
        @CsvSource({"true, true, true", "true, false, true", "false, true, true", "false, false, true",
                "true, true, false", "true, false, false"})
        void testAndLoadSchemaRestoreOnlyAuthorizedLegacySslMirrors(boolean validId, boolean allowed, boolean editTest) throws Exception {
            ObjectId id = new ObjectId();
            UserDetail user = mock(UserDetail.class);
            when(userService.loadUserById(id)).thenReturn(user);
            CalculationEngineVo agent = new CalculationEngineVo();
            agent.setProcessId("agent");
            when(workerService.scheduleTaskToEngine(any(), eq(user), eq("testConnection"), eq("testConnection")))
                    .thenReturn(agent);

            String targetId = validId ? id.toHexString() : "temporary-connection";
            Map<String, Object> config = new HashMap<>(Map.of("uri", "mongodb://localhost/test"));
            if (!validId) {
                config.put("sslKey", "******");
            }
            Map<String, Object> data = new HashMap<>(Map.of(
                    "id", targetId, "editTest", editTest, "database_type", "mongodb", "database_uri", "mongodb://localhost/test",
                    "config", config, "accessNodeType", AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name()));
            if (validId) {
                data.put("sslKey", "******");
                data.put("sslPass", "******");
            }
            messageInfo.setData(data);
            WebSocketContext edit = new WebSocketContext("session", "browser", id.toHexString(), messageInfo);
            DataSourceConnectionDto stored = new DataSourceConnectionDto();
            stored.setSslKey("synthetic-legacy-key");
            stored.setSslPass("synthetic-legacy-passphrase");
            when(dataSourceService.findById(eq(id), any(Field.class), eq(user))).thenReturn(allowed ? stored : null);
            when(dataSourceService.findById(isNull(), any(Field.class), eq(user)))
                    .thenThrow(new IllegalArgumentException("Id must not be null"));

            TestConnectionHandler handler = new TestConnectionHandler(agentGroupService, messageQueueService,
                    dataSourceService, userService, workerService, dataSourceDefinitionService);
            try (MockedStatic<DataPermissionHelper> permissions = mockStatic(DataPermissionHelper.class)) {
                permissions.when(() -> DataPermissionHelper.check(eq(user), eq(DataPermissionMenuEnums.Connections),
                        eq(DataPermissionActionEnums.View), any(), eq(id.toHexString()), any(), any()))
                        .thenAnswer(call -> ((Supplier<?>) call.getArgument(5)).get());
                handler.handleMessage(edit);
            }

            ArgumentCaptor<MessageQueueDto> message = ArgumentCaptor.forClass(MessageQueueDto.class);
            verify(messageQueueService).sendMessage(message.capture());
            Map<?, ?> payload = (Map<?, ?>) message.getValue().getData();
            if (validId && allowed) {
                assertEquals("agent", message.getValue().getReceiver());
                assertEquals("synthetic-legacy-key", payload.get("sslKey"));
                assertEquals("synthetic-legacy-passphrase", payload.get("sslPass"));
                assertEquals("******", data.get("sslKey"));
            } else {
                assertEquals("browser", message.getValue().getReceiver());
                assertEquals("testConnectionResult", payload.get("type"));
                Assertions.assertFalse(payload.containsKey("sslKey"));
                assertEquals(targetId, ((Map<?, ?>) payload.get("result")).get("id"));
            }
        }

        @ParameterizedTest
        @CsvSource({"false, true", "true, true", "false, false"})
        void testErrorsForNewConnectionsOmitTheConnectionId(boolean temporaryId, boolean agentAvailable) throws Exception {
            ObjectId userId = new ObjectId();
            UserDetail user = mock(UserDetail.class);
            when(userService.loadUserById(userId)).thenReturn(user);
            CalculationEngineVo agent = new CalculationEngineVo();
            agent.setProcessId("agent");
            when(workerService.scheduleTaskToEngine(any(), eq(user), eq("testConnection"), eq("testConnection")))
                    .thenReturn(agentAvailable ? agent : null);
            Map<String, Object> data = new HashMap<>(Map.of(
                    "database_type", "mongodb", "database_uri", "mongodb://localhost/test",
                    "config", Map.of("uri", "mongodb://localhost/test", "sslKey", "******"),
                    "accessNodeType", AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name()));
            if (temporaryId) {
                data.put("id", Map.of());
            }
            messageInfo.setData(data);
            WebSocketContext context = new WebSocketContext("session", "browser", userId.toHexString(), messageInfo);
            TestConnectionHandler handler = new TestConnectionHandler(agentGroupService, messageQueueService,
                    dataSourceService, userService, workerService, dataSourceDefinitionService);

            handler.handleMessage(context);

            ArgumentCaptor<MessageQueueDto> message = ArgumentCaptor.forClass(MessageQueueDto.class);
            verify(messageQueueService).sendMessage(message.capture());
            assertEquals("browser", message.getValue().getReceiver());
            Map<?, ?> payload = (Map<?, ?>) message.getValue().getData();
            assertEquals("testConnectionResult", payload.get("type"));
            Map<?, ?> result = (Map<?, ?>) payload.get("result");
            assertEquals("invalid", result.get("status"));
            Assertions.assertFalse(result.containsKey("id"));
        }

        @ParameterizedTest
        @ValueSource(strings = {"config-only", "mirror-only"})
        void restoresEachSslMarkerFromTheAvailableSavedRepresentation(String representation) throws Exception {
            ObjectId id = new ObjectId();
            UserDetail user = mock(UserDetail.class);
            when(userService.loadUserById(id)).thenReturn(user);
            CalculationEngineVo agent = new CalculationEngineVo();
            agent.setProcessId("agent");
            when(workerService.scheduleTaskToEngine(any(), eq(user), eq("testConnection"), eq("testConnection"))).thenReturn(agent);
            boolean configOnly = "config-only".equals(representation);
            Map<String, Object> data = new HashMap<>(Map.of(
                    "id", id.toHexString(), "database_type", "mongodb", "database_uri", "mongodb://localhost/test",
                    "config", Map.of("uri", "mongodb://localhost/test", "sslKey", "******", "sslPass", "******"),
                    "sslKey", "******", "sslPass", "******",
                    "accessNodeType", AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name()));
            messageInfo.setData(data);
            DataSourceConnectionDto saved = new DataSourceConnectionDto();
            if (configOnly) {
                saved.setConfig(Map.of("sslKey", "synthetic-key", "sslPass", "synthetic-pass"));
            } else {
                saved.setSslKey("synthetic-key");
                saved.setSslPass("synthetic-pass");
            }
            when(dataSourceService.findById(eq(id), any(Field.class), eq(user))).thenReturn(saved);
            TestConnectionHandler handler = new TestConnectionHandler(agentGroupService, messageQueueService,
                    dataSourceService, userService, workerService, dataSourceDefinitionService);
            try (MockedStatic<DataPermissionHelper> permissions = mockStatic(DataPermissionHelper.class)) {
                permissions.when(() -> DataPermissionHelper.check(eq(user), eq(DataPermissionMenuEnums.Connections),
                        eq(DataPermissionActionEnums.View), any(), eq(id.toHexString()), any(), any()))
                        .thenAnswer(call -> ((Supplier<?>) call.getArgument(5)).get());
                handler.handleMessage(new WebSocketContext("session", "browser", id.toHexString(), messageInfo));
            }

            ArgumentCaptor<MessageQueueDto> message = ArgumentCaptor.forClass(MessageQueueDto.class);
            verify(messageQueueService).sendMessage(message.capture());
            assertEquals("agent", message.getValue().getReceiver());
            Map<?, ?> payload = (Map<?, ?>) message.getValue().getData();
            assertEquals("synthetic-key", payload.get("sslKey"));
            assertEquals("synthetic-pass", payload.get("sslPass"));
            Map<?, ?> config = (Map<?, ?>) payload.get("config");
            assertEquals("synthetic-key", config.get("sslKey"));
            assertEquals("synthetic-pass", config.get("sslPass"));
        }

        @ParameterizedTest
        @CsvSource({"******, both", "*********, both", "nested, both", "******, blankConfig", "*********, noTopPassword",
                "******, gridfs", "*********, gridfs", "******, agentOnly"})
        void restoresOnlyTheMatchingSecretsForAgentTests(String marker, String source) throws Exception {
            ObjectId id = new ObjectId();
            UserDetail user = mock(UserDetail.class);
            when(userService.loadUserById(id)).thenReturn(user);
            CalculationEngineVo agent = new CalculationEngineVo();
            agent.setProcessId("agent");
            when(workerService.scheduleTaskToEngine(any(), eq(user), eq("testConnection"), eq("testConnection"))).thenReturn(agent);
            boolean nested = "nested".equals(marker);
            String uri = nested ? "mongodb://host/db" : "mongodb://user:" + marker + "@new-host/db";
            Map<String, Object> config = new HashMap<>(Map.of("uri", uri));
            if (nested) {
                config.put("tls", Map.of("sslKey", "******"));
            }
            Map<String, Object> data = new HashMap<>(Map.of(
                    "id", id.toHexString(), "database_type", "gridfs".equals(source) ? "gridfs" : "mongodb",
                    "database_uri", uri,
                    "config", config, "accessNodeType", AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name()));
            messageInfo.setData(data);
            DataSourceConnectionDto stored = new DataSourceConnectionDto();
            stored.setDatabase_uri("mongodb://user:saved%40value@old-host/db");
            stored.setConfig(Map.of("uri", "blankConfig".equals(source) ? " " : stored.getDatabase_uri(),
                    "tls", Map.of("sslKey", "nested-key")));
            if ("noTopPassword".equals(source)) {
                stored.setDatabase_uri("mongodb://old-host/db");
            }
            when(dataSourceService.findById(id, user)).thenReturn(stored);
            when(dataSourceService.findById(eq(id), any(Field.class), eq(user))).thenReturn(stored);
            TestConnectionHandler handler = new TestConnectionHandler(agentGroupService, messageQueueService,
                    dataSourceService, userService, workerService, dataSourceDefinitionService);
            try (MockedStatic<DataPermissionHelper> permission = mockStatic(DataPermissionHelper.class)) {
                permission.when(() -> DataPermissionHelper.check(eq(user), eq(DataPermissionMenuEnums.Connections),
                        eq(DataPermissionActionEnums.View), any(), eq(id.toHexString()), any(), any()))
                        .thenAnswer(call -> ((Supplier<?>) call.getArgument(5)).get());
                WebSocketContext request = new WebSocketContext("session", "browser", id.toHexString(), messageInfo);
                if ("agentOnly".equals(source)) {
                    handler.handleData("agent", request, user, id);
                } else {
                    handler.handleMessage(request);
                }
            }
            ArgumentCaptor<MessageQueueDto> message = ArgumentCaptor.forClass(MessageQueueDto.class);
            verify(messageQueueService).sendMessage(message.capture());
            assertEquals("agent", message.getValue().getReceiver());
            Map<?, ?> outgoing = (Map<?, ?>) message.getValue().getData();
            Map<?, ?> agentConfig = (Map<?, ?>) outgoing.get("config");
            if (nested) {
                assertEquals(Map.of("sslKey", "nested-key"), agentConfig.get("tls"));
                assertEquals(Map.of("sslKey", "******"), config.get("tls"));
            } else {
                assertEquals("mongodb://user:saved%40value@new-host/db", agentConfig.get("uri"));
                assertEquals(agentConfig.get("uri"), outgoing.get("database_uri"));
            }
        }

        @ParameterizedTest
        @ValueSource(strings = {"mongo-uri", "password-tag", "legacy-fields"})
        void rejectsSavedConnectionDetailsWithoutViewPermission(String scenario) throws Exception {
            ObjectId id = new ObjectId();
            UserDetail user = mock(UserDetail.class);
            when(userService.loadUserById(id)).thenReturn(user);
            CalculationEngineVo agent = new CalculationEngineVo();
            agent.setProcessId("agent");
            when(workerService.scheduleTaskToEngine(any(), eq(user), eq("testConnection"), eq("testConnection"))).thenReturn(agent);
            Map<String, Object> data = new HashMap<>(Map.of(
                    "id", id.toHexString(), "database_type", "mongo-uri".equals(scenario) ? "mongodb" : "mysql",
                    "database_username", "fixture-user",
                    "accessNodeType", AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name()));
            if ("mongo-uri".equals(scenario)) {
                data.put("config", Map.of("uri", "mongodb://fixture-user:******@localhost/test"));
                data.put("database_uri", "mongodb://localhost/test");
            } else if ("password-tag".equals(scenario)) {
                data.put("config", Map.of("host", "db.example.invalid"));
            }
            messageInfo.setData(data);

            DataSourceConnectionDto saved = new DataSourceConnectionDto();
            saved.setConfig(Map.of("uri", "mongodb://fixture-user:synthetic-value@localhost/test", "password", "synthetic-value"));
            saved.setPasswordTag(Set.of("password"));
            saved.setDatabase_password("synthetic-value");
            when(dataSourceService.findById(id)).thenReturn(saved);
            when(dataSourceService.findById(eq(id), any(Field.class))).thenReturn(saved);
            TestConnectionHandler handler = new TestConnectionHandler(agentGroupService, messageQueueService,
                    dataSourceService, userService, workerService, dataSourceDefinitionService);
            try (MockedStatic<DataPermissionHelper> permissions = mockStatic(DataPermissionHelper.class)) {
                permissions.when(() -> DataPermissionHelper.check(eq(user), eq(DataPermissionMenuEnums.Connections),
                        eq(DataPermissionActionEnums.View), any(), eq(id.toHexString()), any(), any()))
                        .thenAnswer(call -> ((Supplier<?>) call.getArgument(6)).get());
                handler.handleMessage(new WebSocketContext("session", "browser", id.toHexString(), messageInfo));
            }

            ArgumentCaptor<MessageQueueDto> message = ArgumentCaptor.forClass(MessageQueueDto.class);
            verify(messageQueueService).sendMessage(message.capture());
            assertEquals("browser", message.getValue().getReceiver());
            assertEquals("testConnectionResult", ((Map<?, ?>) message.getValue().getData()).get("type"));
            verify(dataSourceService, never()).findById(id);
            verify(dataSourceService, never()).findById(eq(id), any(Field.class));
        }

        @ParameterizedTest
        @ValueSource(strings = {"saved", "object", "111", "6adf2881-c670-446a-8726-5fce22bb8c6e"})
        void testsWithoutSslMarkersDoNotLookUpSavedSslCredentials(String idType) throws Exception {
            ObjectId id = new ObjectId();
            UserDetail user = mock(UserDetail.class);
            when(userService.loadUserById(id)).thenReturn(user);
            CalculationEngineVo agent = new CalculationEngineVo();
            agent.setProcessId("agent");
            when(workerService.scheduleTaskToEngine(any(), eq(user), eq("testConnection"), eq("testConnection")))
                    .thenReturn(agent);

            Object submittedId = switch (idType) {
                case "saved" -> id.toHexString();
                case "object" -> Map.of("temporary", 1);
                default -> idType;
            };
            messageInfo.setData(new HashMap<>(Map.of("id", submittedId, "database_type", "mongodb",
                    "database_uri", "mongodb://localhost/test", "config", Map.of("uri", "mongodb://localhost/test"),
                    "accessNodeType", AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name())));
            WebSocketContext request = new WebSocketContext("session", "browser", id.toHexString(), messageInfo);
            TestConnectionHandler handler = new TestConnectionHandler(agentGroupService, messageQueueService,
                    dataSourceService, userService, workerService, dataSourceDefinitionService);
            try (MockedStatic<DataPermissionHelper> permissions = mockStatic(DataPermissionHelper.class)) {
                handler.handleMessage(request);
                permissions.verifyNoInteractions();
            }
            verify(dataSourceService, never()).findById(any(ObjectId.class), any(Field.class), eq(user));
            ArgumentCaptor<MessageQueueDto> message = ArgumentCaptor.forClass(MessageQueueDto.class);
            verify(messageQueueService).sendMessage(message.capture());
            assertEquals("agent", message.getValue().getReceiver());
            assertEquals("saved".equals(idType) ? submittedId : null, ((Map<?, ?>) message.getValue().getData()).get("id"));
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void doesNotLogSslKeyFromTheWebSocketContext(boolean agentAvailable) throws Exception {
            ObjectId userId = new ObjectId();
            UserDetail user = mock(UserDetail.class);
            when(userService.loadUserById(userId)).thenReturn(user);
            CalculationEngineVo agent = new CalculationEngineVo();
            if (agentAvailable) {
                agent.setProcessId("test-agent");
            }
            when(workerService.scheduleTaskToEngine(any(), eq(user), eq("testConnection"), eq("testConnection")))
                    .thenReturn(agent);

            String sslKey = "synthetic-key-from-upload";
            messageInfo.setData(new HashMap<>(Map.of("database_type", "mysql",
                    "config", Map.of("sslKey", sslKey),
                    "accessNodeType", AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name())));
            WebSocketContext realContext = new WebSocketContext("ws-test-session", "browser", userId.toHexString(), messageInfo);
            TestConnectionHandler handler = new TestConnectionHandler(agentGroupService, messageQueueService,
                    dataSourceService, userService, workerService, dataSourceDefinitionService);

            Logger logger = (Logger) LoggerFactory.getLogger(TestConnectionHandler.class);
            ListAppender<ILoggingEvent> logs = new ListAppender<>();
            logs.start();
            logger.addAppender(logs);
            try {
                handler.handleMessage(realContext);

                ArgumentCaptor<MessageQueueDto> message = ArgumentCaptor.forClass(MessageQueueDto.class);
                verify(messageQueueService).sendMessage(message.capture());
                assertEquals(agentAvailable ? "test-agent" : "browser", message.getValue().getReceiver());
                if (agentAvailable) {
                    Map<?, ?> outgoing = (Map<?, ?>) message.getValue().getData();
                    assertEquals(sslKey, ((Map<?, ?>) outgoing.get("config")).get("sslKey"));
                }
                Assertions.assertTrue(logs.list.stream().anyMatch(event ->
                        event.getFormattedMessage().startsWith(agentAvailable ? "Handler message start" : "Receiver is blank")));
                Assertions.assertFalse(logs.list.stream().anyMatch(event -> event.getFormattedMessage().contains(sslKey)));
            } finally {
                logger.detachAppender(logs);
                logs.stop();
            }
        }

        @Test
        @SneakyThrows
        @DisplayName("test handle message with blank database type")
        void test5(){
            when(context.getUserId()).thenReturn("111");
            when(userService.loadUserById(toObjectId("111"))).thenReturn(mock(UserDetail.class));
            Map<String, Object> data = new HashedMap();
            Map config = new LinkedHashMap();
            config.put("host","localhost");
            config.put("port",3306);
            config.put("database","test");
            config.put("username","root");
            data.put("id", SAVED_CONNECTION_ID);
            data.put("name","mongo");
            data.put("config",config);
            messageInfo.setData(data);
            DataSourceDefinitionDto definitionDto = new DataSourceDefinitionDto();
            definitionDto.setType("Mysql");
            UserDetail userDetail = userService.loadUserById(toObjectId("111"));
            String pdkHash = (String) data.get("pdkHash");
            when(dataSourceDefinitionService.findByPdkHash(pdkHash, Integer.MAX_VALUE, userDetail, "type")).thenReturn(definitionDto);
            DataSourceConnectionDto dataSourceConnectionDto = new DataSourceConnectionDto();
            dataSourceConnectionDto.setPasswordTag(Collections.singleton("otherToken"));
            Map dataSourceConfig = new HashMap();
            dataSourceConfig.put("otherToken", "123456");
            dataSourceConnectionDto.setConfig(dataSourceConfig);
            when(dataSourceService.findById(eq(toObjectId(SAVED_CONNECTION_ID)), any(UserDetail.class))).thenReturn(dataSourceConnectionDto);
            doCallRealMethod().when(testConnectionHandler).handleMessage(context);
            try (MockedStatic<DataPermissionHelper> permission = mockStatic(DataPermissionHelper.class)) {
                permission.when(() -> DataPermissionHelper.check(any(), any(), any(), any(), any(), any(), any()))
                        .thenAnswer(invocation -> ((Supplier<?>) invocation.getArgument(5)).get());
                testConnectionHandler.handleMessage(context);
            }
            Map config1 = (Map)data.get("config");
            assertEquals(dataSourceConfig.get("otherToken"),config1.get("otherToken"));
        }
    }
    @Nested
    class CheckPriorityEngineTest{
        @Test
        void test_main(){
            List<Worker> workers = new ArrayList<>();
            Worker worker1 = new Worker();
            worker1.setProcessId("work1");
            Worker worker2 = new Worker();
            worker2.setProcessId("work2");
            workers.add(worker1);
            workers.add(worker2);
            doCallRealMethod().when(testConnectionHandler).checkPriorityEngine(workers,"work2");
            List<Worker> result = testConnectionHandler.checkPriorityEngine(workers,"work2");
            Assertions.assertTrue(result.contains(worker2));
        }
        @Test
        void test_priorityProcessIsNull(){
            List<Worker> workers = new ArrayList<>();
            Worker worker1 = new Worker();
            worker1.setProcessId("work1");
            Worker worker2 = new Worker();
            worker2.setProcessId("work2");
            workers.add(worker1);
            workers.add(worker2);
            doCallRealMethod().when(testConnectionHandler).checkPriorityEngine(workers,null);
            List<Worker> result = testConnectionHandler.checkPriorityEngine(workers,null);
            Assertions.assertTrue(result.contains(worker1));
            Assertions.assertTrue(result.contains(worker2));
        }
        @Test
        void test_priorityProcessIsNotExist(){
            List<Worker> workers = new ArrayList<>();
            Worker worker1 = new Worker();
            worker1.setProcessId("work1");
            Worker worker2 = new Worker();
            worker2.setProcessId("work2");
            workers.add(worker1);
            workers.add(worker2);
            doCallRealMethod().when(testConnectionHandler).checkPriorityEngine(workers,"work3");
            List<Worker> result = testConnectionHandler.checkPriorityEngine(workers,"work3");
            Assertions.assertTrue(result.contains(worker1));
            Assertions.assertTrue(result.contains(worker2));
        }

    }
}
