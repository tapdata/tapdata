package com.tapdata.validator;

import com.tapdata.entity.Connections;
import com.tapdata.entity.DatabaseTypeEnum;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.core.api.ConnectionNode;
import io.tapdata.pdk.core.api.Node;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.pdk.core.monitor.PDKInvocationMonitor;
import io.tapdata.pdk.core.utils.CommonUtils;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.util.HashMap;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

class ConnectionValidatorTest {

    private static void stubPdkInvocationMonitor(MockedStatic<PDKInvocationMonitor> monitorMock) {
        monitorMock.when(() -> PDKInvocationMonitor.invoke(any(Node.class), any(PDKMethod.class),
                        any(CommonUtils.AnyError.class), anyString(), anyString(), any()))
                .thenAnswer(inv -> {
                    ((CommonUtils.AnyError) inv.getArgument(2)).run();
                    return null;
                });
        monitorMock.when(() -> PDKInvocationMonitor.invoke(any(Node.class), any(PDKMethod.class),
                        any(CommonUtils.AnyError.class), anyString(), anyString()))
                .thenAnswer(inv -> {
                    ((CommonUtils.AnyError) inv.getArgument(2)).run();
                    return null;
                });
    }

    @Test
    void testPdkConnectionLeavesSchemaNullWhenInvalid() throws Throwable {
        Connections connections = new Connections();
        connections.setName("oracle-invalid");
        connections.setPdkType("pdk");
        connections.setConfig(new HashMap<>());

        DatabaseTypeEnum.DatabaseType databaseType = new DatabaseTypeEnum.DatabaseType();
        databaseType.setJarFile("oracle.jar");
        databaseType.setJarRid("rid-1");
        databaseType.setGroup("io.tapdata");
        databaseType.setPdkId("oracle");
        databaseType.setVersion("1.0");

        ConnectionNode connectionNode = mock(ConnectionNode.class);
        when(connectionNode.connectionTest(any())).thenAnswer(invocation -> {
            Consumer<TestItem> consumer = invocation.getArgument(0);
            consumer.accept(new TestItem("Login", TestItem.RESULT_FAILED, "ORA-01017: invalid username/password"));
            return ConnectionOptions.create();
        });

        PDKIntegration.ConnectionConnectorBuilder builder = mock(PDKIntegration.ConnectionConnectorBuilder.class, RETURNS_SELF);
        when(builder.build()).thenReturn(connectionNode);

        try (MockedStatic<PDKIntegration> pdkMock = mockStatic(PDKIntegration.class);
             MockedStatic<PdkUtil> pdkUtilMock = mockStatic(PdkUtil.class);
             MockedStatic<PDKInvocationMonitor> monitorMock = mockStatic(PDKInvocationMonitor.class)) {
            pdkMock.when(PDKIntegration::createConnectionConnectorBuilder).thenReturn(builder);
            stubPdkInvocationMonitor(monitorMock);

            ConnectionValidateResult result = ConnectionValidator.testPdkConnection(connections, databaseType);

            assertEquals(ValidatorConstant.CONNECTION_STATUS_INVALID, result.getStatus());
            assertNull(result.getSchema(), "Invalid connection test must not populate a Schema");
            verify(connectionNode, never()).tableCount();
            verify(connectionNode, never()).connectorInit();
        }
    }

    @Test
    void testPdkConnectionPopulatesSchemaWhenReady() throws Throwable {
        Connections connections = new Connections();
        connections.setName("oracle-ready");
        connections.setPdkType("pdk");
        connections.setConfig(new HashMap<>());

        DatabaseTypeEnum.DatabaseType databaseType = new DatabaseTypeEnum.DatabaseType();
        databaseType.setJarFile("oracle.jar");
        databaseType.setJarRid("rid-1");
        databaseType.setGroup("io.tapdata");
        databaseType.setPdkId("oracle");
        databaseType.setVersion("1.0");

        ConnectionNode connectionNode = mock(ConnectionNode.class);
        when(connectionNode.connectionTest(any())).thenAnswer(invocation -> {
            Consumer<TestItem> consumer = invocation.getArgument(0);
            consumer.accept(new TestItem("Login", TestItem.RESULT_SUCCESSFULLY, null));
            return ConnectionOptions.create();
        });
        when(connectionNode.tableCount()).thenReturn(12);

        PDKIntegration.ConnectionConnectorBuilder builder = mock(PDKIntegration.ConnectionConnectorBuilder.class, RETURNS_SELF);
        when(builder.build()).thenReturn(connectionNode);

        try (MockedStatic<PDKIntegration> pdkMock = mockStatic(PDKIntegration.class);
             MockedStatic<PdkUtil> pdkUtilMock = mockStatic(PdkUtil.class);
             MockedStatic<PDKInvocationMonitor> monitorMock = mockStatic(PDKInvocationMonitor.class)) {
            pdkMock.when(PDKIntegration::createConnectionConnectorBuilder).thenReturn(builder);
            stubPdkInvocationMonitor(monitorMock);

            ConnectionValidateResult result = ConnectionValidator.testPdkConnection(connections, databaseType);

            assertEquals(ValidatorConstant.CONNECTION_STATUS_READY, result.getStatus());
            assertNotNull(result.getSchema());
            assertEquals(12, result.getSchema().getTapTableCount());
            verify(connectionNode, times(1)).tableCount();
        }
    }
}
