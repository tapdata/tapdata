package io.tapdata.node.pdk;

import com.tapdata.constant.ConnectionUtil;
import com.tapdata.entity.Connections;
import com.tapdata.entity.DatabaseTypeEnum;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.core.api.ConnectorNode;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ConnectorNodeServiceTest {
    @Test
    void loadedMetadataSharesTheExistingCacheWithoutLookingAnythingUp() throws Throwable {
        var service = ConnectorNodeService.getInstance();
        var connection = new Connections();
        connection.setId("0123456789abcdef01234568");
        connection.setPdkHash("shared");
        var type = new DatabaseTypeEnum.DatabaseType();
        String id = ConnectorNodeService.globalAssociateId(connection);
        var callbacks = new AtomicInteger();
        ConnectorNode node = mock(ConnectorNode.class);
        try (var lookups = mockStatic(ConnectionUtil.class); var nodes = mockStatic(PdkUtil.class)) {
            nodes.when(() -> PdkUtil.createNode(anyString(), same(type), any(), eq(id), any(), any(), any(),
                    any(), any(), any(), any(), any(), any(), isNull())).thenReturn(node);
            for (int i = 0; i < 2; i++) {
                service.globalConnectorNode(connection, type, null, null, (result, error) -> {
                    assertNull(error);
                    assertSame(connection, result.getConnections());
                    assertEquals(id, result.getAssociateId());
                    assertSame(node, service.getConnectorNode(id));
                    callbacks.incrementAndGet();
                });
            }
            lookups.verifyNoInteractions();
            assertEquals(2, callbacks.get());
            lookups.when(() -> ConnectionUtil.getConnection(connection.getId(), null)).thenReturn(connection);
            service.globalConnectorNode(connection.getId(), null, null, (result, error) -> {
                assertNull(error);
                assertSame(node, service.getConnectorNode(result.getAssociateId()));
            });
            lookups.verify(() -> ConnectionUtil.getConnection(connection.getId(), null));
            lookups.verify(() -> ConnectionUtil.getDatabaseType("shared"));
            lookups.verifyNoMoreInteractions();
            verify(node).connectorLightInit();
        } finally {
            service.removeConnectorNode(id);
        }
    }

    @Test
    void metadataAndCreationFailuresNotifyOnceAndPropagateCallbackExceptions() {
        var service = ConnectorNodeService.getInstance();
        var connection = new Connections();
        connection.setId("0123456789abcdef01234569");
        var cause = new IllegalStateException("lookup");
        var callbackFailure = new IllegalArgumentException("callback");
        var calls = new AtomicInteger();
        try (var lookups = mockStatic(ConnectionUtil.class); var nodes = mockStatic(PdkUtil.class)) {
            lookups.when(() -> ConnectionUtil.getConnection(connection.getId(), null)).thenReturn(connection);
            lookups.when(() -> ConnectionUtil.getDatabaseType(connection.getPdkHash())).thenThrow(cause);
            service.globalConnectorNode(connection.getId(), null, null, (result, error) -> {
                assertSame(connection, result.getConnections());
                assertNull(result.getAssociateId());
                assertSame(cause, error.getCause());
                calls.incrementAndGet();
            });
            assertEquals(1, calls.get());
            lookups.clearInvocations();
            nodes.when(() -> PdkUtil.createNode(anyString(), any(), any(), anyString(), any(), any(), any(),
                    any(), any(), any(), any(), any(), any(), any())).thenThrow(cause);
            assertSame(callbackFailure, assertThrows(IllegalArgumentException.class, () ->
                    service.globalConnectorNode(connection, null, null, null, (result, error) -> {
                        assertSame(cause, error.getCause());
                        calls.incrementAndGet();
                        throw callbackFailure;
                    })));
            assertEquals(2, calls.get());
            assertNull(service.getConnectorNode(ConnectorNodeService.globalAssociateId(connection)));
            lookups.verifyNoInteractions();
        }
    }


    @Test
    void sharedPreviewNodeHasSavedResourceIdBeforeLightInit() throws Throwable {
        Connections datasource = new Connections();
        datasource.setId("0123456789ABCDEF01234567");
        TapConnectorContext context = new TapConnectorContext(null, null, null, null);
        ConnectorNode node = mock(ConnectorNode.class);
        when(node.getConnectorContext()).thenReturn(context);
        AtomicReference<String> idAtInit = new AtomicReference<>();
        doAnswer(call -> {
            idAtInit.set(context.getInfo().getString(TapConnectorContext.INFO_RESOURCE_ID));
            return null;
        }).when(node).connectorLightInit();

        ConnectorNodeService service = ConnectorNodeService.getInstance();
        try (MockedStatic<ConnectionUtil> connections = mockStatic(ConnectionUtil.class);
             MockedStatic<PdkUtil> nodes = mockStatic(PdkUtil.class)) {
            connections.when(() -> ConnectionUtil.getConnection(datasource.getId(), null)).thenReturn(datasource);
            nodes.when(() -> PdkUtil.createNode(anyString(), any(), any(), anyString(), any(), any(), any(),
                    any(), any(), any(), any(), any(), any(), any())).thenReturn(node);
            nodes.when(() -> PdkUtil.populateConnectionInfo(context, datasource)).thenCallRealMethod();
            for (int lookup = 0; lookup < 2; lookup++) {
                service.globalConnectorNode(datasource.getId(), null, null, (result, error) -> {
                    assertNull(error);
                    assertSame(node, service.getConnectorNode(result.getAssociateId()));
                });
            }
            verify(node).connectorLightInit();
            assertEquals("0123456789abcdef01234567", idAtInit.get());
        } finally {
            service.removeConnectorNode(ConnectorNodeService.globalAssociateId(datasource));
        }
    }
}
