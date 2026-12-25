package io.tapdata.services;
import com.tapdata.constant.BeanUtil;
import com.tapdata.constant.ConnectionUtil;
import com.tapdata.entity.Connections;
import com.tapdata.entity.DatabaseTypeEnum;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.mongo.HttpClientMongoOperator;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.flow.engine.V2.entity.EmptyMap;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskService;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.core.monitor.PDKInvocationMonitor;
import io.tapdata.schema.EmptyTapTableMap;
import io.tapdata.service.skeleton.annotation.RemoteService;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import com.tapdata.tm.commons.inspect.CustomQueryConfig;
import com.tapdata.tm.commons.inspect.CustomQueryRequest;
import io.tapdata.inspect.CustomQueryRunner;
import org.apache.commons.collections4.MapUtils;

@RemoteService
public class CustomQueryPreviewService {
    static final long CANCEL_TOMBSTONE_TTL_MILLIS = 60_000L;
    static final int MAX_CANCEL_TOMBSTONES = 1024;
    static final ConcurrentHashMap<String, PreviewCancellation> ACTIVE_PREVIEWS = new ConcurrentHashMap<>();
    static final LinkedHashMap<String, Long> CANCELLED_TOMBSTONES = new LinkedHashMap<>();

    public boolean cancel(String requestId) {
        if (requestId == null || requestId.isBlank()) return false;
        PreviewCancellation cancellation;
        synchronized (CANCELLED_TOMBSTONES) {
            cancellation = ACTIVE_PREVIEWS.get(requestId);
            if (cancellation == null) {
                recordCancelledTombstone(requestId, System.currentTimeMillis());
                return false;
            }
        }
        cancellation.cancel();
        return true;
    }

    public CustomQueryConfig.Snapshot test(CustomQueryRequest request) {
        request.validate();
        String requestId = request.getRequestId();
        PreviewCancellation cancellation = null;
        if (requestId != null && !requestId.isBlank()) {
            synchronized (CANCELLED_TOMBSTONES) {
                if (consumeCancelledTombstone(requestId, System.currentTimeMillis())) {
                    throw new CancellationException("Custom query cancelled");
                }
                cancellation = new PreviewCancellation();
                PreviewCancellation previous = ACTIVE_PREVIEWS.putIfAbsent(requestId, cancellation);
                if (previous != null) throw new IllegalStateException("Duplicate custom query preview request id");
            }
        }
        String associateId = "inspect_preview_" + UUID.randomUUID();
        ConnectorNode node = null;
        boolean cleanupTransferred = false;
        try {
            ClientMongoOperator mongo = BeanUtil.getBean(ClientMongoOperator.class);
            Connections connection = HazelcastTaskService.taskService().getConnection(request.getConnectionId());
            if (connection == null) throw new IllegalArgumentException("Connection is unavailable");
            DatabaseTypeEnum.DatabaseType type = ConnectionUtil.getDatabaseType(mongo, connection.getPdkHash());
            resolveTimezone(request, connection);
            if (!(mongo instanceof HttpClientMongoOperator))
                throw new IllegalStateException("Custom query preview requires the HTTP Mongo operator");
            node = createConnectorNode(associateId, (HttpClientMongoOperator) mongo, type, connection.getConfig());
            PDKInvocationMonitor.invoke(node, PDKMethod.INIT, node::connectorInit, getClass().getSimpleName());
            if (cancellation != null && cancellation.isCancelled()) {
                throw new CancellationException("Custom query cancelled");
            }
            ConnectorNode previewNode = node;
            cleanupTransferred = true;
            CustomQueryConfig.Snapshot snapshot = CustomQueryRunner.execute(node, request, 20, true,
                    new CustomQueryConfig.SideSummary(), () -> release(previewNode, associateId),
                    cancellation == null ? null : cancellation.cancelled,
                    cancellation == null ? null : cancellation::register);
            if (snapshot.getColumns().isEmpty()) throw new IllegalArgumentException("This empty query result has no discoverable columns; test with representative data or use a connector with result metadata support");
            snapshot.setTimezone(request.getTimezone());
            for (Map<String, Object> row : snapshot.getRows()) row.replaceAll((key, value) ->
                    value instanceof java.math.BigDecimal || value instanceof java.math.BigInteger || value instanceof Long
                            ? value.toString() : value);
            CustomQueryConfig schemaConfig = new CustomQueryConfig();
            schemaConfig.setIgnoreCase(request.isIgnoreCase()); schemaConfig.columnNames(snapshot);
            return snapshot;
        } catch (IllegalArgumentException | CancellationException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Custom query test failed: " + e.getMessage(), e);
        } finally {
            if (cancellation != null) {
                synchronized (CANCELLED_TOMBSTONES) {
                    ACTIVE_PREVIEWS.remove(requestId, cancellation);
                }
            }
            if (!cleanupTransferred) release(node, associateId);
        }
    }

    static void recordCancelledTombstone(String requestId, long nowMillis) {
        pruneCancelledTombstones(nowMillis);
        CANCELLED_TOMBSTONES.remove(requestId);
        CANCELLED_TOMBSTONES.put(requestId, nowMillis + CANCEL_TOMBSTONE_TTL_MILLIS);
        while (CANCELLED_TOMBSTONES.size() > MAX_CANCEL_TOMBSTONES) {
            Iterator<String> it = CANCELLED_TOMBSTONES.keySet().iterator();
            if (it.hasNext()) {
                it.next();
                it.remove();
            }
        }
    }

    static boolean consumeCancelledTombstone(String requestId, long nowMillis) {
        pruneCancelledTombstones(nowMillis);
        return CANCELLED_TOMBSTONES.remove(requestId) != null;
    }

    private static void pruneCancelledTombstones(long nowMillis) {
        Iterator<Map.Entry<String, Long>> it = CANCELLED_TOMBSTONES.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<String, Long> entry = it.next();
            if (entry.getValue() <= nowMillis) {
                it.remove();
            } else {
                break;
            }
        }
    }

    static final class PreviewCancellation {
        final AtomicBoolean cancelled = new AtomicBoolean();
        private final AtomicBoolean triggered = new AtomicBoolean();
        private final AtomicReference<Runnable> action = new AtomicReference<>();

        boolean isCancelled() {
            return cancelled.get();
        }

        void register(Runnable runnable) {
            action.set(runnable);
            if (cancelled.get() && triggered.compareAndSet(false, true)) {
                runnable.run();
            }
        }

        void cancel() {
            cancelled.set(true);
            Runnable runnable = action.get();
            if (runnable != null && triggered.compareAndSet(false, true)) {
                runnable.run();
            }
        }
    }

    static void resolveTimezone(CustomQueryRequest request, Connections connection) {
        if (request.getTimezone() == null || request.getTimezone().isBlank()) {
            Object timezone = connection.getConfig() == null ? null : connection.getConfig().get("timezone");
            request.setTimezone(timezone == null || timezone.toString().isBlank() ? "UTC" : timezone.toString());
        }
    }
    private void release(ConnectorNode node, String associateId) {
        try {
            if (node != null) PDKInvocationMonitor.invoke(node, PDKMethod.STOP, node::connectorStop, getClass().getSimpleName());
        } catch (Exception ignored) {
            // Release the association even if the connector cannot stop cleanly.
        } catch (Error e) {
            throw e;
        } catch (Throwable e) {
            throw new IllegalStateException("Cannot stop custom query connector", e);
        } finally {
            PDKIntegration.releaseAssociateId(associateId);
        }
    }
	private ConnectorNode createConnectorNode(String associateId, HttpClientMongoOperator clientMongoOperator,
											  DatabaseTypeEnum.DatabaseType databaseType,
											  Map<String, Object> connectionConfig) {
		try {
			PdkUtil.downloadPdkFileIfNeed(clientMongoOperator,
					databaseType.getPdkHash(), databaseType.getJarFile(), databaseType.getJarRid());
			PDKIntegration.ConnectorBuilder<ConnectorNode> connectorBuilder = PDKIntegration.createConnectorBuilder()
					.withDagId(associateId)
					.withAssociateId(associateId)
					.withConfigContext(null)
					.withGroup(databaseType.getGroup())
					.withVersion(databaseType.getVersion())
					.withPdkId(databaseType.getPdkId())
					.withTableMap(new EmptyTapTableMap())
					.withStateMap(new EmptyMap())
					.withGlobalStateMap(new EmptyMap());
			if (MapUtils.isNotEmpty(connectionConfig)) {
				connectorBuilder.withConnectionConfig(DataMap.create(connectionConfig));
			}
			return connectorBuilder.build();
		} catch (Exception e) {
			throw new RuntimeException("Failed to create custom query connector node, database type: " + databaseType + ", message: " + e.getMessage(), e);
		}
	}

}
