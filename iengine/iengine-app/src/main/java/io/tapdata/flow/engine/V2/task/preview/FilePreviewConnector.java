package io.tapdata.flow.engine.V2.task.preview;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.Connections;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.entity.PdkStateMemoryHashMap;
import io.tapdata.flow.engine.V2.task.preview.entity.PreviewConnectionInfo;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.log.EmptyLog;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.apis.entity.ConnectorCapabilities;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.schema.PdkTableMap;
import io.tapdata.schema.TapTableMap;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.bson.types.ObjectId;

import java.util.HashMap;

/** A light connector owned by one source node for the lifetime of one preview. */
final class FilePreviewConnector implements AutoCloseable {
	private static final Logger logger = LogManager.getLogger(FilePreviewConnector.class);
	private final String associateId;
	private ConnectorNode node;

	private FilePreviewConnector(String associateId) {
		this.associateId = associateId;
	}

	static boolean isCandidate(TaskDto task, TableNode table) {
		return task.isPreviewTask() && !task.isTestTask() && !task.isTestUsingPreview()
				&& table.getNodeConfig() != null && !table.getNodeConfig().isEmpty();
	}

	static boolean isFile(Connections connection) {
		return "pdk".equals(connection.getPdkType()) && connection.getDefinitionTags() != null
				&& connection.getDefinitionTags().contains("File");
	}

	static FilePreviewConnector open(TaskDto task, TableNode table, PreviewConnectionInfo info,
									 TapTableMap<String, TapTable> tables) {
		String id = "FILE_PREVIEW_" + TaskPreviewService.taskPreviewInstanceId(task) + "_" + table.getId();
		FilePreviewConnector connector = new FilePreviewConnector(id);
		Connections connection = info.getConnections();
		try {
			connector.node = PdkUtil.createNode(new ObjectId().toHexString(), info.getDatabaseType(),
					ConnectorConstant.clientMongoOperator, id,
					connection.getConfig() == null ? new HashMap<>() : new HashMap<>(connection.getConfig()),
					new HashMap<>(table.getNodeConfig()), new HashMap<>(), new PdkTableMap(tables),
					new PdkStateMemoryHashMap(), new PdkStateMemoryHashMap(), ConnectorCapabilities.create(),
					null, new EmptyLog(), task);
			PdkUtil.populateConnectionInfo(connector.node.getConnectorContext(), connection);
			connector.node.connectorLightInit();
			ConnectorNodeService.getInstance().putConnectorNode(connector.node);
			return connector;
		} catch (Throwable e) {
			connector.close();
			throw new IllegalStateException("Failed to initialize preview connector for source " + table.getId(), e);
		}
	}

	String getAssociateId() {
		return associateId;
	}

	@Override
	public void close() {
		ConnectorNodeService.getInstance().removeConnectorNode(associateId);
		try {
			if (node != null) {
				node.connectorStop();
			}
		} catch (Throwable e) {
			logger.warn("Failed to stop preview connector {}", associateId, e);
		} finally {
			try {
				PDKIntegration.releaseAssociateId(associateId);
			} catch (Throwable e) {
				logger.warn("Failed to release preview connector {}", associateId, e);
			}
		}
	}
}
