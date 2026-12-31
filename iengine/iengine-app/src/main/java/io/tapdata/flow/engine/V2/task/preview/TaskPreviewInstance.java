package io.tapdata.flow.engine.V2.task.preview;

import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.task.TaskClient;
import io.tapdata.flow.engine.V2.task.preview.entity.PreviewConnectionInfo;
import io.tapdata.schema.TapTableMap;

import java.util.HashMap;
import java.util.Map;

/**
 * @author samuel
 * @Description
 * @create 2024-09-26 18:09
 **/
public class TaskPreviewInstance {
	private TaskDto taskDto;
	private TaskPreviewResultVO taskPreviewResultVO;
	private TaskClient<?> taskClient;
	private PreviewReadOperationQueue previewReadOperationQueue;
	private Map<String, PreviewConnectionInfo> nodeConnectionInfoMap = new HashMap<>();
	private Map<String, FilePreviewConnector> fileConnectors;
	private Map<String, TapTableMap<String, TapTable>> tapTableMapHashMap;

	void openFileConnector(TableNode table, PreviewConnectionInfo info, TapTableMap<String, TapTable> tables) {
		if (fileConnectors == null) {
			fileConnectors = new HashMap<>();
		}
		// Reserve the source before opening it. A failed or closed source must never use a shared node.
		fileConnectors.putIfAbsent(table.getId(), null);
		fileConnectors.computeIfAbsent(table.getId(), id -> FilePreviewConnector.open(taskDto, table, info, tables));
	}

	public boolean hasDedicatedFileSource(String nodeId) {
		return fileConnectors != null && fileConnectors.containsKey(nodeId);
	}

	public synchronized String requireFileAssociateId(String nodeId) {
		FilePreviewConnector connector = fileConnectors == null ? null : fileConnectors.get(nodeId);
		if (connector == null) {
			throw new IllegalStateException("Missing preview connector for source " + nodeId);
		}
		return connector.getAssociateId();
	}

	boolean hasFileConnectors() {
		return fileConnectors != null;
	}

	public void closeFileConnector(String nodeId) {
		if (!hasDedicatedFileSource(nodeId)) {
			return;
		}
		FilePreviewConnector connector;
		synchronized (this) {
			// Claim the connector once, keeping the key to prevent fallback to a shared node.
			connector = fileConnectors.replace(nodeId, null);
		}
		if (connector != null) {
			connector.close();
		}
	}

	void closeFileConnectors() {
		fileConnectors.keySet().forEach(this::closeFileConnector);
	}

	public TaskDto getTaskDto() {
		return taskDto;
	}

	public void setTaskDto(TaskDto taskDto) {
		this.taskDto = taskDto;
	}

	public TaskPreviewResultVO getTaskPreviewResultVO() {
		return taskPreviewResultVO;
	}

	public void setTaskPreviewResultVO(TaskPreviewResultVO taskPreviewResultVO) {
		this.taskPreviewResultVO = taskPreviewResultVO;
	}

	public TaskClient<?> getTaskClient() {
		return taskClient;
	}

	public void setTaskClient(TaskClient<?> taskClient) {
		this.taskClient = taskClient;
	}

	public PreviewReadOperationQueue getPreviewReadOperationQueue() {
		return previewReadOperationQueue;
	}

	public void setPreviewReadOperationQueue(PreviewReadOperationQueue previewReadOperationQueue) {
		this.previewReadOperationQueue = previewReadOperationQueue;
	}

	public Map<String, PreviewConnectionInfo> getNodeConnectionInfoMap() {
		return nodeConnectionInfoMap;
	}

	public void setNodeConnectionInfoMap(Map<String, PreviewConnectionInfo> nodeConnectionInfoMap) {
		this.nodeConnectionInfoMap = nodeConnectionInfoMap;
	}

	public Map<String, TapTableMap<String, TapTable>> getTapTableMapHashMap() {
		return tapTableMapHashMap;
	}

	public void setTapTableMapHashMap(Map<String, TapTableMap<String, TapTable>> tapTableMapHashMap) {
		this.tapTableMapHashMap = tapTableMapHashMap;
	}
}
