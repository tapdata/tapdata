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
	private final Map<String, FilePreviewConnector> fileConnectors = new HashMap<>();
	private Map<String, TapTableMap<String, TapTable>> tapTableMapHashMap;

	void openFileConnector(TableNode table, PreviewConnectionInfo info, TapTableMap<String, TapTable> tables) {
		fileConnectors.computeIfAbsent(table.getId(), nodeId -> FilePreviewConnector.open(taskDto, table, info, tables));
	}

	public String getSourceAssociateId(TableNode table) {
		FilePreviewConnector connector = fileConnectors.get(table.getId());
		if (connector != null) {
			return connector.getAssociateId();
		}
		PreviewConnectionInfo info = nodeConnectionInfoMap.get(table.getConnectionId());
		if (info == null || info.getAssociateId() == null ||
				(FilePreviewConnector.isCandidate(taskDto, table) && FilePreviewConnector.isFile(info.getConnections()))) {
			throw new IllegalStateException("Missing preview connector for source " + table.getId());
		}
		return info.getAssociateId();
	}

	void closeFileConnectors() {
		fileConnectors.values().forEach(FilePreviewConnector::close);
		fileConnectors.clear();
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
