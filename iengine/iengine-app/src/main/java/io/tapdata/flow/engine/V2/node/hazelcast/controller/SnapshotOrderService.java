package io.tapdata.flow.engine.V2.node.hazelcast.controller;

import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.entity.utils.ObjectSerializable;
import io.tapdata.exception.TapCodeException;
import io.tapdata.utils.ErrorCodeUtils;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * @author samuel
 * @Description
 * @create 2023-05-12 15:54
 **/
public class SnapshotOrderService {
	public static final String SNAPSHOT_ORDER_LIST_KEY = "SNAPSHOT_ORDER_LIST";
	public static final String MERGE_MODE_KEY = "mergeMode";
	public static final String MERGE_MODE_TRUSTED_KEY = "mergeModeTrusted";
	private final Map<String, SnapshotOrderController> controllerMap = new ConcurrentHashMap<>();

	public SnapshotOrderController addController(TaskDto taskDto) {
		if (null == taskDto) {
			throw new TapCodeException(SnapshotOrderControllerExCode_21.CREATE_CONTROLLER_TASK_NULL);
		}
		String taskId = taskDto.getId().toHexString();
		Map<String, Object> attrs = taskDto.getAttrs();
		List<NodeControlLayer> snapshotOrderList = null;
		String oldMergeMode = null;
		boolean mergeModeTrusted = false;
		if (null != attrs && attrs.containsKey(SNAPSHOT_ORDER_LIST_KEY)) {
			Object o = attrs.get(SNAPSHOT_ORDER_LIST_KEY);
			byte[] bytes;
			if (o instanceof byte[]) {
				bytes = (byte[]) o;
			} else if (o instanceof String) {
				bytes = Base64.getDecoder().decode((String) o);
			} else {
				throw new TapCodeException(SnapshotOrderControllerExCode_21.SNAPSHOT_ORDER_LIST_FORMAT_ERROR, o.getClass().toString())
						.dynamicDescriptionParameters(o.getClass().toString(), ErrorCodeUtils.truncateData(o));
			}
			Object object = InstanceFactory.instance(ObjectSerializable.class).toObject(bytes);
			if (object instanceof List) {
				snapshotOrderList = (List<NodeControlLayer>) object;
				SnapshotOrderController.init(taskDto, snapshotOrderList);
			} else if (object instanceof Map) {
				Map<String, Object> map = (Map<String, Object>) object;
				Object listObj = map.get(SNAPSHOT_ORDER_LIST_KEY);
				if (listObj instanceof List) {
					snapshotOrderList = (List<NodeControlLayer>) listObj;
					SnapshotOrderController.init(taskDto, snapshotOrderList);
				}
				Object mergeModeObj = map.get(MERGE_MODE_KEY);
				if (mergeModeObj instanceof String) {
					oldMergeMode = (String) mergeModeObj;
				}
				mergeModeTrusted = Boolean.TRUE.equals(map.get(MERGE_MODE_TRUSTED_KEY));
			}
		}
		boolean restoredFromAttrs = snapshotOrderList != null;
		SnapshotOrderController snapshotOrderController = SnapshotOrderController.create(taskDto, snapshotOrderList);
		handleSnapshotOrderMode(taskDto, oldMergeMode, snapshotOrderController.getSnapshotOrderList(), restoredFromAttrs, mergeModeTrusted);
		runningFirstLayer(snapshotOrderController.getSnapshotOrderList());
		controllerMap.remove(taskId);
		controllerMap.put(taskId, snapshotOrderController);
		return snapshotOrderController;
	}

	protected static void handleSnapshotOrderMode(TaskDto taskDto, String oldMergeMode, List<NodeControlLayer> snapshotOrderList) {
		handleSnapshotOrderMode(taskDto, oldMergeMode, snapshotOrderList, false, true);
	}

	protected static void handleSnapshotOrderMode(TaskDto taskDto, String oldMergeMode, List<NodeControlLayer> snapshotOrderList, boolean restoredFromAttrs) {
		handleSnapshotOrderMode(taskDto, oldMergeMode, snapshotOrderList, restoredFromAttrs, true);
	}

	public static String normalizeMergeMode(String mergeMode) {
		if (StringUtils.isBlank(mergeMode) || !StringUtils.equalsAny(mergeMode, MergeTableNode.MAIN_TABLE_FIRST_MERGE_MODE, MergeTableNode.SUB_TABLE_FIRST_MERGE_MODE)) {
			return MergeTableNode.MAIN_TABLE_FIRST_MERGE_MODE;
		}
		return mergeMode;
	}

	protected static void handleSnapshotOrderMode(TaskDto taskDto, String oldMergeMode, List<NodeControlLayer> snapshotOrderList, boolean restoredFromAttrs, boolean mergeModeTrusted) {
		List<Node> nodes = taskDto.getDag().getNodes();
		Node<?> foundNode = nodes.stream().filter(node -> node instanceof MergeTableNode).findFirst().orElse(null);
		if (foundNode instanceof MergeTableNode) {
			MergeTableNode mergeTableNode = (MergeTableNode) foundNode;
			String mergeMode = normalizeMergeMode(mergeTableNode.getMergeMode());
			String normalizedOldMergeMode = null == oldMergeMode ? null : normalizeMergeMode(oldMergeMode);
			boolean legacyUntrustedMainToSub = !mergeModeTrusted
					&& MergeTableNode.MAIN_TABLE_FIRST_MERGE_MODE.equals(normalizedOldMergeMode)
					&& MergeTableNode.SUB_TABLE_FIRST_MERGE_MODE.equals(mergeMode);
			if (null != normalizedOldMergeMode && !mergeMode.equals(normalizedOldMergeMode) && !legacyUntrustedMainToSub) {
				throw new TapCodeException(SnapshotOrderControllerExCode_21.CANNOT_CHANGE_MERGE_MODE_WITH_OUT_RESET, String.format("Last merge mode: %s, current merge mode: %s", normalizedOldMergeMode, mergeTableNode.getMergeMode()))
						.dynamicDescriptionParameters(normalizedOldMergeMode, mergeTableNode.getMergeMode());
			}
			if (!restoredFromAttrs) {
				if (MergeTableNode.SUB_TABLE_FIRST_MERGE_MODE.equals(mergeMode) && CollectionUtils.isNotEmpty(snapshotOrderList)) {
					Collections.reverse(snapshotOrderList);
				}
			} else if (legacyUntrustedMainToSub && CollectionUtils.size(snapshotOrderList) > 1) {
				List<NodeControlLayer> expectedMainFirst = new ArrayList<>();
				SnapshotOrderController.recursiveBuildSnapshotOrderListByMergeNode(
						mergeTableNode.getMergeProperties(), expectedMainFirst, mergeTableNode, 1);
				if (expectedMainFirst.size() == snapshotOrderList.size()) {
					List<Set<String>> actualLayerIds = extractLayerNodeIds(snapshotOrderList);
					List<Set<String>> expectedMainIds = extractLayerNodeIds(expectedMainFirst);
					List<Set<String>> expectedSubIds = new ArrayList<>(expectedMainIds);
					Collections.reverse(expectedSubIds);
					if (!actualLayerIds.equals(expectedSubIds) && actualLayerIds.equals(expectedMainIds)) {
						Collections.reverse(snapshotOrderList);
					}
				}
			}
		}
	}

	private static List<Set<String>> extractLayerNodeIds(List<NodeControlLayer> layers) {
		List<Set<String>> result = new ArrayList<>(layers.size());
		for (NodeControlLayer layer : layers) {
			Set<String> ids = new HashSet<>();
			if (layer != null && CollectionUtils.isNotEmpty(layer.getNodeControllers())) {
				for (NodeController nc : layer.getNodeControllers()) {
					if (nc != null && nc.getNode() != null && nc.getNode().getId() != null) {
						ids.add(nc.getNode().getId());
					}
				}
			}
			result.add(ids);
		}
		return result;
	}

	private static void runningFirstLayer(List<NodeControlLayer> snapshotOrderList) {
		if (CollectionUtils.isEmpty(snapshotOrderList)) {
			return;
		}
		boolean activeLayerFound = false;
		for (NodeControlLayer layer : snapshotOrderList) {
			if (layer == null) {
				continue;
			}
			List<NodeController> controllers = layer.getNodeControllers();
			boolean allFinished = CollectionUtils.isEmpty(controllers)
					|| controllers.stream().allMatch(nc -> nc.getStatus().get() == NodeController.FINISH);
			if (allFinished) {
				layer.getFinish().set(true);
				continue;
			}
			layer.getFinish().set(false);
			if (!activeLayerFound) {
				activeLayerFound = true;
				for (NodeController nc : controllers) {
					if (nc.getStatus().get() != NodeController.FINISH) {
						nc.running();
					}
				}
			} else {
				for (NodeController nc : controllers) {
					if (nc.getStatus().get() != NodeController.FINISH) {
						nc.waitRun();
					}
				}
			}
		}
	}

	public SnapshotOrderController getController(String taskId) {
		return controllerMap.get(taskId);
	}

	public boolean removeController(String taskId) {
		return null != controllerMap.remove(taskId);
	}

	public static SnapshotOrderService getInstance() {
		return Singleton.INSTANCE.getInstance();
	}

	private enum Singleton {
		INSTANCE;
		private final SnapshotOrderService instance;

		Singleton() {
			instance = new SnapshotOrderService();
		}

		public SnapshotOrderService getInstance() {
			return instance;
		}
	}
}
