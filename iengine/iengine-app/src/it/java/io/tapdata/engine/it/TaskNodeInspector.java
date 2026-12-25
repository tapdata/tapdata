package io.tapdata.engine.it;

import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.core.api.ConnectorNode;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 运行中引擎节点内省助手（支撑 12 条防假绿红线 #4 与 #6）。
 *
 * <p>基于 {@link ConnectorNodeService} 真实注册表读取节点 {@code associateId}
 * （格式：{@code <HazelcastNodeSimpleClassName>_<nodeId>_<timestamp>}）以及节点关联信息，
 * 避免“分片读静默退化为普通读”或“并发写静默关闭”类假通过。
 */
public final class TaskNodeInspector {

    private TaskNodeInspector() {
    }

    /**
     * 解析指定任务节点的真实运行时引擎节点类名（如 {@code HazelcastSourcePartitionReadDataNode}
     * 或 {@code HazelcastSourcePdkDataNode}），未注册时返回 {@code null}。
     */
    public static String findNodeClassSimpleName(String taskId, String nodeId) {
        ConnectorNode node = findConnectorNode(taskId, nodeId);
        if (node == null || node.getAssociateId() == null) {
            return null;
        }
        String associateId = node.getAssociateId();
        String marker = "_" + nodeId + "_";
        int idx = associateId.indexOf(marker);
        return idx > 0 ? associateId.substring(0, idx) : associateId;
    }

    /** 轮询等待节点注册完成并返回其运行时简单类名。 */
    public static String awaitNodeClassSimpleName(String taskId, String nodeId, long timeoutSeconds) {
        long deadline = System.currentTimeMillis() + timeoutSeconds * 1000L;
        while (System.currentTimeMillis() < deadline) {
            String simpleName = findNodeClassSimpleName(taskId, nodeId);
            if (simpleName != null) {
                return simpleName;
            }
            try {
                Thread.sleep(200L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while inspecting node: " + taskId + "/" + nodeId, e);
            }
        }
        throw new IllegalStateException("Timed out waiting node registration: task=" + taskId + " node=" + nodeId);
    }

    /** 返回当前注册在 {@link ConnectorNodeService} 中指定任务的全部 {@code associateId}。 */
    public static List<String> listAssociateIds(String taskId) {
        List<String> ids = new ArrayList<>();
        for (ConnectorNode cn : allConnectorNodes()) {
            if (cn != null && taskId.equals(cn.getDagId()) && cn.getAssociateId() != null) {
                ids.add(cn.getAssociateId());
            }
        }
        return ids;
    }

    private static ConnectorNode findConnectorNode(String taskId, String nodeId) {
        for (ConnectorNode cn : allConnectorNodes()) {
            if (cn == null || !taskId.equals(cn.getDagId())) {
                continue;
            }
            String associateId = cn.getAssociateId();
            if (associateId != null && associateId.contains("_" + nodeId + "_")) {
                return cn;
            }
        }
        return null;
    }

    private static List<ConnectorNode> allConnectorNodes() {
        try {
            Field field = ConnectorNodeService.class.getDeclaredField("connectorNodeMap");
            field.setAccessible(true);
            Map<?, ?> map = (Map<?, ?>) field.get(ConnectorNodeService.getInstance());
            List<ConnectorNode> nodes = new ArrayList<>(map.size());
            for (Object holder : map.values()) {
                Method getConnectorNode = holder.getClass().getDeclaredMethod("getConnectorNode");
                getConnectorNode.setAccessible(true);
                nodes.add((ConnectorNode) getConnectorNode.invoke(holder));
            }
            return nodes;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Read ConnectorNodeService.connectorNodeMap failed", e);
        }
    }
}
