package com.tapdata.tm.base.convert;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.ObjectCodec;
import com.fasterxml.jackson.core.TreeNode;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.UnknownNode;
import com.tapdata.tm.commons.util.JsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;


/**
 * @Author: Zed
 * @Date: 2021/11/6
 * @Description:
 */
public class NodeDeserialize extends JsonDeserializer<List<Node>> {
	private static final Logger logger = LoggerFactory.getLogger(NodeDeserialize.class);
	/** Types already reported at WARN; task lists are read repeatedly, so each type is reported once. */
	private static final Set<String> WARNED_UNKNOWN_TYPES = ConcurrentHashMap.newKeySet();
	private static final int MAX_WARNED_UNKNOWN_TYPES = 1000;

	@Override
	public List<Node> deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
		ObjectCodec codec = p.getCodec();
		TreeNode treeNode = codec.readTree(p);
		if (treeNode == null || (treeNode instanceof JsonNode jsonNode && jsonNode.isNull())) {
			return Collections.emptyList();
		}
		if (!(treeNode instanceof ArrayNode arrayNode)) {
			return ctxt.reportInputMismatch(List.class, "Expected JSON array for DAG nodes, got %s", treeNode.asToken());
		}
		List<Node> nodes = new ArrayList<>(arrayNode.size());
		for (JsonNode item : arrayNode) {
			if (item == null || item.isNull()) {
				continue;
			}
			if (!item.isObject()) {
				return ctxt.reportInputMismatch(List.class, "Expected JSON object for DAG node element, got %s", item.asToken());
			}
			JsonNode typeNode = item.get("type");
			if (typeNode == null || typeNode.isNull()) {
				continue;
			}
			if (!typeNode.isTextual()) {
				return ctxt.reportInputMismatch(List.class, "Expected textual 'type' field in DAG node, got %s", typeNode.asToken());
			}
			String type = typeNode.asText();
			if (StringUtils.isBlank(type)) {
				continue;
			}
			Class<? extends Node> clazz = DAG.getClassByType(type);
			if (clazz != null) {
				nodes.add(toRegisteredNode(item, type, clazz));
			} else if (DAG.isNodeTypeRegistrationFailed(type)) {
				// An environment problem, not data from another version: do not hide it behind UnknownNode.
				throw new IllegalStateException(String.format("DAG node type '%s' (node id: %s) is not available because DAG node "
						+ "type registration failed, see the TM startup log for 'Unable to load class' or 'DAG node type scan failed'",
						type, nodeIdValue(item)));
			} else {
				nodes.add(toUnknownNode(item, type));
			}
		}
		return nodes;
	}

	/**
	 * A registered type whose properties this version cannot bind (e.g. an enum constant such as a new {@code catalog}
	 * added by a newer build) is kept as {@link UnknownNode} with its raw properties, so the node is not dropped when
	 * the task is written back.
	 */
	private static Node<?> toRegisteredNode(JsonNode item, String type, Class<? extends Node> clazz) {
		String reason;
		try {
			Node<?> node = JsonUtil.treeToValueOrThrow(item, clazz);
			if (node != null) {
				return node;
			}
			reason = "parsed as null";
		} catch (JsonProcessingException | IllegalArgumentException e) {
			reason = e instanceof JsonProcessingException jpe ? jpe.getOriginalMessage() : e.getMessage();
		}
		Object nodeId = nodeIdValue(item);
		if (firstWarning(type)) {
			logger.warn("DAG node {} of type '{}' has properties this version cannot read ({}), keep its original data as "
					+ "UnknownNode; tasks containing it cannot be started or scheduled. Further such nodes of this type are "
					+ "logged at debug level", nodeId, type, reason);
		} else {
			logger.debug("DAG node {} of type '{}' has properties this version cannot read ({}), keep its original data as "
					+ "UnknownNode", nodeId, type, reason);
		}
		return UnknownNode.fromRawProperties(toRawMap(item));
	}

	/**
	 * Unregistered types (e.g. left by a development build) keep their data instead of failing the whole DAG.
	 * Never returns null: if some property cannot be bound (e.g. an enum constant added by a newer build), the
	 * raw properties are kept without binding, so the node is not dropped when the task is written back.
	 */
	private static UnknownNode toUnknownNode(JsonNode item, String type) {
		Object nodeId = nodeIdValue(item);
		if (firstWarning(type)) {
			logger.warn("Unknown DAG node type '{}' (node id: {}), keep its original data as UnknownNode; tasks containing it "
					+ "cannot be started or scheduled. Further nodes of this type are logged at debug level", type, nodeId);
		} else {
			logger.debug("Unknown DAG node type '{}' (node id: {}), keep its original data as UnknownNode", type, nodeId);
		}
		try {
			UnknownNode node = JsonUtil.treeToValueOrThrow(item, UnknownNode.class);
			if (node != null) {
				return node;
			}
		} catch (JsonProcessingException | IllegalArgumentException e) {
			logger.debug("Node {} of unknown type '{}' cannot be bound, keep its raw properties: {}", nodeId, type, e.getMessage());
		}
		return UnknownNode.fromRawProperties(toRawMap(item));
	}

	private static Object nodeIdValue(JsonNode item) {
		JsonNode idNode = item.get("id");
		if (idNode == null || idNode.isNull()) {
			return null;
		}
		return idNode.isValueNode() ? idNode.asText() : idNode.toString();
	}

	private static Map<String, Object> toRawMap(JsonNode item) {
		Map<String, Object> raw = new LinkedHashMap<>();
		Iterator<Map.Entry<String, JsonNode>> fields = item.fields();
		while (fields.hasNext()) {
			Map.Entry<String, JsonNode> entry = fields.next();
			raw.put(entry.getKey(), toRawValue(entry.getValue()));
		}
		return raw;
	}

	private static Object toRawValue(JsonNode node) {
		if (node == null || node.isNull() || node.isMissingNode()) {
			return null;
		}
		if (node.isObject()) {
			return toRawMap(node);
		}
		if (node.isArray()) {
			List<Object> list = new ArrayList<>(node.size());
			for (JsonNode element : node) {
				list.add(toRawValue(element));
			}
			return list;
		}
		if (node.isTextual()) {
			return node.asText();
		}
		if (node.isBoolean()) {
			return node.booleanValue();
		}
		if (node.isNumber()) {
			return node.numberValue();
		}
		return node.asText();
	}

	private static boolean firstWarning(String type) {
		return WARNED_UNKNOWN_TYPES.size() < MAX_WARNED_UNKNOWN_TYPES && WARNED_UNKNOWN_TYPES.add(type);
	}
}
