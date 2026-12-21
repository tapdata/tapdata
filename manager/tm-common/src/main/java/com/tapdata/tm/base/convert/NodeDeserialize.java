package com.tapdata.tm.base.convert;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.TreeNode;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;


/**
 * @Author: Zed
 * @Date: 2021/11/6
 * @Description:
 */
public class NodeDeserialize extends JsonDeserializer<List<Node>> {
	@Override
	@SuppressWarnings("unchecked")
	public List<Node> deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
		TreeNode treeNode = p.getCodec().readTree(p);
		if (treeNode == null || (treeNode instanceof JsonNode && ((JsonNode) treeNode).isNull())) {
			return null;
		}
		if (!treeNode.isArray()) {
			return (List<Node>) ctxt.reportInputMismatch(List.class, "Expected JSON array for DAG nodes");
		}
		ArrayNode arrayNode = (ArrayNode) treeNode;
		List<Node> nodes = new ArrayList<>(arrayNode.size());
		for (int i = 0; i < arrayNode.size(); i++) {
			JsonNode item = arrayNode.get(i);
			if (item == null || item.isNull()) {
				continue;
			}
			if (!item.isObject()) {
				return (List<Node>) ctxt.reportInputMismatch(Node.class, "Expected JSON object for DAG node at index %d", i);
			}
			JsonNode typeNode = item.get("type");
			if (typeNode == null || typeNode.isNull()) {
				continue;
			}
			if (!typeNode.isTextual()) {
				return (List<Node>) ctxt.reportInputMismatch(String.class, "Expected text 'type' field for DAG node at index %d", i);
			}
			String type = typeNode.asText();
			if (StringUtils.isBlank(type)) {
				continue;
			}
			Class<? extends Node> clazz = DAG.getClassByType(type);
			if (clazz == null) {
				continue;
			}
			nodes.add(JsonUtil.treeToValue(item, clazz));
		}
		return nodes;
	}
}