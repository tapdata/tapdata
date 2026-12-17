package com.tapdata.tm.commons.util;

import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.parser.DefaultJSONParser;
import com.alibaba.fastjson.parser.ParserConfig;
import com.alibaba.fastjson.parser.deserializer.ObjectDeserializer;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.*;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.core.util.DefaultPrettyPrinter;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.databind.node.IntNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.TypeAdapter;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonWriter;
import com.tapdata.manager.common.utils.Utils;
import io.tapdata.entity.schema.partition.type.TapPartitionType;
import io.tapdata.entity.schema.type.TapType;
import lombok.extern.slf4j.Slf4j;
import ognl.Ognl;
import ognl.OgnlContext;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.Type;
import java.util.Map;
import java.util.Objects;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicReference;

@Slf4j
public class JsonUtil {
	private static Gson gson = null;
	private static boolean _pretty = false;
	private static final AtomicReference<ObjectMapper> OBJECT_MAPPER = new AtomicReference<>();

	public JsonUtil() {
	}

	private static Gson buildGson() {
		if (gson == null) {
			GsonBuilder builder = new GsonBuilder();
			builder.registerTypeAdapter(TimeZone.class, new TimeZoneAdapter());
            builder.registerTypeAdapter(java.time.Instant.class, new TypeAdapter<java.time.Instant>() {
                @Override
                public void write(JsonWriter out, java.time.Instant value) throws IOException {
                    if (value == null) {
                        out.nullValue();
                    } else {
                        out.value(value.toString());
                    }
                }

                @Override
                public java.time.Instant read(JsonReader in) throws IOException {
                    if (in.peek() == com.google.gson.stream.JsonToken.NULL) {
                        in.nextNull();
                        return null;
                    }
                    return java.time.Instant.parse(in.nextString());
                }
            });
			if (_pretty) {
				builder.setPrettyPrinting();
			}

			gson = builder.create();
		}

		return gson;
	}

	private static ObjectMapper buildObjectMapper() {
		ObjectMapper mapper = OBJECT_MAPPER.get();
		if (mapper != null) {
			return mapper;
		}
		ObjectMapper created = createObjectMapper();
		if (OBJECT_MAPPER.compareAndSet(null, created)) {
			return created;
		}
		return OBJECT_MAPPER.get();
	}

	private static ObjectMapper createObjectMapper() {
		ObjectMapper mapper = new ObjectMapper();
		mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
		mapper.configure(SerializationFeature.FAIL_ON_EMPTY_BEANS, false);
		mapper.setSerializationInclusion(JsonInclude.Include.NON_NULL);
		if (_pretty) {
			mapper.setDefaultPrettyPrinter(new DefaultPrettyPrinter());
		}
		SimpleModule simpleModule = new SimpleModule();
		simpleModule.addDeserializer(TapType.class, new TapTypeDeserializer());
		simpleModule.addDeserializer(TapPartitionType.class, new TapPartitionTypeDeserializer());

		mapper.registerModule(simpleModule);
		mapper.registerModule(new JavaTimeModule());
		return mapper;
	}

	public static void setPretty(boolean pretty) {
		_pretty = pretty;
		buildGson();
	}

	public static <T> T parseJson(String json, Type type) {
		return json != null ? buildGson().fromJson(json, type) : null;
	}

	public static <T> T parseJson(String json, Class<T> clazz) {
		return json == null ? null : buildGson().fromJson(json, clazz);
	}

	public static String toJson(Object data) {
		return buildGson().toJson(data);
	}

	public static <T> T loadJsonFromClasspath(String resource, Type type) throws IOException {
		InputStream in = JsonUtil.class.getResourceAsStream(resource);
		return in == null ? null : buildGson().fromJson(new InputStreamReader(in), type);
	}

	public static <T> T parseJsonUseJackson(String json, TypeReference<T> typeReference) {
		if (json == null) {
			return null;
		} else {
			ObjectMapper objectMapper = buildObjectMapper();

			try {
				return objectMapper.readValue(json, typeReference);
			} catch (JsonProcessingException var4) {
				throw new RuntimeException(var4);
			}
		}

	}

	public static <T> T parseJsonUseJackson(String json, Class<T> clazz) {
		if (json == null) {
			return null;
		} else {
			ObjectMapper objectMapper = buildObjectMapper();

			try {
				return objectMapper.readValue(json, clazz);
			} catch (JsonProcessingException var4) {
				log.error("Failed to parse json to {}: {}", clazz, var4.getMessage(), var4);
				return null;
			}
		}
	}

	/** Same as {@link #parseJsonUseJackson(String, Class)}, but lets the caller handle a parse failure instead of logging it. */
	public static <T> T parseJsonUseJacksonOrThrow(String json, Class<T> clazz) throws JsonProcessingException {
		return json == null ? null : buildObjectMapper().readValue(json, clazz);
	}

	/** Binds an already-parsed Jackson tree using JsonUtil's configured ObjectMapper. */
	public static <T> T treeToValueOrThrow(TreeNode treeNode, Class<T> clazz) throws JsonProcessingException {
		return treeNode == null ? null : buildObjectMapper().treeToValue(treeNode, clazz);
	}

	/** Serializes without printing Jackson's exception or the input value. */
	public static String toJsonUseJacksonOrThrow(Object object) throws JsonProcessingException {
		return object == null ? "" : buildObjectMapper().writeValueAsString(object);
	}

	public static String toJsonUseJackson(Object object) {
		if (object == null) {
			return "";
		} else {
			ObjectMapper objectMapper = buildObjectMapper();

			try {
				return objectMapper.writeValueAsString(object);
			} catch (JsonProcessingException var3) {
				var3.printStackTrace();
				return null;
			}
		}
	}

	public static <T> T map2PojoUseJackson(Map<String, Object> map, Class<T> className) {
		if (null == map || null == className) return null;
		ObjectMapper objectMapper = buildObjectMapper();
		return objectMapper.convertValue(map, className);
	}

	public static <T> T map2PojoUseJackson(Map<String, Object> map, TypeReference<T> typeReference) {
		if (null == map || null == typeReference) return null;
		ObjectMapper objectMapper = buildObjectMapper();
		return objectMapper.convertValue(map, typeReference);
	}

	static class TapTypeDeserializer extends JsonDeserializer<TapType> {
		@Override
		public TapType deserialize(JsonParser p, DeserializationContext ctxt) throws IOException, JsonProcessingException {
			ObjectCodec codec = p.getCodec();
			TreeNode treeNode = codec.readTree(p);
			TreeNode typeName = treeNode.get("typeName");
			Class<? extends TapType> tapTypeClass = null;
			if (typeName instanceof TextNode && !((TextNode) typeName).asText().trim().isEmpty()) {
				tapTypeClass = TapType.getTapTypeClass(((TextNode) typeName).asText());
				if (tapTypeClass == null) {
					throw new RuntimeException("Unsupported tap typeName: " + typeName);
				}
			}
			int typeInt = -1;
			if (tapTypeClass == null) {
				TreeNode type = treeNode.get("type");
				if (!(type instanceof IntNode)) {
					throw new RuntimeException("Unsupported tap type payload: " + treeNode);
				}
				typeInt = (int) ((IntNode) type).numberValue();
				tapTypeClass = TapType.getTapTypeClass((byte) typeInt);
			}
			if (null != tapTypeClass) {
				return codec.treeToValue(treeNode, tapTypeClass);
			} else {
				throw new RuntimeException("Unsupported tap type: " + typeInt);
			}
		}
	}

	static class TimeZoneAdapter extends TypeAdapter<TimeZone> {
		@Override
		public void write(JsonWriter out, TimeZone value) throws IOException {
			if (value == null) {
				out.nullValue();
			} else {
				out.value(value.getID()); // 使用 ID 字符串序列化
			}
		}

		@Override
		public TimeZone read(JsonReader in) throws IOException {
			String timeZoneId = in.nextString();
			return TimeZone.getTimeZone(timeZoneId); // 根据 ID 反序列化
		}
	}

	public static class TapPartitionTypeDeserializer extends JsonDeserializer<TapPartitionType> {
		@Override
		public TapPartitionType deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
			ObjectCodec codec = p.getCodec();
			TreeNode treeNode = codec.readTree(p);
			if (null == treeNode) return null;
			TextNode partitionTypeNode = (TextNode) treeNode.get(TapPartitionType.KEY_NAME);
			if (null == partitionTypeNode) return null;
			String type = partitionTypeNode.textValue();
			Class<? extends TapPartitionType> tapTypeClass = TapPartitionType.getTapPartitionTypeClass(type);
			if (Objects.isNull(tapTypeClass)) {
				throw new IllegalArgumentException("Unsupported tap type: " + type);
			} else {
				return codec.treeToValue(treeNode, tapTypeClass);
			}
		}
	}

	public static <T> T getValue(Map map, String path, Class<T> clazz) throws Exception {
		OgnlContext ctx = new OgnlContext();
		ctx.setRoot(map);
		return (T) Ognl.getValue(path, ctx, ctx.getRoot());
	}

	static {
		ParserConfig.getGlobalInstance().putDeserializer(TapPartitionType.class, new ObjectDeserializer() {
			@Override
			public TapPartitionType deserialze(DefaultJSONParser parser, Type type, Object fieldName) {
				JSONObject jsonObject = parser.parseObject(JSONObject.class);
				if (null == jsonObject) return null;
				String typeStr = jsonObject.getString(TapPartitionType.KEY_NAME);
				if (null == typeStr) return null;
				return jsonObject.toJavaObject(TapPartitionType.getTapPartitionTypeClass(typeStr));
			}

			@Override
			public int getFastMatchToken() {
				return 0;
			}
		});
	}
}
