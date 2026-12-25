package com.tapdata.constant;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.tapdata.entity.MysqlJson;
import com.tapdata.entity.values.BooleanNotExist;
import com.tapdata.exception.CompareException;
import io.tapdata.entity.schema.value.DateTime;
import org.apache.commons.lang3.StringUtils;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;

public class CommonUtil {
	private static final int NUM_NEG_INF = -1;
	private static final int NUM_FINITE = 0;
	private static final int NUM_POS_INF = 1;
	private static final int NUM_NAN = 2;

	private static final int RANK_BOOLEAN = 1;
	private static final int RANK_NUMBER = 2;
	private static final int RANK_BINARY = 3;
	private static final int RANK_INSTANT = 4;
	private static final int RANK_STRING = 5;
	private static final int RANK_OBJECT_ID = 6;
	private static final int RANK_OTHER = 7;

	private static final int SORT_TIME_PRECISION = 2;
	private static final ObjectMapper COMPARE_JSON_MAPPER = JSONUtil.mapper.copy()
			.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
			.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

	/**
	 * 比较版本号的大小,前者大则返回一个正数,后者大返回一个负数,相等则返回0
	 *
	 * @param version1
	 * @param version2
	 * @return
	 */
	public static int compareVersion(String version1, String version2) throws Exception {
		if (version1 == null || version2 == null) {
			throw new Exception("compareVersion error:illegal params.");
		}
		String[] versionArray1 = version1.split("\\.");//注意此处为正则匹配，不能用"."；
		String[] versionArray2 = version2.split("\\.");
		int idx = 0;
		int minLength = Math.min(versionArray1.length, versionArray2.length);//取最小长度值
		int diff = 0;
		while (idx < minLength
				&& (diff = versionArray1[idx].length() - versionArray2[idx].length()) == 0//先比较长度
				&& (diff = versionArray1[idx].compareTo(versionArray2[idx])) == 0) {//再比较字符
			++idx;
		}
		//如果已经分出大小，则直接返回，如果未分出大小，则再比较位数，有子版本的为大；
		diff = (diff != 0) ? diff : versionArray1.length - versionArray2.length;
		return diff;
	}

	public static int compareObjects(Object[] val1, Object[] val2,boolean ignoreTimePrecision,String roundingMode) {
		// First, check if both arrays are null
		if (val1 == null && val2 == null) {
			return 0; // Both are null, considered equal
		} else if (val1 == null) {
			return -1; // Only val1 is null, considered less than val2
		} else if (val2 == null) {
			return 1; // Only val2 is null, considered greater than val1
		}

		// Next, compare the lengths of the two arrays
		int len1 = val1.length;
		int len2 = val2.length;

		if (len1 < len2) {
			return -1; // Length of val1 is less than val2, considered less than val2
		} else if (len1 > len2) {
			return 1; // Length of val1 is greater than val2, considered greater than val2
		}

		// If lengths are equal, compare elements one by one
		for (int i = 0; i < len1; i++) {
			Object obj1 = val1[i];
			Object obj2 = val2[i];
			if (obj1 instanceof Boolean && !(obj2 instanceof Boolean)) {
				obj2 = toBoolean(obj2);
				if(obj2 instanceof BooleanNotExist){
					obj2 = null;
				}
			}
			if (obj2 instanceof Boolean && !(obj1 instanceof Boolean)) {
				obj1 = toBoolean(obj1);
				if(obj1 instanceof BooleanNotExist){
					obj1 = null;
				}
			}
			if (obj1 == null && obj2 == null) {
				continue; // Both are null, compare the next element
			} else if (obj1 == null) {
				return -1; // Only obj1 is null, considered less than obj2
			} else if (obj2 == null) {
				return 1; // Only obj2 is null, considered greater than obj1
			}

			obj1 = normalizeSortKey(obj1, ignoreTimePrecision, roundingMode);
			obj2 = normalizeSortKey(obj2, ignoreTimePrecision, roundingMode);
			int rank1 = sortTypeRank(obj1);
			int rank2 = sortTypeRank(obj2);
			if (rank1 != rank2) {
				return Integer.compare(rank1, rank2);
			}
			int result = compareSameRankSortKeys(rank1, obj1, obj2);
			if (result != 0) {
				return result;
			}
		}

		return 0; // Both arrays are equal
	}

	private static Object normalizeSortKey(Object obj, boolean ignoreTimePrecision, String roundingMode) {
		Instant instant = toInstantOrNull(obj);
		if (instant != null) {
			return ignoreTimePrecision ? normalizePrecision(instant, SORT_TIME_PRECISION, roundingMode) : instant;
		}
		if (obj instanceof DateTime dateTime && dateTime.isContainsIllegal()) {
			return dateTime.getIllegalDate();
		}
		if (obj instanceof CharSequence) {
			return obj.toString();
		}
		return obj;
	}

	private static Instant toInstantOrNull(Object obj) {
		if (obj instanceof Instant instant) {
			return instant;
		}
		if (obj instanceof DateTime dateTime) {
			return dateTime.isContainsIllegal() ? null : dateTime.toInstant();
		}
		if (obj instanceof OffsetDateTime offsetDateTime) {
			return offsetDateTime.toInstant();
		}
		if (obj instanceof ZonedDateTime zonedDateTime) {
			return zonedDateTime.toInstant();
		}
		if (obj instanceof Date date) {
			return date.toInstant();
		}
		return null;
	}

	private static int sortTypeRank(Object obj) {
		if (obj instanceof Boolean) {
			return RANK_BOOLEAN;
		}
		if (isNumeric(obj)) {
			return RANK_NUMBER;
		}
		if (obj instanceof byte[]) {
			return RANK_BINARY;
		}
		if (obj instanceof Instant) {
			return RANK_INSTANT;
		}
		if (obj instanceof String) {
			return RANK_STRING;
		}
		if (obj instanceof ObjectId) {
			return RANK_OBJECT_ID;
		}
		return RANK_OTHER;
	}

	@SuppressWarnings("unchecked")
	private static int compareSameRankSortKeys(int rank, Object obj1, Object obj2) {
		return switch (rank) {
			case RANK_BOOLEAN -> Boolean.compare((Boolean) obj1, (Boolean) obj2);
			case RANK_NUMBER -> compareNumbers(obj1, obj2);
			case RANK_BINARY -> Arrays.compareUnsigned((byte[]) obj1, (byte[]) obj2);
			case RANK_INSTANT -> ((Instant) obj1).compareTo((Instant) obj2);
			case RANK_STRING -> ((String) obj1).compareTo((String) obj2);
			case RANK_OBJECT_ID -> ((ObjectId) obj1).compareTo((ObjectId) obj2);
			default -> {
				int classCmp = obj1.getClass().getName().compareTo(obj2.getClass().getName());
				if (classCmp != 0) {
					yield classCmp;
				}
				if (obj1 instanceof Comparable<?>) {
					yield ((Comparable<Object>) obj1).compareTo(obj2);
				}
				yield obj1.toString().compareTo(obj2.toString());
			}
		};
	}

	public static boolean compareInstant(Instant val1, Instant val2, boolean ignoreTimePrecision, String roundingMode) {
		Instant instant1 = val1;
		Instant instant2 = val2;
		if (ignoreTimePrecision) {
			int precision1 = CommonUtil.getValPrecision(instant1);
			int precision2 = CommonUtil.getValPrecision(instant2);
			int minPrecision = Math.min(precision1, precision2);
			Instant norm1 = CommonUtil.normalizePrecision(instant1, minPrecision, roundingMode);
			Instant norm2 = CommonUtil.normalizePrecision(instant2, minPrecision, roundingMode);
			long diffMillis = Math.abs(Duration.between(norm1, norm2).toMillis());
			return diffMillis > 5;
		}
		return !instant1.equals(instant2);
	}

	public static int getValPrecision(Instant val1) {
		int valPrecision = 9;
		String nanosStr = String.format("%09d", val1.getNano());
		while (nanosStr.endsWith("0")) {
			nanosStr = nanosStr.substring(0, nanosStr.length() - 1);
			valPrecision--;
		}
		return valPrecision;
	}

	public static Instant normalizePrecision(Instant high, int targetPrecision,String roundingModeString) {
		long seconds = high.getEpochSecond();
		int nanos = high.getNano(); // 纳秒：0~999_999_999

		// 保留小数点后 targetPrecision 位纳秒（最多9位）
		BigDecimal nanoDecimal = BigDecimal.valueOf(nanos)
				.divide(BigDecimal.valueOf(1_000_000_000), 9, RoundingMode.HALF_UP);
		RoundingMode roundingMode = StringUtils.isBlank(roundingModeString) ? RoundingMode.HALF_UP : RoundingMode.valueOf(roundingModeString);
		BigDecimal roundedDecimal = nanoDecimal.setScale(targetPrecision, roundingMode);

		BigDecimal newNano = roundedDecimal.multiply(BigDecimal.valueOf(1_000_000_000));
		int newNanoInt = newNano.intValue();

		// 判断是否进位到下一秒
		if (newNanoInt >= 1_000_000_000) {
			return Instant.ofEpochSecond(seconds + 1, 0);
		} else {
			return Instant.ofEpochSecond(seconds, newNanoInt);
		}
	}

	/**
	 * @param val1
	 * @param val2
	 * @return 相等返回true，不相等返回false
	 */
	public static boolean compareBoolean(Boolean val1, Object val2) {
		if (null == val1 && null == val2){
			return true;
		}
		if (null == val1 || null == val2) {
			return false;
		}
		if (val2 instanceof Boolean) {
			return val1.equals(val2);
		}
		Object val2Boolean = CommonUtil.toBoolean(val2);
		if (val2Boolean instanceof BooleanNotExist) {
			return false;
		}
		return val1.equals(val2Boolean);
	}


	public static Object toBoolean(Object val) {
		if (val instanceof Number) {
			long intValue = ((Number) val).longValue();
			if (intValue == 0) {
				return false;
			} else if (intValue == 1) {
				return true;
			} else {
				return new BooleanNotExist();
			}
		}
		if (val instanceof BigDecimal) {
			BigDecimal bigDecimalValue = (BigDecimal) val;
			if (bigDecimalValue.compareTo(BigDecimal.ZERO) == 0) {
				return false;
			} else if (bigDecimalValue.compareTo(BigDecimal.ONE) == 0) {
				return true;
			} else {
				return new BooleanNotExist();
			}
		}
		if (val instanceof String) {
			String str = val.toString().toLowerCase().trim();
			if ("0".equals(str) || "false".equals(str)) {
				return false;
			} else if ("1".equals(str) || "true".equals(str)) {
				return true;
			} else {
				return new BooleanNotExist();
			}
		}
		return new BooleanNotExist();
	}

	public static boolean compare(Object val1, Object val2, boolean ignoreTimePrecision, String roundingMode) throws CompareException {
		return compare(val1, val2, ignoreTimePrecision, roundingMode, false);
	}

	public static boolean compare(Object val1, Object val2, boolean ignoreTimePrecision, String roundingMode, boolean treatEmptyStringAsNull) throws CompareException {
		return compare(val1, val2, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull, null);
	}

	private static boolean compare(Object val1, Object val2, boolean ignoreTimePrecision, String roundingMode, boolean treatEmptyStringAsNull,
								   IdentityHashMap<Object, IdentityHashMap<Object, Boolean>> visiting) throws CompareException {
		try {
			if (treatEmptyStringAsNull) {
				if (val1 instanceof String && ((String) val1).isEmpty()) val1 = null;
				if (val2 instanceof String && ((String) val2).isEmpty()) val2 = null;
			}
			if (val1 == null && val2 == null) return false;
			if (val1 == null || val2 == null) return true;
			if (val1 == val2) return false;

			final Object left = val1;
			final Object right = val2;
			if (left instanceof MysqlJson) return compare((MysqlJson) left, right, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull);
			if (right instanceof MysqlJson) return compare((MysqlJson) right, left, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull);
			if (left instanceof Map) return compareWithCycleGuard(left, right, visiting, next -> compare((Map) left, right, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull, next));
			if (right instanceof Map) return compareWithCycleGuard(right, left, visiting, next -> compare((Map) right, left, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull, next));
			if (left instanceof Collection) return compareWithCycleGuard(left, right, visiting, next -> compare((Collection) left, right, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull, next));
			if (right instanceof Collection) return compareWithCycleGuard(right, left, visiting, next -> compare((Collection) right, left, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull, next));
			if (left instanceof byte[] && right instanceof byte[]) return !Arrays.equals((byte[]) left, (byte[]) right);
			if (left instanceof byte[] || right instanceof byte[]) return true;
			if (left.getClass().isArray()) return compareWithCycleGuard(left, right, visiting, next -> compareArray(left, right, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull, next));
			if (right.getClass().isArray()) return compareWithCycleGuard(right, left, visiting, next -> compareArray(right, left, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull, next));
			if (val1 instanceof Boolean) return !compareBoolean((Boolean)val1,val2);
			if (val2 instanceof Boolean) return !compareBoolean((Boolean)val2,val1);
			if (ignoreTimePrecision) {
				Instant i1 = toInstantOrNull(val1);
				if (i1 != null) {
					val1 = i1;
				} else if (val1 instanceof DateTime dateTime && dateTime.isContainsIllegal()) {
					val1 = dateTime.getIllegalDate();
				}
				Instant i2 = toInstantOrNull(val2);
				if (i2 != null) {
					val2 = i2;
				} else if (val2 instanceof DateTime dateTime && dateTime.isContainsIllegal()) {
					val2 = dateTime.getIllegalDate();
				}
				if (val1 instanceof Instant && val2 instanceof Instant) {
					return CommonUtil.compareInstant((Instant) val1, (Instant) val2, ignoreTimePrecision, roundingMode);
				}
			}

			val1 = try2String(val1,ignoreTimePrecision);
			val2 = try2String(val2,ignoreTimePrecision);

			if (val1 instanceof String || val2 instanceof String) {
				val1 = val1.toString();
				val2 = val2.toString();
			} else if (isNumeric(val1) && isNumeric(val2)) {
				return compareNumbers(val1, val2) != 0;
			}

			return !val1.equals(val2);
		} catch (CompareException e) {
			throw e;
		} catch (Throwable e) {
			throw new CompareException(e).sourceValue(val1).targetValue(val2);
		}
	}

	@FunctionalInterface
	private interface CycleGuardedCompare {
		boolean apply(IdentityHashMap<Object, IdentityHashMap<Object, Boolean>> visiting) throws CompareException;
	}

	private static boolean compareWithCycleGuard(Object a, Object b,
												 IdentityHashMap<Object, IdentityHashMap<Object, Boolean>> visiting,
												 CycleGuardedCompare fn) throws CompareException {
		if (visiting == null) {
			visiting = new IdentityHashMap<>();
		}
		if (isPairVisited(visiting, a, b) || isPairVisited(visiting, b, a)) {
			return false;
		}
		IdentityHashMap<Object, Boolean> peers = visiting.computeIfAbsent(a, k -> new IdentityHashMap<>());
		peers.put(b, Boolean.TRUE);
		try {
			return fn.apply(visiting);
		} finally {
			peers.remove(b);
			if (peers.isEmpty()) {
				visiting.remove(a);
			}
		}
	}

	private static boolean isPairVisited(IdentityHashMap<Object, IdentityHashMap<Object, Boolean>> visiting, Object a, Object b) {
		IdentityHashMap<Object, Boolean> peers = visiting.get(a);
		return peers != null && peers.containsKey(b);
	}

	private static boolean isNumeric(Object val) {
		return val instanceof Number || val instanceof Decimal128;
	}

	private static int numberClass(Object val) {
		if (val instanceof Double d) {
			if (d.isNaN()) return NUM_NAN;
			if (d.isInfinite()) return d < 0 ? NUM_NEG_INF : NUM_POS_INF;
		} else if (val instanceof Float f) {
			if (f.isNaN()) return NUM_NAN;
			if (f.isInfinite()) return f < 0 ? NUM_NEG_INF : NUM_POS_INF;
		} else if (val instanceof Decimal128 d) {
			if (d.isNaN()) return NUM_NAN;
			if (d.isInfinite()) return d.isNegative() ? NUM_NEG_INF : NUM_POS_INF;
		}
		return NUM_FINITE;
	}

	private static boolean isDecimal128NegativeZero(Decimal128 d) {
		if (!d.isNegative()) {
			return false;
		}
		String s = d.toString();
		boolean sawDigit = false;
		for (int i = 1; i < s.length(); i++) {
			char c = s.charAt(i);
			if (c == 'e' || c == 'E') {
				break;
			}
			if (c == '.') {
				continue;
			}
			if (c != '0') {
				return false;
			}
			sawDigit = true;
		}
		return sawDigit;
	}

	private static BigDecimal toFiniteBigDecimal(Object val) {
		if (val instanceof BigDecimal bd) {
			return bd;
		}
		if (val instanceof Decimal128 d) {
			if (isDecimal128NegativeZero(d)) {
				return BigDecimal.ZERO;
			}
			return d.bigDecimalValue();
		}
		if (val instanceof BigInteger bi) {
			return new BigDecimal(bi);
		}
		return new BigDecimal(val.toString());
	}

	private static int compareNumbers(Object a, Object b) {
		int ca = numberClass(a);
		int cb = numberClass(b);
		if (ca != cb) {
			return Integer.compare(ca, cb);
		}
		if (ca != NUM_FINITE) {
			return 0;
		}
		return toFiniteBigDecimal(a).compareTo(toFiniteBigDecimal(b));
	}

	private static boolean compare(Map val, Object obj, boolean ignoreTimePrecision, String roundingMode, boolean treatEmptyStringAsNull,
								   IdentityHashMap<Object, IdentityHashMap<Object, Boolean>> visiting) throws CompareException {
		if (obj instanceof Map) {
			if (val.size() != ((Map) obj).size()) return true;
			Map objVal = (Map) obj;
			Object v1, v2;
			for (Object k : val.keySet()) {
				if (!objVal.containsKey(k)) return true;
				v1 = val.get(k);
				v2 = objVal.get(k);
				if (compare(v1, v2, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull, visiting)) return true;
			}
			return false;
		} else if (obj instanceof String) {
			return obj2JsonCompare(val, obj, treatEmptyStringAsNull);
		}
		return true;
	}

	private static boolean compare(Collection val, Object obj, boolean ignoreTimePrecision, String roundingMode, boolean treatEmptyStringAsNull,
								   IdentityHashMap<Object, IdentityHashMap<Object, Boolean>> visiting) throws CompareException {
		Object v1, v2;
		if (obj instanceof Collection) {
			if (val.size() != ((Collection) obj).size()) return true;
			Iterator i1 = val.iterator(), i2 = ((Collection) obj).iterator();
			for (int i = 0, len = val.size(); i < len; i++) {
				v1 = i1.next();
				v2 = i2.next();
				if (compare(v1, v2, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull, visiting)) return true;
			}
			return false;
		} else if (obj != null && obj.getClass().isArray()) {
			if (val.size() != Array.getLength(obj)) return true;
			Iterator i1 = val.iterator();
			for (int i = 0, len = val.size(); i < len; i++) {
				v1 = i1.next();
				v2 = Array.get(obj, i);
				if (compare(v1, v2, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull, visiting)) return true;
			}
			return false;
		} else if (obj instanceof String) {
			return obj2JsonCompare(val, obj, treatEmptyStringAsNull);
		}
		return true;
	}

	private static boolean compareArray(Object val, Object obj, boolean ignoreTimePrecision, String roundingMode, boolean treatEmptyStringAsNull,
										IdentityHashMap<Object, IdentityHashMap<Object, Boolean>> visiting) throws CompareException {
		int len = Array.getLength(val);
		Object v1, v2;
		if (obj instanceof Collection) {
			if (len != ((Collection) obj).size()) return true;
			Iterator i2 = ((Collection) obj).iterator();
			for (int i = 0; i < len; i++) {
				v1 = Array.get(val, i);
				v2 = i2.next();
				if (compare(v1, v2, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull, visiting)) return true;
			}
			return false;
		} else if (obj != null && obj.getClass().isArray()) {
			if (len != Array.getLength(obj)) return true;
			for (int i = 0; i < len; i++) {
				v1 = Array.get(val, i);
				v2 = Array.get(obj, i);
				if (compare(v1, v2, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull, visiting)) return true;
			}
			return false;
		} else if (obj instanceof String) {
			return obj2JsonCompare(val, obj, treatEmptyStringAsNull);
		}
		return true;
	}

	private static boolean compare(MysqlJson val, Object obj, boolean ignoreTimePrecision, String roundingMode, boolean treatEmptyStringAsNull) throws CompareException {
		try {
			String data = val.getData();
			if (obj instanceof MysqlJson other) {
				String otherData = other.getData();
				if (data == null || otherData == null) {
					return !Objects.equals(data, otherData);
				}
				try {
					return !compareJsonNode(COMPARE_JSON_MAPPER.readTree(data), COMPARE_JSON_MAPPER.readTree(otherData), treatEmptyStringAsNull);
				} catch (JsonProcessingException ignored) {
					return !data.equals(otherData);
				}
			}
			if (obj instanceof Map || obj instanceof Collection || (obj != null && obj.getClass().isArray())) {
				if (data == null) {
					return true;
				}
				try {
					JsonNode mysqlNode = COMPARE_JSON_MAPPER.readTree(data);
					JsonNode objNode = COMPARE_JSON_MAPPER.readTree(COMPARE_JSON_MAPPER.writeValueAsString(obj));
					return !compareJsonNode(mysqlNode, objNode, treatEmptyStringAsNull);
				} catch (JsonProcessingException ignored) {
					return true;
				}
			}
			return !String.valueOf(data).equals(String.valueOf(obj));
		} catch (Exception e) {
			throw new CompareException(e).sourceValue(val).targetValue(obj);
		}
	}

	private static boolean obj2JsonCompare(Object val, Object obj, boolean treatEmptyStringAsNull) throws CompareException {
		try {
			String sourceJson = COMPARE_JSON_MAPPER.writeValueAsString(val);
			String targetJson = obj.toString();
			try {
				JsonNode sourceJsonValue = COMPARE_JSON_MAPPER.readTree(sourceJson);
				try {
					JsonNode targetJsonValue = COMPARE_JSON_MAPPER.readTree(targetJson);
					return !compareJsonNode(sourceJsonValue, targetJsonValue, treatEmptyStringAsNull);
				} catch (JsonProcessingException ignored) {
					return !sourceJson.equals(targetJson);
				}
			} catch (JsonProcessingException ignored) {
				return !sourceJson.equals(targetJson);
			}
		} catch (JsonProcessingException e) {
			throw new CompareException(e).sourceValue(val).targetValue(obj);
		}
	}

	private static boolean compareJsonNode(JsonNode val1, JsonNode val2, boolean treatEmptyStringAsNull) {
		boolean null1 = val1 == null || val1.isNull() || (treatEmptyStringAsNull && val1.isTextual() && val1.asText().isEmpty());
		boolean null2 = val2 == null || val2.isNull() || (treatEmptyStringAsNull && val2.isTextual() && val2.asText().isEmpty());
		if (null1 || null2) {
			return null1 && null2;
		}
		if (val1.isObject() && val2.isObject()) {
			if (val1.size() != val2.size()) return false;
			Iterator<String> fieldNames = val1.fieldNames();
			while (fieldNames.hasNext()) {
				String fieldName = fieldNames.next();
				if (!val2.has(fieldName) || !compareJsonNode(val1.get(fieldName), val2.get(fieldName), treatEmptyStringAsNull)) {
					return false;
				}
			}
			return true;
		}
		if (val1.isArray() && val2.isArray()) {
			if (val1.size() != val2.size()) return false;
			for (int i = 0; i < val1.size(); i++) {
				if (!compareJsonNode(val1.get(i), val2.get(i), treatEmptyStringAsNull)) {
					return false;
				}
			}
			return true;
		}
		if (val1.isNumber() && val2.isNumber()) {
			return compareJsonNumberNode(val1, val2);
		}
		return val1.equals(val2);
	}

	private static boolean compareJsonNumberNode(JsonNode val1, JsonNode val2) {
		return val1.decimalValue().compareTo(val2.decimalValue()) == 0;
	}

	private static Object try2String(Object val, boolean ignoreTimePrecision) {
		if (val instanceof Decimal128 d && isDecimal128NegativeZero(d)) {
			return BigDecimal.ZERO;
		} else if (val instanceof ObjectId) {
			return ((ObjectId) val).toHexString();
		} else if (val instanceof byte[]) {
			return new String((byte[]) val, StandardCharsets.UTF_8);
		} else if (val instanceof Date) {
			return try2IgnoreTimePrecision(((Date) val).toInstant().toString(), ignoreTimePrecision);
		} else if (val instanceof Instant) {
			return try2IgnoreTimePrecision(((Instant) val).toString(),ignoreTimePrecision);
		} else if (val instanceof OffsetDateTime offsetDateTime) {
			return try2IgnoreTimePrecision(offsetDateTime.toInstant().toString(), ignoreTimePrecision);
		} else if (val instanceof ZonedDateTime zonedDateTime) {
			return try2IgnoreTimePrecision(zonedDateTime.toInstant().toString(), ignoreTimePrecision);
		} else if (val instanceof DateTime) {
			DateTime dateTime = (DateTime) val;
			if(dateTime.isContainsIllegal()){
				return try2IgnoreTimePrecision(dateTime.getIllegalDate(),ignoreTimePrecision);
			}else{
				return try2IgnoreTimePrecision(dateTime.toInstant().toString(),ignoreTimePrecision);
			}
		}
		return val;
	}

	private static Object try2IgnoreTimePrecision(String value, boolean ignoreTimePrecision){
		if(ignoreTimePrecision){
			return value.split("\\.")[0];
		}
		return value;
	}

	private static Object try2IgnoreTimePrecision(Object val){
		if(val instanceof DateTime dateTime){
            if(dateTime.isContainsIllegal()){
				return dateTime.getIllegalDate().split("\\.")[0];
			}else{
				return dateTime.toInstant().toString().split("\\.")[0];
			}
		}else if (val instanceof Instant dateTime){
			return dateTime.toString().split("\\.")[0];
		}
		return val;
	}
}
