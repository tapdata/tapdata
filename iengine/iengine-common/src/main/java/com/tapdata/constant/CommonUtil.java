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
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.Iterator;
import java.util.Map;

public class CommonUtil {
	private static final int NUM_NEG_INF = -1;
	private static final int NUM_FINITE = 0;
	private static final int NUM_POS_INF = 1;
	private static final int NUM_NAN = 2;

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
			if (obj1 instanceof byte[] && obj2 instanceof byte[]) {
				int result = Arrays.compareUnsigned((byte[]) obj1, (byte[]) obj2);
				if (result != 0) {
					return result;
				}
				continue;
			}
			if(obj1 instanceof byte[]){
				obj1 = new String((byte[]) obj1, StandardCharsets.UTF_8);
			}
			if(obj2 instanceof byte[]){
				obj2 = new String((byte[]) obj2, StandardCharsets.UTF_8);
			}
			if (obj1 == null && obj2 == null) {
				continue; // Both are null, compare the next element
			} else if (obj1 == null) {
				return -1; // Only obj1 is null, considered less than obj2
			} else if (obj2 == null) {
				return 1; // Only obj2 is null, considered greater than obj1
			}

			if (isNumeric(obj1) && isNumeric(obj2)) {
				int result = compareNumbers(obj1, obj2);
				if (result != 0) {
					return result;
				}
				continue;
			}
			if ((isNumeric(obj1) && obj2 instanceof String) || (isNumeric(obj2) && obj1 instanceof String)) {
				int result = compareNumberAndString(obj1, obj2);
				if (result != 0) {
					return result;
				}
				continue;
			}

			// Compare non-null elements using the compareTo method, assuming they implement the Comparable interface
			if (obj1 instanceof Comparable<?> && obj2 instanceof Comparable<?>) {
				if (ignoreTimePrecision) {
					if (obj1 instanceof DateTime dateTime) {
						obj1 = dateTime.toInstant();
					} else if (obj1 instanceof OffsetDateTime offsetDateTime) {
						obj1 = offsetDateTime.toInstant();
					} else if (obj1 instanceof ZonedDateTime zonedDateTime) {
						obj1 = zonedDateTime.toInstant();
					}
					if (obj2 instanceof DateTime dateTime) {
						obj2 = dateTime.toInstant();
					} else if (obj2 instanceof OffsetDateTime offsetDateTime) {
						obj2 = offsetDateTime.toInstant();
					} else if (obj2 instanceof ZonedDateTime zonedDateTime) {
						obj2 = zonedDateTime.toInstant();
					}
					if (obj1 instanceof Instant && obj2 instanceof Instant) {
						if (!compareInstant((Instant) obj1, (Instant) obj2, ignoreTimePrecision,roundingMode)) {
							continue;
						}

					}
				}
				int result = ((Comparable<Object>) obj1).compareTo(obj2);
				if (result != 0) {
					return result; // If the comparison result is not 0, return the result
				}
			}else {
				// If elements are not comparable, you can consider other comparison strategies
				// Here, you can customize based on the specific scenario
				// For example, you can compare string representations using the toString method
				int result = obj1.toString().compareTo(obj2.toString());
				if (result != 0) {
					return result;
				}
			}
		}

		return 0; // Both arrays are equal
	}

	public static boolean compareInstant(Instant val1, Instant val2, boolean ignoreTimePrecision, String roundingMode) {
		Instant instant1 = val1;
		Instant instant2 = val2;
		if (ignoreTimePrecision) {
			boolean secondAndNanoZero1 =
					instant1.getEpochSecond() % 60 == 0
							&& instant1.getNano() == 0;

			boolean secondAndNanoZero2 =
					instant2.getEpochSecond() % 60 == 0
							&& instant2.getNano() == 0;

			if (secondAndNanoZero1 || secondAndNanoZero2) {
				Instant norm1 = instant1.truncatedTo(ChronoUnit.MINUTES);
				Instant norm2 = instant2.truncatedTo(ChronoUnit.MINUTES);
				return !norm1.equals(norm2);
			}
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
		try {
			if (treatEmptyStringAsNull) {
				if (val1 instanceof String && ((String) val1).isEmpty()) val1 = null;
				if (val2 instanceof String && ((String) val2).isEmpty()) val2 = null;
			}
			if (val1 == null && val2 == null) return false;
			if (val1 == null || val2 == null) return true;

			if (val1 instanceof MysqlJson) return compare((MysqlJson) val1, val2, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull);
			if (val2 instanceof MysqlJson) return compare((MysqlJson) val2, val1, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull);
			if (val1 instanceof Map) return compare((Map) val1, val2, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull);
			if (val2 instanceof Map) return compare((Map) val2, val1, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull);
			if (val1 instanceof Collection) return compare((Collection) val1, val2, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull);
			if (val2 instanceof Collection) return compare((Collection) val2, val1, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull);
			if (val1 instanceof byte[] && val2 instanceof byte[]) return !Arrays.equals((byte[]) val1, (byte[]) val2);
			if (!(val1 instanceof byte[]) && val1.getClass().isArray()) return compareArray(val1, val2, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull);
			if (!(val2 instanceof byte[]) && val2.getClass().isArray()) return compareArray(val2, val1, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull);
			if (val1 instanceof Boolean) return !compareBoolean((Boolean)val1,val2);
			if (val2 instanceof Boolean) return !compareBoolean((Boolean)val2,val1);
			if (ignoreTimePrecision) {
				if (val1 instanceof DateTime) {
					if (((DateTime) val1).isContainsIllegal()) {
						val1 = ((DateTime) val1).getIllegalDate();
					} else {
						val1 = ((DateTime) val1).toInstant();
					}
				} else if (val1 instanceof OffsetDateTime offsetDateTime) {
					val1 = offsetDateTime.toInstant();
				} else if (val1 instanceof ZonedDateTime zonedDateTime) {
					val1 = zonedDateTime.toInstant();
				}
				if (val2 instanceof DateTime) {
					if (((DateTime) val2).isContainsIllegal()) {
						val2 = ((DateTime) val2).getIllegalDate();
					} else {
						val2 = ((DateTime) val2).toInstant();
					}
				} else if (val2 instanceof OffsetDateTime offsetDateTime) {
					val2 = offsetDateTime.toInstant();
				} else if (val2 instanceof ZonedDateTime zonedDateTime) {
					val2 = zonedDateTime.toInstant();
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
		} catch (Throwable e) {
			throw new CompareException(e).sourceValue(val1).targetValue(val2);
		}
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

	private static BigDecimal toFiniteBigDecimal(Object val) {
		if (val instanceof BigDecimal bd) {
			return bd;
		}
		if (val instanceof Decimal128 d) {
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

	private static int compareNumberAndString(Object obj1, Object obj2) {
		boolean obj1IsNum = isNumeric(obj1);
		Object num = obj1IsNum ? obj1 : obj2;
		String str = (String) (obj1IsNum ? obj2 : obj1);
		try {
			int result = compareNumbers(num, new BigDecimal(str));
			return obj1IsNum ? result : -result;
		} catch (NumberFormatException ignored) {
			return obj1IsNum ? -1 : 1;
		}
	}

	private static boolean compare(Map val, Object obj, boolean ignoreTimePrecision, String roundingMode, boolean treatEmptyStringAsNull) throws CompareException {
		if (obj instanceof Map) {
			if (val.size() != ((Map) obj).size()) return true;
			Map objVal = (Map) obj;
			Object v1, v2;
			for (Object k : val.keySet()) {
				if (!objVal.containsKey(k)) return true;
				v1 = val.get(k);
				v2 = objVal.get(k);
				if (compare(v1, v2, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull)) return true;
			}
			return false;
		} else if (obj instanceof String) {
			return obj2JsonCompare(val, obj, ignoreTimePrecision, roundingMode);
		}
		return true;
	}

	private static boolean compare(Collection val, Object obj, boolean ignoreTimePrecision, String roundingMode, boolean treatEmptyStringAsNull) throws CompareException {
		Object v1, v2;
		if (obj instanceof Collection) {
			if (val.size() != ((Collection) obj).size()) return true;
			Iterator i1 = val.iterator(), i2 = ((Collection) obj).iterator();
			for (int i = 0, len = val.size(); i < len; i++) {
				v1 = i1.next();
				v2 = i2.next();
				if (compare(v1, v2, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull)) return true;
			}
			return false;
		} else if (obj != null && obj.getClass().isArray()) {
			if (val.size() != Array.getLength(obj)) return true;
			Iterator i1 = val.iterator();
			for (int i = 0, len = val.size(); i < len; i++) {
				v1 = i1.next();
				v2 = Array.get(obj, i);
				if (compare(v1, v2, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull)) return true;
			}
			return false;
		} else if (obj instanceof String) {
			return obj2JsonCompare(val, obj, ignoreTimePrecision, roundingMode);
		}
		return true;
	}

	private static boolean compareArray(Object val, Object obj, boolean ignoreTimePrecision, String roundingMode, boolean treatEmptyStringAsNull) throws CompareException {
		int len = Array.getLength(val);
		Object v1, v2;
		if (obj instanceof Collection) {
			if (len != ((Collection) obj).size()) return true;
			Iterator i2 = ((Collection) obj).iterator();
			for (int i = 0; i < len; i++) {
				v1 = Array.get(val, i);
				v2 = i2.next();
				if (compare(v1, v2, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull)) return true;
			}
			return false;
		} else if (obj != null && obj.getClass().isArray()) {
			if (len != Array.getLength(obj)) return true;
			for (int i = 0; i < len; i++) {
				v1 = Array.get(val, i);
				v2 = Array.get(obj, i);
				if (compare(v1, v2, ignoreTimePrecision, roundingMode, treatEmptyStringAsNull)) return true;
			}
			return false;
		} else if (obj instanceof String) {
			return obj2JsonCompare(val, obj, ignoreTimePrecision, roundingMode);
		}
		return true;
	}

	private static boolean compare(MysqlJson val, Object obj, boolean ignoreTimePrecision, String roundingMode, boolean treatEmptyStringAsNull) throws CompareException {
		try {
			if (obj instanceof Map) {
				return compare((Map) obj, val.toObject(), ignoreTimePrecision, roundingMode, treatEmptyStringAsNull);
			} else if (obj instanceof Collection) {
				return compare((Collection) obj, val.toObject(), ignoreTimePrecision, roundingMode, treatEmptyStringAsNull);
			} else if (obj != null && obj.getClass().isArray()) {
				return compareArray(obj, val.toObject(), ignoreTimePrecision, roundingMode, treatEmptyStringAsNull);
			}
			return !val.getData().equals(obj.toString());
		} catch (Exception e) {
			throw new CompareException(e).sourceValue(val).targetValue(obj);
		}
	}

	private static boolean obj2JsonCompare(Object val, Object obj, boolean ignoreTimePrecision, String roundingMode) throws CompareException {
		try {
			ObjectMapper localJsonMapper = JSONUtil.mapper.copy();
			localJsonMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
			localJsonMapper.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
			String sourceJson = localJsonMapper.writeValueAsString(val);
			String targetJson = obj.toString();
			try {
				JsonNode sourceJsonValue = localJsonMapper.readTree(sourceJson);
				try {
					JsonNode targetJsonValue = localJsonMapper.readTree(targetJson);
					return !compareJsonNode(sourceJsonValue, targetJsonValue);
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

	private static boolean compareJsonNode(JsonNode val1, JsonNode val2) {
		if (null == val1 || null == val2) {
			return val1 == val2;
		}
		if (val1.isObject() && val2.isObject()) {
			if (val1.size() != val2.size()) return false;
			Iterator<String> fieldNames = val1.fieldNames();
			while (fieldNames.hasNext()) {
				String fieldName = fieldNames.next();
				if (!val2.has(fieldName) || !compareJsonNode(val1.get(fieldName), val2.get(fieldName))) {
					return false;
				}
			}
			return true;
		}
		if (val1.isArray() && val2.isArray()) {
			if (val1.size() != val2.size()) return false;
			for (int i = 0; i < val1.size(); i++) {
				if (!compareJsonNode(val1.get(i), val2.get(i))) {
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
		if (val instanceof ObjectId) {
			return ((ObjectId) val).toHexString();
		} else if (val instanceof byte[]) {
			return new String((byte[]) val, StandardCharsets.UTF_8);
		} else if (val instanceof Date) {
			return ((Date) val).toInstant().toString();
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
