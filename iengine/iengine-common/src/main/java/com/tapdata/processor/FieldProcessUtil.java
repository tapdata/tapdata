package com.tapdata.processor;

import com.google.common.base.CharMatcher;
import com.tapdata.constant.CollectionUtil;
import com.tapdata.constant.JSONUtil;
import com.tapdata.constant.JdbcUtil;
import com.tapdata.constant.MapUtil;
import com.tapdata.constant.MapUtilV2;
import com.tapdata.constant.NotExistsNode;
import com.tapdata.constant.StringUtil;
import com.tapdata.constant.TapList;
import com.tapdata.entity.DatabaseTypeEnum;
import com.tapdata.entity.FieldProcess;
import com.tapdata.entity.TableIndex;
import com.tapdata.entity.TableIndexColumn;
import com.tapdata.processor.error.FieldProcessException;
import com.tapdata.processor.error.FieldProcessRuntimeException;
import com.tapdata.tm.commons.dag.process.TemporalConversionType;
import io.tapdata.entity.codec.impl.utils.AnyTimeToDateTime;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.type.TapTime;
import io.tapdata.entity.schema.value.DateTime;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.statement.alter.Alter;
import net.sf.jsqlparser.statement.alter.AlterExpression;
import net.sf.jsqlparser.statement.comment.Comment;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.math.BigDecimal;
import java.text.ParseException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.time.format.SignStyle;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.util.*;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * @author jackin
 */
public class FieldProcessUtil {

	private static final Logger logger = LogManager.getLogger(FieldProcessUtil.class);
	private static final String CONVERT_ERROR_TEMPLATE = "Convert type %s to %s does not supported, value: %s";
	private static final Pattern DATE_TEXT = Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}");
	private static final Pattern TIME_TEXT = Pattern.compile("[0-9]{1,2}:[0-9]{2}:[0-9]{2}(\\.[0-9]{1,9})?");
	private static final DateTimeFormatter PURE_TIME_FORMAT = new DateTimeFormatterBuilder()
			.appendValue(ChronoField.HOUR_OF_DAY, 1, 2, SignStyle.NOT_NEGATIVE)
			.appendPattern(":mm:ss")
			.optionalStart()
			.appendFraction(ChronoField.NANO_OF_SECOND, 1, 9, true)
			.optionalEnd()
			.optionalStart()
			.appendOffset("+HH:MM", "Z")
			.optionalEnd()
			.toFormatter(Locale.ROOT)
			.withResolverStyle(ResolverStyle.STRICT);
	private static final Pattern DATE_TIME_WITHOUT_OFFSET = Pattern.compile(
			DATE_TEXT.pattern() + "[T ][0-9]{2}:[0-9]{2}:[0-9]{2}(\\.[0-9]{1,9})?");
	private static final Pattern LEGACY_COMPACT_OFFSET = Pattern.compile("([+-][0-9]{2})([0-9]{2})$");

	private FieldProcessUtil() {
	}

	public static void fieldProcess(Map<String, Object> data, List<FieldProcess> fieldsProcess) throws Exception {
		fieldProcess(data, fieldsProcess, new HashSet<>(), false);
	}

	public static void fieldProcess(Map<String, Object> data, List<FieldProcess> fieldsProcess, Set<String> rollbackRemoveFields, boolean deleteAllFields) throws Exception {
		fieldProcess(data, fieldsProcess, rollbackRemoveFields, deleteAllFields, null);
	}

	public static void fieldProcess(Map<String, Object> data, List<FieldProcess> fieldsProcess,
									Set<String> rollbackRemoveFields, boolean deleteAllFields,
									Map<String, TapField> outputFields) throws Exception {
		fieldProcessInternal(data, fieldsProcess, rollbackRemoveFields, deleteAllFields, outputFields);
	}

	public static boolean fieldProcessAndContainsIllegalTemporal(Map<String, Object> data, List<FieldProcess> fieldsProcess,
															 Set<String> rollbackRemoveFields, boolean deleteAllFields,
															 Map<String, TapField> outputFields) throws Exception {
		return fieldProcessInternal(data, fieldsProcess, rollbackRemoveFields, deleteAllFields, outputFields);
	}

	private static boolean fieldProcessInternal(Map<String, Object> data, List<FieldProcess> fieldsProcess,
													Set<String> rollbackRemoveFields, boolean deleteAllFields,
													Map<String, TapField> outputFields) throws Exception {
		boolean containsIllegalTemporal = false;
		// 记录字段改名的隐射关系
		Map<String, String> renameMapping = new HashMap<>();

		if (deleteAllFields) {
			Map<String, Object> rollbackRemoveRecord = new HashMap<>();
			rollbackRemoveFields.forEach(f -> {
				Object value = MapUtilV2.getValueByKey(data, f);
				if (value instanceof NotExistsNode) return;
				rollbackRemoveRecord.put(f, value);
			});
			data.clear();
			for (Map.Entry<String, Object> entry : rollbackRemoveRecord.entrySet()) {
				MapUtilV2.putValueInMap(data, entry.getKey(), entry.getValue());
			}
		}

		for (FieldProcess process : fieldsProcess) {
			String field = process.getField();
			String op = process.getOp();
			FieldProcess.FieldOp fieldOp = FieldProcess.FieldOp.fromOperation(op);
			switch (fieldOp) {
				case OP_CONVERT:

					containsIllegalTemporal |= convertDataTypeProcess(data, process, renameMapping, outputFields);
					break;

				case OP_REMOVE:
					if (!rollbackRemoveFields.contains(field)) {
						MapUtilV2.removeValueByKey(data, field);
					}
					break;

				case OP_RENAME:

					renameField(data, renameMapping, process, field);
					break;

				case OP_CREATE:

					try {
						addFieldDefaultValue(process, field, data, renameMapping);
					} catch (ParseException e) {
						logger.warn("Add new field failed, err: {}, field name: {}", e.getMessage(), field);
					}
					break;

				default:
					break;
			}
		}
		return containsIllegalTemporal;
	}

	public static boolean fieldProcess(TableIndex tableIndex, List<FieldProcess> fieldsProcess) throws FieldProcessException {
		for (FieldProcess process : fieldsProcess) {
			FieldProcess.FieldOp fieldOp = FieldProcess.FieldOp.fromOperation(process.getOp());
			try {
				switch (fieldOp) {
					case OP_REMOVE:
						if (null != tableIndex.getColumns()) {
							for (TableIndexColumn tic : tableIndex.getColumns()) {
								if (tic.getColumnName().equals(process.getField())) {
									logger.warn("Index field '{}' is remove, ignore index: {}", tic.getColumnName(), tableIndex);
									return false;
								}
							}
						}
						break;
					case OP_RENAME:
						if (null != tableIndex.getColumns()) {
							for (TableIndexColumn tic : tableIndex.getColumns()) {
								if (tic.getColumnName().equals(process.getField())) {
									tic.setColumnName(process.getOperand());
								}
							}
						}
						break;
					default:
						break;
				}
			} catch (Exception e) {
				throw new FieldProcessException(String.format("Field process failed, op: %s, field name: %s, operand: %s", fieldOp.name(), process.getField(), process.getOperand()), e);
			}
		}
		return true;
	}

	/**
	 * alter语句处理
	 *
	 * @param alter
	 * @param fieldProcessMap
	 * @param databaseTypeEnum
	 * @return true 继续处理，false 不需要执行的sql
	 */
	public static boolean alterProcess(Alter alter, Map<String, FieldProcess> fieldProcessMap, DatabaseTypeEnum databaseTypeEnum) {
		List<AlterExpression> alterExpressions = alter.getAlterExpressions();
		Iterator<AlterExpression> iterator = alterExpressions.iterator();
		while (iterator.hasNext()) {
			AlterExpression alterExpression = iterator.next();
			switch (alterExpression.getOperation()) {
				case RENAME:
					String columnOldName = alterExpression.getColumnOldName();
					FieldProcess fieldProcess = fieldProcessMap.get(columnOldName);
					if (fieldProcess != null && FieldProcess.FieldOp.fromOperation(fieldProcess.getOp()) == FieldProcess.FieldOp.OP_RENAME) {
						alterExpression.setColumnOldName(JdbcUtil.formatFieldName(fieldProcess.getOperand(), databaseTypeEnum.getType()));
					} else {
						iterator.remove();
					}
					break;
				case DROP:
					List<String> pkColumns = alterExpression.getPkColumns();
					ListIterator<String> pkIterator = pkColumns.listIterator();
					while (pkIterator.hasNext()) {
						String pkColumnName = pkIterator.next();
						fieldProcess = fieldProcessMap.get(pkColumnName);
						if (fieldProcess != null && FieldProcess.FieldOp.fromOperation(fieldProcess.getOp()) == FieldProcess.FieldOp.OP_RENAME) {
							pkIterator.set(JdbcUtil.formatFieldName(fieldProcess.getOperand(), databaseTypeEnum.getType()));
						} else {
							pkIterator.remove();
						}
					}
					if (CollectionUtils.isEmpty(pkColumns)) {
						iterator.remove();
					}
					break;
				case MODIFY:
					List<AlterExpression.ColumnDataType> colDataTypeList = alterExpression.getColDataTypeList();
					Iterator<AlterExpression.ColumnDataType> columnDataTypeIterator = colDataTypeList.iterator();
					while (columnDataTypeIterator.hasNext()) {
						AlterExpression.ColumnDataType columnDataType = columnDataTypeIterator.next();
						String columnDataTypeColumnName = columnDataType.getColumnName();
						fieldProcess = fieldProcessMap.get(columnDataTypeColumnName);
						if (fieldProcess != null && FieldProcess.FieldOp.fromOperation(fieldProcess.getOp()) == FieldProcess.FieldOp.OP_RENAME) {
							columnDataType.setColumnName(JdbcUtil.formatFieldName(fieldProcess.getOperand(), databaseTypeEnum.getType()));
						} else {
							columnDataTypeIterator.remove();
						}
					}
					if (CollectionUtils.isEmpty(colDataTypeList)) {
						iterator.remove();
					}
					break;
				default:
					break;
			}
		}
		return !CollectionUtils.isEmpty(alterExpressions);
	}

	/**
	 * comment语句处理
	 *
	 * @param comment
	 * @param fieldProcessMap
	 * @param databaseTypeEnum
	 * @return
	 */
	public static boolean commentProcess(Comment comment, Map<String, FieldProcess> fieldProcessMap, DatabaseTypeEnum databaseTypeEnum) {

		Column column = comment.getColumn();
		String columnName = column.getColumnName();
		FieldProcess fieldProcess = fieldProcessMap.get(columnName);
		if (fieldProcess != null && FieldProcess.FieldOp.fromOperation(fieldProcess.getOp()) == FieldProcess.FieldOp.OP_RENAME) {
			column.setColumnName(JdbcUtil.formatFieldName(fieldProcess.getOperand(), databaseTypeEnum.getType()));
			return true;
		} else {
			return false;
		}
	}

	private static void renameField(Map<String, Object> data, Map<String, String> renameMapping, FieldProcess process, String field) throws Exception {
		Object value = MapUtilV2.getValueByKey(data, field);
		if (value instanceof TapList || value instanceof NotExistsNode) {
			return;
		}

		String operand = process.getOperand();
		if (StringUtils.isBlank(operand)) {
			return;
		}
		if (StringUtils.isNotBlank(field)) {
			int index = field.lastIndexOf(".");
			if (index > 0) {
				operand = field.substring(0, index + 1) + operand;
			}
		}

		if (!renameMapping.containsKey(operand)) {
			MapUtilV2.removeValueByKey(data, field);
		}
		renameMapping.put(field, operand);
		MapUtilV2.putValueInMap(data, operand, value);
	}

	public static void sortFieldProcess(List<FieldProcess> fieldsProcess) {
		if (CollectionUtils.isNotEmpty(fieldsProcess)) {
			Collections.sort(fieldsProcess, (f1, f2) -> {
				FieldProcess.FieldOp field1Op = FieldProcess.FieldOp.fromOperation(f1.getOp());
				FieldProcess.FieldOp field2Op = FieldProcess.FieldOp.fromOperation(f2.getOp());

				if (field1Op == FieldProcess.FieldOp.OP_CREATE && field2Op == FieldProcess.FieldOp.OP_CREATE) {
					String fieldName1 = f1.getField();
					String fieldName2 = f2.getField();
					String[] split1 = fieldName1.split("\\.");
					String[] split2 = fieldName2.split("\\.");

					return Integer.compare(split1.length, split2.length);
				}
				if (field1Op == FieldProcess.FieldOp.OP_RENAME && field2Op == FieldProcess.FieldOp.OP_RENAME) {
					String fieldName1 = f1.getField();
					String fieldName2 = f2.getField();
					String[] split1 = fieldName1.split("\\.");
					String[] split2 = fieldName2.split("\\.");

					return Integer.compare(split2.length, split1.length);
				}

				return Integer.compare(field1Op.getSort(), field2Op.getSort());
			});
		}
	}

	private static void addFieldDefaultValue(FieldProcess fieldProcess, String field, Map<String, Object> data, Map<String, String> renameMapping) throws Exception {
		String javaType = fieldProcess.getJavaType();
		Object valueByKey = MapUtilV2.getValueByKeyV2(data, field);
		Object defaultValue = getDefaultValue(javaType);
		valueByKey = valueByKey != null ? valueByKey : defaultValue;
		field = handleRename(field, renameMapping);
		if (valueByKey instanceof TapList && CollectionUtils.isNotEmpty((TapList) valueByKey)) {

			if (MapUtil.needSplit(field)) {
				int lastIndexOf = field.lastIndexOf(".");
				if (lastIndexOf > 0) {
					String parentKey = field.substring(0, lastIndexOf);
					String addKey = field.substring(lastIndexOf + 1);

					Object parentValue = MapUtilV2.getValueByKey(data, parentKey);

					if (parentValue instanceof TapList) {

						CollectionUtil.putInTapList((TapList) parentValue, addKey, defaultValue);
						MapUtilV2.putValueInMap(data, parentKey, parentValue);
					}
				}
			}

		} else {
			MapUtilV2.putValueInMap(data, field, valueByKey);
		}
	}

	private static Object getDefaultValue(String javaType) {
		Object result = null;
		switch (javaType) {
			case "Map":
				result = new HashMap<>();
				break;
			case "String":
				result = "";
				break;
			case "Array":
				result = new ArrayList<>();
				break;
			case "Double":
				result = 0D;
				break;
			case "Integer":
				result = 0;
				break;
			case "Long":
				result = 0L;
				break;
			case "Date":
				result = new Date();
				break;
			default:
				break;
		}

		return result;
	}

	private static boolean containsIllegalTemporalValue(Object value) {
		if (value instanceof DateTime dateTime) {
			return dateTime.isContainsIllegal();
		}
		if (value instanceof TapList list) {
			for (int i = 0; i < list.size(); i++) {
				if (containsIllegalTemporalValue(list.getValue(i))) {
					return true;
				}
			}
			return false;
		}
		if (value instanceof Iterable<?> iterable) {
			for (Object item : iterable) {
				if (containsIllegalTemporalValue(item)) {
					return true;
				}
			}
		}
		return false;
	}

	private static boolean convertDataTypeProcess(Map<String, Object> data, FieldProcess fieldProcess,
											  Map<String, String> renameMapping, Map<String, TapField> outputFields) throws Exception {

		if (MapUtils.isNotEmpty(data)) {
			String field = fieldProcess.getField();

			// 从renameMapping里面，找到改名后的字段
			// 防止改名后无法获取到值，导致无法正确进行类型转换
			field = handleRename(field, renameMapping);

			Object value = MapUtilV2.getValueByKeyV2(data, field);
			if (value == null) {
				return false;
			}

			String newDataType = fieldProcess.getOperand();
			TemporalConversionType temporalType = TemporalConversionType.fromKey(newDataType);
			TapTime zonedTimeType = temporalType == TemporalConversionType.TIME_ONLY ? getZonedTimeType(outputFields, field) : null;
			Object afterConvertValue;
			try {
				afterConvertValue = convertType(newDataType, fieldProcess.getOriginalDataType(), value, temporalType, zonedTimeType);
			} catch (FieldProcessException e) {
				if (temporalType != null) {
					throw new FieldProcessException("Cannot convert field '" + field + "' to " + temporalType.getDisplayName(), e);
				}
				throw e;
			}

			if (temporalType != null && afterConvertValue instanceof TapList) {
				MapUtilV2.putValueInMap(data, field, "\\.", afterConvertValue);
			} else {
				MapUtilV2.putValueInMap(data, field, afterConvertValue);
			}
			return (temporalType != null || "Date".equalsIgnoreCase(newDataType))
					&& containsIllegalTemporalValue(afterConvertValue);
		}
		return false;
	}

	/**
	 * 从renameMapping里面，找到改名后的字段
	 * 防止改名后无法获取到值，导致无法正确进行类型转换
	 *
	 * @param field
	 * @param renameMapping
	 * @return
	 */
	private static String handleRename(String field, Map<String, String> renameMapping) {

		if (StringUtils.isBlank(field) || MapUtils.isEmpty(renameMapping)) {
			return field;
		}

		if (MapUtil.needSplit(field)) {

			List<String> keys = StringUtil.splitKey2List(field, "\\.");
			List<String> newKeys = new ArrayList<>();

			if (CollectionUtils.isEmpty(keys)) {
				return field;
			}

			for (int i = 0; i < keys.size(); i++) {
				String key = keys.get(i);
				String keyConcatPreKey = keys.subList(0, i + 1).stream().collect(Collectors.joining("."));

				if (renameMapping.containsKey(keyConcatPreKey)) {
					keyConcatPreKey = renameMapping.get(keyConcatPreKey);
					if (MapUtil.needSplit(keyConcatPreKey)) {
						List<String> splitKeys = StringUtil.splitKey2List(keyConcatPreKey, "\\.");
						if (CollectionUtils.isNotEmpty(splitKeys)) {
							newKeys.add(splitKeys.get(i));
						}
					} else {
						newKeys.add(keyConcatPreKey);
					}
				} else {
					newKeys.add(key);
				}
			}

			field = newKeys.stream().collect(Collectors.joining("."));

		} else {
			field = renameMapping.getOrDefault(field, field);
		}

		return field;
	}

	private static Object convertType(String newDataType, String dataType, Object value,
									  TemporalConversionType temporalType, TapTime zonedTimeType) throws FieldProcessException {
		try {
			if (value instanceof TapList list) {
				convertTapList(list, newDataType, dataType, temporalType, zonedTimeType);
				return value;
			}
			Object converted = convert(value, newDataType, dataType, temporalType, zonedTimeType);
			return converted == null && temporalType == null ? value : converted;
		} catch (Exception e) {
			TemporalConversionType sourceType = TemporalConversionType.fromKey(dataType);
			String sourceName = sourceType == null ? dataType : sourceType.getDisplayName();
			String targetName = temporalType == null ? newDataType : temporalType.getDisplayName();
			String valueKind = value instanceof TapList ? "embedded list value" : "value";
			throw new FieldProcessException(String.format("Convert %s %s to %s failed: %s, value: %s",
					valueKind, sourceName, targetName, e.getMessage(), value), e);
		}
	}

	private static void convertTapList(TapList value, String newDataType, String dataType,
										TemporalConversionType temporalType, TapTime zonedTimeType) {
		if (CollectionUtils.isEmpty(value) || StringUtils.isBlank(newDataType)) {
			return;
		}

		for (int i = 0; i < value.size(); i++) {
			Object tapValue = value.getValue(i);
			if (tapValue instanceof TapList) {
				convertTapList((TapList) tapValue, newDataType, dataType, temporalType, zonedTimeType);
			} else {
				tapValue = convert(tapValue, newDataType, dataType, temporalType, zonedTimeType);
				value.setValue(i, tapValue);
			}
		}
	}

	protected static Object convert(Object value, String newDataType) {
		return convert(value, newDataType, null, TemporalConversionType.fromKey(newDataType), null);
	}

	private static Object convert(Object value, String newDataType, String sourceDataType,
								  TemporalConversionType temporalType, TapTime zonedTimeType) {
		if (value == null || StringUtils.isBlank(newDataType)) {
			return value;
		}
		if (temporalType != null) {
			if (value instanceof String text) {
				String trimmed = CharMatcher.whitespace().trimFrom(text);
				if (trimmed.isEmpty()) {
					return null;
				}
				value = trimmed;
			}
			return switch (temporalType) {
				case DATE_ONLY -> convertDateOnly(value, sourceDataType, temporalType);
				case TIME_ONLY -> convertTimeOnly(value, sourceDataType, temporalType, zonedTimeType != null);
			};
		}
		switch (newDataType.toUpperCase()) {
			case "STRING":
				if (value instanceof Map || value instanceof List) {
					try {
						value = JSONUtil.obj2Json(value);
					} catch (Throwable e) {
						throw new FieldProcessRuntimeException(String.format("Convert %s to json string failed, value: %s", value.getClass().getSimpleName(), value), e);
					}
				} else if (value instanceof DateTime) {
					Instant instant = ((DateTime) value).toInstant();
					value = instant.toString();
				} else {
					value = String.valueOf(value);
				}
				break;
			case "INT":
			case "INTEGER":
				value = convertNumber(value, s -> new BigDecimal(s).intValue());
				break;
			case "DOUBLE":
				value = convertNumber(value, s -> new BigDecimal(s).doubleValue());
				break;
			case "SHORT":
				value = convertNumber(value, s -> new BigDecimal(s).shortValue());
				break;
			case "FLOAT":
				value = convertNumber(value, s -> new BigDecimal(s).floatValue());
				break;
			case "LONG":
				value = convertNumber(value, s -> new BigDecimal(s).longValue());
				break;
			case "DATE":
				value = convert2Date(value);
				break;
			case "BOOLEAN":
				if (value instanceof String) {
					value = Boolean.valueOf((String) value);
				} else if (value instanceof Number) {
					value = (((Number) value).intValue() != 0);
				} else {
					throw new FieldProcessRuntimeException(String.format(CONVERT_ERROR_TEMPLATE, value.getClass().getSimpleName(), newDataType, value));
				}
				break;
			case "BIGDECIMAL":
				value = new BigDecimal(new BigDecimal(String.valueOf(value)).stripTrailingZeros().toPlainString());
				break;
			case "MAP":
			case "ARRAY":
				if (value instanceof String) {
					String json = String.valueOf(value);
					if (StringUtils.isNotBlank(json)) {
						String firstChar = json.substring(0, 1);
						if (firstChar.equals("{")) {
							try {
								value = JSONUtil.json2Map(json);
							} catch (Throwable e) {
								throw new FieldProcessRuntimeException("Convert json string to map failed, value: " + StringUtils.substring(json, 0, 20) + ", error message: " + e.getMessage(), e);
							}
						} else if (firstChar.equals("[")) {
							try {
								value = JSONUtil.json2List(json, Object.class);
							} catch (Throwable e) {
								throw new FieldProcessRuntimeException("Convert string to array failed, value: " + StringUtils.substring(json, 0, 20) + ", error message: " + e.getMessage(), e);
							}
						} else {
							throw new FieldProcessRuntimeException("Value is not a json, cannot convert to " + newDataType);
						}
					} else {
						// convert "" to empty map
						value = new HashMap<>();
					}

				} else {
					throw new FieldProcessRuntimeException(String.format(CONVERT_ERROR_TEMPLATE, value.getClass().getSimpleName(), newDataType, value));
				}
				break;
			default:
				break;
		}

		return value;
	}

	public static boolean isPureTemporalConversion(FieldProcess operation) {
		return FieldProcess.FieldOp.fromOperation(operation.getOp()) == FieldProcess.FieldOp.OP_CONVERT
				&& TemporalConversionType.fromKey(operation.getOperand()) != null;
	}

	private static TapTime getZonedTimeType(Map<String, TapField> outputFields, String field) {
		TapField outputField = outputFields == null ? null : outputFields.get(field);
		if (outputField != null && outputField.getTapType() instanceof TapTime time
				&& Boolean.TRUE.equals(time.getWithTimeZone())) {
			return time;
		}
		return null;
	}

	private static DateTime convertDateOnly(Object value, String sourceDataType, TemporalConversionType temporalType) {
		if (value instanceof DateTime dateTime) {
			return dateTime.isContainsIllegal() ? dateTime
					: new DateTime(temporalLocalDateTime(dateTime, temporalType).toLocalDate().atStartOfDay());
		}
		if (value instanceof LocalDate localDate) {
			return new DateTime(localDate.atStartOfDay());
		}
		if (value instanceof java.sql.Date sqlDate) {
			return new DateTime(sqlDate.toLocalDate().atStartOfDay());
		}
		if (value instanceof String text) {
			try {
				return new DateTime(LocalDate.parse(text).atStartOfDay());
			} catch (DateTimeParseException dateParseException) {
				if (DATE_TEXT.matcher(text).matches()) {
					return new DateTime(text, DateTime.DATE_TYPE);
				}
				try {
					return new DateTime(parseDateTimeText(text).localDateTime.toLocalDate().atStartOfDay());
				} catch (DateTimeParseException dateTimeParseException) {
					if (hasDateTimePrefix(text) && isInvalidCalendarDate(text.substring(0, 10))) {
						return new DateTime(text.substring(0, 10), DateTime.DATE_TYPE);
					}
					throw dateTimeParseException;
				}
			}
		}
		if (value instanceof OffsetDateTime offsetDateTime) {
			return new DateTime(offsetDateTime.toLocalDate().atStartOfDay());
		}
		if (value instanceof ZonedDateTime zonedDateTime) {
			return new DateTime(zonedDateTime.toLocalDate().atStartOfDay());
		}
		if (value instanceof LocalDateTime localDateTime) {
			return new DateTime(localDateTime.toLocalDate().atStartOfDay());
		}
		if (value instanceof Long millis && isDateOrDateTimeSourceType(sourceDataType)) {
			DateTime dateTime = new DateTime(millis);
			return new DateTime(dateTime.toLocalDateTime().toLocalDate().atStartOfDay());
		}
		if (value instanceof java.util.Date date && !(value instanceof java.sql.Time)) {
			DateTime dateTime = date instanceof java.sql.Timestamp timestamp ? new DateTime(timestamp) : new DateTime(date);
			return new DateTime(dateTime.toLocalDateTime().toLocalDate().atStartOfDay());
		}
		if (value instanceof Instant instant) {
			DateTime dateTime = new DateTime(instant);
			return new DateTime(dateTime.toLocalDateTime().toLocalDate().atStartOfDay());
		}
		throw new FieldProcessRuntimeException(temporalType.getDisplayName()
				+ " conversion requires a string, DateTime, or compatible Java temporal value");
	}

	private static DateTime convertTimeOnly(Object value, String sourceDataType,
									 TemporalConversionType temporalType, boolean preserveTimeZone) {
		if (value instanceof DateTime dateTime) {
			if (dateTime.isContainsIllegal()) {
				return dateTime;
			}
			temporalLocalDateTime(dateTime, temporalType);
			if (preserveTimeZone && dateTime.getTimeZone() != null) {
				return dateTime;
			}
			return dateTimeFromLocalTime(dateTime.toLocalDateTime().toLocalTime());
		}
		if (value instanceof String text) {
			try {
				TemporalAccessor time = PURE_TIME_FORMAT.parse(text);
				if (preserveTimeZone && time.isSupported(ChronoField.OFFSET_SECONDS)) {
					return dateTimeFromOffsetTime(OffsetTime.from(time));
				}
				return dateTimeFromLocalTime(LocalTime.from(time));
			} catch (DateTimeParseException pureTimeParseException) {
				try {
					ParsedDateTime parsed = parseDateTimeText(text);
					if (preserveTimeZone && parsed.offset != null) {
						return parsed.toDateTime();
					}
					return dateTimeFromLocalTime(parsed.localDateTime.toLocalTime());
				} catch (DateTimeParseException dateTimeParseException) {
					if (hasDateTimePrefix(text) && isInvalidCalendarDate(text.substring(0, 10))) {
						return new DateTime(text.substring(0, 10), DateTime.DATE_TYPE);
					}
					if (!TIME_TEXT.matcher(text).matches()) {
						throw dateTimeParseException;
					}
					// DateTime takes dash-separated components when constructing an illegal time.
					return new DateTime(text.replace(':', '-').replace('.', '-'), DateTime.TIME_TYPE);
				}
			}
		}
		if (value instanceof LocalTime localTime) {
			return dateTimeFromLocalTime(localTime);
		}
		if (value instanceof java.sql.Time sqlTime) {
			return dateTimeFromLocalTime(sqlTime.toLocalTime());
		}
		if (value instanceof OffsetTime offsetTime) {
			return preserveTimeZone ? dateTimeFromOffsetTime(offsetTime)
					: dateTimeFromLocalTime(offsetTime.toLocalTime());
		}
		if (value instanceof OffsetDateTime offsetDateTime) {
			return preserveTimeZone ? new DateTime(offsetDateTime.toZonedDateTime())
					: dateTimeFromLocalTime(offsetDateTime.toLocalTime());
		}
		if (value instanceof ZonedDateTime zonedDateTime) {
			return preserveTimeZone ? new DateTime(zonedDateTime)
					: dateTimeFromLocalTime(zonedDateTime.toLocalTime());
		}
		if (value instanceof LocalDateTime localDateTime) {
			return dateTimeFromLocalTime(localDateTime.toLocalTime());
		}
		if (value instanceof Long valueMicros && isTimeSourceType(sourceDataType)) {
			return new DateTime(valueMicros, 6);
		}
		if (value instanceof Long millis && isDateTimeSourceType(sourceDataType)) {
			DateTime dateTime = new DateTime(millis);
			return dateTimeFromLocalTime(dateTime.toLocalDateTime().toLocalTime());
		}
		if (value instanceof java.sql.Timestamp timestamp) {
			return dateTimeFromLocalTime(new DateTime(timestamp).toLocalDateTime().toLocalTime());
		}
		if (value instanceof java.util.Date date) {
			return dateTimeFromLocalTime(new DateTime(date).toLocalDateTime().toLocalTime());
		}
		if (value instanceof Instant instant) {
			return dateTimeFromLocalTime(new DateTime(instant).toLocalDateTime().toLocalTime());
		}
		throw new FieldProcessRuntimeException(temporalType.getDisplayName()
				+ " conversion requires a string, DateTime, or compatible Java temporal value");
	}

	private static DateTime dateTimeFromLocalTime(LocalTime time) {
		return new DateTime(time.atDate(LocalDate.ofEpochDay(0)));
	}

	private static DateTime dateTimeFromOffsetTime(OffsetTime time) {
		return new DateTime(time.atDate(LocalDate.ofEpochDay(0)).toZonedDateTime());
	}

	private static ParsedDateTime parseDateTimeText(String text) {
		String normalized = normalizeDateTimeSeparator(text);
		try {
			return new ParsedDateTime(LocalDateTime.parse(normalized, DateTimeFormatter.ISO_LOCAL_DATE_TIME), null);
		} catch (DateTimeParseException localParseException) {
			OffsetDateTime offsetDateTime = OffsetDateTime.parse(normalized, DateTimeFormatter.ISO_OFFSET_DATE_TIME);
			return new ParsedDateTime(offsetDateTime.toLocalDateTime(), offsetDateTime.getOffset());
		}
	}

	private static String normalizeDateTimeSeparator(String text) {
		return text.length() > 10 && text.charAt(10) == ' ' ? text.substring(0, 10) + 'T' + text.substring(11) : text;
	}

	private static boolean hasDateTimePrefix(String text) {
		return text.length() > 10 && (text.charAt(10) == 'T' || text.charAt(10) == ' ')
				&& DATE_TEXT.matcher(text.substring(0, 10)).matches();
	}

	private static boolean isInvalidCalendarDate(String text) {
		try {
			LocalDate.parse(text);
			return false;
		} catch (DateTimeParseException e) {
			return true;
		}
	}

	private static boolean isDateOrDateTimeSourceType(String dataType) {
		return isDateSourceType(dataType) || isDateTimeSourceType(dataType);
	}

	private static boolean isDateSourceType(String dataType) {
		return normalizedSourceDataType(dataType).equals("date");
	}

	private static boolean isTimeSourceType(String dataType) {
		String normalized = normalizedSourceDataType(dataType);
		return normalized.equals("time") || normalized.startsWith("time(")
				|| normalized.startsWith("time with time zone") || normalized.startsWith("time without time zone");
	}

	private static boolean isDateTimeSourceType(String dataType) {
		String normalized = normalizedSourceDataType(dataType);
		return normalized.startsWith("timestamp") || normalized.startsWith("datetime")
				|| normalized.startsWith("smalldatetime");
	}

	private static String normalizedSourceDataType(String dataType) {
		return dataType == null ? "" : dataType.trim().toLowerCase(Locale.ROOT).replaceAll("\\s+", " ");
	}

	private static final class ParsedDateTime {
		private final LocalDateTime localDateTime;
		private final ZoneOffset offset;

		private ParsedDateTime(LocalDateTime localDateTime, ZoneOffset offset) {
			this.localDateTime = localDateTime;
			this.offset = offset;
		}

		private DateTime toDateTime() {
			return offset == null ? new DateTime(localDateTime)
					: new DateTime(localDateTime.atOffset(offset).toZonedDateTime());
		}
	}

	private static LocalDateTime temporalLocalDateTime(DateTime value, TemporalConversionType targetType) {
		if (value.getSeconds() == null || value.getNano() == null) {
			throw new FieldProcessRuntimeException("Cannot convert an incomplete DateTime to " + targetType.getDisplayName());
		}
		return value.toLocalDateTime();
	}

	public static Object convert2Date(Object value) {
		if (value == null) {
			return null;
		}
		if (value instanceof String text) {
			String trimmed = text.trim();
			if (hasDateTimePrefix(trimmed)) {
				return convertLegacyDateTimeText(trimmed);
			}
		}
		try {
			if (value instanceof String text) {
				return AnyTimeToDateTime.withDateStr(text.trim()).toDate();
			}
			DateTime dateTime = AnyTimeToDateTime.toDateTime(value);
			return dateTime.toDate();
		} catch (Throwable e) {
			return new DateTime(String.valueOf(value),  DateTime.DATE_TYPE);
		}
	}

	private static DateTime convertLegacyDateTimeText(String text) {
		String normalized = LEGACY_COMPACT_OFFSET.matcher(text).replaceFirst("$1:$2");
		if (normalized.length() > 12 && normalized.charAt(12) == ':') {
			// The caller already checked the date prefix; a colon here follows a one-digit hour.
			normalized = normalized.substring(0, 11) + '0' + normalized.substring(11);
		}
		try {
			ParsedDateTime parsed = parseDateTimeText(normalized);
			DateTime dateTime = parsed.toDateTime();
			if (parsed.offset == null) {
				// Preserve the wall-clock behavior already used for MySQL datetime text.
				dateTime.setTimeZone(TimeZone.getTimeZone("UTC"));
			}
			return dateTime;
		} catch (DateTimeParseException e) {
			if (DATE_TIME_WITHOUT_OFFSET.matcher(normalized).matches()) {
				// The framework's illegal datetime constructor expects hyphen-separated components.
				String components = normalized.replace('T', '-').replace(' ', '-').replace(':', '-').replace('.', '-');
				return new DateTime(components, DateTime.DATETIME_TYPE);
			}
			throw new FieldProcessRuntimeException("Invalid DateTime text", e);
		}
	}

	protected static  <T> T convertNumber(Object value, Function<String, T> fn) {
		value = handleDateTime(value);
		String str = String.valueOf(value);
		if (StringUtils.isBlank(str)) {
			return null;
		}
		return fn.apply(str);
	}

	protected static Object handleDateTime(Object value) {
		if (value instanceof DateTime) {
			value = ((DateTime) value).toEpochMilli();
		}
		return value;
	}
}
