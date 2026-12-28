package com.tapdata.tm.commons.dag.process;

import cn.hutool.core.util.StrUtil;
import com.google.common.collect.Lists;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.EqField;
import com.tapdata.tm.commons.dag.NodeEnum;
import com.tapdata.tm.commons.dag.NodeType;
import com.tapdata.tm.commons.dag.vo.FieldInfo;
import com.tapdata.tm.commons.dag.vo.Operation;
import com.tapdata.tm.commons.dag.vo.TableFieldInfo;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.util.CapitalizedEnum;
import com.tapdata.tm.commons.util.PartitionTableFieldRenameOperator;
import io.tapdata.entity.event.ddl.TapDDLEvent;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.schema.TapConstraint;
import io.tapdata.entity.schema.TapConstraintMapping;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

@NodeType("migrate_field_rename_processor")
@Getter
@Setter
@Slf4j
public class MigrateFieldRenameProcessorNode extends MigrateProcessorNode {
	/**
	 * 创建处理器节点
	 **/
	public MigrateFieldRenameProcessorNode() {
		super(NodeEnum.migrate_field_rename_processor.name(), NodeCatalog.processor);
	}

	@EqField
	private LinkedList<TableFieldInfo> fieldsMapping;
	@EqField
	private Operation fieldsOperation;

	@Override
	public List<Schema> mergeSchema(List<List<Schema>> inputSchemas, List<Schema> schemas, DAG.Options options) {
		List<Schema> retSchemaList;
		if (null == inputSchemas || inputSchemas.isEmpty()) {
			// return empty list if not found schemas
			retSchemaList = Lists.newArrayList();
		} else {
			// Migrate process node has only one input node
			retSchemaList = inputSchemas.get(0);
			if (null == retSchemaList) {
				retSchemaList = Lists.newArrayList();
			}
		}

		List<Field> fields;
		ApplyConfig apply;
		if (null != options) {
			apply = new ApplyConfig(this, options.getTableRenameRelationMap());
		} else {
			apply = new ApplyConfig(this);
		}
		IOperator<Field> fieldIOperator = new IOperator<Field>() {
			@Override
			public void deleteField(Field field, String originalName) {
				field.setDeleted(true);
			}

			@Override
			public void renameField(Field field, String fromName, String toName) {
				field.setFieldName(toName);
			}
		};
		IOperator<List<TapConstraint>> foreignKeyConstraintIOperator = createForeignKeyConstraintIOperator();
		IOperator<List<TapConstraint>> referenceForeignKeyConstraintIOperator = createReferenceForeignKeyConstraintIOperator();
		for (Schema schema : retSchemaList) {
			if (null == schema.getFields()) continue;

			fields = schema.getFields();
			String tableName = schema.getOriginalName();
			PartitionTableFieldRenameOperator operator = apply.startPartitionTableFieldRename();
			for (Field field : fields) {
				apply.apply(tableName, field.getPreviousFieldName(), field, fieldIOperator);
				handleForeignKeyConstraints(schema, field, apply, tableName, foreignKeyConstraintIOperator);
			}
			// Reference keys belong to other tables, handle them once per schema (not once per field)
			handleReferenceForeignKeyConstraints(schema, apply, referenceForeignKeyConstraintIOperator);
			operator.endOf(schema);
		}

		return retSchemaList;
	}

	protected void handleReferenceForeignKeyConstraints(Schema schema, ApplyConfig apply, IOperator<List<TapConstraint>> referenceForeignKeyConstraintIOperator) {
		List<TapConstraint> constraints = schema.getConstraints();
		if (CollectionUtils.isEmpty(constraints)) return;
		for (TapConstraint constraint : new ArrayList<>(constraints)) {
			List<TapConstraintMapping> mappingFields = constraint.getMappingFields();
			if (null == mappingFields) continue;
			if (TapConstraint.ConstraintType.FOREIGN_KEY.equals(constraint.getType())
					&& mappingFields.stream().anyMatch(mappingField -> null == mappingField.getReferenceKey())) {
				// TAP-13224: reference column is unknown (e.g. no privilege on referenced table), the foreign key can not be rebuilt at target
				log.debug("Drop foreign key {} of table {}: reference column is unknown", constraint.getName(), schema.getOriginalName());
				constraints.remove(constraint);
				continue;
			}
			String referencesTableName = constraint.getReferencesTableName();
			// Operate on this constraint only, so a rename is applied once and does not leak into other constraints
			List<TapConstraint> current = new ArrayList<>(Collections.singletonList(constraint));
			List<String> referenceKeys = mappingFields.stream().map(TapConstraintMapping::getReferenceKey).collect(Collectors.toList());
			for (String referenceKey : referenceKeys) {
				apply.apply(referencesTableName, referenceKey, current, referenceForeignKeyConstraintIOperator);
				if (current.isEmpty()) {
					constraints.remove(constraint);
					break;
				}
			}
		}
	}

	protected void handleForeignKeyConstraints(Schema schema, Field field, ApplyConfig apply, String tableName,
													  IOperator<List<TapConstraint>> createForeignKeyConstraintIOperator) {
		List<TapConstraint> constraints = schema.getConstraints();
		if(CollectionUtils.isNotEmpty(constraints)) {
			apply.apply(tableName, field.getOriginalFieldName(), constraints, createForeignKeyConstraintIOperator);
		}
	}

	protected IOperator<List<TapConstraint>> createForeignKeyConstraintIOperator() {
		return new IOperator<List<TapConstraint>>() {
			@Override
			public void renameField(List<TapConstraint> param, String fromName, String toName) {
				param.forEach(tapConstraint -> {
					if (tapConstraint.getType().equals(TapConstraint.ConstraintType.FOREIGN_KEY)) {
						List<TapConstraintMapping> mappingFields = tapConstraint.getMappingFields();
						if (null == mappingFields) return;
						mappingFields.forEach(mappingField -> {
							if (fromName.equals(mappingField.getForeignKey())) {
								mappingField.foreignKey(toName);
							}
						});
					}
				});
			}

			@Override
			public void deleteField(List<TapConstraint> param, String originalName) {
				List<TapConstraint> needRemove = new ArrayList<>();
				param.forEach(tapConstraint -> {
					if (tapConstraint.getType().equals(TapConstraint.ConstraintType.FOREIGN_KEY)) {
						List<TapConstraintMapping> mappingFields = tapConstraint.getMappingFields();
						if (null == mappingFields) return;
						if (null != mappingFields.stream().filter(mappingField -> originalName.equals(mappingField.getForeignKey())).findFirst().orElse(null)) {
							if (!needRemove.contains(tapConstraint)) {
								needRemove.add(tapConstraint);
							}
						}
					}
				});
				if (CollectionUtils.isNotEmpty(needRemove)) {
					needRemove.forEach(param::remove);
				}
			}
		};
	}

	protected IOperator<List<TapConstraint>> createReferenceForeignKeyConstraintIOperator() {
		return new IOperator<List<TapConstraint>>() {
			@Override
			public void deleteField(List<TapConstraint> param, String originalName) {
				List<TapConstraint> needRemove = new ArrayList<>();
				param.forEach(tapConstraint -> {
					if (tapConstraint.getType().equals(TapConstraint.ConstraintType.FOREIGN_KEY)) {
						List<TapConstraintMapping> mappingFields = tapConstraint.getMappingFields();
						if (null == mappingFields) return;
						if (null != mappingFields.stream().filter(mappingField -> originalName.equals(mappingField.getReferenceKey())).findFirst().orElse(null)) {
							if (!needRemove.contains(tapConstraint)) {
								needRemove.add(tapConstraint);
							}
						}
					}
				});
				if (CollectionUtils.isNotEmpty(needRemove)) {
					needRemove.forEach(param::remove);
				}
			}

			@Override
			public void renameField(List<TapConstraint> param, String fromName, String toName) {
				param.forEach(tapConstraint -> {
					if (tapConstraint.getType().equals(TapConstraint.ConstraintType.FOREIGN_KEY)) {
						List<TapConstraintMapping> mappingFields = tapConstraint.getMappingFields();
						if (null == mappingFields) return;
						mappingFields.forEach(mappingField -> {
							if (fromName.equals(mappingField.getReferenceKey())) {
								mappingField.referenceKey(toName);
							}
						});
					}
				});
			}
		};
	}

	@Override
	public void fieldDdlEvent(TapDDLEvent tapEvent) throws Exception {
		// update field config of rename ddl
		if (tapEvent instanceof TapAlterFieldNameEvent) {
			if (null == fieldsMapping) return;
			ValueChange<String> nameChange = ((TapAlterFieldNameEvent) tapEvent).getNameChange();
			if (null == nameChange) return;
			for (TableFieldInfo tableFieldInfo : fieldsMapping) {
				if (!Objects.equals(tapEvent.getTableId(), tableFieldInfo.getPreviousTableName())) continue;
				if (null == tableFieldInfo.getFields() || tableFieldInfo.getFields().isEmpty()) continue;

				for (FieldInfo fieldInfo : tableFieldInfo.getFields()) {
					if (Objects.equals(nameChange.getBefore(), fieldInfo.getSourceFieldName())) {
						fieldInfo.setSourceFieldName(nameChange.getAfter());
						return;
					}
				}
			}
		}
	}



	public interface IOperator<T> {
		default void deleteField(T param, String originalName) {
		}

		default void renameField(T param, String fromName, String toName) {
		}

		default void renameAfterField(T param, String fromName, String toName) {
		}

		default void renameField(String oldKey, String newKey, Map<String, Object> originValueMap, T param) {
		}

		default Object renameFieldWithReturn(T param, String fromName, String toName) {
			return null;
		}
	}

	public static class ApplyConfig {
		protected final Operation fieldsOperation;
		protected final Map<String, TableFieldInfo> tableFieldInfoMap;
		protected final Map<String, Map<String, FieldInfo>> fieldInfoMaps;
		protected final PartitionTableFieldRenameOperator partitionTableFieldRenameOperator;
		protected final Map<String, List<String>> targetFieldExistMaps;

		public ApplyConfig(MigrateFieldRenameProcessorNode node) {
			this(node, null);
		}

		public ApplyConfig(MigrateFieldRenameProcessorNode node,Map<String, String> tableRenameRelationoMap) {
			fieldsOperation = node.getFieldsOperation();
			fieldInfoMaps = new HashMap<>();
			targetFieldExistMaps = new HashMap<>();
			if (null != tableRenameRelationoMap && CollectionUtils.isNotEmpty(node.getFieldsMapping())) {
				node.getFieldsMapping().forEach(tableFieldInfo -> {
					String currentTableName = tableRenameRelationoMap.get(tableFieldInfo.getOriginTableName());
					tableFieldInfo.setPreviousTableName(currentTableName);
				});
			}
			tableFieldInfoMap = Optional.ofNullable(node.getFieldsMapping()).map(tableFieldInfos -> {
				Map<String, TableFieldInfo> tableMap = new HashMap<>();
				for (TableFieldInfo info : tableFieldInfos) {
					tableMap.put(info.getPreviousTableName(), info);
					Map<String, FieldInfo> fieldMap = new HashMap<>();
					List<String> sourceFieldNames = new ArrayList<>();
					List<String> targetFieldNames = new ArrayList<>();
					if (null != info.getFields()) {
						for (FieldInfo fieldInfo : info.getFields()) {
							fieldMap.put(fieldInfo.getSourceFieldName(), fieldInfo);
							String sourceFieldName = fieldInfo.getSourceFieldName();
							String targetFieldName = fieldInfo.getTargetFieldName();
							sourceFieldNames.add(sourceFieldName);
							if (null != sourceFieldName && !sourceFieldName.equals(targetFieldName)) {
								targetFieldNames.add(targetFieldName);
							}
						}
					}
					List<String> targetFieldExists = targetFieldNames.stream().filter(fieldName -> sourceFieldNames.contains(fieldName)).collect(Collectors.toList());
					fieldInfoMaps.put(info.getPreviousTableName(), fieldMap);
					targetFieldExistMaps.put(info.getPreviousTableName(), targetFieldExists);
				}
				return tableMap;
			}).orElse(new HashMap<>());
			partitionTableFieldRenameOperator = new PartitionTableFieldRenameOperator();
		}

		public PartitionTableFieldRenameOperator startPartitionTableFieldRename() {
			partitionTableFieldRenameOperator.startAt();
			return partitionTableFieldRenameOperator;
		}

		public TableFieldInfo getTableFieldInfo(String tableName) {
			return tableFieldInfoMap.get(tableName);
		}

		public Map<String, FieldInfo> getFieldInfoMap(String tableName) {
			return fieldInfoMaps.get(tableName);
		}

		public FieldInfo getFieldInfo(String tableName, String fieldName) {
			Map<String, FieldInfo> fieldInfoMap = getFieldInfoMap(tableName);
			if (null == fieldInfoMap) return null;
			return fieldInfoMap.get(fieldName);
		}

		public <T> boolean apply(String tableName, String fieldName, T operatorParam, IOperator<T> operator) {
			if (null == fieldName) return true;
			boolean isShow = true;
			AtomicReference<String> newFieldName = new AtomicReference<>(fieldName);
			newFieldName.set(apply(fieldsOperation, newFieldName.get())); // global settings

			// table settings
			TableFieldInfo tableFieldInfo = getTableFieldInfo(tableName);
			if (null != tableFieldInfo) {
				newFieldName.set(apply(tableFieldInfo.getOperation(), newFieldName.get()));

				// field settings
				FieldInfo fieldInfo = getFieldInfo(tableName, fieldName);
				if (null != fieldInfo) {
					if (Boolean.FALSE.equals(fieldInfo.getIsShow())) {
						operator.deleteField(operatorParam, fieldName);
						isShow = false;
					}
					if (StringUtils.isNotBlank(fieldInfo.getTargetFieldName())) {
						newFieldName.set(fieldInfo.getTargetFieldName());
					}
				}
			}

			if (!fieldName.equals(newFieldName.get())) {
				partitionTableFieldRenameOperator.rename(fieldName, newFieldName.get());
				operator.renameField(operatorParam, fieldName, newFieldName.get());
			}
			if (operatorParam instanceof TapAlterFieldNameEvent) {
				String renamedField = ((TapAlterFieldNameEvent) operatorParam).getNameChange().getAfter();
				renamedField = apply(fieldsOperation, renamedField);
				operator.renameAfterField(operatorParam, ((TapAlterFieldNameEvent)operatorParam).getNameChange().getAfter(), renamedField);
			}

			return isShow;
		}

		protected String apply(Operation operation, String originalFieldName) {
			String resValue = originalFieldName;
			if (null == operation) return resValue;

			if (StringUtils.isNotBlank(operation.getPrefix())) {
				resValue = operation.getPrefix().concat(resValue);
			}
			if (StringUtils.isNotBlank(operation.getSuffix())) {
				resValue = resValue.concat(operation.getSuffix());
			}
			if (StringUtils.isNotBlank(operation.getCapitalized())) {
				switch (CapitalizedEnum.fromValue(operation.getCapitalized())) {
					case UPPER:
						resValue = StringUtils.upperCase(resValue);
						break;
					case LOWER:
						resValue = StringUtils.lowerCase(resValue);
						break;
					case SNAKE:
						resValue = StrUtil.toUnderlineCase(resValue);
						break;
					case CAMEL:
						resValue = StrUtil.toCamelCase(resValue);
						break;
					default:
						break;

				}
			}
			return resValue;
		}
	}
}

