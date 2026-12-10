package com.tapdata.tm.commons.dag.process.script;

import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.Schema;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 统一处理单表与多表 JS 节点的「新增字段排列顺序」模型重排逻辑。
 * 规则：
 * 1. 清单为空或未配置时保留现有顺序；
 * 2. 逐表对比本节点输入有效字段集与输出字段，仅选出「本节点新增、出现在清单、且该表实际输出」的字段；
 * 3. 先保留其余输出字段及其原有相对顺序（源表已有同名字段不动、未列入清单新增字段保持相对顺序），
 *    再将选中字段按清单顺序追加到末尾（某表未产生的清单字段直接跳过，不补列）；
 * 4. 同步将输出模型全部字段的 columnPosition 按最终顺序连续更新为 1..N。
 */
public final class ScriptNewFieldOrderHelper {

    private ScriptNewFieldOrderHelper() {
    }

    public static List<String> normalizeOrder(List<String> newFieldOrder) {
        if (CollectionUtils.isEmpty(newFieldOrder)) {
            return Collections.emptyList();
        }
        Set<String> deduplicated = new LinkedHashSet<>();
        for (String name : newFieldOrder) {
            if (StringUtils.isNotBlank(name)) {
                deduplicated.add(name.trim());
            }
        }
        return new ArrayList<>(deduplicated);
    }

    public static Set<String> collectActiveInputFieldNames(Schema inputSchema) {
        if (inputSchema == null || CollectionUtils.isEmpty(inputSchema.getFields())) {
            return Collections.emptySet();
        }
        Set<String> names = new HashSet<>();
        for (Field field : inputSchema.getFields()) {
            if (field != null && !field.isDeleted() && StringUtils.isNotBlank(field.getFieldName())) {
                names.add(field.getFieldName());
            }
        }
        return names;
    }

    public static Set<String> collectActiveInputFieldNames(Collection<Schema> inputSchemas) {
        if (CollectionUtils.isEmpty(inputSchemas)) {
            return Collections.emptySet();
        }
        Set<String> names = new HashSet<>();
        for (Schema schema : inputSchemas) {
            names.addAll(collectActiveInputFieldNames(schema));
        }
        return names;
    }

    public static void applyNewFieldOrder(Schema outputSchema, Collection<String> inputFieldNames, List<String> newFieldOrder) {
        if (outputSchema == null || CollectionUtils.isEmpty(outputSchema.getFields())) {
            return;
        }
        List<String> normalizedOrder = normalizeOrder(newFieldOrder);
        if (normalizedOrder.isEmpty()) {
            return;
        }

        Set<String> inputNames = CollectionUtils.isEmpty(inputFieldNames)
                ? Collections.emptySet()
                : new HashSet<>(inputFieldNames);
        Set<String> orderSet = new LinkedHashSet<>(normalizedOrder);

        List<Field> originalFields = new ArrayList<>(outputSchema.getFields());
        boolean hasColumnPosition = originalFields.stream()
                .anyMatch(f -> f != null && f.getColumnPosition() != null && f.getColumnPosition() > 0);
        if (hasColumnPosition) {
            originalFields.sort(Comparator.comparing(
                    f -> f == null ? null : f.getColumnPosition(),
                    Comparator.nullsLast(Comparator.naturalOrder())));
        }
        List<Field> remaining = new ArrayList<>(originalFields.size());
        Map<String, Field> selectedByName = new LinkedHashMap<>();

        for (Field field : originalFields) {
            if (field != null
                    && !field.isDeleted()
                    && field.getFieldName() != null
                    && !inputNames.contains(field.getFieldName())
                    && orderSet.contains(field.getFieldName())
                    && !selectedByName.containsKey(field.getFieldName())) {
                selectedByName.put(field.getFieldName(), field);
            } else {
                remaining.add(field);
            }
        }

        if (selectedByName.isEmpty()) {
            return;
        }

        List<Field> reordered = new ArrayList<>(originalFields.size());
        reordered.addAll(remaining);
        for (String name : normalizedOrder) {
            Field matched = selectedByName.get(name);
            if (matched != null) {
                reordered.add(matched);
            }
        }

        int pos = 1;
        for (Field field : reordered) {
            if (field != null) {
                field.setColumnPosition(pos++);
            }
        }
        outputSchema.setFields(reordered);
    }
}
