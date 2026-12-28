package com.tapdata.tm.commons.dag.process;

import com.tapdata.tm.commons.dag.EqField;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.NodeType;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Objects;


@NodeType("date_processor")
@Getter
@Setter
@Slf4j
public class DateProcessorNode extends ProcessorNode {
    /** 需要修改时间的类型 */
    @EqField
    private List<String> dataTypes;
    /** 增加或者减少 */
    @EqField
    private boolean add;
    /** 增加或者减少的小时数 */
    @EqField
    private int hours;
    public DateProcessorNode() {
        super("date_processor");
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }

        if (o instanceof DateProcessorNode) {
            Class<?> className = DateProcessorNode.class;
            for (; className != Object.class; className = className.getSuperclass()) {
                java.lang.reflect.Field[] declaredFields = className.getDeclaredFields();
                for (java.lang.reflect.Field declaredField : declaredFields) {
                    EqField annotation = declaredField.getAnnotation(EqField.class);
                    if (annotation != null) {
                        try {
                            declaredField.setAccessible(true);
                            Object f2 = declaredField.get(o);
                            Object f1 = declaredField.get(this);
                            if (!Node.fieldEq(f1, f2)) {
                                return false;
                            }
                        } catch (IllegalAccessException ignored) {
                        }
                    }
                }
            }
            return true;
        }
        return false;
    }

    @Override
    public int hashCode() {
        int result = 1;
        for (Class<?> className = DateProcessorNode.class; className != Object.class; className = className.getSuperclass()) {
            for (java.lang.reflect.Field declaredField : className.getDeclaredFields()) {
                if (declaredField.getAnnotation(EqField.class) != null) {
                    try {
                        declaredField.setAccessible(true);
                        result = 31 * result + Objects.hashCode(declaredField.get(this));
                    } catch (IllegalAccessException ignored) {
                    }
                }
            }
        }
        return result;
    }
}
