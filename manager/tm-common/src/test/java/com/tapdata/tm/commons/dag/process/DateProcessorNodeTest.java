package com.tapdata.tm.commons.dag.process;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class DateProcessorNodeTest {

    @Test
    void equalsAndHashCodeFollowEqFieldContractIgnoringNonEqFields() {
        DateProcessorNode n1 = new DateProcessorNode();
        n1.setId("date-1");
        n1.setName("Date Node A");
        n1.setDesc("first desc");
        n1.setDataTypes(List.of("DATETIME", "TIMESTAMP"));
        n1.setAdd(true);
        n1.setHours(8);

        DateProcessorNode n2 = new DateProcessorNode();
        n2.setId("date-1");
        n2.setName("Date Node B");
        n2.setDesc("second desc");
        n2.setDataTypes(List.of("DATETIME", "TIMESTAMP"));
        n2.setAdd(true);
        n2.setHours(8);

        assertEquals(n1, n2);
        assertEquals(n1.hashCode(), n2.hashCode());

        Set<DateProcessorNode> set = new HashSet<>();
        set.add(n1);
        set.add(n2);
        assertEquals(1, set.size());

        DateProcessorNode diffHours = new DateProcessorNode();
        diffHours.setId("date-1");
        diffHours.setDataTypes(List.of("DATETIME", "TIMESTAMP"));
        diffHours.setAdd(true);
        diffHours.setHours(4);
        assertNotEquals(n1, diffHours);
    }
}
