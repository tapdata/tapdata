package com.tapdata.tm.commons.inspect;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class CustomQueryContractRedesignTest {
    CustomQueryRequest request(String sql) { CustomQueryRequest r=new CustomQueryRequest();r.setConnectionId("connection");r.setQuery(sql);r.setTimezone("UTC");return r; }
    @Test void sqlValidationLeavesDialectAndStatementHandlingToConnector() {
        for (String sql : List.of("select payload #>> '{a,b}' from t",
                "select /*!50000 SQL_NO_CACHE */ * from `t`",
                "select * from t for update", "delete from t", "select 1; select 2")) {
            for (String kind : Arrays.asList(null, "sql")) {
                var r = request(sql); r.setKind(kind);
                assertDoesNotThrow(r::validate, sql);
                assertEquals(sql, r.getQuery());
            }
        }
    }
    @Test void commonRequestValidationRemainsRequired() {
        var r = request(" "); assertThrows(IllegalArgumentException.class, r::validate);
        r.setQuery("select 1"); r.setConnectionId(" "); assertThrows(IllegalArgumentException.class, r::validate);
        r.setConnectionId("connection"); r.setKind("unknown"); assertThrows(IllegalArgumentException.class, r::validate);
        r.setKind("sql"); r.setTimeoutSeconds(3601); assertThrows(IllegalArgumentException.class, r::validate);
        r.setTimeoutSeconds(10); r.setTimezone("invalid-zone"); assertThrows(java.time.DateTimeException.class, r::validate);
    }
    @Test void mongoNestedWriteStagesAndScriptsAreRejected() {
        for (String json:List.of("[{\"$match\":{\"id\":1}}]","[{\"$group\":{\"_id\":\"$id\",\"total\":{\"$sum\":\"$amount\"}}}]")) { var r=request(json);r.setKind("mongoPipeline");r.setCollection("rows");r.validate(); }
        for (String json:List.of("[{\"$out\":\"write\"}]", "[{\"$lookup\":{\"from\":\"t\",\"pipeline\":[{\"$merge\":\"t\"}],\"as\":\"rows\"}}]", "[{\"$facet\":{\"x\":[{\"$out\":\"t\"}]}}]", "[{\"$match\":{\"$where\":\"evil()\"}}]")) { var r=request(json);r.setKind("mongoPipeline");r.setCollection("rows");assertThrows(IllegalArgumentException.class,r::validate); }
    }
    @Test void snapshotFingerprintChangesWithEveryExecutionInputAndRoundTrips() throws Exception {
        var r=request("select 1 v");String fingerprint=r.fingerprint();
        r.setIgnoreCase(false);assertNotEquals(fingerprint,r.fingerprint());r.setIgnoreCase(true);
        r.setCollection("c");assertNotEquals(fingerprint,r.fingerprint());r.setCollection(null);
        r.setConnectionId("other");assertNotEquals(fingerprint,r.fingerprint());r.setConnectionId("connection");
        r.setQuery("select 2 v");assertNotEquals(fingerprint,r.fingerprint());r.setQuery("select 1 v");
        r.setTimezone("Asia/Shanghai");assertNotEquals(fingerprint,r.fingerprint());r.setTimezone("UTC");
        assertEquals(fingerprint,r.fingerprint());assertEquals(fingerprint,new ObjectMapper().readValue(new ObjectMapper().writeValueAsString(r),CustomQueryRequest.class).fingerprint());
    }
    @Test void limitsAndDuplicateAliasesAreValidatedBeforeExecution() {
        var config=new CustomQueryConfig();var snapshot=new CustomQueryConfig.Snapshot();var c=new CustomQueryConfig.Column();c.setName("id");snapshot.setColumns(Arrays.asList(c,c));
        assertThrows(IllegalArgumentException.class,()->config.columnNames(snapshot));
        config.setMaxRows(10001);assertThrows(IllegalArgumentException.class,()->config.validate(snapshot,snapshot));
        config.setMaxRows(1000);config.setTimeoutSeconds(0);assertThrows(IllegalArgumentException.class,()->config.validate(snapshot,snapshot));
    }
    @Test void requestRejectsZeroTimeoutAndAcceptsBlankUtcTimezone() {
        var r=request("select 1 v");r.setTimeoutSeconds(0);
        assertThrows(IllegalArgumentException.class,r::validate);
        r.setTimeoutSeconds(1);r.setTimezone(" ");assertDoesNotThrow(r::validate);
        assertEquals(java.time.ZoneId.of("UTC"),CustomQueryRequest.zoneId(r.getTimezone()));
    }

    @Test void resolvedPreviewTimezoneIsFallbackButExplicitUtcWins() {
        CustomQueryConfig.Snapshot snapshot = new CustomQueryConfig.Snapshot(); snapshot.setTimezone("Asia/Shanghai");
        assertEquals("Asia/Shanghai",CustomQueryRequest.effectiveTimezone(null,snapshot));
        assertEquals("Asia/Shanghai",CustomQueryRequest.effectiveTimezone("  ",snapshot));
        assertEquals("UTC",CustomQueryRequest.effectiveTimezone("UTC",snapshot));
        assertEquals("UTC",CustomQueryRequest.effectiveTimezone(null,null));
        snapshot.setTimezone("+8");
        assertEquals("+8",CustomQueryRequest.effectiveTimezone(null,snapshot));
        assertEquals("+8",CustomQueryRequest.effectiveTimezone("+8",snapshot));
    }

}
