package com.tapdata.tm.task.service.impl;

import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.task.bean.LdpFuzzySearchVo;
import com.tapdata.tm.task.bean.MultiSearchDto;
import com.tapdata.tm.task.service.LdpService;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** Exercises both searches against real metadata and the active edition's connection permissions. */
class LdpConnectionVisibilityIT extends AbstractTmIntegrationTest {
    @Autowired
    private LdpService search;

    private final String suffix = new ObjectId().toHexString();
    private final String tenant = "ldp_" + suffix;

    @Test
    void onlyMatchingVisibleConnectionsAndTablesAreReturned() {
        var account = auth.userWithPermissions(tenant, "v2_datasource");
        var user = account.user();
        String name = "db_" + suffix;
        String table = "orders_" + suffix;
        String id = connection(name, auth.admin(tenant).user());
        // Metadata remains readable even when the parent is in another tenant or lacks View.
        String other = connection("other_" + suffix, auth.admin(tenant + "_other").user());
        for (String source : List.of(id, other)) {
            metadata(user, source, "database", name);
            metadata(user, source, "table", table);
        }

        if (isEnterpriseRuntime()) {
            assertHidden(user, id, name, table);
            setViewRole(id, List.of(new Document("type", "Role")
                    .append("typeId", account.roleId().toHexString()).append("actions", List.of("View"))));
        }
        var databases = search.fuzzySearch(name, List.of(), user);
        assertEquals(1, databases.size());
        assertEquals(LdpFuzzySearchVo.FuzzyType.connection, databases.get(0).getType());
        assertEquals(id, databases.get(0).getConId());
        assertTable(search.fuzzySearch(table, List.of(), user), id, table);
        assertTable(search.multiSearch(List.of(selection(other, table), selection(id, table)), user), id, table);
        var both = search.fuzzySearch(suffix, List.of(), user);
        assertEquals(2, both.size());
        assertTrue(both.stream().allMatch(row -> id.equals(row.getConId())));
        assertTrue(search.fuzzySearch("absent_" + suffix, List.of(), user).isEmpty());
        if (isEnterpriseRuntime()) {
            setViewRole(id, List.of());
            assertHidden(user, id, name, table);
        }
    }

    @Test
    void multiSearchPairsEachConnectionWithItsOwnTableNames() {
        var user = auth.userWithPermissions(tenant, "v2_datasource").user();
        String first = connection("first_" + suffix, user);
        String second = connection("second_" + suffix, user);
        metadata(user, first, "table", "orders");
        metadata(user, second, "table", "items");

        assertTrue(search.multiSearch(List.of(selection(first, "items"), selection(second, "orders")), user).isEmpty());
        assertTable(search.multiSearch(List.of(selection(first, "items"), selection(second, "items")), user),
                second, "items");
        assertTable(search.multiSearch(List.of(selection(first, "orders"), selection(second, "orders")), user),
                first, "orders");
        assertTrue(search.multiSearch(List.of(), user).isEmpty());
    }

    private void assertHidden(UserDetail user, String id, String name, String table) {
        assertTrue(search.fuzzySearch(name, List.of(), user).isEmpty());
        assertTrue(search.fuzzySearch(table, List.of(), user).isEmpty());
        assertTrue(search.fuzzySearch(suffix, List.of(), user).isEmpty());
        assertTrue(search.multiSearch(List.of(selection(id, table)), user).isEmpty());
    }

    private void assertTable(List<LdpFuzzySearchVo> rows, String id, String name) {
        assertEquals(1, rows.size());
        var row = rows.get(0);
        assertEquals(LdpFuzzySearchVo.FuzzyType.metadata, row.getType());
        assertEquals(id, row.getConId());
        var table = assertInstanceOf(MetadataInstancesDto.class, row.getDto());
        assertEquals(name, table.getOriginalName());
        assertEquals(id, table.getSource().get_id());
    }

    private String connection(String name, UserDetail owner) {
        return seed.seedConnection(name, "mysql", "ldp", Map.of(), owner).toHexString();
    }

    private void metadata(UserDetail user, String id, String type, String name) {
        seed.seedRawBson("MetadataInstances", new Document("original_name", name).append("name", name)
                .append("sourceType", "SOURCE").append("meta_type", type)
                .append("qualified_name", type + "_" + id + "_" + name)
                .append("source", new Document("_id", id).append("connection_type", "source_target"))
                .append("is_deleted", false).append("customId", tenant).append("user_id", user.getUserId()));
    }

    private MultiSearchDto selection(String id, String table) {
        var selection = new MultiSearchDto();
        selection.setConnectionId(id);
        selection.setTableNames(List.of(table));
        return selection;
    }

    private void setViewRole(String id, List<Document> permissions) {
        var result = mongoTemplate.getCollection("Connections").updateOne(new Document("_id", new ObjectId(id)),
                new Document("$set", new Document("permissions", permissions)));
        assertEquals(1, result.getModifiedCount());
    }
}
