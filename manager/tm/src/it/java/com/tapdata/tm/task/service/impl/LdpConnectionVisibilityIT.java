package com.tapdata.tm.task.service.impl;

import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.bean.SourceDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.entity.DataSourceEntity;
import com.tapdata.tm.ds.repository.DataSourceRepository;
import com.tapdata.tm.ds.service.impl.DataSourceServiceImpl;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.task.bean.LdpFuzzySearchVo;
import com.tapdata.tm.task.bean.MultiSearchDto;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.convert.MongoConverter;
import org.springframework.data.mongodb.core.mapping.MongoMappingContext;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** L2: exercise the search, connection service and repository with isolated ACL and Mongo I/O. */
@Timeout(30)
class LdpConnectionVisibilityIT {
    private final ObjectId id = new ObjectId();
    private final String name = "test_orders_13798";

    @Test
    void connectionResultsFollowViewGrantsEvenWhenBothUsersSeeDatabaseMetadata() {
        var alice = new UserDetail("alice", "tenant", "alice", "unused", List.of());
        var bob = new UserDetail("bob", "tenant", "bob", "unused", List.of());
        Set<String> viewers = new HashSet<>(Set.of(alice.getUserId()));
        var metadata = mock(MetadataInstancesService.class);
        when(metadata.findAllDto(any(Query.class), any(UserDetail.class))).thenAnswer(call -> {
            Query query = call.getArgument(0);
            Pattern pattern = (Pattern) query.getQueryObject().get("original_name");
            if (pattern != null && !pattern.matcher(name).find()) {
                return List.of();
            }
            var source = new SourceDto();
            source.set_id(id.toHexString());
            var database = new MetadataInstancesDto();
            database.setMetaType("database");
            database.setSource(source);
            return List.of(database);
        });

        var mongo = mock(MongoTemplate.class);
        var converter = mock(MongoConverter.class);
        var context = new MongoMappingContext();
        context.afterPropertiesSet();
        when(mongo.getConverter()).thenReturn(converter);
        doReturn(context).when(converter).getMappingContext();
        var connections = new DataSourceServiceImpl(new DataSourceRepository(mongo));
        var search = new LdpServiceImpl();
        ReflectionTestUtils.setField(search, "metadataInstancesService", metadata);
        ReflectionTestUtils.setField(search, "dataSourceService", connections);

        when(mongo.find(any(Query.class), eq(DataSourceEntity.class), anyString())).thenAnswer(call -> {
            Query query = call.getArgument(0);
            Document filter = query.getQueryObject();
            assertEquals("tenant", filter.get("customId"));
            assertEquals(List.of(id.toHexString()), filter.get("_id", Document.class).get("$in"));
            assertNotNull(filter.get("viewer"));
            if (!viewers.contains(filter.getString("viewer"))) {
                return List.of();
            }
            var connection = new DataSourceEntity();
            connection.setId(id);
            connection.setName(name);
            return List.of(connection);
        });

        try (var permissions = mockStatic(DataPermissionHelper.class)) {
            var menu = DataPermissionMenuEnums.Connections;
            permissions.when(() -> DataPermissionHelper.check(any(UserDetail.class), eq(menu),
                    eq(DataPermissionActionEnums.View), eq(menu.getDataType()), isNull(), any(), any()))
                    .thenAnswer(call -> call.<Supplier<?>>getArgument(5).get());
            permissions.when(() -> DataPermissionHelper.setFilterConditions(eq(true), any(Query.class),
                    any(UserDetail.class))).thenAnswer(call -> {
                Query query = call.getArgument(1);
                UserDetail user = call.getArgument(2);
                query.addCriteria(Criteria.where("viewer").is(user.getUserId()));
                return true;
            });

            for (String key : List.of(name, "13798")) {
                assertVisible(search.fuzzySearch(key, List.of(), alice));
                assertTrue(search.fuzzySearch(key, List.of(), bob).isEmpty());
            }
            assertTrue(search.fuzzySearch("missing", List.of(), alice).isEmpty());
            var selection = new MultiSearchDto();
            selection.setConnectionId(id.toHexString());
            selection.setTableNames(List.of(name));
            viewers.add(bob.getUserId());
            assertVisible(search.multiSearch(List.of(selection), bob));
            viewers.remove(bob.getUserId());
            assertTrue(search.multiSearch(List.of(selection), bob).isEmpty());
        }
    }

    private void assertVisible(List<LdpFuzzySearchVo> results) {
        assertEquals(1, results.size());
        var result = results.get(0);
        assertEquals(LdpFuzzySearchVo.FuzzyType.connection, result.getType());
        assertEquals(id.toHexString(), result.getConId());
        assertEquals(id, result.getDto().getId());
    }
}
