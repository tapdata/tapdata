package com.tapdata.tm.metadatainstance.service;

import com.tapdata.tm.config.security.SimpleGrantedAuthority;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.metadatainstance.entity.MetadataInstancesEntity;
import com.tapdata.tm.metadatainstance.repository.MetadataInstancesRepository;
import com.tapdata.tm.permissions.DataPermissionHelper;
import org.bson.Document;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.convert.MongoConverter;
import org.springframework.data.mongodb.core.mapping.MongoMappingContext;
import org.springframework.data.mongodb.core.query.Query;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** L2-D: service and repository query assembly with MongoDB I/O replaced by a test double. */
@Timeout(15)
class MetadataSourceProjectionIT {
    private static final List<String> TABLES = List.of("orders");

    enum UserMode {
        ORDINARY, FREE_AUTH, ADMIN
    }

    @ParameterizedTest
    @EnumSource(UserMode.class)
    void projectionReachesMongoTemplateWhenPermissionHelperDelegatesToRepository(UserMode mode) {
        MongoTemplate mongo = mock(MongoTemplate.class);
        MongoConverter converter = mock(MongoConverter.class);
        MongoMappingContext mappingContext = new MongoMappingContext();
        mappingContext.afterPropertiesSet();
        when(mongo.getConverter()).thenReturn(converter);
        doReturn(mappingContext).when(converter).getMappingContext();
        MetadataInstancesService service = new MetadataInstancesServiceImpl(new MetadataInstancesRepository(mongo));
        List<SimpleGrantedAuthority> roles = mode == UserMode.ADMIN
                ? List.of(new SimpleGrantedAuthority("ADMIN")) : List.of();
        UserDetail user = new UserDetail("user-1", "tenant-1", "user-1", "unused", roles);
        user.setFreeAuth(mode == UserMode.FREE_AUTH);

        try (MockedStatic<DataPermissionHelper> permissions = mockStatic(DataPermissionHelper.class)) {
            permissions.when(() -> DataPermissionHelper.setFilterConditions(eq(false), any(Query.class), eq(user)))
                    .thenReturn(false);
            service.findSourceSchemaBySourceId("connection-1", TABLES, user);
            service.findSourceSchemaBySourceId("connection-1", TABLES, user, "original_name", "fields");
            service.findSourceSchemasForStart("connection-1", TABLES, user);
            permissions.verify(() -> DataPermissionHelper.setFilterConditions(eq(false),
                    any(Query.class), eq(user)), times(3));
        }

        ArgumentCaptor<Query> queries = ArgumentCaptor.forClass(Query.class);
        verify(mongo, times(3)).find(queries.capture(), eq(MetadataInstancesEntity.class), eq("MetadataInstances"));
        Query full = queries.getAllValues().get(0);
        Query comparison = queries.getAllValues().get(1);
        Query selection = queries.getAllValues().get(2);
        assertTrue(full.getFieldsObject().isEmpty());
        assertEquals(new Document("original_name", 1).append("fields", 1), comparison.getFieldsObject());
        assertEquals(new Document("original_name", 1).append("meta_type", 1).append("name", 1)
                .append("fields.primaryKey", 1).append("indices.unique", 1).append("partitionInfo", 1)
                .append("partitionMasterTableId", 1), selection.getFieldsObject());
        assertEquals(full.getQueryObject(), comparison.getQueryObject());
        assertEquals(full.getQueryObject(), selection.getQueryObject());
        assertEquals("tenant-1", full.getQueryObject().get("customId"));
        assertEquals(mode == UserMode.ORDINARY ? "user-1" : null, full.getQueryObject().get("user_id"));
    }
}
