package com.tapdata.tm.ds.service.impl;

import com.mongodb.client.MongoClients;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.config.security.SimpleGrantedAuthority;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.entity.DataSourceEntity;
import com.tapdata.tm.ds.repository.DataSourceRepository;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.user.service.UserService;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@Tag("tm-l1")
@RequiresMongo
@Timeout(30)
class ConnectionConfigUpdateMongoIT {
    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "true, true"})
    void accessCodeUpdateAfterPutPreservesEncryptedCredentials(boolean module, boolean list) {
        String mongoUri = MongoTestGate.requireMongoUri();
        String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "tm_config");
        try (var client = MongoClients.create(mongoUri);
             var permissions = mockStatic(DataPermissionHelper.class)) {
            MongoTemplate mongo = new MongoTemplate(client, dbName);
            var repository = new DataSourceRepository(mongo);
            ObjectId id = new ObjectId();
            try {
                var user = new UserDetail(new ObjectId().toHexString(), "tenant", "admin", "fixture",
                        List.of(new SimpleGrantedAuthority("ADMIN")));
                user.setAuthType(AuthType.ACCESS_CODE.getValue());
                var service = serviceWithMetadataMocks(repository, user);
                var connection = new DataSourceConnectionDto();
                connection.setId(id);
                connection.setUserId(user.getUserId());
                connection.setCustomId(user.getCustomerId());
                connection.setName("original");
                connection.setDatabase_type("mysql");
                var original = Map.of("sslKey", "synthetic-key", "sslCert", "old");
                connection.setConfig(Map.of("host", "db", "tls", list ? List.of(original) : original));
                service.replaceOrInsert(connection, user);
                var collection = mongo.getCollection(repository.getCollectionName());
                Document before = collection.find(new Document("_id", id)).first();
                assertNotNull(before);
                assertTrue(before.containsKey("config"));
                assertNull(before.get("config"));
                assertNotNull(before.get("encryptConfig"));

                Where where = Where.where("_id", id.toHexString());
                var edited = Map.of("sslKey", "******", "sslCert", "public");
                var added = Map.of("sslCert", "another-cert");
                Document fields = new Document("name", "edited").append("config",
                        Map.of("tls", list ? List.of(edited, added) : edited));
                Document update = new Document("$set", fields);
                long count = module ? service.refreshModel(where, update, null, user)
                        : service.upsertByWhere(where, update, null, user);

                assertEquals(1, count);
                Document after = collection.find(new Document("_id", id)).first();
                assertNotNull(after);
                assertNull(after.get("config"));
                assertNotNull(after.get("encryptConfig"));
                DataSourceEntity saved = repository.findOne(where, user).orElseThrow();
                assertEquals("edited", saved.getName());
                var expected = Map.of("sslKey", "synthetic-key", "sslCert", "public");
                assertEquals(Map.of("host", "db", "tls", list ? List.of(expected, added) : expected), saved.getConfig());
            } finally {
                mongo.getCollection(repository.getCollectionName()).deleteOne(new Document("_id", id));
            }
        }
    }

    private DataSourceServiceImpl serviceWithMetadataMocks(DataSourceRepository repository, UserDetail user) {
        var service = new DataSourceServiceImpl(repository);
        var users = mock(UserService.class);
        when(users.loadUserById(any(ObjectId.class))).thenReturn(user);
        ReflectionTestUtils.setField(service, "userService", users);
        var definitions = mock(DataSourceDefinitionService.class);
        when(definitions.getByDataSourceType("mysql", user)).thenReturn(new DataSourceDefinitionDto());
        ReflectionTestUtils.setField(service, "dataSourceDefinitionService", definitions);
        var metadata = mock(MetadataInstancesService.class);
        var model = new MetadataInstancesDto();
        model.setId(new ObjectId());
        when(metadata.upsertByWhere(any(Where.class), any(MetadataInstancesDto.class), eq(user))).thenReturn(model);
        ReflectionTestUtils.setField(service, "metadataInstancesService", metadata);
        return service;
    }
}
