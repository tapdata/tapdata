package com.tapdata.tm.proxyprocess.config;

import com.tapdata.tm.proxyprocess.entity.AgentProcessEntity;
import com.tapdata.tm.proxyprocess.entity.OracleLogParserAgentProcessEntity;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.convert.MappingMongoConverter;
import org.springframework.data.mongodb.core.convert.MongoConverter;
import org.springframework.data.mongodb.core.convert.NoOpDbRefResolver;
import org.springframework.data.mongodb.core.mapping.MongoMappingContext;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class AgentProcessProjectionTypeInitializerTest {

    @Test
    void registersTheProjectionSubtypeInTheMappingContext() {
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        MongoConverter converter = mock(MongoConverter.class);
        MongoMappingContext mappingContext = mock(MongoMappingContext.class);
        doReturn(converter).when(mongoTemplate).getConverter();
        doReturn(mappingContext).when(converter).getMappingContext();

        new AgentProcessProjectionTypeInitializer(mongoTemplate).registerProjectionSubtype();

        verify(mappingContext).getPersistentEntity(OracleLogParserAgentProcessEntity.class);
    }

    @Test
    void registeredSubtypeResolvesThePersistedAlias() {
        MongoMappingContext mappingContext = new MongoMappingContext();
        MappingMongoConverter converter =
                new MappingMongoConverter(NoOpDbRefResolver.INSTANCE, mappingContext);
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        doReturn(converter).when(mongoTemplate).getConverter();

        new AgentProcessProjectionTypeInitializer(mongoTemplate).registerProjectionSubtype();
        Document document = new Document("_class", "oracleLogParserAgentProcess")
                .append("agentId", "agent-1")
                .append("sourceServiceId", "service-1")
                .append("sourceState", "sleep");

        AgentProcessEntity entity = converter.read(AgentProcessEntity.class, document);

        assertInstanceOf(OracleLogParserAgentProcessEntity.class, entity);
        assertEquals("service-1",
                ((OracleLogParserAgentProcessEntity) entity).getSourceServiceId());
    }
}
