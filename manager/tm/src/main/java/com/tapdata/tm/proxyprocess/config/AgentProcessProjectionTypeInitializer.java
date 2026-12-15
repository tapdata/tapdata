package com.tapdata.tm.proxyprocess.config;

import com.tapdata.tm.proxyprocess.entity.OracleLogParserAgentProcessEntity;
import jakarta.annotation.PostConstruct;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.stereotype.Component;

/**
 * Makes the Oracle Log Parser projection subtype known to the Mongo mapping context at startup.
 *
 * <p>Projection documents persist the subtype's {@code _class} alias. Spring Data resolves a
 * type alias only for classes that are already persistent entities in the mapping context, and
 * it caches a failed alias resolution in the type mapper. The subtype has no repository and the
 * one-shot 4.26-1 backfill is the only eager use of it, so after a restart a read that happens
 * before the first Oracle change event would resolve to the base entity and keep doing so for the
 * rest of the process.
 */
@Component
public class AgentProcessProjectionTypeInitializer {

    private final MongoTemplate mongoTemplate;

    public AgentProcessProjectionTypeInitializer(MongoTemplate mongoTemplate) {
        this.mongoTemplate = mongoTemplate;
    }

    @PostConstruct
    void registerProjectionSubtype() {
        mongoTemplate.getConverter().getMappingContext()
                .getPersistentEntity(OracleLogParserAgentProcessEntity.class);
    }
}
