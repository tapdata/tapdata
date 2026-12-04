package com.tapdata.tm.proxyprocess.service.auth;

import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.MongoOperations;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Service;

/**
 * Removes legacy Reader OAuth clients that TM used to publish.
 *
 * <p>Only rows marked with the old {@code AgentProcess } client-name prefix are
 * removed. General API Server OAuth clients share the RegisteredClient
 * collection and must remain available.
 */
@Service
@Slf4j
public class AgentLegacyOAuthClientCleanup {

    private static final String REGISTERED_CLIENT_COLLECTION = "RegisteredClient";
    private static final String LEGACY_AGENT_CLIENT_NAME_PREFIX = "AgentProcess ";

    private final MongoOperations mongoOperations;

    @Autowired
    public AgentLegacyOAuthClientCleanup(MongoOperations mongoOperations) {
        this.mongoOperations = mongoOperations;
    }

    /** Remove a previously published Reader OAuth client, if one exists. */
    public void remove(String clientId) {
        if (StringUtils.isBlank(clientId)) {
            return;
        }
        Query query = Query.query(Criteria.where("clientId").is(clientId)
                .and("clientName").is(LEGACY_AGENT_CLIENT_NAME_PREFIX + clientId));
        long removed = mongoOperations.remove(query, REGISTERED_CLIENT_COLLECTION)
                .getDeletedCount();
        if (removed > 0) {
            log.info("Removed {} legacy TM OAuth client(s) for agent client {}", removed,
                    clientId);
        }
    }
}
