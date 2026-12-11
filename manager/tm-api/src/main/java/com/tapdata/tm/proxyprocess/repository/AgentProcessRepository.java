package com.tapdata.tm.proxyprocess.repository;

import com.tapdata.tm.base.reporitory.BaseRepository;
import com.tapdata.tm.proxyprocess.constant.AgentProcessType;
import com.tapdata.tm.proxyprocess.entity.AgentProcessEntity;
import com.tapdata.tm.proxyprocess.entity.OracleLogParserAgentProcessEntity;
import org.springframework.dao.DuplicateKeyException;
import org.bson.types.ObjectId;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Repository;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;

@Repository
public class AgentProcessRepository extends BaseRepository<AgentProcessEntity, ObjectId> {
    private final MongoTemplate mongoTemplate;

    public AgentProcessRepository(MongoTemplate mongoOperations) {
        super(AgentProcessEntity.class, mongoOperations);
        this.mongoTemplate = mongoOperations;
    }

    @Override
    protected void init() {
        super.init();
    }

    public Optional<AgentProcessEntity> findByAgentId(String agentId) {
        return findOne(Query.query(Criteria.where("agentId").is(agentId)));
    }

    /**
     * The registration of one agent type.
     *
     * <p>The same agent id may exist for two agent types (the unique index is
     * {@code (agentId, agentType)}), so callers that own a registration must scope the lookup to
     * the type they are working with instead of using {@link #findByAgentId(String)}.
     */
    public Optional<AgentProcessEntity> findByAgentIdAndAgentType(String agentId, String agentType) {
        return findOne(Query.query(Criteria.where("agentId").is(agentId)
                .and("agentType").is(agentType)));
    }

    /**
     * The registration of the process identified by its start time.
     *
     * <p>Status reports carry the process start time and do not carry the agent type; the start
     * time is part of the process identity recorded by {@code register}.
     */
    public Optional<AgentProcessEntity> findByAgentIdAndStartTime(String agentId, long startTime) {
        return findOne(Query.query(Criteria.where("agentId").is(agentId)
                .and("startTime").is(startTime)));
    }

    public Optional<AgentProcessEntity> findById(ObjectId id) {
        return findOne(Query.query(Criteria.where("_id").is(id)));
    }

    /**
     * Whether some <em>other</em> registration of the same agent type already owns this client id.
     *
     * <p>Scoped to the agent type and excluding the registering agent on purpose: a Reader that
     * restarts re-registers with the client id it generated for itself, and that is the normal
     * path - the same agent id keeping the same client id must never look like a conflict.
     *
     * @param agentType the agent type being registered
     * @param clientId  the client id it reports
     * @param agentId   the agent id registering, excluded from the count
     * @return true when another registration of this type uses the client id
     */
    public boolean clientIdUsedByAnotherAgent(String agentType, String clientId, String agentId) {
        if (clientId == null || clientId.isBlank()) {
            return false;
        }
        Query query = Query.query(Criteria.where("agentType").is(agentType)
                .and("clientId").is(clientId)
                .and("agentId").ne(agentId));
        return mongoTemplate.exists(query, AgentProcessEntity.class);
    }

    public AgentProcessEntity saveAgentProcess(AgentProcessEntity entity) {
        return mongoOperations.save(entity, entityInformation.getCollectionName());
    }

    public List<AgentProcessEntity> findOracleLogParserProjections(Query query) {
        query.addCriteria(Criteria.where("sourceServiceId").exists(true).nin(null, ""));
        return findAll(query);
    }

    public List<String> findAgentTypes() {
        Query query = Query.query(Criteria.where("agentType").exists(true).nin(null, ""));
        return mongoTemplate.findDistinct(query, "agentType", AgentProcessEntity.class, String.class)
                .stream()
                .filter(org.apache.commons.lang3.StringUtils::isNotBlank)
                .sorted(String.CASE_INSENSITIVE_ORDER.thenComparing(Comparator.naturalOrder()))
                .toList();
    }

    public boolean upsertOracleLogParser(OracleLogParserAgentProcessEntity entity) {
        Criteria latestReport = new Criteria().orOperator(
                Criteria.where("statusReportTime").exists(false),
                Criteria.where("statusReportTime").is(null),
                Criteria.where("statusReportTime").lte(entity.getStatusReportTime())
        );
        Query query = Query.query(new Criteria().andOperator(
                Criteria.where("agentId").is(entity.getAgentId()),
                Criteria.where("agentType").is(AgentProcessType.ORACLE_LOG_PARSER.getValue()),
                latestReport
        ));

        Update update = new Update()
                .set("agentName", entity.getAgentName())
                .set("agentType", entity.getAgentType())
                .set("advertiseIp", entity.getAdvertiseIp())
                .set("advertisePort", entity.getAdvertisePort())
                .set("startTime", entity.getStartTime())
                .set("status", entity.getStatus())
                .set("statusReportTime", entity.getStatusReportTime())
                .set("pid", entity.getPid())
                .set("cpuUsage", entity.getCpuUsage())
                .set("memoryUsage", entity.getMemoryUsage())
                .set("errorReason", entity.getErrorReason())
                .set("lastRegisterTime", entity.getLastRegisterTime())
                .set("sourceServiceId", entity.getSourceServiceId())
                .set("sourceState", entity.getSourceState())
                .set("_class", "oracleLogParserAgentProcess")
                .setOnInsert("agentId", entity.getAgentId());

        try {
            var result = mongoTemplate.upsert(query, update, OracleLogParserAgentProcessEntity.class);
            return result.getMatchedCount() > 0 || result.getUpsertedId() != null;
        } catch (DuplicateKeyException duplicate) {
            // A newer report may have won a concurrent upsert; the agentId unique index
            // keeps this projection idempotent and prevents stale events from replacing it.
            findByAgentId(entity.getAgentId())
                    .filter(existing -> !AgentProcessType.ORACLE_LOG_PARSER.getValue()
                            .equals(existing.getAgentType()))
                    .ifPresent(existing -> org.slf4j.LoggerFactory
                            .getLogger(AgentProcessRepository.class)
                            .warn("Skip OracleLogParser projection because agentId {} belongs to type {}",
                                    entity.getAgentId(), existing.getAgentType()));
            return false;
        }
    }

    public void deleteOracleLogParser(String agentId) {
        mongoTemplate.remove(Query.query(Criteria.where("agentId").is(agentId)
                .and("agentType").is(AgentProcessType.ORACLE_LOG_PARSER.getValue())), AgentProcessEntity.class);
    }
}
