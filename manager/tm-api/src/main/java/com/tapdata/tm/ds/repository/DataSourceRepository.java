package com.tapdata.tm.ds.repository;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.reporitory.BaseRepository;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.entity.DataSourceEntity;
import com.tapdata.tm.ds.utils.DSConfigUtil;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Repository;
import org.springframework.util.Assert;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * @Author: Zed
 * @Date: 2021/8/24
 * @Description:
 */
@Repository
public class DataSourceRepository extends BaseRepository<DataSourceEntity, ObjectId> {
    private static final Logger log = LoggerFactory.getLogger(DataSourceRepository.class);

    public DataSourceRepository(MongoTemplate mongoOperations) {
        super(DataSourceEntity.class, mongoOperations);
    }

    @Override
    protected void init() {
        super.init();
    }

    public DataSourceEntity importEntity(DataSourceEntity entity, UserDetail userDetail) {
        Assert.notNull(entity, "Entity must not be null!");

        // 保留导出文件中原始的 userId 和 createUser，避免被当前操作用户覆盖
        String originalUserId = entity.getUserId();
        String originalCreateUser = entity.getCreateUser();

        encryptConfig(entity);
        applyUserDetail(entity, userDetail);
        beforeCreateEntity(entity, userDetail);

        // 恢复导出环境的 userId 和 createUser（与导出数据保持一致）
        if (originalUserId != null && !originalUserId.isEmpty()) {
            entity.setUserId(originalUserId);
        }
        if (originalCreateUser != null && !originalCreateUser.isEmpty()) {
            entity.setCreateUser(originalCreateUser);
        }

        return mongoOperations.insert(entity, entityInformation.getCollectionName());
    }

    /**
     * 导入场景的 save：对已有文档执行 update 但保留原始 userId 和 createUser。
     * 对新文档委托给 importEntity()。
     */
    public DataSourceEntity importSave(DataSourceEntity entity, UserDetail userDetail) {
        Assert.notNull(entity, "Entity must not be null!");

        log.info("[importSave] called for entity id={}, isNew={}, entity.userId={}, entity.createUser={}, operator.userId={}",
                entity.getId(), entityInformation.isNew(entity), entity.getUserId(), entity.getCreateUser(),
                userDetail != null ? userDetail.getUserId() : "null");

        if (entityInformation.isNew(entity)) {
            log.info("[importSave] entity is new, delegating to importEntity");
            return importEntity(entity, userDetail);
        }

        // 保留原始值
        String originalUserId = entity.getUserId();
        String originalCreateUser = entity.getCreateUser();
        log.info("[importSave] preserved originalUserId={}, originalCreateUser={}", originalUserId, originalCreateUser);

        // 与 DataSourceRepository.save() 一致：先加密
        encryptConfig(entity);

        // 与 BaseRepository.save() 更新路径一致
        beforeUpdateEntity(entity, userDetail);
        Query query = getIdQuery(entity.getId());
        applyUserDetail(query, userDetail);
        Update update = buildUpdateSet(entity, userDetail);

        // 覆盖回原始 userId 和 createUser（buildUpdateSet 中 applyUserDetail 已将其改为 admin）
        // 先从 $setOnInsert 移除，再放入 $set，避免同一字段同时出现在两个操作符中导致 MongoDB 路径冲突
        Object setOnInsertObj = update.getUpdateObject().get("$setOnInsert");
        if (setOnInsertObj instanceof org.bson.Document) {
            org.bson.Document setOnInsert = (org.bson.Document) setOnInsertObj;
            setOnInsert.remove("userId");
            setOnInsert.remove("createUser");
        }
        if (originalUserId != null && !originalUserId.isEmpty()) {
            update.set("userId", originalUserId);
            entity.setUserId(originalUserId);
        }
        if (originalCreateUser != null && !originalCreateUser.isEmpty()) {
            update.set("createUser", originalCreateUser);
            entity.setCreateUser(originalCreateUser);
        }

        UpdateResult result = mongoOperations.updateFirst(query, update, entityInformation.getJavaType());

        log.info("[importSave] updateFirst result: matchedCount={}, modifiedCount={}, query={}",
                result.getMatchedCount(), result.getModifiedCount(), query);

        if (result.getMatchedCount() == 1) {
            return findOne(query, userDetail).orElse(entity);
        }
        log.warn("[importSave] updateFirst matched 0 documents! Returning entity as-is. entity.userId={}", entity.getUserId());
        return entity;
    }

    @Override
    public DataSourceEntity save(DataSourceEntity entity, UserDetail userDetail) {
        encryptConfig(entity);
        return super.save(entity, userDetail);
    }

    @Override
    public List<DataSourceEntity> saveAll(Iterable<DataSourceEntity> dataSourceEntities, UserDetail userDetail) {
        dataSourceEntities.forEach(this::encryptConfig);
        return super.saveAll(dataSourceEntities, userDetail);
    }

    @Override
    public Optional<DataSourceEntity> findOne(Query query, UserDetail userDetail) {
        Optional<DataSourceEntity> optional = super.findOne(query, userDetail);
        optional.ifPresent(this::decryptConfig);
        return optional;
    }

    @Override
    public Optional<DataSourceEntity> findOne(Query query) {
        Optional<DataSourceEntity> optional = super.findOne(query);
        optional.ifPresent(this::decryptConfig);
        return optional;
    }

    @Override
    public List<DataSourceEntity> findAll(Query query) {
        List<DataSourceEntity> list = super.findAll(query);
        if (list != null) {
            list.forEach(this::decryptConfig);
        }
        return list;
    }

    @Override
    public List<DataSourceEntity> findAll(Query query, UserDetail userDetail) {
        List<DataSourceEntity> list = super.findAll(query, userDetail);

        if (list != null) {
            list.forEach(this::decryptConfig);
        }
        return list;
    }

    @Override
    public List<DataSourceEntity> findAll(Where where, UserDetail userDetail) {
        List<DataSourceEntity> list = super.findAll(where, userDetail);
        if (list != null) {
            list.forEach(this::decryptConfig);
        }
        return list;
    }

    @Override
    public List<DataSourceEntity> findAll(Where where) {
        List<DataSourceEntity> list = super.findAll(where);
        if (list != null) {
            list.forEach(this::decryptConfig);
        }
        return list;
    }

    @Override
    public DataSourceEntity insert(DataSourceEntity entity, UserDetail userDetail) {
        this.encryptConfig(entity);
        return super.insert(entity, userDetail);
    }

    @Override
    public List<DataSourceEntity> insert(Iterable<DataSourceEntity> dataSourceEntities, UserDetail userDetail) {
        dataSourceEntities.forEach(this::encryptConfig);
        return super.insert(dataSourceEntities, userDetail);
    }

    @Override
    public long upsert(Query query, DataSourceEntity entity) {
        this.encryptConfig(entity);
        return super.upsert(query, entity);
    }

    @Override
    public long upsert(Query query, DataSourceEntity entity, UserDetail userDetail) {
        this.encryptConfig(entity);
        return super.upsert(query, entity, userDetail);
    }

    @Override
    public UpdateResult updateByWhere(Query query, DataSourceEntity entity, UserDetail userDetail) {
        this.encryptConfig(entity);
        return super.updateByWhere(query, entity, userDetail);
    }

    @Override
    public UpdateResult updateByWhere(Query query, DataSourceEntity set, DataSourceEntity setOnInsert, Map<String, Object> unset, UserDetail userDetail) {
        this.encryptConfig(set);
        this.encryptConfig(setOnInsert);
        return super.updateByWhere(query, set, setOnInsert, unset, userDetail);
    }

    @Override
    public Update buildUpdateSet(DataSourceEntity entity, UserDetail userDetail) {
        this.encryptConfig(entity);
        return super.buildUpdateSet(entity, userDetail);
    }

    // The caller updates one connection by ID. Apply dotted changes to its decrypted config,
    // then write the new ciphertext together with the other fields in the same MongoDB update.
    public boolean mergeConfigUpdate(Query query, Document fields, UserDetail user) {
        Query lookup = Query.of(query);
        lookup.fields().include("config").include("encryptConfig");
        DataSourceEntity stored = super.findOne(lookup, user).orElse(null);
        if (stored == null) {
            return false;
        }
        // Do not overwrite credentials changed after this read.
        query.addCriteria(Criteria.where("encryptConfig").is(stored.getEncryptConfig()));
        decryptConfig(stored);
        if (stored.getConfig() == null) {
            stored.setConfig(new LinkedHashMap<>());
        }
        for (String path : new ArrayList<>(fields.keySet())) {
            if (path.startsWith("config.")) {
                setConfigValue(stored.getConfig(), path.substring("config.".length()), fields.remove(path));
            }
        }
        encryptConfig(stored);
        fields.put("encryptConfig", stored.getEncryptConfig());
        fields.put("config", null);
        return true;
    }

    @SuppressWarnings("unchecked")
    private static void setConfigValue(Object parent, String path, Object value) {
        int separator = path.indexOf('.');
        String key = separator < 0 ? path : path.substring(0, separator);
        String remaining = separator < 0 ? null : path.substring(separator + 1);
        Object child;
        if (parent instanceof List<?> items) {
            List<Object> list = (List<Object>) items;
            int index = Integer.parseInt(key);
            if (index == list.size()) {
                list.add(null);
            }
            child = list.get(index);
            if (remaining == null || child == null) {
                child = remaining == null ? value : configContainer(remaining);
                list.set(index, child);
            }
        } else {
            Map<String, Object> fields = (Map<String, Object>) parent;
            if (remaining == null) {
                fields.put(key, value);
                return;
            }
            child = fields.computeIfAbsent(key, ignored -> configContainer(remaining));
        }
        if (remaining != null) {
            setConfigValue(child, remaining, value);
        }
    }

    private static Object configContainer(String path) {
        int separator = path.indexOf('.');
        String key = separator < 0 ? path : path.substring(0, separator);
        return !key.isEmpty() && key.chars().allMatch(Character::isDigit) ? new ArrayList<>() : new LinkedHashMap<>();
    }

    public void encryptConfig(DataSourceEntity entity) {
        //AES256Util.Aes256Encode()
        if (entity != null && entity.getConfig() != null) {
            try {
                String configData = JsonUtil.toJsonUseJacksonOrThrow(entity.getConfig());
                entity.setEncryptConfig(DSConfigUtil.encrypt(configData));
            } catch (JsonProcessingException | RuntimeException e) {
                throw new IllegalStateException("Encrypt connection config failed, connectionId: "
                        + entity.getId() + ", errorType: " + e.getClass().getSimpleName());
            }
            entity.setConfig(null);
        }
    }

    public void decryptConfig(DataSourceEntity entity) {
        //AES256Util.Aes256Encode()
        if (entity != null && entity.getEncryptConfig() != null) {
            String encodeCompressEncryptData = entity.getEncryptConfig();
            String decrypt;
            try {
                decrypt = DSConfigUtil.decrypt(encodeCompressEncryptData);
            } catch (Exception e) {
                throw new RuntimeException("Decrypt config failed, encrypt config: " + encodeCompressEncryptData, e);
            }
            try {
                entity.setConfig(JsonUtil.parseJsonUseJackson(decrypt, Map.class));
            } catch (Exception e) {
                throw new RuntimeException("Parse decrypt config to map failed: " + decrypt, e);
            }
            entity.setEncryptConfig(null);
        }
    }

}
