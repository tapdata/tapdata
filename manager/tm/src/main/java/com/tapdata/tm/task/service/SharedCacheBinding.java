package com.tapdata.tm.task.service;

import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.externalStorage.CacheCollection;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.externalStorage.entity.ExternalStorageEntity;
import com.tapdata.tm.externalStorage.repository.ExternalStorageRepository;
import org.bson.types.ObjectId;
import org.springframework.beans.BeanUtils;
import org.springframework.stereotype.Component;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;

import java.util.HashMap;
import java.util.Objects;

/** Allocate an ordinary ExternalStorage record, readable even after a binary rollback. */
@Component
final class SharedCacheBinding {
    private final ExternalStorageRepository storage;

    SharedCacheBinding(ExternalStorageRepository storage) {
        this.storage = storage;
    }

    boolean bind(CacheNode node, CacheNode previous, UserDetail user) {
        String id = node.getExternalStorageId();
        ExternalStorageEntity source;
        if (id == null || id.isBlank() || "default".equals(id)) {
            source = storage.findOne(defaultQuery("defaultStorage", true, user))
                    .or(() -> storage.findOne(defaultQuery("name", "Tapdata MongoDB External Storage", user)))
                    .orElse(null);
            if (source == null) return false;
            id = source.getId().toHexString();
        } else {
            if (!ObjectId.isValid(id)) throw new BizException("External.Storage.Unavailable");
            source = storage.findById(new ObjectId(id), new Field())
                    .filter(value -> accessible(value, user))
                    .orElseThrow(() -> new BizException("External.Storage.Unavailable"));
        }
        if (!"mongodb".equals(source.getType()) || source.getTable() == null || source.getTable().isBlank()) {
            return false;
        }
        if (node.getId() == null || node.getId().isBlank()) throw new IllegalArgumentException("Missing cache node id");
        if (previous != null && Objects.equals(previous.getId(), node.getId())) {
            String oldId = previous.getExternalStorageId();
            if (id.equals(oldId) && owns(node, source)) return false;
            if (oldId != null && ObjectId.isValid(oldId) && !id.equals(oldId)) {
                ExternalStorageEntity current = storage.findById(new ObjectId(oldId), new Field())
                        .filter(value -> accessible(value, user)).orElse(null);
                if (current != null && owns(node, current) && id.equals(current.getAttrs().get(CacheCollection.TEMPLATE))) {
                    node.setExternalStorageId(oldId);
                    return false;
                }
            }
        }
        // Copy the stored representation, never a masked DTO or a decoded credential.
        ExternalStorageEntity target = new ExternalStorageEntity();
        BeanUtils.copyProperties(source, target, "id", "customId", "createAt", "lastUpdAt", "response_body");
        ObjectId allocated = new ObjectId();
        target.setId(allocated);
        target.setName(CacheCollection.name(allocated));
        target.setTable(CacheCollection.name(allocated));
        target.setDefaultStorage(false);
        target.setCanEdit(false);
        // Prior bindings can still be referenced by readers and rollback snapshots.
        // Reclaim only after checking all task references and retiring the rollback point.
        target.setCanDelete(false);
        target.setInit(false);
        var attrs = source.getAttrs() == null ? new HashMap<String, String>() : new HashMap<>(source.getAttrs());
        attrs.put(CacheCollection.KEY_FORMAT, CacheCollection.RAW);
        attrs.put(CacheCollection.OWNER, node.getId());
        attrs.put(CacheCollection.TEMPLATE, attrs.getOrDefault(CacheCollection.TEMPLATE, id));
        target.setAttrs(attrs);
        storage.insert(target, user);
        node.setExternalStorageId(allocated.toHexString());
        return true;
    }

    // The template may be system-owned or shared by users of the same tenant.
    private static boolean accessible(ExternalStorageEntity value, UserDetail user) {
        return value.getCustomId() == null || Objects.equals(value.getCustomId(), user.getCustomerId());
    }

    private static Query defaultQuery(String key, Object value, UserDetail user) {
        Criteria scope = Criteria.where("customId").is(null);
        if (user.getCustomerId() != null) {
            scope = new Criteria().orOperator(scope, Criteria.where("customId").is(user.getCustomerId()));
        }
        return Query.query(Criteria.where(key).is(value)).addCriteria(scope);
    }

    private static boolean owns(CacheNode node, ExternalStorageEntity storage) {
        return CacheCollection.owns(node.getId(), storage.getId(), storage.getTable(), storage.getAttrs());
    }
}
