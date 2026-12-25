package com.tapdata.cache;

import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.externalStorage.CacheCollection;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class RawCacheKeyTest {
    @Test
    void physicalBindingRetainsInvalidationRevisionOnly() {
        CacheNode node = new CacheNode();
        node.setId("node");
        node.setCacheKeyRevision("generation");
        ExternalStorageDto storage = new ExternalStorageDto();
        storage.setId(new ObjectId());
        storage.setType("mongodb");
        storage.setTable(CacheCollection.name(storage.getId()));
        storage.setAttrs(Map.of(CacheCollection.OWNER, node.getId(), CacheCollection.KEY_FORMAT, CacheCollection.RAW));
        assertEquals("generation", CacheUtil.mongoCacheKeyRevision(node, storage));
        assertEquals("1-", CacheUtil.externalStorageKey(CacheUtil.storageKeyRevision(node, storage), "1-"));
        storage.setAttrs(Map.of(CacheCollection.OWNER, node.getId()));
        assertThrows(IllegalStateException.class, () -> CacheCollection.requireOwner(node.getId(), storage));
        storage.setTable(null);
        assertEquals("share-cache-key:generation:1-",
                CacheUtil.externalStorageKey(CacheUtil.storageKeyRevision(node, storage), "1-"));
    }
}
