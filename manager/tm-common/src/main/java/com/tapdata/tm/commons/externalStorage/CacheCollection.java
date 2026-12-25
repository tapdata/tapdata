package com.tapdata.tm.commons.externalStorage;

import org.bson.types.ObjectId;

import java.util.Map;

/** Physical binding shared by TM, the cache producer, readers and the reset path. */
public final class CacheCollection {
    public static final String OWNER = "cacheNodeId";
    public static final String TEMPLATE = "cacheTemplateId";

    public static final String KEY_FORMAT = "cacheKeyFormat";
    public static final String RAW = "raw-v1";

    private CacheCollection() {}

    public static String name(ObjectId storageId) {
        return "td_cache_" + storageId.toHexString();
    }

    public static boolean owns(String nodeId, ObjectId storageId, String table, Map<String, String> attrs) {
        return nodeId != null && !nodeId.isBlank() && storageId != null && attrs != null
                && RAW.equals(attrs.get(KEY_FORMAT)) && nodeId.equals(attrs.get(OWNER)) && name(storageId).equals(table);
    }

    public static void requireOwner(String nodeId, ExternalStorageDto storage) {
        if (storage == null || !"mongodb".equals(storage.getType())) return;
        if (storage.getTable() == null || storage.getTable().isBlank()) return;
        if (!owns(nodeId, storage.getId(), storage.getTable(), storage.getAttrs())) {
            throw new IllegalStateException("Shared MongoDB cache requires migration before use or reset");
        }
    }
}
