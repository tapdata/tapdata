package io.tapdata.flow.engine.V2.util;

import com.hazelcast.config.Config;
import com.hazelcast.config.MapStoreConfig;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.MapLoaderLifecycleSupport;
import com.hazelcast.map.MapStore;
import com.hazelcast.persistence.store.impl.MongoDBIMap;
import com.tapdata.cache.CacheUtil;
import com.tapdata.tm.commons.externalStorage.CacheCollection;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;

import java.util.Collection;
import java.util.Map;
import java.util.Properties;

/** Only the member lifecycle uses this adapter. Explicit reset and TTL use the registered store. */
final class SharedCacheMapStore implements MapStore<String, Object>, MapLoaderLifecycleSupport {
    private final MongoDBIMap delegate;

    private SharedCacheMapStore(MongoDBIMap delegate) {
        this.delegate = delegate;
    }

    static void install(Config config, String name, ExternalStorageDto storage) {
        if (storage == null || !"mongodb".equals(storage.getType()) || !name.startsWith(CacheUtil.CACHE_NAME_PREFIX)) {
            return;
        }
        // A blank template table uses the existing per-map collection. Keep its name across upgrades.
        boolean perMap = storage.getTable() == null || storage.getTable().isBlank();
        if (!perMap && (storage.getAttrs() == null || !CacheCollection.owns(storage.getAttrs().get(CacheCollection.OWNER),
                storage.getId(), storage.getTable(), storage.getAttrs()))) {
            return;
        }
        MapStoreConfig store = config.getMapConfig(name).getMapStoreConfig();
        Object implementation = store.getImplementation();
        if (implementation instanceof SharedCacheMapStore) return;
        if (!(implementation instanceof MongoDBIMap mongo)) {
            throw new IllegalStateException("Managed cache requires a MongoDB map store");
        }
        store.setImplementation(new SharedCacheMapStore(mongo));
    }

    @Override
    public void init(HazelcastInstance instance, Properties properties, String mapName) {
        delegate.init(instance, properties, mapName);
    }

    @Override
    public void destroy() {
        // Hazelcast calls this after flushing on graceful shutdown. Preserve the collection.
        delegate.doDestroy();
    }

    @Override public Object load(String key) { return delegate.load(key); }
    @Override public Map<String, Object> loadAll(Collection<String> keys) { return delegate.loadAll(keys); }
    @Override public Iterable<String> loadAllKeys() { return delegate.loadAllKeys(); }
    @Override public void store(String key, Object value) { delegate.store(key, value); }
    @Override public void storeAll(Map<String, Object> values) { delegate.storeAll(values); }
    @Override public void delete(String key) { delegate.delete(key); }
    @Override public void deleteAll(Collection<String> keys) { delegate.deleteAll(keys); }
}
