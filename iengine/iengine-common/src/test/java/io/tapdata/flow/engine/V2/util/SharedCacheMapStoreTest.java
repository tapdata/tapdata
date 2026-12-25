package io.tapdata.flow.engine.V2.util;

import com.hazelcast.config.Config;
import com.hazelcast.map.MapLoaderLifecycleSupport;
import com.hazelcast.persistence.store.impl.MongoDBIMap;
import com.tapdata.tm.commons.externalStorage.CacheCollection;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SharedCacheMapStoreTest {
    private final Config config = new Config();
    private final MongoDBIMap original = mock(MongoDBIMap.class);
    private final ExternalStorageDto storage = new ExternalStorageDto();
    private static final String NAME = "share-cache-test";

    SharedCacheMapStoreTest() {
        storage.setId(new ObjectId());
        storage.setTable(CacheCollection.name(storage.getId()));
        storage.setType("mongodb");
        storage.setAttrs(Map.of(CacheCollection.OWNER, "cache", CacheCollection.KEY_FORMAT, CacheCollection.RAW));
    }

    @Test
    void reusesAdapterAndReleasesWithoutDeleting() {
        var cfg = config.getMapConfig(NAME).getMapStoreConfig().setImplementation(original);
        SharedCacheMapStore.install(config, NAME, storage);
        var adapter = assertInstanceOf(SharedCacheMapStore.class, cfg.getImplementation());
        SharedCacheMapStore.install(config, NAME, storage);
        assertSame(adapter, cfg.getImplementation());
        adapter.destroy();
        verify(original).doDestroy();
        verifyNoMoreInteractions(original);
    }

    @Test
    void leavesOtherMapsAndUnmanagedCollectionsAlone() {
        for (String name : new String[]{"merge", "join-key", "PdkStateMap"}) {
            var cfg = config.getMapConfig(name).getMapStoreConfig().setImplementation(original);
            SharedCacheMapStore.install(config, name, storage);
            assertSame(original, cfg.getImplementation());
        }
        storage.setAttrs(Map.of());
        var cfg = config.getMapConfig(NAME).getMapStoreConfig().setImplementation(original);
        SharedCacheMapStore.install(config, NAME, storage);
        assertSame(original, cfg.getImplementation());
        ((MapLoaderLifecycleSupport) cfg.getImplementation()).destroy();
        verify(original).destroy();
    }
}
