package io.tapdata.flow.engine.V2.util;

import com.hazelcast.config.Config;
import com.hazelcast.map.MapLoaderLifecycleSupport;
import com.hazelcast.persistence.store.impl.MongoDBIMap;
import com.tapdata.tm.commons.externalStorage.CacheCollection;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.mongo.HttpClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import org.springframework.data.mongodb.core.query.Query;

import java.util.List;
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

    @Test
    void preservesPerMapStorageOnShutdown() {
        storage.setTable(" ");
        storage.setAttrs(null);
        var cfg = config.getMapConfig(NAME).getMapStoreConfig().setImplementation(original);
        SharedCacheMapStore.install(config, NAME, storage);
        assertInstanceOf(SharedCacheMapStore.class, cfg.getImplementation()).destroy();
        verify(original).doDestroy();
        verifyNoMoreInteractions(original);
    }

    @Test
    void loadsBoundStorageForCacheTasksInsteadOfLegacyDefault() {
        var task = new TaskDto();
        task.setSyncType(TaskDto.SYNC_TYPE_MEM_CACHE);
        var dag = mock(DAG.class);
        task.setDag(dag);
        var node = new CacheNode();
        node.setId("cache");
        String id = storage.getId().toHexString();
        node.setExternalStorageId(id);
        when(dag.getNodes()).thenReturn(List.of(node));
        var legacy = new ExternalStorageDto();
        legacy.setId(new ObjectId());
        legacy.setDefaultStorage(true);
        legacy.setType("mongodb");
        legacy.setTable("shared");
        var client = mock(HttpClientMongoOperator.class);
        when(client.find(any(Query.class), eq(ConnectorConstant.EXTERNAL_STORAGE_COLLECTION), eq(ExternalStorageDto.class)))
                .thenAnswer(call -> {
                    Query query = call.getArgument(0);
                    return query.getQueryObject().toJson().contains(id) ? List.of(legacy, storage) : List.of(legacy);
                });
        var map = ExternalStorageUtil.getExternalStorageMap(task, client);
        assertSame(storage, ExternalStorageUtil.getExternalStorage(map, node, client, dag.getNodes(), null));
        legacy.setTable(null);
        map.remove(id);
        assertThrows(IllegalStateException.class,
                () -> ExternalStorageUtil.getExternalStorage(map, node, client, dag.getNodes(), null));
    }
}
