package io.tapdata.flow.engine.V2.node.hazelcast.data.pdk;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.tapdata.cache.CacheInvalidationService;
import com.tapdata.cache.CacheUtil;
import com.tapdata.cache.external.ExternalStorageCacheGetter;
import com.tapdata.cache.external.ExternalStorageCacheStore;
import com.tapdata.constant.HazelcastUtil;
import com.tapdata.entity.dataflow.DataFlowCacheConfig;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import io.tapdata.construct.constructImpl.ConstructIMap;
import io.tapdata.construct.constructImpl.DocumentIMap;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.flow.engine.V2.util.ExternalStorageUtil;
import java.util.*;
import lombok.SneakyThrows;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class HazelcastTargetPdkCacheNodeTest{
    HazelcastTargetPdkCacheNode hazelcastTargetPdkCacheNode;
    ConstructIMap<Map<String, Map<String, Object>>> dataMap;
    @BeforeEach
    void init(){
        hazelcastTargetPdkCacheNode = mock(HazelcastTargetPdkCacheNode.class);
        DataFlowCacheConfig dataFlowCacheConfig = new DataFlowCacheConfig("field1", "cacheTest", "all", 1000L, 500L, 1000L, Set.of("field1", "field2"), null, null, "test", null, List.of("field1"));
        ReflectionTestUtils.setField(hazelcastTargetPdkCacheNode, "dataFlowCacheConfig", dataFlowCacheConfig);
        dataMap = mock(ConstructIMap.class);
        ReflectionTestUtils.setField(hazelcastTargetPdkCacheNode, "dataMap", dataMap);
    }
    @Test
    void waitsForCacheInvalidationServiceDuringStartup() {
        var service = mock(CacheInvalidationService.class);
        try (MockedStatic<HazelcastUtil> hazelcastUtil = mockStatic(HazelcastUtil.class)) {
            hazelcastUtil.when(HazelcastUtil::getCacheInvalidationService).thenReturn(null, service);
            when(hazelcastTargetPdkCacheNode.awaitCacheInvalidationService()).thenCallRealMethod();

            assertSame(service, hazelcastTargetPdkCacheNode.awaitCacheInvalidationService());
        }
    }

    @Test
    void legacyWriterRejectsRevisionedConfig() {
        var storage = new ExternalStorageDto();
        storage.setType("mongodb");
        try (MockedStatic<ExternalStorageUtil> external = mockStatic(ExternalStorageUtil.class)) {
            external.when(() -> ExternalStorageUtil.getExternalStorage(any(CacheNode.class))).thenReturn(storage);
            doCallRealMethod().when(hazelcastTargetPdkCacheNode).validateCacheKeyRevision(any());

            assertThrows(IllegalStateException.class,
                    () -> hazelcastTargetPdkCacheNode.validateCacheKeyRevision(config("payload", "revision-2")));
            assertDoesNotThrow(() -> hazelcastTargetPdkCacheNode.validateCacheKeyRevision(config("id", null)));
        }
    }

    @Test
    void snapshotDoesNotWriteBeforeInvalidationServiceIsReady() {
        ReflectionTestUtils.setField(hazelcastTargetPdkCacheNode, "mongoBackedCache", true);
        var snapshot = new TapInsertRecordEvent();
        snapshot.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "INITIAL_SYNC");
        doCallRealMethod().when(hazelcastTargetPdkCacheNode).processEvents(anyList());
        when(hazelcastTargetPdkCacheNode.awaitCacheInvalidationService())
                .thenThrow(new IllegalStateException("Invalidation service unavailable"));

        assertThrows(IllegalStateException.class, () -> hazelcastTargetPdkCacheNode.processEvents(List.of(snapshot)));
        verifyNoInteractions(dataMap);
    }

    @Test
    void nonMongoSnapshotWritesWithoutInvalidationService() throws Exception {
        var snapshot = new TapInsertRecordEvent();
        snapshot.setAfter(Map.of("field1", "row"));
        snapshot.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "INITIAL_SYNC");
        doCallRealMethod().when(hazelcastTargetPdkCacheNode).processEvents(anyList());

        try (MockedStatic<HazelcastUtil> ignored = mockStatic(HazelcastUtil.class)) {
            hazelcastTargetPdkCacheNode.processEvents(List.of(snapshot));
        }
        verify(hazelcastTargetPdkCacheNode, never()).awaitCacheInvalidationService();
        verify(dataMap).insert(eq("row-"), anyMap());
    }

    @Test
    void mongoSnapshotFailureToPublishInvalidationFailsTheBatch() throws Exception {
        var snapshot = new TapInsertRecordEvent();
        snapshot.setAfter(Map.of("field1", "row"));
        snapshot.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "INITIAL_SYNC");
        var invalidation = mock(CacheInvalidationService.class);
        ReflectionTestUtils.setField(hazelcastTargetPdkCacheNode, "mongoBackedCache", true);
        when(hazelcastTargetPdkCacheNode.awaitCacheInvalidationService()).thenReturn(invalidation);
        doCallRealMethod().when(hazelcastTargetPdkCacheNode).processEvents(anyList());
        var failure = new IllegalStateException("Notification unavailable");
        doThrow(failure).when(invalidation).publishSnapshotInvalidations(any(), anySet(), eq(true));

        assertSame(failure, assertThrows(IllegalStateException.class,
                () -> hazelcastTargetPdkCacheNode.processEvents(List.of(snapshot))));
        verify(dataMap).insert(eq("row-"), anyMap());
    }

    @Test
    @SneakyThrows
    void processEventsTest() {
        List<TapEvent> tapEvents = new ArrayList<>();
        TapUpdateRecordEvent tapEvent = new TapUpdateRecordEvent();
        Map<String, Object> before = new HashMap<>();
        before.put("field1", "value1");
        before.put("field2", "value2");
        before.put("field3", "value3");
        before.put("field4", "value4");
        tapEvent.setBefore(before);
        Map<String, Object> after = new HashMap<>();
        after.put("field1", "value1");
        after.put("field2", "value2-test");
        after.put("field3", "value3");
        after.put("field4", "value4");
        tapEvent.setAfter(after);
        tapEvents.add(tapEvent);
        doCallRealMethod().when(hazelcastTargetPdkCacheNode).processEvents(tapEvents);
        hazelcastTargetPdkCacheNode.processEvents(tapEvents);
        Map<String, Object> cacheFieldRow = new HashMap<>();
        cacheFieldRow.put("field1", "value1");
        cacheFieldRow.put("field2", "value2-test");
        Map<String, Map<String, Object>> recordMap = new HashMap<>();
        recordMap.put("value1-", cacheFieldRow);
        verify(dataMap, times(1)).insert("value1-", recordMap);
    }

    private static final String NAME = "develop-key-restart-probe";
    private static final String MAP_NAME = CacheUtil.CACHE_NAME_PREFIX + NAME;

    @Test
    void changedKeyCannotReadRetainedRowsFromAnEarlierRevision() throws Throwable {
        var hazelcast = mock(HazelcastInstance.class);
        @SuppressWarnings("unchecked")
        IMap<String, Object> map = mock(IMap.class);
        Map<String, Object> records = new HashMap<>();
        when(hazelcast.<String, Object>getMap(MAP_NAME)).thenReturn(map);
        when(map.getName()).thenReturn(MAP_NAME);
        when(map.get(anyString())).thenAnswer(call -> records.get(call.getArgument(0)));
        when(map.containsKey(anyString())).thenAnswer(call -> records.containsKey(call.getArgument(0)));
        when(map.put(anyString(), any())).thenAnswer(call -> records.put(call.getArgument(0), call.getArgument(1)));
        when(map.remove(anyString())).thenAnswer(call -> records.remove(call.getArgument(0)));

        var invalidation = mock(CacheInvalidationService.class);
        try (MockedStatic<ExternalStorageUtil> external = mockStatic(ExternalStorageUtil.class);
             MockedStatic<HazelcastUtil> hazelcastUtil = mockStatic(HazelcastUtil.class)) {
            var storage = new ExternalStorageDto();
            storage.setType("mongodb");
            external.when(() -> ExternalStorageUtil.getExternalStorage(any(CacheNode.class))).thenReturn(storage);
            hazelcastUtil.when(HazelcastUtil::getCacheInvalidationService).thenReturn(invalidation);

            var first = writer(hazelcast, "id", null);
            var insert = new TapInsertRecordEvent();
            insert.setAfter(row(62001, "alpha"));
            insert.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "INITIAL_SYNC");
            first.processEvents(List.of(insert, insert));
            String legacyKey = CacheUtil.cacheKey(62001);
            verify(invalidation).publishSnapshotInvalidations(MAP_NAME, Set.of(legacyKey), true);
            verify(invalidation, never()).publishInvalidation(MAP_NAME, legacyKey);
            verify(map, never()).remove(legacyKey);
            assertEquals("alpha", getter(hazelcast, "id", null).getAndSetCache(NAME, false, 62001).get("payload"));

            var second = writer(hazelcast, "payload", "revision-2");
            var snapshotInsert = new TapInsertRecordEvent();
            snapshotInsert.setAfter(row(62001, "alpha"));
            snapshotInsert.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "INITIAL_SYNC");
            second.processEvents(List.of(snapshotInsert, snapshotInsert));
            String obsoleteKey = CacheUtil.externalStorageKey("revision-2", CacheUtil.cacheKey("alpha"));
            assertTrue(records.containsKey(obsoleteKey));
            verify(invalidation).publishSnapshotInvalidations(MAP_NAME, Set.of(obsoleteKey), true);
            verify(invalidation, never()).publishInvalidation(MAP_NAME, obsoleteKey);
            clearInvocations(invalidation);
            var update = new TapUpdateRecordEvent();
            update.setBefore(row(62001, "alpha"));
            update.setAfter(row(62001, "bravo"));
            update.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "CDC");
            second.processEvents(List.of(update));

            var reader = getter(hazelcast, "payload", "revision-2");
            assertTrue(records.containsKey(CacheUtil.cacheKey(62001)), "the legacy data is still stored");
            assertNull(reader.getAndSetCache(NAME, false, 62001));
            assertNull(reader.getAndSetCache(NAME, false, "alpha"));
            assertEquals(62001, reader.getAndSetCache(NAME, false, "bravo").get("id"));
            assertEquals(1, reader.getAndSetCacheArray(NAME, false, "bravo").size());
            verify(invalidation).publishInvalidation(MAP_NAME, obsoleteKey);
            verify(invalidation).publishInvalidation(MAP_NAME,
                    CacheUtil.externalStorageKey("revision-2", CacheUtil.cacheKey("bravo")));

            assertEquals(62001, getter(hazelcast, "payload", "revision-2")
                    .getAndSetCache(NAME, false, "bravo").get("id"));
            assertNull(getter(hazelcast, "id", "revision-3").getAndSetCache(NAME, false, 62001));

            var store = new ExternalStorageCacheStore(config("payload", "revision-2"), hazelcast);
            store.cacheRow(NAME, CacheUtil.cacheKey("delta"), List.of(row(62002, "delta")));
            assertEquals(62002, reader.getAndSetCache(NAME, false, "delta").get("id"));
            store.removeByKey(NAME, CacheUtil.cacheKey("delta"), CacheUtil.cacheKey(62002));
            assertNull(reader.getAndSetCache(NAME, false, "delta"));
        }
    }

    @Test
    void pushWriteWithNullFieldsRetainsFullRowAndEmptyFieldsWritesEmptyRow() throws Throwable {
        var hazelcast = mock(HazelcastInstance.class);
        @SuppressWarnings("unchecked")
        IMap<String, Object> map = mock(IMap.class);
        Map<String, Object> records = new HashMap<>();
        when(hazelcast.<String, Object>getMap(MAP_NAME)).thenReturn(map);
        when(map.getName()).thenReturn(MAP_NAME);
        when(map.get(anyString())).thenAnswer(call -> records.get(call.getArgument(0)));
        when(map.containsKey(anyString())).thenAnswer(call -> records.containsKey(call.getArgument(0)));
        when(map.put(anyString(), any())).thenAnswer(call -> records.put(call.getArgument(0), call.getArgument(1)));
        when(map.remove(anyString())).thenAnswer(call -> records.remove(call.getArgument(0)));

        var invalidation = mock(CacheInvalidationService.class);
        try (MockedStatic<ExternalStorageUtil> external = mockStatic(ExternalStorageUtil.class);
             MockedStatic<HazelcastUtil> hazelcastUtil = mockStatic(HazelcastUtil.class)) {
            var storage = new ExternalStorageDto();
            storage.setType("mongodb");
            external.when(() -> ExternalStorageUtil.getExternalStorage(any(CacheNode.class))).thenReturn(storage);
            hazelcastUtil.when(HazelcastUtil::getCacheInvalidationService).thenReturn(invalidation);

            DataFlowCacheConfig nullFieldsCfg = configWithFields("id", null, null);
            var nullWriter = writerWithConfig(hazelcast, nullFieldsCfg);
            var insert = new TapInsertRecordEvent();
            Map<String, Object> full = new HashMap<>(Map.of("id", 70001, "payload", "alpha", "extra", "secret"));
            insert.setAfter(full);
            insert.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "CDC");
            nullWriter.processEvents(List.of(insert));

            var nullReader = getterWithConfig(hazelcast, nullFieldsCfg);
            Map<String, Object> hitFull = nullReader.getAndSetCache(NAME, false, 70001);
            assertEquals(full, hitFull);

            DataFlowCacheConfig emptyFieldsCfg = configWithFields("id", "rev-empty", Collections.emptySet());
            var emptyWriter = writerWithConfig(hazelcast, emptyFieldsCfg);
            emptyWriter.processEvents(List.of(insert));

            var emptyReader = getterWithConfig(hazelcast, emptyFieldsCfg);
            Map<String, Object> hitEmpty = emptyReader.getAndSetCache(NAME, false, 70001);
            assertNotNull(hitEmpty);
            assertTrue(hitEmpty.isEmpty());
        }
    }

    private static ExternalStorageCacheGetter getter(HazelcastInstance hazelcast, String key, String revision) {
        return getterWithConfig(hazelcast, config(key, revision));
    }

    private static ExternalStorageCacheGetter getterWithConfig(HazelcastInstance hazelcast, DataFlowCacheConfig config) {
        var store = new ExternalStorageCacheStore(config, hazelcast);
        return new ExternalStorageCacheGetter(store, config, mock(ClientMongoOperator.class), hazelcast);
    }

    private static HazelcastTargetPdkCacheNode writer(HazelcastInstance hazelcast, String key, String revision)
            throws Exception {
        return writerWithConfig(hazelcast, config(key, revision));
    }

    private static HazelcastTargetPdkCacheNode writerWithConfig(HazelcastInstance hazelcast, DataFlowCacheConfig config)
            throws Exception {
        var node = mock(HazelcastTargetPdkCacheNode.class);
        var storage = ExternalStorageUtil.getExternalStorage(config.getCacheNode());
        ReflectionTestUtils.setField(node, "dataFlowCacheConfig", config);
        ReflectionTestUtils.setField(node, "cacheKeyRevision",
                CacheUtil.mongoCacheKeyRevision(config.getCacheNode(), storage));
        ReflectionTestUtils.setField(node, "mongoBackedCache", true);
        ReflectionTestUtils.setField(node, "dataMap",
                new DocumentIMap<>(hazelcast, "probe-" + config.getCacheKeys(), MAP_NAME));
        doCallRealMethod().when(node).processEvents(anyList());
        doCallRealMethod().when(node).awaitCacheInvalidationService();
        return node;
    }

    private static DataFlowCacheConfig config(String key, String revision) {
        return configWithFields(key, revision, Set.of("id", "payload"));
    }

    private static DataFlowCacheConfig configWithFields(String key, String revision, Set<String> fields) {
        var config = new DataFlowCacheConfig(key, NAME, "all", 1000L, 500L, 1000L,
                fields, null, null, "probe", null, List.of("id"));
        var cacheNode = new CacheNode();
        cacheNode.setCacheKeys(key);
        cacheNode.setCacheKeyRevision(revision);
        config.setCacheNode(cacheNode);
        return config;
    }

    private static Map<String, Object> row(int id, String payload) {
        return new HashMap<>(Map.of("id", id, "payload", payload));
    }
}
