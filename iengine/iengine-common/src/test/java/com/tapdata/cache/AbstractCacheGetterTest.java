package com.tapdata.cache;

import com.tapdata.cache.external.ExternalStorageCacheGetter;
import com.tapdata.cache.serializer.AbstractSerializerCacheGetter;
import com.tapdata.cache.serializer.AbstractSerializerCacheStore;
import com.tapdata.entity.Connections;
import com.tapdata.entity.dataflow.DataFlowCacheConfig;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.construct.constructImpl.DocumentIMap;
import io.tapdata.flow.engine.V2.util.ExternalStorageUtil;
import io.tapdata.schema.TapTableUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.springframework.data.mongodb.core.query.Query;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class AbstractCacheGetterTest {

	private static final String CACHE_NAME = "test-cache";

	private ICacheStore cacheStore;
	private ICacheStats cacheStats;

	private Map<String, Object> fullRow() {
		Map<String, Object> row = new HashMap<>();
		row.put("POLICY_ID", "P1");
		row.put("CUSTOMER_ID", "C1");
		row.put("CAR_MODEL", "M1");
		row.put("CREATE_TIME", "2026-01-01");
		row.put("REMARK", "should-not-be-cached");
		return row;
	}

	private DataFlowCacheConfig cacheConfig(Set<String> fields, List<String> primaryKeys) {
		DataFlowCacheConfig config = new DataFlowCacheConfig();
		config.setCacheName(CACHE_NAME);
		config.setFields(fields);
		config.setPrimaryKeys(primaryKeys);
		return config;
	}

	/**
	 * 测试用的 CacheGetter：record/recordList 恒为空以强制走 lookup，
	 * 并用注入的 rows 作为源库返回值。
	 */
	private AbstractCacheGetter newGetter(DataFlowCacheConfig config, List<Map<String, Object>> sourceRows) {
		IDataSourceRowsGetter rowsGetter = keys -> sourceRows;
		return new AbstractCacheGetter(config, cacheStore, cacheStats, null) {
			@Override
			protected List<Map<String, Object>> getRecordList(String cacheName, Object... cacheKeys) {
				return null;
			}

			@Override
			protected Map<String, Object> getRecord(String cacheName, Object... cacheKeys) {
				return null;
			}

			@Override
			public IDataSourceRowsGetter getDataSourceRowsGetter() {
				return rowsGetter;
			}
		};
	}

	@BeforeEach
	void setUp() {
		cacheStore = mock(ICacheStore.class);
		cacheStats = mock(ICacheStats.class);
	}

	@SuppressWarnings("unchecked")
	private List<Map<String, Object>> captureCachedRows() throws Throwable {
		ArgumentCaptor<List<Map<String, Object>>> captor = ArgumentCaptor.forClass(List.class);
		ArgumentCaptor<List<String>> pkCaptor = ArgumentCaptor.forClass(List.class);
		verify(cacheStore).cacheRow(anyString(), anyString(), captor.capture(), pkCaptor.capture());
		List<Map<String, Object>> rows = captor.getValue();
		List<String> pkKeys = pkCaptor.getValue();
		assertEquals(rows.size(), pkKeys.size());
		for (String pkKey : pkKeys) {
			assertFalse("null-".equals(pkKey), "precomputed pkKey must not degrade to null-");
		}
		return rows;
	}

	@Nested
	class GetAndSetCache {

		@Test
		void projectsSelectedFieldsAndPk() throws Throwable {
			Set<String> fields = new HashSet<>();
			fields.add("CUSTOMER_ID");
			fields.add("CAR_MODEL");
			DataFlowCacheConfig config = cacheConfig(fields, java.util.Collections.singletonList("POLICY_ID"));
			List<Map<String, Object>> sourceRows = new ArrayList<>();
			sourceRows.add(fullRow());

			AbstractCacheGetter getter = newGetter(config, sourceRows);
			Map<String, Object> result = getter.getAndSetCache(CACHE_NAME, true, "P1");

			List<Map<String, Object>> cached = captureCachedRows();
			assertEquals(1, cached.size());
			Set<String> keys = cached.get(0).keySet();
			assertTrue(keys.contains("CUSTOMER_ID"));
			assertTrue(keys.contains("CAR_MODEL"));
			assertFalse(keys.contains("POLICY_ID"));
			assertFalse(keys.contains("CREATE_TIME"));
			assertFalse(keys.contains("REMARK"));

			// 返回值同样只含投影后的字段
			assertFalse(result.containsKey("REMARK"));
		}

		@Test
		void keepsAllFieldsWhenFieldsIsNull() throws Throwable {
			DataFlowCacheConfig config = cacheConfig(null, java.util.Collections.singletonList("POLICY_ID"));
			List<Map<String, Object>> sourceRows = new ArrayList<>();
			sourceRows.add(fullRow());

			AbstractCacheGetter getter = newGetter(config, sourceRows);
			Map<String, Object> result = getter.getAndSetCache(CACHE_NAME, true, "P1");

			List<Map<String, Object>> cached = captureCachedRows();
			assertTrue(cached.get(0).keySet().contains("REMARK"));
			assertTrue(result.containsKey("REMARK"));
		}

		@Test
		void projectsEmptyMapWithoutLeakingFieldsWhenFieldsIsEmptySet() throws Throwable {
			DataFlowCacheConfig config = cacheConfig(Collections.emptySet(), Collections.singletonList("POLICY_ID"));
			List<Map<String, Object>> sourceRows = Collections.singletonList(fullRow());

			AbstractCacheGetter getter = newGetter(config, sourceRows);
			Map<String, Object> result = getter.getAndSetCache(CACHE_NAME, true, "P1");

			List<Map<String, Object>> cached = captureCachedRows();
			assertEquals(1, cached.size());
			assertTrue(cached.get(0).isEmpty());
			assertNotNull(result);
			assertTrue(result.isEmpty());
			result.put("mutableCheck", 1);
			assertEquals(1, result.get("mutableCheck"));
		}

		@Test
		void cachesAndHitsEmptyProjectedRowWithoutMisclassifyingAsMiss() throws Throwable {
			DataFlowCacheConfig config = cacheConfig(Collections.emptySet(), Collections.singletonList("POLICY_ID"));
			Map<String, Map<String, Object>> dataMap = new HashMap<>();
			Map<String, Set<String>> indexMap = new HashMap<>();
			AbstractSerializerCacheStore store = new AbstractSerializerCacheStore(config, dataMap, indexMap) {
			};
			AtomicInteger sourceCalls = new AtomicInteger(0);
			IDataSourceRowsGetter rowsGetter = keys -> {
				sourceCalls.incrementAndGet();
				return Collections.singletonList(fullRow());
			};
			AbstractSerializerCacheGetter getter = new AbstractSerializerCacheGetter(
					config, store, cacheStats, indexMap, dataMap, null) {
				@Override
				public IDataSourceRowsGetter getDataSourceRowsGetter() {
					return rowsGetter;
				}
			};

			Map<String, Object> first = getter.getCache(CACHE_NAME, true, "P1");
			Map<String, Object> second = getter.getCache(CACHE_NAME, true, "P1");

			assertNotNull(first);
			assertTrue(first.isEmpty());
			assertNotNull(second);
			assertTrue(second.isEmpty());
			assertEquals(1, sourceCalls.get());
			verify(cacheStats).hitRateStats(CACHE_NAME, false);
			verify(cacheStats).hitRateStats(CACHE_NAME, true);
		}

		@Test
		void doesNotLookupWhenLookupFalse() throws Throwable {
			DataFlowCacheConfig config = cacheConfig(new HashSet<>(java.util.Arrays.asList("CUSTOMER_ID")),
					java.util.Collections.singletonList("POLICY_ID"));
			AbstractCacheGetter getter = newGetter(config, new ArrayList<>());
			getter.getAndSetCache(CACHE_NAME, false, "P1");
			verify(cacheStore, org.mockito.Mockito.never()).cacheRow(anyString(), anyString(), any());
			verify(cacheStore, org.mockito.Mockito.never()).cacheRow(anyString(), anyString(), any(), any());
		}
	}

	@Nested
	class GetAndSetCacheArray {

		@Test
		void projectsSelectedFieldsAndPk() throws Throwable {
			Set<String> fields = new HashSet<>();
			fields.add("CUSTOMER_ID");
			fields.add("CAR_MODEL");
			DataFlowCacheConfig config = cacheConfig(fields, java.util.Collections.singletonList("POLICY_ID"));
			List<Map<String, Object>> sourceRows = new ArrayList<>();
			sourceRows.add(fullRow());
			sourceRows.add(fullRow());

			AbstractCacheGetter getter = newGetter(config, sourceRows);
			List<Map<String, Object>> result = getter.getAndSetCacheArray(CACHE_NAME, true, "P1");

			List<Map<String, Object>> cached = captureCachedRows();
			assertEquals(2, cached.size());
			for (Map<String, Object> row : cached) {
				Set<String> keys = row.keySet();
				assertTrue(keys.contains("CUSTOMER_ID"));
				assertTrue(keys.contains("CAR_MODEL"));
				assertFalse(keys.contains("POLICY_ID"));
				assertFalse(keys.contains("CREATE_TIME"));
				assertFalse(keys.contains("REMARK"));
			}
			assertEquals(2, result.size());
			assertFalse(result.get(0).containsKey("REMARK"));
		}

		@Test
		void projectsEmptyMapsWhenFieldsIsEmptySet() throws Throwable {
			DataFlowCacheConfig config = cacheConfig(Collections.emptySet(), Collections.singletonList("POLICY_ID"));
			List<Map<String, Object>> sourceRows = Arrays.asList(fullRow(), fullRow());

			AbstractCacheGetter getter = newGetter(config, sourceRows);
			List<Map<String, Object>> result = getter.getAndSetCacheArray(CACHE_NAME, true, "P1");

			List<Map<String, Object>> cached = captureCachedRows();
			assertEquals(2, cached.size());
			assertTrue(cached.get(0).isEmpty());
			assertTrue(cached.get(1).isEmpty());
			assertEquals(2, result.size());
			assertTrue(result.get(0).isEmpty());
			assertTrue(result.get(1).isEmpty());
		}
	}

	@Nested
	class CacheUtilFieldsProjectionConfig {

		@Test
		void preservesNullVsEmptyFieldsInRegisterCacheAndGetCacheConfigOrThrow() {
			TableNode tableNode = new TableNode();
			tableNode.setId("src-1");
			tableNode.setConnectionId("conn-1");
			tableNode.setTableName("orders");

			CacheNode nullFieldsNode = new CacheNode();
			nullFieldsNode.setId("cache-null");
			nullFieldsNode.setCacheName("c-null");
			nullFieldsNode.setCacheKeys("k");
			nullFieldsNode.setMaxRows(1000L);
			nullFieldsNode.setTtl(0L);
			nullFieldsNode.setFields(null);

			CacheNode emptyFieldsNode = new CacheNode();
			emptyFieldsNode.setId("cache-empty");
			emptyFieldsNode.setCacheName("c-empty");
			emptyFieldsNode.setCacheKeys("k");
			emptyFieldsNode.setMaxRows(1000L);
			emptyFieldsNode.setTtl(0L);
			emptyFieldsNode.setFields(Collections.emptyList());

			Connections conn = new Connections();
			conn.setId("conn-1");
			ClientMongoOperator operator = mock(ClientMongoOperator.class);
			when(operator.findOne(any(Query.class), anyString(), eq(Connections.class))).thenReturn(conn);
			ICacheConfigurator configurator = mock(ICacheConfigurator.class);

			try (MockedStatic<TapTableUtil> tapTableUtil = mockStatic(TapTableUtil.class)) {
				tapTableUtil.when(() -> TapTableUtil.getTapTableByConnectionId("conn-1", "orders")).thenReturn(null);

				CacheUtil.registerCache(nullFieldsNode, tableNode, conn, operator, configurator);
				CacheUtil.registerCache(emptyFieldsNode, tableNode, conn, operator, configurator);

				ArgumentCaptor<DataFlowCacheConfig> cfgCaptor = ArgumentCaptor.forClass(DataFlowCacheConfig.class);
				verify(configurator, org.mockito.Mockito.times(2)).registerCache(cfgCaptor.capture());
				assertNull(cfgCaptor.getAllValues().get(0).getFields());
				assertNotNull(cfgCaptor.getAllValues().get(1).getFields());
				assertTrue(cfgCaptor.getAllValues().get(1).getFields().isEmpty());

				TaskDto nullTask = new TaskDto();
				nullTask.setDag(DAG.build(new Dag(
						Collections.singletonList(new Edge("src-1", "cache-null")),
						Arrays.asList(tableNode, nullFieldsNode))));
				DataFlowCacheConfig nullCfg = CacheUtil.getCacheConfigOrThrow(nullTask, operator);
				assertNotNull(nullCfg);
				assertNull(nullCfg.getFields());

				TaskDto emptyTask = new TaskDto();
				emptyTask.setDag(DAG.build(new Dag(
						Collections.singletonList(new Edge("src-1", "cache-empty")),
						Arrays.asList(tableNode, emptyFieldsNode))));
				DataFlowCacheConfig emptyCfg = CacheUtil.getCacheConfigOrThrow(emptyTask, operator);
				assertNotNull(emptyCfg);
				assertNotNull(emptyCfg.getFields());
				assertTrue(emptyCfg.getFields().isEmpty());
			}
			assertNull(CacheUtil.returnCacheRow(null));
			assertTrue(CacheUtil.returnCacheRow(Collections.emptyMap()).isEmpty());

			Map<String, Object> sourceRow = fullRow();
			Map<String, Object> nullFieldsProjected = CacheUtil.cacheFieldRow(sourceRow, null);
			assertEquals(sourceRow, nullFieldsProjected);
			nullFieldsProjected.put("EXTRA", "mutated");
			assertFalse(sourceRow.containsKey("EXTRA"));
			assertNull(CacheUtil.cacheFieldRow(null, null));
			assertTrue(CacheUtil.cacheFieldRow(sourceRow, Collections.emptySet()).isEmpty());
		}
	}

	@Nested
	class CachedHitProjectionOnLegacyFullPayload {

		@Test
		void externalStorageCacheHitProjectsLegacyFullPayloadForEmptyAndSelectedFields() throws Throwable {
			Map<String, Map<String, Object>> persisted = new HashMap<>();
			persisted.put("P1-", fullRow());

			for (Set<String> fields : Arrays.asList(Collections.<String>emptySet(), Collections.singleton("CUSTOMER_ID"), null)) {
				DataFlowCacheConfig config = cacheConfig(fields, Collections.singletonList("POLICY_ID"));
				ExternalStorageCacheGetter getter;
				try (MockedStatic<ExternalStorageUtil> externalStorageUtil = mockStatic(ExternalStorageUtil.class);
					 MockedConstruction<DocumentIMap> ignored = mockConstruction(DocumentIMap.class,
							 (mockMap, ctx) -> when(mockMap.find(anyString())).thenReturn(persisted))) {
					externalStorageUtil.when(() -> ExternalStorageUtil.getExternalStorage((Node) any()))
							.thenReturn(new ExternalStorageDto());
					getter = new ExternalStorageCacheGetter(cacheStore, config, null, null);
				}

				Map<String, Object> viaGetCache = getter.getCache(CACHE_NAME, false, "P1");
				Map<String, Object> viaGetAndSet = getter.getAndSetCache(CACHE_NAME, false, "P1");
				List<Map<String, Object>> viaArray = getter.getAndSetCacheArray(CACHE_NAME, false, "P1");

				assertNotNull(viaGetCache);
				assertNotNull(viaGetAndSet);
				assertEquals(1, viaArray.size());
				if (fields == null) {
					assertEquals(fullRow(), viaGetCache);
					assertEquals(fullRow(), viaGetAndSet);
					assertEquals(fullRow(), viaArray.get(0));
				} else if (fields.isEmpty()) {
					assertTrue(viaGetCache.isEmpty());
					assertTrue(viaGetAndSet.isEmpty());
					assertTrue(viaArray.get(0).isEmpty());
				} else {
					assertEquals(Collections.singletonMap("CUSTOMER_ID", "C1"), viaGetCache);
					assertEquals(Collections.singletonMap("CUSTOMER_ID", "C1"), viaGetAndSet);
					assertEquals(Collections.singletonMap("CUSTOMER_ID", "C1"), viaArray.get(0));
				}
			}
		}

		@Test
		void serializerCacheHitProjectsLegacyFullPayloadForEmptyAndSelectedFields() throws Throwable {
			Map<String, Map<String, Object>> dataMap = new HashMap<>();
			Map<String, Set<String>> indexMap = new HashMap<>();
			dataMap.put("P1-", fullRow());
			indexMap.put(CacheUtil.cacheKey("P1"), Collections.singleton("P1-"));

			for (Set<String> fields : Arrays.asList(Collections.<String>emptySet(), Collections.singleton("CUSTOMER_ID"))) {
				DataFlowCacheConfig config = cacheConfig(fields, Collections.singletonList("POLICY_ID"));
				AbstractSerializerCacheGetter getter = new AbstractSerializerCacheGetter(
						config, cacheStore, cacheStats, indexMap, dataMap, null) {
				};

				Map<String, Object> single = getter.getCache(CACHE_NAME, false, "P1");
				List<Map<String, Object>> array = getter.getAndSetCacheArray(CACHE_NAME, false, "P1");

				assertNotNull(single);
				assertEquals(1, array.size());
				if (fields.isEmpty()) {
					assertTrue(single.isEmpty());
					assertTrue(array.get(0).isEmpty());
				} else {
					assertEquals(Collections.singletonMap("CUSTOMER_ID", "C1"), single);
					assertEquals(Collections.singletonMap("CUSTOMER_ID", "C1"), array.get(0));
				}
			}
		}
	}

	@Nested
	class DataSourceRowsGetter {

		private ExternalStorageCacheGetter newExternalStorageGetter(DataFlowCacheConfig config) {
			try (MockedStatic<ExternalStorageUtil> externalStorageUtil = mockStatic(ExternalStorageUtil.class);
				 MockedConstruction<DocumentIMap> ignored = mockConstruction(DocumentIMap.class)) {
				externalStorageUtil.when(() -> ExternalStorageUtil.getExternalStorage((Node) any())).thenReturn(new ExternalStorageDto());
				return new ExternalStorageCacheGetter(cacheStore, config, null, null);
			}
		}

		@Test
		@DisplayName("TAP-13150: concurrent cache misses create a single data source connector")
		void concurrentMissesCreateSingleConnector() throws Exception {
			// PdkDataSourceRowsGetter 构造即初始化连接器（MongoDB 连接器新建 MongoClient），
			// 并发未命中重复创建时只有最后一个被保留，其余永远不会关闭
			ExternalStorageCacheGetter getter = newExternalStorageGetter(
					cacheConfig(new HashSet<>(), java.util.Collections.singletonList("POLICY_ID")));

			AtomicInteger constructed = new AtomicInteger();
			CountDownLatch firstConstructing = new CountDownLatch(1);
			CountDownLatch secondConstructing = new CountDownLatch(1);
			// 构造 mock 只对当前线程生效，每个工作线程各自开启拦截
			Callable<IDataSourceRowsGetter> lookup = () -> {
				try (MockedConstruction<PdkDataSourceRowsGetter> ignored = mockConstruction(PdkDataSourceRowsGetter.class, (mock, context) -> {
					if (constructed.incrementAndGet() == 1) {
						firstConstructing.countDown();
						// 拉长第一次构造，给第二个线程进入的机会
						secondConstructing.await(1, TimeUnit.SECONDS);
					} else {
						secondConstructing.countDown();
					}
				})) {
					return getter.getDataSourceRowsGetter();
				}
			};

			ExecutorService workers = Executors.newFixedThreadPool(2);
			try {
				Future<IDataSourceRowsGetter> first = workers.submit(lookup);
				assertTrue(firstConstructing.await(2, TimeUnit.SECONDS));
				Future<IDataSourceRowsGetter> second = workers.submit(lookup);

				assertSame(first.get(5, TimeUnit.SECONDS), second.get(5, TimeUnit.SECONDS));
				assertEquals(1, constructed.get(), "并发未命中只能创建一个回源连接器");
			} finally {
				workers.shutdownNow();
			}
		}
	}
}
