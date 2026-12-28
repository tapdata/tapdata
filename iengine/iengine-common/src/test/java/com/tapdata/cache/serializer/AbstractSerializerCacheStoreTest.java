package com.tapdata.cache.serializer;

import com.tapdata.cache.CacheUtil;
import com.tapdata.cache.ICacheStats;
import com.tapdata.cache.IDataSourceRowsGetter;
import com.tapdata.entity.dataflow.DataFlowCacheConfig;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.mock;

class AbstractSerializerCacheStoreTest {

	@Test
	void preservesInsertionOrderBetweenColdLookupAndSubsequentCacheReads() throws Throwable {
		DataFlowCacheConfig config = new DataFlowCacheConfig();
		config.setCacheName("serializer-order-cache");
		config.setPrimaryKeys(Collections.singletonList("id"));
		config.setFields(new HashSet<>(Arrays.asList("id", "k", "val")));

		Map<String, Map<String, Object>> dataMap = new HashMap<>();
		Map<String, Set<String>> indexMap = new HashMap<>();

		AbstractSerializerCacheStore store = new AbstractSerializerCacheStore(config, dataMap, indexMap) {
		};

		Map<String, Object> rowA = new LinkedHashMap<>();
		rowA.put("id", "A");
		rowA.put("k", "g");
		rowA.put("val", "first_A");

		Map<String, Object> rowB = new LinkedHashMap<>();
		rowB.put("id", "B");
		rowB.put("k", "g");
		rowB.put("val", "second_B");

		IDataSourceRowsGetter rowsGetter = keys -> Arrays.asList(rowA, rowB);
		ICacheStats stats = mock(ICacheStats.class);

		AbstractSerializerCacheGetter getter = new AbstractSerializerCacheGetter(
				config, store, stats, indexMap, dataMap, null) {
			@Override
			public IDataSourceRowsGetter getDataSourceRowsGetter() {
				return rowsGetter;
			}
		};

		Map<String, Object> firstRead = getter.getAndSetCache("serializer-order-cache", true, "g");
		Map<String, Object> secondRead = getter.getAndSetCache("serializer-order-cache", false, "g");
		Map<String, Object> thirdRead = getter.getCache("serializer-order-cache", false, "g");
		List<Map<String, Object>> allRows = getter.getAndSetCacheArray("serializer-order-cache", false, "g");

		assertNotNull(firstRead);
		assertNotNull(secondRead);
		assertNotNull(thirdRead);
		assertEquals("A", firstRead.get("id"));
		assertEquals("A", secondRead.get("id"));
		assertEquals("A", thirdRead.get("id"));
		assertEquals(Arrays.asList("A", "B"), Arrays.asList(allRows.get(0).get("id"), allRows.get(1).get("id")));

		Set<String> pkSet = indexMap.get(CacheUtil.cacheKey("g"));
		assertInstanceOf(LinkedHashSet.class, pkSet);
		assertEquals(Arrays.asList("g--A-", "g--B-"), Arrays.asList(pkSet.toArray(new String[0])));
	}
}
