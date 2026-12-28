package com.tapdata.cache.external;

import com.hazelcast.core.HazelcastInstance;
import com.tapdata.cache.CacheUtil;
import com.tapdata.cache.ICacheStore;
import com.tapdata.entity.dataflow.DataFlowCacheConfig;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import io.tapdata.construct.constructImpl.ConstructIMap;
import io.tapdata.construct.constructImpl.DocumentIMap;
import io.tapdata.flow.engine.V2.util.ExternalStorageUtil;
import org.apache.commons.collections4.MapUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class ExternalStorageCacheStore implements ICacheStore {
	protected final Logger logger = LogManager.getLogger(ExternalStorageCacheStore.class);

	private final ConstructIMap<Map<String, Map<String, Object>>> dataMap;
	private final DataFlowCacheConfig cacheConfig;
	private final String cacheKeyRevision;


	public ExternalStorageCacheStore(DataFlowCacheConfig config, HazelcastInstance hazelcastInstance) {
		this(config, hazelcastInstance, ExternalStorageUtil.getExternalStorage(config.getCacheNode()));
	}

	private ExternalStorageCacheStore(DataFlowCacheConfig config, HazelcastInstance hazelcastInstance,
									  ExternalStorageDto storage) {
		this(config, new DocumentIMap<>(hazelcastInstance, ExternalStorageCacheStore.class.getSimpleName(),
				CacheUtil.CACHE_NAME_PREFIX + config.getCacheName(), storage), storage);
	}

	ExternalStorageCacheStore(DataFlowCacheConfig config, ConstructIMap<Map<String, Map<String, Object>>> dataMap,
							  ExternalStorageDto storage) {
		this.cacheConfig = config;
		this.dataMap = dataMap;
		this.cacheKeyRevision = CacheUtil.mongoCacheKeyRevision(config.getCacheNode(), storage);
	}

	@Override
	public void cacheRow(String cacheName, String key, List<Map<String, Object>> rows) throws Throwable {
		cacheRow(cacheName, key, rows, null);
	}

	@Override
	public void cacheRow(String cacheName, String key, List<Map<String, Object>> rows, List<String> pkKeys) throws Throwable {
		String storageKey = CacheUtil.externalStorageKey(cacheKeyRevision, key);
		Map<String, Map<String, Object>> recordMap;
		if (dataMap.exists(storageKey)) {
			recordMap = dataMap.find(storageKey);
		} else {
			recordMap = new LinkedHashMap<>(rows.size());
		}
		boolean hasPrecomputedPks = pkKeys != null && pkKeys.size() == rows.size();
		for (int i = 0; i < rows.size(); i++) {
			Map<String, Object> row = rows.get(i);
			String pk = hasPrecomputedPks && pkKeys.get(i) != null
					? pkKeys.get(i)
					: CacheUtil.getPk(cacheConfig.getPrimaryKeys(), row);
			recordMap.put(pk, row);
		}
		if (MapUtils.isNotEmpty(recordMap)) {
			dataMap.insert(storageKey, recordMap);
		}
	}

	@Override
	public void removeByKey(String cacheName, String cacheKey, String pkKey) throws Throwable {
		CacheUtil.removeRecord(dataMap, CacheUtil.externalStorageKey(cacheKeyRevision, cacheKey), pkKey);
	}

	@Override
	public void destroy() {
		try {
			dataMap.destroy();
		} catch (Exception e) {
			logger.warn("Destroy cache failed: {}", e.getMessage());
		}
		ICacheStore.super.destroy();
	}
}
