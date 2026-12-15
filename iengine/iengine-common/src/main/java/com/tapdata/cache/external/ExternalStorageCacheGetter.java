package com.tapdata.cache.external;

import com.hazelcast.core.HazelcastInstance;
import com.tapdata.cache.AbstractCacheGetter;
import com.tapdata.cache.CacheUtil;
import com.tapdata.cache.ICacheStore;
import com.tapdata.cache.IDataSourceRowsGetter;
import com.tapdata.cache.PdkDataSourceRowsGetter;
import com.tapdata.entity.dataflow.DataFlowCacheConfig;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import io.tapdata.construct.constructImpl.ConstructIMap;
import io.tapdata.construct.constructImpl.DocumentIMap;
import io.tapdata.flow.engine.V2.util.ExternalStorageUtil;
import org.apache.commons.collections4.CollectionUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class ExternalStorageCacheGetter extends AbstractCacheGetter {


	private final DataFlowCacheConfig cacheConfig;
	private final ClientMongoOperator clientMongoOperator;
	private final HazelcastInstance hazelcastInstance;

	private final ExternalStorageDto externalStorageDto;

	private final String referenceId;
	private final String cacheKeyRevision;
	private final ConstructIMap<Map<String, Map<String, Object>>> dataMap;


	public ExternalStorageCacheGetter(ICacheStore cacheStore, DataFlowCacheConfig config, ClientMongoOperator clientMongoOperator, HazelcastInstance hazelcastInstance) {

		super(config, cacheStore, new ExternalStorageCacheStats(), clientMongoOperator);

		this.cacheConfig = config;
		this.clientMongoOperator = clientMongoOperator;
		this.hazelcastInstance = hazelcastInstance;
		String cacheName = this.cacheConfig.getCacheName();
		this.externalStorageDto = ExternalStorageUtil.getExternalStorage(cacheConfig.getCacheNode());
		this.cacheKeyRevision = CacheUtil.mongoCacheKeyRevision(cacheConfig.getCacheNode(), externalStorageDto);
		this.referenceId = String.format("%s", getClass().getSimpleName());
		this.dataMap = new DocumentIMap<>(hazelcastInstance, referenceId, CacheUtil.CACHE_NAME_PREFIX + cacheName, externalStorageDto);
	}


	@Override
	protected List<Map<String, Object>> getRecordList(String cacheName, Object... cacheKeys) throws Throwable {
		Map<String, Map<String, Object>> recordMap = this.dataMap.find(storageKey(cacheKeys));
		List<Map<String, Object>> resultList = new ArrayList<>();
		if (recordMap != null && CollectionUtils.isNotEmpty(recordMap.values())) {
			for (Map.Entry<String, Map<String, Object>> entry : usableRecords(recordMap).entrySet()) {
				resultList.add(CacheUtil.returnCacheRow(entry.getValue()));
			}
		}
		return resultList;
	}

	@Override
	protected Map<String, Object> getRecord(String cacheName, Object... cacheKeys) throws Throwable {
		Map<String, Map<String, Object>> recordMap = this.dataMap.find(storageKey(cacheKeys));
		Map<String, Object> result = null;
		if (recordMap != null && CollectionUtils.isNotEmpty(recordMap.values())) {
			Optional<Map<String, Object>> optional = usableRecords(recordMap).values().stream().findFirst();
			if (optional.isPresent()) {
				result = CacheUtil.returnCacheRow(optional.get());
			}
		}
		return result;
	}

	private String storageKey(Object[] cacheKeys) {
		return CacheUtil.externalStorageKey(cacheKeyRevision, CacheUtil.cacheKey(cacheKeys));
	}

	/**
	 * A snapshot that did not carry its primary key used to be stored under
	 * {@code null-}.  Prefer real primary-key entries when both forms exist so
	 * old polluted cache records cannot make reads depend on Mongo iteration
	 * order.  Once all real entries are absent, retain the old entry for
	 * backwards compatibility.
	 */
	static Map<String, Map<String, Object>> usableRecords(Map<String, Map<String, Object>> recordMap) {
		if (recordMap.containsKey("null-") && recordMap.size() > 1) {
			Map<String, Map<String, Object>> filtered = new java.util.LinkedHashMap<>(recordMap);
			filtered.remove("null-");
			return filtered;
		}
		return recordMap;
	}

	@Override
	public synchronized IDataSourceRowsGetter getDataSourceRowsGetter() {
		if (dataSourceRowsGetter == null) {
			logger.info("construct a data source rows getter for cache [{}]", cacheConfig.getCacheName());
			this.dataSourceRowsGetter = new PdkDataSourceRowsGetter(cacheConfig, clientMongoOperator, hazelcastInstance);
		}
		return dataSourceRowsGetter;
	}

	@Override
	public void close() {
		try {
			dataMap.destroy();
		} catch (Exception e) {
			logger.warn("Destroy cache failed: {}", e.getMessage());
		}
		super.close();
	}
}
