package com.tapdata.cache;

import java.util.List;
import java.util.Map;

/**
 * cache store
 */
public interface ICacheStore {

	void cacheRow(String cacheName, String key, List<Map<String, Object>> rows) throws Throwable;

	default void cacheRow(String cacheName, String key, List<Map<String, Object>> rows, List<String> pkKeys) throws Throwable {
		cacheRow(cacheName, key, rows);
	}

	void removeByKey(String cacheName, String cacheKey, String pkKey) throws Throwable;

	default void destroy() {

	}


}
