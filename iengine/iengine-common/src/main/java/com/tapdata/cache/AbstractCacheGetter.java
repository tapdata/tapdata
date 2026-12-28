package com.tapdata.cache;

import com.tapdata.entity.Connections;
import com.tapdata.entity.DatabaseTypeEnum;
import com.tapdata.entity.dataflow.DataFlowCacheConfig;
import com.tapdata.mongo.ClientMongoOperator;
import io.tapdata.exception.DataFlowException;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public abstract class AbstractCacheGetter implements ICacheGetter {

	protected final Logger logger = LogManager.getLogger(AbstractCacheGetter.class);

	protected final DataFlowCacheConfig cacheConfig;

	protected final ICacheStats cacheStats;

	protected final ClientMongoOperator clientMongoOperator;

	protected IDataSourceRowsGetter dataSourceRowsGetter;

	private final ICacheStore cacheStore;

	/**
	 * 正在进行的回源查询数，getter 被淘汰后用于判断何时可以关闭回源连接器；与 dataSourceReleased 均由 this 监视器保护
	 */
	private int dataSourceLookups;

	private boolean dataSourceReleased;

	public AbstractCacheGetter(DataFlowCacheConfig cacheConfig, ICacheStore cacheStore, ICacheStats cacheStats, ClientMongoOperator clientMongoOperator) {
		this.cacheConfig = cacheConfig;
		this.cacheStats = cacheStats;
		this.cacheStore = cacheStore;
		this.clientMongoOperator = clientMongoOperator;
	}

	abstract protected List<Map<String, Object>> getRecordList(String cacheName, Object... cacheKeys) throws Throwable;

	abstract protected Map<String, Object> getRecord(String cacheName, Object... cacheKeys) throws Throwable;

	@Override
	public Map<String, Object> getCache(String cacheName, Boolean lookup, Object... cacheKeys) throws Throwable {
		Map<String, Object> result = getRecord(cacheName, cacheKeys);
		if (result == null && Boolean.TRUE.equals(lookup)) {
			return getAndSetCache(cacheName, true, cacheKeys);
		}
		cacheStats.hitRateStats(cacheName, result != null);
		return result;
	}

	@Override
	public Object getCacheItem(String cacheName, String field, Object defaultValue, Object... cacheKeys) throws Throwable {
		Map<String, Object> row = getAndSetCache(cacheName, true, cacheKeys);

		return row == null ? defaultValue : row.getOrDefault(field, defaultValue);
	}

	@Override
	public Map<String, Object> getAndSetCache(String cacheName, Boolean lookup, Object... cacheKeys) throws Throwable {
		Map<String, Object> record = getRecord(cacheName, cacheKeys);
		if (record == null && Boolean.TRUE.equals(lookup)) {
			List<Map<String, Object>> rawRows = getSourceRows(cacheKeys);
			List<String> pkKeys = extractPkKeys(rawRows);
			List<Map<String, Object>> rows = projectFields(rawRows);
			if (CollectionUtils.isNotEmpty(rows)) {
				String key = CacheUtil.cacheKey(cacheKeys);
				cacheStore.cacheRow(cacheName, key, rows, pkKeys);
				record = CacheUtil.returnCacheRow(rows.get(0));
			}
			cacheStats.hitRateStats(cacheName, false);
		} else {
			cacheStats.hitRateStats(cacheName, record != null);
		}
		return record;
	}

	@Override
	public List<Map<String, Object>> getAndSetCacheArray(String cacheName, Boolean lookup, Object... cacheKeys) throws Throwable {
		List<Map<String, Object>> recordList = getRecordList(cacheName, cacheKeys);
		if (CollectionUtils.isEmpty(recordList) && Boolean.TRUE.equals(lookup)) {
			List<Map<String, Object>> rawRows = getSourceRows(cacheKeys);
			List<String> pkKeys = extractPkKeys(rawRows);
			List<Map<String, Object>> rows = projectFields(rawRows);
			if (CollectionUtils.isNotEmpty(rows)) {
				recordList = new ArrayList<>(rows.size());
				for (Map<String, Object> row : rows) {
					recordList.add(CacheUtil.returnCacheRow(row));
				}
				String key = CacheUtil.cacheKey(cacheKeys);
				cacheStore.cacheRow(cacheName, key, rows, pkKeys);
			}
			cacheStats.hitRateStats(cacheName, false);
		} else {
			cacheStats.hitRateStats(cacheName, CollectionUtils.isNotEmpty(recordList));
		}
		return recordList;
	}

	private List<String> extractPkKeys(List<Map<String, Object>> rawRows) {
		List<String> primaryKeys = cacheConfig == null ? null : cacheConfig.getPrimaryKeys();
		if (CollectionUtils.isEmpty(rawRows) || CollectionUtils.isEmpty(primaryKeys)) {
			return null;
		}
		List<String> pkKeys = new ArrayList<>(rawRows.size());
		for (Map<String, Object> rawRow : rawRows) {
			pkKeys.add(CacheUtil.getPk(primaryKeys, rawRow));
		}
		return pkKeys;
	}

	protected Map<String, Object> projectCachedRow(Map<String, Object> row) {
		if (row == null) {
			return null;
		}
		Set<String> fields = cacheConfig == null ? null : cacheConfig.getFields();
		if (fields != null) {
			return CacheUtil.returnCacheRow(CacheUtil.cacheFieldRow(row, fields));
		}
		return CacheUtil.returnCacheRow(row);
	}

	protected List<Map<String, Object>> projectFields(List<Map<String, Object>> rows) {
		Set<String> fields = cacheConfig == null ? null : cacheConfig.getFields();
		if (CollectionUtils.isEmpty(rows) || fields == null) {
			return rows;
		}
		Set<String> projectFields = new HashSet<>(fields);
		List<Map<String, Object>> projected = new ArrayList<>(rows.size());
		for (Map<String, Object> row : rows) {
			projected.add(CacheUtil.cacheFieldRow(row, projectFields));
		}
		return projected;
	}


	/**
	 * 回源查询；getter 被淘汰后由最后一个结束的在途查询关闭回源连接器。
	 * 取连接器与计数在同一监视器内完成，释放判断也在该监视器内，不会关闭一个已被取走、正在使用的连接器
	 */
	protected List<Map<String, Object>> getSourceRows(Object[] cacheKeys) {
		IDataSourceRowsGetter rowsGetter;
		synchronized (this) {
			rowsGetter = getDataSourceRowsGetter();
			if (rowsGetter == null) {
				return Collections.emptyList();
			}
			dataSourceLookups++;
		}
		try {
			return rowsGetter.getRows(cacheKeys);
		} finally {
			synchronized (this) {
				if (--dataSourceLookups == 0 && dataSourceReleased) {
					closeDataSourceRowsGetter();
				}
			}
		}
	}

	@Override
	public synchronized IDataSourceRowsGetter getDataSourceRowsGetter() {
		if (dataSourceRowsGetter == null) {
			Connections sourceConnection = getSourceConnection(cacheConfig);
			try {
				DatabaseTypeEnum databaseTypeEnum = DatabaseTypeEnum.fromString(sourceConnection.getDatabase_type());
				if (databaseTypeEnum == DatabaseTypeEnum.MONGODB || databaseTypeEnum == DatabaseTypeEnum.ALIYUN_MONGODB) {
					this.dataSourceRowsGetter = new MongoRowsGetter(cacheConfig);
				} else {
					String dbTypeName = databaseTypeEnum != null ? databaseTypeEnum.getName() : String.valueOf(sourceConnection.getDatabase_type());
					throw new DataFlowException("Cache with database type " + dbTypeName + " is not supported ");
				}
			} catch (Exception e) {
				logger.error(
						"Get datasource rows getter failed,  connection {} database type {} reason {}, will turn off lookup mode.",
						sourceConnection.getName(),
						sourceConnection.getDatabase_type(),
						e.getMessage(),
						e
				);
			}
		}
		return dataSourceRowsGetter;
	}

	/**
	 * 获取源
	 *
	 * @return
	 */
	protected Connections getSourceConnection(DataFlowCacheConfig cacheConfig) {
		return cacheConfig.getSourceConnection();
	}

	@Override
	public synchronized void releaseDataSource() {
		dataSourceReleased = true;
		if (dataSourceLookups == 0) {
			closeDataSourceRowsGetter();
		}
	}

	protected synchronized void closeDataSourceRowsGetter() {
		if (dataSourceRowsGetter != null) {
			IDataSourceRowsGetter rowsGetter = dataSourceRowsGetter;
			dataSourceRowsGetter = null;
			rowsGetter.close();
		}
	}

	/**
	 * 标记为已释放：close 之后仍拿着本 getter 的线程回源时，新建的连接器在用完后关闭
	 */
	@Override
	public void close() {
		releaseDataSource();
	}
}
