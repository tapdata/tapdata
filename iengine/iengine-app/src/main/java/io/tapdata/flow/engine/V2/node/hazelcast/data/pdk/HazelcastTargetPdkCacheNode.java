package io.tapdata.flow.engine.V2.node.hazelcast.data.pdk;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.persistence.ConstructType;
import com.hazelcast.persistence.PersistenceStorage;
import com.tapdata.cache.CacheInvalidationService;
import com.tapdata.cache.CacheUtil;
import com.tapdata.cache.ICacheService;
import com.tapdata.constant.HazelcastUtil;
import com.tapdata.entity.dataflow.DataFlowCacheConfig;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.commons.externalStorage.ExternalStorageType;
import io.tapdata.construct.constructImpl.ConstructIMap;
import io.tapdata.construct.constructImpl.DocumentIMap;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.error.ShareCacheExCode_20;
import io.tapdata.error.TapEventException;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.util.ExternalStorageUtil;
import io.tapdata.flow.engine.V2.util.TapEventUtil;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.bson.Document;
import org.jetbrains.annotations.NotNull;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

public class HazelcastTargetPdkCacheNode extends HazelcastTargetPdkBaseNode {

	private final Logger logger = LogManager.getLogger(HazelcastTargetPdkCacheNode.class);

	private final String cacheName;
	private final String referenceId;
	private final String cacheKeyRevision;
	private final boolean rawStorageKeys;
	private final boolean mongoBackedCache;

	private DataFlowCacheConfig dataFlowCacheConfig;

	private final ConstructIMap<Map<String, Map<String, Object>>> dataMap;

	public HazelcastTargetPdkCacheNode(DataProcessorContext dataProcessorContext) {
		super(dataProcessorContext);
		Node<?> node = dataProcessorContext.getNode();
		if (node instanceof CacheNode) {
			this.cacheName = ((CacheNode) node).getCacheName();
		} else {
			throw new IllegalArgumentException("node must be CacheNode");
		}
		this.referenceId = referenceId(node);
		ExternalStorageDto externalStorage = ExternalStorageUtil.getExternalStorage(node);
		this.rawStorageKeys = CacheUtil.usesRawKeys(node, externalStorage);
		this.cacheKeyRevision = CacheUtil.mongoCacheKeyRevision(node, externalStorage);
		this.mongoBackedCache = externalStorage != null && ExternalStorageType.mongodb.name().equals(externalStorage.getType());
		this.dataMap = new DocumentIMap<>(HazelcastUtil.getInstance(), referenceId, CacheUtil.CACHE_NAME_PREFIX + this.cacheName, externalStorage);
	}

	@Override
	protected void doInit(@NotNull Context context) throws TapCodeException {
		super.doInit(context);
		ICacheService cacheService = this.dataProcessorContext.getCacheService();
		if (cacheKeyRevision != null) {
			awaitCacheInvalidationService().publishCacheKeyRevision(cacheName, cacheKeyRevision);
		}
		this.dataFlowCacheConfig = cacheService.getConfig(cacheName);
		validateCacheKeyRevision(dataFlowCacheConfig);
	}

	void validateCacheKeyRevision(DataFlowCacheConfig config) {
		if (config == null || !(config.getCacheNode() instanceof CacheNode node)
				|| !Objects.equals(cacheKeyRevision,
				CacheUtil.mongoCacheKeyRevision(node, ExternalStorageUtil.getExternalStorage(node)))) {
			throw new IllegalStateException("Current cache configuration is unavailable: " + cacheName);
		}
	}

	CacheInvalidationService awaitCacheInvalidationService() {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
		CacheInvalidationService service;
		while ((service = HazelcastUtil.getCacheInvalidationService()) == null) {
			long remaining = deadline - System.nanoTime();
			if (remaining <= 0) {
				throw new IllegalStateException("Cache revision notification service is unavailable: " + cacheName);
			}
			try {
				TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(100)));
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new IllegalStateException("Interrupted waiting for cache revision notification service: " + cacheName, e);
			}
		}
		return service;
	}

	private static boolean isSnapshotInsert(TapEvent event) {
		return event instanceof TapInsertRecordEvent insert
				&& "INITIAL_SYNC".equals(insert.getInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE));
	}

	void processEvents(List<TapEvent> tapEvents) {
		CacheInvalidationService service = null;
		if (tapEvents.stream().anyMatch(HazelcastTargetPdkCacheNode::isSnapshotInsert)) {
			service = mongoBackedCache ? awaitCacheInvalidationService() : HazelcastUtil.getCacheInvalidationService();
		}
		Set<String> snapshotKeys = new LinkedHashSet<>();
		Throwable writeFailure = null;
		try {
			processEvents(tapEvents, snapshotKeys);
		} catch (RuntimeException | Error failure) {
			writeFailure = failure;
			throw failure;
		} finally {
			if (service != null && !snapshotKeys.isEmpty()) {
				try {
					service.publishSnapshotInvalidations(dataMap.getName(), snapshotKeys, mongoBackedCache);
				} catch (RuntimeException notificationFailure) {
					if (writeFailure == null) throw notificationFailure;
					writeFailure.addSuppressed(notificationFailure);
				}
			}
		}
	}

	private void processEvents(List<TapEvent> tapEvents, Set<String> snapshotKeys) {
		for (TapEvent tapEvent : tapEvents) {
			try {
				Map<String, Object> before = TapEventUtil.getBefore(tapEvent);
				Map<String, Object> after = TapEventUtil.getAfter(tapEvent);
				if (MapUtils.isEmpty(before)) {
					before = after;
				}

				String beforeCacheKey = getCacheKey(before);
				String beforePk = CacheUtil.getPk(dataFlowCacheConfig.getPrimaryKeys(), before);
				String afterCacheKey = getCacheKey(after);
				String afterPk = CacheUtil.getPk(dataFlowCacheConfig.getPrimaryKeys(), after);
				Map<String, Object> cacheFieldRow = CacheUtil.cacheFieldRow(after, dataFlowCacheConfig.getFields());
				if (tapEvent instanceof TapUpdateRecordEvent || tapEvent instanceof TapInsertRecordEvent) {
					boolean snapshotInsert = isSnapshotInsert(tapEvent);
					if (!snapshotInsert) {
						CacheUtil.removeRecord(dataMap, beforeCacheKey, beforePk);
					}
					Map<String, Map<String, Object>> recordMap;
					if (dataMap.exists(afterCacheKey)) {
						recordMap = dataMap.find(afterCacheKey);
					} else {
						recordMap = new HashMap<>();
					}
					recordMap.put(afterPk, cacheFieldRow);
					dataMap.insert(afterCacheKey, recordMap);

					if (snapshotInsert) {
						snapshotKeys.add(afterCacheKey);
					} else {
						publishCacheInvalidation(beforeCacheKey);
						if (!beforeCacheKey.equals(afterCacheKey)) {
							publishCacheInvalidation(afterCacheKey);
						}
					}
				} else if (tapEvent instanceof TapDeleteRecordEvent) {
					CacheUtil.removeRecord(dataMap, beforeCacheKey, beforePk);
					publishCacheInvalidation(beforeCacheKey);
				} else {
					if (logger.isDebugEnabled()) {
						logger.debug("Cache row is not update or delete, will abort it, msg {}", tapEvent);
					}
				}
			} catch (Throwable e) {
				throw new TapEventException(ShareCacheExCode_20.PDK_WRITE_SHARE_CACHE_FAILED, e).addEvent(tapEvent);
			}
		}
	}

	/**
	 * 发布缓存失效事件到 MongoDB
	 * 每次发布现取 service 引用, 避免 doInit 与 HazelcastUtil.init 顺序竞争造成静默丢事件
	 */
	private void publishCacheInvalidation(String cacheKey) {
		if (StringUtils.isBlank(cacheKey)) {
			return;
		}
		CacheInvalidationService service = HazelcastUtil.getCacheInvalidationService();
		if (service == null) {
			return;
		}
		try {
			service.publishInvalidation(dataMap.getName(), cacheKey);
		} catch (Exception e) {
			logger.warn("Failed to publish cache invalidation for key: {}", cacheKey, e);
		}
	}

	@NotNull
	private String getCacheKey(Map<String, Object> row) {
		final String cacheKeys = dataFlowCacheConfig.getCacheKeys();
		final Object[] cacheKeyValues = CacheUtil.getKeyValues(Arrays.asList(cacheKeys.split(",")), row);
		if (null == cacheKeyValues) {
			throw new RuntimeException("Cache key not in row data: " + cacheKeys);
		}
		return CacheUtil.externalStorageKey(rawStorageKeys ? null : cacheKeyRevision, CacheUtil.cacheKey(cacheKeyValues));
	}

	@Override
	public void doClose() throws TapCodeException {
		if (dataMap != null) {
			PersistenceStorage.getInstance().destroy(this.referenceId, ConstructType.IMAP, dataMap.getName());
		}
		super.doClose();
	}

	public static void clearCache(Node<?> node) {
		if (!(node instanceof CacheNode)) return;
		ExternalStorageDto externalStorage = ExternalStorageUtil.getExternalStorage(node);
		String referenceId = referenceId(node);
		recursiveClearCache(externalStorage, referenceId, ((CacheNode) node).getCacheName(), HazelcastUtil.getInstance());
	}

	private static String referenceId(Node<?> node) {
		return String.format("%s-%s-%S", HazelcastTargetPdkCacheNode.class.getSimpleName(), node.getTaskId(), node.getId());
	}

	private static void recursiveClearCache(ExternalStorageDto externalStorageDto, String referenceId, String cacheName, HazelcastInstance hazelcastInstance) {
		if (StringUtils.isEmpty(cacheName)) return;
		cacheName = CacheUtil.CACHE_NAME_PREFIX + cacheName;
		ConstructIMap<Document> imap = new ConstructIMap<>(hazelcastInstance, referenceId, cacheName, externalStorageDto);
		try {
			imap.clear();
			imap.destroy();
		} catch (Exception e) {
			throw new RuntimeException("Clear imap failed, name: " + cacheName + ", error message: " + e.getMessage(), e);
		}
	}

	@Override
	protected void fromTapValue(Map<String, Object> data, TapCodecsFilterManager tapCodecsFilterManager, String targetTableName) {
		codecsFilterManager.transformFromTapValueMap(data);
	}
}
