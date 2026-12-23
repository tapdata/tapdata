package io.tapdata.flow.engine.V2.policy;

import com.tapdata.tm.commons.dag.DmlPolicy;
import com.tapdata.tm.commons.dag.DmlPolicyEnum;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.function.ThrowableFunction;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.pdk.apis.entity.merge.MergeInfo;
import io.tapdata.pdk.apis.entity.merge.MergeTableProperties;
import io.tapdata.exception.NodeException;
import io.tapdata.exception.TapPdkViolateUniqueEx;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.observable.logging.ObsLoggerFactory;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.utils.CommonUtils;
import org.apache.commons.collections4.CollectionUtils;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * @author samuel
 * @Description
 * @create 2024-07-09 10:52
 **/
public class PDkNodeInsertRecordPolicyService extends NodeWritePolicyService {
	public static final int DEFAULT_DUPLICATE_KEY_ERROR_THRESHOLD = 10;
	public static final String WRITE_DUPLICATE_KEY_ERROR_THRESHOLD_PROP_KEY = "WRITE_DUPLICATE_KEY_ERROR_THRESHOLD";
	private final ObsLogger obsLogger;
	private final int writeDuplicateKeyErrorThreshold;
	private DmlPolicyEnum settingInsertPolicy;
	private final String associateId;
	private final Map<String, WriteRecordTableResult> writeRecordTableResultMap = new ConcurrentHashMap<>();

	public PDkNodeInsertRecordPolicyService(TaskDto taskDto, Node<?> node, String associateId) {
		super(taskDto, node);
		this.associateId = associateId;
		if (node instanceof DataParentNode) {
			DmlPolicy dmlPolicy = ((DataParentNode<?>) node).getDmlPolicy();
			settingInsertPolicy = Optional.ofNullable(dmlPolicy).orElse(new DmlPolicy()).getInsertPolicy();
		}
		obsLogger = ObsLoggerFactory.getInstance().getObsLogger(taskDto.getId().toString(), node.getId());
		writeDuplicateKeyErrorThreshold = CommonUtils.getPropertyInt(WRITE_DUPLICATE_KEY_ERROR_THRESHOLD_PROP_KEY, DEFAULT_DUPLICATE_KEY_ERROR_THRESHOLD);
	}

	@Override
	public void writeRecordWithPolicyControl(String tableId, List<TapRecordEvent> tapRecordEvents, ThrowableFunction<Void, List<TapRecordEvent>, Throwable> writePolicyRunner) throws Throwable {
		writeRecordWithPolicyControl(ConnectorNodeService.getInstance().getConnectorNode(associateId), tableId, tapRecordEvents, writePolicyRunner);
	}

	public void writeRecordWithPolicyControl(ConnectorNode connectorNode, String tableId, List<TapRecordEvent> tapRecordEvents, ThrowableFunction<Void, List<TapRecordEvent>, Throwable> writePolicyRunner) throws Throwable {
		if (CollectionUtils.isEmpty(tapRecordEvents)
				|| null == settingInsertPolicy
				|| !settingInsertPolicy.equals(DmlPolicyEnum.update_on_exists)
				|| Boolean.FALSE.equals(((DataParentNode<?>) node).getUniqueIndexEnable())) {
			writePolicyRunner.apply(tapRecordEvents);
			return;
		}
		WriteRecordTableResult writeRecordTableResult = writeRecordTableResultMap.computeIfAbsent(tableId, k -> new WriteRecordTableResult());
		if (null == connectorNode) {
			throw new NodeException("PDK connector node is stopped, associateId: " + associateId);
		}
		// A guarded array append skips existing keys without raising a duplicate-key error.
		// Preserve the requested policy for the whole batch so the connector can update them.
		DmlPolicyEnum currentInsertPolicy = tapRecordEvents.stream().anyMatch(PDkNodeInsertRecordPolicyService::isArrayMergeInsert)
				? settingInsertPolicy : DmlPolicyEnum.just_insert;
		if (writeRecordTableResult.getContinuousDuplicateKeyErrorOverLimit().get() ||
				writeRecordTableResult.getDuplicateKeyErrorCounter() > writeDuplicateKeyErrorThreshold) {
			if (writeRecordTableResult.getContinuousDuplicateKeyErrorOverLimit().compareAndSet(false, true)) {
				Optional.ofNullable(obsLogger).ifPresent(log -> log.trace("Table '{}' has more than {} continuous duplicate key errors, all subsequent data insert policy are switched to {}",
						tableId, writeDuplicateKeyErrorThreshold, settingInsertPolicy.name()));
			}
			currentInsertPolicy = settingInsertPolicy;
		}
		connectorNode.getConnectorContext().getConnectorCapabilities().alternative(ConnectionOptions.DML_INSERT_POLICY, currentInsertPolicy.name());

		try {
			writePolicyRunner.apply(tapRecordEvents);
			if (DmlPolicyEnum.just_insert.equals(currentInsertPolicy)) {
				writeRecordTableResult.resetDuplicateKeyErrorCounter();
			}
		} catch (Throwable e) {
			Throwable matchThrowable = CommonUtils.matchThrowable(e, TapPdkViolateUniqueEx.class);
			if (null != matchThrowable) {
				if (null != startTransactionMap && Boolean.TRUE.equals(startTransactionMap.get(Thread.currentThread().getName()))) {
					if (null == transactionOperator) {
						throw new RuntimeException("Transaction operator is null, cannot rollback transaction, original error: " + e.getMessage(), e);
					}
					transactionOperator.transactionRollback();
					transactionOperator.transactionBegin();
				}
				connectorNode.getConnectorContext().getConnectorCapabilities().alternative(ConnectionOptions.DML_INSERT_POLICY, settingInsertPolicy.name());
				writePolicyRunner.apply(tapRecordEvents);
				Optional.ofNullable(obsLogger).ifPresent(log -> log.trace("Table '{}' has duplicate key error, switch the insert policy to {} and retry writing, continuous error time: {}",
						tableId, settingInsertPolicy.name(), writeRecordTableResult.getDuplicateKeyErrorCounter()));
				writeRecordTableResult.incrementDuplicateKeyErrorCounter();
			} else {
				throw e;
			}
		}
	}

	private static boolean isArrayMergeInsert(TapRecordEvent event) {
		if (!(event instanceof TapInsertRecordEvent) || event.getInfo() == null) {
			return false;
		}
		Object info = event.getInfo().get(MergeInfo.EVENT_INFO_KEY);
		if (!(info instanceof MergeInfo)) {
			return false;
		}
		MergeTableProperties property = ((MergeInfo) info).getCurrentProperty();
		return property != null && property.getMergeType() == MergeTableProperties.MergeType.updateIntoArray
				&& Boolean.FALSE.equals(property.getIsArray());
	}
}
