package io.tapdata.flow.engine.V2.node.hazelcast.data.pdk;

import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.TapdataShareLogEvent;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import io.tapdata.entity.TapProcessorNodeContext;
import io.tapdata.entity.event.TapBaseEvent;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntime;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry;
import io.tapdata.node.pdk.processor.TapProcessorNode;
import io.tapdata.node.pdk.processor.TapTargetShareCDCNode;
import io.tapdata.pdk.core.utils.CommonUtils;
import org.jetbrains.annotations.NotNull;
import java.util.*;
import java.util.function.Function;

/**
 * @author samuel
 * @Description
 * @create 2022-06-14 17:23
 **/
public class HazelcastTargetPdkShareCDCNode extends HazelcastTargetPdkBaseNode {

	public static final String TAG = HazelcastTargetPdkShareCDCNode.class.getSimpleName();
	private TapProcessorNode processorNode;
	public HazelcastTargetPdkShareCDCNode(DataProcessorContext dataProcessorContext) {
		super(dataProcessorContext);
		this.processorNode=new TapTargetShareCDCNode(dataProcessorContext);
	}

	/**
	 * Allows subclasses and unit tests on OSS classpath to supply a delegate {@link TapProcessorNode}
	 * without triggering the OSS stub constructor.
	 */
	protected HazelcastTargetPdkShareCDCNode(DataProcessorContext dataProcessorContext, TapProcessorNode processorNode) {
		super(dataProcessorContext);
		this.processorNode = processorNode;
	}

	@Override
	protected void doInit(@NotNull Context context) throws TapCodeException {
		super.doInit(context);
		TapProcessorNodeContext tapProcessorNodeContext = initTapProcessorNodeContext();
		this.targetBatch = 10000;
		this.targetBatchIntervalMs = 1000;
		this.processorNode.doInit(context,tapProcessorNodeContext);
		this.illegalDateAcceptable = true;
	}

	protected TapProcessorNodeContext initTapProcessorNodeContext() {
		return TapProcessorNodeContext.builder()
				.codecsFilterManager(codecsFilterManager)
				.running(running)
				.externalStorageDto(externalStorageDto)
				.obsLogger(obsLogger)
				.jetContext(jetContext)
				.build();
	}

	@Override
	void processEvents(List<TapEvent> tapEvents) {
		throw new UnsupportedOperationException();
	}

	private static java.util.concurrent.CancellationException findCancellationCause(Throwable error) {
		java.util.Set<Throwable> visited = java.util.Collections.newSetFromMap(new IdentityHashMap<>());
		Throwable current = error;
		while (current != null && visited.add(current)) {
			if (current instanceof java.util.concurrent.CancellationException ce) {
				return ce;
			}
			current = current.getCause();
		}
		return null;
	}

	private boolean isShareLogWriteStopped() {
		return !isRunning() || Thread.currentThread().isInterrupted();
	}

	private void invokeProcessorShareLog(List<TapdataShareLogEvent> batch) {
		try {
			this.processorNode.processShareLog(batch);
		} catch (Throwable t) {
			java.util.concurrent.CancellationException cancelled = findCancellationCause(t);
			if (cancelled != null && isShareLogWriteStopped()) {
				throw new TaskThrottleRuntime.ThrottleWriteCancelledException(cancelled.getMessage());
			}
			if (t instanceof RuntimeException re) {
				throw re;
			}
			if (t instanceof Error err) {
				throw err;
			}
			throw new RuntimeException(t);
		}
	}

	@Override
	void processShareLog(List<TapdataShareLogEvent> tapdataShareLogEvents) {
		if (tapdataShareLogEvents == null || tapdataShareLogEvents.isEmpty()) {
			return;
		}
		TaskThrottleRuntime throttleRuntime = resolveThrottleRuntime();
		if (throttleRuntime == null) {
			invokeProcessorShareLog(tapdataShareLogEvents);
			return;
		}
		IdentityHashMap<TapEvent, Deque<TapdataShareLogEvent>> wrapperQueuesByEvent = new IdentityHashMap<>();
		List<TapEvent> segmentTapEvents = new ArrayList<>();
		List<TapdataShareLogEvent> passthroughSegment = new ArrayList<>();
		for (TapdataShareLogEvent ev : tapdataShareLogEvents) {
			if (ev == null) {
				continue;
			}
			if (ev.getTapEvent() != null) {
				if (!passthroughSegment.isEmpty()) {
					if (isShareLogWriteStopped()) {
						throw new TaskThrottleRuntime.ThrottleWriteCancelledException("Share CDC target write cancelled before passthrough segment");
					}
					invokeProcessorShareLog(passthroughSegment);
					passthroughSegment.clear();
				}
				TapEvent tapEvent = ev.getTapEvent();
				wrapperQueuesByEvent.computeIfAbsent(tapEvent, ignored -> new ArrayDeque<>(1)).addLast(ev);
				segmentTapEvents.add(tapEvent);
			} else {
				if (!segmentTapEvents.isEmpty()) {
					flushThrottledShareLogSegment(throttleRuntime, segmentTapEvents, wrapperQueuesByEvent);
					segmentTapEvents.clear();
					wrapperQueuesByEvent.clear();
				}
				passthroughSegment.add(ev);
			}
		}
		if (!segmentTapEvents.isEmpty()) {
			flushThrottledShareLogSegment(throttleRuntime, segmentTapEvents, wrapperQueuesByEvent);
		}
		if (!passthroughSegment.isEmpty()) {
			if (isShareLogWriteStopped()) {
				throw new TaskThrottleRuntime.ThrottleWriteCancelledException("Share CDC target write cancelled before final passthrough segment");
			}
			invokeProcessorShareLog(passthroughSegment);
		}
	}

	private void flushThrottledShareLogSegment(
			TaskThrottleRuntime throttleRuntime,
			List<TapEvent> segmentTapEvents,
			IdentityHashMap<TapEvent, Deque<TapdataShareLogEvent>> wrapperQueuesByEvent) {
		if (isShareLogWriteStopped()) {
			throw new TaskThrottleRuntime.ThrottleWriteCancelledException("Share CDC target write cancelled before throttled segment");
		}
		var currentNode = getNode();
		String targetNodeId = (currentNode != null && currentNode.getId() != null) ? currentNode.getId() : "";
		var extStorageId = externalStorageDto != null ? externalStorageDto.getId() : null;
		String targetEndpointId = extStorageId != null
				? extStorageId.toHexString()
				: targetNodeId;
		Function<TapEvent, String> tableNormalizer = event -> {
			Deque<TapdataShareLogEvent> queue = wrapperQueuesByEvent.get(event);
			TapdataShareLogEvent orig = queue != null ? queue.peekFirst() : null;
			String tableId = (event instanceof TapRecordEvent rec && rec.getTableId() != null)
					? rec.getTableId()
					: (event instanceof TapBaseEvent base && base.getTableId() != null ? base.getTableId() : "");
			if (tableId.isEmpty()) {
				return "";
			}
			Object connObj = orig != null ? orig.getInfo(TapdataEvent.CONNECTION_ID_INFO_KEY) : null;
			if (connObj == null && event != null && event.getInfo() != null) {
				connObj = event.getInfo().get(TapdataEvent.CONNECTION_ID_INFO_KEY);
			}
			if (connObj instanceof String connId && !connId.isBlank()) {
				return connId + ":" + tableId;
			}
			return tableId;
		};
		try {
			throttleRuntime.executeTargetWriteChunked(
					targetNodeId,
					targetEndpointId,
					ThrottlePhase.CDC,
					segmentTapEvents,
					tableNormalizer,
					true,
					this::isShareLogWriteStopped,
					chunk -> {
						List<TapdataShareLogEvent> chunkShareEvents = new ArrayList<>(chunk.size());
						for (TapEvent chunkEvent : chunk) {
							Deque<TapdataShareLogEvent> queue = wrapperQueuesByEvent.get(chunkEvent);
							TapdataShareLogEvent orig = queue != null ? queue.pollFirst() : null;
							if (orig != null) {
								chunkShareEvents.add(orig);
							}
						}
						if (!chunkShareEvents.isEmpty()) {
							invokeProcessorShareLog(chunkShareEvents);
						}
					}
			);
			if (isShareLogWriteStopped()) {
				throw new TaskThrottleRuntime.ThrottleWriteCancelledException("Share CDC target write cancelled after segment");
			}
		} catch (TaskThrottleRuntime.ThrottleWriteCancelledException cancelledEx) {
			throw cancelledEx;
		} catch (Throwable t) {
			java.util.concurrent.CancellationException cancelled = findCancellationCause(t);
			if (cancelled != null && isShareLogWriteStopped()) {
				throw new TaskThrottleRuntime.ThrottleWriteCancelledException(cancelled.getMessage());
			}
			if (t instanceof RuntimeException re) {
				throw re;
			}
			if (t instanceof Error err) {
				throw err;
			}
			throw new RuntimeException(t);
		}
	}

	protected TaskThrottleRuntime resolveThrottleRuntime() {
		return TaskThrottleRuntimeRegistry.resolve(dataProcessorContext);
	}


	@Override
	public void doClose() throws TapCodeException {
		CommonUtils.ignoreAnyError(()-> this.processorNode.doClose(), TAG);
		super.doClose();
	}
}
