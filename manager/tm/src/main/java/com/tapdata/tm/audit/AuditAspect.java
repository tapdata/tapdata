package com.tapdata.tm.audit;

import com.tapdata.tm.base.dto.MutiResponseMessage;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.base.security.LoginUserResolver;
import com.tapdata.tm.config.security.UserDetail;
import jakarta.servlet.http.HttpServletRequest;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.context.expression.MethodBasedEvaluationContext;
import org.springframework.core.DefaultParameterNameDiscoverer;
import org.springframework.core.annotation.Order;
import org.springframework.expression.Expression;
import org.springframework.expression.ExpressionParser;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.stereotype.Component;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;
import org.springframework.web.context.request.async.DeferredResult;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 统一审计切面：按 @Audited 声明记录一次业务操作的结果。审计异常一律吞掉并由服务计数，不改变业务返回。
 * 同步操作一条最终事件；异步操作记录受理事件并登记 Operation ID，最终结果由 SYSTEM 事件补齐；
 * 请求校验阶段失败只产生一条失败事件。
 */
@Slf4j
@Aspect
@Component
@Order(10)
public class AuditAspect {
	private static final ExpressionParser PARSER = new SpelExpressionParser();
	private static final DefaultParameterNameDiscoverer NAMES = new DefaultParameterNameDiscoverer();
	private final Map<String, Expression> expressions = new ConcurrentHashMap<>();

	private final AuditEventService auditEventService;
	private final AuditObjectResolver objectResolver;
	private final AuditOperationRegistry operationRegistry;

	public AuditAspect(AuditEventService auditEventService, AuditObjectResolver objectResolver, AuditOperationRegistry operationRegistry) {
		this.auditEventService = auditEventService;
		this.objectResolver = objectResolver;
		this.operationRegistry = operationRegistry;
	}

	/** 动态 Action 表达式返回该值时表示本次调用不是用户业务操作（例如引擎自身的状态上报），不记录。 */
	public static final String SKIP = "-";

	@Around("@annotation(audited)")
	public Object around(ProceedingJoinPoint joinPoint, Audited audited) throws Throwable {
		if (isSkipped(joinPoint, audited)) {
			return joinPoint.proceed();
		}
		AuditAction action = resolveAction(joinPoint, audited);
		List<String> ids = safeIds(joinPoint, audited, null);
		Map<String, String> names = prefetchNames(action, ids, joinPoint, audited);
		AuditRequestContext context = AuditRequestContext.current();
		if (context != null) {
			context.setAuditedDepth(context.getAuditedDepth() + 1);
		}
		Object result;
		// 回调可能早于接口返回。先按 Operation 建立独立关联，返回后仅清理未受理项。
		String operationId = action.isAsync() ? auditEventService.currentOperationId() : null;
		List<String> claimed = action.isAsync() ? preRegister(action, operationId, ids, names) : List.of();
		try {
			result = joinPoint.proceed();
		} catch (Throwable e) {
			String opId = operationId;
			safeRecord(() -> {
				// 先撤销本次仍挂着的登记：请求在校验阶段就失败，不会再有任何最终结果。
				// 已完成的对象（登记已被完成路径取走）不受影响，release 只删本次 Operation 的记录。
				unregisterPending(action, claimed, opId);
				recordFailure(action, joinPoint, audited, ids, names, e);
			});
			throw e;
		} finally {
			if (context != null) {
				context.setAuditedDepth(context.getAuditedDepth() - 1);
			}
		}
		if (action == AuditAction.INSPECT_TEST_QUERY && result instanceof DeferredResult<?> deferred) {
			recordPreviewOnCompletion(deferred, action, ids, names, context);
			return result;
		}
		safeRecord(() -> recordResult(action, joinPoint, audited, ids, names, claimed, result));
		// 预登记未被完成路径取走（业务返回了校验失败等）时撤销，避免留下无法完成的登记
		unregisterStale(action, claimed, operationId, result);
		return result;
	}

	/** Preview stays a single final audit event even though its HTTP response is asynchronous. */
	private void recordPreviewOnCompletion(DeferredResult<?> deferred, AuditAction action, List<String> ids,
			Map<String, String> names, AuditRequestContext requestContext) {
		UserDetail user = loginUser();
		String operationId = auditEventService.currentOperationId();
		deferred.onCompletion(() -> {
			AuditRequestContext previous = AuditRequestContext.current();
			try {
				AuditRequestContext.set(requestContext);
				safeRecord(() -> {
					Object value = deferred.getResult();
					boolean failed = !deferred.hasResult() || value instanceof Throwable
							|| (value instanceof ResponseMessage<?> rm && !ResponseMessage.OK.equals(rm.getCode()));
					AuditEvent event = AuditEvent.of(action, failed ? AuditOutcome.FAILED : AuditOutcome.SUCCESS);
					event.setOperationId(operationId);
					applyObject(event, ids, names);
					if (failed) event.setReason(value instanceof Throwable error ? reasonOf(error) : "Preview request failed");
					auditEventService.record(event, user);
				});
			} finally {
				if (previous == null) AuditRequestContext.clear(); else AuditRequestContext.set(previous);
			}
		});
	}

	/** 业务返回后仍未取走的预登记：说明这次调用最终没有受理该对象。 */
	private void unregisterStale(AuditAction action, List<String> claimed, String operationId, Object result) {
		if (claimed.isEmpty()) {
			return;
		}
		if (result instanceof ResponseMessage<?> rm && !ResponseMessage.OK.equals(rm.getCode())) {
			unregisterPending(action, claimed, operationId);
		}
	}

	/**
	 * 执行前为每个对象建立本次 Operation 的独立关联，返回本次新建的对象 ID。
	 * 同对象上既有操作的登记保持不变，重试未新建的关联不能由本次失败清理删除。
	 */
	private List<String> preRegister(AuditAction action, String operationId, List<String> ids, Map<String, String> names) {
		List<String> claimed = new ArrayList<>();
		try {
			for (String id : new LinkedHashSet<>(ids)) {
				if (operationRegistry.registerOperation(action.getObjectType(), id, operationId, action, names.get(id))) {
					claimed.add(id);
				}
			}
		} catch (Exception e) {
			log.debug("Pre-register audit operation failed: {}", action.getKey(), e);
		}
		return claimed;
	}

	private boolean isSkipped(ProceedingJoinPoint jp, Audited audited) {
		if (StringUtils.isBlank(audited.action())) {
			return false;
		}
		try {
			return SKIP.equals(String.valueOf(evaluate(audited.action(), jp, null, false)));
		} catch (Exception e) {
			return false;
		}
	}

	private boolean isSkippedAfter(ProceedingJoinPoint jp, Audited audited, Object data) {
		if (StringUtils.isBlank(audited.action())) {
			return false;
		}
		try {
			return SKIP.equals(String.valueOf(evaluate(audited.action(), jp, data, true)));
		} catch (Exception e) {
			return false;
		}
	}

	private AuditAction resolveAction(ProceedingJoinPoint jp, Audited audited) {
		if (StringUtils.isNotBlank(audited.action())) {
			try {
				AuditAction dynamic = AuditAction.ofKey(String.valueOf(evaluate(audited.action(), jp, null)));
				if (dynamic != null) {
					return dynamic;
				}
			} catch (Exception e) {
				log.debug("Evaluate audit action failed: {}", audited.action(), e);
			}
		}
		if (StringUtils.isBlank(audited.alternateWhen())) {
			return audited.value();
		}
		try {
			return Boolean.TRUE.equals(evaluate(audited.alternateWhen(), jp, null)) ? audited.alternate() : audited.value();
		} catch (Exception e) {
			return audited.value();
		}
	}

	private void recordFailure(AuditAction action, ProceedingJoinPoint jp, Audited audited, List<String> ids, Map<String, String> names, Throwable e) {
		AuditEvent event = AuditEvent.of(action, AuditOutcome.FAILED);
		applyObject(event, ids, names);
		event.setReason(reasonOf(e));
		event.setSummary(summary(jp, audited, null));
		auditEventService.record(event, loginUser());
	}

	private void recordResult(AuditAction action, ProceedingJoinPoint jp, Audited audited, List<String> ids, Map<String, String> names, List<String> claimed, Object result) {
		Object data = result instanceof ResponseMessage<?> rm ? rm.getData() : result;
		boolean failedResponse = result instanceof ResponseMessage<?> rm && !ResponseMessage.OK.equals(rm.getCode());
		if (!failedResponse && isSkippedAfter(jp, audited, data)) {
			unregisterPending(action, claimed, auditEventService.currentOperationId());
			return;
		}
		List<String> resolvedIds = ids.isEmpty() ? safeIds(jp, audited, data) : ids;
		if (ids.isEmpty() && resolvedIds.size() == 1 && StringUtils.isNotBlank(audited.objectName())) {
			// 对象 ID 来自返回值（如新建）时，执行前无法预取名称，执行后再取一次
			try {
				Object name = evaluate(audited.objectName(), jp, data);
				if (name != null) {
					names.put(resolvedIds.get(0), String.valueOf(name));
				}
			} catch (Exception e) {
				log.debug("Evaluate audit object name failed: {}", audited.objectName(), e);
			}
		}
		AuditEvent event;
		if (result instanceof ResponseMessage<?> rm && !ResponseMessage.OK.equals(rm.getCode())) {
			event = AuditEvent.of(action, AuditOutcome.FAILED);
			event.setReason(StringUtils.defaultIfBlank(rm.getCode(), rm.getMessage()));
			applyObject(event, resolvedIds, names);
		} else if (isBatchResult(data)) {
			event = batchEvent(action, data, names);
		} else {
			event = AuditEvent.of(action, action.isAsync() ? AuditOutcome.ACCEPTED : AuditOutcome.SUCCESS);
			applyObject(event, resolvedIds, names);
		}
		if (action.isAsync() && event.getOutcome() != AuditOutcome.FAILED) {
			event.setPhase(AuditPhase.REQUEST);
		}
		event.setSummary(summary(jp, audited, data));
		String operationId = auditEventService.currentOperationId();
		event.setOperationId(operationId);
		auditEventService.record(event, loginUser());
		// 不论事件 phase 都要对齐：批量全部失败时事件是 FAILED/SINGLE，
		// 若只在 REQUEST 阶段清理，失败对象会残留执行前的登记（TAP-13018 review）
		registerPending(action, event, operationId, ids, claimed);
	}

	/**
	 * 对齐执行前占有的登记与本次真实受理结果。
	 *
	 * <p>业务内已完成的对象：登记已被完成路径取走，不能再补回。
	 * 业务内未完成但本次未受理（批量中逐项失败）：撤销执行前的占有，避免留下永远等不到 FINAL 的登记。
	 * 已受理对象保留原关联；仅返回值中新产生的 ID 需要在此登记。</p>
	 */
	private void registerPending(AuditAction action, AuditEvent event, String operationId, List<String> attempted, List<String> claimed) {
		if (claimed.isEmpty() && !action.isAsync()) {
			// 同步操作不涉及异步最终结果
			return;
		}
		Set<String> accepted = new LinkedHashSet<>();
		Set<String> leftovers = new LinkedHashSet<>(claimed);
		if (event.getBatch() != null) {
			for (AuditBatchItem item : event.getBatch().getItems()) {
				if (item.getOutcome() != AuditOutcome.FAILED && item.getObjectId() != null) {
					accepted.add(item.getObjectId());
				}
			}
		}
		for (String id : splitIds(event.getObjectId())) {
			if (event.getOutcome() != AuditOutcome.FAILED) {
				accepted.add(id);
			}
		}
		// 本次未受理但执行前占有了：撤销自己占的登记
		for (String id : new ArrayList<>(leftovers)) {
			if (!accepted.contains(id)) {
				unregisterPending(action, List.of(id), operationId);
				leftovers.remove(id);
			}
		}
		for (String id : accepted) {
			if (attempted.contains(id)) {
				// 已在执行前建立关联。回调可能已消费登记，返回后不能重新创建。
				continue;
			}
			// 只有返回值新产生的 ID 才在此建立关联，也必须保留已有 owner。
			operationRegistry.registerOperation(action.getObjectType(), id, operationId, action, nameOf(event, id));
		}
	}

	/** 对象 ID 可能是逗号分隔的多值（批量接口）。 */
	private static List<String> splitIds(String objectId) {
		List<String> ids = new ArrayList<>();
		if (StringUtils.isBlank(objectId)) {
			return ids;
		}
		for (String id : objectId.split(",")) {
			if (StringUtils.isNotBlank(id)) {
				ids.add(id.trim());
			}
		}
		return ids;
	}

	private static String nameOf(AuditEvent event, String objectId) {
		if (event.getBatch() != null) {
			return event.getBatch().getItems().stream()
					.filter(i -> objectId.equals(i.getObjectId()))
					.map(AuditBatchItem::getObjectName).filter(java.util.Objects::nonNull)
					.findFirst().orElse(event.getObjectName());
		}
		return event.getObjectName();
	}

	/**
	 * 预登记后业务失败时撤销登记，避免在 AuditOperations 中留下永远不完成的记录。
	 * 只撤销仍属于本次 Operation 的登记，已被完成路径取走的记录不动。
	 */
	private void unregisterPending(AuditAction action, List<String> claimed, String operationId) {
		if (claimed == null || claimed.isEmpty()) {
			return;
		}
		for (String id : claimed) {
			try {
				operationRegistry.release(action.getObjectType(), id, operationId);
			} catch (Exception e) {
				log.debug("Release pre-registered audit operation failed: {}", id, e);
			}
		}
	}

	private AuditEvent batchEvent(AuditAction action, Object data, Map<String, String> names) {
		AuditBatch batch = new AuditBatch();
		for (Object element : (Collection<?>) data) {
			MutiResponseMessage item = (MutiResponseMessage) element;
			boolean ok = ResponseMessage.OK.equals(item.getCode());
			String name = names.getOrDefault(item.getId(), objectResolver.resolveName(action.getObjectType(), item.getId()));
			batch.add(new AuditBatchItem(item.getId(), name,
					ok ? (action.isAsync() ? AuditOutcome.ACCEPTED : AuditOutcome.SUCCESS) : AuditOutcome.FAILED,
					ok ? null : AuditRedactor.text(StringUtils.defaultIfBlank(item.getMessage(), item.getCode()))));
		}
		AuditOutcome outcome = batch.outcome();
		if (outcome == AuditOutcome.SUCCESS && action.isAsync()) {
			outcome = AuditOutcome.ACCEPTED;
		}
		AuditEvent event = AuditEvent.of(action, outcome);
		event.setBatch(batch);
		if (batch.getTotal() == 1) {
			// 只操作一个对象（例如前端单行操作也走批量接口）时补齐顶层对象，列表与详情据此识别对象
			AuditBatchItem only = batch.getItems().get(0);
			event.object(only.getObjectId(), only.getObjectName());
		}
		return event;
	}

	static boolean isBatchResult(Object data) {
		if (!(data instanceof Collection<?> collection) || collection.isEmpty()) {
			return false;
		}
		return collection.stream().allMatch(MutiResponseMessage.class::isInstance);
	}

	private void applyObject(AuditEvent event, List<String> ids, Map<String, String> names) {
		if (ids.isEmpty()) {
			return;
		}
		if (ids.size() == 1) {
			String id = ids.get(0);
			event.object(id, names.getOrDefault(id, resolveName(event.getObjectType(), id)));
			return;
		}
		AuditBatch batch = new AuditBatch();
		for (String id : ids) {
			batch.add(new AuditBatchItem(id, names.getOrDefault(id, resolveName(event.getObjectType(), id)),
					event.getOutcome(), event.getOutcome() == AuditOutcome.FAILED ? event.getReason() : null));
		}
		event.setBatch(batch);
	}

	/** 连接器以 pdkId 为对象标识，其余类型按文档 _id 解析。 */
	private String resolveName(String objectType, String id) {
		if ("connector".equals(objectType)) {
			return objectResolver.resolveConnectorName(id);
		}
		return objectResolver.resolveName(objectType, id);
	}

	private Map<String, String> prefetchNames(AuditAction action, List<String> ids, ProceedingJoinPoint jp, Audited audited) {
		Map<String, String> names = new HashMap<>();
		try {
			if (StringUtils.isNotBlank(audited.objectName())) {
				Object value = evaluate(audited.objectName(), jp, null);
				if (ids.size() == 1 && value != null) {
					names.put(ids.get(0), String.valueOf(value));
				} else if (ids.size() > 1 && value instanceof Collection<?> collection) {
					// 批量接口（如一次上传多个连接器）按声明顺序配对，长度不一致时不猜测（TAP-13018 F-14）
					List<Object> values = new ArrayList<>(collection);
					if (values.size() == ids.size()) {
						for (int i = 0; i < ids.size(); i++) {
							if (values.get(i) != null) {
								names.put(ids.get(i), String.valueOf(values.get(i)));
							}
						}
					}
				}
			}
			for (String id : ids) {
				names.computeIfAbsent(id, key -> resolveName(
						action == AuditAction.USER_VIEW_ACCESS_CODE ? "user" : action.getObjectType(), key));
			}
			names.values().removeIf(v -> v == null);
		} catch (Exception e) {
			log.debug("Prefetch audit object name failed", e);
		}
		return names;
	}

	private List<String> safeIds(ProceedingJoinPoint jp, Audited audited, Object data) {
		List<String> ids = new ArrayList<>();
		if (StringUtils.isBlank(audited.objectId())) {
			return ids;
		}
		try {
			Object value = evaluate(audited.objectId(), jp, data);
			if (value instanceof Collection<?> collection) {
				collection.stream().filter(v -> v != null).forEach(v -> ids.add(String.valueOf(v)));
			} else if (value instanceof Object[] array) {
				for (Object v : array) {
					if (v != null) {
						ids.add(String.valueOf(v));
					}
				}
			} else if (value != null && StringUtils.isNotBlank(String.valueOf(value))) {
				for (String id : String.valueOf(value).split(",")) {
					if (StringUtils.isNotBlank(id)) {
						ids.add(id.trim());
					}
				}
			}
		} catch (Exception e) {
			log.debug("Evaluate audit object id failed: {}", audited.objectId(), e);
		}
		return ids;
	}

	private String summary(ProceedingJoinPoint jp, Audited audited, Object data) {
		if (StringUtils.isBlank(audited.summary())) {
			return null;
		}
		try {
			Object value = evaluate(audited.summary(), jp, data);
			return value == null ? null : AuditRedactor.text(String.valueOf(value));
		} catch (Exception e) {
			log.debug("Evaluate audit summary failed: {}", audited.summary(), e);
			return null;
		}
	}

	private Object evaluate(String expression, ProceedingJoinPoint jp, Object data) {
		return evaluate(expression, jp, data, false);
	}

	private Object evaluate(String expression, ProceedingJoinPoint jp, Object data, boolean afterReturn) {
		MethodSignature signature = (MethodSignature) jp.getSignature();
		MethodBasedEvaluationContext context = new MethodBasedEvaluationContext(jp.getTarget(), signature.getMethod(), jp.getArgs(), NAMES);
		context.setVariable("result", data);
		context.setVariable("afterReturn", afterReturn);
		context.setVariable("request", currentRequest());
		return expressions.computeIfAbsent(expression, PARSER::parseExpression).getValue(context);
	}

	public static String reasonOfPublic(Throwable e) {
		return reasonOf(e);
	}

	static String reasonOf(Throwable e) {
		if (e instanceof BizException biz && StringUtils.isNotBlank(biz.getErrorCode())) {
			return biz.getErrorCode();
		}
		return e == null ? null : e.getClass().getSimpleName();
	}

	static HttpServletRequest currentRequest() {
		if (RequestContextHolder.getRequestAttributes() instanceof ServletRequestAttributes attributes) {
			return attributes.getRequest();
		}
		return null;
	}

	public static UserDetail loginUser() {
		HttpServletRequest request = currentRequest();
		Object user = request == null ? null : request.getAttribute(LoginUserResolver.LOGIN_USER_ATTRIBUTE);
		return user instanceof UserDetail detail ? detail : null;
	}

	private void safeRecord(Runnable runnable) {
		try {
			runnable.run();
		} catch (Exception e) {
			log.error("Audit record failed", e);
		}
	}
}
