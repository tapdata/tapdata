package com.tapdata.tm.init.patches;

import cn.hutool.json.JSONArray;
import cn.hutool.json.JSONConfig;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.client.ListIndexesIterable;
import com.tapdata.tm.init.PatchType;
import com.tapdata.tm.init.PatchVersion;
import com.tapdata.tm.init.PatchesRunner;
import com.tapdata.tm.utils.Lists;
import com.tapdata.tm.utils.SpringContextHelper;
import lombok.NonNull;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * @author <a href="mailto:harsen_lin@163.com">Harsen</a>
 * @version v1.0 2022/12/16 21:07 Create
 */
public class JsonFilePatch extends AbsPatch {
    private static final Logger logger = LogManager.getLogger(JsonFilePatch.class);
    private static final int DUPLICATE_KEY_ERROR_CODE = 11000;
    private static final int MAX_UPSERT_CONFLICT_RETRIES = 3;
    private static final Set<Integer> INDEX_NOT_FOUND_CODES = Set.of(27);
    private static final Set<String> INDEX_NOT_FOUND_CODE_NAMES = Set.of("indexnotfound");
    private static final Set<Integer> INDEX_CONFLICT_CODES = Set.of(85, 86);
    private static final Set<String> INDEX_CONFLICT_CODE_NAMES = Set.of("indexoptionsconflict", "indexkeyspecsconflict");

    private final @NonNull String fileName;
    private final @NonNull String scriptStr;
    private final MongoTemplate mongoTemplate;
    private final Map<String, String> allVariables;

    public JsonFilePatch(@NonNull PatchType type, @NonNull PatchVersion version, @NonNull String fileName, @NonNull String scriptStr, @NonNull Map<String, String> allVariables) {
        this(type, version, fileName, scriptStr, allVariables, SpringContextHelper.getBean(MongoTemplate.class));
    }

    JsonFilePatch(@NonNull PatchType type, @NonNull PatchVersion version, @NonNull String fileName, @NonNull String scriptStr, @NonNull Map<String, String> allVariables, MongoTemplate mongoTemplate) {
        super(type, version);
        this.fileName = fileName;
        this.scriptStr = scriptStr;
        this.mongoTemplate = mongoTemplate;
        this.allVariables = allVariables;
    }

    @Override
    public String patchId() {
        return "script:" + fileName;
    }

    @Override
    public void run() {
        logger.info("Execute json patch: {}...", fileName);
        List<RuntimeException> commandFailures = new ArrayList<>();
        try {
            List<JSONObject> inserts = new ArrayList<>();
            List<JSONObject> creates = new ArrayList<>();
            List<JSONObject> drops = new ArrayList<>();
            List<JSONObject> deletes = new ArrayList<>();
            List<JSONObject> updates = new ArrayList<>();
            JSONConfig jsonConfig = JSONConfig.create().setOrder(true);
            JSONArray objects = JSONUtil.parseArray(scriptStr, jsonConfig);
            for (Object object : objects) {
                JSONObject object1 = (JSONObject) object;
                Object insert = object1.get("insert");
                Object drop = object1.get("dropIndexes");
                Object create = object1.get("createIndexes");
                Object delete = object1.get("delete");
                Object update = object1.get("update");

                if (insert != null) {
                    inserts.add(object1);
                } else if (create != null) {
                    creates.add(object1);
                } else if (drop != null) {
                    drops.add(object1);
                } else if (delete != null) {
                    deletes.add(object1);
                } else if (update != null) {
                    updates.add(object1);
                }
            }

            if (CollectionUtils.isNotEmpty(updates)) {
                for (JSONObject update : updates) {
                    executeUpdateCommand(update, commandFailures);
                }
            }

            if (CollectionUtils.isNotEmpty(deletes)) {
                for (JSONObject delete : deletes) {
                    executeCommand(delete.toString(), false, commandFailures);
                }

            }
            List<JSONObject> newInserts = new ArrayList<>();
            for (JSONObject insert : inserts) {

                String collectionName = (String) insert.get("insert");
                JSONArray documents = (JSONArray) insert.get("documents");
                JSONArray newJsonArray = new JSONArray();
                if (CollectionUtils.isEmpty(documents)) {
                    continue;
                }
                for (Object document : documents) {
                    JSONObject document1 = (JSONObject) document;
                    Object idObj = document1.get("_id");
                    long id1 = 0;
                    if (idObj instanceof JSONObject) {
                        ObjectId id = new ObjectId((String) ((JSONObject) idObj).get("$oid"));
                        id1 = mongoTemplate.count(new Query(Criteria.where("_id").is(id)), collectionName);
                    } else {
                        id1 = mongoTemplate.count(new Query(Criteria.where("_id").is(idObj)), collectionName);
                    }
                    if (id1 == 0) {
                        newJsonArray.add(document);

                    }
                }

                if (newJsonArray.size() != 0) {
                    insert.set("documents", newJsonArray);
                    newInserts.add(insert);
                }

            }
            if (CollectionUtils.isNotEmpty(newInserts)) {
                for (JSONObject insert : newInserts) {
                    executeCommand(insert.toString(), false, commandFailures);
                }
            }

            List<JSONObject> newDrops = new ArrayList<>();
            for (JSONObject drop : drops) {
                String collectionName = (String) drop.get("dropIndexes");
                Object object = drop.get("index");
                JSONArray jsonArray;
                ListIndexesIterable<Document> documents = mongoTemplate.getCollection(collectionName).listIndexes();
                List<String> existIndexName = new ArrayList<>();
                for (Document document : documents) {
                    existIndexName.add((String) document.get("name"));
                }
                if (object instanceof String) {
                    jsonArray = new JSONArray(Lists.of(object));
                } else {
                    jsonArray = (JSONArray) object;
                }
                if (CollectionUtils.isEmpty(jsonArray)) {
                    continue;
                }
                JSONArray newJsonArray = new JSONArray();
                for (Object index : jsonArray) {
                    //查询索引是否存在，不存在不能删除
                    String indexName = (String) index;
                    if (existIndexName.contains(indexName)) {
                        newJsonArray.add(indexName);
                    }
                }

                if (newJsonArray.size() != 0) {
                    drop.set("index", newJsonArray);
                    newDrops.add(drop);
                }
            }
            if (CollectionUtils.isNotEmpty(newDrops)) {
                for (JSONObject drop : newDrops) {
                    executeCommand(drop.toString(), true, commandFailures);
                }
            }
            List<JSONObject> newCreates = new ArrayList<>();
            List<Document> needDrops = new ArrayList<>();
            Map<String, Map<String, NormalizedIndex>> existIndexMapsByCollection = new HashMap<>();
            Map<String, List<NormalizedIndex>> existIndexesByCollection = new HashMap<>();
            Map<String, Set<String>> plannedDropsByCollection = new HashMap<>();
            List<List<NormalizedIndex>> targetIndexesPerCreate = new ArrayList<>(creates.size());

            // 第一遍：按集合加载现有索引快照，并跨 createIndexes 条目规划同名不等价索引的 drop
            for (JSONObject create : creates) {
                String collectionName = (String) create.get("createIndexes");
                JSONArray jsonArray = (JSONArray) create.get("indexes");
                if (CollectionUtils.isEmpty(jsonArray)) {
                    targetIndexesPerCreate.add(Collections.emptyList());
                    continue;
                }
                Map<String, NormalizedIndex> existIndexMap = existIndexMapsByCollection.get(collectionName);
                if (existIndexMap == null) {
                    existIndexMap = new HashMap<>();
                    List<NormalizedIndex> existIndexes = new ArrayList<>();
                    ListIndexesIterable<Document> documents = mongoTemplate.getCollection(collectionName).listIndexes();
                    for (Document document : documents) {
                        NormalizedIndex existing = fromIndexMap(document);
                        existIndexMap.put(existing.name(), existing);
                        existIndexes.add(existing);
                    }
                    existIndexMapsByCollection.put(collectionName, existIndexMap);
                    existIndexesByCollection.put(collectionName, existIndexes);
                }

                Set<String> plannedDropNames = plannedDropsByCollection.computeIfAbsent(collectionName, k -> new HashSet<>());
                List<NormalizedIndex> targetIndexes = new ArrayList<>(jsonArray.size());
                for (Object index : jsonArray) {
                    JSONObject jsonObject = (JSONObject) index;
                    NormalizedIndex targetIndex = fromIndexMap(jsonObject);
                    targetIndexes.add(targetIndex);
                    NormalizedIndex existingByName = existIndexMap.get(targetIndex.name());
                    if (existingByName != null && !isIndexEquivalent(targetIndex, existingByName) && !"_id_".equals(targetIndex.name())) {
                        planIndexDrop(collectionName, targetIndex.name(), plannedDropNames, needDrops);
                    }
                }
                targetIndexesPerCreate.add(targetIndexes);
            }

            // 第二遍：基于完整的集合级待 drop 名单判定每个条目需创建的索引（绝不自动删异名既有索引）
            for (int c = 0; c < creates.size(); c++) {
                JSONObject create = creates.get(c);
                JSONArray jsonArray = (JSONArray) create.get("indexes");
                if (CollectionUtils.isEmpty(jsonArray)) {
                    continue;
                }
                String collectionName = (String) create.get("createIndexes");
                Map<String, NormalizedIndex> existIndexMap = existIndexMapsByCollection.get(collectionName);
                List<NormalizedIndex> existIndexes = existIndexesByCollection.get(collectionName);
                Set<String> plannedDropNames = plannedDropsByCollection.getOrDefault(collectionName, Collections.emptySet());
                List<NormalizedIndex> targetIndexes = targetIndexesPerCreate.get(c);

                JSONArray newJsonArray = new JSONArray();
                for (int i = 0; i < jsonArray.size(); i++) {
                    Object index = jsonArray.get(i);
                    NormalizedIndex targetIndex = targetIndexes.get(i);
                    // 查询同名或等价索引是否已存在；等价索引直接跳过，并排除本轮已计划 drop 的索引
                    NormalizedIndex existingByName = existIndexMap.get(targetIndex.name());
                    if (existingByName != null) {
                        if (!isIndexEquivalent(targetIndex, existingByName) && !"_id_".equals(targetIndex.name())) {
                            newJsonArray.add(index);
                        }
                    } else if (!"_id_".equals(targetIndex.name())
                            && existIndexes.stream()
                            .filter(existing -> !plannedDropNames.contains(existing.name()))
                            .noneMatch(existing -> isIndexEquivalent(targetIndex, existing))) {
                        newJsonArray.add(index);
                    }
                }

                if (newJsonArray.size() != 0) {
                    create.set("indexes", newJsonArray);
                    newCreates.add(create);
                }
            }

            if (CollectionUtils.isNotEmpty(needDrops)) {
                for (Document drop : needDrops) {
                    executeCommand(drop.toJson(), true, commandFailures);
                }
            }

            if (CollectionUtils.isNotEmpty(newCreates)) {
                for (JSONObject create : newCreates) {
                    executeCreateIndexesCommand(create, commandFailures);
                }
            }
        } catch (Exception e) {
            throw new RuntimeException("execute script error", e);
        }
        if (!commandFailures.isEmpty()) {
            RuntimeException first = commandFailures.get(0);
            RuntimeException summary = new RuntimeException(
                    String.format("execute script %s failed (%d command error(s)): %s",
                            fileName, commandFailures.size(), first.getMessage()),
                    first
            );
            for (int i = 1; i < commandFailures.size(); i++) {
                summary.addSuppressed(commandFailures.get(i));
            }
            throw summary;
        }
    }

    public void executeCommand(String scripts) {
        List<RuntimeException> failures = new ArrayList<>(1);
        executeCommand(scripts, isDropIndexesScript(scripts), failures);
        if (!failures.isEmpty()) {
            throw failures.get(0);
        }
    }

    private void executeUpdateCommand(JSONObject update, List<RuntimeException> commandFailures) {
        if (!isStrictExecution()) {
            executeCommand(update.toString(), false, commandFailures);
            return;
        }
        JSONArray updateSpecs = update.get("updates") instanceof JSONArray array ? array : null;
        String scripts = replaceScript(update.toString());
        int previousMinErrorIndex = -1;
        for (int retry = 0; ; retry++) {
            try {
                Document document = mongoTemplate.executeCommand(scripts);
                logger.info("executeCommand result: {}", document);
                RuntimeException resultFailure = extractCommandResultFailure(document);
                if (resultFailure == null) {
                    return;
                }
                Integer retryableMinIndex = extractRetryableUpsertDuplicateKeyMinIndex(document, updateSpecs);
                if (retryableMinIndex != null
                        && retryableMinIndex > previousMinErrorIndex
                        && retry < MAX_UPSERT_CONFLICT_RETRIES) {
                    logger.warn("update upsert hit concurrent DuplicateKey(11000) at index {} (retry {}/{}), retrying command, file = {}, result = {}",
                            retryableMinIndex, retry + 1, MAX_UPSERT_CONFLICT_RETRIES, fileName, document);
                    previousMinErrorIndex = retryableMinIndex;
                    continue;
                }
                logger.warn("execute scripts returned failure, file = {}, result = {}", fileName, document);
                commandFailures.add(resultFailure);
                return;
            } catch (Exception e) {
                logger.warn("execute scripts failed, scripts = " + scripts, e);
                commandFailures.add(e instanceof RuntimeException runtimeException
                        ? runtimeException
                        : new RuntimeException(e.getMessage(), e));
                return;
            }
        }
    }

    private static Integer extractRetryableUpsertDuplicateKeyMinIndex(Document document, JSONArray updateSpecs) {
        if (document == null || CollectionUtils.isEmpty(updateSpecs)) {
            return null;
        }
        Object ok = document.get("ok");
        if (!(ok instanceof Number okNum) || Double.compare(okNum.doubleValue(), 1.0d) != 0) {
            return null;
        }
        if (!JSONUtil.isNull(document.get("writeConcernError"))) {
            return null;
        }
        Object writeErrors = document.get("writeErrors");
        if (!(writeErrors instanceof Collection<?> errors) || errors.isEmpty()) {
            return null;
        }
        int minIndex = Integer.MAX_VALUE;
        for (Object error : errors) {
            if (!(error instanceof Map<?, ?> map)) {
                return null;
            }
            Object code = map.get("code");
            if (!(code instanceof Number codeNum) || codeNum.intValue() != DUPLICATE_KEY_ERROR_CODE) {
                return null;
            }
            Object indexObj = map.get("index");
            if (!(indexObj instanceof Number indexNum)) {
                return null;
            }
            int idx = indexNum.intValue();
            if (Double.compare(indexNum.doubleValue(), idx) != 0 || idx < 0 || idx >= updateSpecs.size()) {
                return null;
            }
            Object specObj = updateSpecs.get(idx);
            if (!(specObj instanceof Map<?, ?> specMap) || !toBooleanValue(specMap.get("upsert"))) {
                return null;
            }
            if (idx < minIndex) {
                minIndex = idx;
            }
        }
        return minIndex == Integer.MAX_VALUE ? null : minIndex;
    }

    private void executeCreateIndexesCommand(JSONObject create, List<RuntimeException> commandFailures) {
        JSONArray indexes = (JSONArray) create.get("indexes");
        if (CollectionUtils.isEmpty(indexes)) {
            return;
        }
        String collectionName = toStringValue(create.get("createIndexes"));
        // 允许在 strict 模式下捕获 85/86 索引冲突，防止同批其余无冲突索引被连坐跳过，并保留现场已有索引
        String conflictDetail = tryExecuteCommand(create.toString(), false, true, commandFailures);
        if (conflictDetail == null) {
            return;
        }
        if (indexes.size() == 1) {
            logger.warn("createIndexes skipped conflicting index (existing index preserved), file = {}, collection = {}, index = {}, detail = {}",
                    fileName, collectionName, extractTargetIndexName(indexes.get(0)), conflictDetail);
            return;
        }
        logger.warn("createIndexes batch hit index conflict on collection {}, retrying indexes individually, file = {}, detail = {}",
                collectionName, fileName, conflictDetail);
        for (Object singleIndex : indexes) {
            JSONObject singleCreate = buildSingleIndexCreateCommand(create, singleIndex);
            String singleConflict = tryExecuteCommand(singleCreate.toString(), false, true, commandFailures);
            if (singleConflict != null) {
                logger.warn("createIndexes skipped conflicting index (existing index preserved), file = {}, collection = {}, index = {}, detail = {}",
                        fileName, collectionName, extractTargetIndexName(singleIndex), singleConflict);
            }
        }
    }

    private void executeCommand(String scripts, boolean allowIndexNotFound, List<RuntimeException> commandFailures) {
        tryExecuteCommand(scripts, allowIndexNotFound, false, commandFailures);
    }

    private String tryExecuteCommand(
            String scripts,
            boolean allowIndexNotFound,
            boolean tolerateIndexConflict,
            List<RuntimeException> commandFailures) {
        scripts = replaceScript(scripts);
        try {
            Document document = mongoTemplate.executeCommand(scripts);
            logger.info("executeCommand result: {}", document);
            if (allowIndexNotFound && isIndexNotFoundDocument(document)) {
                logger.warn("dropIndexes skipped because index was already removed, file = {}, result = {}", fileName, document);
                return null;
            }
            if (tolerateIndexConflict && isIndexConflictDocument(document)) {
                return String.valueOf(document);
            }
            RuntimeException resultFailure = extractCommandResultFailure(document);
            if (resultFailure != null) {
                logger.warn("execute scripts returned failure, file = {}, result = {}", fileName, document);
                if (isStrictExecution()) {
                    commandFailures.add(resultFailure);
                }
            }
        } catch (Exception e) {
            if (allowIndexNotFound && isIndexNotFoundException(e)) {
                logger.warn("dropIndexes skipped because index was already removed, file = {}: {}", fileName, e.getMessage());
                return null;
            }
            if (tolerateIndexConflict && isIndexConflictException(e)) {
                return e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
            }
            logger.warn("execute scripts failed, scripts = " + scripts, e);
            if (isStrictExecution()) {
                commandFailures.add(e instanceof RuntimeException runtimeException
                        ? runtimeException
                        : new RuntimeException(e.getMessage(), e));
            }
        }
        return null;
    }

    private static void planIndexDrop(String collectionName, String indexName, Set<String> plannedDropNames, List<Document> needDrops) {
        if (StringUtils.isNotBlank(indexName) && plannedDropNames.add(indexName)) {
            Document drop = new Document();
            drop.put("dropIndexes", collectionName);
            drop.put("index", indexName);
            needDrops.add(drop);
        }
    }

    private static JSONObject buildSingleIndexCreateCommand(JSONObject create, Object singleIndex) {
        JSONObject singleCreate = new JSONObject(JSONConfig.create().setOrder(true));
        singleCreate.putAll(create);
        JSONArray singleArray = new JSONArray();
        singleArray.add(singleIndex);
        singleCreate.set("indexes", singleArray);
        return singleCreate;
    }

    private static String extractTargetIndexName(Object indexObj) {
        if (indexObj instanceof Map<?, ?> map) {
            return toStringValue(map.get("name"));
        }
        return String.valueOf(indexObj);
    }

    private static boolean isDropIndexesScript(String scripts) {
        if (StringUtils.isBlank(scripts) || !JSONUtil.isTypeJSONObject(scripts)) {
            return false;
        }
        try {
            return JSONUtil.parseObj(scripts).containsKey("dropIndexes");
        } catch (Exception ignored) {
            return false;
        }
    }

    private static boolean isIndexNotFoundDocument(Document document) {
        return matchesCommandErrorDocument(document, INDEX_NOT_FOUND_CODES, INDEX_NOT_FOUND_CODE_NAMES, "index not found");
    }

    private static boolean isIndexConflictDocument(Document document) {
        return matchesCommandErrorDocument(document, INDEX_CONFLICT_CODES, INDEX_CONFLICT_CODE_NAMES, null);
    }

    private static boolean isIndexNotFoundException(Throwable throwable) {
        return matchesCommandErrorException(throwable, INDEX_NOT_FOUND_CODES, INDEX_NOT_FOUND_CODE_NAMES, "index not found");
    }

    private static boolean isIndexConflictException(Throwable throwable) {
        return matchesCommandErrorException(throwable, INDEX_CONFLICT_CODES, INDEX_CONFLICT_CODE_NAMES, null);
    }

    private static boolean matchesCommandErrorDocument(
            Document document,
            Set<Integer> targetCodes,
            Set<String> targetCodeNames,
            String errmsgSubstring) {
        if (document == null) {
            return false;
        }
        Object ok = document.get("ok");
        if (!(ok instanceof Number okNum) || Double.compare(okNum.doubleValue(), 0.0d) != 0) {
            return false;
        }
        Object code = document.get("code");
        if (code instanceof Number codeNum && targetCodes.contains(codeNum.intValue())) {
            return true;
        }
        String codeName = toStringValue(document.get("codeName"));
        if (codeName != null && targetCodeNames.contains(codeName.toLowerCase(Locale.ROOT))) {
            return true;
        }
        if (errmsgSubstring != null) {
            String errmsg = toStringValue(document.get("errmsg"));
            return errmsg != null && errmsg.toLowerCase(Locale.ROOT).contains(errmsgSubstring);
        }
        return false;
    }

    private static boolean matchesCommandErrorException(
            Throwable throwable,
            Set<Integer> targetCodes,
            Set<String> targetCodeNames,
            String errmsgSubstring) {
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof MongoCommandException cmdEx) {
                String errMsg = cmdEx.getErrorMessage();
                String codeName = cmdEx.getErrorCodeName();
                if (targetCodes.contains(cmdEx.getErrorCode())
                        || (codeName != null && targetCodeNames.contains(codeName.toLowerCase(Locale.ROOT)))
                        || (errmsgSubstring != null && errMsg != null && errMsg.toLowerCase(Locale.ROOT).contains(errmsgSubstring))) {
                    return true;
                }
            } else if (current instanceof MongoException mongoEx && targetCodes.contains(mongoEx.getCode())) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private boolean isStrictExecution() {
        return null != type()
                && null != type().getAppType()
                && null != version()
                && PatchesRunner.isTrackedVersion(type().getAppType(), version());
    }

    private RuntimeException extractCommandResultFailure(Document document) {
        if (document == null) {
            return null;
        }
        Object ok = document.get("ok");
        if (ok instanceof Number okNum && Double.compare(okNum.doubleValue(), 0.0d) == 0) {
            return new IllegalStateException(String.format("Mongo command returned ok=0 (codeName=%s, errmsg=%s)",
                    document.get("codeName"), document.get("errmsg")));
        }
        Object writeErrors = document.get("writeErrors");
        if (writeErrors instanceof Collection<?> errors && !errors.isEmpty()) {
            return new IllegalStateException("Mongo command returned writeErrors: " + summarizeErrorList(errors));
        }
        Object writeConcernError = document.get("writeConcernError");
        if (!JSONUtil.isNull(writeConcernError)) {
            return new IllegalStateException("Mongo command returned writeConcernError: " + summarizeErrorObject(writeConcernError));
        }
        return null;
    }

    private static String summarizeErrorList(Collection<?> errors) {
        List<String> summaries = new ArrayList<>(errors.size());
        for (Object error : errors) {
            summaries.add(summarizeErrorObject(error));
        }
        return summaries.toString();
    }

    private static String summarizeErrorObject(Object error) {
        if (error instanceof Map<?, ?> map) {
            return String.format("{code=%s, codeName=%s, errmsg=%s}",
                    map.get("code"), map.get("codeName"), map.get("errmsg"));
        }
        return String.valueOf(error);
    }

    private String replaceScript(String script) {
        if (StringUtils.isBlank(script)) {
            return script;
        }
        String finalScript = script;
        String findKey = allVariables.keySet().stream().filter(key -> finalScript.contains("${" + key + "}")).findFirst().orElse(null);
        if (null != findKey) {
            String replaceValue = allVariables.get(findKey);
            if (null != replaceValue) {
                script = script.replaceAll("\\$\\{" + findKey + "}", allVariables.get(findKey));
            }
        }
        return script;
    }

    private record NormalizedIndex(
            String name,
            Document key,
            boolean unique,
            boolean sparse,
            boolean hidden,
            Object expireAfterSeconds,
            Document partialFilterExpression,
            Document weights,
            Document wildcardProjection,
            Document storageEngine,
            String defaultLanguage,
            String languageOverride,
            Object textIndexVersion,
            Object sphereIndexVersion,
            Object bits,
            Object min,
            Object max,
            Object bucketSize,
            Document collation
    ) {
    }

    static boolean isIndexEquivalent(NormalizedIndex target, NormalizedIndex existing) {
        if (target == null || existing == null) {
            return false;
        }
        return orderedDocumentEquals(target.key(), existing.key())
                && target.unique() == existing.unique()
                && target.sparse() == existing.sparse()
                && target.hidden() == existing.hidden()
                && normalizedValueEquals(target.expireAfterSeconds(), existing.expireAfterSeconds())
                && normalizedValueEquals(target.partialFilterExpression(), existing.partialFilterExpression())
                && normalizedValueEquals(target.weights(), existing.weights())
                && normalizedValueEquals(target.wildcardProjection(), existing.wildcardProjection())
                && normalizedValueEquals(target.storageEngine(), existing.storageEngine())
                && Objects.equals(target.defaultLanguage(), existing.defaultLanguage())
                && Objects.equals(target.languageOverride(), existing.languageOverride())
                && normalizedValueEquals(target.textIndexVersion(), existing.textIndexVersion())
                && normalizedValueEquals(target.sphereIndexVersion(), existing.sphereIndexVersion())
                && normalizedValueEquals(target.bits(), existing.bits())
                && normalizedValueEquals(target.min(), existing.min())
                && normalizedValueEquals(target.max(), existing.max())
                && normalizedValueEquals(target.bucketSize(), existing.bucketSize())
                && normalizedValueEquals(target.collation(), existing.collation());
    }

    private static NormalizedIndex fromIndexMap(Map<String, Object> source) {
        return new NormalizedIndex(
                toStringValue(source.get("name")),
                toOrderedDocument(source.get("key")),
                toBooleanValue(source.get("unique")),
                toBooleanValue(source.get("sparse")),
                toBooleanValue(source.get("hidden")),
                firstNonNull(source, "expireAfterSeconds"),
                toOrderedDocument(source.get("partialFilterExpression")),
                toOrderedDocument(source.get("weights")),
                toOrderedDocument(source.get("wildcardProjection")),
                toOrderedDocument(source.get("storageEngine")),
                toStringValue(firstNonNull(source, "default_language", "defaultLanguage")),
                toStringValue(firstNonNull(source, "language_override", "languageOverride")),
                firstNonNull(source, "textIndexVersion", "textVersion"),
                firstNonNull(source, "2dsphereIndexVersion", "sphereVersion"),
                firstNonNull(source, "bits"),
                firstNonNull(source, "min"),
                firstNonNull(source, "max"),
                firstNonNull(source, "bucketSize"),
                toOrderedDocument(source.get("collation"))
        );
    }

    private static Object firstNonNull(Map<String, Object> source, String... keys) {
        for (String key : keys) {
            Object value = source.get(key);
            if (!JSONUtil.isNull(value)) {
                return value;
            }
        }
        return null;
    }

    private static String toStringValue(Object value) {
        return JSONUtil.isNull(value) ? null : String.valueOf(value);
    }

    private static boolean toBooleanValue(Object value) {
        return Boolean.TRUE.equals(value);
    }

    private static Document toOrderedDocument(Object raw) {
        if (JSONUtil.isNull(raw)) {
            return null;
        }
        if (raw instanceof Map<?, ?> map) {
            Document result = new Document();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                result.put(String.valueOf(entry.getKey()), toOrderedValue(entry.getValue()));
            }
            return result;
        }
        return null;
    }

    private static Object toOrderedValue(Object value) {
        if (JSONUtil.isNull(value)) {
            return null;
        }
        if (value instanceof Map<?, ?>) {
            return toOrderedDocument(value);
        }
        if (value instanceof List<?> list) {
            List<Object> result = new ArrayList<>(list.size());
            for (Object item : list) {
                result.add(toOrderedValue(item));
            }
            return result;
        }
        return value;
    }

    private static boolean orderedDocumentEquals(Document a, Document b) {
        if (a == b) {
            return true;
        }
        if (a == null || b == null || a.size() != b.size()) {
            return false;
        }
        Iterator<Map.Entry<String, Object>> itA = a.entrySet().iterator();
        Iterator<Map.Entry<String, Object>> itB = b.entrySet().iterator();
        while (itA.hasNext() && itB.hasNext()) {
            Map.Entry<String, Object> entryA = itA.next();
            Map.Entry<String, Object> entryB = itB.next();
            if (!Objects.equals(entryA.getKey(), entryB.getKey())
                    || !normalizedValueEquals(entryA.getValue(), entryB.getValue())) {
                return false;
            }
        }
        return !itA.hasNext() && !itB.hasNext();
    }

    private static boolean normalizedValueEquals(Object a, Object b) {
        if (a == b) {
            return true;
        }
        if (a == null || b == null) {
            return false;
        }
        if (a instanceof Number numA && b instanceof Number numB) {
            BigDecimal bdA = toBigDecimal(numA);
            BigDecimal bdB = toBigDecimal(numB);
            if (bdA != null && bdB != null) {
                return bdA.compareTo(bdB) == 0;
            }
            return Double.compare(numA.doubleValue(), numB.doubleValue()) == 0;
        }
        if (a instanceof Map<?, ?> mapA && b instanceof Map<?, ?> mapB) {
            if (mapA.size() != mapB.size()) {
                return false;
            }
            for (Map.Entry<?, ?> entry : mapA.entrySet()) {
                Object key = entry.getKey();
                if (!mapB.containsKey(key) || !normalizedValueEquals(entry.getValue(), mapB.get(key))) {
                    return false;
                }
            }
            return true;
        }
        if (a instanceof List<?> listA && b instanceof List<?> listB) {
            if (listA.size() != listB.size()) {
                return false;
            }
            for (int i = 0; i < listA.size(); i++) {
                if (!normalizedValueEquals(listA.get(i), listB.get(i))) {
                    return false;
                }
            }
            return true;
        }
        return Objects.equals(a, b);
    }

    private static BigDecimal toBigDecimal(Number number) {
        if (number instanceof BigDecimal bd) {
            return bd;
        }
        if (number instanceof Integer || number instanceof Long || number instanceof Short || number instanceof Byte) {
            return BigDecimal.valueOf(number.longValue());
        }
        if (number instanceof Double || number instanceof Float) {
            double value = number.doubleValue();
            return Double.isFinite(value) ? BigDecimal.valueOf(value) : null;
        }
        return null;
    }
}
