package com.tapdata.tm.monitor.entity;

import com.tapdata.tm.monitor.constant.Granularity;
import com.tdunning.math.stats.MergingDigest;
import com.tdunning.math.stats.TDigest;
import com.tapdata.tm.commons.metrics.MetricCons;
import io.tapdata.common.sample.request.Sample;
import io.tapdata.common.utils.NumberUtils;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.bson.codecs.pojo.annotations.BsonId;
import org.bson.types.Decimal128;
import org.springframework.data.mongodb.core.mapping.Field;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.nio.ByteBuffer;
import java.util.*;

@Data
@NoArgsConstructor
public class MeasurementEntity {
    public static final String COLLECTION_NAME = "AgentMeasurementV2";
    public static final String FIELD_DASHBOARD_OUTPUT_QPS_SUM = "dashboardOutputQpsSum";
    public static final String FIELD_DASHBOARD_OUTPUT_QPS_COUNT = "dashboardOutputQpsCount";
    public static final String FIELD_DASHBOARD_OUTPUT_SIZE_QPS_SUM = "dashboardOutputSizeQpsSum";
    public static final String FIELD_DASHBOARD_OUTPUT_SIZE_QPS_COUNT = "dashboardOutputSizeQpsCount";
    public static final String FIELD_DASHBOARD_ROLLUP_DIRTY = "dashboardRollupDirty";

    @BsonId
    private String id;

    @Field(MetricCons.F_GRANULARITY)
    private String granularity;
    @Field(MetricCons.F_DATE)
    private Date date;
    @Field(MetricCons.F_SIZE)
    private Long sampleSize;
    @Field(MetricCons.F_FIRST)
    private Date first;
    @Field(MetricCons.F_LAST)
    private Date last;

    @Field(MetricCons.F_TAGS)
    private Map<String, String> tags;
    @Field(MetricCons.F_SAMPLES)
    private List<Sample> samples;

    @Field(MetricCons.F_DIGEST)
    private List<TDigestEntity> digest;

    @Field(FIELD_DASHBOARD_OUTPUT_QPS_SUM)
    private Double dashboardOutputQpsSum;
    @Field(FIELD_DASHBOARD_OUTPUT_QPS_COUNT)
    private Long dashboardOutputQpsCount;
    @Field(FIELD_DASHBOARD_OUTPUT_SIZE_QPS_SUM)
    private Double dashboardOutputSizeQpsSum;
    @Field(FIELD_DASHBOARD_OUTPUT_SIZE_QPS_COUNT)
    private Long dashboardOutputSizeQpsCount;
    @Field(FIELD_DASHBOARD_ROLLUP_DIRTY)
    private Boolean dashboardRollupDirty;
    @Field("dashboardMinuteSummaries")
    private List<DashboardMinuteSummary> dashboardMinuteSummaries;

    @Data
    @NoArgsConstructor
    public static class DashboardMinuteSummary {
        private Date date;
        private Double outputQpsSum;
        private Long outputQpsCount;
        private Double outputSizeQpsSum;
        private Long outputSizeQpsCount;
    }

    public MeasurementEntity(List<Sample> samples,List<TDigestEntity> digest) {
        this.samples = samples;
        this.digest = digest;
    }

    private Map<String,byte[]> digestBytes = new HashMap<>();

    public Map<String, Number> averageValues() {
        Map<String, Number> finalKeyValueMap = new HashMap<>();
        if (samples == null) {
            return finalKeyValueMap;
        }

        MetricsTracker tracker = new MetricsTracker();
        Map<String, Number> keyValueMap = new HashMap<>();
        Map<String, Integer> keyCounterMap = new HashMap<>();
        Map<Date, Map<String, TDigest>> digestMap = getDigestMap();
        boolean isMinuteGranularity = Granularity.GRANULARITY_MINUTE.equals(granularity);
        Number worstSampleQualityCode = null;
        boolean sawSampleQualityCode = false;
        Integer worstLogPositionStatusCode = null;
        Integer worstWaitReasonCode = null;
        Integer combinedWaitingDimMask = null;
        Long maxThrottleRunEpoch = null;
        Long maxThrottleAppliedVersion = null;
        Long maxThrottleSampleSeq = null;
        Long maxSampleConfigVersion = null;
        Long maxCancelledAfterDebitEvents = null;
        Long maxCancelledEstimatedBytes = null;
        boolean sawMissingEstimatedRate = false;

        for (Sample sample : samples) {
            Map<String, Number> sampleValues = sample.getVs();
            if (sampleValues == null) {
                continue;
            }
            Map<String, TDigest> keyDigestMap = digestMap.get(sample.getDate());
            Number sampleEstimatedIn = sampleValues.get(MetricCons.SS.VS.F_ESTIMATED_INPUT_BYTES_RATE);
            Number sampleEstimatedOut = sampleValues.get(MetricCons.SS.VS.F_ESTIMATED_OUTPUT_BYTES_RATE);
            Number sampleMaxEstimatedIn = sampleValues.get(MetricCons.SS.VS.F_MAX_ESTIMATED_INPUT_BYTES_RATE);
            Number sampleMaxEstimatedOut = sampleValues.get(MetricCons.SS.VS.F_MAX_ESTIMATED_OUTPUT_BYTES_RATE);
            if (sampleEstimatedIn == null && sampleEstimatedOut == null
                    && sampleMaxEstimatedIn == null && sampleMaxEstimatedOut == null) {
                sawMissingEstimatedRate = true;
            }

            for (Map.Entry<String, Number> entry : sampleValues.entrySet()) {
                String key = entry.getKey();
                Number value = normalizeAggregateNumber(entry.getValue());

                if (MetricCons.SS.VS.F_THROTTLE_SAMPLE_QUALITY_CODE.equals(key)) {
                    if (value != null) {
                        sawSampleQualityCode = true;
                        int codeVal = value.intValue();
                        if (worstSampleQualityCode == null || codeVal > worstSampleQualityCode.intValue()) {
                            worstSampleQualityCode = codeVal;
                        }
                    }
                    continue;
                }
                if (MetricCons.SS.VS.F_THROTTLE_LOG_POSITION_STATUS_CODE.equals(key)) {
                    if (value != null) {
                        int codeVal = value.intValue();
                        if (worstLogPositionStatusCode == null
                                || logPositionSeverity(codeVal) > logPositionSeverity(worstLogPositionStatusCode)) {
                            worstLogPositionStatusCode = codeVal;
                        }
                    }
                    continue;
                }
                if (MetricCons.SS.VS.F_THROTTLE_WAIT_REASON_CODE.equals(key)) {
                    if (value != null) {
                        int codeVal = value.intValue();
                        if (worstWaitReasonCode == null
                                || waitReasonSeverity(codeVal) > waitReasonSeverity(worstWaitReasonCode)) {
                            worstWaitReasonCode = codeVal;
                        }
                    }
                    continue;
                }
                if (MetricCons.SS.VS.F_THROTTLE_WAITING_DIM_MASK.equals(key)) {
                    if (value != null) {
                        int maskVal = value.intValue();
                        combinedWaitingDimMask = (combinedWaitingDimMask == null) ? maskVal : (combinedWaitingDimMask | maskVal);
                    }
                    continue;
                }
                if (MetricCons.SS.VS.F_THROTTLE_RUN_EPOCH.equals(key)) {
                    if (value != null) {
                        long v = value.longValue();
                        if (maxThrottleRunEpoch == null || v > maxThrottleRunEpoch) {
                            maxThrottleRunEpoch = v;
                        }
                    }
                    continue;
                }
                if (MetricCons.SS.VS.F_THROTTLE_APPLIED_VERSION.equals(key)) {
                    if (value != null) {
                        long v = value.longValue();
                        if (maxThrottleAppliedVersion == null || v > maxThrottleAppliedVersion) {
                            maxThrottleAppliedVersion = v;
                        }
                    }
                    continue;
                }
                if (MetricCons.SS.VS.F_THROTTLE_SAMPLE_SEQ.equals(key)) {
                    if (value != null) {
                        long v = value.longValue();
                        if (maxThrottleSampleSeq == null || v > maxThrottleSampleSeq) {
                            maxThrottleSampleSeq = v;
                        }
                    }
                    continue;
                }
                if (MetricCons.SS.VS.F_SAMPLE_CONFIG_VERSION.equals(key)) {
                    if (value != null) {
                        long v = value.longValue();
                        if (maxSampleConfigVersion == null || v > maxSampleConfigVersion) {
                            maxSampleConfigVersion = v;
                        }
                    }
                    continue;
                }
                if (MetricCons.SS.VS.F_CANCELLED_AFTER_DEBIT_EVENTS.equals(key)) {
                    if (value != null) {
                        long v = value.longValue();
                        if (maxCancelledAfterDebitEvents == null || v > maxCancelledAfterDebitEvents) {
                            maxCancelledAfterDebitEvents = v;
                        }
                    }
                    continue;
                }
                if (MetricCons.SS.VS.F_CANCELLED_ESTIMATED_BYTES.equals(key)) {
                    if (value != null) {
                        long v = value.longValue();
                        if (maxCancelledEstimatedBytes == null || v > maxCancelledEstimatedBytes) {
                            maxCancelledEstimatedBytes = v;
                        }
                    }
                    continue;
                }

                // 处理特殊指标（最大值和分位数）
                tracker.processMetric(key, value, isMinuteGranularity, keyDigestMap);

                if (MetricCons.SS.VS.F_MAX_ESTIMATED_INPUT_BYTES_RATE.equals(key)
                        || MetricCons.SS.VS.F_MAX_ESTIMATED_OUTPUT_BYTES_RATE.equals(key)) {
                    continue;
                }

                // 累计值用于平均值计算
                if (value != null) {
                    keyValueMap.merge(key, value, MeasurementEntity::addAggregateNumbers);
                    keyCounterMap.merge(key, 1, Integer::sum);
                }
            }
        }

        // 计算平均值
        calculateAverageValues(keyValueMap, keyCounterMap, finalKeyValueMap);

        // 采样质量码保留窗口最差（最大）等级，不做算术平均；若窗口存在缺测样本则至少标为 MISSING(4)
        if (sawSampleQualityCode && worstSampleQualityCode != null) {
            int resolvedQuality = worstSampleQualityCode.intValue();
            if (sawMissingEstimatedRate && resolvedQuality < 4) {
                resolvedQuality = 4;
            }
            finalKeyValueMap.put(MetricCons.SS.VS.F_THROTTLE_SAMPLE_QUALITY_CODE, resolvedQuality);
        }
        if (worstLogPositionStatusCode != null) {
            finalKeyValueMap.put(MetricCons.SS.VS.F_THROTTLE_LOG_POSITION_STATUS_CODE, worstLogPositionStatusCode);
        }
        if (worstWaitReasonCode != null) {
            finalKeyValueMap.put(MetricCons.SS.VS.F_THROTTLE_WAIT_REASON_CODE, worstWaitReasonCode);
        }
        if (combinedWaitingDimMask != null) {
            finalKeyValueMap.put(MetricCons.SS.VS.F_THROTTLE_WAITING_DIM_MASK, combinedWaitingDimMask);
        }
        if (maxThrottleRunEpoch != null) {
            finalKeyValueMap.put(MetricCons.SS.VS.F_THROTTLE_RUN_EPOCH, maxThrottleRunEpoch);
        }
        if (maxThrottleAppliedVersion != null) {
            finalKeyValueMap.put(MetricCons.SS.VS.F_THROTTLE_APPLIED_VERSION, maxThrottleAppliedVersion);
        }
        if (maxThrottleSampleSeq != null) {
            finalKeyValueMap.put(MetricCons.SS.VS.F_THROTTLE_SAMPLE_SEQ, maxThrottleSampleSeq);
        }
        if (maxSampleConfigVersion != null) {
            finalKeyValueMap.put(MetricCons.SS.VS.F_SAMPLE_CONFIG_VERSION, maxSampleConfigVersion);
        }
        if (maxCancelledAfterDebitEvents != null) {
            finalKeyValueMap.put(MetricCons.SS.VS.F_CANCELLED_AFTER_DEBIT_EVENTS, maxCancelledAfterDebitEvents);
        }
        if (maxCancelledEstimatedBytes != null) {
            finalKeyValueMap.put(MetricCons.SS.VS.F_CANCELLED_ESTIMATED_BYTES, maxCancelledEstimatedBytes);
        }

        // 添加最大值
        tracker.addMaxValues(finalKeyValueMap);

        // 保存 digest 字节
        tracker.saveDigestBytes(digestBytes);

        return finalKeyValueMap;
    }

    /**
     * Severity rank matching LogRetentionMonitor & LogCollectorThrottleOverviewService:
     * NORMAL(0) < UNKNOWN(3) < WARN_70(1) < CRITICAL_90(2) < EXPIRED(4).
     */
    private static int logPositionSeverity(int code) {
        return switch (code) {
            case 0 -> 0; // NORMAL
            case 3 -> 1; // UNKNOWN
            case 1 -> 2; // WARN_70
            case 2 -> 3; // CRITICAL_90
            case 4 -> 4; // EXPIRED
            default -> -1;
        };
    }

    /**
     * Severity rank for categorical WaitReason codes so minute/hour rollups never average enum codes.
     */
    private static int waitReasonSeverity(int code) {
        return switch (code) {
            case 0 -> 0; // NONE
            case 1 -> 1; // RATE_WAIT
            case 2 -> 2; // SAMPLE_WAIT
            case 3 -> 3; // BUFFER_WAIT
            case 6 -> 4; // BACKPRESSURE_WAIT
            case 4 -> 5; // WRITE_IO_WAIT
            case 5 -> 6; // LOG_RISK_WAIT
            default -> -1;
        };
    }

    /**
     * 计算平均值
     */
    private void calculateAverageValues(Map<String, Number> keyValueMap,
                                       Map<String, Integer> keyCounterMap,
                                       Map<String, Number> finalKeyValueMap) {
        for (Map.Entry<String, Number> entry : keyValueMap.entrySet()) {
            String key = entry.getKey();
            Number value = entry.getValue();
            Integer counter = keyCounterMap.get(key);

            if (counter != null && value != null && counter > 0) {
                finalKeyValueMap.put(key, divideAggregateNumber(value, counter));
            } else {
                finalKeyValueMap.put(key, null);
            }
        }
    }

    private static Number normalizeAggregateNumber(Number value) {
        if (!(value instanceof Decimal128 decimal128)) {
            return value;
        }
        BigDecimal decimal = decimal128.bigDecimalValue();
        try {
            return decimal.toBigIntegerExact();
        } catch (ArithmeticException nonInteger) {
            return decimal;
        }
    }

    private static Number addAggregateNumbers(Number left, Number right) {
        if (left instanceof Double || right instanceof Double || left instanceof Float || right instanceof Float) {
            return NumberUtils.addNumbers(left, right);
        }
        if (left instanceof BigDecimal || right instanceof BigDecimal) {
            return asBigDecimal(left).add(asBigDecimal(right));
        }
        if (left instanceof BigInteger || right instanceof BigInteger) {
            return asBigInteger(left).add(asBigInteger(right));
        }
        return NumberUtils.addNumbers(left, right);
    }

    private static Number divideAggregateNumber(Number value, int divisor) {
        if (value instanceof Double || value instanceof Float) {
            return NumberUtils.divideNumbers(value, divisor);
        }
        if (value instanceof BigDecimal decimal) {
            return decimal.divide(BigDecimal.valueOf(divisor), MathContext.DECIMAL128);
        }
        if (value instanceof BigInteger integer) {
            return integer.divide(BigInteger.valueOf(divisor));
        }
        return NumberUtils.divideNumbers(value, divisor);
    }

    private static BigDecimal asBigDecimal(Number value) {
        return value instanceof BigDecimal decimal ? decimal : new BigDecimal(value.toString());
    }

    private static BigInteger asBigInteger(Number value) {
        return value instanceof BigInteger integer ? integer : new BigInteger(value.toString());
    }

    private class MetricsTracker {
        private final Map<String, MetricConfig> metricConfigs = new HashMap<>();

        public MetricsTracker() {
            // 配置需要追踪的指标
            metricConfigs.put(MetricCons.SS.VS.F_INPUT_QPS, new MetricConfig(null, null, MetricCons.SS.VS.F_MAX_INPUT_QPS));
            metricConfigs.put(MetricCons.SS.VS.F_OUTPUT_QPS, new MetricConfig(null, null, MetricCons.SS.VS.F_MAX_OUTPUT_QPS));
            metricConfigs.put(MetricCons.SS.VS.F_INPUT_SIZE_QPS, new MetricConfig(null, null, MetricCons.SS.VS.F_MAX_INPUT_SIZE_QPS));
            metricConfigs.put(MetricCons.SS.VS.F_OUTPUT_SIZE_QPS, new MetricConfig(null, null, MetricCons.SS.VS.F_MAX_OUTPUT_SIZE_QPS));
            MetricConfig estimatedInConfig = new MetricConfig(null, null, MetricCons.SS.VS.F_MAX_ESTIMATED_INPUT_BYTES_RATE, true);
            MetricConfig estimatedOutConfig = new MetricConfig(null, null, MetricCons.SS.VS.F_MAX_ESTIMATED_OUTPUT_BYTES_RATE, true);
            metricConfigs.put(MetricCons.SS.VS.F_ESTIMATED_INPUT_BYTES_RATE, estimatedInConfig);
            metricConfigs.put(MetricCons.SS.VS.F_ESTIMATED_OUTPUT_BYTES_RATE, estimatedOutConfig);
            metricConfigs.put(MetricCons.SS.VS.F_MAX_ESTIMATED_INPUT_BYTES_RATE, estimatedInConfig);
            metricConfigs.put(MetricCons.SS.VS.F_MAX_ESTIMATED_OUTPUT_BYTES_RATE, estimatedOutConfig);
            metricConfigs.put(MetricCons.SS.VS.REPLICATE_LAG, new MetricConfig(MetricCons.SS.VS.F_95TH_REPLICATE_LAG,MetricCons.SS.VS.F_99TH_REPLICATE_LAG, null));
        }

        public void processMetric(String key, Number value, boolean isMinuteGranularity,
                                 Map<String, TDigest> keyDigestMap) {
            MetricConfig config = metricConfigs.get(key);
            if (config == null || value == null) {
                return;
            }

            // 更新最大值
            if (config.maxKey != null && (!config.hasValue || compareNumbers(value, config.maxValue) > 0)) {
                config.maxValue = value;
                config.hasValue = true;
            }

            if(StringUtils.isBlank(config.digest95thKey) && StringUtils.isBlank(config.digest99thKey)) {
                return;
            }

            // 更新分位数 digest
            if (isMinuteGranularity) {
                config.digest95th.add(value.doubleValue());
                config.digest99th.add(value.doubleValue());
            } else if (keyDigestMap != null) {
                TDigest digest95 = keyDigestMap.get(config.digest95thKey);
                TDigest digest99 = keyDigestMap.get(config.digest99thKey);
                if (digest95 != null) {
                    config.digest95th.add(digest95);
                }
                if (digest99 != null) {
                    config.digest99th.add(digest99);
                }
            }
        }

        public void addMaxValues(Map<String, Number> resultMap) {
            for (MetricConfig config : new LinkedHashSet<>(metricConfigs.values())) {
                if (config.maxKey != null) {
                    if (config.omitWhenAbsent && !config.hasValue) {
                        continue;
                    }
                    resultMap.put(config.maxKey, config.maxValue);
                }
            }
        }

        public void saveDigestBytes(Map<String, byte[]> digestBytesMap) {
            for (MetricConfig config : metricConfigs.values()) {
                if(StringUtils.isBlank(config.digest95thKey) && StringUtils.isBlank(config.digest99thKey)) {
                    continue;
                }
                digestBytesMap.put(config.digest95thKey, getDigestBytes(config.digest95th));
                digestBytesMap.put(config.digest99thKey, getDigestBytes(config.digest99th));
            }
        }
    }

    public class MetricConfig {
        final String digest95thKey;
        final String digest99thKey;
        final String maxKey;
        final boolean omitWhenAbsent;
        final TDigest digest95th;
        final TDigest digest99th;
        Number maxValue;
        boolean hasValue;

        MetricConfig(String digest95thKey, String digest99thKey, String maxKey) {
            this(digest95thKey, digest99thKey, maxKey, false);
        }

        MetricConfig(String digest95thKey, String digest99thKey, String maxKey, boolean omitWhenAbsent) {
            this.digest95thKey = digest95thKey;
            this.digest99thKey = digest99thKey;
            this.maxKey = maxKey;
            this.omitWhenAbsent = omitWhenAbsent;
            this.digest95th = TDigest.createMergingDigest(100);
            this.digest99th = TDigest.createMergingDigest(100);
            this.maxValue = omitWhenAbsent ? null : 0;
            this.hasValue = false;
        }
    }


    private int compareNumbers(Number a, Number b) {
        if (a == null && b == null) return 0;
        if (a == null) return -1;
        if (b == null) return 1;

        return Double.compare(a.doubleValue(), b.doubleValue());
    }

    private byte[] getDigestBytes(TDigest digest) {
        ByteBuffer buffer = ByteBuffer.allocate(digest.byteSize());
        digest.asSmallBytes(buffer);
        return buffer.array();
    }

    private Map<Date,Map<String,TDigest>> getDigestMap() {
        Map<Date,Map<String,TDigest>> digestMap = new HashMap<>();
        if(CollectionUtils.isEmpty(digest)) {
            return digestMap;
        }
        for(TDigestEntity digestEntity : digest) {
            digestEntity.getDigest().forEach((key, value) -> {
                Map<String,TDigest> keyDigestMap = digestMap.computeIfAbsent(digestEntity.getDate(), k -> new HashMap<>());
                ByteBuffer buffer = ByteBuffer.wrap(value);
                MergingDigest digest = MergingDigest.fromBytes(buffer);
                keyDigestMap.put(key, digest);
            });
        }
        return digestMap;
    }
}
