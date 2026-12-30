package io.tapdata.engine.it;

import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-16.6 {@link HeartbeatWatchdog} 启用门控矩阵、全量期 {@code invalidUnits} 防误报契约、
 * {@code fingerprint} 仅哈希位点与 {@link HeartbeatWatchdog.Detector} 防伪刷新检测（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#216} 2 条 Fake-PDK 用例：
 * {@code ENG-16.6-01}、{@code ENG-16.6-02}。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.CARRIER_FAKE_PDK)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-16.6 HeartbeatWatchdog 门控矩阵、fingerprint 与防伪刷新检测（Fake-PDK）")
class HeartbeatWatchdogContractFakePdkIT {

    /**
     * 独立预计算的标准 SHA-256 测试向量（防止仅凭 64 位长度掩盖摘要算法漂移，MINOR 5）：
     * - {@code JsonUtil.parseJson}（Gson）将 JSON 数值解析为 Double，再经 Jackson 规范化为 {@code {"lsn":100.0}}；
     * - 字符串位点直接规范化为 {@code "fixed-lsn-100"}。
     */
    private static final String KNOWN_SHA256_LSN_100_OBJ =
            "ddd422b1ba3aea962ba812da4c7940b03ca1ea1e0dde24792e7b31f83b765ba5";
    private static final String KNOWN_SHA256_STR_OFFSET =
            "1c4ddf49cf9e1602b9159fada072cdc3ad10d5f9c51dbdba3c3a2d5c5909fee9";

    @Test
    @DisplayName("ENG-16.6-01 HeartbeatWatchdog#enabled 全门控条件与全量期 invalidUnits 防误报契约")
    void eng16_6_01_enabledGatingMatrixAndInitialSyncInvalidUnitsNoFalsePositive() {
        // 1. 合法 sync / migrate 任务启用返回 true
        TaskDto validSync = validWatchdogTask(TaskDto.SYNC_TYPE_SYNC);
        TaskDto validMigrate = validWatchdogTask(TaskDto.SYNC_TYPE_MIGRATE);
        assertTrue(HeartbeatWatchdog.enabled(validSync));
        assertTrue(HeartbeatWatchdog.enabled(validMigrate));

        // 2. 负向门控全矩阵：任一条件不满足均返回 false
        TaskDto testTask = validWatchdogTask(TaskDto.SYNC_TYPE_TEST_RUN);
        assertFalse(HeartbeatWatchdog.enabled(testTask), "测试任务必须返回 false");

        TaskDto previewTask = validWatchdogTask(TaskDto.SYNC_TYPE_SYNC);
        previewTask.setPreview(true);
        assertFalse(HeartbeatWatchdog.enabled(previewTask), "预览任务必须返回 false");

        TaskDto shareCdcTask = validWatchdogTask(TaskDto.SYNC_TYPE_SYNC);
        shareCdcTask.setShareCdcEnable(true);
        assertFalse(HeartbeatWatchdog.enabled(shareCdcTask), "启用共享增量时必须返回 false");

        TaskDto shareCacheTask = validWatchdogTask(TaskDto.SYNC_TYPE_SYNC);
        shareCacheTask.getAttrs().put(TaskDto.ATTRS_USED_SHARE_CACHE, true);
        assertFalse(HeartbeatWatchdog.enabled(shareCacheTask), "启用共享缓存时必须返回 false");

        TaskDto logCollectorTask = validWatchdogTask(TaskDto.SYNC_TYPE_LOG_COLLECTOR);
        assertFalse(HeartbeatWatchdog.enabled(logCollectorTask), "非 sync/migrate syncType 必须返回 false");

        TaskDto shortTimeout = validWatchdogTask(TaskDto.SYNC_TYPE_SYNC);
        shortTimeout.getAttrs().put(HeartbeatWatchdog.CONFIG, Map.of(
                "enabled", true, "units", List.of("src,tgt"), "timeoutMs", 59_999L, "graceMs", 15_000L));
        assertFalse(HeartbeatWatchdog.enabled(shortTimeout), "timeoutMs < 60000 必须返回 false");

        TaskDto shortGrace = validWatchdogTask(TaskDto.SYNC_TYPE_SYNC);
        shortGrace.getAttrs().put(HeartbeatWatchdog.CONFIG, Map.of(
                "enabled", true, "units", List.of("src,tgt"), "timeoutMs", 60_000L, "graceMs", 14_999L));
        assertFalse(HeartbeatWatchdog.enabled(shortGrace), "graceMs < 15000 必须返回 false");

        TaskDto emptyUnits = validWatchdogTask(TaskDto.SYNC_TYPE_SYNC);
        emptyUnits.getAttrs().put(HeartbeatWatchdog.CONFIG, Map.of(
                "enabled", true, "units", List.of(), "timeoutMs", 60_000L, "graceMs", 15_000L));
        assertFalse(HeartbeatWatchdog.enabled(emptyUnits), "units 为空时必须返回 false");

        // 3. 全量阶段尚无任一有效 CDC checkpoint 时，invalidUnits 必须返回空集，绝不误报 CONFIG_INVALID
        TaskDto multiUnitTask = validWatchdogTask(TaskDto.SYNC_TYPE_SYNC);
        multiUnitTask.getAttrs().put(HeartbeatWatchdog.CONFIG, Map.of(
                "enabled", true, "units", List.of("edge-a", "edge-missing"), "timeoutMs", 60_000L, "graceMs", 15_000L));

        Map<String, Object> initialSyncProgress = Map.of(
                "edge-a", "{\"syncStage\":\"INITIAL_SYNC\",\"batchOffsetObj\":{\"t1\":{\"batch_read_connector_status\":\"RUNNING\"}}}");
        assertTrue(HeartbeatWatchdog.invalidUnits(multiUnitTask, initialSyncProgress).isEmpty(),
                "全量阶段尚无有效 CDC checkpoint 时 invalidUnits 必须为空集不误报 CONFIG_INVALID");
        assertTrue(HeartbeatWatchdog.invalidUnits(multiUnitTask, Map.of()).isEmpty(),
                "空 progress map 时 invalidUnits 必须为空集");

        // 对照：进入 CDC 且存在有效 CDC checkpoint 后，未出现的配置单元精准报为 invalidUnits
        Map<String, Object> cdcProgress = Map.of(
                "edge-a", "{\"syncStage\":\"CDC\",\"streamOffset\":\"lsn_10\"}");
        assertEquals(Set.of("edge-missing"), HeartbeatWatchdog.invalidUnits(multiUnitTask, cdcProgress),
                "进入 CDC 后缺失的配置单元必须被精准检出为 invalidUnits");
    }

    @Test
    @DisplayName("ENG-16.6-02 HeartbeatWatchdog#fingerprint 仅哈希位点与 Detector 防伪刷新 STALLED 检测")
    void eng16_6_02_fingerprintHashesOnlyOffsetAndDetectorCatchesPseudoRefreshStall() {
        // 1. fingerprint 仅对 syncStage=CDC 下的 streamOffset（缺失时兼容 offset）做 SHA-256，忽略时间戳等元数据
        String snap1 = "{\"syncStage\":\"CDC\",\"streamOffset\":{\"lsn\":100},\"eventTime\":1000,\"sourceTime\":1001}";
        String snap2SameOffsetNewTime = "{\"syncStage\":\"CDC\",\"streamOffset\":{\"lsn\":100},\"eventTime\":999999,\"sourceTime\":999999}";
        String snap3Advanced = "{\"syncStage\":\"CDC\",\"streamOffset\":{\"lsn\":101},\"eventTime\":1000}";
        String snap4LegacyOffset = "{\"syncStage\":\"CDC\",\"offset\":{\"lsn\":100},\"eventTime\":5555}";
        String snap5Initial = "{\"syncStage\":\"INITIAL_SYNC\",\"streamOffset\":{\"lsn\":100}}";

        String fp1 = HeartbeatWatchdog.fingerprint(snap1);
        String fp2 = HeartbeatWatchdog.fingerprint(snap2SameOffsetNewTime);
        String fp3 = HeartbeatWatchdog.fingerprint(snap3Advanced);
        String fp4 = HeartbeatWatchdog.fingerprint(snap4LegacyOffset);

        assertNotNull(fp1);
        assertEquals(64, fp1.length(), "fingerprint 必须为 SHA-256 64 位十六进制串");
        assertEquals(KNOWN_SHA256_LSN_100_OBJ, fp1,
                "固定对象输入 {\"lsn\":100}（Gson->Jackson 规范化为 {\"lsn\":100.0}）的 fingerprint 必须与标准 SHA-256 摘要值完全一致");
        assertEquals(KNOWN_SHA256_STR_OFFSET,
                HeartbeatWatchdog.fingerprint("{\"syncStage\":\"CDC\",\"streamOffset\":\"fixed-lsn-100\",\"eventTime\":42}"),
                "固定字符串输入 \"fixed-lsn-100\" 的 fingerprint 必须与标准 SHA-256 摘要值完全一致");
        assertEquals(fp1, fp2, "相同 streamOffset 仅刷新时间戳时 fingerprint 必须完全相同");
        assertEquals(fp1, fp4, "streamOffset 缺失时必须兼容回退到 legacy offset 字段并产出相同指纹");
        assertNotEquals(fp1, fp3, "streamOffset 真实推进时 fingerprint 必须变化");
        assertNull(HeartbeatWatchdog.fingerprint(snap5Initial), "非 CDC 阶段快照 fingerprint 必须返回 null");

        // 2. Detector 单调时钟推进：经过 graceMs + timeoutMs 后，即便反复上报更新时间戳的伪刷新快照，仍精准检出 STALLED
        TaskDto task = validWatchdogTask(TaskDto.SYNC_TYPE_SYNC);
        long t0 = 1_000_000L;
        HeartbeatWatchdog.Detector detector = new HeartbeatWatchdog.Detector(t0);

        assertTrue(detector.inspect(task, Map.of("src,tgt", snap1), t0).isEmpty());
        assertTrue(detector.inspect(task, Map.of("src,tgt", snap2SameOffsetNewTime), t0 + 30_000L).isEmpty());
        assertTrue(detector.inspect(task, Map.of("src,tgt", snap2SameOffsetNewTime), t0 + 59_999L).isEmpty());
        Map<String, String> stuck = detector.inspect(task, Map.of("src,tgt", snap2SameOffsetNewTime), t0 + 75_000L);
        assertEquals(Map.of("src,tgt", fp1), stuck,
                "经过 graceMs+timeoutMs 后重复上报同位点伪刷新必须精准检出 STALLED");

        // 对照：一旦位点真正前移至 lsn=101，Detector 立即清除卡死并重算基线
        assertTrue(detector.inspect(task, Map.of("src,tgt", snap3Advanced), t0 + 76_000L).isEmpty(),
                "位点真实前移后必须立即解除 STALLED 状态");
    }

    private static TaskDto validWatchdogTask(String syncType) {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setSyncType(syncType);
        task.setAttrs(new HashMap<>(Map.of(
                HeartbeatWatchdog.CONFIG, new LinkedHashMap<>(Map.of(
                        "enabled", true,
                        "units", List.of("src,tgt"),
                        "timeoutMs", 60_000L,
                        "graceMs", 15_000L)))));
        return task;
    }
}
