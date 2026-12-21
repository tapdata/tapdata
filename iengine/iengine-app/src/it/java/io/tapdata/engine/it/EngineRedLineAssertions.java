package io.tapdata.engine.it;

import io.tapdata.engine.it.mock.MockTM;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 固化总蓝图第五节 12 条高危“静默降级 / 假通过”防假绿红线断言库。
 *
 * <p>开发编写引擎专项 IT 时直接调用本类断言，将“旁路查物理表/列序/日志/里程碑序列”变为默认行为，
 * 杜绝仅看 {@code status=running/complete} 造成的假绿。</p>
 */
public final class EngineRedLineAssertions {

    public static final String EXACTLY_ONCE_CACHE_TABLE = "_TAP_EXACTLY_ONCE_CACHE";

    private EngineRedLineAssertions() {
    }

    /** 红线 #1/#2：旁路查目标库 {@code INFORMATION_SCHEMA} 断言 DDL 列变更已物理生效。 */
    public static void assertDdlColumnApplied(
            DirectDbVerifiers.DirectJdbcVerifier targetVerifier,
            String table,
            String expectedColumn,
            String expectedTypeSubstring,
            Duration timeout) {
        ItAwait.awaitNoThrow(timeout, Duration.ofMillis(300), () -> {
            try {
                Map<String, String> types = targetVerifier.columnTypes(table);
                String actualType = findCaseInsensitive(types, expectedColumn);
                assertNotNull(actualType, "目标表 " + table + " 缺少 DDL 列 " + expectedColumn + "，当前列=" + types);
                if (expectedTypeSubstring != null && !expectedTypeSubstring.isBlank()) {
                    assertTrue(actualType.toLowerCase(Locale.ROOT).contains(expectedTypeSubstring.toLowerCase(Locale.ROOT)),
                            "目标列 " + expectedColumn + " 类型不符，预期包含 " + expectedTypeSubstring + "，实际=" + actualType);
                }
            } catch (SQLException e) {
                throw new AssertionError("查询目标表结构失败: " + e.getMessage(), e);
            }
        }, "等待 DDL 列 " + expectedColumn + " 在目标表 " + table + " 生效");
    }

    /** 红线 #1/#2：旁路查目标库断言列已被删除（或未被添加）。 */
    public static void assertColumnAbsent(
            DirectDbVerifiers.DirectJdbcVerifier targetVerifier, String table, String columnName) throws SQLException {
        Map<String, String> types = targetVerifier.columnTypes(table);
        String found = findCaseInsensitive(types, columnName);
        assertTrue(found == null, "目标表 " + table + " 不应存在列 " + columnName + "，实际类型=" + found);
    }

    /** 红线 #2：断言目标物理表仍然存在（如 {@code TapDropTableEvent} 硬编码忽略守卫）。 */
    public static void assertTableStillExists(
            DirectDbVerifiers.DirectJdbcVerifier targetVerifier, String table) throws SQLException {
        assertTrue(targetVerifier.tableExists(table), "目标表 " + table + " 不应被物理删除");
    }

    /** 红线 #3：同时断言 {@code exactly-once} 启用 info 日志与目标物理缓存表 {@code _TAP_EXACTLY_ONCE_CACHE} 存在。 */
    public static void assertExactlyOnceEnabled(
            LogCapture logs, DirectDbVerifiers.DirectJdbcVerifier targetVerifier) throws SQLException {
        assertTrue(logs.contains("INFO", "Exactly once write has been enabled"),
                "未捕获到 exactly-once 启用 INFO 日志，可能已静默降级关闭");
        assertTrue(targetVerifier.tableExists(EXACTLY_ONCE_CACHE_TABLE),
                "目标库缺少物理缓存表 " + EXACTLY_ONCE_CACHE_TABLE + "，exactly-once 未真正生效");
    }

    /** 红线 #4/#6：断言运行中引擎节点真实实例化类型（防分片读回落普通读或节点路由错误）。 */
    public static void assertNodeRuntimeClass(String taskId, String nodeId, String expectedSimpleClassName) {
        String actual = TaskNodeInspector.awaitNodeClassSimpleName(taskId, nodeId, 30);
        assertEquals(expectedSimpleClassName, actual,
                "节点 " + nodeId + " 实际运行类不符（可能发生静默降级），预期=" + expectedSimpleClassName + "，实际=" + actual);
    }

    /** 红线 #8：断言优雅停止期间无非预期 {@code ERROR} 日志，防止 {@code STOP_GRACEFUL} 掩盖真实异常。 */
    public static void assertNoUnexpectedErrors(LogCapture logs) {
        logs.assertNoErrors();
    }

    /** 红线 #9：断言 {@code MockTM} 捕获到的 {@code syncProgress} 快照数量较先前有增长（位点确实前移）。 */
    public static void assertStreamOffsetAdvanced(MockTM mockTM, String taskId, int previousSnapshotCount) {
        List<Map<String, Object>> history = mockTM.getSyncProgressHistory(taskId);
        assertTrue(history.size() > previousSnapshotCount,
                "任务 " + taskId + " syncProgress 快照未推进，历史数=" + history.size() + " <= " + previousSnapshotCount);
    }

    /** 红线 #10：审计纯增量任务全生命周期里程碑快照序列，断言 0 次闪现 {@code SNAPSHOT=RUNNING} 鬼影。 */
    public static void assertPureCdcNoSnapshotGhost(MockTM mockTM, String taskId) {
        List<Map<String, Object>> snapshots = mockTM.getMilestoneSnapshots(taskId);
        assertFalse(snapshots.isEmpty(), "未捕获到任务 " + taskId + " 的任何里程碑快照");
        for (Map<String, Object> snap : snapshots) {
            Object milestoneObj = snap.get("SNAPSHOT");
            if (milestoneObj instanceof Map<?, ?> m) {
                Object status = m.get("status");
                assertFalse("RUNNING".equals(String.valueOf(status)),
                        "纯增量任务里程碑中非法出现 SNAPSHOT=RUNNING 鬼影: " + snap);
            }
        }
    }

    /** 红线 #11：断言预置哨兵行在纯增量或无重置重启后完好存活（防 {@code dropTable/removeData} 误删）。 */
    public static void assertSentinelRowIntact(
            DirectDbVerifiers.DirectJdbcVerifier targetVerifier, String table, String pkCol, Object sentinelPk)
            throws SQLException {
        Map<String, Object> row = targetVerifier.queryRowByPk(table, pkCol, sentinelPk);
        assertNotNull(row, "哨兵行 " + pkCol + "=" + sentinelPk + " 在表 " + table + " 中被误删！");
    }

    /** 物理列序契约断言（覆盖 TAP-11390 / TAP-13251）。 */
    public static void assertPhysicalColumnOrder(
            DirectDbVerifiers.DirectJdbcVerifier targetVerifier, String table, List<String> expectedColumns)
            throws SQLException {
        List<String> actual = targetVerifier.columnOrder(table);
        List<String> actualLower = actual.stream().map(s -> s.toLowerCase(Locale.ROOT)).toList();
        List<String> expectedLower = expectedColumns.stream().map(s -> s.toLowerCase(Locale.ROOT)).toList();
        assertEquals(expectedLower, actualLower, "表 " + table + " 物理列序不匹配，实际=" + actual);
    }

    private static String findCaseInsensitive(Map<String, String> map, String key) {
        for (Map.Entry<String, String> e : map.entrySet()) {
            if (e.getKey() != null && e.getKey().equalsIgnoreCase(key)) {
                return e.getValue();
            }
        }
        return null;
    }
}
