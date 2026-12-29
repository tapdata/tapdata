package io.tapdata.engine.it;

import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 零外库硬化验收 {@link MultiEngineClusterHarness} 多引擎与多 TM 高可用底座：
 * <ol>
 *   <li>双引擎真隔离（Hazelcast 单成员 {@code hzMembers == 1} 且 UUID 互异）+ 活体 {@code TcpResetProxy} 网络分区与恢复 + 宕机幸存；</li>
 *   <li>严格 {@code SingletonLock} 同 {@code process_id} 防双启拦截（新重复进程失败退出，原活体不受影响）；</li>
 *   <li>双 {@code MockTM} 共享存储切主（主 TM 停机后引擎自动无缝切主备 TM 并持续上报心跳）。</li>
 * </ol>
 */
@EngineFakePdk
class MultiEngineClusterHarnessIT {

    @Test
    @DisplayName("双引擎真隔离（Hazelcast 单成员校验）+ TcpResetProxy 活体断网恢复 + 严格 SingletonLock 防双启")
    void shouldEnforceHazelcastIsolationNetworkPartitionAndStrictSingletonLock() throws Exception {
        try (MultiEngineClusterHarness cluster = MultiEngineClusterHarness.startTwoEngines()) {
            // 1. 强校验 Hazelcast 独立单成员（绝非同机自动组网）
            assertEquals(1, cluster.engineA().hazelcastMemberCount());
            assertEquals(1, cluster.engineB().hazelcastMemberCount());
            assertNotEquals(cluster.engineA().hazelcastUuid(), cluster.engineB().hazelcastUuid());
            assertNotEquals(cluster.engineA().workDir(), cluster.engineB().workDir());

            // 2. 活体网络分区与恢复（通过 TcpResetProxy 断开 Engine-A 链路后恢复）
            cluster.engineA().network().disconnect();
            long pingAfterCut = cluster.latestHeartbeatMillis("engine-it-a");
            cluster.engineA().network().reconnect();
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(500),
                    () -> cluster.latestHeartbeatMillis("engine-it-a") > pingAfterCut,
                    "恢复网络后 Engine-A 应自动恢复心跳上报");

            // 3. 严格 SingletonLock 防双启：用与活体 Engine-B 相同的 process_id 再启重复进程应被拒绝退出
            cluster.tm().enableStrictSingletonLock(30_000L);
            MultiEngineClusterHarness.EngineNodeHandle duplicateB = cluster.launchDuplicateEngine("engine-it-b");
            int dupExit = duplicateB.awaitExit(Duration.ofSeconds(45));
            assertNotEquals(0, dupExit, "同 process_id 重复引擎应被严格 SingletonLock 拦截异常退出");
            assertTrue(cluster.engineB().isAlive(), "原活体 Engine-B 不应受重复启动尝试影响");

            // 4. 强杀 Engine-A 后 Engine-B 心跳持续前移
            long pingBBeforeKill = cluster.latestHeartbeatMillis("engine-it-b");
            cluster.engineA().killForcibly();
            assertFalse(cluster.engineA().isAlive());
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(500),
                    () -> cluster.latestHeartbeatMillis("engine-it-b") > pingBBeforeKill,
                    "Engine-A 强杀后 Engine-B 应持续刷新心跳");
        }
    }

    @Test
    @DisplayName("双 MockTM 高可用切主：停掉 tmA 后引擎自动切主 tmB 持续上报心跳")
    void shouldFailoverEngineFromStoppedPrimaryMockTmToSecondaryMockTm() throws Exception {
        try (MultiEngineClusterHarness cluster = MultiEngineClusterHarness.startWithDualMockTm("engine-it-failover")) {
            long hbBeforeStop = cluster.latestHeartbeatMillis("engine-it-failover");
            assertTrue(hbBeforeStop > 0, "引擎应先通过双地址列表上线并上报心跳");

            // 停掉主 MockTM（tmA）模拟主 TM 宕机
            cluster.primaryTm().stop();

            // 断言引擎自动将 HTTP 轮换至 tmB 并持续上报更新的心跳时间戳
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(500),
                    () -> cluster.latestHeartbeatMillis("engine-it-failover") > hbBeforeStop,
                    "主 MockTM 停机后，引擎应自动切主至备 MockTM 并持续刷新心跳");
        }
    }
}
