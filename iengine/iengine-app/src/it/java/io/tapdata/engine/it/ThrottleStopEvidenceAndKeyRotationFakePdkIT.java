package io.tapdata.engine.it;

import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.AgentThrottleSignature;
import com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto;
import com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.flow.engine.V2.throttle.AgentMemoryBudgetPool;
import io.tapdata.flow.engine.V2.throttle.TaskRunKey;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntime;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry;
import io.tapdata.observable.metric.throttle.MonotonicClock;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-15.4 {@link TaskThrottleRuntime#shutdownAndBuildStopEvidence} 关停、租约回收与证据完整性，以及
 * {@link TaskThrottleRuntimeRegistry#rotateKeyPair()} 密钥轮换签名、确认清理与磁盘 POSIX {@code rw-------} 权限契约（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#210} 2 条 Fake-PDK 用例：
 * {@code ENG-15.4-01}、{@code ENG-15.4-02}。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.CARRIER_FAKE_PDK)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-15.4 停机证据构造、租约回收与 Ed25519 密钥轮换落盘权限（Fake-PDK）")
class ThrottleStopEvidenceAndKeyRotationFakePdkIT {

    @TempDir
    Path tempWorkDir;

    @AfterEach
    void restoreDefaultRegistry() {
        TaskThrottleRuntimeRegistry.setInstanceForTest(new TaskThrottleRuntimeRegistry());
    }

    @Test
    @DisplayName("ENG-15.4-01 shutdownAndBuildStopEvidence 关停、回收全部在途租约唤醒背压等待者并生成完整证据")
    void eng15_4_01_shutdownAndBuildStopEvidenceReclaimsLeasesWakesWaitersAndBuildsFullEvidence() throws Exception {
        // 构造极小内存池（单任务上限 512B），让第 2 个并发 admit 进入背压等待，验证 shutdown 立即唤醒并回收全部在途租约
        AgentMemoryBudgetPool smallPool = new AgentMemoryBudgetPool(2_048L, 512L, 256L, 0L, MonotonicClock.SYSTEM);
        TaskThrottleRuntimeRegistry registry = new TaskThrottleRuntimeRegistry(smallPool, MonotonicClock.SYSTEM);
        registry.setAgentId("agent-154-01");

        String taskId = new ObjectId().toHexString();
        Map<ThrottlePhase, ThrottlePhaseLimit> phases = new EnumMap<>(ThrottlePhase.class);
        phases.put(ThrottlePhase.FULL, ThrottlePhaseLimit.builder()
                .enabled(true)
                .eventsPerSec(10_000L)
                .bytesPerSec(10_000_000L)
                .build());
        TaskThrottlePolicyDto policy = TaskThrottlePolicyDto.builder()
                .tenantId("tenant-alpha")
                .taskKind("migrate")
                .taskId(taskId)
                .desiredVersion(1L)
                .phases(phases)
                .build();

        TaskRunKey runKey = new TaskRunKey("tenant-alpha", "migrate", taskId, 7L);
        TaskThrottleRuntime runtime = registry.openRuntime(runKey, policy, true);

        // 第 1 批占满单任务 in-flight 预算且不释放
        TapRecordEvent bigEvent = TapInsertRecordEvent.create()
                .init().table("orders")
                .after(Map.of("id", 1, "blob", "x".repeat(400)));
        TaskThrottleRuntime.AdmitOutcome first = runtime.admitSourceBatch(
                "src-1", "ep-1", ThrottlePhase.FULL, List.of(bigEvent),
                e -> "orders", () -> false, slice -> { /* 故意保持租约在途 */ });
        assertEquals(TaskThrottleRuntime.AdmitOutcome.ADMITTED, first);
        assertTrue(runtime.getInFlightBudget().snapshot().usedBytes() > 0L, "首批次在途字节预算必须 > 0");
        assertTrue(runtime.getInFlightBudget().snapshot().usedBatches() >= 1, "首批次在途租约数必须 >= 1");

        // 第 2 批进入背压阻塞等待
        CountDownLatch waiterStarted = new CountDownLatch(1);
        AtomicReference<TaskThrottleRuntime.AdmitOutcome> waiterOutcome = new AtomicReference<>();
        CompletableFuture<Void> waiterFuture = CompletableFuture.runAsync(() -> {
            waiterStarted.countDown();
            TaskThrottleRuntime.AdmitOutcome out = runtime.admitSourceBatch(
                    "src-1", "ep-1", ThrottlePhase.FULL, List.of(bigEvent),
                    e -> "orders", () -> false, slice -> { });
            waiterOutcome.set(out);
        });
        assertTrue(waiterStarted.await(5, TimeUnit.SECONDS));

        // 执行 shutdownAndBuildStopEvidence（测试默认 note 与全部精确字段）
        TaskThrottleStopEvidenceDto evidence = runtime.shutdownAndBuildStopEvidence("agent-154-01", true, null);

        // 等待背压线程被唤醒退出（不得挂死）
        waiterFuture.get(5, TimeUnit.SECONDS);
        assertEquals(TaskThrottleRuntime.AdmitOutcome.FENCED_OR_STOPPED, waiterOutcome.get(),
                "shutdownAndBuildStopEvidence 必须唤醒背压等待线程并返回 FENCED_OR_STOPPED");

        assertTrue(runtime.isClosed(), "调用后 closed 必须为 true");
        assertEquals(0L, runtime.getInFlightBudget().snapshot().usedBytes(),
                "invalidateAndReclaimAll() 必须回收全部在途字节租约");
        assertEquals(0, runtime.getInFlightBudget().snapshot().usedBatches(),
                "invalidateAndReclaimAll() 必须回收全部在途批次租约");

        assertNotNull(evidence);
        assertEquals("tenant-alpha", evidence.getTenantId());
        assertEquals("migrate", evidence.getTaskKind());
        assertEquals(taskId, evidence.getTaskId());
        assertEquals("agent-154-01", evidence.getOldAgentId());
        assertEquals(7L, evidence.getOldRunEpoch());
        assertEquals(TaskThrottleStopEvidenceDto.SOURCE_AGENT_GRACEFUL_STOP, evidence.getSource());
        assertNotNull(evidence.getEvidenceRef());
        assertTrue(evidence.getEvidenceRef().startsWith(runKey.toString() + "#"),
                "evidenceRef 必须以 runKey# 为前缀，实际=" + evidence.getEvidenceRef());
        assertEquals("agent:agent-154-01", evidence.getSubmittedBy());
        assertTrue(evidence.isWriteSettled());
        assertFalse(evidence.isProcessExited());
        assertEquals("Agent closed task runtime cleanly", evidence.getNote(), "null note 必须回退默认文案");
    }

    @Test
    @DisplayName("ENG-15.4-02 rotateKeyPair 密钥轮换签名、POSIX rw------- 落盘与 acknowledgeCapabilitiesRegistered 清理")
    void eng15_4_02_rotateKeyPairSignsWithOldKeyRestrictsPosixPermissionsAndClearsOnAck() throws Exception {
        TaskThrottleRuntimeRegistry registry = new TaskThrottleRuntimeRegistry(
                new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
        registry.configurePersistence("agent-rot-02", tempWorkDir);

        Path idFile = tempWorkDir.resolve(".tapdata-throttle").resolve("agent-rot-02").resolve("agent-identity.properties");
        assertTrue(Files.isRegularFile(idFile), "configurePersistence 必须持久化初始 agent-identity.properties");

        AgentThrottleCapabilities initialCaps = registry.buildCapabilities();
        String oldPub = initialCaps.getPublicKey();
        assertNotNull(oldPub);
        assertNull(initialCaps.getPreviousKeyRotationSignature(), "初始密钥不应带轮换签名");

        // 1. 执行密钥轮换
        String newPub = registry.rotateKeyPair();
        assertNotNull(newPub);
        assertNotEquals(oldPub, newPub, "rotateKeyPair 必须生成全新 Ed25519 公钥");

        AgentThrottleCapabilities rotatedCaps = registry.buildCapabilities();
        assertEquals(newPub, rotatedCaps.getPublicKey());
        String rotSig = rotatedCaps.getPreviousKeyRotationSignature();
        assertNotNull(rotSig, "轮换后 capabilities 必须携带 previousKeyRotationSignature");

        // 使用旧公钥精确验签轮换载荷 ROTATE|agentId|oldPub|newPub
        String expectedRotPayload = AgentThrottleSignature.keyRotationPayload("agent-rot-02", oldPub, newPub);
        assertTrue(AgentThrottleSignature.verify(oldPub, expectedRotPayload, rotSig),
                "previousKeyRotationSignature 必须能用旧公钥通过 Ed25519 验签");
        assertFalse(AgentThrottleSignature.verify(newPub, expectedRotPayload, rotSig),
                "轮换签名只能由旧私钥签发，不能用新公钥通过");

        // 校验 agent-identity.properties 磁盘权限为 rw------- 且包含 previousPublicKey / pendingRotationSignature
        Set<PosixFilePermission> perms = Files.getPosixFilePermissions(idFile);
        assertEquals(PosixFilePermissions.fromString("rw-------"), perms,
                "agent-identity.properties 权限必须收紧为 rw-------，实际=" + PosixFilePermissions.toString(perms));

        Properties persistedBeforeAck = loadProps(idFile);
        assertEquals(newPub, persistedBeforeAck.getProperty("publicKey"));
        assertEquals(oldPub, persistedBeforeAck.getProperty("previousPublicKey"));
        assertEquals(rotSig, persistedBeforeAck.getProperty("pendingRotationSignature"));

        // 2. 非匹配公钥调用 acknowledgeCapabilitiesRegistered 不得误清
        registry.acknowledgeCapabilitiesRegistered(oldPub);
        assertEquals(rotSig, registry.buildCapabilities().getPreviousKeyRotationSignature(),
                "旧公钥 ack 不得清除待确认的新密钥轮换签名");

        // 3. 新公钥调用 acknowledgeCapabilitiesRegistered 后清除轮换签名与 previousPublicKey 并重落盘
        registry.acknowledgeCapabilitiesRegistered(newPub);
        assertNull(registry.buildCapabilities().getPreviousKeyRotationSignature(),
                "新公钥 ack 后必须清除 previousKeyRotationSignature");

        Properties persistedAfterAck = loadProps(idFile);
        assertEquals(newPub, persistedAfterAck.getProperty("publicKey"));
        assertNull(persistedAfterAck.getProperty("previousPublicKey"), "ack 后磁盘必须清除 previousPublicKey");
        assertNull(persistedAfterAck.getProperty("pendingRotationSignature"), "ack 后磁盘必须清除 pendingRotationSignature");
        assertEquals(PosixFilePermissions.fromString("rw-------"), Files.getPosixFilePermissions(idFile),
                "重落盘后权限仍必须保持 rw-------");
    }

    private static Properties loadProps(Path file) throws Exception {
        Properties props = new Properties();
        try (InputStream in = Files.newInputStream(file)) {
            props.load(in);
        }
        return props;
    }
}
