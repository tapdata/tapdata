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
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-15.4 {@link TaskThrottleRuntime#shutdownAndBuildStopEvidence} 关停、租约回收与证据完整性，以及
 * {@link TaskThrottleRuntimeRegistry#rotateKeyPair()} 密钥轮换签名、确认清理与磁盘 POSIX {@code rw-------} 原子替换契约（Fake-PDK 零外库）。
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

    private TaskThrottleRuntimeRegistry originalGlobalRegistry;

    @BeforeEach
    void captureOriginalRegistry() {
        originalGlobalRegistry = TaskThrottleRuntimeRegistry.getInstance();
    }

    @AfterEach
    void restoreOriginalRegistry() {
        // 精确恢复进入测试前的原全局实例（绝不无条件 new 新实例污染全局状态，B15）
        if (originalGlobalRegistry != null && TaskThrottleRuntimeRegistry.getInstance() != originalGlobalRegistry) {
            TaskThrottleRuntimeRegistry.setInstanceForTest(originalGlobalRegistry);
        }
    }

    @Test
    @DisplayName("ENG-15.4-01 shutdownAndBuildStopEvidence 关停、回收全部在途租约唤醒背压等待者并生成完整证据")
    void eng15_4_01_shutdownAndBuildStopEvidenceReclaimsLeasesWakesWaitersAndBuildsFullEvidence() throws Exception {
        // 构造 maxBatches=1 的极小池，首批次即占满 1/1 租约上限，确保第 2 批并发 admit 100% 真实阻塞在背压等待态
        AgentMemoryBudgetPool smallPool = new AgentMemoryBudgetPool(4_096L, 100L, 1L, 0L, MonotonicClock.SYSTEM);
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

        // 第 2 批在专用单线程上进入背压阻塞，等待该线程实际进入 WAITING/TIMED_WAITING 后才执行 shutdown（消除竞态，B10/B14）
        CountDownLatch enteredTask = new CountDownLatch(1);
        AtomicReference<Thread> waiterThreadRef = new AtomicReference<>();
        ExecutorService waiterExec = Executors.newSingleThreadExecutor(r -> new Thread(r, "it-eng154-01-backpressure-waiter"));
        Future<TaskThrottleRuntime.AdmitOutcome> waiterFuture = null;
        try {
            waiterFuture = waiterExec.submit(() -> {
                waiterThreadRef.set(Thread.currentThread());
                enteredTask.countDown();
                return runtime.admitSourceBatch(
                        "src-1", "ep-1", ThrottlePhase.FULL, List.of(bigEvent),
                        e -> "orders", () -> false, slice -> { });
            });
            assertTrue(enteredTask.await(5, TimeUnit.SECONDS), "背压等待线程应已启动");
            Future<TaskThrottleRuntime.AdmitOutcome> checkFuture = waiterFuture;
            ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(20), () -> {
                Thread t = waiterThreadRef.get();
                if (t == null || checkFuture.isDone()) {
                    return false;
                }
                Thread.State st = t.getState();
                return st == Thread.State.WAITING || st == Thread.State.TIMED_WAITING;
            }, "第 2 批背压线程必须在调用 shutdown 前真实阻塞在 admitSourceBatch 等待态");
            assertFalse(waiterFuture.isDone(), "shutdown 前背压等待线程必须持续阻塞不得提前返回");

            // 执行 shutdownAndBuildStopEvidence（测试默认 note 与全部精确字段）
            TaskThrottleStopEvidenceDto evidence = runtime.shutdownAndBuildStopEvidence("agent-154-01", true, null);

            // 等待背压线程被唤醒退出并核对返回结果
            TaskThrottleRuntime.AdmitOutcome waiterOutcome = waiterFuture.get(5, TimeUnit.SECONDS);
            assertEquals(TaskThrottleRuntime.AdmitOutcome.FENCED_OR_STOPPED, waiterOutcome,
                    "shutdownAndBuildStopEvidence 必须唤醒已阻塞的背压等待线程并返回 FENCED_OR_STOPPED");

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
        } finally {
            if (!runtime.isClosed()) {
                runtime.shutdownAndBuildStopEvidence("agent-154-01", true, "cleanup");
            }
            if (waiterFuture != null && !waiterFuture.isDone()) {
                waiterFuture.cancel(true);
            }
            waiterExec.shutdownNow();
            assertTrue(waiterExec.awaitTermination(5, TimeUnit.SECONDS), "背压等待线程池必须彻底终止无残留");
        }
    }

    @Test
    @DisplayName("ENG-15.4-02 rotateKeyPair 密钥轮换签名、POSIX rw------- 原子落盘与 acknowledgeCapabilitiesRegistered 清理")
    void eng15_4_02_rotateKeyPairSignsWithOldKeyRestrictsPosixPermissionsAndClearsOnAck() throws Exception {
        TaskThrottleRuntimeRegistry registry = new TaskThrottleRuntimeRegistry(
                new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
        registry.configurePersistence("agent-rot-02", tempWorkDir);

        Path agentDir = tempWorkDir.resolve(".tapdata-throttle").resolve("agent-rot-02");
        Path idFile = agentDir.resolve("agent-identity.properties");
        assertTrue(Files.isRegularFile(idFile), "configurePersistence 必须持久化初始 agent-identity.properties");
        Object initialFileKey = Files.readAttributes(idFile, BasicFileAttributes.class).fileKey();

        AgentThrottleCapabilities initialCaps = registry.buildCapabilities();
        String oldPub = initialCaps.getPublicKey();
        assertNotNull(oldPub);
        assertNull(initialCaps.getPreviousKeyRotationSignature(), "初始密钥不应带轮换签名");

        // 1. 执行密钥轮换并核验原子文件替换（通过临时文件 move 替换后 inode/fileKey 更新且目录无残留 tmp 文件）
        String newPub = registry.rotateKeyPair();
        assertNotNull(newPub);
        assertNotEquals(oldPub, newPub, "rotateKeyPair 必须生成全新 Ed25519 公钥");

        Object rotatedFileKey = Files.readAttributes(idFile, BasicFileAttributes.class).fileKey();
        if (initialFileKey != null && rotatedFileKey != null) {
            assertNotEquals(initialFileKey, rotatedFileKey,
                    "密钥轮换落盘应经临时文件原子替换（fileKey/inode 切换），而非原地截断覆写");
        }
        try (Stream<Path> entries = Files.list(agentDir)) {
            List<String> leftovers = entries.map(p -> p.getFileName().toString())
                    .filter(name -> name.contains(".tmp"))
                    .toList();
            assertTrue(leftovers.isEmpty(), "原子替换完成后目录不得残留临时文件，实际=" + leftovers);
        }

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

        // 3. 新公钥调用 acknowledgeCapabilitiesRegistered 后清除轮换签名与 previousPublicKey 并原子重落盘
        registry.acknowledgeCapabilitiesRegistered(newPub);
        assertNull(registry.buildCapabilities().getPreviousKeyRotationSignature(),
                "新公钥 ack 后必须清除 previousKeyRotationSignature");

        Properties persistedAfterAck = loadProps(idFile);
        assertEquals(newPub, persistedAfterAck.getProperty("publicKey"));
        assertNull(persistedAfterAck.getProperty("previousPublicKey"), "ack 后磁盘必须清除 previousPublicKey");
        assertNull(persistedAfterAck.getProperty("pendingRotationSignature"), "ack 后磁盘必须清除 pendingRotationSignature");
        assertEquals(PosixFilePermissions.fromString("rw-------"), Files.getPosixFilePermissions(idFile),
                "重落盘后权限仍必须保持 rw-------");
        try (Stream<Path> entries = Files.list(agentDir)) {
            List<String> leftovers = entries.map(p -> p.getFileName().toString())
                    .filter(name -> name.contains(".tmp"))
                    .toList();
            assertTrue(leftovers.isEmpty(), "ack 原子重落盘后不得残留临时文件");
        }
    }

    private static Properties loadProps(Path file) throws Exception {
        Properties props = new Properties();
        try (InputStream in = Files.newInputStream(file)) {
            props.load(in);
        }
        return props;
    }
}
