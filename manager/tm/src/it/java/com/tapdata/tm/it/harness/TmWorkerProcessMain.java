package com.tapdata.tm.it.harness;

import com.tapdata.tm.TMApplication;

/**
 * 多 TM 集成测试子进程入口（极薄包装，核心仅做两件事）：
 * <ol>
 *   <li>启动 Parent-PID 2s 守护看门狗：若父测试 JVM 异常强杀退出，子 TM 进程自动退出杜绝孤儿进程残留；</li>
 *   <li>原样委托启动生产 {@link TMApplication#main(String[])}。</li>
 * </ol>
 */
public final class TmWorkerProcessMain {

    private TmWorkerProcessMain() {
    }

    public static void main(String[] args) {
        startParentPidWatchdogIfConfigured();
        TMApplication.main(args);
    }

    private static void startParentPidWatchdogIfConfigured() {
        String raw = System.getProperty("it.parentPid");
        if (raw == null || raw.isBlank()) {
            return;
        }
        long parentPid;
        try {
            parentPid = Long.parseLong(raw.trim());
        } catch (NumberFormatException ignored) {
            return;
        }
        if (parentPid <= 0 || parentPid == ProcessHandle.current().pid()) {
            return;
        }
        Thread watchdog = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(2000L);
                } catch (InterruptedException e) {
                    return;
                }
                boolean alive = ProcessHandle.of(parentPid).map(ProcessHandle::isAlive).orElse(false);
                if (!alive) {
                    System.err.println("[TmWorkerProcessMain] 父测试进程已退出 (pid=" + parentPid + ")，子 TM 进程自毁退出。");
                    Runtime.getRuntime().halt(0);
                }
            }
        }, "tm-it-parent-pid-watchdog");
        watchdog.setDaemon(true);
        watchdog.start();
    }
}
