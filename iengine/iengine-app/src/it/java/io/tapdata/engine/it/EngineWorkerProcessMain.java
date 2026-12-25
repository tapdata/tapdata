package io.tapdata.engine.it;

import com.hazelcast.core.HazelcastInstance;
import com.tapdata.constant.BeanUtil;
import com.tapdata.constant.ConfigurationCenter;
import com.tapdata.constant.HazelcastUtil;
import io.tapdata.Application;
import io.tapdata.aspect.ApplicationStartAspect;
import io.tapdata.aspect.task.AspectTaskManager;
import io.tapdata.aspect.utils.AspectUtils;
import io.tapdata.common.MonitorConfigListener;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.pdk.core.runtime.TapRuntime;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;

import java.util.concurrent.CountDownLatch;

/**
 * {@link MultiEngineClusterHarness} 启动的独立引擎子进程主入口。
 *
 * <p>严格对齐生产 {@link Application} 启动与恢复序列：
 * <ol>
 *   <li>安装 Parent-PID 看门狗（父测试进程异常消失 2 秒内自毁退出，杜绝僵尸进程）；</li>
 *   <li>启动完整 Spring + Hazelcast 上下文并初始化切面；</li>
 *   <li>执行生产重启恢复：{@code stopTaskIfNeed()} 与 {@code runTaskIfNeedWhenEngineStart()}；</li>
 *   <li>输出含 Hazelcast 成员数与本地 UUID 的就绪行，供底座强制校验多引擎真隔离。</li>
 * </ol>
 */
public final class EngineWorkerProcessMain {

    public static final String READY_MARKER = "ENGINE_WORKER_READY";

    private EngineWorkerProcessMain() {
    }

    public static void main(String[] args) {
        installParentPidWatchdog();

        try {
            String instanceNo = System.getenv("process_id");
            if (instanceNo == null || instanceNo.isBlank()) {
                instanceNo = System.getProperty("process_id", "engine-worker");
            }
            String workDir = System.getenv("TAPDATA_WORK_DIR");
            System.setProperty("pdk_load_new_jar_at_runtime", "true");
            System.setProperty("pdk_update_jar_when_idle_at_runtime", "false");
            System.setProperty("tap_verbose", "true");

            ConfigurableApplicationContext context = new SpringApplicationBuilder(Application.class)
                    .allowCircularReferences(true)
                    .listeners(new MonitorConfigListener())
                    .web(WebApplicationType.NONE)
                    .run(args);
            TapRuntime.getInstance();
            BeanUtil.configurableApplicationContext = context;
            ConfigurationCenter cfg = context.getBean(ConfigurationCenter.class);
            cfg.putConfig("version", "-");
            cfg.putConfig("gitCommitId", "-");
            if (workDir != null && !workDir.isBlank()) {
                cfg.putConfig(ConfigurationCenter.WORK_DIR, workDir);
            }
            InstanceFactory.instance(AspectTaskManager.class);
            AspectUtils.executeAspect(ApplicationStartAspect.class, ApplicationStartAspect::new);

            // 对齐生产 Application:196-197 启动恢复链路（覆盖遗留 RUNNING / STOPPING / 待启任务队列）
            TapdataTaskScheduler scheduler = context.getBean(TapdataTaskScheduler.class);
            scheduler.stopTaskIfNeed();
            scheduler.runTaskIfNeedWhenEngineStart();
            scheduler.startScheduleTask(TapdataTaskScheduler.SCHEDULE_START_TASK_NAME);
            scheduler.startScheduleTask(TapdataTaskScheduler.SCHEDULE_STOP_TASK_NAME);

            int hzMembers = -1;
            String hzUuid = "unknown";
            try {
                HazelcastInstance hz = HazelcastUtil.getInstance();
                if (hz != null && hz.getCluster() != null) {
                    hzMembers = hz.getCluster().getMembers().size();
                    hzUuid = String.valueOf(hz.getCluster().getLocalMember().getUuid());
                }
            } catch (Throwable ignored) {
                // 仅作隔离诊断
            }

            CountDownLatch keepAlive = new CountDownLatch(1);
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    context.close();
                } catch (Throwable ignored) {
                }
                keepAlive.countDown();
            }, "engine-worker-shutdown"));

            System.out.println(READY_MARKER + " instanceNo=" + instanceNo
                    + " hzMembers=" + hzMembers + " hzUuid=" + hzUuid);
            System.out.flush();
            keepAlive.await();
        } catch (Throwable t) {
            System.err.println("[EngineWorkerProcessMain] 启动失败，对齐生产 Application.main 退出码 1: " + t.getMessage());
            t.printStackTrace(System.err);
            System.err.flush();
            System.exit(1);
        }
    }

    private static void installParentPidWatchdog() {
        String rawPid = System.getProperty("it.parentPid");
        if (rawPid == null || rawPid.isBlank()) {
            return;
        }
        long parentPid;
        try {
            parentPid = Long.parseLong(rawPid.trim());
        } catch (NumberFormatException ignored) {
            return;
        }
        Thread watchdog = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(2000L);
                } catch (InterruptedException e) {
                    return;
                }
                boolean parentAlive = ProcessHandle.of(parentPid).map(ProcessHandle::isAlive).orElse(false);
                if (!parentAlive) {
                    System.err.println("[EngineWorkerProcessMain] parent pid " + parentPid + " exited; halting worker.");
                    Runtime.getRuntime().halt(0);
                }
            }
        }, "engine-parent-pid-watchdog");
        watchdog.setDaemon(true);
        watchdog.start();
    }
}
