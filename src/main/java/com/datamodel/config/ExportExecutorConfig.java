package com.datamodel.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 导出线程池：
 * - exportJobExecutor：触发 Doris EXPORT 的短任务，串行即可；
 * - crcExecutor：CRC 全量读对象存储，独立低优先级线程池，避免挤占业务线程。
 *   注意：本轮不实现 CRC 看门狗（应用重启后 CRC_RUNNING 任务不会自动续跑），
 *   仅在此注明设计：若后续启用，应由定时任务扫描 CRC_RUNNING 且超时的任务并重置为 CRC_FAIL。
 */
@Configuration
public class ExportExecutorConfig {

    @Bean(name = "exportJobExecutor", destroyMethod = "shutdown")
    public ExecutorService exportJobExecutor() {
        return Executors.newFixedThreadPool(1, namedFactory("export-job-", Thread.NORM_PRIORITY));
    }

    @Bean(name = "crcExecutor", destroyMethod = "shutdown")
    public ExecutorService crcExecutor(ExportProperties properties) {
        int size = Math.max(1, properties.getCrcThreadPoolSize());
        return Executors.newFixedThreadPool(size, namedFactory("export-crc-", Thread.MIN_PRIORITY));
    }

    private static ThreadFactory namedFactory(String prefix, int priority) {
        AtomicInteger seq = new AtomicInteger();
        return runnable -> {
            Thread thread = new Thread(runnable, prefix + seq.incrementAndGet());
            thread.setDaemon(true);
            thread.setPriority(priority);
            return thread;
        };
    }
}
