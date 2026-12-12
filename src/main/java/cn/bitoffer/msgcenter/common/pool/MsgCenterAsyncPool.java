package cn.bitoffer.msgcenter.common.pool;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 消费端 IO 密集型手动配置线程池（舱壁隔离 + 有界队列 + CallerRunsPolicy 自动反压降速）
 * <p>
 * 设计考量：
 * 1. 三方网关（SMTP/短信/飞书）属于强 IO 密集型调用，线程大部分时间处于网络等待，适当放大线程数以提升吞吐；
 * 2. 严禁使用 Executors.newFixedThreadPool（默认无界 LinkedBlockingQueue），统一使用有界 ArrayBlockingQueue 防 OOM；
 * 3. 采用 CountingCallerRunsPolicy 拒绝策略：当网关变慢或流量突发导致队列满载时，先递增背压计数器并告警，
 *    再由 Kafka Consumer 拉取线程直接代为执行，自然拖慢消费拉取节奏，形成端到端零丢消息的自适应反压机制；
 * 4. 按高、中、低、重试优先级拆分为独立线程池，避免低优营销消息耗尽线程资源阻塞高优验证码下发。
 */
@Configuration
@EnableAsync
@Slf4j
public class MsgCenterAsyncPool {

    private final Map<String, AtomicLong> callerRunsCounters = new ConcurrentHashMap<>();

    public MsgCenterAsyncPool() {
        callerRunsCounters.put("high", new AtomicLong(0L));
        callerRunsCounters.put("middle", new AtomicLong(0L));
        callerRunsCounters.put("low", new AtomicLong(0L));
        callerRunsCounters.put("retry", new AtomicLong(0L));
    }

    @Bean(name = "highMsgConsumeExecutor", destroyMethod = "shutdown")
    public ThreadPoolExecutor highMsgConsumeExecutor() {
        return createBoundedIoExecutor("high", "kafka-high-push-", 16, 32, 256, callerRunsCounters.get("high"));
    }

    @Bean(name = "middleMsgConsumeExecutor", destroyMethod = "shutdown")
    public ThreadPoolExecutor middleMsgConsumeExecutor() {
        return createBoundedIoExecutor("middle", "kafka-mid-push-", 8, 16, 256, callerRunsCounters.get("middle"));
    }

    @Bean(name = "lowMsgConsumeExecutor", destroyMethod = "shutdown")
    public ThreadPoolExecutor lowMsgConsumeExecutor() {
        return createBoundedIoExecutor("low", "kafka-low-push-", 4, 8, 128, callerRunsCounters.get("low"));
    }

    @Bean(name = "retryMsgConsumeExecutor", destroyMethod = "shutdown")
    public ThreadPoolExecutor retryMsgConsumeExecutor() {
        return createBoundedIoExecutor("retry", "kafka-retry-push-", 4, 8, 128, callerRunsCounters.get("retry"));
    }

    public Map<String, Long> getCallerRunsCounts() {
        Map<String, Long> counts = new LinkedHashMap<>();
        counts.put("high", callerRunsCounters.get("high").get());
        counts.put("middle", callerRunsCounters.get("middle").get());
        counts.put("low", callerRunsCounters.get("low").get());
        counts.put("retry", callerRunsCounters.get("retry").get());
        return counts;
    }

    /**
     * 手动显式构造 ThreadPoolExecutor（遵循阿里巴巴 Java 开发规范，参数透明可控）
     */
    public static ThreadPoolExecutor createBoundedIoExecutor(String threadPrefix,
                                                             int corePoolSize,
                                                             int maxPoolSize,
                                                             int queueCapacity) {
        return createBoundedIoExecutor(threadPrefix, threadPrefix, corePoolSize, maxPoolSize, queueCapacity, new AtomicLong(0L));
    }

    public static ThreadPoolExecutor createBoundedIoExecutor(String poolName,
                                                             String threadPrefix,
                                                             int corePoolSize,
                                                             int maxPoolSize,
                                                             int queueCapacity,
                                                             AtomicLong callerRunsCounter) {
        log.info("[ThreadPool] 初始化 IO 并行消费线程池: pool={}, prefix={}, core={}, max={}, queue={}, reject=CountingCallerRunsPolicy",
                poolName, threadPrefix, corePoolSize, maxPoolSize, queueCapacity);
        return new ThreadPoolExecutor(
                corePoolSize,
                maxPoolSize,
                60L,
                TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(queueCapacity),
                new NamedThreadFactory(threadPrefix),
                new CountingCallerRunsPolicy(poolName, callerRunsCounter)
        );
    }

    @Bean(name = "timerMsgPoll")
    public Executor timerMsgPoolExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(8);
        executor.setMaxPoolSize(16);
        executor.setQueueCapacity(512);
        executor.setThreadNamePrefix("TimerMsg_");
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(15);
        executor.initialize();
        return executor;
    }

    @Bean(name = "mysqlMsgDealPoll")
    public Executor dealMsgPoolExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(8);
        executor.setMaxPoolSize(16);
        executor.setQueueCapacity(1024);
        executor.setThreadNamePrefix("DealMsg_");
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(15);
        executor.initialize();
        return executor;
    }

    public static class CountingCallerRunsPolicy implements RejectedExecutionHandler {
        private final String poolName;
        private final AtomicLong counter;

        public CountingCallerRunsPolicy(String poolName, AtomicLong counter) {
            this.poolName = poolName;
            this.counter = counter != null ? counter : new AtomicLong(0L);
        }

        @Override
        public void rejectedExecution(Runnable r, ThreadPoolExecutor e) {
            long count = counter.incrementAndGet();
            log.warn("[Backpressure] 线程池触发 CallerRunsPolicy 反压降速: pool={}, totalCallerRuns={}", poolName, count);
            if (!e.isShutdown()) {
                r.run();
            }
        }
    }

    private static class NamedThreadFactory implements ThreadFactory {
        private final String prefix;
        private final AtomicInteger counter = new AtomicInteger(1);

        private NamedThreadFactory(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public Thread newThread(Runnable r) {
            Thread t = new Thread(r, prefix + counter.getAndIncrement());
            t.setDaemon(false);
            return t;
        }
    }
}
