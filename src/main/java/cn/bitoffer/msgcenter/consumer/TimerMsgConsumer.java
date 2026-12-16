package cn.bitoffer.msgcenter.consumer;

import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.consumer.poll.TimerMsgResendPollTask;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.mapper.MsgQueueTimerMapper;
import cn.bitoffer.msgcenter.model.MsgQueueTimerModel;
import cn.bitoffer.msgcenter.redis.TimerMsgCache;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * 定时与退避重试统一调度引擎：
 * 1. 基于 Redisson 分布式锁（Watchdog 看门狗自动续期）实现多实例无阻塞选主与秒级故障转移，彻底避免重复扫表与脑裂
 * 2. 使用专属单线程调度器（timer-leader-scheduler）保障 RLock.isHeldByCurrentThread() 线程身份一致，且绝不阻塞 Spring 全局调度器
 * 3. 高频路径（200ms）：Lua 原子弹出 ZSet 秒级到期桶 -> 分页安全查询 MySQL -> CAS 抢占 -> 异步投递 Kafka
 * 4. 低频兜底路径（30s）：扫描漏网 PENDING 定时任务与卡死超时的 PROCESSING 任务，彻底封堵“ZREM 后节点崩溃丢消息”窗口
 */
@Component
@Slf4j
public class TimerMsgConsumer {

    private static final long SCAN_INTERVAL_MS = 200L;
    private static final long STANDBY_RETRY_LOCK_INTERVAL_MS = 3000L;
    private static final long DB_FALLBACK_SWEEP_INTERVAL_MS = 30000L;
    private static final long FALLBACK_LAG_MS = 5000L;
    private static final int STUCK_PROCESSING_TIMEOUT_SEC = 120;
    private static final int DB_FETCH_BATCH_SIZE = 100;

    @Autowired
    private MsgQueueTimerMapper msgQueueTimerMapper;

    @Autowired
    private TimerMsgCache timerMsgCache;

    @Autowired
    private TimerMsgResendPollTask timerMsgResendPollTask;

    @Autowired
    private RedissonClient redissonClient;

    private ScheduledExecutorService leaderScheduler;
    private RLock leaderLock;

    private volatile long lastTryLockMs = 0L;
    private volatile long lastFallbackSweepMs = 0L;
    private volatile boolean currentLeader = false;
    private volatile boolean faultPaused = false;

    public boolean isCurrentLeader() {
        return currentLeader;
    }

    public boolean isFaultPaused() {
        return faultPaused;
    }

    public void setFaultPaused(boolean faultPaused) {
        this.faultPaused = faultPaused;
    }

    /**
     * 查询定时消息到点未发数量、最大延迟秒数与 Leader 选主状态（供 /msg/ops/timer/delay 与看门狗使用）。
     */
    public java.util.Map<String, Object> getTimerDelayStats() {
        long nowMs = System.currentTimeMillis();
        long dueCount = 0L;
        long maxDelaySec = 0L;
        try {
            if (msgQueueTimerMapper != null) {
                dueCount = msgQueueTimerMapper.countDuePendingTimers(MsgStatus.Pending.getStatus(), nowMs);
                Long oldest = msgQueueTimerMapper.findOldestDuePendingTimestamp(MsgStatus.Pending.getStatus(), nowMs);
                if (oldest != null && oldest < nowMs) {
                    maxDelaySec = Math.max(0L, (nowMs - oldest) / 1000L);
                }
            }
        } catch (Exception e) {
            log.warn("[TimerLeader] 查询定时延迟统计异常: {}", e.getMessage());
        }
        java.util.Map<String, Object> m = new java.util.LinkedHashMap<>();
        m.put("duePendingCount", dueCount);
        m.put("maxDelaySeconds", maxDelaySec);
        m.put("timerLeader", currentLeader && !faultPaused);
        m.put("faultPaused", faultPaused);
        return m;
    }

    @PostConstruct
    public void start() {
        this.leaderLock = redissonClient.getLock(Constants.REDIS_KEY_TIMER_LEADER_LOCK);
        this.leaderScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "timer-leader-scheduler");
            t.setDaemon(true);
            return t;
        });
        this.leaderScheduler.scheduleWithFixedDelay(this::tick, 1000L, SCAN_INTERVAL_MS, TimeUnit.MILLISECONDS);
        log.info("[TimerLeader] 定时调度引擎已启动，采用 Redisson 看门狗分布式锁选主");
    }

    @PreDestroy
    public void stop() {
        if (leaderScheduler != null) {
            leaderScheduler.submit(() -> {
                try {
                    if (leaderLock != null && leaderLock.isHeldByCurrentThread()) {
                        leaderLock.unlock();
                        log.info("[TimerLeader] 实例优雅停机，已主动释放 Leader 分布式锁，备节点可秒级接管");
                    }
                } catch (Exception e) {
                    log.warn("[TimerLeader] 停机释放 Leader 锁异常", e);
                }
            });
            leaderScheduler.shutdown();
            try {
                leaderScheduler.awaitTermination(3, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * 单线程周期驱动：主节点执行扫描与兜底；备节点非阻塞周期抢锁实现自动故障转移
     */
    void tick() {
        try {
            if (faultPaused) {
                return;
            }
            if (!ensureLeader()) {
                return;
            }
            long nowMs = System.currentTimeMillis();
            // 1. 高频快速路径：通过 Lua 原子检测 Redis ZSet 是否存在到期秒级时间桶
            List<String> dueBuckets = timerMsgCache.popDueTimeBuckets(nowMs, 64);
            boolean fastPathDispatched = dueBuckets != null && !dueBuckets.isEmpty();
            if (fastPathDispatched) {
                dispatchDueTimerMsgs(nowMs);
            }

            // 2. 低频兜底补偿路径：防止“ZREM 弹出后瞬间宕机”或“处理中进程崩溃”导致定时消息滞留 MySQL
            if (nowMs - lastFallbackSweepMs >= DB_FALLBACK_SWEEP_INTERVAL_MS) {
                lastFallbackSweepMs = nowMs;
                runCrashRecoveryFallback(nowMs, !fastPathDispatched);
            }
        } catch (Exception e) {
            log.error("[TimerLeader] 定时调度周期执行异常", e);
        }
    }

    /**
     * 每次调度前均复核 Redisson 锁归属权，杜绝原代码“本地 isLeader=true 永不复检导致脑裂”的缺陷
     */
    boolean ensureLeader() {
        if (leaderLock.isHeldByCurrentThread()) {
            this.currentLeader = true;
            return true;
        }
        this.currentLeader = false;
        long nowMs = System.currentTimeMillis();
        if (nowMs - lastTryLockMs < STANDBY_RETRY_LOCK_INTERVAL_MS) {
            return false;
        }
        lastTryLockMs = nowMs;
        try {
            // waitTime=0 绝不阻塞调度线程；leaseTime=-1 自动激活 Redisson 30s Watchdog 看门狗每 10s 续期
            boolean acquired = leaderLock.tryLock(0, -1, TimeUnit.MILLISECONDS);
            this.currentLeader = acquired;
            if (acquired) {
                log.info("[TimerLeader] 成功抢占 Redisson 分布式锁，当前节点升级为定时调度主节点(Leader)");
            } else {
                log.debug("[TimerLeader] 当前节点作为 Standby 备节点待命，等待主节点故障转移");
            }
            return acquired;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            this.currentLeader = false;
            return false;
        } catch (Exception e) {
            log.error("[TimerLeader] 尝试获取 Redisson Leader 锁异常", e);
            this.currentLeader = false;
            return false;
        }
    }

    /**
     * 分页安全捞取 MySQL 到期消息并 CAS 抢占投递，避免单秒洪峰拉爆内存
     */
    void dispatchDueTimerMsgs(long triggerBeforeMs) {
        while (true) {
            List<MsgQueueTimerModel> batch = msgQueueTimerMapper.getOnTimeMsgsList(
                    MsgStatus.Pending.getStatus(), triggerBeforeMs, DB_FETCH_BATCH_SIZE);
            if (batch == null || batch.isEmpty()) {
                return;
            }
            List<String> msgIds = batch.stream()
                    .map(MsgQueueTimerModel::getMsgId)
                    .collect(Collectors.toList());

            // 参数化安全批量 CAS（Pending -> Processing），防止并发重复拉取并消除 SQL 注入风险
            int updated = msgQueueTimerMapper.batchCompareAndSetStatus(
                    msgIds, MsgStatus.Pending.getStatus(), MsgStatus.Processiong.getStatus());
            if (updated <= 0) {
                return;
            }

            for (MsgQueueTimerModel dbModel : batch) {
                timerMsgResendPollTask.asyncHandleMsg(dbModel.getReq());
            }

            // 本批不足分页上限说明到期消息已全部捞完
            if (batch.size() < DB_FETCH_BATCH_SIZE) {
                return;
            }
        }
    }

    /**
     * 低频崩溃恢复兜底巡检
     */
    void runCrashRecoveryFallback(long nowMs, boolean sweepLaggingPending) {
        int resetCount = msgQueueTimerMapper.resetStuckProcessingMsgs(
                MsgStatus.Processiong.getStatus(), MsgStatus.Pending.getStatus(), STUCK_PROCESSING_TIMEOUT_SEC);
        if (resetCount > 0) {
            log.warn("[TimerFallback] 恢复超时卡死的 PROCESSING 定时任务 {} 条", resetCount);
        }
        if (sweepLaggingPending || resetCount > 0) {
            dispatchDueTimerMsgs(nowMs - FALLBACK_LAG_MS);
        }
    }
}
