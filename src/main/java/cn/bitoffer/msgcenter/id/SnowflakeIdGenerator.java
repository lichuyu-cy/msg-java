package cn.bitoffer.msgcenter.id;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;

/**
 * 改造后的分布式雪花算法（Snowflake）全局唯一 ID 生成器
 * <p>
 * 64-bit 结构：
 * - 1 bit  符号位（固定 0，保证正整数）
 * - 41 bit 毫秒级时间戳差值（基准时间 2024-01-01 00:00:00 UTC，可使用约 69.7 年）
 * - 10 bit WorkerId（0~1023，由 RedisWorkerIdAllocator 通过 Lua 原子抢占并定时续期）
 * - 12 bit 毫秒内自增序列号（单机每毫秒最多生成 4096 个不重复 ID）
 * <p>
 * 优势：相比 36 字节随机 UUID，具备严格时间趋势递增特性，大幅降低 MySQL InnoDB 索引随机 IO 与 B+ 树页分裂。
 */
@Component
@Slf4j
public class SnowflakeIdGenerator {

    /** 基准纪元：2024-01-01 00:00:00 UTC */
    public static final long EPOCH = 1704067200000L;

    public static final long WORKER_ID_BITS = 10L;
    public static final long SEQUENCE_BITS = 12L;

    public static final long MAX_WORKER_ID = ~(-1L << WORKER_ID_BITS); // 1023
    public static final long SEQUENCE_MASK = ~(-1L << SEQUENCE_BITS); // 4095

    private static final long WORKER_ID_SHIFT = SEQUENCE_BITS; // 12
    private static final long TIMESTAMP_LEFT_SHIFT = SEQUENCE_BITS + WORKER_ID_BITS; // 22

    /** 允许自动等待追平的最大时钟回拨阈值（毫秒） */
    private static final long MAX_TOLERABLE_BACKWARD_MS = 5L;

    private final RedisWorkerIdAllocator workerIdAllocator;

    private volatile long workerId = 0L;
    private long sequence = 0L;
    private long lastTimestamp = -1L;

    @Autowired
    public SnowflakeIdGenerator(RedisWorkerIdAllocator workerIdAllocator) {
        this.workerIdAllocator = workerIdAllocator;
    }

    /**
     * 仅供单测或独立实例化使用
     */
    public SnowflakeIdGenerator(long fixedWorkerId) {
        if (fixedWorkerId < 0 || fixedWorkerId > MAX_WORKER_ID) {
            throw new IllegalArgumentException("workerId must be between 0 and " + MAX_WORKER_ID);
        }
        this.workerIdAllocator = null;
        this.workerId = fixedWorkerId;
    }

    @PostConstruct
    public void init() {
        if (workerIdAllocator != null) {
            long allocated = workerIdAllocator.allocateAndStartRenew(this::updateWorkerId);
            updateWorkerId(allocated);
        }
    }

    public synchronized void updateWorkerId(long newWorkerId) {
        if (newWorkerId < 0 || newWorkerId > MAX_WORKER_ID) {
            throw new IllegalArgumentException("workerId out of range [0, 1023]: " + newWorkerId);
        }
        this.workerId = newWorkerId;
        log.info("[Snowflake] ID 生成器生效 WorkerId={}", newWorkerId);
    }

    public long getWorkerId() {
        return workerId;
    }

    public String nextIdStr() {
        return String.valueOf(nextId());
    }

    public synchronized long nextId() {
        long currentTimestamp = currentTimeMillis();

        // 时钟回拨检测与防护
        if (currentTimestamp < lastTimestamp) {
            long offset = lastTimestamp - currentTimestamp;
            if (offset <= MAX_TOLERABLE_BACKWARD_MS) {
                try {
                    wait(offset << 1);
                    currentTimestamp = currentTimeMillis();
                    if (currentTimestamp < lastTimestamp) {
                        throw new IllegalStateException("时钟持续回拨，拒绝生成可能重复的 ID，回拨偏移=" + (lastTimestamp - currentTimestamp) + "ms");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("等待时钟追平时线程被中断", e);
                }
            } else {
                throw new IllegalStateException("检测到大幅时钟回拨 " + offset + "ms（超过阈值 " + MAX_TOLERABLE_BACKWARD_MS + "ms），拒绝生成 ID");
            }
        }

        if (currentTimestamp == lastTimestamp) {
            sequence = (sequence + 1) & SEQUENCE_MASK;
            if (sequence == 0L) {
                // 当前毫秒内 4096 个序列号已耗尽，自旋等待下一毫秒
                currentTimestamp = waitNextMillis(lastTimestamp);
            }
        } else {
            // 新毫秒重置序列号（跨毫秒边界）
            sequence = 0L;
        }

        lastTimestamp = currentTimestamp;

        return ((currentTimestamp - EPOCH) << TIMESTAMP_LEFT_SHIFT)
                | (workerId << WORKER_ID_SHIFT)
                | sequence;
    }

    protected long currentTimeMillis() {
        return System.currentTimeMillis();
    }

    private long waitNextMillis(long lastTs) {
        long ts = currentTimeMillis();
        while (ts <= lastTs) {
            ts = currentTimeMillis();
        }
        return ts;
    }
}
