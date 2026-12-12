package cn.bitoffer.msgcenter.id;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.constant.Constants;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import javax.annotation.PreDestroy;
import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.util.Arrays;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;

/**
 * 基于 Redis Lua 原子抢占 + 后台守护线程续期的 Snowflake WorkerId 分配器
 * 彻底解决多实例动态扩缩容下的 WorkerId 静态配置冲突与实例宕机槽位泄漏问题
 */
@Component
@Slf4j
public class RedisWorkerIdAllocator {

    public static final int MAX_WORKER_ID_SLOTS = 1024;

    /**
     * Lua 脚本 1：利用游标环形扫描 0~1023 槽位，原子执行 SET NX PX 抢占空闲 WorkerId
     * KEYS[1]: 全局游标 Key (XMSG:snowflake:cursor)
     * ARGV[1]: Worker Key 前缀 (XMSG:snowflake:worker:)
     * ARGV[2]: 当前实例唯一指纹 (instanceId)
     * ARGV[3]: 租约时长 (毫秒)
     * ARGV[4]: 总槽位数 (1024)
     */
    private static final String ALLOCATE_LUA =
            "local maxSlots = tonumber(ARGV[4]) " +
            "local startIdx = tonumber(redis.call('INCR', KEYS[1])) % maxSlots " +
            "for i = 0, maxSlots - 1 do " +
            "  local candidate = (startIdx + i) % maxSlots " +
            "  local key = ARGV[1] .. candidate " +
            "  if redis.call('SET', key, ARGV[2], 'NX', 'PX', tonumber(ARGV[3])) then " +
            "    return candidate " +
            "  end " +
            "end " +
            "return -1";

    /**
     * Lua 脚本 2：原子校验实例归属权并续期租约（防止误续期其他实例抢占后的槽位）
     */
    private static final String RENEW_LUA =
            "if redis.call('GET', KEYS[1]) == ARGV[1] then " +
            "  return redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2])) " +
            "else " +
            "  return 0 " +
            "end";

    /**
     * Lua 脚本 3：停机时原子校验归属权并主动释放槽位
     */
    private static final String RELEASE_LUA =
            "if redis.call('GET', KEYS[1]) == ARGV[1] then " +
            "  return redis.call('DEL', KEYS[1]) " +
            "else " +
            "  return 0 " +
            "end";

    private static final DefaultRedisScript<Long> ALLOCATE_SCRIPT;
    private static final DefaultRedisScript<Long> RENEW_SCRIPT;
    private static final DefaultRedisScript<Long> RELEASE_SCRIPT;

    static {
        ALLOCATE_SCRIPT = new DefaultRedisScript<>();
        ALLOCATE_SCRIPT.setScriptText(ALLOCATE_LUA);
        ALLOCATE_SCRIPT.setResultType(Long.class);

        RENEW_SCRIPT = new DefaultRedisScript<>();
        RENEW_SCRIPT.setScriptText(RENEW_LUA);
        RENEW_SCRIPT.setResultType(Long.class);

        RELEASE_SCRIPT = new DefaultRedisScript<>();
        RELEASE_SCRIPT.setScriptText(RELEASE_LUA);
        RELEASE_SCRIPT.setResultType(Long.class);
    }

    private final StringRedisTemplate stringRedisTemplate;
    private final SendMsgConf sendMsgConf;
    private final String instanceId;

    private volatile long currentWorkerId = -1L;
    private volatile LongConsumer onReallocatedCallback;
    private ScheduledExecutorService renewScheduler;

    public RedisWorkerIdAllocator(StringRedisTemplate stringRedisTemplate, SendMsgConf sendMsgConf) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.sendMsgConf = sendMsgConf;
        this.instanceId = buildInstanceId();
    }

    /**
     * 原子申请 WorkerId 并启动独立后台守护线程定时续期
     */
    public synchronized long allocateAndStartRenew(LongConsumer onReallocated) {
        this.onReallocatedCallback = onReallocated;
        long allocated = allocateOnce();
        this.currentWorkerId = allocated;
        startRenewTask();
        return allocated;
    }

    public long allocateOnce() {
        long leaseMs = Math.max(15000L, sendMsgConf.getSnowflakeLeaseMs());
        try {
            Long workerId = stringRedisTemplate.execute(
                    ALLOCATE_SCRIPT,
                    Collections.singletonList(Constants.REDIS_KEY_SNOWFLAKE_CURSOR),
                    Constants.REDIS_KEY_SNOWFLAKE_WORKER_PREFIX,
                    instanceId,
                    String.valueOf(leaseMs),
                    String.valueOf(MAX_WORKER_ID_SLOTS)
            );
            if (workerId == null || workerId < 0) {
                throw new IllegalStateException("Redis Snowflake WorkerId 1024 个槽位已全部分配完毕，无法启动新实例");
            }
            log.info("[Snowflake] 成功通过 Redis Lua 原子分配 WorkerId={}, instanceId={}, leaseMs={}",
                    workerId, instanceId, leaseMs);
            return workerId;
        } catch (IllegalStateException e) {
            throw e;
        } catch (Exception e) {
            // 当本地单测或极端 Redis 暂不可达时，计算实例指纹哈希作为受控降级 WorkerId 并告警
            long fallbackId = Math.abs(instanceId.hashCode()) % MAX_WORKER_ID_SLOTS;
            log.error("[Snowflake] Redis 分配 WorkerId 异常，降级使用指纹哈希 WorkerId={}", fallbackId, e);
            return fallbackId;
        }
    }

    private void startRenewTask() {
        if (renewScheduler != null) {
            return;
        }
        long renewIntervalMs = Math.max(5000L, sendMsgConf.getSnowflakeRenewIntervalMs());
        renewScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "snowflake-worker-renewer");
            t.setDaemon(true);
            return t;
        });
        renewScheduler.scheduleAtFixedRate(this::renewLeaseSafely, renewIntervalMs, renewIntervalMs, TimeUnit.MILLISECONDS);
    }

    /**
     * 执行租约续期；若因极端 STW GC 或 Redis 主从切换导致租约丢失，立即重新申请并热更新 WorkerId
     */
    public void renewLeaseSafely() {
        long wid = this.currentWorkerId;
        if (wid < 0) {
            return;
        }
        String workerKey = Constants.REDIS_KEY_SNOWFLAKE_WORKER_PREFIX + wid;
        long leaseMs = Math.max(15000L, sendMsgConf.getSnowflakeLeaseMs());
        try {
            Long ok = stringRedisTemplate.execute(
                    RENEW_SCRIPT,
                    Collections.singletonList(workerKey),
                    instanceId,
                    String.valueOf(leaseMs)
            );
            if (ok != null && ok == 1L) {
                log.debug("[Snowflake] WorkerId={} 租约续期成功, leaseMs={}", wid, leaseMs);
            } else {
                log.warn("[Snowflake] WorkerId={} 租约已失效（可能发生长 GC 或 Redis 重启），立即重新抢占新槽位", wid);
                long newWorkerId = allocateOnce();
                this.currentWorkerId = newWorkerId;
                if (onReallocatedCallback != null) {
                    onReallocatedCallback.accept(newWorkerId);
                }
            }
        } catch (Exception e) {
            log.error("[Snowflake] WorkerId={} 租约续期异常，将在下次周期重试", wid, e);
        }
    }

    @PreDestroy
    public void releaseOnShutdown() {
        if (renewScheduler != null) {
            renewScheduler.shutdownNow();
        }
        long wid = this.currentWorkerId;
        if (wid < 0) {
            return;
        }
        String workerKey = Constants.REDIS_KEY_SNOWFLAKE_WORKER_PREFIX + wid;
        try {
            Long released = stringRedisTemplate.execute(
                    RELEASE_SCRIPT,
                    Arrays.asList(workerKey),
                    instanceId
            );
            log.info("[Snowflake] 实例优雅停机释放 WorkerId={}, released={}", wid, released);
        } catch (Exception e) {
            log.warn("[Snowflake] 停机释放 WorkerId={} 失败，将等待租约自动过期回收", wid, e);
        }
    }

    public long getCurrentWorkerId() {
        return currentWorkerId;
    }

    public String getInstanceId() {
        return instanceId;
    }

    private String buildInstanceId() {
        String host = "unknown";
        try {
            host = InetAddress.getLocalHost().getHostAddress();
        } catch (Exception ignored) {
        }
        String pid = ManagementFactory.getRuntimeMXBean().getName();
        return host + ":" + pid + ":" + UUID.randomUUID().toString().substring(0, 8);
    }
}
