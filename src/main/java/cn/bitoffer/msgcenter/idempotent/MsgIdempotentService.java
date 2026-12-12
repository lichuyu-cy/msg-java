package cn.bitoffer.msgcenter.idempotent;

import cn.bitoffer.msgcenter.constant.Constants;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Collections;

/**
 * 消费端 Redis SETNX 短期并发互斥锁 + 终态快速幂等标记组件
 * 与 MySQL 状态机乐观 CAS 形成双层消费幂等闭环
 */
@Component
@Slf4j
public class MsgIdempotentService {

    private static final long DEFAULT_LOCK_LEASE_MS = 60_000L;
    private static final Duration DONE_MARKER_TTL = Duration.ofHours(24);

    /**
     * Lua 原子校验锁归属权并释放（防止锁超时后误删其他线程持有的新锁）
     */
    private static final String RELEASE_LOCK_LUA =
            "if redis.call('GET', KEYS[1]) == ARGV[1] then " +
            "  return redis.call('DEL', KEYS[1]) " +
            "else " +
            "  return 0 " +
            "end";

    private static final DefaultRedisScript<Long> RELEASE_LOCK_SCRIPT;

    static {
        RELEASE_LOCK_SCRIPT = new DefaultRedisScript<>();
        RELEASE_LOCK_SCRIPT.setScriptText(RELEASE_LOCK_LUA);
        RELEASE_LOCK_SCRIPT.setResultType(Long.class);
    }

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    /**
     * 快速检查消息是否已在 Redis 中标记为“发送成功终态”（0 DB 开销挡掉重复消费）
     */
    public boolean isAlreadySucceeded(String msgId) {
        Boolean exists = stringRedisTemplate.hasKey(buildDoneKey(msgId));
        return Boolean.TRUE.equals(exists);
    }

    /**
     * 通过 Redis SETNX + PX 抢占同 msgId 并发消费互斥锁
     */
    public boolean tryAcquireProcessingLock(String msgId, String lockToken) {
        return tryAcquireProcessingLock(msgId, lockToken, DEFAULT_LOCK_LEASE_MS);
    }

    public boolean tryAcquireProcessingLock(String msgId, String lockToken, long leaseMs) {
        Boolean ok = stringRedisTemplate.opsForValue()
                .setIfAbsent(buildLockKey(msgId), lockToken, Duration.ofMillis(leaseMs));
        return Boolean.TRUE.equals(ok);
    }

    /**
     * Lua 原子释放当前线程持有的互斥锁
     */
    public void releaseProcessingLock(String msgId, String lockToken) {
        try {
            stringRedisTemplate.execute(
                    RELEASE_LOCK_SCRIPT,
                    Collections.singletonList(buildLockKey(msgId)),
                    lockToken
            );
        } catch (Exception e) {
            log.warn("[Idempotent] 释放消费互斥锁异常 msgId={}", msgId, e);
        }
    }

    /**
     * 标记消息成功终态（TTL 24h）
     */
    public void markSucceeded(String msgId) {
        stringRedisTemplate.opsForValue().set(buildDoneKey(msgId), "1", DONE_MARKER_TTL);
    }

    /**
     * 清理成功终态标记（用于人工重放等场景）
     */
    public void clearDoneMarker(String msgId) {
        stringRedisTemplate.delete(buildDoneKey(msgId));
    }

    private String buildLockKey(String msgId) {
        return Constants.REDIS_KEY_IDEMPOTENT_LOCK_PREFIX + msgId;
    }

    private String buildDoneKey(String msgId) {
        return Constants.REDIS_KEY_IDEMPOTENT_DONE_PREFIX + msgId;
    }
}
