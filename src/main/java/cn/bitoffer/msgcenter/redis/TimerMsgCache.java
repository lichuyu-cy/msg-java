package cn.bitoffer.msgcenter.redis;

import cn.bitoffer.msgcenter.constant.Constants;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.List;

/**
 * 基于 Redis ZSet 的秒级稀疏时间桶索引与 Lua 原子扫描组件
 * <p>
 * 核心设计亮点：
 * 1. ZSet 仅存“秒级时间点”（member = score = epochSecond），而非每条消息的 msgId：
 *    即使同一秒存在 10 万条整点群发定时消息，在 Redis ZSet 中也只占 1 个元素，彻底杜绝大 Key 阻塞。
 * 2. 统一时间戳口径：内部对外接收的毫秒/秒时间戳均规范化处理，修复原工程 ZSet 按秒扫、DB 按毫秒查的单位错配 Bug。
 * 3. 使用带 LIMIT 限制的 Lua 脚本原子执行 ZRANGEBYSCORE + 批量 ZREM，杜绝单次弹出过多元素阻塞 Redis 单线程。
 */
@Component
@Slf4j
public class TimerMsgCache {

    private static final long SECOND_TIMESTAMP_BOUNDARY = 10_000_000_000L;
    private static final int DEFAULT_POP_LIMIT = 64;

    /**
     * 原子弹出到期秒级时间桶 Lua 脚本
     * KEYS[1]: ZSet Key (XMSG:timer:buckets)
     * ARGV[1]: 当前秒级时间戳上限 (epochSecond)
     * ARGV[2]: 单次最大弹出桶数量 (如 64)
     */
    private static final String POP_DUE_BUCKETS_LUA =
            "local elements = redis.call('ZRANGEBYSCORE', KEYS[1], 0, tonumber(ARGV[1]), 'LIMIT', 0, tonumber(ARGV[2])) " +
            "if #elements > 0 then " +
            "  redis.call('ZREM', KEYS[1], unpack(elements)) " +
            "end " +
            "return elements";

    private static final DefaultRedisScript<List> POP_DUE_BUCKETS_SCRIPT;

    static {
        POP_DUE_BUCKETS_SCRIPT = new DefaultRedisScript<>();
        POP_DUE_BUCKETS_SCRIPT.setScriptText(POP_DUE_BUCKETS_LUA);
        POP_DUE_BUCKETS_SCRIPT.setResultType(List.class);
    }

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    public String getCacheKey() {
        return Constants.REDIS_KEY_TIMER_BUCKETS;
    }

    /**
     * 写入秒级时间桶索引（自动去重，同一秒多条消息仅占 1 个 ZSet 成员）
     */
    public void cacheSaveMsgTimePoint(long sendTimestamp) {
        long epochSecond = normalizeToEpochSecond(sendTimestamp);
        stringRedisTemplate.opsForZSet().add(getCacheKey(), String.valueOf(epochSecond), (double) epochSecond);
    }

    /**
     * 原子弹出所有 <= 当前秒级时间戳的到期时间桶
     */
    public List<String> getOnTimePointsFromCache() {
        return popDueTimeBuckets(System.currentTimeMillis(), DEFAULT_POP_LIMIT);
    }

    @SuppressWarnings("unchecked")
    public List<String> popDueTimeBuckets(long nowMillis, int limit) {
        long nowSec = normalizeToEpochSecond(nowMillis);
        try {
            List<String> result = stringRedisTemplate.execute(
                    POP_DUE_BUCKETS_SCRIPT,
                    Collections.singletonList(getCacheKey()),
                    String.valueOf(nowSec),
                    String.valueOf(Math.max(1, limit))
            );
            return result == null ? Collections.emptyList() : result;
        } catch (Exception e) {
            log.error("[TimerMsgCache] Lua 原子扫描到期时间桶异常", e);
            return Collections.emptyList();
        }
    }

    public static long normalizeToEpochMillis(Long rawTimestamp) {
        if (rawTimestamp == null) {
            return System.currentTimeMillis();
        }
        return rawTimestamp < SECOND_TIMESTAMP_BOUNDARY ? rawTimestamp * 1000L : rawTimestamp;
    }

    public static long normalizeToEpochSecond(long rawTimestamp) {
        return rawTimestamp < SECOND_TIMESTAMP_BOUNDARY ? rawTimestamp : rawTimestamp / 1000L;
    }
}
