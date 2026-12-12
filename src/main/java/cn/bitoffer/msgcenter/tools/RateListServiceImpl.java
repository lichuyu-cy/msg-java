package cn.bitoffer.msgcenter.tools;

import cn.bitoffer.msgcenter.model.GlobalQuotaModel;
import cn.bitoffer.msgcenter.model.SourceQuotaModel;
import cn.bitoffer.msgcenter.service.QuotaService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.Arrays;
import java.util.Collections;

import static cn.bitoffer.msgcenter.constant.Constants.REDIS_KEY_RATE_LIMIT_COUNT;
import static cn.bitoffer.msgcenter.constant.Constants.REDIS_KEY_RATE_LIMIT_COUNT_TIMER;

/**
 * 基于 Redis Lua 脚本的来源方/全局两级原子限流服务
 * <p>
 * 解决原有实现三大缺陷：
 * 1. 两级联防：同时校验来源方配额与全局通道配额，避免多来源叠加击穿下游通道总上限
 * 2. 原子扣减与防误扣：两级都在阈值内才同时 INCR；任一级超限均不误扣另一级配额
 * 3. 防 Key 永不过期：INCR 与毫秒级 PEXPIRE 在单条 Lua 脚本中原子执行，并自愈无 TTL 的异常 Key
 */
@Service
@Slf4j
public class RateListServiceImpl implements RateLimitService {

    /**
     * 两级联合原子限流 Lua 脚本：
     * KEYS[1]: 来源方时间窗口计数 Key
     * KEYS[2]: 全局通道时间窗口计数 Key
     * ARGV[1]: 来源方限额阈值
     * ARGV[2]: 来源方 Key 过期时间 (ms)
     * ARGV[3]: 全局通道限额阈值
     * ARGV[4]: 全局通道 Key 过期时间 (ms)
     * 返回值：1=放行，-1=来源方限流，-2=全局通道限流
     */
    private static final String TWO_LEVEL_LUA =
            "local sLimit = tonumber(ARGV[1]) " +
            "local sTtl = tonumber(ARGV[2]) " +
            "local gLimit = tonumber(ARGV[3]) " +
            "local gTtl = tonumber(ARGV[4]) " +
            "local sCur = tonumber(redis.call('GET', KEYS[1]) or '0') " +
            "if sCur >= sLimit then return -1 end " +
            "local gCur = tonumber(redis.call('GET', KEYS[2]) or '0') " +
            "if gCur >= gLimit then return -2 end " +
            "local sNew = redis.call('INCR', KEYS[1]) " +
            "if sNew == 1 or redis.call('PTTL', KEYS[1]) < 0 then " +
            "  redis.call('PEXPIRE', KEYS[1], sTtl) " +
            "end " +
            "local gNew = redis.call('INCR', KEYS[2]) " +
            "if gNew == 1 or redis.call('PTTL', KEYS[2]) < 0 then " +
            "  redis.call('PEXPIRE', KEYS[2], gTtl) " +
            "end " +
            "return 1";

    /**
     * 单级原子限流 Lua 脚本（当仅配置全局配额或仅配置来源配额时使用）
     * 返回值：1=放行，0=限流
     */
    private static final String SINGLE_LEVEL_LUA =
            "local limit = tonumber(ARGV[1]) " +
            "local ttl = tonumber(ARGV[2]) " +
            "local cur = tonumber(redis.call('GET', KEYS[1]) or '0') " +
            "if cur >= limit then return 0 end " +
            "local newVal = redis.call('INCR', KEYS[1]) " +
            "if newVal == 1 or redis.call('PTTL', KEYS[1]) < 0 then " +
            "  redis.call('PEXPIRE', KEYS[1], ttl) " +
            "end " +
            "return 1";

    private static final DefaultRedisScript<Long> TWO_LEVEL_SCRIPT;
    private static final DefaultRedisScript<Long> SINGLE_LEVEL_SCRIPT;

    static {
        TWO_LEVEL_SCRIPT = new DefaultRedisScript<>();
        TWO_LEVEL_SCRIPT.setScriptText(TWO_LEVEL_LUA);
        TWO_LEVEL_SCRIPT.setResultType(Long.class);

        SINGLE_LEVEL_SCRIPT = new DefaultRedisScript<>();
        SINGLE_LEVEL_SCRIPT.setScriptText(SINGLE_LEVEL_LUA);
        SINGLE_LEVEL_SCRIPT.setResultType(Long.class);
    }

    @Autowired
    private QuotaService quotaService;

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    @Override
    public boolean isRequestAllowed(String sourceId, int channel, boolean isTimerMsg) {
        return checkTwoLevelQuota(sourceId, channel, isTimerMsg).isAllowed();
    }

    @Override
    public RateLimitDecision checkTwoLevelQuota(String sourceId, int channel, boolean isTimerMsg) {
        SourceQuotaModel sourceQuota = quotaService.getSourceQuotaWithCache(sourceId, channel);
        GlobalQuotaModel globalQuota = quotaService.getGlobalQuotaWithCache(channel);

        boolean hasSource = sourceQuota != null && sourceQuota.getNum() > 0 && sourceQuota.getUnit() > 0;
        boolean hasGlobal = globalQuota != null && globalQuota.getNum() > 0 && globalQuota.getUnit() > 0;

        if (!hasSource && !hasGlobal) {
            log.warn("[RateLimit] 未查到来源或全局配额配置，默认拒绝: sourceId={}, channel={}", sourceId, channel);
            return RateLimitDecision.reject("未配置该渠道的发送限额，禁止发送");
        }

        String prefix = isTimerMsg ? REDIS_KEY_RATE_LIMIT_COUNT_TIMER : REDIS_KEY_RATE_LIMIT_COUNT;
        long nowMs = System.currentTimeMillis();

        if (hasSource && hasGlobal) {
            long sourceWindow = nowMs / sourceQuota.getUnit();
            long globalWindow = nowMs / globalQuota.getUnit();
            String sourceKey = String.format("%s:source:%s:%d:%d", prefix, sourceId, channel, sourceWindow);
            String globalKey = String.format("%s:global:%d:%d", prefix, channel, globalWindow);

            long sourceTtlMs = computeSafeTtlMs(sourceQuota.getUnit());
            long globalTtlMs = computeSafeTtlMs(globalQuota.getUnit());

            Long res = stringRedisTemplate.execute(
                    TWO_LEVEL_SCRIPT,
                    Arrays.asList(sourceKey, globalKey),
                    String.valueOf(sourceQuota.getNum()),
                    String.valueOf(sourceTtlMs),
                    String.valueOf(globalQuota.getNum()),
                    String.valueOf(globalTtlMs)
            );
            if (res == null) {
                return RateLimitDecision.reject("限流脚本执行异常");
            }
            if (res == -1L) {
                log.warn("[RateLimit] 触发来源方限额拦截: sourceId={}, channel={}, limit={}/{}ms",
                        sourceId, channel, sourceQuota.getNum(), sourceQuota.getUnit());
                return RateLimitDecision.reject("触发来源方发送限额，请稍后重试");
            }
            if (res == -2L) {
                log.warn("[RateLimit] 触发全局通道限额拦截: sourceId={}, channel={}, limit={}/{}ms",
                        sourceId, channel, globalQuota.getNum(), globalQuota.getUnit());
                return RateLimitDecision.reject("触发全局通道总限额，请稍后重试");
            }
            return RateLimitDecision.allow();
        }

        // 仅配置了其中一级配额
        int limit = hasSource ? sourceQuota.getNum() : globalQuota.getNum();
        int unit = hasSource ? sourceQuota.getUnit() : globalQuota.getUnit();
        long window = nowMs / unit;
        String key = hasSource
                ? String.format("%s:source:%s:%d:%d", prefix, sourceId, channel, window)
                : String.format("%s:global:%d:%d", prefix, channel, window);

        Long res = stringRedisTemplate.execute(
                SINGLE_LEVEL_SCRIPT,
                Collections.singletonList(key),
                String.valueOf(limit),
                String.valueOf(computeSafeTtlMs(unit))
        );
        if (res != null && res == 1L) {
            return RateLimitDecision.allow();
        }
        String level = hasSource ? "来源方" : "全局通道";
        log.warn("[RateLimit] 触发{}限额拦截: sourceId={}, channel={}, limit={}/{}ms",
                level, sourceId, channel, limit, unit);
        return RateLimitDecision.reject("触发" + level + "发送限额，请稍后重试");
    }

    /**
     * 计算安全的毫秒级过期时间：窗口时长 + 1s 缓冲，确保同一时间片内 Key 不过早失效，窗口结束后自动回收
     */
    private long computeSafeTtlMs(long unitMs) {
        return Math.max(1000L, unitMs + 1000L);
    }
}
