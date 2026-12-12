package cn.bitoffer.msgcenter.service.impl;

import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.observability.ConfigChangelogRecorder;
import cn.bitoffer.msgcenter.service.BlacklistService;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.Arrays;

/**
 * 基于 Redis Set + 单次合并 Lua 的 O(1) 实时黑名单实现
 */
@Service
@Slf4j
public class BlacklistServiceImpl implements BlacklistService {

    /**
     * 单次网络往返同时校验来源方与接收方黑名单
     * KEYS[1]: 来源黑名单 Set, KEYS[2]: 渠道接收方黑名单 Set
     * ARGV[1]: sourceId, ARGV[2]: recipient
     * 返回值: 0=放行, 1=命中来源方黑名单, 2=命中接收方黑名单
     */
    private static final String COMBINED_BLACKLIST_LUA =
            "if ARGV[1] ~= '' and redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 1 then return 1 end " +
            "if ARGV[2] ~= '' and redis.call('SISMEMBER', KEYS[2], ARGV[2]) == 1 then return 2 end " +
            "return 0";

    private static final DefaultRedisScript<Long> COMBINED_SCRIPT;

    static {
        COMBINED_SCRIPT = new DefaultRedisScript<>();
        COMBINED_SCRIPT.setScriptText(COMBINED_BLACKLIST_LUA);
        COMBINED_SCRIPT.setResultType(Long.class);
    }

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    @Autowired(required = false)
    private ConfigChangelogRecorder configChangelogRecorder;

    @Override
    public int checkBlacklistCombined(String sourceId, int channel, String recipient) {
        Long res = stringRedisTemplate.execute(
                COMBINED_SCRIPT,
                Arrays.asList(Constants.REDIS_KEY_BLACKLIST_SOURCE, buildRecipientBlacklistKey(channel)),
                StringUtils.defaultString(sourceId, ""),
                StringUtils.defaultString(recipient, "")
        );
        return res == null ? 0 : res.intValue();
    }

    @Override
    public boolean isSourceBlocked(String sourceId) {
        if (StringUtils.isBlank(sourceId)) {
            return false;
        }
        Boolean member = stringRedisTemplate.opsForSet().isMember(Constants.REDIS_KEY_BLACKLIST_SOURCE, sourceId);
        return Boolean.TRUE.equals(member);
    }

    @Override
    public boolean isRecipientBlocked(int channel, String recipient) {
        if (StringUtils.isBlank(recipient)) {
            return false;
        }
        Boolean member = stringRedisTemplate.opsForSet().isMember(buildRecipientBlacklistKey(channel), recipient);
        return Boolean.TRUE.equals(member);
    }

    @Override
    public void addSourceToBlacklist(String sourceId) {
        if (StringUtils.isNotBlank(sourceId)) {
            stringRedisTemplate.opsForSet().add(Constants.REDIS_KEY_BLACKLIST_SOURCE, sourceId);
            if (configChangelogRecorder != null) {
                configChangelogRecorder.record("BLACKLIST", "source:" + sourceId, "ALLOWED", "BLOCKED", "admin");
            }
            log.info("[Blacklist] 来源方已加入黑名单: sourceId={}", sourceId);
        }
    }

    @Override
    public void removeSourceFromBlacklist(String sourceId) {
        if (StringUtils.isNotBlank(sourceId)) {
            stringRedisTemplate.opsForSet().remove(Constants.REDIS_KEY_BLACKLIST_SOURCE, sourceId);
            if (configChangelogRecorder != null) {
                configChangelogRecorder.record("BLACKLIST", "source:" + sourceId, "BLOCKED", "ALLOWED", "admin");
            }
            log.info("[Blacklist] 来源方已移出黑名单: sourceId={}", sourceId);
        }
    }

    @Override
    public void addRecipientToBlacklist(int channel, String recipient) {
        if (StringUtils.isNotBlank(recipient)) {
            stringRedisTemplate.opsForSet().add(buildRecipientBlacklistKey(channel), recipient);
            if (configChangelogRecorder != null) {
                configChangelogRecorder.record("BLACKLIST", "to:" + channel + ":" + recipient, "ALLOWED", "BLOCKED", "admin");
            }
            log.info("[Blacklist] 接收方已加入黑名单: channel={}, recipient={}", channel, recipient);
        }
    }

    @Override
    public void removeRecipientFromBlacklist(int channel, String recipient) {
        if (StringUtils.isNotBlank(recipient)) {
            stringRedisTemplate.opsForSet().remove(buildRecipientBlacklistKey(channel), recipient);
            if (configChangelogRecorder != null) {
                configChangelogRecorder.record("BLACKLIST", "to:" + channel + ":" + recipient, "BLOCKED", "ALLOWED", "admin");
            }
            log.info("[Blacklist] 接收方已移出黑名单: channel={}, recipient={}", channel, recipient);
        }
    }

    private String buildRecipientBlacklistKey(int channel) {
        return Constants.REDIS_KEY_BLACKLIST_TO_PREFIX + channel;
    }
}
