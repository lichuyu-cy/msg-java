package cn.bitoffer.msgcenter.service.impl;

import cn.bitoffer.msgcenter.common.cache.LocalConfigCache;
import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.enums.ChannelEnum;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.mapper.GlobalQuotaMapper;
import cn.bitoffer.msgcenter.mapper.SourceQuotaMapper;
import cn.bitoffer.msgcenter.model.GlobalQuotaModel;
import cn.bitoffer.msgcenter.model.SourceQuotaModel;
import cn.bitoffer.msgcenter.observability.ConfigChangelogRecorder;
import cn.bitoffer.msgcenter.service.QuotaService;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 配额配置两级缓存（5s 本地 L1 + Redis L2 Cache-Aside）实现：
 * 1. 来源方配额与全局通道配额正交拆分为独立 Key
 * 2. 热路径命中本地 L1 缓存直接省去 2 次 Redis RTT，写路径先更新 DB 再删 Redis L2 并淘汰 L1
 * 3. 空值哨兵 "__NULL__" 拦截未配置独立来源配额时的 DB 穿透
 */
@Service
@Slf4j
public class QuotaServiceImpl implements QuotaService {

    private static final long BASE_CACHE_TTL_SECONDS = 300L;
    private static final long JITTER_TTL_SECONDS = 60L;
    private static final long NULL_CACHE_TTL_SECONDS = 60L;
    private static final long LOCAL_L1_TTL_MS = 5_000L;

    private final LocalConfigCache<GlobalQuotaModel> globalLocalCache = new LocalConfigCache<>(LOCAL_L1_TTL_MS, 64);
    private final LocalConfigCache<SourceQuotaModel> sourceLocalCache = new LocalConfigCache<>(LOCAL_L1_TTL_MS, 2048);

    @Autowired
    private GlobalQuotaMapper globalQuotaMapper;

    @Autowired
    private SourceQuotaMapper sourceQuotaMapper;

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired(required = false)
    private ConfigChangelogRecorder configChangelogRecorder;

    @Override
    public GlobalQuotaModel getGlobalQuotaWithCache(int channel) {
        if (!sendMsgConf.isOpenCache()) {
            return globalQuotaMapper.getGlobalQuota(channel);
        }

        String cacheKey = buildGlobalQuotaKey(channel);
        LocalConfigCache.CacheLookup<GlobalQuotaModel> l1 = globalLocalCache.get(cacheKey);
        if (l1.isHit()) {
            return l1.getValue();
        }

        String cached = stringRedisTemplate.opsForValue().get(cacheKey);
        if (Constants.CACHE_NULL_SENTINEL.equals(cached)) {
            globalLocalCache.put(cacheKey, null);
            return null;
        }
        if (StringUtils.isNotBlank(cached)) {
            GlobalQuotaModel model = JSONUtil.parseObject(cached, GlobalQuotaModel.class);
            if (model != null) {
                globalLocalCache.put(cacheKey, model);
                return model;
            }
        }

        GlobalQuotaModel dbModel = globalQuotaMapper.getGlobalQuota(channel);
        if (dbModel != null) {
            stringRedisTemplate.opsForValue().set(cacheKey, JSONUtil.toJsonString(dbModel), nextJitterTtl());
            globalLocalCache.put(cacheKey, dbModel);
        } else {
            stringRedisTemplate.opsForValue().set(cacheKey, Constants.CACHE_NULL_SENTINEL, Duration.ofSeconds(NULL_CACHE_TTL_SECONDS));
            globalLocalCache.put(cacheKey, null);
        }
        return dbModel;
    }

    @Override
    public SourceQuotaModel getSourceQuotaWithCache(String sourceId, int channel) {
        if (StringUtils.isBlank(sourceId)) {
            return null;
        }
        if (!sendMsgConf.isOpenCache()) {
            return sourceQuotaMapper.getSourceQuota(channel, sourceId);
        }

        String cacheKey = buildSourceQuotaKey(sourceId, channel);
        LocalConfigCache.CacheLookup<SourceQuotaModel> l1 = sourceLocalCache.get(cacheKey);
        if (l1.isHit()) {
            return l1.getValue();
        }

        String cached = stringRedisTemplate.opsForValue().get(cacheKey);
        if (Constants.CACHE_NULL_SENTINEL.equals(cached)) {
            sourceLocalCache.put(cacheKey, null);
            return null;
        }
        if (StringUtils.isNotBlank(cached)) {
            SourceQuotaModel model = JSONUtil.parseObject(cached, SourceQuotaModel.class);
            if (model != null) {
                sourceLocalCache.put(cacheKey, model);
                return model;
            }
        }

        SourceQuotaModel dbModel = sourceQuotaMapper.getSourceQuota(channel, sourceId);
        if (dbModel != null) {
            stringRedisTemplate.opsForValue().set(cacheKey, JSONUtil.toJsonString(dbModel), nextJitterTtl());
            sourceLocalCache.put(cacheKey, dbModel);
        } else {
            stringRedisTemplate.opsForValue().set(cacheKey, Constants.CACHE_NULL_SENTINEL, Duration.ofSeconds(NULL_CACHE_TTL_SECONDS));
            sourceLocalCache.put(cacheKey, null);
        }
        return dbModel;
    }

    @Override
    public void saveOrUpdateGlobalQuota(GlobalQuotaModel globalQuotaModel) {
        validateQuotaParams(globalQuotaModel.getChannel(), globalQuotaModel.getNum(), globalQuotaModel.getUnit());
        GlobalQuotaModel before = configChangelogRecorder != null
                ? globalQuotaMapper.getGlobalQuota(globalQuotaModel.getChannel()) : null;
        // Cache-Aside：1. 先更新 DB  2. 再删除 Redis L2 并淘汰本地 L1
        globalQuotaMapper.upsert(globalQuotaModel);
        evictGlobalQuotaCache(globalQuotaModel.getChannel());
        if (configChangelogRecorder != null) {
            configChangelogRecorder.record("GLOBAL_QUOTA", String.valueOf(globalQuotaModel.getChannel()),
                    before, globalQuotaModel, "admin");
        }
        log.info("[Cache-Aside] 更新全局配额并失效 L1/L2 缓存: channel={}, num={}, unit={}ms",
                globalQuotaModel.getChannel(), globalQuotaModel.getNum(), globalQuotaModel.getUnit());
    }

    @Override
    public void saveOrUpdateSourceQuota(SourceQuotaModel sourceQuotaModel) {
        if (StringUtils.isBlank(sourceQuotaModel.getSourceId())) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "sourceId 不能为空");
        }
        validateQuotaParams(sourceQuotaModel.getChannel(), sourceQuotaModel.getNum(), sourceQuotaModel.getUnit());
        SourceQuotaModel before = configChangelogRecorder != null
                ? sourceQuotaMapper.getSourceQuota(sourceQuotaModel.getChannel(), sourceQuotaModel.getSourceId()) : null;

        int updated = sourceQuotaMapper.update(sourceQuotaModel);
        if (updated == 0) {
            sourceQuotaMapper.save(sourceQuotaModel);
        }
        evictSourceQuotaCache(sourceQuotaModel.getSourceId(), sourceQuotaModel.getChannel());
        if (configChangelogRecorder != null) {
            String bizKey = sourceQuotaModel.getSourceId() + ":" + sourceQuotaModel.getChannel();
            configChangelogRecorder.record("SOURCE_QUOTA", bizKey, before, sourceQuotaModel, "admin");
        }
        log.info("[Cache-Aside] 更新来源方配额并失效 L1/L2 缓存: sourceId={}, channel={}, num={}, unit={}ms",
                sourceQuotaModel.getSourceId(), sourceQuotaModel.getChannel(), sourceQuotaModel.getNum(), sourceQuotaModel.getUnit());
    }

    @Override
    public void deleteSourceQuota(String sourceId, int channel) {
        if (StringUtils.isBlank(sourceId)) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "sourceId 不能为空");
        }
        SourceQuotaModel before = configChangelogRecorder != null
                ? sourceQuotaMapper.getSourceQuota(channel, sourceId) : null;
        sourceQuotaMapper.deleteBySourceAndChannel(sourceId, channel);
        evictSourceQuotaCache(sourceId, channel);
        if (configChangelogRecorder != null) {
            configChangelogRecorder.record("SOURCE_QUOTA", sourceId + ":" + channel, before, null, "admin");
        }
        log.info("[Cache-Aside] 删除来源方配额并失效 L1/L2 缓存: sourceId={}, channel={}", sourceId, channel);
    }

    @Override
    public void evictGlobalQuotaCache(int channel) {
        String key = buildGlobalQuotaKey(channel);
        globalLocalCache.evict(key);
        if (sendMsgConf.isOpenCache()) {
            stringRedisTemplate.delete(key);
        }
    }

    @Override
    public void evictSourceQuotaCache(String sourceId, int channel) {
        String key = buildSourceQuotaKey(sourceId, channel);
        sourceLocalCache.evict(key);
        if (sendMsgConf.isOpenCache()) {
            stringRedisTemplate.delete(key);
        }
    }

    @Override
    public void evictGlobalLocalCacheOnly(int channel) {
        globalLocalCache.evict(buildGlobalQuotaKey(channel));
    }

    @Override
    public void evictSourceLocalCacheOnly(String sourceId, int channel) {
        sourceLocalCache.evict(buildSourceQuotaKey(sourceId, channel));
    }

    private void validateQuotaParams(int channel, int num, int unit) {
        if (ChannelEnum.fromChannel(channel) == null) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "非法的推送渠道 channel=" + channel);
        }
        if (num <= 0 || unit <= 0) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "限额 num 与时间窗口 unit(ms) 必须大于 0");
        }
    }

    private String buildGlobalQuotaKey(int channel) {
        return Constants.REDIS_KEY_GLOBAL_QUOTA + channel;
    }

    private String buildSourceQuotaKey(String sourceId, int channel) {
        return Constants.REDIS_KEY_SOURCE_QUOTA + sourceId + ":" + channel;
    }

    private Duration nextJitterTtl() {
        long jitter = ThreadLocalRandom.current().nextLong(0, JITTER_TTL_SECONDS);
        return Duration.ofSeconds(BASE_CACHE_TTL_SECONDS + jitter);
    }
}
