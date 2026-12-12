package cn.bitoffer.msgcenter.service;

import cn.bitoffer.msgcenter.model.GlobalQuotaModel;
import cn.bitoffer.msgcenter.model.SourceQuotaModel;

/**
 * 限额配额配置服务（采用 Cache-Aside：先更新 DB 再删缓存 + TTL 兜底 + 空值防穿透）
 */
public interface QuotaService {

    GlobalQuotaModel getGlobalQuotaWithCache(int channel);

    SourceQuotaModel getSourceQuotaWithCache(String sourceId, int channel);

    void saveOrUpdateGlobalQuota(GlobalQuotaModel globalQuotaModel);

    void saveOrUpdateSourceQuota(SourceQuotaModel sourceQuotaModel);

    void deleteSourceQuota(String sourceId, int channel);

    /** 主动淘汰全局通道配额 L1/L2 缓存 */
    void evictGlobalQuotaCache(int channel);

    /** 主动淘汰来源方通道配额 L1/L2 缓存 */
    void evictSourceQuotaCache(String sourceId, int channel);

    /** 仅淘汰配额进程内 L1 本地缓存 */
    void evictGlobalLocalCacheOnly(int channel);

    /** 仅淘汰来源方配额进程内 L1 本地缓存 */
    void evictSourceLocalCacheOnly(String sourceId, int channel);
}
