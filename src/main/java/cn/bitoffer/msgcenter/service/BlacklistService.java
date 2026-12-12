package cn.bitoffer.msgcenter.service;

/**
 * Redis 黑名单校验与管理服务（支持来源方封禁与按渠道的接收方黑名单）
 */
public interface BlacklistService {

    /**
     * 单次 Lua 原子同时检查来源方黑名单与渠道接收方黑名单（2 RTT -> 1 RTT）
     * @return 0=放行, 1=命中来源方黑名单, 2=命中接收方黑名单
     */
    int checkBlacklistCombined(String sourceId, int channel, String recipient);

    boolean isSourceBlocked(String sourceId);

    boolean isRecipientBlocked(int channel, String recipient);

    void addSourceToBlacklist(String sourceId);

    void removeSourceFromBlacklist(String sourceId);

    void addRecipientToBlacklist(int channel, String recipient);

    void removeRecipientFromBlacklist(int channel, String recipient);
}
