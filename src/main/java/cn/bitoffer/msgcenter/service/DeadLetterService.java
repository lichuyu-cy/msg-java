package cn.bitoffer.msgcenter.service;

import cn.bitoffer.msgcenter.model.DeadLetterModel;

import java.util.List;
import java.util.Map;

/**
 * 死信消息查询、dry-run 预检与受控批量重放补偿服务
 */
public interface DeadLetterService {

    List<DeadLetterModel> listPendingDeadLetters(int limit);

    void replayDeadLetter(String msgId);

    /**
     * 按过滤条件预检死信集合，统计将重放条数、已发送成功跳过条数、黑名单跳过条数与下线模板跳过条数，签发短期 dryRunToken。
     */
    Map<String, Object> dryRunReplay(Integer channel, String errorCode, Long fromEpochMs, Long toEpochMs, int limit);

    /**
     * 凭有效 dryRunToken 执行受控批量重放，逐条走幂等校验、黑名单与模板状态复核及状态机 CAS，严禁重复发送已成功消息。
     */
    Map<String, Object> batchReplayWithDryRun(String dryRunToken, Integer channel, String errorCode,
                                              Long fromEpochMs, Long toEpochMs, int limit, String operator);
}
