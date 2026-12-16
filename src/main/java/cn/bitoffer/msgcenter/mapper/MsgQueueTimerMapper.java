package cn.bitoffer.msgcenter.mapper;

import cn.bitoffer.msgcenter.model.MsgQueueTimerModel;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

@Mapper
public interface MsgQueueTimerMapper {

    void save(@Param("msgQueueTimerModel") MsgQueueTimerModel msgQueueTimerModel);

    /**
     * 幂等插入或重置定时任务（支持同一 msgId 多次退避重试复用定时表）
     */
    void upsert(@Param("msgQueueTimerModel") MsgQueueTimerModel msgQueueTimerModel);

    /**
     * 分页查询到期定时消息，防止单秒洪峰拉爆内存
     */
    List<MsgQueueTimerModel> getOnTimeMsgsList(@Param("status") int status,
                                               @Param("nowTimestamp") long nowTimestamp,
                                               @Param("limit") int limit);

    /**
     * 参数化安全批量 CAS 更新定时任务状态，消除 SQL 注入与并发重复抢占
     */
    int batchCompareAndSetStatus(@Param("msgIds") List<String> msgIds,
                                 @Param("expectedStatus") int expectedStatus,
                                 @Param("targetStatus") int targetStatus);

    /**
     * 兜底恢复超时卡死在 PROCESSING 状态的僵尸定时消息
     */
    int resetStuckProcessingMsgs(@Param("processingStatus") int processingStatus,
                                 @Param("pendingStatus") int pendingStatus,
                                 @Param("timeoutSeconds") int timeoutSeconds);

    /**
     * 定时消息撤回 CAS（仅 PENDING=1 允许取消为 CANCELLED=6）
     */
    int cancelPendingTimer(@Param("msgId") String msgId,
                           @Param("pendingStatus") int pendingStatus,
                           @Param("cancelledStatus") int cancelledStatus);

    List<MsgQueueTimerModel> listRecentTimers(@Param("limit") int limit);

    long countDuePendingTimers(@Param("status") int status, @Param("nowTimestamp") long nowTimestamp);

    Long findOldestDuePendingTimestamp(@Param("status") int status, @Param("nowTimestamp") long nowTimestamp);

    void batchSetStatus(@Param("msgIdList") String msgIdList, @Param("status") int status);

    void setStatus(@Param("msgId") String msgId, @Param("status") int status);
}
