package cn.bitoffer.msgcenter.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

@Mapper
public interface MsgRecordArchiveMapper {

    /**
     * 批量将超过保留期且处于终态（SUCCEED/FAILED/CANCELLED/DELIVERED/UNDELIVERED）的热表记录复制到冷归档表
     */
    int copyExpiredToArchive(@Param("retentionDays") int retentionDays, @Param("batchSize") int batchSize);

    /**
     * 安全删除已成功写入冷归档表的热表记录（基于 EXISTS 校验，确保绝不误删未归档数据）
     */
    int deleteArchivedFromHotTable(@Param("retentionDays") int retentionDays, @Param("batchSize") int batchSize);

    /**
     * 清理已完成/已取消的过期定时调度记录
     */
    int purgeExpiredTimerRecords(@Param("retentionDays") int retentionDays, @Param("batchSize") int batchSize);

    long countArchived();
}
