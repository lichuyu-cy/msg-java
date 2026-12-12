package cn.bitoffer.msgcenter.mapper;

import cn.bitoffer.msgcenter.model.MsgRecordModel;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;
import java.util.Map;

@Mapper
public interface MsgRecordMapper {

    void save(@Param("msgRecordModel") MsgRecordModel msgRecordModel);

    int insertIgnore(@Param("msgRecordModel") MsgRecordModel msgRecordModel);

    void setStatus(@Param("msgId") String msgId, @Param("status") int status);

    int compareAndSetStatus(@Param("msgId") String msgId,
                            @Param("expectedStatuses") List<Integer> expectedStatuses,
                            @Param("targetStatus") int targetStatus);

    int compareAndSetStatusWithProvider(@Param("msgId") String msgId,
                                        @Param("expectedStatuses") List<Integer> expectedStatuses,
                                        @Param("targetStatus") int targetStatus,
                                        @Param("provider") String provider);

    int updateReceiptStatus(@Param("msgId") String msgId,
                            @Param("targetStatus") int targetStatus,
                            @Param("provider") String provider,
                            @Param("receiptInfo") String receiptInfo);

    int updateRetryCountAndStatus(@Param("msgId") String msgId,
                                  @Param("newCount") int newCount,
                                  @Param("targetStatus") int targetStatus);

    void incrementRetryCount(@Param("msgId") String msgId, @Param("newCount") int newCount);

    MsgRecordModel getMsgById(@Param("msgId") String msgId);

    List<MsgRecordModel> searchRecords(@Param("msgId") String msgId,
                                       @Param("traceId") String traceId,
                                       @Param("batchId") String batchId,
                                       @Param("channel") Integer channel,
                                       @Param("status") Integer status,
                                       @Param("limit") int limit);

    List<Map<String, Object>> countGroupByStatus();

    List<Map<String, Object>> countGroupByChannelAndStatus();
}
