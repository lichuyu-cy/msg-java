package cn.bitoffer.msgcenter.tools;

import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.model.MsgRecordModel;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;

import java.util.List;

public interface MsgRecordService {

    MsgRecordModel GetMsgRecordWithCache(String msgId);

    void CreateMsgRecord(String msgId, SendMsgReq sendMsgReq, TemplateModel tp, MsgStatus status);

    boolean tryInsertProcessingRecord(String msgId, SendMsgReq sendMsgReq, TemplateModel tp);

    void CreateOrUpdateMsgRecord(String msgId, SendMsgReq sendMsgReq, TemplateModel tp, MsgStatus status);

    boolean compareAndSetStatus(String msgId, List<Integer> expectedStatuses, MsgStatus targetStatus);

    boolean compareAndSetStatusWithProvider(String msgId, List<Integer> expectedStatuses, MsgStatus targetStatus, String provider);

    void updateRetryCountAndStatus(String msgId, int newCount, MsgStatus targetStatus);

    void evictMsgRecordCache(String msgId);
}
