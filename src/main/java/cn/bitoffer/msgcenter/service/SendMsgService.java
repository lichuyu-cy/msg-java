package cn.bitoffer.msgcenter.service;

import cn.bitoffer.msgcenter.model.dto.SendMsgReq;

public interface SendMsgService {

    String SendMsg(SendMsgReq sendMsgReq);

    /**
     * 撤回尚未触发的定时消息（CAS PENDING -> CANCELLED）
     */
    void cancelTimerMsg(String msgId);
}
