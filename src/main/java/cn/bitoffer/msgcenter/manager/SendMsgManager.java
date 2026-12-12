package cn.bitoffer.msgcenter.manager;

import cn.bitoffer.msgcenter.model.dto.DeadLetterMsgDTO;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;

public interface SendMsgManager {

    String SendToMysql(SendMsgReq sendMsgReq);

    String SendToMq(SendMsgReq sendMsgReq);

    String SendToTimer(SendMsgReq sendMsgReq);

    void SendToDlq(DeadLetterMsgDTO deadLetterMsg);
}
