package cn.bitoffer.msgcenter.check;

import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import lombok.Data;

/**
 * 消息发送前置校验责任链共享上下文
 */
@Data
public class SendMsgCheckContext {

    private final SendMsgReq req;

    /**
     * 由模板校验节点查询并挂载，供后续黑名单、限流及持久化复用，避免重复查缓存/DB
     */
    private TemplateModel template;

    /**
     * 是否为定时消息
     */
    private boolean timerMsg;

    /**
     * 统一归一化为毫秒级时间戳的定时发送时间
     */
    private Long normalizedSendTimestampMs;

    public SendMsgCheckContext(SendMsgReq req) {
        this.req = req;
    }
}
