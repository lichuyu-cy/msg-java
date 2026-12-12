package cn.bitoffer.msgcenter.model.dto;

import lombok.Data;

import java.util.Map;

@Data
public class SendMsgReq {

    private String to;

    private String subject;

    private int priority;

    private String templateId;

    private Map<String, String> templateData;

    private Long sendTimestamp;

    private String msgID;

    /** 全链路 TraceId（自动从 HTTP Header / MDC 注入并透传至 Kafka 与异步消费端） */
    private String traceId;

    /** 所属批量任务 ID（批量拆包发送时自动填充） */
    private String batchId;

    /** 上游业务异步状态回调 Webhook URL（终态/送达回执时自动 HMAC 签名回调） */
    private String notifyUrl;
}
