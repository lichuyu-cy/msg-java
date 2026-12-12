package cn.bitoffer.msgcenter.model.dto;

import lombok.Data;

import java.io.Serializable;

/**
 * Kafka 死信队列传输载体
 */
@Data
public class DeadLetterMsgDTO implements Serializable {

    private String msgId;

    private String sourceId;

    private int channel;

    private int originalPriority;

    private SendMsgReq sendMsgReq;

    private int retryCount;

    private String errorCode;

    private String errorReason;

    private long deadLetterTimestamp;
}
