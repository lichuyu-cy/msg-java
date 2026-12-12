package cn.bitoffer.msgcenter.model;

import cn.bitoffer.common.model.BaseModel;
import lombok.Data;
import lombok.EqualsAndHashCode;

import java.io.Serializable;

/**
 * 死信消息归档模型（对应 t_msg_dead_letter）
 */
@Data
@EqualsAndHashCode(callSuper = true)
public class DeadLetterModel extends BaseModel implements Serializable {

    private Long id;

    private String msgId;

    private String sourceId;

    private int channel;

    private int priority;

    private String reqJson;

    private int retryCount;

    private String errorCode;

    private String errorReason;

    /**
     * 0: 待人工处理, 1: 已重放补偿
     */
    private int status;
}
