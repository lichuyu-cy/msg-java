package cn.bitoffer.msgcenter.model;

import cn.bitoffer.common.model.BaseModel;
import lombok.Data;
import lombok.EqualsAndHashCode;

import java.io.Serializable;

@Data
@EqualsAndHashCode(callSuper = true)
public class MsgRecordModel extends BaseModel implements Serializable {

    private Long id;

    private String msgId;

    private String sourceId;

    private int channel;

    private String subject;

    private String to;

    private String templateId;

    private String templateData;

    private int status;

    private int retryCount;

    private String traceId;

    private String batchId;

    private String notifyUrl;

    private String provider;

    private String receiptInfo;
}
