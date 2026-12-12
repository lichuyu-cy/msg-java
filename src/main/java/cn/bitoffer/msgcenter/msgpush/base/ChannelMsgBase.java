package cn.bitoffer.msgcenter.msgpush.base;

import lombok.Data;

import java.util.Map;

@Data
public class ChannelMsgBase {

    private String msgId;

    private String to;

    private String subject;

    private String content;

    private int priority;

    private String templateId;

    private String relTemplateId;

    private String signName;

    private Map<String, String> templateData;

    private String notifyURL;

    private String traceId;

    /** 实际执行发送的供应商标识（由多供应商路由器回填） */
    private String executedProvider;
}
