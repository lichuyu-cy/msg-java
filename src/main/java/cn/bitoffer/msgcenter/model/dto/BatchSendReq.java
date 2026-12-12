package cn.bitoffer.msgcenter.model.dto;

import lombok.Data;

import java.util.List;
import java.util.Map;

/**
 * 批量发送消息请求（支持公共模板参数 + 接收人个性化覆盖参数）
 */
@Data
public class BatchSendReq {

    private String templateId;

    private String subject;

    private int priority;

    private Long sendTimestamp;

    /** 上游异步状态回调 URL（应用于本批所有子消息） */
    private String notifyUrl;

    /** 公共模板参数（所有接收人共享） */
    private Map<String, String> commonTemplateData;

    /** 接收方列表（可传纯地址列表，或带个性化参数的 RecipientItem 列表） */
    private List<RecipientItem> recipients;

    @Data
    public static class RecipientItem {
        private String to;
        private Map<String, String> templateData;
    }
}
