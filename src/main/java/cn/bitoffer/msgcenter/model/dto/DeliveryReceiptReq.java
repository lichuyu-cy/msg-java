package cn.bitoffer.msgcenter.model.dto;

import lombok.Data;

/**
 * 三方运营商/网关送达回执 DTO（对应 POST /msg/receipt/{channel}）
 */
@Data
public class DeliveryReceiptReq {

    private String msgId;

    /** true=最终送达(Delivered=7), false=退信/未送达(Undelivered=8) */
    private boolean delivered;

    /** 供应商标识（如 ALIYUN_SMS / TENCENT_SMS / MOCK_SMS_PRIMARY） */
    private String provider;

    /** 运营商回执码（如 DELIVRD / UNDELIV / INVALID_NUMBER） */
    private String receiptCode;

    /** 回执详细描述 */
    private String receiptMessage;

    /** 运营商送达时间戳（毫秒） */
    private Long reportTimestamp;
}
