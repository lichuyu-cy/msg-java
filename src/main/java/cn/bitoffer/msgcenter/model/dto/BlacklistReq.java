package cn.bitoffer.msgcenter.model.dto;

import lombok.Data;

/**
 * 黑名单管理请求 DTO
 */
@Data
public class BlacklistReq {

    /**
     * 类型：source（来源方）或 to（接收方）
     */
    private String type;

    /**
     * 当 type=to 时对应的渠道（1:邮件 2:短信 3:飞书）
     */
    private Integer channel;

    /**
     * 目标值（sourceId 或具体邮箱/手机号/飞书ID）
     */
    private String value;
}
