package cn.bitoffer.msgcenter.enums;

/**
 * 模板审核状态流转枚举：
 * PENDING(1 待审核) -> NORMAL(2 审核通过已生效) / REJECTED(3 审核驳回)
 * NORMAL(2) -> OFFLINE(4 已下线停用)
 * REJECTED(3) / OFFLINE(4) -> PENDING(1 重新提交审核)
 */
public enum TemplateStatus {
    TEMPLATE_STATUS_PENDING(1, "待审核"),
    TEMPLATE_STATUS_NORMAL(2, "已生效"),
    TEMPLATE_STATUS_REJECTED(3, "已驳回"),
    TEMPLATE_STATUS_OFFLINE(4, "已下线");

    private final int status;
    private final String desc;

    TemplateStatus(int status, String desc) {
        this.status = status;
        this.desc = desc;
    }

    public int getStatus() {
        return this.status;
    }

    public String getDesc() {
        return this.desc;
    }

    public static TemplateStatus fromStatus(int status) {
        for (TemplateStatus item : values()) {
            if (item.status == status) {
                return item;
            }
        }
        return null;
    }
}
