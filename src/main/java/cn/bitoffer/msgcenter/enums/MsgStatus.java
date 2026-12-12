package cn.bitoffer.msgcenter.enums;

/**
 * 消息全生命周期状态机枚举
 * 1: Pending(等待中)
 * 2: Processing(处理中)
 * 3: Succeed(三方网关受理成功)
 * 4: Failed(最终失败/进入死信)
 * 5: Retrying(退避重试中)
 * 6: Cancelled(定时消息已撤回取消)
 * 7: Delivered(运营商/三方回执确认最终送达)
 * 8: Undelivered(运营商/三方回执退信/未送达)
 */
public enum MsgStatus {
    Pending(1, "等待中"),
    Processiong(2, "处理中"),
    Succeed(3, "网关已受理"),
    Failed(4, "发送失败"),
    Retrying(5, "退避重试中"),
    Cancelled(6, "已撤回取消"),
    Delivered(7, "回执已送达"),
    Undelivered(8, "回执未送达");

    private final int status;
    private final String desc;

    MsgStatus(int status, String desc) {
        this.status = status;
        this.desc = desc;
    }

    public int getStatus() {
        return this.status;
    }

    public String getDesc() {
        return this.desc;
    }

    public boolean isTerminal() {
        return this == Succeed || this == Failed || this == Cancelled || this == Delivered || this == Undelivered;
    }

    public static MsgStatus fromStatus(int status) {
        for (MsgStatus item : values()) {
            if (item.status == status) {
                return item;
            }
        }
        return null;
    }
}
