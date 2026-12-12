package cn.bitoffer.msgcenter.exception;

/**
 * 自定义错误码
 */
public enum ErrorCode {

    SUCCESS(0, "ok"),
    PARAMS_ERROR(40000, "请求参数错误"),
    RateLimit_ERROR(40002, "限流异常"),
    TEMPLATE_STATUS_ERROR(40003, "模板状态异常"),
    PUSH_MSG_ERROR(40004, "推送消息异常"),
    BLACKLIST_ERROR(40005, "命中黑名单拦截"),
    SYSTEM_ERROR(50000, "系统内部异常"),
    CIRCUIT_BREAK_ERROR(50003, "三方通道熔断或流控降级"),
    DEAD_LETTER_ERROR(50004, "死信消息处理异常"),
    ;

    private final int code;
    private final String message;

    ErrorCode(int code, String message) {
        this.code = code;
        this.message = message;
    }

    public int getCode() {
        return code;
    }

    public String getMessage() {
        return message;
    }
}
