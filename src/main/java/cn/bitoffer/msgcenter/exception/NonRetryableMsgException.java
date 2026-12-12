package cn.bitoffer.msgcenter.exception;

/**
 * 不可恢复的业务致命异常（如模板不存在、渠道配置非法）：
 * 无需无意义消耗退避重试次数，直接收敛为终态失败并转入 DLQ 死信队列
 */
public class NonRetryableMsgException extends BusinessException {

    public NonRetryableMsgException(ErrorCode errorCode, String message) {
        super(errorCode, message);
    }
}
