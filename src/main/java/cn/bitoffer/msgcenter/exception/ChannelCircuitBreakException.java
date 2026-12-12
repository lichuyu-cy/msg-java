package cn.bitoffer.msgcenter.exception;

import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeException;

/**
 * Sentinel 通道熔断或流控降级异常（可退避重试）
 */
public class ChannelCircuitBreakException extends BusinessException {

    private final String resourceName;
    private final boolean degraded;

    public ChannelCircuitBreakException(String resourceName, BlockException cause) {
        super(ErrorCode.CIRCUIT_BREAK_ERROR,
                (cause instanceof DegradeException ? "三方通道触发熔断降级: " : "三方通道触发出口流控: ") + resourceName);
        this.resourceName = resourceName;
        this.degraded = cause instanceof DegradeException;
    }

    public String getResourceName() {
        return resourceName;
    }

    public boolean isDegraded() {
        return degraded;
    }
}
