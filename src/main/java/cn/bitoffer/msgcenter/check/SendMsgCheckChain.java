package cn.bitoffer.msgcenter.check;

import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.observability.MsgMetricsCollector;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * 消息发送前置校验责任链编排器
 * Spring 自动按 @Order 顺序注入全部 SendMsgCheckHandler 实现类
 */
@Component
@Slf4j
public class SendMsgCheckChain {

    private final List<SendMsgCheckHandler> handlers;

    @Autowired(required = false)
    private MsgMetricsCollector metricsCollector;

    public SendMsgCheckChain(List<SendMsgCheckHandler> handlers) {
        this.handlers = handlers;
    }

    public void execute(SendMsgCheckContext context) {
        for (SendMsgCheckHandler handler : handlers) {
            try {
                handler.check(context);
            } catch (BusinessException ex) {
                if (metricsCollector != null) {
                    String sourceId = (context != null && context.getTemplate() != null
                            && StringUtils.isNotBlank(context.getTemplate().getSourceId()))
                            ? context.getTemplate().getSourceId()
                            : (context != null && context.getReq() != null && StringUtils.isNotBlank(context.getReq().getTemplateId())
                            ? "tpl:" + context.getReq().getTemplateId() : "UNKNOWN");
                    metricsCollector.recordCheckRejected(handler.getClass().getSimpleName(), sourceId);
                }
                throw ex;
            }
        }
    }

    public List<SendMsgCheckHandler> getHandlers() {
        return handlers;
    }
}
