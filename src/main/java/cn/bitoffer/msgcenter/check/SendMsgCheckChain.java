package cn.bitoffer.msgcenter.check;

import cn.bitoffer.msgcenter.enums.ChannelEnum;
import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.observability.DimensionMetricsTracker;
import cn.bitoffer.msgcenter.observability.ErrorCodeCatalog;
import cn.bitoffer.msgcenter.observability.MsgLifecycleRecorder;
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

    @Autowired(required = false)
    private DimensionMetricsTracker dimensionMetricsTracker;

    @Autowired(required = false)
    private ErrorCodeCatalog errorCodeCatalog;

    @Autowired(required = false)
    private MsgLifecycleRecorder lifecycleRecorder;

    public SendMsgCheckChain(List<SendMsgCheckHandler> handlers) {
        this.handlers = handlers;
    }

    public void execute(SendMsgCheckContext context) {
        for (SendMsgCheckHandler handler : handlers) {
            try {
                handler.check(context);
            } catch (BusinessException ex) {
                String handlerName = handler.getClass().getSimpleName();
                String sourceId = (context != null && context.getTemplate() != null
                        && StringUtils.isNotBlank(context.getTemplate().getSourceId()))
                        ? context.getTemplate().getSourceId()
                        : (context != null && context.getReq() != null && StringUtils.isNotBlank(context.getReq().getTemplateId())
                        ? "tpl:" + context.getReq().getTemplateId() : "UNKNOWN");
                String templateId = (context != null && context.getReq() != null)
                        ? StringUtils.defaultIfBlank(context.getReq().getTemplateId(), "UNKNOWN") : "UNKNOWN";
                String channelCode = (context != null && context.getTemplate() != null
                        && ChannelEnum.fromChannel(context.getTemplate().getChannel()) != null)
                        ? ChannelEnum.fromChannel(context.getTemplate().getChannel()).getCode() : "UNKNOWN";
                String prioName = (context != null && context.getReq() != null)
                        ? PriorityEnum.GetPriorityStr(context.getReq().getPriority()).toUpperCase() : "UNKNOWN";
                if (metricsCollector != null) {
                    metricsCollector.recordCheckRejected(handlerName, sourceId);
                }
                String structuredCode = errorCodeCatalog != null
                        ? errorCodeCatalog.classifyException(ex, handlerName) : String.valueOf(ex.getCode());
                if (dimensionMetricsTracker != null) {
                    dimensionMetricsTracker.recordCheckRejected(sourceId, templateId, prioName, channelCode, structuredCode);
                }
                if (lifecycleRecorder != null && context != null && context.getReq() != null
                        && StringUtils.isNotBlank(context.getReq().getMsgID())) {
                    lifecycleRecorder.record(context.getReq().getMsgID(), MsgLifecycleRecorder.EVT_CHECK_REJECTED,
                            structuredCode, handlerName + ": " + ex.getMessage());
                }
                throw ex;
            }
        }
    }

    public List<SendMsgCheckHandler> getHandlers() {
        return handlers;
    }
}
