package cn.bitoffer.msgcenter.retry;

import cn.bitoffer.msgcenter.callback.UpstreamCallbackService;
import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.enums.ChannelEnum;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ChannelCircuitBreakException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.exception.NonRetryableMsgException;
import cn.bitoffer.msgcenter.manager.SendMsgManager;
import cn.bitoffer.msgcenter.mapper.BatchTaskMapper;
import cn.bitoffer.msgcenter.mapper.MsgRecordMapper;
import cn.bitoffer.msgcenter.model.MsgRecordModel;
import cn.bitoffer.msgcenter.model.dto.DeadLetterMsgDTO;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.observability.DimensionMetricsTracker;
import cn.bitoffer.msgcenter.observability.ErrorCodeCatalog;
import cn.bitoffer.msgcenter.observability.MsgLifecycleRecorder;
import cn.bitoffer.msgcenter.tools.MsgRecordService;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * 失败恢复与死信决策协调器：
 * 1. 不可恢复异常（NonRetryableMsgException）直接收敛为终态失败并转入 DLQ
 * 2. Sentinel 熔断或三方瞬时失败，且 retryCount < maxRetryCount：
 *    按阶梯退避策略（5s -> 15s -> 30s -> 60s -> 120s）复用“MySQL + Redis ZSet 定时引擎”延迟调度，
 *    到期后自动投递至独立 Kafka retry-topic，做到 0 线程阻塞、不打爆下游网关、重启不丢重试任务
 * 3. 重试超限（retryCount >= maxRetryCount）：状态机收敛为 FAILED 并投递 Kafka dlq-topic
 */
@Component
@Slf4j
public class RetryAndDlqCoordinator {

    @Autowired
    private MsgRecordMapper msgRecordMapper;

    @Autowired
    private MsgRecordService msgRecordService;

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired
    private SendMsgManager sendMsgManager;

    @Autowired(required = false)
    private BatchTaskMapper batchTaskMapper;

    @Autowired(required = false)
    private UpstreamCallbackService upstreamCallbackService;

    @Autowired(required = false)
    private MsgLifecycleRecorder lifecycleRecorder;

    @Autowired(required = false)
    private DimensionMetricsTracker dimensionMetricsTracker;

    @Autowired(required = false)
    private ErrorCodeCatalog errorCodeCatalog;

    public void handleConsumeFailure(SendMsgReq req, Throwable cause) {
        if (req == null || StringUtils.isBlank(req.getMsgID())) {
            log.error("[RetryCoordinator] 无法识别 msgId，丢弃脏消息", cause);
            return;
        }
        String msgId = req.getMsgID();
        MsgRecordModel record = msgRecordMapper.getMsgById(msgId);
        int currentRetryCount = record == null ? 0 : record.getRetryCount();
        String structuredErr = errorCodeCatalog != null
                ? errorCodeCatalog.classifyException(cause, "") : resolveErrorCode(cause);
        String srcId = record != null ? StringUtils.defaultIfBlank(record.getSourceId(), "UNKNOWN") : "UNKNOWN";
        String tplId = StringUtils.defaultIfBlank(req.getTemplateId(), record != null ? record.getTemplateId() : "UNKNOWN");
        String chCode = (record != null && ChannelEnum.fromChannel(record.getChannel()) != null)
                ? ChannelEnum.fromChannel(record.getChannel()).getCode() : "UNKNOWN";
        String prioName = PriorityEnum.GetPriorityStr(req.getPriority()).toUpperCase();

        if (dimensionMetricsTracker != null) {
            dimensionMetricsTracker.recordFailed(srcId, tplId, prioName, chCode, structuredErr, -1L);
        }
        if (lifecycleRecorder != null) {
            lifecycleRecorder.record(msgId, MsgLifecycleRecorder.EVT_SEND_FAILED, structuredErr, truncateReason(cause));
        }

        // 1. 不可恢复业务异常，直接进死信队列
        if (cause instanceof NonRetryableMsgException) {
            log.warn("[RetryCoordinator] 命中不可重试业务异常，直接转入 DLQ: msgId={}, reason={}", msgId, cause.getMessage());
            moveToDeadLetter(req, record, currentRetryCount, cause);
            return;
        }

        // 2. 重试次数已达上限，收敛为终态 FAILED 并转入 DLQ
        int maxRetry = sendMsgConf.getMaxRetryCount();
        if (currentRetryCount >= maxRetry) {
            log.warn("[RetryCoordinator] 消息重试已达上限 ({}/{})，转入 DLQ 死信队列: msgId={}",
                    currentRetryCount, maxRetry, msgId);
            moveToDeadLetter(req, record, currentRetryCount, cause);
            return;
        }

        // 3. 计算阶梯退避延迟，更新状态机为 RETRYING 并登记至定时调度引擎（到期投递 retry-topic）
        int nextRetryCount = currentRetryCount + 1;
        long delaySec = sendMsgConf.getBackoffDelaySeconds(nextRetryCount);
        long nextTriggerMs = System.currentTimeMillis() + delaySec * 1000L;

        msgRecordService.updateRetryCountAndStatus(msgId, nextRetryCount, MsgStatus.Retrying);

        SendMsgReq retryReq = copyForRetry(req, nextTriggerMs);
        sendMsgManager.SendToTimer(retryReq);
        if (lifecycleRecorder != null) {
            lifecycleRecorder.record(msgId, MsgLifecycleRecorder.EVT_RETRY_SCHEDULED, structuredErr,
                    "retry=" + nextRetryCount + "/" + maxRetry + ", delaySec=" + delaySec);
        }

        String failureType = (cause instanceof ChannelCircuitBreakException) ? "Sentinel熔断/流控" : "三方调用异常";
        log.warn("[RetryCoordinator] {} 触发阶梯退避重试: msgId={}, retry={}/{}, delay={}s, nextTriggerMs={}",
                failureType, msgId, nextRetryCount, maxRetry, delaySec, nextTriggerMs);
    }

    private void moveToDeadLetter(SendMsgReq req, MsgRecordModel record, int retryCount, Throwable cause) {
        String msgId = req.getMsgID();
        msgRecordService.updateRetryCountAndStatus(msgId, retryCount, MsgStatus.Failed);

        DeadLetterMsgDTO dlq = new DeadLetterMsgDTO();
        dlq.setMsgId(msgId);
        dlq.setSourceId(record != null ? StringUtils.defaultString(record.getSourceId(), "UNKNOWN") : "UNKNOWN");
        dlq.setChannel(record != null ? record.getChannel() : 0);
        dlq.setOriginalPriority(req.getPriority());
        dlq.setSendMsgReq(req);
        dlq.setRetryCount(retryCount);
        String structuredErr = errorCodeCatalog != null
                ? errorCodeCatalog.classifyException(cause, "") : resolveErrorCode(cause);
        dlq.setErrorCode(structuredErr);
        dlq.setErrorReason(truncateReason(cause));
        dlq.setDeadLetterTimestamp(System.currentTimeMillis());

        sendMsgManager.SendToDlq(dlq);
        if (dimensionMetricsTracker != null) {
            String chCode = (record != null && ChannelEnum.fromChannel(record.getChannel()) != null)
                    ? ChannelEnum.fromChannel(record.getChannel()).getCode() : "UNKNOWN";
            dimensionMetricsTracker.recordDlq(
                    dlq.getSourceId(),
                    StringUtils.defaultIfBlank(req.getTemplateId(), "UNKNOWN"),
                    PriorityEnum.GetPriorityStr(req.getPriority()).toUpperCase(),
                    chCode, structuredErr);
        }
        if (lifecycleRecorder != null) {
            lifecycleRecorder.record(msgId, MsgLifecycleRecorder.EVT_DLQ_MOVED, structuredErr, dlq.getErrorReason());
        }

        if (StringUtils.isNotBlank(req.getBatchId()) && batchTaskMapper != null) {
            batchTaskMapper.incrementFail(req.getBatchId());
        }
        if (StringUtils.isNotBlank(req.getNotifyUrl()) && upstreamCallbackService != null) {
            upstreamCallbackService.notifyAsync(
                    req.getNotifyUrl(), msgId, MsgStatus.Failed,
                    dlq.getChannel(), "DLQ", req.getTraceId(),
                    req.getBatchId(), dlq.getErrorReason()
            );
        }
    }

    private SendMsgReq copyForRetry(SendMsgReq original, long nextTriggerMs) {
        SendMsgReq copy = new SendMsgReq();
        copy.setMsgID(original.getMsgID());
        copy.setTo(original.getTo());
        copy.setSubject(original.getSubject());
        copy.setTemplateId(original.getTemplateId());
        copy.setTemplateData(original.getTemplateData());
        copy.setTraceId(original.getTraceId());
        copy.setBatchId(original.getBatchId());
        copy.setNotifyUrl(original.getNotifyUrl());
        // 路由至独立的 retry-topic，避免重试流量冲击高/中/低正常优先级消费组
        copy.setPriority(PriorityEnum.PRIORITY_RETRY.getPriorty());
        copy.setSendTimestamp(nextTriggerMs);
        return copy;
    }

    private String resolveErrorCode(Throwable cause) {
        if (cause instanceof BusinessException) {
            return String.valueOf(((BusinessException) cause).getCode());
        }
        return String.valueOf(ErrorCode.PUSH_MSG_ERROR.getCode());
    }

    private String truncateReason(Throwable cause) {
        if (cause == null) {
            return "Unknown error";
        }
        String text = cause.getClass().getSimpleName() + ": " + StringUtils.defaultString(cause.getMessage(), "");
        return text.length() > 900 ? text.substring(0, 900) : text;
    }
}
