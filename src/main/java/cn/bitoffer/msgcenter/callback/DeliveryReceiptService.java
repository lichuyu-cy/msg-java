package cn.bitoffer.msgcenter.callback;

import cn.bitoffer.msgcenter.enums.ChannelEnum;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.mapper.MsgRecordMapper;
import cn.bitoffer.msgcenter.model.MsgRecordModel;
import cn.bitoffer.msgcenter.model.dto.DeliveryReceiptReq;
import cn.bitoffer.msgcenter.observability.DimensionMetricsTracker;
import cn.bitoffer.msgcenter.observability.MsgLifecycleRecorder;
import cn.bitoffer.msgcenter.observability.MsgMetricsCollector;
import cn.bitoffer.msgcenter.tools.MsgRecordService;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

/**
 * 三方运营商/网关送达回执处理服务：
 * 接收回执 -> 更新 t_msg_record 终态（Delivered=7 / Undelivered=8）-> 失效记录缓存 -> 触发上游 notifyURL 异步签名回调
 */
@Service
@Slf4j
public class DeliveryReceiptService {

    @Autowired
    private MsgRecordMapper msgRecordMapper;

    @Autowired
    private MsgRecordService msgRecordService;

    @Autowired
    private UpstreamCallbackService upstreamCallbackService;

    @Autowired(required = false)
    private MsgMetricsCollector metricsCollector;

    @Autowired(required = false)
    private DimensionMetricsTracker dimensionMetricsTracker;

    @Autowired(required = false)
    private MsgLifecycleRecorder lifecycleRecorder;

    public void handleReceipt(String channelName, DeliveryReceiptReq req) {
        if (req == null || StringUtils.isBlank(req.getMsgId())) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "回执 msgId 不能为空");
        }
        MsgRecordModel record = msgRecordMapper.getMsgById(req.getMsgId());
        if (record == null) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "未找到对应的消息记录 msgId=" + req.getMsgId());
        }

        MsgStatus targetStatus = req.isDelivered() ? MsgStatus.Delivered : MsgStatus.Undelivered;
        String receiptDetail = String.format("[%s] code=%s, msg=%s",
                StringUtils.defaultIfBlank(req.getProvider(), channelName),
                StringUtils.defaultIfBlank(req.getReceiptCode(), req.isDelivered() ? "DELIVRD" : "UNDELIV"),
                StringUtils.defaultString(req.getReceiptMessage(), ""));

        msgRecordMapper.updateReceiptStatus(req.getMsgId(), targetStatus.getStatus(), req.getProvider(), receiptDetail);
        msgRecordService.evictMsgRecordCache(req.getMsgId());

        if (metricsCollector != null) {
            metricsCollector.recordReceipt(record.getChannel(), req.isDelivered());
        }
        if (dimensionMetricsTracker != null) {
            String chCode = ChannelEnum.fromChannel(record.getChannel()) != null
                    ? ChannelEnum.fromChannel(record.getChannel()).getCode() : "UNKNOWN";
            dimensionMetricsTracker.recordReceipt(record.getSourceId(), record.getTemplateId(), "ALL", chCode, req.isDelivered());
        }
        if (lifecycleRecorder != null) {
            lifecycleRecorder.record(req.getMsgId(),
                    req.isDelivered() ? MsgLifecycleRecorder.EVT_RECEIPT_DELIVERED : MsgLifecycleRecorder.EVT_RECEIPT_UNDELIVERED,
                    req.isDelivered() ? "" : StringUtils.defaultIfBlank(req.getReceiptCode(), "RECEIPT_UNDELIVERED"),
                    receiptDetail);
        }

        log.info("[Receipt] 收到运营商回执并更新最终触达态: msgId={}, status={}, receipt={}",
                req.getMsgId(), targetStatus.getDesc(), receiptDetail);

        // 若上游提供了 notifyUrl，自动发起带 HMAC 签名的异步回调
        if (StringUtils.isNotBlank(record.getNotifyUrl())) {
            upstreamCallbackService.notifyAsync(
                    record.getNotifyUrl(),
                    record.getMsgId(),
                    targetStatus,
                    record.getChannel(),
                    StringUtils.defaultIfBlank(req.getProvider(), record.getProvider()),
                    record.getTraceId(),
                    record.getBatchId(),
                    receiptDetail
            );
        }
    }
}
