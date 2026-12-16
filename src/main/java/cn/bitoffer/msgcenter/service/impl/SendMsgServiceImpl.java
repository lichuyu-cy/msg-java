package cn.bitoffer.msgcenter.service.impl;

import cn.bitoffer.msgcenter.callback.UpstreamCallbackService;
import cn.bitoffer.msgcenter.check.SendMsgCheckChain;
import cn.bitoffer.msgcenter.check.SendMsgCheckContext;
import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.enums.ChannelEnum;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.id.SnowflakeIdGenerator;
import cn.bitoffer.msgcenter.manager.SendMsgManager;
import cn.bitoffer.msgcenter.mapper.MsgQueueTimerMapper;
import cn.bitoffer.msgcenter.mapper.MsgRecordMapper;
import cn.bitoffer.msgcenter.model.MsgRecordModel;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.observability.DimensionMetricsTracker;
import cn.bitoffer.msgcenter.observability.MsgLifecycleRecorder;
import cn.bitoffer.msgcenter.observability.MsgMetricsCollector;
import cn.bitoffer.msgcenter.observability.TraceIdContext;
import cn.bitoffer.msgcenter.service.SendMsgService;
import cn.bitoffer.msgcenter.tools.MsgRecordService;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.Collections;

/**
 * 消息发送与定时撤回核心服务
 */
@Service
@Slf4j
public class SendMsgServiceImpl implements SendMsgService {

    @Autowired
    private SendMsgCheckChain sendMsgCheckChain;

    @Autowired
    private SnowflakeIdGenerator snowflakeIdGenerator;

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired
    private SendMsgManager sendMsgManager;

    @Autowired
    private MsgRecordService msgRecordService;

    @Autowired
    private MsgQueueTimerMapper msgQueueTimerMapper;

    @Autowired
    private MsgRecordMapper msgRecordMapper;

    @Autowired(required = false)
    private MsgMetricsCollector metricsCollector;

    @Autowired(required = false)
    private DimensionMetricsTracker dimensionMetricsTracker;

    @Autowired(required = false)
    private MsgLifecycleRecorder lifecycleRecorder;

    @Autowired(required = false)
    private UpstreamCallbackService upstreamCallbackService;

    @Override
    public String SendMsg(SendMsgReq sendMsgReq) {
        // 1. 责任链前置校验（参数 -> 模板状态/必填变量/格式 -> 单次Lua合并黑名单 -> 两级Lua原子限流）
        SendMsgCheckContext context = new SendMsgCheckContext(sendMsgReq);
        sendMsgCheckChain.execute(context);
        TemplateModel tp = context.getTemplate();

        // 2. 分配雪花 msgId 并挂载全链路 TraceId
        if (StringUtils.isBlank(sendMsgReq.getMsgID())) {
            sendMsgReq.setMsgID(snowflakeIdGenerator.nextIdStr());
        }
        if (StringUtils.isBlank(sendMsgReq.getTraceId())) {
            sendMsgReq.setTraceId(TraceIdContext.getOrCreate());
        }
        String msgId = sendMsgReq.getMsgID();

        if (metricsCollector != null) {
            metricsCollector.recordReceived(tp.getChannel(), context.isTimerMsg() ? "timer" : "instant");
        }
        String chCode = ChannelEnum.fromChannel(tp.getChannel()) != null
                ? ChannelEnum.fromChannel(tp.getChannel()).getCode() : "UNKNOWN";
        String prioName = PriorityEnum.GetPriorityStr(sendMsgReq.getPriority()).toUpperCase();
        if (dimensionMetricsTracker != null) {
            dimensionMetricsTracker.recordReceived(tp.getSourceId(), tp.getTemplateId(), prioName, chCode);
        }
        if (lifecycleRecorder != null) {
            lifecycleRecorder.record(msgId, MsgLifecycleRecorder.EVT_RECEIVED, "",
                    "source=" + tp.getSourceId() + ", template=" + tp.getTemplateId() + ", channel=" + chCode);
        }

        // 3. 定时消息：先持久化记录 + 定时表，再写 Redis ZSet 秒级桶
        if (context.isTimerMsg()) {
            msgRecordService.CreateMsgRecord(msgId, sendMsgReq, tp, MsgStatus.Pending);
            String res = sendMsgManager.SendToTimer(sendMsgReq);
            if (lifecycleRecorder != null) {
                lifecycleRecorder.record(msgId, MsgLifecycleRecorder.EVT_ENQUEUED_TIMER, "",
                        "sendTimestamp=" + sendMsgReq.getSendTimestamp());
            }
            return res;
        }

        // 4. MySQL 降级队列模式
        if (sendMsgConf.isMysqlAsMq()) {
            msgRecordService.CreateMsgRecord(msgId, sendMsgReq, tp, MsgStatus.Pending);
            return sendMsgManager.SendToMysql(sendMsgReq);
        }

        // 5. Kafka 异步削峰主链路
        String res = sendMsgManager.SendToMq(sendMsgReq);
        if (lifecycleRecorder != null) {
            lifecycleRecorder.record(msgId, MsgLifecycleRecorder.EVT_ENQUEUED_KAFKA, "", "priority=" + prioName);
        }
        return res;
    }

    @Override
    public void cancelTimerMsg(String msgId) {
        if (StringUtils.isBlank(msgId)) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "撤回定时消息 msgId 不能为空");
        }
        // CAS 原子撤回（仅 PENDING=1 允许取消为 CANCELLED=6）
        int updated = msgQueueTimerMapper.cancelPendingTimer(
                msgId, MsgStatus.Pending.getStatus(), MsgStatus.Cancelled.getStatus());
        if (updated == 0) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR,
                    "定时消息不存在、已到期触发或已撤回，无法取消: msgId=" + msgId);
        }

        msgRecordService.compareAndSetStatus(
                msgId, Collections.singletonList(MsgStatus.Pending.getStatus()), MsgStatus.Cancelled);
        log.info("[TimerCancel] 定时消息已成功撤回取消 msgId={}", msgId);

        MsgRecordModel record = msgRecordMapper.getMsgById(msgId);
        if (record != null && StringUtils.isNotBlank(record.getNotifyUrl()) && upstreamCallbackService != null) {
            upstreamCallbackService.notifyAsync(
                    record.getNotifyUrl(), msgId, MsgStatus.Cancelled,
                    record.getChannel(), "TIMER_CANCELLED", record.getTraceId(),
                    record.getBatchId(), "用户主动撤回定时推送"
            );
        }
    }
}
