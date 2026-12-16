package cn.bitoffer.msgcenter.manager;

import cn.bitoffer.msgcenter.callback.UpstreamCallbackService;
import cn.bitoffer.msgcenter.enums.ChannelEnum;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.exception.NonRetryableMsgException;
import cn.bitoffer.msgcenter.idempotent.MsgIdempotentService;
import cn.bitoffer.msgcenter.mapper.BatchTaskMapper;
import cn.bitoffer.msgcenter.mapper.MsgRecordMapper;
import cn.bitoffer.msgcenter.model.MsgRecordModel;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.msgpush.MsgPushService;
import cn.bitoffer.msgcenter.msgpush.base.ChannelMsgBase;
import cn.bitoffer.msgcenter.observability.DimensionMetricsTracker;
import cn.bitoffer.msgcenter.observability.MsgLifecycleRecorder;
import cn.bitoffer.msgcenter.sentinel.ChannelSentinelExecutor;
import cn.bitoffer.msgcenter.service.TemplateService;
import cn.bitoffer.msgcenter.tools.MsgRecordService;
import cn.bitoffer.msgcenter.utils.TemplatePlaceholderValidator;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.util.*;

/**
 * 单条消息核心执行器（双层幂等 + 状态机 CAS + 多供应商容灾 + Sentinel 熔断 + 批次计数 + 上游签名回调）
 */
@Service
@Slf4j
public class DealMsgManagerImpl implements DealMsgManager {

    private static final List<Integer> ALLOWED_PRE_PROCESS_STATUSES =
            Arrays.asList(MsgStatus.Pending.getStatus(), MsgStatus.Retrying.getStatus());

    public static Map<Integer, MsgPushService> channelStrategyMap = new HashMap<>();

    @Autowired
    private MsgPushService emailServiceImpl;

    @Autowired
    private MsgPushService larkServiceImpl;

    @Autowired
    private MsgPushService SMSServiceImpl;

    @Autowired
    private TemplateService templateService;

    @Autowired
    private MsgRecordService msgRecordService;

    @Autowired
    private MsgRecordMapper msgRecordMapper;

    @Autowired
    private MsgIdempotentService msgIdempotentService;

    @Autowired
    private ChannelSentinelExecutor channelSentinelExecutor;

    @Autowired(required = false)
    private BatchTaskMapper batchTaskMapper;

    @Autowired(required = false)
    private UpstreamCallbackService upstreamCallbackService;

    @Autowired(required = false)
    private MsgLifecycleRecorder lifecycleRecorder;

    @Autowired(required = false)
    private DimensionMetricsTracker dimensionMetricsTracker;

    @PostConstruct
    public void initChannelStrategyMap() {
        channelStrategyMap.put(ChannelEnum.Channel_EMAIL.getChannel(), emailServiceImpl);
        channelStrategyMap.put(ChannelEnum.Channel_LARK.getChannel(), larkServiceImpl);
        channelStrategyMap.put(ChannelEnum.Channel_SMS.getChannel(), SMSServiceImpl);
    }

    @Override
    public void DealOneMsg(SendMsgReq sendMsgReq) {
        if (sendMsgReq == null || StringUtils.isBlank(sendMsgReq.getMsgID())) {
            throw new NonRetryableMsgException(ErrorCode.PARAMS_ERROR, "消费消息体或 msgId 缺失");
        }

        String msgId = sendMsgReq.getMsgID();

        // 第 1 层幂等快筛：Redis 24h 终态标记
        if (msgIdempotentService.isAlreadySucceeded(msgId)) {
            log.info("[Idempotent] 命中 Redis 终态成功标记，跳过重复消费 msgId={}", msgId);
            return;
        }

        // 第 2 层并发互斥：Redis SETNX 锁
        String lockToken = Thread.currentThread().getName() + ":" + UUID.randomUUID();
        if (!msgIdempotentService.tryAcquireProcessingLock(msgId, lockToken)) {
            log.warn("[Idempotent] 未抢占到 Redis SETNX 处理锁，跳过并发重入 msgId={}", msgId);
            return;
        }

        try {
            TemplateModel tp = templateService.GetTemplateWithCache(sendMsgReq.getTemplateId());
            if (tp == null) {
                throw new NonRetryableMsgException(ErrorCode.TEMPLATE_STATUS_ERROR,
                        "消费时模板不存在 templateId=" + sendMsgReq.getTemplateId());
            }

            // 第 3 层持久化状态机抢占（INSERT IGNORE 首次建档 / CAS 存量流转）
            if (!claimProcessingState(msgId, sendMsgReq, tp)) {
                return;
            }

            String msgContent = TemplatePlaceholderValidator.renderContent(tp.getContent(), sendMsgReq.getTemplateData());
            String rawSubject = StringUtils.isNotBlank(sendMsgReq.getSubject()) ? sendMsgReq.getSubject() : tp.getSubject();
            String msgSubject = TemplatePlaceholderValidator.renderContent(rawSubject, sendMsgReq.getTemplateData());

            ChannelMsgBase base = new ChannelMsgBase();
            base.setMsgId(msgId);
            base.setTo(sendMsgReq.getTo());
            base.setSubject(msgSubject);
            base.setContent(msgContent);
            base.setPriority(sendMsgReq.getPriority());
            base.setTemplateId(sendMsgReq.getTemplateId());
            base.setRelTemplateId(tp.getRelTemplateId());
            base.setSignName(tp.getSignName());
            base.setTemplateData(sendMsgReq.getTemplateData());
            base.setNotifyURL(sendMsgReq.getNotifyUrl());
            base.setTraceId(sendMsgReq.getTraceId());

            ChannelEnum channelEnum = ChannelEnum.fromChannel(tp.getChannel());
            MsgPushService msgService = channelStrategyMap.get(tp.getChannel());
            if (channelEnum == null || msgService == null) {
                throw new NonRetryableMsgException(ErrorCode.PUSH_MSG_ERROR,
                        "不支持的推送渠道 channel=" + tp.getChannel());
            }

            // 脱离 DB 事务调用 Sentinel + 多供应商容灾推送
            if (lifecycleRecorder != null) {
                lifecycleRecorder.record(msgId, MsgLifecycleRecorder.EVT_CONSUMED, "",
                        "channel=" + channelEnum.getCode() + ", priority=" + PriorityEnum.GetPriorityStr(sendMsgReq.getPriority()).toUpperCase());
                lifecycleRecorder.record(msgId, MsgLifecycleRecorder.EVT_SENDING_STARTED, "", "template=" + tp.getTemplateId());
            }
            long sendStartMs = System.currentTimeMillis();
            channelSentinelExecutor.executeWithSentinel(channelEnum, msgService, base);
            long sendCostMs = System.currentTimeMillis() - sendStartMs;

            // 状态机收敛至 SUCCEED(3) 并记录实际执行的供应商
            String executedProvider = StringUtils.defaultIfBlank(base.getExecutedProvider(), channelEnum.getCode());
            msgRecordService.compareAndSetStatusWithProvider(
                    msgId,
                    Collections.singletonList(MsgStatus.Processiong.getStatus()),
                    MsgStatus.Succeed,
                    executedProvider
            );
            msgIdempotentService.markSucceeded(msgId);
            if (dimensionMetricsTracker != null) {
                dimensionMetricsTracker.recordSuccess(
                        tp.getSourceId(), tp.getTemplateId(),
                        PriorityEnum.GetPriorityStr(sendMsgReq.getPriority()).toUpperCase(),
                        channelEnum.getCode(), sendCostMs);
            }
            if (lifecycleRecorder != null) {
                lifecycleRecorder.record(msgId, MsgLifecycleRecorder.EVT_SEND_SUCCESS, "",
                        "provider=" + executedProvider + ", latencyMs=" + sendCostMs);
            }

            // 更新所属批量任务进度
            if (StringUtils.isNotBlank(sendMsgReq.getBatchId()) && batchTaskMapper != null) {
                batchTaskMapper.incrementSuccess(sendMsgReq.getBatchId());
            }

            // 若配置了上游 notifyUrl，推送网关受理成功回调（短信后续还会有运营商 Delivered 回执二次回调）
            if (StringUtils.isNotBlank(sendMsgReq.getNotifyUrl()) && upstreamCallbackService != null) {
                upstreamCallbackService.notifyAsync(
                        sendMsgReq.getNotifyUrl(), msgId, MsgStatus.Succeed,
                        tp.getChannel(), executedProvider, sendMsgReq.getTraceId(),
                        sendMsgReq.getBatchId(), "网关受理成功"
                );
            }
        } finally {
            msgIdempotentService.releaseProcessingLock(msgId, lockToken);
        }
    }

    private boolean claimProcessingState(String msgId, SendMsgReq req, TemplateModel tp) {
        if (msgRecordService.tryInsertProcessingRecord(msgId, req, tp)) {
            return true;
        }
        if (msgRecordService.compareAndSetStatus(msgId, ALLOWED_PRE_PROCESS_STATUSES, MsgStatus.Processiong)) {
            return true;
        }

        MsgRecordModel record = msgRecordMapper.getMsgById(msgId);
        if (record == null) {
            return false;
        }
        int currentStatus = record.getStatus();
        if (currentStatus == MsgStatus.Succeed.getStatus() || currentStatus == MsgStatus.Delivered.getStatus()) {
            msgIdempotentService.markSucceeded(msgId);
            log.info("[StateMachine] 消息已处于成功终态 status={}，触发幂等拦截 msgId={}", currentStatus, msgId);
        } else {
            log.info("[StateMachine] 消息当前状态 status={} 不允许跃迁至 PROCESSING，幂等跳过 msgId={}", currentStatus, msgId);
        }
        return false;
    }
}
