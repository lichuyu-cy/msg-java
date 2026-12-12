package cn.bitoffer.msgcenter.service.impl;

import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.enums.TemplateStatus;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.id.SnowflakeIdGenerator;
import cn.bitoffer.msgcenter.mapper.BatchTaskMapper;
import cn.bitoffer.msgcenter.model.BatchTaskModel;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.BatchSendReq;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.observability.TraceIdContext;
import cn.bitoffer.msgcenter.service.BatchSendService;
import cn.bitoffer.msgcenter.service.SendMsgService;
import cn.bitoffer.msgcenter.service.TemplateService;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * 批量群发异步拆包削峰实现：
 * 1. 入口秒级创建 t_msg_batch_task 返回 batchId，避免大批量同步 HTTP 超时
 * 2. 独立拆包线程池合并公共+个性化参数，复用 SendMsgService 走完整责任链（黑名单/变量校验/限流）与 Kafka 削峰
 * 3. 消费端送达或最终失败时实时回写 success_count / fail_count，自动收敛任务为已完成
 */
@Service
@Slf4j
public class BatchSendServiceImpl implements BatchSendService {

    private static final int MAX_BATCH_SIZE = 5000;

    private final ThreadPoolExecutor fanoutExecutor = new ThreadPoolExecutor(
            4, 8, 60L, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(128),
            r -> {
                Thread t = new Thread(r, "batch-fanout-");
                t.setDaemon(true);
                return t;
            },
            new ThreadPoolExecutor.CallerRunsPolicy()
    );

    @Autowired
    private TemplateService templateService;

    @Autowired
    private SnowflakeIdGenerator snowflakeIdGenerator;

    @Autowired
    private BatchTaskMapper batchTaskMapper;

    @Autowired
    private SendMsgService sendMsgService;

    @Override
    public BatchTaskModel submitBatchSend(BatchSendReq req) {
        if (req == null || StringUtils.isBlank(req.getTemplateId())
                || req.getRecipients() == null || req.getRecipients().isEmpty()) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "批量发送 templateId 与 recipients 不能为空");
        }
        if (req.getRecipients().size() > MAX_BATCH_SIZE) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "单次批量发送最多支持 " + MAX_BATCH_SIZE + " 个接收方");
        }

        TemplateModel tp = templateService.GetTemplateWithCache(req.getTemplateId());
        if (tp == null || tp.getStatus() != TemplateStatus.TEMPLATE_STATUS_NORMAL.getStatus()) {
            throw new BusinessException(ErrorCode.TEMPLATE_STATUS_ERROR, "模板不存在或尚未审核生效");
        }

        int priority = PriorityEnum.isValidUserPriority(req.getPriority())
                ? req.getPriority() : PriorityEnum.PRIORITY_LOW.getPriorty();
        String batchId = "B" + snowflakeIdGenerator.nextIdStr();
        String traceId = TraceIdContext.getOrCreate();

        BatchTaskModel task = new BatchTaskModel();
        task.setBatchId(batchId);
        task.setTemplateId(tp.getTemplateId());
        task.setSourceId(tp.getSourceId());
        task.setChannel(tp.getChannel());
        task.setPriority(priority);
        task.setTotalCount(req.getRecipients().size());
        task.setDispatchedCount(0);
        task.setSuccessCount(0);
        task.setFailCount(0);
        task.setStatus(1); // 拆包中
        task.setTraceId(traceId);
        batchTaskMapper.save(task);

        // 异步拆包入队，避免大批量同步阻塞 HTTP 连接
        fanoutExecutor.submit(() -> TraceIdContext.runWithTraceId(traceId, () -> fanoutBatch(req, task)));
        return task;
    }

    private void fanoutBatch(BatchSendReq req, BatchTaskModel task) {
        int dispatched = 0;
        int immediateFail = 0;
        for (BatchSendReq.RecipientItem item : req.getRecipients()) {
            try {
                SendMsgReq subReq = new SendMsgReq();
                subReq.setTo(item.getTo());
                subReq.setSubject(req.getSubject());
                subReq.setTemplateId(req.getTemplateId());
                subReq.setPriority(task.getPriority());
                subReq.setSendTimestamp(req.getSendTimestamp());
                subReq.setNotifyUrl(req.getNotifyUrl());
                subReq.setBatchId(task.getBatchId());
                subReq.setTraceId(task.getTraceId());

                Map<String, String> merged = new HashMap<>();
                if (req.getCommonTemplateData() != null) {
                    merged.putAll(req.getCommonTemplateData());
                }
                if (item.getTemplateData() != null) {
                    merged.putAll(item.getTemplateData());
                }
                subReq.setTemplateData(merged);

                sendMsgService.SendMsg(subReq);
                dispatched++;
            } catch (Exception e) {
                immediateFail++;
                log.warn("[BatchFanout] 子消息校验/入队失败 batchId={}, to={}, reason={}",
                        task.getBatchId(), item != null ? item.getTo() : "null", e.getMessage());
            }
        }
        int nextStatus = (immediateFail >= task.getTotalCount()) ? 3 : 2;
        batchTaskMapper.updateDispatchedAndStatus(task.getBatchId(), dispatched, immediateFail, nextStatus);
        batchTaskMapper.tryMarkCompleted(task.getBatchId());
        log.info("[BatchFanout] 批量拆包完成 batchId={}, total={}, dispatched={}, immediateFail={}",
                task.getBatchId(), task.getTotalCount(), dispatched, immediateFail);
    }

    @Override
    public BatchTaskModel getBatchProgress(String batchId) {
        if (StringUtils.isBlank(batchId)) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "batchId 不能为空");
        }
        return batchTaskMapper.getByBatchId(batchId);
    }

    @Override
    public List<BatchTaskModel> listRecentBatches(int limit) {
        return batchTaskMapper.listRecent(Math.max(1, Math.min(limit, 100)));
    }
}
