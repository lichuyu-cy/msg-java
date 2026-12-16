package cn.bitoffer.msgcenter.service.impl;

import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.enums.TemplateStatus;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.idempotent.MsgIdempotentService;
import cn.bitoffer.msgcenter.manager.SendMsgManager;
import cn.bitoffer.msgcenter.mapper.DeadLetterMapper;
import cn.bitoffer.msgcenter.mapper.MsgRecordMapper;
import cn.bitoffer.msgcenter.model.DeadLetterModel;
import cn.bitoffer.msgcenter.model.MsgRecordModel;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.observability.OpsAuditService;
import cn.bitoffer.msgcenter.service.BlacklistService;
import cn.bitoffer.msgcenter.service.DeadLetterService;
import cn.bitoffer.msgcenter.service.TemplateService;
import cn.bitoffer.msgcenter.tools.MsgRecordService;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 死信查询、dry-run 预检与受控批量重放补偿实现。
 * <p>
 * - 解决什么问题：死信重放不可逆且极易导致对已成功消息的重复发送、向黑名单或已下线模板误发消息。
 * - 为什么这样设计：强制先执行 dry-run 预检生成短期 dryRunToken（绑定过滤条件与条数硬上限 100），正式重放必须携带令牌并逐条二次复核消息终态、黑名单、模板状态与死信表 CAS（0->1）。
 * - 代价是什么：dryRunToken 存于单节点内存（10 分钟过期），多实例无粘性路由场景需改存 Redis。
 */
@Service
@Slf4j
public class DeadLetterServiceImpl implements DeadLetterService {

    public static final int MAX_BATCH_REPLAY_LIMIT = 100;
    private static final long DRY_RUN_TTL_MS = 10 * 60 * 1000L;

    @Autowired
    private DeadLetterMapper deadLetterMapper;

    @Autowired
    private MsgRecordService msgRecordService;

    @Autowired(required = false)
    private MsgRecordMapper msgRecordMapper;

    @Autowired
    private MsgIdempotentService msgIdempotentService;

    @Autowired
    private SendMsgManager sendMsgManager;

    @Autowired(required = false)
    private BlacklistService blacklistService;

    @Autowired(required = false)
    private TemplateService templateService;

    @Autowired(required = false)
    private OpsAuditService opsAuditService;

    private final ConcurrentHashMap<String, DryRunTicket> dryRunTickets = new ConcurrentHashMap<>();

    @Override
    public List<DeadLetterModel> listPendingDeadLetters(int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 200));
        return deadLetterMapper.listByStatus(0, safeLimit);
    }

    @Override
    public void replayDeadLetter(String msgId) {
        if (StringUtils.isBlank(msgId)) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "msgId 不能为空");
        }
        DeadLetterModel dlq = deadLetterMapper.getByMsgId(msgId);
        if (dlq == null) {
            throw new BusinessException(ErrorCode.DEAD_LETTER_ERROR, "未找到对应的死信记录 msgId=" + msgId);
        }
        if (dlq.getStatus() != 0) {
            throw new BusinessException(ErrorCode.DEAD_LETTER_ERROR, "该死信记录已完成重放，禁止重复触发 msgId=" + msgId);
        }
        if (isAlreadySucceeded(msgId)) {
            throw new BusinessException(ErrorCode.DEAD_LETTER_ERROR, "消息已处于成功/送达终态，禁止重复重放 msgId=" + msgId);
        }
        SendMsgReq req = JSONUtil.parseObject(dlq.getReqJson(), SendMsgReq.class);
        if (req == null) {
            throw new BusinessException(ErrorCode.DEAD_LETTER_ERROR, "死信原始请求体解析失败 msgId=" + msgId);
        }

        // CAS 抢占死信重放权（0 -> 1）
        int updated = deadLetterMapper.updateStatus(msgId, 0, 1);
        if (updated == 0) {
            throw new BusinessException(ErrorCode.DEAD_LETTER_ERROR, "死信并发重放冲突 msgId=" + msgId);
        }

        msgIdempotentService.clearDoneMarker(msgId);
        msgRecordService.updateRetryCountAndStatus(msgId, 0, MsgStatus.Retrying);
        req.setPriority(PriorityEnum.PRIORITY_RETRY.getPriorty());
        sendMsgManager.SendToMq(req);

        log.info("[DLQ-Replay] 死信消息已触发人工重放补偿 msgId={}", msgId);
    }

    @Override
    public Map<String, Object> dryRunReplay(Integer channel, String errorCode,
                                            Long fromEpochMs, Long toEpochMs, int limit) {
        int safeLimit = clampLimit(limit);
        EvaluationOutcome outcome = evaluateCandidates(channel, errorCode, fromEpochMs, toEpochMs, safeLimit);

        String token = "dr_" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        String filterSig = buildFilterSignature(channel, errorCode, fromEpochMs, toEpochMs, safeLimit);
        cleanupExpiredTickets();
        dryRunTickets.put(token, new DryRunTicket(token, filterSig, System.currentTimeMillis() + DRY_RUN_TTL_MS, outcome));

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("dryRunToken", token);
        resp.put("limitApplied", safeLimit);
        resp.put("totalMatched", outcome.totalMatched);
        resp.put("willReplayCount", outcome.eligible.size());
        resp.put("skippedAlreadySucceeded", outcome.skippedAlreadySucceeded);
        resp.put("skippedBlacklisted", outcome.skippedBlacklisted);
        resp.put("skippedTemplateOffline", outcome.skippedTemplateOffline);
        resp.put("skippedInvalidPayload", outcome.skippedInvalidPayload);
        List<String> samples = new ArrayList<>();
        for (int i = 0; i < Math.min(10, outcome.eligible.size()); i++) {
            samples.add(outcome.eligible.get(i).dlq.getMsgId());
        }
        resp.put("sampleMsgIds", samples);
        return resp;
    }

    @Override
    public Map<String, Object> batchReplayWithDryRun(String dryRunToken, Integer channel, String errorCode,
                                                     Long fromEpochMs, Long toEpochMs, int limit, String operator) {
        if (StringUtils.isBlank(dryRunToken)) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "死信批量重放禁止绕过 dry-run，必须先调用 /msg/ops/dlq/replay/dry-run 获取 dryRunToken");
        }
        int safeLimit = clampLimit(limit);
        DryRunTicket ticket = dryRunTickets.remove(dryRunToken.trim());
        if (ticket == null || ticket.expireAtMs < System.currentTimeMillis()) {
            throw new BusinessException(ErrorCode.DEAD_LETTER_ERROR, "dryRunToken 无效、已消费或已过期，请重新执行 dry-run 预检");
        }
        String expectedSig = buildFilterSignature(channel, errorCode, fromEpochMs, toEpochMs, safeLimit);
        if (!ticket.filterSignature.equals(expectedSig)) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "正式重放条件与 dry-run 预检条件不一致，已拒绝执行");
        }

        // 执行前再次实时复核，确保期间状态变更也不会导致重复发送或违禁发送
        EvaluationOutcome fresh = evaluateCandidates(channel, errorCode, fromEpochMs, toEpochMs, safeLimit);
        List<String> replayedMsgIds = new ArrayList<>();
        int casSkipped = 0;

        for (EligibleItem item : fresh.eligible) {
            String msgId = item.dlq.getMsgId();
            if (isAlreadySucceeded(msgId)) {
                fresh.skippedAlreadySucceeded++;
                continue;
            }
            int updated = deadLetterMapper.updateStatus(msgId, 0, 1);
            if (updated == 0) {
                casSkipped++;
                continue;
            }
            msgIdempotentService.clearDoneMarker(msgId);
            msgRecordService.updateRetryCountAndStatus(msgId, 0, MsgStatus.Retrying);
            if (StringUtils.isBlank(item.req.getMsgID())) {
                item.req.setMsgID(msgId);
            }
            item.req.setPriority(PriorityEnum.PRIORITY_RETRY.getPriorty());
            sendMsgManager.SendToMq(item.req);
            replayedMsgIds.add(msgId);
        }

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("dryRunToken", dryRunToken);
        resp.put("totalMatched", fresh.totalMatched);
        resp.put("replayedCount", replayedMsgIds.size());
        resp.put("skippedAlreadySucceeded", fresh.skippedAlreadySucceeded);
        resp.put("skippedBlacklisted", fresh.skippedBlacklisted);
        resp.put("skippedTemplateOffline", fresh.skippedTemplateOffline);
        resp.put("skippedCasConflict", casSkipped);
        resp.put("replayedMsgIds", replayedMsgIds);

        if (opsAuditService != null) {
            opsAuditService.record(
                    StringUtils.defaultIfBlank(operator, "agent-approved"),
                    "DLQ_REPLAY_BATCH",
                    "channel=" + channel + ",errorCode=" + StringUtils.defaultIfBlank(errorCode, "ALL"),
                    "dryRunToken=" + dryRunToken + ", limit=" + safeLimit,
                    "pendingMatched=" + fresh.totalMatched,
                    "replayed=" + replayedMsgIds.size() + ", skippedSuccess=" + fresh.skippedAlreadySucceeded
                            + ", skippedBlacklist=" + fresh.skippedBlacklisted + ", skippedOffline=" + fresh.skippedTemplateOffline,
                    "SUCCESS", null
            );
        }
        return resp;
    }

    private EvaluationOutcome evaluateCandidates(Integer channel, String errorCode,
                                                 Long fromEpochMs, Long toEpochMs, int safeLimit) {
        List<DeadLetterModel> pending = deadLetterMapper.listByStatus(0, Math.min(200, Math.max(safeLimit * 2, 50)));
        EvaluationOutcome out = new EvaluationOutcome();
        if (pending == null || pending.isEmpty()) {
            return out;
        }
        String normErr = StringUtils.trimToNull(errorCode);
        if ("ALL".equalsIgnoreCase(normErr)) {
            normErr = null;
        }

        for (DeadLetterModel dlq : pending) {
            if (out.totalMatched >= safeLimit) {
                break;
            }
            if (channel != null && channel > 0 && dlq.getChannel() != channel) {
                continue;
            }
            if (normErr != null && !normErr.equalsIgnoreCase(StringUtils.trimToEmpty(dlq.getErrorCode()))) {
                continue;
            }
            if (dlq.getCreateTime() != null) {
                long ts = dlq.getCreateTime().getTime();
                if (fromEpochMs != null && ts < fromEpochMs) continue;
                if (toEpochMs != null && ts > toEpochMs) continue;
            }
            out.totalMatched++;

            String msgId = dlq.getMsgId();
            if (isAlreadySucceeded(msgId)) {
                out.skippedAlreadySucceeded++;
                continue;
            }

            SendMsgReq req = JSONUtil.parseObject(dlq.getReqJson(), SendMsgReq.class);
            if (req == null) {
                out.skippedInvalidPayload++;
                continue;
            }

            if (blacklistService != null) {
                int hit = blacklistService.checkBlacklistCombined(
                        StringUtils.defaultString(dlq.getSourceId(), ""),
                        dlq.getChannel(),
                        StringUtils.defaultString(req.getTo(), ""));
                if (hit > 0) {
                    out.skippedBlacklisted++;
                    continue;
                }
            }

            if (templateService != null && StringUtils.isNotBlank(req.getTemplateId())) {
                TemplateModel tp = templateService.GetTemplateWithCache(req.getTemplateId());
                if (tp == null || tp.getStatus() != TemplateStatus.TEMPLATE_STATUS_NORMAL.getStatus()) {
                    out.skippedTemplateOffline++;
                    continue;
                }
            }

            out.eligible.add(new EligibleItem(dlq, req));
        }
        return out;
    }

    private boolean isAlreadySucceeded(String msgId) {
        if (msgIdempotentService != null && msgIdempotentService.isAlreadySucceeded(msgId)) {
            return true;
        }
        if (msgRecordMapper != null) {
            MsgRecordModel rec = msgRecordMapper.getMsgById(msgId);
            if (rec != null && (rec.getStatus() == MsgStatus.Succeed.getStatus()
                    || rec.getStatus() == MsgStatus.Delivered.getStatus())) {
                return true;
            }
        }
        return false;
    }

    private int clampLimit(int limit) {
        if (limit <= 0) return 50;
        return Math.min(limit, MAX_BATCH_REPLAY_LIMIT);
    }

    private String buildFilterSignature(Integer channel, String errorCode, Long fromEpochMs, Long toEpochMs, int limit) {
        return (channel == null ? 0 : channel) + "|"
                + StringUtils.upperCase(StringUtils.defaultIfBlank(errorCode, "ALL")) + "|"
                + (fromEpochMs == null ? 0L : fromEpochMs) + "|"
                + (toEpochMs == null ? 0L : toEpochMs) + "|"
                + limit;
    }

    private void cleanupExpiredTickets() {
        long now = System.currentTimeMillis();
        dryRunTickets.entrySet().removeIf(e -> e.getValue().expireAtMs < now);
    }

    private static class EligibleItem {
        final DeadLetterModel dlq;
        final SendMsgReq req;

        EligibleItem(DeadLetterModel dlq, SendMsgReq req) {
            this.dlq = dlq;
            this.req = req;
        }
    }

    private static class EvaluationOutcome {
        int totalMatched;
        int skippedAlreadySucceeded;
        int skippedBlacklisted;
        int skippedTemplateOffline;
        int skippedInvalidPayload;
        final List<EligibleItem> eligible = new ArrayList<>();
    }

    private static class DryRunTicket {
        final String token;
        final String filterSignature;
        final long expireAtMs;
        final EvaluationOutcome snapshot;

        DryRunTicket(String token, String filterSignature, long expireAtMs, EvaluationOutcome snapshot) {
            this.token = token;
            this.filterSignature = filterSignature;
            this.expireAtMs = expireAtMs;
            this.snapshot = snapshot;
        }
    }
}
