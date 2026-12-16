package cn.bitoffer.msgcenter.controller;

import cn.bitoffer.common.model.BaseModel;
import cn.bitoffer.common.model.ResponseEntity;
import cn.bitoffer.msgcenter.callback.DeliveryReceiptService;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.mapper.GlobalQuotaMapper;
import cn.bitoffer.msgcenter.mapper.MsgQueueTimerMapper;
import cn.bitoffer.msgcenter.mapper.MsgRecordMapper;
import cn.bitoffer.msgcenter.mapper.SourceQuotaMapper;
import cn.bitoffer.msgcenter.observability.OpsAuditService;
import cn.bitoffer.msgcenter.model.*;
import cn.bitoffer.msgcenter.model.dto.BatchSendReq;
import cn.bitoffer.msgcenter.model.dto.BlacklistReq;
import cn.bitoffer.msgcenter.model.dto.DeliveryReceiptReq;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.service.*;
import cn.bitoffer.msgcenter.tools.MsgRecordService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.*;

import javax.annotation.Resource;
import java.util.List;
import java.util.Map;

/**
 * 通用消息推送系统对外 HTTP 接口层
 */
@RestController
@RequestMapping("/msg")
@Slf4j
public class MsgCenterController {

    @Resource
    private TemplateService templateService;

    @Resource
    private SendMsgService sendMsgService;

    @Resource
    private BatchSendService batchSendService;

    @Resource
    private MsgRecordService msgRecordService;

    @Resource
    private MsgRecordMapper msgRecordMapper;

    @Resource
    private MsgQueueTimerMapper msgQueueTimerMapper;

    @Resource
    private QuotaService quotaService;

    @Resource
    private BlacklistService blacklistService;

    @Resource
    private DeadLetterService deadLetterService;

    @Resource
    private DeliveryReceiptService deliveryReceiptService;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private OpsAuditService opsAuditService;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private SourceQuotaMapper sourceQuotaMapper;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private GlobalQuotaMapper globalQuotaMapper;

    // ==================== 模板管理、在线预览与审核流 ====================

    @PostMapping(value = "/create_template")
    public ResponseEntity<String> createTemplate(@RequestBody TemplateModel templateModel) {
        String templateId = templateService.CreateTemplate(templateModel);
        return ResponseEntity.ok(templateId);
    }

    @GetMapping(value = "/get_template")
    public ResponseEntity<TemplateModel> getTemplate(@RequestParam(value = "templateId") String templateId) {
        return ResponseEntity.ok(templateService.GetTemplateWithCache(templateId));
    }

    @GetMapping(value = "/template/list")
    public ResponseEntity<List<TemplateModel>> listTemplates(@RequestParam(value = "limit", defaultValue = "100") int limit) {
        return ResponseEntity.ok(templateService.listTemplates(limit));
    }

    @PostMapping(value = "/update_template")
    public ResponseEntity<Void> updateTemplate(@RequestBody TemplateModel templateModel) {
        templateService.UpdateTemplate(templateModel);
        return ResponseEntity.ok();
    }

    @PostMapping(value = "/del_template")
    public ResponseEntity<Void> delTemplate(@RequestParam(value = "templateId") String templateId) {
        templateService.DeleteTemplate(templateId);
        return ResponseEntity.ok();
    }

    @PostMapping(value = "/template/approve")
    public ResponseEntity<Void> approveTemplate(@RequestParam("templateId") String templateId,
                                                @RequestParam(value = "remark", required = false) String remark) {
        String before = readTemplateStatusStr(templateId);
        templateService.approveTemplate(templateId, remark);
        if (opsAuditService != null) {
            opsAuditService.record("ops", "TEMPLATE_STATUS", templateId,
                    "action=APPROVE, remark=" + (remark == null ? "" : remark),
                    before, "NORMAL(2)", "SUCCESS", null);
        }
        return ResponseEntity.ok();
    }

    @PostMapping(value = "/template/reject")
    public ResponseEntity<Void> rejectTemplate(@RequestParam("templateId") String templateId,
                                               @RequestParam(value = "remark", required = false) String remark) {
        templateService.rejectTemplate(templateId, remark);
        return ResponseEntity.ok();
    }

    @PostMapping(value = "/template/offline")
    public ResponseEntity<Void> offlineTemplate(@RequestParam("templateId") String templateId,
                                                @RequestParam(value = "remark", required = false) String remark) {
        String before = readTemplateStatusStr(templateId);
        templateService.offlineTemplate(templateId, remark);
        if (opsAuditService != null) {
            opsAuditService.record("ops", "TEMPLATE_STATUS", templateId,
                    "action=OFFLINE, remark=" + (remark == null ? "" : remark),
                    before, "OFFLINE(4)", "SUCCESS", null);
        }
        return ResponseEntity.ok();
    }

    private String readTemplateStatusStr(String templateId) {
        try {
            TemplateModel old = templateService.GetTemplateWithCache(templateId);
            if (old == null) return "UNKNOWN";
            return old.getStatus() == 2 ? "NORMAL(2)" : (old.getStatus() == 4 ? "OFFLINE(4)" : String.valueOf(old.getStatus()));
        } catch (Exception e) {
            return "UNKNOWN";
        }
    }

    @PostMapping(value = "/template/preview")
    public ResponseEntity<Map<String, Object>> previewTemplate(@RequestParam("templateId") String templateId,
                                                               @RequestBody(required = false) Map<String, String> sampleData) {
        return ResponseEntity.ok(templateService.previewTemplate(templateId, sampleData));
    }

    // ==================== 单条发送、批量发送与定时撤回 ====================

    @PostMapping(value = "/send_msg")
    public ResponseEntity<String> send_msg(@RequestBody SendMsgReq sendMsgReq) {
        String msgId = sendMsgService.SendMsg(sendMsgReq);
        return ResponseEntity.ok(msgId);
    }

    @PostMapping(value = "/batch_send")
    public ResponseEntity<BatchTaskModel> batchSend(@RequestBody BatchSendReq batchSendReq) {
        return ResponseEntity.ok(batchSendService.submitBatchSend(batchSendReq));
    }

    @GetMapping(value = "/batch/get")
    public ResponseEntity<BatchTaskModel> getBatchProgress(@RequestParam("batchId") String batchId) {
        return ResponseEntity.ok(batchSendService.getBatchProgress(batchId));
    }

    @GetMapping(value = "/batch/list")
    public ResponseEntity<List<BatchTaskModel>> listRecentBatches(@RequestParam(value = "limit", defaultValue = "30") int limit) {
        return ResponseEntity.ok(batchSendService.listRecentBatches(limit));
    }

    @PostMapping(value = "/cancel_timer")
    public ResponseEntity<Void> cancelTimer(@RequestParam("msgId") String msgId) {
        sendMsgService.cancelTimerMsg(msgId);
        return ResponseEntity.ok();
    }

    @GetMapping(value = "/timer/list")
    public ResponseEntity<List<MsgQueueTimerModel>> listRecentTimers(@RequestParam(value = "limit", defaultValue = "30") int limit) {
        return ResponseEntity.ok(msgQueueTimerMapper.listRecentTimers(Math.max(1, Math.min(limit, 100))));
    }

    // ==================== 消息轨迹检索与三方送达回执 ====================

    @GetMapping(value = "/get_msg_record")
    public ResponseEntity<BaseModel> getMsgRecord(@RequestParam(value = "msgId") String msgId) {
        BaseModel msgRecordModel = msgRecordService.GetMsgRecordWithCache(msgId);
        return ResponseEntity.ok(msgRecordModel);
    }

    @GetMapping(value = "/records/search")
    public ResponseEntity<List<MsgRecordModel>> searchRecords(
            @RequestParam(value = "msgId", required = false) String msgId,
            @RequestParam(value = "traceId", required = false) String traceId,
            @RequestParam(value = "batchId", required = false) String batchId,
            @RequestParam(value = "channel", required = false) Integer channel,
            @RequestParam(value = "status", required = false) Integer status,
            @RequestParam(value = "limit", defaultValue = "50") int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 200));
        return ResponseEntity.ok(msgRecordMapper.searchRecords(msgId, traceId, batchId, channel, status, safeLimit));
    }

    @PostMapping(value = "/receipt/{channel}")
    public ResponseEntity<Void> receiveDeliveryReceipt(@PathVariable("channel") String channel,
                                                       @RequestBody DeliveryReceiptReq receiptReq) {
        deliveryReceiptService.handleReceipt(channel, receiptReq);
        return ResponseEntity.ok();
    }

    // ==================== 两级配额配置管理（Cache-Aside） ====================

    @PostMapping(value = "/quota/global")
    public ResponseEntity<Void> upsertGlobalQuota(@RequestBody GlobalQuotaModel globalQuotaModel) {
        if (globalQuotaModel == null || globalQuotaModel.getNum() < 1 || globalQuotaModel.getNum() > 1000000
                || globalQuotaModel.getUnit() < 100 || globalQuotaModel.getUnit() > 60000) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "全局配额参数越界: num 必须在 [1, 1000000]，unit 必须在 [100, 60000] ms");
        }
        String before = "";
        if (globalQuotaMapper != null) {
            GlobalQuotaModel old = globalQuotaMapper.getGlobalQuota(globalQuotaModel.getChannel());
            if (old != null) before = old.getNum() + "/" + old.getUnit();
        }
        quotaService.saveOrUpdateGlobalQuota(globalQuotaModel);
        if (opsAuditService != null) {
            opsAuditService.record("ops-or-agent", "GLOBAL_QUOTA_UPDATE",
                    String.valueOf(globalQuotaModel.getChannel()),
                    "channel=" + globalQuotaModel.getChannel() + ", num=" + globalQuotaModel.getNum(),
                    before, globalQuotaModel.getNum() + "/" + globalQuotaModel.getUnit(), "SUCCESS", null);
        }
        return ResponseEntity.ok();
    }

    @PostMapping(value = "/quota/source")
    public ResponseEntity<Void> upsertSourceQuota(@RequestBody SourceQuotaModel sourceQuotaModel) {
        if (sourceQuotaModel == null || sourceQuotaModel.getNum() < 1 || sourceQuotaModel.getNum() > 1000000
                || sourceQuotaModel.getUnit() < 100 || sourceQuotaModel.getUnit() > 60000) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "来源配额参数越界: num 必须在 [1, 1000000]，unit 必须在 [100, 60000] ms");
        }
        String before = "";
        if (sourceQuotaMapper != null) {
            SourceQuotaModel old = sourceQuotaMapper.getSourceQuota(sourceQuotaModel.getChannel(), sourceQuotaModel.getSourceId());
            if (old != null) before = old.getNum() + "/" + old.getUnit();
        }
        quotaService.saveOrUpdateSourceQuota(sourceQuotaModel);
        if (opsAuditService != null) {
            String key = sourceQuotaModel.getSourceId() + ":" + sourceQuotaModel.getChannel();
            opsAuditService.record("ops-or-agent", "SOURCE_QUOTA_UPDATE", key,
                    "sourceId=" + sourceQuotaModel.getSourceId() + ", channel=" + sourceQuotaModel.getChannel() + ", num=" + sourceQuotaModel.getNum(),
                    before, sourceQuotaModel.getNum() + "/" + sourceQuotaModel.getUnit(), "SUCCESS", null);
        }
        return ResponseEntity.ok();
    }

    @PostMapping(value = "/quota/source/del")
    public ResponseEntity<Void> deleteSourceQuota(@RequestParam("sourceId") String sourceId,
                                                  @RequestParam("channel") int channel) {
        quotaService.deleteSourceQuota(sourceId, channel);
        return ResponseEntity.ok();
    }

    // ==================== Redis 黑名单管理 ====================

    @PostMapping(value = "/blacklist/add")
    public ResponseEntity<Void> addBlacklist(@RequestBody BlacklistReq req) {
        if (req == null || req.getType() == null || req.getValue() == null) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "黑名单参数不完整");
        }
        if ("source".equalsIgnoreCase(req.getType())) {
            blacklistService.addSourceToBlacklist(req.getValue());
        } else if ("to".equalsIgnoreCase(req.getType()) && req.getChannel() != null) {
            blacklistService.addRecipientToBlacklist(req.getChannel(), req.getValue());
        } else {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "不支持的黑名单类型或缺少 channel");
        }
        if (opsAuditService != null) {
            opsAuditService.record("ops", "BLACKLIST_ADD", req.getType() + ":" + req.getChannel() + ":" + req.getValue(),
                    "type=" + req.getType(), "ABSENT", "PRESENT", "SUCCESS", null);
        }
        return ResponseEntity.ok();
    }

    @PostMapping(value = "/blacklist/remove")
    public ResponseEntity<Void> removeBlacklist(@RequestBody BlacklistReq req) {
        if (req == null || req.getType() == null || req.getValue() == null) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "黑名单参数不完整");
        }
        if ("source".equalsIgnoreCase(req.getType())) {
            blacklistService.removeSourceFromBlacklist(req.getValue());
        } else if ("to".equalsIgnoreCase(req.getType()) && req.getChannel() != null) {
            blacklistService.removeRecipientFromBlacklist(req.getChannel(), req.getValue());
        } else {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "不支持的黑名单类型或缺少 channel");
        }
        if (opsAuditService != null) {
            opsAuditService.record("ops", "BLACKLIST_REMOVE", req.getType() + ":" + req.getChannel() + ":" + req.getValue(),
                    "type=" + req.getType(), "PRESENT", "ABSENT", "SUCCESS", null);
        }
        return ResponseEntity.ok();
    }

    // ==================== DLQ 死信查询与人工重放补偿 ====================

    @GetMapping(value = "/dlq/list")
    public ResponseEntity<List<DeadLetterModel>> listPendingDlq(@RequestParam(value = "limit", defaultValue = "50") int limit) {
        return ResponseEntity.ok(deadLetterService.listPendingDeadLetters(limit));
    }

    @PostMapping(value = "/dlq/replay")
    public ResponseEntity<Void> replayDlq(@RequestParam(value = "msgId") String msgId) {
        deadLetterService.replayDeadLetter(msgId);
        if (opsAuditService != null) {
            opsAuditService.record("ops-or-agent", "DLQ_REPLAY_SINGLE", msgId,
                    "msgId=" + msgId, "PENDING", "REPLAYED", "SUCCESS", null);
        }
        return ResponseEntity.ok();
    }
}
