package cn.bitoffer.msgcenter.controller;

import cn.bitoffer.common.model.ResponseEntity;
import cn.bitoffer.msgcenter.archive.DataArchiveService;
import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.consumer.TimerMsgConsumer;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.id.SnowflakeIdGenerator;
import cn.bitoffer.msgcenter.mapper.GlobalQuotaMapper;
import cn.bitoffer.msgcenter.mapper.MsgRecordMapper;
import cn.bitoffer.msgcenter.mapper.SourceQuotaMapper;
import cn.bitoffer.msgcenter.mapper.TemplateMapper;
import cn.bitoffer.msgcenter.model.GlobalQuotaModel;
import cn.bitoffer.msgcenter.model.SourceQuotaModel;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.msgpush.channel.EmailServiceImpl;
import cn.bitoffer.msgcenter.msgpush.channel.LarkServiceImpl;
import cn.bitoffer.msgcenter.msgpush.channel.SMSServiceImpl;
import cn.bitoffer.msgcenter.msgpush.provider.ChannelFaultSimulator;
import cn.bitoffer.msgcenter.observability.AlertWatchdogTask;
import cn.bitoffer.msgcenter.observability.ConfigChangelogRecorder;
import cn.bitoffer.msgcenter.observability.DimensionMetricsTracker;
import cn.bitoffer.msgcenter.observability.ErrorCodeCatalog;
import cn.bitoffer.msgcenter.observability.KafkaLagInspector;
import cn.bitoffer.msgcenter.observability.MsgLifecycleRecorder;
import cn.bitoffer.msgcenter.observability.MsgMetricsCollector;
import cn.bitoffer.msgcenter.observability.OpsAuditService;
import cn.bitoffer.msgcenter.observability.RealAlertService;
import cn.bitoffer.msgcenter.service.DeadLetterService;
import cn.bitoffer.msgcenter.service.QuotaService;
import cn.bitoffer.msgcenter.service.TemplateService;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import lombok.Data;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.bind.annotation.*;

import java.time.Duration;
import java.util.*;

/**
 * 运营控制台监控看板与运维演练 API（支撑内置 Web UI 实时监控、故障注入、主备路由切换、配置缓存核查与智能告警诊断 Agent 联动）
 */
@RestController
@RequestMapping("/msg/ops")
@lombok.extern.slf4j.Slf4j
public class OpsConsoleController {

    @Autowired
    private MsgMetricsCollector metricsCollector;

    @Autowired
    private MsgRecordMapper msgRecordMapper;

    @Autowired
    private SnowflakeIdGenerator snowflakeIdGenerator;

    @Autowired
    private TimerMsgConsumer timerMsgConsumer;

    @Autowired
    private EmailServiceImpl emailService;

    @Autowired
    private LarkServiceImpl larkService;

    @Autowired
    private ChannelFaultSimulator faultSimulator;

    @Autowired
    private RealAlertService alertService;

    @Autowired(required = false)
    private AlertWatchdogTask alertWatchdogTask;

    @Autowired(required = false)
    private DimensionMetricsTracker dimensionMetricsTracker;

    @Autowired(required = false)
    private MsgLifecycleRecorder lifecycleRecorder;

    @Autowired(required = false)
    private ErrorCodeCatalog errorCodeCatalog;

    @Autowired(required = false)
    private OpsAuditService opsAuditService;

    @Autowired(required = false)
    private DeadLetterService deadLetterService;

    @Autowired(required = false)
    private org.springframework.jdbc.core.JdbcTemplate jdbcTemplate;

    @Autowired
    private DataArchiveService dataArchiveService;

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    @Autowired
    private KafkaLagInspector kafkaLagInspector;

    @Autowired
    private ConfigChangelogRecorder configChangelogRecorder;

    @Autowired
    private TemplateMapper templateMapper;

    @Autowired
    private GlobalQuotaMapper globalQuotaMapper;

    @Autowired
    private SourceQuotaMapper sourceQuotaMapper;

    @Autowired
    private TemplateService templateService;

    @Autowired
    private QuotaService quotaService;

    @GetMapping("/dashboard")
    public ResponseEntity<Map<String, Object>> dashboard() {
        Map<String, Object> data = new LinkedHashMap<>();

        // 1. 节点分布式身份信息
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("snowflakeWorkerId", snowflakeIdGenerator.getWorkerId());
        node.put("timerLeader", timerMsgConsumer.isCurrentLeader());
        node.put("smsMode", sendMsgConf.getSmsProviderMode());
        node.put("feishuConfigured", StringUtils.isNotBlank(sendMsgConf.getFeishuWebhookUrl()));
        node.put("archiveRetentionDays", sendMsgConf.getArchiveRetentionDays());
        node.put("coldArchiveCount", dataArchiveService.getColdArchiveCount());
        data.put("node", node);

        // 2. 数据库各状态统计分布
        data.put("dbStatusStats", msgRecordMapper.countGroupByStatus());
        data.put("dbChannelStatusStats", msgRecordMapper.countGroupByChannelAndStatus());

        // 3. 实时渠道指标与线程池健康度（与 /actuator/prometheus 同源）
        data.put("channelMetrics", metricsCollector.buildChannelMetricsSnapshot());
        data.put("threadPools", metricsCollector.buildThreadPoolSnapshot());

        // 4. 多供应商容灾状态与故障注入器状态
        Map<String, Object> providers = new LinkedHashMap<>();
        providers.put("EMAIL", emailService.getProviderStatus());
        providers.put("LARK", Collections.singletonList(Map.of(
                "provider", LarkServiceImpl.PROVIDER_FEISHU_WEBHOOK,
                "role", "PRIMARY",
                "configured", StringUtils.isNotBlank(sendMsgConf.getFeishuWebhookUrl()),
                "signed", StringUtils.isNotBlank(sendMsgConf.getFeishuWebhookSecret())
        )));
        boolean realSms = "real".equalsIgnoreCase(sendMsgConf.getSmsProviderMode());
        providers.put("SMS", Arrays.asList(
                Map.of("provider", realSms ? SMSServiceImpl.PROVIDER_ALIYUN : SMSServiceImpl.PROVIDER_MOCK_PRIMARY, "role", "PRIMARY", "mode", sendMsgConf.getSmsProviderMode()),
                Map.of("provider", realSms ? SMSServiceImpl.PROVIDER_TENCENT : SMSServiceImpl.PROVIDER_MOCK_BACKUP, "role", "BACKUP", "mode", sendMsgConf.getSmsProviderMode())
        ));
        data.put("providers", providers);
        data.put("faultRules", faultSimulator.getAllRules());
        data.put("recentAlerts", alertService.listRecentAlerts());
        return ResponseEntity.ok(data);
    }

    @PostMapping("/fault")
    public ResponseEntity<Map<String, ChannelFaultSimulator.FaultRule>> setFaultRule(
            @RequestParam("provider") String provider,
            @RequestParam(value = "forceFail", defaultValue = "false") boolean forceFail,
            @RequestParam(value = "latencyMs", defaultValue = "0") long latencyMs,
            @RequestParam(value = "dropReceipt", defaultValue = "false") boolean dropReceipt,
            @RequestParam(value = "forceUndelivered", defaultValue = "false") boolean forceUndelivered) {
        faultSimulator.setRule(provider, forceFail, latencyMs, dropReceipt, forceUndelivered);
        return ResponseEntity.ok(faultSimulator.getAllRules());
    }

    @PostMapping("/eval/reset")
    public ResponseEntity<Map<String, Object>> resetEvalState() {
        for (String provider : Arrays.asList(
                SMSServiceImpl.PROVIDER_MOCK_PRIMARY,
                SMSServiceImpl.PROVIDER_MOCK_BACKUP,
                EmailServiceImpl.PROVIDER_PRIMARY,
                EmailServiceImpl.PROVIDER_BACKUP,
                LarkServiceImpl.PROVIDER_FEISHU_WEBHOOK,
                LarkServiceImpl.PROVIDER_FEISHU_BACKUP)) {
            faultSimulator.setRule(provider, false, 0, false, false);
        }
        stringRedisTemplate.opsForValue().set(Constants.REDIS_KEY_PREFERRED_ROUTE + "SMS", "PRIMARY");
        stringRedisTemplate.opsForValue().set(Constants.REDIS_KEY_PREFERRED_ROUTE + "EMAIL", "PRIMARY");
        stringRedisTemplate.opsForValue().set(Constants.REDIS_KEY_PREFERRED_ROUTE + "LARK", "PRIMARY");
        metricsCollector.resetWindowForEval();
        if (dimensionMetricsTracker != null) {
            dimensionMetricsTracker.resetForEval();
        }
        if (lifecycleRecorder != null) {
            lifecycleRecorder.clearMemoryForEval();
        }
        if (timerMsgConsumer != null) {
            timerMsgConsumer.setFaultPaused(false);
        }
        if (alertWatchdogTask != null) {
            alertWatchdogTask.resetCooldowns();
        }
        // 清理测试残留的死信、到期定时任务、黑名单缓存，恢复种子模板状态(NORMAL=2)与默认配额
        try {
            if (jdbcTemplate != null) {
                jdbcTemplate.update("DELETE FROM t_msg_dead_letter");
                jdbcTemplate.update("DELETE FROM t_msg_tmp_queue_timer");
                jdbcTemplate.update("UPDATE t_msg_template SET status = 2 WHERE template_id IN ('tpl_lark_bench','tpl_ecom_order_paid_lark','tpl_db_slow_sql_lark','tpl_db_repl_lag_lark','tpl_sms_bench')");
                jdbcTemplate.update("UPDATE t_source_quota SET num = 30000, unit = 1000 WHERE source_id IN ('bench-lark','ecom-order','dba-monitor','bench-sms')");
            }
            stringRedisTemplate.delete(Constants.REDIS_KEY_TIMER_BUCKETS);
            for (String tplKey : Arrays.asList("tpl_lark_bench", "tpl_ecom_order_paid_lark", "tpl_db_slow_sql_lark", "tpl_db_repl_lag_lark", "tpl_sms_bench")) {
                templateService.evictCache(tplKey);
            }
            for (String[] sq : Arrays.asList(
                    new String[]{"bench-lark", "3"},
                    new String[]{"ecom-order", "3"},
                    new String[]{"dba-monitor", "3"},
                    new String[]{"bench-sms", "2"})) {
                quotaService.evictSourceQuotaCache(sq[0], Integer.parseInt(sq[1]));
            }
            stringRedisTemplate.delete(Constants.REDIS_KEY_BLACKLIST_SOURCE);
            stringRedisTemplate.delete("XMSG:blacklist:to:3");
        } catch (Exception e) {
            log.warn("[EvalReset] 清理残留数据部分跳过: {}", e.getMessage());
        }
        return ResponseEntity.ok(Map.of("reset", true));
    }

    @PostMapping("/fault/timer-pause")
    public ResponseEntity<Map<String, Object>> setTimerFaultPause(
            @RequestParam(value = "paused", defaultValue = "false") boolean paused) {
        if (timerMsgConsumer != null) {
            timerMsgConsumer.setFaultPaused(paused);
        }
        return ResponseEntity.ok(timerMsgConsumer != null
                ? timerMsgConsumer.getTimerDelayStats() : Map.of("paused", paused));
    }

    @PostMapping("/route/switch")
    public ResponseEntity<Map<String, Object>> switchRoute(
            @RequestParam("channel") String channel,
            @RequestParam("preferredRole") String preferredRole,
            @RequestParam(value = "operator", defaultValue = "agent") String operator) {
        String normChannel = StringUtils.upperCase(StringUtils.trimToEmpty(channel));
        String normRole = StringUtils.upperCase(StringUtils.trimToEmpty(preferredRole));
        if (!"SMS".equals(normChannel) && !"EMAIL".equals(normChannel) && !"LARK".equals(normChannel)) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "channel 仅支持 SMS, EMAIL 或 LARK");
        }
        if (!"PRIMARY".equals(normRole) && !"BACKUP".equals(normRole)) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "preferredRole 仅支持 PRIMARY 或 BACKUP");
        }
        String redisKey = Constants.REDIS_KEY_PREFERRED_ROUTE + normChannel;
        String beforeRole = StringUtils.defaultIfBlank(stringRedisTemplate.opsForValue().get(redisKey), "PRIMARY");
        stringRedisTemplate.opsForValue().set(redisKey, normRole);
        configChangelogRecorder.record("ROUTE", normChannel, beforeRole, normRole, operator);
        if (opsAuditService != null) {
            opsAuditService.record(operator, "ROUTE_SWITCH", normChannel,
                    "channel=" + normChannel + ", preferredRole=" + normRole,
                    beforeRole, normRole, "SUCCESS", null);
        }

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("channel", normChannel);
        resp.put("beforeRole", beforeRole);
        resp.put("preferredRole", normRole);
        resp.put("operator", operator);
        return ResponseEntity.ok(resp);
    }

    @GetMapping("/route/status")
    public ResponseEntity<Map<String, Object>> routeStatus() {
        Map<String, Object> resp = new LinkedHashMap<>();
        Map<String, String> preferredRoutes = new LinkedHashMap<>();
        preferredRoutes.put("SMS", readPreferredRole("SMS"));
        preferredRoutes.put("EMAIL", readPreferredRole("EMAIL"));
        preferredRoutes.put("LARK", readPreferredRole("LARK"));
        resp.put("preferredRoutes", preferredRoutes);
        resp.put("faultRules", faultSimulator.getAllRules());
        return ResponseEntity.ok(resp);
    }

    @GetMapping("/metrics/window")
    public ResponseEntity<Map<String, Object>> windowMetrics(
            @RequestParam(value = "windowSec", defaultValue = "60") int windowSec) {
        return ResponseEntity.ok(metricsCollector.buildWindowMetricsSnapshot(windowSec));
    }

    @GetMapping("/dimensions/window")
    public ResponseEntity<Map<String, Object>> dimensionWindow(
            @RequestParam(value = "windowSec", defaultValue = "300") int windowSec,
            @RequestParam(value = "groupBy", defaultValue = "source") String groupBy,
            @RequestParam(value = "limit", defaultValue = "20") int limit) {
        if (dimensionMetricsTracker == null) {
            return ResponseEntity.ok(Map.of("windowSec", windowSec, "groupBy", groupBy, "truncated", false, "groups", Collections.emptyList()));
        }
        return ResponseEntity.ok(dimensionMetricsTracker.queryWindow(windowSec, groupBy, limit));
    }

    @GetMapping("/messages/{msgId}/timeline")
    public ResponseEntity<Map<String, Object>> messageTimeline(@PathVariable("msgId") String msgId) {
        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("msgId", msgId);
        resp.put("events", lifecycleRecorder != null ? lifecycleRecorder.getTimeline(msgId) : Collections.emptyList());
        return ResponseEntity.ok(resp);
    }

    @GetMapping("/timer/delay")
    public ResponseEntity<Map<String, Object>> timerDelay() {
        if (timerMsgConsumer == null) {
            return ResponseEntity.ok(Map.of("duePendingCount", 0L, "maxDelaySeconds", 0L, "timerLeader", false));
        }
        return ResponseEntity.ok(timerMsgConsumer.getTimerDelayStats());
    }

    @GetMapping("/code-map")
    public ResponseEntity<Map<String, Object>> errorCodeMap(
            @RequestParam(value = "errorCode", defaultValue = "ALL") String errorCode) {
        if (errorCodeCatalog == null) {
            return ResponseEntity.ok(Collections.emptyMap());
        }
        return ResponseEntity.ok(errorCodeCatalog.lookup(errorCode));
    }

    @GetMapping("/version")
    public ResponseEntity<Map<String, Object>> deployVersion() {
        if (errorCodeCatalog == null) {
            return ResponseEntity.ok(Map.of("appVersion", "unknown"));
        }
        return ResponseEntity.ok(errorCodeCatalog.getDeployVersionInfo());
    }

    @GetMapping("/audit/list")
    public ResponseEntity<List<OpsAuditService.AuditRecord>> listAuditLogs(
            @RequestParam(value = "limit", defaultValue = "50") int limit) {
        if (opsAuditService == null) {
            return ResponseEntity.ok(Collections.emptyList());
        }
        return ResponseEntity.ok(opsAuditService.listRecent(limit));
    }

    @PostMapping("/dlq/replay/dry-run")
    public ResponseEntity<Map<String, Object>> dryRunDlqReplay(@RequestBody(required = false) DlqReplayBatchReq req) {
        if (deadLetterService == null) {
            throw new BusinessException(ErrorCode.SYSTEM_ERROR, "DeadLetterService 未初始化");
        }
        DlqReplayBatchReq r = req != null ? req : new DlqReplayBatchReq();
        return ResponseEntity.ok(deadLetterService.dryRunReplay(
                r.getChannel(), r.getErrorCode(), r.getFromEpochMs(), r.getToEpochMs(), r.getLimit()));
    }

    @PostMapping("/dlq/replay/batch")
    public ResponseEntity<Map<String, Object>> batchReplayDlq(@RequestBody DlqReplayBatchReq req) {
        if (deadLetterService == null) {
            throw new BusinessException(ErrorCode.SYSTEM_ERROR, "DeadLetterService 未初始化");
        }
        if (req == null) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "重放请求体不能为空");
        }
        return ResponseEntity.ok(deadLetterService.batchReplayWithDryRun(
                req.getDryRunToken(), req.getChannel(), req.getErrorCode(),
                req.getFromEpochMs(), req.getToEpochMs(), req.getLimit(), req.getOperator()));
    }

    @GetMapping("/kafka-lag")
    public ResponseEntity<Map<String, Object>> kafkaLag() {
        return ResponseEntity.ok(kafkaLagInspector.inspectKafkaLag());
    }

    @GetMapping("/config/inspect")
    public ResponseEntity<Map<String, Object>> inspectConfig(
            @RequestParam("type") String type,
            @RequestParam(value = "key", defaultValue = "ALL") String key) {
        String normType = StringUtils.upperCase(StringUtils.trimToEmpty(type));
        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("configType", normType);
        resp.put("bizKey", key);

        if ("TEMPLATE".equals(normType) && StringUtils.isNotBlank(key) && !"ALL".equalsIgnoreCase(key)) {
            TemplateModel dbVal = templateMapper.getTemplateById(key);
            String rawRedis = safeRedisGet(Constants.REDIS_KEY_TEMPLATE + key);
            Object redisVal = parseRedisValue(rawRedis, TemplateModel.class);
            boolean consistent = isTemplateConsistent(dbVal, rawRedis, redisVal);
            resp.put("dbValue", dbVal);
            resp.put("redisValue", redisVal);
            resp.put("consistent", consistent);
        } else if ("SOURCE_QUOTA".equals(normType) && StringUtils.isNotBlank(key) && !"ALL".equalsIgnoreCase(key)) {
            String[] parts = parseSourceQuotaKey(key);
            SourceQuotaModel dbVal = sourceQuotaMapper.getSourceQuota(Integer.parseInt(parts[1]), parts[0]);
            String rawRedis = safeRedisGet(Constants.REDIS_KEY_SOURCE_QUOTA + parts[0] + ":" + parts[1]);
            Object redisVal = parseRedisValue(rawRedis, SourceQuotaModel.class);
            boolean consistent = isSourceQuotaConsistent(dbVal, rawRedis, redisVal);
            resp.put("dbValue", dbVal);
            resp.put("redisValue", redisVal);
            resp.put("consistent", consistent);
        } else if ("GLOBAL_QUOTA".equals(normType) && StringUtils.isNotBlank(key) && !"ALL".equalsIgnoreCase(key)) {
            int channel = Integer.parseInt(key.trim());
            GlobalQuotaModel dbVal = globalQuotaMapper.getGlobalQuota(channel);
            String rawRedis = safeRedisGet(Constants.REDIS_KEY_GLOBAL_QUOTA + channel);
            Object redisVal = parseRedisValue(rawRedis, GlobalQuotaModel.class);
            boolean consistent = isGlobalQuotaConsistent(dbVal, rawRedis, redisVal);
            resp.put("dbValue", dbVal);
            resp.put("redisValue", redisVal);
            resp.put("consistent", consistent);
        } else {
            resp.put("dbValue", null);
            resp.put("redisValue", null);
            resp.put("consistent", true);
        }

        resp.put("recentChanges", configChangelogRecorder.listRecent(30, normType, key));
        return ResponseEntity.ok(resp);
    }

    @PostMapping("/cache/evict")
    public ResponseEntity<Map<String, Object>> evictCache(
            @RequestParam("type") String type,
            @RequestParam("key") String key) {
        String normType = StringUtils.upperCase(StringUtils.trimToEmpty(type));
        if ("TEMPLATE".equals(normType)) {
            templateService.evictCache(key);
        } else if ("SOURCE_QUOTA".equals(normType)) {
            String[] parts = parseSourceQuotaKey(key);
            quotaService.evictSourceQuotaCache(parts[0], Integer.parseInt(parts[1]));
        } else if ("GLOBAL_QUOTA".equals(normType)) {
            quotaService.evictGlobalQuotaCache(Integer.parseInt(key.trim()));
        } else {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "不支持的缓存类型 type=" + type);
        }
        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("evicted", true);
        resp.put("type", normType);
        resp.put("key", key);
        if (opsAuditService != null) {
            opsAuditService.record("agent-or-ops", "CACHE_EVICT", normType + ":" + key,
                    "type=" + normType + ", key=" + key, "DIRTY_CACHE", "EVICTED", "SUCCESS", null);
        }
        return ResponseEntity.ok(resp);
    }

    @PostMapping("/fault/dirty-cache")
    public ResponseEntity<Map<String, Object>> injectDirtyCache(
            @RequestParam("type") String type,
            @RequestParam("key") String key,
            @RequestParam("dirtyJson") String dirtyJson) {
        String normType = StringUtils.upperCase(StringUtils.trimToEmpty(type));
        String redisKey;
        if ("TEMPLATE".equals(normType)) {
            redisKey = Constants.REDIS_KEY_TEMPLATE + key;
            stringRedisTemplate.opsForValue().set(redisKey, dirtyJson, Duration.ofMinutes(10));
            templateService.evictLocalCacheOnly(key);
        } else if ("SOURCE_QUOTA".equals(normType)) {
            String[] parts = parseSourceQuotaKey(key);
            redisKey = Constants.REDIS_KEY_SOURCE_QUOTA + parts[0] + ":" + parts[1];
            stringRedisTemplate.opsForValue().set(redisKey, dirtyJson, Duration.ofMinutes(10));
            quotaService.evictSourceLocalCacheOnly(parts[0], Integer.parseInt(parts[1]));
        } else if ("GLOBAL_QUOTA".equals(normType)) {
            int ch = Integer.parseInt(key.trim());
            redisKey = Constants.REDIS_KEY_GLOBAL_QUOTA + ch;
            stringRedisTemplate.opsForValue().set(redisKey, dirtyJson, Duration.ofMinutes(10));
            quotaService.evictGlobalLocalCacheOnly(ch);
        } else {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "不支持的脏缓存注入类型 type=" + type);
        }
        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("injected", true);
        resp.put("type", normType);
        resp.put("key", key);
        resp.put("redisKey", redisKey);
        return ResponseEntity.ok(resp);
    }

    @PostMapping(value = {"/feishu/card", "/feishu/notify"})
    public ResponseEntity<Map<String, Object>> sendFeishuCard(@RequestBody FeishuCardReq req) {
        if (req == null) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "卡片请求体不能为空");
        }
        Map<String, Object> result = larkService.sendFeishuInteractiveCard(
                req.getTitle(), req.getLevel(), req.getMarkdownBody(), req.getApproveUrl(), req.getRejectUrl());
        boolean delivered = Boolean.TRUE.equals(result.get("deliveredToFeishu"));
        String summary = StringUtils.defaultString(req.getMarkdownBody(), "");
        if (StringUtils.isNotBlank(req.getApproveUrl())) {
            summary = summary + "\n[approveUrl=" + req.getApproveUrl() + "][rejectUrl=" + req.getRejectUrl() + "]";
        }
        alertService.recordCardNotification("AGENT_CARD", req.getLevel(), req.getTitle(), summary, delivered);
        return ResponseEntity.ok(result);
    }

    @PostMapping("/alert/test")
    public ResponseEntity<Void> triggerTestAlert(@RequestParam(value = "message", required = false) String message) {
        alertService.sendManualTestAlert(message);
        return ResponseEntity.ok();
    }

    @GetMapping("/alerts")
    public ResponseEntity<List<RealAlertService.AlertEvent>> listAlerts() {
        return ResponseEntity.ok(alertService.listRecentAlerts());
    }

    @PostMapping("/archive/run")
    public ResponseEntity<Map<String, Object>> runArchive(
            @RequestParam(value = "retentionDays", required = false) Integer retentionDays) {
        int days = retentionDays != null ? retentionDays : sendMsgConf.getArchiveRetentionDays();
        return ResponseEntity.ok(dataArchiveService.runArchive(days));
    }

    private String readPreferredRole(String channel) {
        try {
            String role = stringRedisTemplate.opsForValue().get(Constants.REDIS_KEY_PREFERRED_ROUTE + channel);
            return StringUtils.defaultIfBlank(role, "PRIMARY");
        } catch (Exception e) {
            return "PRIMARY";
        }
    }

    private String safeRedisGet(String key) {
        try {
            return stringRedisTemplate.opsForValue().get(key);
        } catch (Exception e) {
            return null;
        }
    }

    private Object parseRedisValue(String rawRedis, Class<?> clazz) {
        if (rawRedis == null) {
            return null;
        }
        if (Constants.CACHE_NULL_SENTINEL.equals(rawRedis)) {
            return Constants.CACHE_NULL_SENTINEL;
        }
        Object parsed = JSONUtil.parseObject(rawRedis, clazz);
        return parsed != null ? parsed : rawRedis;
    }

    private boolean isTemplateConsistent(TemplateModel dbVal, String rawRedis, Object redisVal) {
        if (rawRedis == null) {
            return true;
        }
        if (Constants.CACHE_NULL_SENTINEL.equals(rawRedis)) {
            return dbVal == null;
        }
        if (dbVal == null || !(redisVal instanceof TemplateModel)) {
            return false;
        }
        TemplateModel rv = (TemplateModel) redisVal;
        return dbVal.getStatus() == rv.getStatus()
                && dbVal.getChannel() == rv.getChannel()
                && Objects.equals(dbVal.getSourceId(), rv.getSourceId())
                && Objects.equals(dbVal.getContent(), rv.getContent());
    }

    private boolean isSourceQuotaConsistent(SourceQuotaModel dbVal, String rawRedis, Object redisVal) {
        if (rawRedis == null) {
            return true;
        }
        if (Constants.CACHE_NULL_SENTINEL.equals(rawRedis)) {
            return dbVal == null;
        }
        if (dbVal == null || !(redisVal instanceof SourceQuotaModel)) {
            return false;
        }
        SourceQuotaModel rv = (SourceQuotaModel) redisVal;
        return dbVal.getNum() == rv.getNum()
                && dbVal.getUnit() == rv.getUnit()
                && dbVal.getChannel() == rv.getChannel();
    }

    private boolean isGlobalQuotaConsistent(GlobalQuotaModel dbVal, String rawRedis, Object redisVal) {
        if (rawRedis == null) {
            return true;
        }
        if (Constants.CACHE_NULL_SENTINEL.equals(rawRedis)) {
            return dbVal == null;
        }
        if (dbVal == null || !(redisVal instanceof GlobalQuotaModel)) {
            return false;
        }
        GlobalQuotaModel rv = (GlobalQuotaModel) redisVal;
        return dbVal.getNum() == rv.getNum()
                && dbVal.getUnit() == rv.getUnit()
                && dbVal.getChannel() == rv.getChannel();
    }

    private String[] parseSourceQuotaKey(String key) {
        int idx = key.lastIndexOf(':');
        if (idx <= 0 || idx >= key.length() - 1) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "SOURCE_QUOTA key 格式应为 <sourceId>:<channel>");
        }
        return new String[]{key.substring(0, idx), key.substring(idx + 1)};
    }

    @Data
    public static class DlqReplayBatchReq {
        private String dryRunToken;
        private Integer channel;
        private String errorCode;
        private Long fromEpochMs;
        private Long toEpochMs;
        private int limit = 50;
        private String operator = "agent-approved";
    }

    @Data
    public static class FeishuCardReq {
        private String title;
        private String level;
        private String markdownBody;
        private String approveUrl;
        private String rejectUrl;
    }
}
