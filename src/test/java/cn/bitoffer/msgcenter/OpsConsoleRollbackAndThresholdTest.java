package cn.bitoffer.msgcenter;

import cn.bitoffer.common.model.ResponseEntity;
import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.controller.MsgCenterController;
import cn.bitoffer.msgcenter.controller.OpsConsoleController;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.mapper.SourceQuotaMapper;
import cn.bitoffer.msgcenter.model.SourceQuotaModel;
import cn.bitoffer.msgcenter.observability.ConfigChangelogRecorder;
import cn.bitoffer.msgcenter.observability.MsgMetricsCollector;
import cn.bitoffer.msgcenter.observability.OpsAuditService;
import cn.bitoffer.msgcenter.service.QuotaService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/**
 * T11 控制台后端能力单元测试：
 * 1. 参数调节范围校验（配额禁止为 0、告警阈值防越界）
 * 2. 路由切换 / 来源配额 / 告警阈值变更写入审计日志并按 auditId 一键回滚原值
 * 3. env-info 生产环境开关与 30 分钟趋势快照结构校验
 */
class OpsConsoleRollbackAndThresholdTest {

    private OpsConsoleController opsController;
    private MsgCenterController msgController;
    private SendMsgConf sendMsgConf;
    private OpsAuditService auditService;
    private MsgMetricsCollector metricsCollector;
    private QuotaService quotaService;
    private SourceQuotaMapper sourceQuotaMapper;
    private Map<String, String> redisKv;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        opsController = new OpsConsoleController();
        msgController = new MsgCenterController();
        sendMsgConf = new SendMsgConf();
        sendMsgConf.setAlertReceiptRateMin(0.80);
        sendMsgConf.setAlertHighLagMax(50L);
        sendMsgConf.setAlertHighE2eMsMax(3000L);
        sendMsgConf.setAlertRejectRatioMin(0.50);
        sendMsgConf.setAlertTimerDelaySecMax(25L);
        sendMsgConf.setAlertWatchdogCooldownMs(45000L);
        sendMsgConf.setFaultInjectionEnabled(false);
        sendMsgConf.setLarkProviderMode("mock");

        auditService = new OpsAuditService();
        metricsCollector = new MsgMetricsCollector();
        quotaService = mock(QuotaService.class);
        sourceQuotaMapper = mock(SourceQuotaMapper.class);
        ConfigChangelogRecorder changelogRecorder = mock(ConfigChangelogRecorder.class);

        redisKv = new ConcurrentHashMap<>();
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        ValueOperations<String, String> valOps = mock(ValueOperations.class);
        when(redisTemplate.opsForValue()).thenReturn(valOps);
        when(valOps.get(anyString())).thenAnswer(inv -> redisKv.get(inv.getArgument(0)));
        doAnswer(inv -> {
            redisKv.put(inv.getArgument(0), inv.getArgument(1));
            return null;
        }).when(valOps).set(anyString(), anyString());

        ReflectionTestUtils.setField(opsController, "sendMsgConf", sendMsgConf);
        ReflectionTestUtils.setField(opsController, "opsAuditService", auditService);
        ReflectionTestUtils.setField(opsController, "metricsCollector", metricsCollector);
        ReflectionTestUtils.setField(opsController, "quotaService", quotaService);
        ReflectionTestUtils.setField(opsController, "stringRedisTemplate", redisTemplate);
        ReflectionTestUtils.setField(opsController, "configChangelogRecorder", changelogRecorder);

        ReflectionTestUtils.setField(msgController, "opsAuditService", auditService);
        ReflectionTestUtils.setField(msgController, "quotaService", quotaService);
        ReflectionTestUtils.setField(msgController, "sourceQuotaMapper", sourceQuotaMapper);
    }

    @Test
    void testAlertThresholdValidationUpdateAndRollback() {
        OpsConsoleController.AlertThresholdReq badReq = new OpsConsoleController.AlertThresholdReq();
        badReq.setAlertReceiptRateMin(1.5);
        assertThrows(BusinessException.class, () -> opsController.updateAlertThresholds(badReq),
                "越界回执阈值必须被拒绝");

        OpsConsoleController.AlertThresholdReq req = new OpsConsoleController.AlertThresholdReq();
        req.setAlertReceiptRateMin(0.75);
        req.setAlertHighLagMax(80L);
        req.setAlertWatchdogCooldownMs(30000L);
        req.setOperator("ops_admin");
        opsController.updateAlertThresholds(req);

        assertEquals(0.75, sendMsgConf.getAlertReceiptRateMin(), 0.0001);
        assertEquals(80L, sendMsgConf.getAlertHighLagMax());
        assertEquals(30000L, sendMsgConf.getAlertWatchdogCooldownMs());

        List<OpsAuditService.AuditRecord> logs = auditService.listRecent(10);
        assertEquals(1, logs.size());
        long auditId = logs.get(0).getId();
        assertEquals("ALERT_THRESHOLD_UPDATE", logs.get(0).getAction());

        ResponseEntity<Map<String, Object>> rbResp = opsController.rollbackAudit(auditId, "ops_admin");
        assertEquals(Boolean.TRUE, rbResp.getData().get("rolledBack"));
        assertEquals(0.80, sendMsgConf.getAlertReceiptRateMin(), 0.0001, "回滚后应恢复原回执阈值");
        assertEquals(50L, sendMsgConf.getAlertHighLagMax(), "回滚后应恢复原 Lag 阈值");
        assertEquals(45000L, sendMsgConf.getAlertWatchdogCooldownMs(), "回滚后应恢复原冷却时间");

        List<OpsAuditService.AuditRecord> afterLogs = auditService.listRecent(10);
        assertEquals(2, afterLogs.size());
        assertEquals("ROLLBACK_ALERT_THRESHOLD_UPDATE", afterLogs.get(0).getAction());
        assertEquals(auditId, afterLogs.get(0).getRollbackOfId());
    }

    @Test
    void testRouteSwitchAndSourceQuotaRollbackAndZeroGuard() {
        // 1. 路由切换 -> 回滚
        redisKv.put(Constants.REDIS_KEY_PREFERRED_ROUTE + "LARK", "PRIMARY");
        opsController.switchRoute("LARK", "BACKUP", "ops_ui");
        assertEquals("BACKUP", redisKv.get(Constants.REDIS_KEY_PREFERRED_ROUTE + "LARK"));
        long routeAuditId = auditService.listRecent(1).get(0).getId();

        opsController.rollbackAudit(routeAuditId, "ops_ui");
        assertEquals("PRIMARY", redisKv.get(Constants.REDIS_KEY_PREFERRED_ROUTE + "LARK"),
                "路由审计回滚后必须恢复为 PRIMARY");

        // 2. 配额禁止设为 0
        SourceQuotaModel zeroQuota = new SourceQuotaModel();
        zeroQuota.setSourceId("ecom-order");
        zeroQuota.setChannel(3);
        zeroQuota.setNum(0);
        zeroQuota.setUnit(1000);
        assertThrows(BusinessException.class, () -> msgController.upsertSourceQuota(zeroQuota),
                "配额下限为 0 必须被拦截");

        // 3. 合法配额调整 -> 回滚恢复原值
        SourceQuotaModel oldQuota = new SourceQuotaModel();
        oldQuota.setSourceId("ecom-order");
        oldQuota.setChannel(3);
        oldQuota.setNum(20000);
        oldQuota.setUnit(1000);
        when(sourceQuotaMapper.getSourceQuota(3, "ecom-order")).thenReturn(oldQuota);

        SourceQuotaModel newQuota = new SourceQuotaModel();
        newQuota.setSourceId("ecom-order");
        newQuota.setChannel(3);
        newQuota.setNum(500);
        newQuota.setUnit(1000);
        msgController.upsertSourceQuota(newQuota);

        long quotaAuditId = auditService.listRecent(1).get(0).getId();
        opsController.rollbackAudit(quotaAuditId, "ops_ui");

        verify(quotaService, times(1)).saveOrUpdateSourceQuota(argThat(q ->
                "ecom-order".equals(q.getSourceId()) && q.getChannel() == 3 && q.getNum() == 20000 && q.getUnit() == 1000));
    }

    @Test
    void testEnvInfoAndTrendSnapshot() {
        ResponseEntity<Map<String, Object>> env = opsController.envInfo();
        assertEquals(Boolean.FALSE, env.getData().get("faultInjectionEnabled"));
        assertEquals("mock", env.getData().get("larkProviderMode"));

        metricsCollector.recordRingSample();
        ResponseEntity<Map<String, Object>> trend = opsController.metricsTrend(30);
        assertEquals(30, trend.getData().get("minutes"));
        assertEquals(60, trend.getData().get("windowSec"));
        assertNotNull(trend.getData().get("updatedAt"));
        assertFalse(((List<?>) trend.getData().get("points")).isEmpty());
    }
}
