package cn.bitoffer.msgcenter;

import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.enums.TemplateStatus;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.idempotent.MsgIdempotentService;
import cn.bitoffer.msgcenter.manager.SendMsgManager;
import cn.bitoffer.msgcenter.mapper.DeadLetterMapper;
import cn.bitoffer.msgcenter.mapper.MsgRecordMapper;
import cn.bitoffer.msgcenter.model.DeadLetterModel;
import cn.bitoffer.msgcenter.model.MsgRecordModel;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.observability.OpsAuditService;
import cn.bitoffer.msgcenter.service.BlacklistService;
import cn.bitoffer.msgcenter.service.TemplateService;
import cn.bitoffer.msgcenter.service.impl.DeadLetterServiceImpl;
import cn.bitoffer.msgcenter.tools.MsgRecordService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * T6 单元测试：构造含已成功、黑名单、模板下线、正常待重放的混合死信集合，
 * 验证 dry-run 预检数字准确、无令牌禁止绕过、正式重放跳过已成功/黑名单/下线模板且无重复发送。
 */
class DlqDryRunAndBatchReplayTest {

    private DeadLetterServiceImpl service;
    private DeadLetterMapper deadLetterMapper;
    private MsgRecordMapper msgRecordMapper;
    private MsgRecordService msgRecordService;
    private MsgIdempotentService idempotentService;
    private SendMsgManager sendMsgManager;
    private BlacklistService blacklistService;
    private TemplateService templateService;
    private OpsAuditService auditService;

    @BeforeEach
    void setUp() {
        service = new DeadLetterServiceImpl();
        deadLetterMapper = mock(DeadLetterMapper.class);
        msgRecordMapper = mock(MsgRecordMapper.class);
        msgRecordService = mock(MsgRecordService.class);
        idempotentService = mock(MsgIdempotentService.class);
        sendMsgManager = mock(SendMsgManager.class);
        blacklistService = mock(BlacklistService.class);
        templateService = mock(TemplateService.class);
        auditService = new OpsAuditService();

        ReflectionTestUtils.setField(service, "deadLetterMapper", deadLetterMapper);
        ReflectionTestUtils.setField(service, "msgRecordMapper", msgRecordMapper);
        ReflectionTestUtils.setField(service, "msgRecordService", msgRecordService);
        ReflectionTestUtils.setField(service, "msgIdempotentService", idempotentService);
        ReflectionTestUtils.setField(service, "sendMsgManager", sendMsgManager);
        ReflectionTestUtils.setField(service, "blacklistService", blacklistService);
        ReflectionTestUtils.setField(service, "templateService", templateService);
        ReflectionTestUtils.setField(service, "opsAuditService", auditService);
    }

    @Test
    @SuppressWarnings("unchecked")
    void testDryRunCountsAndControlledBatchReplayPreventDuplicateSends() {
        DeadLetterModel dlqSucceeded = dlq("m_succ", "src1", 3, "PROVIDER_5XX", "ou_user1", "tpl_ok");
        DeadLetterModel dlqBlacklisted = dlq("m_blk", "src_blk", 3, "PROVIDER_5XX", "ou_blk", "tpl_ok");
        DeadLetterModel dlqOffline = dlq("m_off", "src1", 3, "PROVIDER_5XX", "ou_user2", "tpl_off");
        DeadLetterModel dlqEligible = dlq("m_ok", "src1", 3, "PROVIDER_5XX", "ou_user3", "tpl_ok");

        when(deadLetterMapper.listByStatus(eq(0), anyInt()))
                .thenReturn(Arrays.asList(dlqSucceeded, dlqBlacklisted, dlqOffline, dlqEligible));
        when(deadLetterMapper.updateStatus(eq("m_ok"), eq(0), eq(1))).thenReturn(1);

        // m_succ 已处于 Delivered 终态
        MsgRecordModel succRec = new MsgRecordModel();
        succRec.setStatus(MsgStatus.Delivered.getStatus());
        when(msgRecordMapper.getMsgById("m_succ")).thenReturn(succRec);
        when(idempotentService.isAlreadySucceeded(anyString())).thenReturn(false);

        // src_blk 命中黑名单
        when(blacklistService.checkBlacklistCombined("src_blk", 3, "ou_blk")).thenReturn(1);
        when(blacklistService.checkBlacklistCombined("src1", 3, "ou_user2")).thenReturn(0);
        when(blacklistService.checkBlacklistCombined("src1", 3, "ou_user3")).thenReturn(0);

        // tpl_off 已下线，tpl_ok 正常
        TemplateModel okTp = new TemplateModel();
        okTp.setStatus(TemplateStatus.TEMPLATE_STATUS_NORMAL.getStatus());
        TemplateModel offTp = new TemplateModel();
        offTp.setStatus(TemplateStatus.TEMPLATE_STATUS_OFFLINE.getStatus());
        when(templateService.GetTemplateWithCache("tpl_ok")).thenReturn(okTp);
        when(templateService.GetTemplateWithCache("tpl_off")).thenReturn(offTp);

        // 1. 绕过 dry-run 直接重放必须被拒绝
        assertThrows(BusinessException.class,
                () -> service.batchReplayWithDryRun("", 3, "PROVIDER_5XX", null, null, 20, "agent"));

        // 2. 执行 dry-run 预检，核对各分项计数准确
        Map<String, Object> dry = service.dryRunReplay(3, "PROVIDER_5XX", null, null, 20);
        assertEquals(4, dry.get("totalMatched"));
        assertEquals(1, dry.get("willReplayCount"));
        assertEquals(1, dry.get("skippedAlreadySucceeded"));
        assertEquals(1, dry.get("skippedBlacklisted"));
        assertEquals(1, dry.get("skippedTemplateOffline"));
        String token = (String) dry.get("dryRunToken");
        assertNotNull(token);

        // 3. 凭 dryRunToken 执行受控批量重放，仅 m_ok 被投递，已成功/黑名单/下线模板绝不发送
        Map<String, Object> batch = service.batchReplayWithDryRun(token, 3, "PROVIDER_5XX", null, null, 20, "agent-approved");
        assertEquals(1, batch.get("replayedCount"));
        assertEquals(Collections.singletonList("m_ok"), batch.get("replayedMsgIds"));
        verify(sendMsgManager, times(1)).SendToMq(argThat(req -> "m_ok".equals(req.getMsgID())));
        assertEquals(1, auditService.listRecent(10).size());

        // 4. 重复使用同一 dryRunToken 必须被拒绝
        assertThrows(BusinessException.class,
                () -> service.batchReplayWithDryRun(token, 3, "PROVIDER_5XX", null, null, 20, "agent-approved"));
    }

    private DeadLetterModel dlq(String msgId, String sourceId, int channel, String errCode, String to, String tplId) {
        DeadLetterModel m = new DeadLetterModel();
        m.setMsgId(msgId);
        m.setSourceId(sourceId);
        m.setChannel(channel);
        m.setErrorCode(errCode);
        m.setStatus(0);
        m.setReqJson("{\"msg_i_d\":\"" + msgId + "\",\"to\":\"" + to + "\",\"template_id\":\"" + tplId + "\",\"priority\":3}");
        return m;
    }
}
