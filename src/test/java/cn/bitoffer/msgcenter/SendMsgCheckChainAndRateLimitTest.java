package cn.bitoffer.msgcenter;

import cn.bitoffer.msgcenter.check.SendMsgCheckChain;
import cn.bitoffer.msgcenter.check.SendMsgCheckContext;
import cn.bitoffer.msgcenter.check.handler.BlacklistCheckHandler;
import cn.bitoffer.msgcenter.check.handler.ParamCheckHandler;
import cn.bitoffer.msgcenter.check.handler.QuotaRateLimitCheckHandler;
import cn.bitoffer.msgcenter.check.handler.TemplateCheckHandler;
import cn.bitoffer.msgcenter.enums.ChannelEnum;
import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.enums.TemplateStatus;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.model.GlobalQuotaModel;
import cn.bitoffer.msgcenter.model.SourceQuotaModel;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.service.BlacklistService;
import cn.bitoffer.msgcenter.service.QuotaService;
import cn.bitoffer.msgcenter.service.TemplateService;
import cn.bitoffer.msgcenter.tools.RateLimitService;
import cn.bitoffer.msgcenter.tools.RateListServiceImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 责任链前置校验与 Lua 两级原子限流单元测试
 */
class SendMsgCheckChainAndRateLimitTest {

    private TemplateService templateService;
    private BlacklistService blacklistService;
    private QuotaService quotaService;
    private StringRedisTemplate stringRedisTemplate;
    private RateListServiceImpl rateLimitService;
    private SendMsgCheckChain checkChain;

    @BeforeEach
    void setUp() {
        templateService = mock(TemplateService.class);
        blacklistService = mock(BlacklistService.class);
        quotaService = mock(QuotaService.class);
        stringRedisTemplate = mock(StringRedisTemplate.class);

        rateLimitService = new RateListServiceImpl();
        ReflectionTestUtils.setField(rateLimitService, "quotaService", quotaService);
        ReflectionTestUtils.setField(rateLimitService, "stringRedisTemplate", stringRedisTemplate);

        ParamCheckHandler paramHandler = new ParamCheckHandler();
        TemplateCheckHandler templateHandler = new TemplateCheckHandler();
        ReflectionTestUtils.setField(templateHandler, "templateService", templateService);

        BlacklistCheckHandler blacklistHandler = new BlacklistCheckHandler();
        ReflectionTestUtils.setField(blacklistHandler, "blacklistService", blacklistService);

        QuotaRateLimitCheckHandler quotaHandler = new QuotaRateLimitCheckHandler();
        ReflectionTestUtils.setField(quotaHandler, "rateLimitService", rateLimitService);

        checkChain = new SendMsgCheckChain(Arrays.asList(paramHandler, templateHandler, blacklistHandler, quotaHandler));
    }

    @Test
    @SuppressWarnings("unchecked")
    void testChainSuccessAndContextEnrichment() {
        TemplateModel tp = buildNormalEmailTemplate();
        when(templateService.GetTemplateWithCache("tpl_1")).thenReturn(tp);
        when(blacklistService.checkBlacklistCombined("order-svc", ChannelEnum.Channel_EMAIL.getChannel(), "user@example.com")).thenReturn(0);

        SourceQuotaModel sq = new SourceQuotaModel();
        sq.setSourceId("order-svc");
        sq.setChannel(1);
        sq.setNum(10);
        sq.setUnit(1000);
        GlobalQuotaModel gq = new GlobalQuotaModel();
        gq.setChannel(1);
        gq.setNum(100);
        gq.setUnit(1000);
        when(quotaService.getSourceQuotaWithCache("order-svc", 1)).thenReturn(sq);
        when(quotaService.getGlobalQuotaWithCache(1)).thenReturn(gq);
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList(), any(), any(), any(), any())).thenReturn(1L);

        SendMsgReq req = new SendMsgReq();
        req.setTo("user@example.com");
        req.setTemplateId("tpl_1");
        req.setPriority(PriorityEnum.PRIORITY_HIGH.getPriorty());
        req.setTemplateData(java.util.Collections.singletonMap("user", "张三"));
        req.setSendTimestamp(1735689600L); // 10 位秒级时间戳应自动归一化为毫秒

        SendMsgCheckContext ctx = new SendMsgCheckContext(req);
        assertDoesNotThrow(() -> checkChain.execute(ctx));
        assertTrue(ctx.isTimerMsg());
        assertEquals(1735689600000L, req.getSendTimestamp());
        assertEquals(tp, ctx.getTemplate());
        assertEquals("默认主题", req.getSubject());
    }

    @Test
    void testChainRejectsBlacklistRecipient() {
        TemplateModel tp = buildNormalEmailTemplate();
        when(templateService.GetTemplateWithCache("tpl_1")).thenReturn(tp);
        when(blacklistService.checkBlacklistCombined("order-svc", 1, "evil@example.com")).thenReturn(2);

        SendMsgReq req = new SendMsgReq();
        req.setTo("evil@example.com");
        req.setTemplateId("tpl_1");
        req.setTemplateData(java.util.Collections.singletonMap("user", "恶人"));
        req.setPriority(PriorityEnum.PRIORITY_LOW.getPriorty());

        BusinessException ex = assertThrows(BusinessException.class,
                () -> checkChain.execute(new SendMsgCheckContext(req)));
        assertEquals(ErrorCode.BLACKLIST_ERROR.getCode(), ex.getCode());
    }

    @Test
    @SuppressWarnings("unchecked")
    void testTwoLevelRateLimitDistinguishesSourceAndGlobalRejection() {
        SourceQuotaModel sq = new SourceQuotaModel();
        sq.setSourceId("promo-svc");
        sq.setChannel(2);
        sq.setNum(5);
        sq.setUnit(1000);
        GlobalQuotaModel gq = new GlobalQuotaModel();
        gq.setChannel(2);
        gq.setNum(50);
        gq.setUnit(1000);

        when(quotaService.getSourceQuotaWithCache("promo-svc", 2)).thenReturn(sq);
        when(quotaService.getGlobalQuotaWithCache(2)).thenReturn(gq);

        // Lua 返回 -1 表示来源方超限
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList(), any(), any(), any(), any())).thenReturn(-1L);
        RateLimitService.RateLimitDecision d1 = rateLimitService.checkTwoLevelQuota("promo-svc", 2, false);
        assertFalse(d1.isAllowed());
        assertTrue(d1.getReason().contains("来源方"));

        // Lua 返回 -2 表示全局通道超限
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList(), any(), any(), any(), any())).thenReturn(-2L);
        RateLimitService.RateLimitDecision d2 = rateLimitService.checkTwoLevelQuota("promo-svc", 2, false);
        assertFalse(d2.isAllowed());
        assertTrue(d2.getReason().contains("全局通道"));
    }

    private TemplateModel buildNormalEmailTemplate() {
        TemplateModel tp = new TemplateModel();
        tp.setTemplateId("tpl_1");
        tp.setSourceId("order-svc");
        tp.setChannel(ChannelEnum.Channel_EMAIL.getChannel());
        tp.setSubject("默认主题");
        tp.setContent("你好 ${user}");
        tp.setStatus(TemplateStatus.TEMPLATE_STATUS_NORMAL.getStatus());
        return tp;
    }
}
